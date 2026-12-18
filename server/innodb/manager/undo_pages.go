package manager

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

const (
	undoPageSize          = 16 << 10
	undoPageHeader        = 32
	rollbackSegments      = 32
	undoPaged        byte = 9
	inlineUndoLimit       = 512
)

// The journal publishes locators only after the page file has been synced.
// Each segment packs small images into the unused suffix of its last page.
// Spanning images start on a fresh page and use contiguous continuations.
// A negative offset is an in-memory reference into an undoImage frame.
// These offsets are never serialized as page descriptors.
type undoSlot struct {
	offset    int64
	size, crc uint32
}
type undoTail struct {
	page int64
	used int
}
type undoPages struct {
	journal     *os.File // borrowed from the corresponding undo generation
	file        *os.File
	generation  byte
	count       int64
	alignedSize int64
	tails       [rollbackSegments]undoTail
}

func journalSlot(frameOffset int64, data []byte) undoSlot {
	return undoSlot{offset: -(frameOffset + undoHeader), size: uint32(len(data)), crc: walSum(data)}
}

func (p *undoPages) close() error {
	if p.file == nil {
		return nil
	}
	err := p.file.Close()
	p.file = nil
	return err
}
func (p *undoPages) open(dir string, gen byte, fresh bool) error {
	if gen > 1 {
		return fmt.Errorf("invalid undo generation %d", gen)
	}
	if p.file != nil {
		if p.generation != gen {
			return fmt.Errorf("mixed undo generations")
		}
		return nil
	}
	flags := os.O_RDWR
	if fresh {
		flags |= os.O_CREATE | os.O_TRUNC
	}
	f, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("undo.%d.pages", gen)), flags, 0600)
	if err != nil {
		return err
	}
	p.file = f
	p.generation = gen
	st, err := f.Stat()
	if err != nil {
		return err
	}
	p.count = (st.Size() + undoPageSize - 1) / undoPageSize
	p.alignedSize = st.Size()
	if fresh && runtime.GOOS != "windows" {
		d, err := os.Open(dir)
		if err != nil {
			return err
		}
		defer d.Close()
		return d.Sync()
	}
	return nil
}

func (p *undoPages) write(dir string, tx int64, data []byte) (undoSlot, error) {
	var slot undoSlot
	if p.file == nil {
		if err := p.open(dir, p.generation, true); err != nil {
			return slot, err
		}
	}
	seg := uint64(tx) % rollbackSegments
	t := &p.tails[seg]
	slot.size = uint32(len(data))
	slot.crc = walSum(data)
	for len(data) > 0 {
		if t.used == 0 || len(data) > undoPageSize-t.used {
			var h [undoPageHeader]byte
			copy(h[:], "XUP1")
			putField(h[:], 4, uint32(seg))
			binary.LittleEndian.PutUint64(h[8:], uint64(p.count))
			if t.used != 0 {
				binary.LittleEndian.PutUint64(h[16:], uint64(t.page+1))
			}
			putField(h[:], 24, walSum(h[:24]))
			t.page = p.count
			t.used = undoPageHeader
			p.count++
			if _, err := p.file.WriteAt(h[:], t.page*undoPageSize); err != nil {
				return slot, err
			}
		}
		off := t.page*undoPageSize + int64(t.used)
		if slot.offset == 0 {
			slot.offset = off
		}
		n := min(len(data), undoPageSize-t.used)
		if _, err := p.file.WriteAt(data[:n], off); err != nil {
			return slot, err
		}
		data = data[n:]
		t.used += n
	}
	return slot, nil
}
func (p *undoPages) sync() error {
	if p.file == nil {
		return nil
	}
	// Appends inside an existing segment page do not extend the file.
	// Avoid a metadata write for every group. Data still syncs every time.
	if size := p.count * undoPageSize; size != p.alignedSize {
		if err := p.file.Truncate(size); err != nil {
			return err
		}
		p.alignedSize = size
	}
	return p.file.Sync()
}
func (p *undoPages) read(tx int64, s undoSlot) ([]byte, error) {
	if s.offset < 0 {
		if p.journal == nil || s.size == 0 || s.size > inlineUndoLimit {
			return nil, fmt.Errorf("invalid inline undo slot")
		}
		data := make([]byte, s.size)
		if _, err := p.journal.ReadAt(data, -s.offset); err != nil {
			return nil, err
		}
		if walSum(data) != s.crc {
			return nil, fmt.Errorf("inline undo checksum mismatch")
		}
		return data, nil
	}
	if p.file == nil || s.offset < undoPageHeader || s.size == 0 || s.size > maxUndoPayload {
		return nil, fmt.Errorf("invalid undo slot")
	}
	buf := make([]byte, s.size)
	off := s.offset
	for dst := buf; len(dst) > 0; {
		page := off / undoPageSize
		pos := off % undoPageSize
		var h [undoPageHeader]byte
		if _, err := p.file.ReadAt(h[:], page*undoPageSize); err != nil {
			return nil, err
		}
		if pos < undoPageHeader || string(h[:4]) != "XUP1" || pageField(h[:], 4) != uint32(uint64(tx)%rollbackSegments) || binary.LittleEndian.Uint64(h[8:]) != uint64(page) || pageField(h[:], 24) != walSum(h[:24]) {
			return nil, fmt.Errorf("invalid undo page %d", page)
		}
		n := min(len(dst), undoPageSize-int(pos))
		if _, err := p.file.ReadAt(dst[:n], off); err != nil {
			return nil, err
		}
		off = (page+1)*undoPageSize + undoPageHeader
		dst = dst[n:]
	}
	if walSum(buf) != s.crc {
		return nil, fmt.Errorf("undo payload checksum mismatch at %d", s.offset)
	}
	return buf, nil
}
func (u *UndoLogManager) materialize(e UndoLogEntry) (UndoLogEntry, error) {
	if e.slot.size != 0 && e.Data == nil {
		b, err := u.pages.read(e.TrxID, e.slot)
		if err != nil {
			return e, err
		}
		e.Data = b
	}
	return e, nil
}
func (p *undoPages) frame(dir string, e *UndoLogEntry) ([]byte, error) {
	if len(e.Data) == 0 {
		return undoFrame(undoImage, *e), nil
	}
	s, err := p.write(dir, e.TrxID, e.Data)
	if err != nil {
		return nil, err
	}
	e.slot = s
	return p.descriptor(*e), nil
}
func (p *undoPages) descriptor(descriptor UndoLogEntry) []byte {
	s := descriptor.slot
	b := binary.LittleEndian.AppendUint64([]byte{p.generation}, uint64(s.offset))
	b = binary.LittleEndian.AppendUint32(b, s.size)
	descriptor.Data = binary.LittleEndian.AppendUint32(b, s.crc)
	return undoFrame(undoPaged, descriptor)
}
func (u *UndoLogManager) readDescriptor(e *UndoLogEntry) error {
	b := e.Data
	if len(b) != 17 {
		return fmt.Errorf("bad undo descriptor")
	}
	if err := u.pages.open(u.undoDir, b[0], false); err != nil {
		return err
	}
	e.slot = undoSlot{int64(binary.LittleEndian.Uint64(b[1:])), pageField(b, 9), pageField(b, 13)}
	if e.slot.offset < undoPageHeader {
		return fmt.Errorf("invalid undo page offset")
	}
	data, err := u.pages.read(e.TrxID, e.slot)
	if err != nil {
		return err
	}
	e.Data = data
	// Resume the segment at its last published byte, ignoring any suffix
	// staged by a writer which crashed before publishing its descriptor.
	page := e.slot.offset / undoPageSize
	used := int(e.slot.offset%undoPageSize) + len(data)
	for used > undoPageSize {
		page++
		used -= undoPageSize - undoPageHeader
	}
	// A compacted directory is in transaction order, not physical order.
	tail := &u.pages.tails[uint64(e.TrxID)%rollbackSegments]
	if page > tail.page || page == tail.page && used > tail.used {
		*tail = undoTail{page, used}
	}
	return nil
}

// Called only after the complete journal has passed validation. Descriptor
// replay includes compensated images until the next durable compaction.
func (u *UndoLogManager) trimUnpublishedPages() error {
	p := &u.pages
	var count int64
	for _, tail := range p.tails {
		if tail.used != 0 {
			count = max(count, tail.page+1)
		}
	}
	if p.file != nil && count < p.count {
		old := p.count
		p.count = count
		if err := p.sync(); err != nil {
			return err
		}
		u.releasedPages += uint64(old - count)
	}
	for gen := byte(0); gen <= 1; gen++ {
		if p.file != nil && gen == p.generation {
			continue
		}
		path := filepath.Join(u.undoDir, fmt.Sprintf("undo.%d.pages", gen))
		st, err := os.Stat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if err = os.Remove(path); err != nil {
			return err
		}
		u.releasedPages += uint64(st.Size() / undoPageSize)
	}
	return nil
}
