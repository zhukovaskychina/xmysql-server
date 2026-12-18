package manager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// DLT1 is a single-page tree MTR. The header's count field gives the
// payload length. The rest of the frame (including both CRCs) is unchanged.
const (
	deltaHeader  = 24 // page ID, predecessor LSN, predecessor CRC, target CRC
	deltaSlots   = 64
	deltaRestart = 64 // at most 63 dependencies before a new full image
)

type deltaBase struct {
	id    uint64
	name  string // tablespace name including its generation
	image []byte
}

// Direct mapping bounds the encoder and recovery working sets. A collision
// simply costs a full image. The cache never aliases a published buffer page.
type deltaBases [deltaSlots]deltaBase

func (d *deltaBases) slot(id uint64) *deltaBase {
	return &d[(id^(id>>32))%deltaSlots]
}

func (d *deltaBases) remember(id uint64, name string, image []byte) {
	s := d.slot(id)
	s.id, s.name = id, name
	s.image = append(s.image[:0], image...)
}

func (w *pageWAL) resetDeltas() {
	clear(w.bases[:])
	w.windowUsed = 0
}

// Structural multi-page groups and opaque pages retain their original
// format. Each window is self-contained even for interleaved hot leaves.
func (w *pageWAL) encodeGroup(name string, entries []RedoLogEntry, first, last uint64, tree bool) ([]byte, uint64) {
	if !tree || len(entries) != 1 {
		w.resetDeltas()
		return encodePageGroup(name, entries, first, last, tree), 0
	}
	if w.windowUsed >= w.deltaWindow {
		w.resetDeltas()
	}
	w.windowUsed++
	entry := &entries[0]
	entry.LSN = first
	stampTreeLSN(entry.Data, last)
	base := w.bases.slot(entry.PageID)
	var b []byte
	var depends uint64
	if base.image != nil && base.id == entry.PageID && base.name == name {
		b = encodeDelta(name, entry, base.image)
		if b != nil {
			depends = imageLSN(base.image)
		}
	}
	if b == nil {
		b = encodePageGroup(name, entries, first, last, true)
	}
	w.bases.remember(entry.PageID, name, entry.Data)
	return b, depends
}

func stampTreeLSN(p []byte, lsn uint64) {
	binary.LittleEndian.PutUint64(p[16:], lsn)
	putField(p, treeCRC, pageSum(p))
}

// Emit ordered runs of changed four-byte words. The group LSN and target
// CRC are derived at replay. Avoid a patch when it approaches a full page.
func encodeDelta(name string, e *RedoLogEntry, old []byte) []byte {
	p := e.Data
	head := frameHeader + len(name)
	b := make([]byte, head+deltaHeader, head+deltaHeader+128)
	copy(b, "DLT1")
	binary.LittleEndian.PutUint64(b[8:], e.LSN)
	binary.LittleEndian.PutUint64(b[16:], e.LSN)
	putField(b, 24, uint32(len(name)))
	copy(b[frameHeader:], name)
	binary.LittleEndian.PutUint64(b[head:], e.PageID)
	binary.LittleEndian.PutUint64(b[head+8:], imageLSN(old))
	putField(b, head+16, pageField(old, treeCRC))
	putField(b, head+20, pageField(p, treeCRC))
	for _, span := range [][2]int{{0, 16}, {24, treeCRC}, {treeCRC + 4, PAGE_SIZE}} {
		for pos, end := span[0], span[1]; pos < end; {
			if pos+64 <= end && bytes.Equal(old[pos:pos+64], p[pos:pos+64]) {
				pos += 64
				continue
			}
			if pageField(old, pos) == pageField(p, pos) {
				pos += 4
				continue
			}
			start := pos
			for pos < end && pageField(old, pos) != pageField(p, pos) {
				pos += 4
			}
			if len(b)-head+4+pos-start >= PAGE_SIZE*3/4 {
				return nil
			}
			b = binary.LittleEndian.AppendUint16(b, uint16(start))
			b = binary.LittleEndian.AppendUint16(b, uint16(pos-start))
			b = append(b, p[start:pos]...)
		}
	}
	putField(b, 4, uint32(len(b)-head))
	putField(b, 28, walSum(b[:28]))
	b = binary.LittleEndian.AppendUint32(b, walSum(b))
	return append(b, "END1"...)
}

func (d *deltaBases) apply(name string, payload []byte, lsn uint64, visit pageVisitor) error {
	if len(payload) < deltaHeader {
		return errors.New("short page delta")
	}
	id := binary.LittleEndian.Uint64(payload)
	prev := binary.LittleEndian.Uint64(payload[8:])
	base := d.slot(id)
	if base.id != id || base.name != name || base.image == nil || prev >= lsn || imageLSN(base.image) != prev || pageField(base.image, treeCRC) != pageField(payload, 16) {
		return fmt.Errorf("missing or mismatched page delta base %d at LSN %d", id, prev)
	}
	target := pageField(payload, 20)
	p := bytes.Clone(base.image)
	end := 0
	for rest := payload[deltaHeader:]; len(rest) > 0; {
		if len(rest) < 4 {
			return errors.New("truncated page delta run")
		}
		start := int(binary.LittleEndian.Uint16(rest))
		n := int(binary.LittleEndian.Uint16(rest[2:]))
		rest = rest[4:]
		if n == 0 || n > len(rest) || start < end || start+n > PAGE_SIZE || start%4 != 0 || n%4 != 0 ||
			(start < 24 && start+n > 16) || (start < treeCRC+4 && start+n > treeCRC) {
			return errors.New("invalid page delta range")
		}
		end = start + n
		copy(p[start:end], rest[:n])
		rest = rest[n:]
	}
	binary.LittleEndian.PutUint64(p[16:], lsn)
	putField(p, treeCRC, target)
	space, no := uint32(id>>32), uint32(id)
	if verifyImage(p, no) != nil || pageField(p, 34) != space {
		return errors.New("page delta result checksum or identity mismatch")
	}
	d.remember(id, name, p)
	if visit != nil {
		return visit(name, space, no, p, true)
	}
	return nil
}
