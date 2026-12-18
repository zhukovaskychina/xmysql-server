package ibd

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const (
	doublewriteMagic   = "XMDW0001"
	doublewriteSlots   = 32
	doublewritePathLen = 256
	doublewriteHeader  = 32
)

// Doublewrite protects a page write by fsyncing a full copy before the caller
// writes the real tablespace page. A torn page in the .ibd file can be
// replaced from this copy after a crash.
type Doublewrite struct {
	barrier   sync.RWMutex
	admit     chan struct{}
	group     slotQueue
	syncSlots func() error
	failure   error
	mu        sync.Mutex
	file      *os.File
	next      uint32
	sequence  uint32
	pins      [doublewriteSlots]sync.Mutex
}

var (
	doublewriteMu sync.Mutex
	doublewrites  = map[string]*Doublewrite{}
)

func doublewriteSlotSize() int {
	return 4 + 4 + 4 + 4 + doublewritePathLen + PageSize + 4
}

// EnableDoublewrite opens datadir/xb_doublewrite and registers it for every
// tablespace file under that directory. A failure here means page writes are
// not crash-safe, so the caller must refuse to start.
func EnableDoublewrite(dataDir string) (*Doublewrite, error) {
	dataDir = filepath.Clean(dataDir)
	if dataDir == "" || dataDir == "." {
		return nil, fmt.Errorf("doublewrite requires a data directory")
	}
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, err
	}
	path := filepath.Join(dataDir, "xb_doublewrite")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	need := int64(doublewriteHeader + doublewriteSlots*doublewriteSlotSize())
	if info.Size() < need {
		if err := file.Truncate(need); err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	header := make([]byte, doublewriteHeader)
	copy(header, doublewriteMagic)
	binary.LittleEndian.PutUint32(header[8:], doublewriteSlots)
	binary.LittleEndian.PutUint32(header[12:], uint32(PageSize))
	if _, err := file.WriteAt(header, 0); err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return nil, err
	}
	dw := &Doublewrite{file: file, admit: make(chan struct{}, doublewriteSlots)}
	if _, err := dw.readSlots(); err != nil {
		_ = file.Close()
		return nil, err
	}
	doublewriteMu.Lock()
	previous := doublewrites[dataDir]
	doublewrites[dataDir] = dw
	doublewriteMu.Unlock()
	if previous != nil && previous != dw {
		_ = previous.Close()
	}
	return dw, nil
}

// ReleaseDoublewrite removes a registered buffer and closes it when it is still
// the buffer for that directory.
func ReleaseDoublewrite(dataDir string, dw *Doublewrite) {
	if dw == nil {
		return
	}
	dataDir = filepath.Clean(dataDir)
	doublewriteMu.Lock()
	current := doublewrites[dataDir]
	if current == dw {
		delete(doublewrites, dataDir)
	}
	doublewriteMu.Unlock()
	if current == dw {
		_ = dw.Close()
	}
}

// LookupDoublewrite finds the buffer registered for the tablespace file or one
// of its parent directories.
func LookupDoublewrite(filePath string) *Doublewrite {
	dir := filepath.Clean(filepath.Dir(filePath))
	doublewriteMu.Lock()
	defer doublewriteMu.Unlock()
	for i := 0; i < 4 && dir != "" && dir != string(filepath.Separator); i++ {
		if dw := doublewrites[dir]; dw != nil {
			return dw
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return nil
}

// Protect fsyncs a full page image before the tablespace write. The copy is
// the recovery source when the following .ibd write is torn.
func (d *Doublewrite) Protect(spaceID, pageNo uint32, filePath string, page []byte) error {
	release, err := d.protectUntilSynced(spaceID, pageNo, filePath, page)
	if err == nil {
		release()
	}
	return err
}

// A slot may not be reused while its tablespace write is still outstanding.
// Lock order is d.mu then pin. Releasing a pin never needs d.mu.
func (d *Doublewrite) protectUntilSynced(spaceID, pageNo uint32, filePath string, page []byte) (func(), error) {
	epoch, err := readEpoch(filePath)
	if err != nil {
		return nil, err
	}
	if len(page) != PageSize {
		return nil, fmt.Errorf("doublewrite page size %d", len(page))
	}
	return d.protectRun(spaceID, pageNo, filePath, page, epoch)
}

// Keep the single-page slot layout and sequence numbers. Hold all pins until
// the data file has been synced, even when the reservation wraps the ring.
func (d *Doublewrite) protectRun(spaceID, first uint32, filePath string, data []byte, epoch uint64) (func(), error) {
	return d.protectPages(spaceID, first, nil, filePath, data, epoch)
}

// Protect noncontiguous page numbers with one ordered reservation. The
// caller owns each target page latch through the data-file sync.
func (d *Doublewrite) protectPages(spaceID, first uint32, numbers []uint32, filePath string, data []byte, epoch uint64) (func(), error) {
	if d == nil {
		return nil, fmt.Errorf("doublewrite buffer is not open")
	}
	n := len(data) / PageSize
	if n < 1 || n > doublewriteSlots || len(data)%PageSize != 0 || (numbers != nil && len(numbers) != n) {
		return nil, fmt.Errorf("invalid doublewrite run size %d", len(data))
	}
	if len(filePath) == 0 || len(filePath) > doublewritePathLen || (epoch != 0 && len(filePath) > doublewritePathLen-8) {
		return nil, fmt.Errorf("invalid doublewrite path length %d", len(filePath))
	}
	// Bound allocations even if page cleaners outpace the disk.
	d.admit <- struct{}{}
	defer func() { <-d.admit }()
	d.barrier.RLock()
	defer d.barrier.RUnlock()
	width := doublewriteSlotSize()
	buf := make([]byte, width*n)
	for i := range n {
		slot := buf[i*width : (i+1)*width]
		binary.LittleEndian.PutUint32(slot[4:], spaceID)
		no := first + uint32(i)
		if numbers != nil {
			no = numbers[i]
		}
		binary.LittleEndian.PutUint32(slot[8:], no)
		binary.LittleEndian.PutUint32(slot[12:], uint32(len(filePath)))
		copy(slot[16:], filePath)
		if epoch != 0 {
			binary.LittleEndian.PutUint32(slot[12:], uint32(len(filePath))|1<<31)
			binary.LittleEndian.PutUint64(slot[16+doublewritePathLen-8:], epoch)
		}
		copy(slot[16+doublewritePathLen:], data[i*PageSize:(i+1)*PageSize])
	}
	return d.enqueueSlots(buf)
}
func (d *Doublewrite) persistSlots(buf []byte) (int, error) {
	width := doublewriteSlotSize()
	n := len(buf) / width
	if d.failure != nil {
		return 0, d.failure
	}
	if d.file == nil {
		return 0, fmt.Errorf("doublewrite buffer is closed")
	}
	start := int(d.next)
	seq := d.sequence
	for i := range n {
		d.pins[(start+i)%doublewriteSlots].Lock()
		seq++
		if seq < 2 {
			seq = 2
		}
		slot := buf[i*width : (i+1)*width]
		binary.LittleEndian.PutUint32(slot, seq)
		binary.LittleEndian.PutUint32(slot[width-4:], crc32.ChecksumIEEE(slot[:width-4]))
	}
	release := func() {
		for i := range n {
			d.pins[(start+i)%doublewriteSlots].Unlock()
		}
	}
	for offset := start; len(buf) > 0; offset = 0 {
		size := min(len(buf), (doublewriteSlots-offset)*width)
		if _, err := d.file.WriteAt(buf[:size], int64(doublewriteHeader+offset*width)); err != nil {
			release()
			return 0, fmt.Errorf("write doublewrite slots: %w", err)
		}
		buf = buf[size:]
	}
	syncFile := d.syncSlots
	if syncFile == nil {
		syncFile = d.file.Sync
	}
	if err := syncFile(); err != nil {
		release()
		return 0, fmt.Errorf("fsync doublewrite slots: %w", err)
	}
	d.sequence = seq
	d.next = uint32((start + n) % doublewriteSlots)
	return start, nil
}

type protectedPage struct {
	epoch uint64
	path  string
	no    uint32
}
type protectedImage struct {
	protectedPage
	seq   uint32
	index int
	data  []byte
}

// Only 32 consecutive serial numbers can coexist. Signed subtraction keeps
// comparisons ordered across a uint32 wrap. Legacy records sort first.
func newerSequence(a, b uint32) bool {
	if a < 2 || b < 2 {
		return a > b
	}
	return int32(a-b) > 0
}

// Caller holds d.mu or owns an unpublished handle. Validate the entire ring
// before modifying any target. Never replay a stale copy after a bad checksum.
func (d *Doublewrite) readSlots() ([]protectedImage, error) {
	var images []protectedImage
	for index := 0; index < doublewriteSlots; index++ {
		slot := make([]byte, doublewriteSlotSize())
		if _, err := d.file.ReadAt(slot, int64(doublewriteHeader+index*len(slot))); err != nil {
			return nil, err
		}
		seq := binary.LittleEndian.Uint32(slot)
		if seq == 0 {
			continue
		}
		end := len(slot) - 4
		page := slot[16+doublewritePathLen : end]
		input := slot[:end]
		if seq == 1 {
			input = page
		}
		if crc32.ChecksumIEEE(input) != binary.LittleEndian.Uint32(slot[end:]) {
			return nil, fmt.Errorf("doublewrite checksum mismatch at slot %d", index)
		}
		size := binary.LittleEndian.Uint32(slot[12:])
		var epoch uint64
		if size&(1<<31) != 0 {
			size &^= 1 << 31
			epoch = binary.LittleEndian.Uint64(slot[16+doublewritePathLen-8:])
			if size > doublewritePathLen-8 || epoch == 0 {
				return nil, fmt.Errorf("invalid versioned doublewrite slot %d", index)
			}
		}
		if size == 0 || size > doublewritePathLen {
			return nil, fmt.Errorf("invalid doublewrite path at slot %d", index)
		}
		key := protectedPage{epoch, string(slot[16 : 16+size]), binary.LittleEndian.Uint32(slot[8:])}
		images = append(images, protectedImage{protectedPage: key, seq: seq, index: index, data: page})
		if newerSequence(seq, d.sequence) {
			d.sequence = seq
			d.next = uint32(index+1) % doublewriteSlots
		}
	}
	return images, nil
}

// Retire copies before a file name or truncated page range is reused.
// Clearing the valid word is durable before the destructive operation.
func discardDoublewritePages(path string, first uint32) error {
	d := LookupDoublewrite(path)
	if d == nil {
		return nil
	}
	d.barrier.Lock()
	defer d.barrier.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.file == nil {
		return fmt.Errorf("doublewrite buffer is closed")
	}
	d.waitForWrites()
	images, err := d.readSlots()
	if err != nil {
		return err
	}
	changed := false
	for _, img := range images {
		if img.path != path || img.no < first {
			continue
		}
		if _, err := d.file.WriteAt([]byte{0, 0, 0, 0}, int64(doublewriteHeader+img.index*doublewriteSlotSize())); err != nil {
			return err
		}
		changed = true
	}
	if changed {
		return d.file.Sync()
	}
	return nil
}

// Restore runs at startup before tablespace clients begin normal I/O.
func Restore(dataDir string) error {
	doublewriteMu.Lock()
	dw := doublewrites[filepath.Clean(dataDir)]
	doublewriteMu.Unlock()
	if dw == nil {
		opened, err := EnableDoublewrite(dataDir)
		if err != nil {
			return err
		}
		dw = opened
	}
	dw.barrier.Lock()
	defer dw.barrier.Unlock()
	dw.mu.Lock()
	defer dw.mu.Unlock()
	if dw.file == nil {
		return fmt.Errorf("doublewrite buffer is closed")
	}
	dw.waitForWrites()
	images, err := dw.readSlots()
	if err != nil {
		return err
	}
	sort.SliceStable(images, func(i, j int) bool { return newerSequence(images[i].seq, images[j].seq) })
	seen := make(map[protectedPage]bool)
	for _, img := range images {
		if seen[img.protectedPage] {
			continue
		}
		seen[img.protectedPage] = true
		epoch, err := readEpoch(img.path)
		if err != nil {
			return err
		}
		if epoch != img.epoch {
			if epoch == 0 {
				if _, err := os.Stat(img.path); !os.IsNotExist(err) {
					return fmt.Errorf("missing doublewrite target epoch for %s", img.path)
				}
			}
			continue
		}
		if img.seq == 1 {
			// V1 had no chronological order. Preserve any intact matching
			// image; refuse to guess if several different versions exist.
			var alternatives [][]byte
			for _, other := range images {
				if other.protectedPage == img.protectedPage && !bytes.Equal(other.data, img.data) {
					alternatives = append(alternatives, other.data)
				}
			}
			if len(alternatives) > 0 {
				f, err := os.Open(img.path)
				if os.IsNotExist(err) {
					continue
				}
				if err != nil {
					return err
				}
				current := make([]byte, PageSize)
				_, err = f.ReadAt(current, int64(img.no)*PageSize)
				_ = f.Close()
				match := bytes.Equal(current, img.data)
				for _, other := range alternatives {
					match = match || bytes.Equal(current, other)
				}
				if err != nil || !match {
					return fmt.Errorf("ambiguous legacy doublewrite images for %s:%d", img.path, img.no)
				}
				continue
			}
		}
		if err := restorePageIfTorn(img.path, img.no, img.data); err != nil {
			return err
		}
	}
	return nil
}

// d.mu prevents new reservations until all existing writes have drained.
func (d *Doublewrite) waitForWrites() {
	for i := range d.pins {
		d.pins[i].Lock()
		d.pins[i].Unlock()
	}
}

func restorePageIfTorn(path string, pageNo uint32, page []byte) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()
	current := make([]byte, PageSize)
	offset := int64(pageNo) * int64(PageSize)
	n, err := file.ReadAt(current, offset)
	if err != nil || n != PageSize || crc32.ChecksumIEEE(current) != crc32.ChecksumIEEE(page) {
		if _, err := file.WriteAt(page, offset); err != nil {
			return fmt.Errorf("restore page %s:%d: %w", path, pageNo, err)
		}
		if err := file.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// Close releases the buffer file. Callers that still have the buffer registered
// must drop the registry entry themselves before closing.
func (d *Doublewrite) Close() error {
	if d == nil {
		return nil
	}
	d.barrier.Lock()
	defer d.barrier.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.file == nil {
		return nil
	}
	d.waitForWrites()
	err := d.file.Close()
	d.file = nil
	return err
}
