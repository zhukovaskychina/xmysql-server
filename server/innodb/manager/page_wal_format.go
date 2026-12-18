package manager

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

// The page stream shares the transaction redo LSN allocator. Its independent
// checkpoint is either a legacy XWL1 preamble or an XWR2 segment manifest.
// Each image is prefixed with its little-endian (space << 32 | page).
// RAW1 preserves opaque page bytes. MTR1 stamps and validates XBP2 images.
const (
	walPreamble   = 16 // XWL1 | checkpoint | CRC32C
	frameHeader   = 32 // MTR1 | count | first | last | name length | CRC32C
	frameFooter   = 8  // CRC32C(header + name + images) | END1
	maxFramePages = 4096
	maxSpaceName  = 4096
)

func walSum(b []byte) uint32   { return crc32.Checksum(b, treeChecksum) }
func imageLSN(b []byte) uint64 { return binary.LittleEndian.Uint64(b[16:24]) }

func replaceSynced(path string, data []byte) error {
	return replaceSyncedWith(path, func(f *os.File) error {
		_, err := f.Write(data)
		return err
	})
}

func replaceSyncedWith(path string, write func(*os.File) error) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".redo-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = write(f)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func resetPageLog(path string, high uint64) error {
	return replaceSynced(path, pageLogHeader("XWL1", high))
}

func pageLogHeader(magic string, lsn uint64) []byte {
	var h [walPreamble]byte
	copy(h[:], magic)
	binary.LittleEndian.PutUint64(h[4:], lsn)
	putField(h[:], 12, walSum(h[:12]))
	return h[:]
}

func encodePageGroup(name string, entries []RedoLogEntry, first, last uint64, tree bool) []byte {
	b := make([]byte, frameHeader+len(name)+len(entries)*(8+PAGE_SIZE)+frameFooter)
	if tree {
		copy(b, "MTR1")
	} else {
		copy(b, "RAW1")
	}
	putField(b, 4, uint32(len(entries)))
	binary.LittleEndian.PutUint64(b[8:], first)
	binary.LittleEndian.PutUint64(b[16:], last)
	putField(b, 24, uint32(len(name)))
	putField(b, 28, walSum(b[:28]))
	pos := frameHeader + copy(b[frameHeader:], name)
	for i := range entries {
		entries[i].LSN = first + uint64(i)
		p := entries[i].Data
		binary.LittleEndian.PutUint64(b[pos:], entries[i].PageID)
		pos += 8
		if tree {
			stampTreeLSN(p, last)
		}
		pos += copy(b[pos:], p)
	}
	putField(b, pos, walSum(b[:pos]))
	copy(b[pos+4:], "END1")
	return b
}

type pageVisitor func(name string, space, no uint32, image []byte, tree bool) error

// Open has already validated the complete stream. During the replay pass
// validate each delta again but write only the last image of a consecutive
// run at the same address and generation. Never reorder across RAW1 or
// another page, including the children/root boundary in a split.
func (w *pageWAL) replayPageLog(visit pageVisitor) error {
	var pending []byte
	var name string
	var space, no uint32
	flush := func() error {
		if pending == nil {
			return nil
		}
		err := visit(name, space, no, pending, true)
		pending = nil
		return err
	}
	accept := func(key string, s, p uint32, image []byte, tree bool) error {
		if pending != nil && tree && key == name && s == space && p == no {
			w.skipped++
			pending = image
			return nil
		}
		if err := flush(); err != nil {
			return err
		}
		if !tree {
			return visit(key, s, p, image, false)
		}
		name, space, no, pending = key, s, p, image
		return nil
	}
	var err error
	if len(w.segments) > 0 {
		_, err = w.scanSegments(accept)
	} else {
		_, err = w.scanLegacyLog(w.file, accept)
	}
	if err != nil {
		return err
	}
	return flush()
}

func (w *pageWAL) scanLegacyLog(f *os.File, visit pageVisitor) (uint64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	var h [frameHeader]byte
	if _, err := io.ReadFull(f, h[:walPreamble]); err != nil {
		return 0, fmt.Errorf("page WAL preamble: %w", err)
	}
	if string(h[:4]) != "XWL1" || pageField(h[:], 12) != walSum(h[:12]) {
		return 0, fmt.Errorf("invalid page WAL preamble")
	}
	high := binary.LittleEndian.Uint64(h[4:])
	if visit == nil {
		w.checkpoint = high
	}
	return w.scanPageFrames(f, visit, walPreamble, high, 0, walPreamble)
}

func (w *pageWAL) scanPageFrames(f *os.File, visit pageVisitor, offset int64, high, expectedFirst uint64, repairFrom int64) (uint64, error) {
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return 0, err
	}
	var h [frameHeader]byte
	var bases deltaBases
	tail := func() (uint64, error) {
		if visit != nil || repairFrom == 0 || offset < repairFrom {
			return 0, fmt.Errorf("unexpected truncated page WAL at %d", offset)
		}
		if err := f.Truncate(offset); err != nil {
			return 0, err
		}
		return high, f.Sync()
	}
	for {
		_, err := io.ReadFull(f, h[:])
		if err == io.EOF {
			return high, nil
		}
		if err == io.ErrUnexpectedEOF {
			return tail()
		}
		if err != nil {
			return 0, err
		}
		if h[0] == padByte && repairFrom > 0 && offset >= repairFrom {
			if err := checkReservedTail(f, offset); err != nil {
				return 0, err
			}
			return tail()
		}
		count, n := pageField(h[:], 4), pageField(h[:], 24)
		first, last := binary.LittleEndian.Uint64(h[8:]), binary.LittleEndian.Uint64(h[16:])
		magic := string(h[:4])
		tree := magic == "MTR1"
		if pageField(h[:], 28) != walSum(h[:28]) || n == 0 || n > maxSpaceName || first <= high || (expectedFirst != 0 && first != expectedFirst) || last < first {
			return 0, fmt.Errorf("invalid page WAL frame at %d", offset)
		}
		var size int
		switch magic {
		case "UPD1":
			if first != last || count < 8+deltaHeader+unifiedMemberHeader || count > maxUnifiedBody {
				return 0, fmt.Errorf("invalid unified WAL header at %d", offset)
			}
			size = int(count)
		case "MTR1", "RAW1":
			if count == 0 || count > maxFramePages || last-first != uint64(count-1) {
				return 0, fmt.Errorf("invalid page WAL count at %d", offset)
			}
			size = int(count) * (PAGE_SIZE + 8)
		case "DLT1":
			if first != last || count < deltaHeader || count >= PAGE_SIZE+8 {
				return 0, fmt.Errorf("invalid page delta header at %d", offset)
			}
			size = int(count)
		default:
			return 0, fmt.Errorf("unknown page WAL frame at %d", offset)
		}
		body := make([]byte, int(n)+size+frameFooter)
		_, err = io.ReadFull(f, body)
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return tail()
		}
		if err != nil {
			return 0, err
		}
		end := len(body) - frameFooter
		if string(body[end+4:]) != "END1" || pageField(body, end) != crc32.Update(walSum(h[:]), treeChecksum, body[:end]) {
			return 0, fmt.Errorf("page WAL checksum mismatch at %d", offset)
		}
		name := string(body[:n])
		high = last
		expectedFirst = 0
		offset += int64(frameHeader + len(body))
		if magic == "UPD1" {
			summary, image, err := decodeUnified(body[n:end], last)
			if err != nil {
				return 0, fmt.Errorf("unified WAL at LSN %d: %w", last, err)
			}
			if visit == nil {
				w.pending = append(w.pending, summary)
			}
			body, n, end = image, 0, len(image)
			tree, count = true, 1
			if len(image) < PAGE_SIZE+8 {
				magic = "DLT1"
			}
		}
		if magic == "DLT1" {
			if err := bases.apply(name, body[n:end], last, visit); err != nil {
				return 0, err
			}
			continue
		}
		if !tree || count != 1 {
			clear(bases[:])
		}
		seen := make(map[uint32]bool, count)
		space := pageField(body[n:], 4)
		for pos := int(n); pos < end; pos += PAGE_SIZE + 8 {
			id := binary.LittleEndian.Uint64(body[pos:])
			no := uint32(id)
			start := pos + 8
			image := body[start : start+PAGE_SIZE : start+PAGE_SIZE]
			if seen[no] || uint32(id>>32) != space || (tree && (pageField(image, 4) != no || pageField(image, 34) != space || imageLSN(image) != last || verifyImage(image, no) != nil)) {
				return 0, fmt.Errorf("invalid page WAL image at %d page %d", offset, no)
			}
			seen[no] = true
			if tree && count == 1 {
				bases.remember(id, name, image)
			}
			if visit != nil {
				if err = visit(name, space, no, image, tree); err != nil {
					return 0, err
				}
			}
		}
	}
}
