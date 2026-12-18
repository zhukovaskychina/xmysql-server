package manager

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
)

// A segment accepts one whole group beyond the target. At most one
// partially retired head and one new tail are needed beyond the watermark.
// Writers already admitted during a burst can extend the tail, never
// overwrite a live slot. The next writer rechecks pressure under the gate.
const (
	pageSegmentSlots  = 18 // XWR2 on-disk modulus, independent of runtime thresholds
	pageSegmentTarget = 4 << 20
	manifestBase      = 32 // magic, count, checkpoint, skip, first slot, trailing CRC
	manifestEntry     = 24 // first LSN, last LSN, frame bytes
)

type pageSegment struct {
	slot        int
	first, last uint64
	size        int64 // excludes the header, includes any skipped prefix
}

func (w *pageWAL) segmentPath(slot int) string { return fmt.Sprintf("%s.%02d", w.path, slot) }

func (w *pageWAL) needsSegment() bool {
	n := len(w.segments)
	return n == 0 || (n < pageSegmentSlots && w.segments[n-1].size >= w.segmentTarget)
}

// The manifest is the sole authority for live slots. Publish it only after
// the old tail and the new segment identity are durable. Orphans left by a
// crash before publication are ignored and can be replaced on the next lap.
func (w *pageWAL) rotateSegment(first uint64) error {
	if w.written > w.durable {
		if err := w.file.Sync(); err != nil {
			return err
		}
		w.durable = w.written
		w.syncs++
	}
	if err := w.closeFile(); err != nil {
		return err
	}
	if w.size == 0 {
		// Install an empty checkpoint before creating the first slot. A missing
		// manifest with existing slots must never be mistaken for a fresh DB.
		if err := resetPageLog(w.path, w.checkpoint); err != nil {
			return err
		}
		w.size = walPreamble
	}
	slot := 0
	if n := len(w.segments); n != 0 {
		slot = (w.segments[n-1].slot + 1) % pageSegmentSlots
	}
	path := w.segmentPath(slot)
	if err := replaceSynced(path, pageLogHeader("XWS2", first)); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Seek(walPreamble, 0); err != nil {
		_ = f.Close()
		return err
	}
	segments := append(w.segments, pageSegment{slot: slot, first: first})
	if err = w.writeManifest(w.checkpoint, w.headSkip, segments); err != nil {
		_ = f.Close()
		return err
	}
	w.segments, w.file = segments, f
	w.resetDeltas()
	return nil
}

// The gate is held exclusively and every retired space has been synced.
// A partial checkpoint changes only the manifest, never the retained files.
func (w *pageWAL) checkpointSegments(high uint64, retired, remaining int64) error {
	drop := len(w.segments)
	var skip int64
	if remaining == 0 {
		if err := w.closeFile(); err != nil {
			return err
		}
		if err := resetPageLog(w.path, high); err != nil {
			return err
		}
	} else {
		skip = w.headSkip + retired
		drop = 0
		for drop < len(w.segments) && skip >= w.segments[drop].size {
			skip -= w.segments[drop].size
			drop++
		}
		if drop == len(w.segments) {
			return errors.New("page WAL checkpoint past tail")
		}
		if err := w.writeManifest(high, skip, w.segments[drop:]); err != nil {
			return err
		}
	}
	// Unlink only after publishing the checkpoint. If cleanup fails, the
	// unreferenced file is harmless and will be replaced on slot reuse.
	for _, s := range w.segments[:drop] {
		_ = os.Remove(w.segmentPath(s.slot))
	}
	w.segments = w.segments[drop:]
	w.headSkip = skip
	return nil
}

func (w *pageWAL) writeManifest(checkpoint uint64, skip int64, segments []pageSegment) error {
	b := make([]byte, manifestBase+manifestEntry*len(segments))
	copy(b, "XWR2")
	putField(b, 4, uint32(len(segments)))
	binary.LittleEndian.PutUint64(b[8:], checkpoint)
	binary.LittleEndian.PutUint64(b[16:], uint64(skip))
	putField(b, 24, uint32(segments[0].slot))
	for i, s := range segments {
		p := b[28+i*manifestEntry:]
		binary.LittleEndian.PutUint64(p, s.first)
		binary.LittleEndian.PutUint64(p[8:], s.last)
		binary.LittleEndian.PutUint64(p[16:], uint64(s.size))
	}
	putField(b, len(b)-4, walSum(b[:len(b)-4]))
	return replaceSynced(w.path, b)
}

func (w *pageWAL) readManifest(f *os.File) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() < manifestBase+manifestEntry || st.Size() > manifestBase+pageSegmentSlots*manifestEntry {
		return errors.New("invalid page WAL manifest length")
	}
	b := make([]byte, int(st.Size()))
	if _, err = f.ReadAt(b, 0); err != nil {
		return err
	}
	count, slot := int(pageField(b, 4)), int(pageField(b, 24))
	if count <= 0 || count > pageSegmentSlots || slot < 0 || slot >= pageSegmentSlots || len(b) != manifestBase+count*manifestEntry || pageField(b, len(b)-4) != walSum(b[:len(b)-4]) {
		return errors.New("invalid page WAL manifest")
	}
	w.checkpoint = binary.LittleEndian.Uint64(b[8:])
	w.headSkip = int64(binary.LittleEndian.Uint64(b[16:]))
	for i := range count {
		p := b[28+i*manifestEntry:]
		s := pageSegment{slot: (slot + i) % pageSegmentSlots, first: binary.LittleEndian.Uint64(p), last: binary.LittleEndian.Uint64(p[8:]), size: int64(binary.LittleEndian.Uint64(p[16:]))}
		if s.first == 0 || s.size < 0 || (s.size == 0 && (i != count-1 || s.last != 0)) || (s.size > 0 && s.last < s.first) {
			return errors.New("invalid page WAL segment bounds")
		}
		w.segments = append(w.segments, s)
	}
	first := w.segments[0]
	if w.headSkip < 0 || (w.headSkip > 0 && (w.headSkip >= first.size || first.first > w.checkpoint)) {
		return errors.New("invalid page WAL head offset")
	}
	return nil
}

// At rotation a sealed segment has an exact size and end LSN. For the
// appendable segment these fields are lower bounds from the last checkpoint.
// The first pass validates the entire chain before replay mutates any page.
func (w *pageWAL) scanSegments(visit pageVisitor) (uint64, error) {
	high := w.checkpoint
	size := int64(walPreamble) - w.headSkip
	for i, s := range w.segments {
		skip := int64(0)
		if i == 0 {
			skip = w.headSkip
		}
		tail := i == len(w.segments)-1
		flags := os.O_RDONLY
		if tail && visit == nil {
			flags = os.O_RDWR
		}
		f, err := os.OpenFile(w.segmentPath(s.slot), flags, 0)
		if err != nil {
			return 0, err
		}
		end, n, err := w.scanSegment(f, s, high, skip, tail && visit == nil, visit)
		closeErr := f.Close()
		if err != nil {
			return 0, fmt.Errorf("page WAL segment %d: %w", s.slot, err)
		}
		if closeErr != nil {
			return 0, closeErr
		}
		if visit == nil {
			w.segments[i].size = n
			if n > 0 {
				w.segments[i].last = end
			}
		}
		high = end
		size += n
	}
	if visit == nil {
		w.size = size
	}
	return high, nil
}

func (w *pageWAL) scanSegment(f *os.File, s pageSegment, high uint64, skip int64, active bool, visit pageVisitor) (uint64, int64, error) {
	var h [walPreamble]byte
	if _, err := f.ReadAt(h[:], 0); err != nil {
		return 0, 0, err
	}
	if string(h[:4]) != "XWS2" || pageField(h[:], 12) != walSum(h[:12]) || binary.LittleEndian.Uint64(h[4:]) != s.first {
		return 0, 0, errors.New("invalid segment identity")
	}
	st, err := f.Stat()
	if err != nil {
		return 0, 0, err
	}
	n := st.Size() - walPreamble
	if n < s.size || (!active && n != s.size) {
		return 0, 0, errors.New("invalid segment length")
	}
	expected := s.first
	if skip != 0 {
		expected = 0
	} else if expected <= high {
		return 0, 0, errors.New("nonmonotonic segment LSN")
	}
	var repairFrom int64
	if active {
		repairFrom = walPreamble + s.size
	}
	end, err := w.scanPageFrames(f, visit, walPreamble+skip, high, expected, repairFrom)
	if err != nil {
		return 0, 0, err
	}
	if active {
		st, err = f.Stat()
		if err != nil {
			return 0, 0, err
		}
		n = st.Size() - walPreamble
	}
	if n < s.size || (n > 0 && (end <= high || end < s.last || (n == s.size && end != s.last))) {
		return 0, 0, errors.New("invalid segment end")
	}
	return end, n, nil
}
