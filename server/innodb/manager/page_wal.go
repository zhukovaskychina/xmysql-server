package manager

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const (
	pageLogLimit     = 64 << 20
	pageLogSoftLimit = pageLogLimit * 3 / 4
	pageLogReclaim   = pageLogLimit / 16
)

// gate covers group publication and all writes of committed tree images. A checkpoint or
// destructive DDL takes it exclusively. No tree latch is acquired under it.
type pageWAL struct {
	pending                            []unifiedSummary
	unifiedGroups, unifiedTransactions uint64
	syncFile                           func(*os.File) error // optional sync implementation, installed before use
	reserve                            logReserve
	treeIO                             [64]sync.Mutex
	rawMu                              sync.Mutex // opaque pages have no shared pageLSN or tree latch
	gate                               sync.RWMutex
	mu                                 sync.Mutex // append order, LSN reservation and failure state
	syncMu                             sync.Mutex // concurrent appenders can share a single fsync
	path                               string
	file                               *os.File
	segments                           []pageSegment // oldest to newest, last is the append target
	headSkip                           int64         // retired frame bytes in the oldest segment
	segmentTarget                      int64
	bases                              deltaBases
	deltaWindow, windowUsed            int
	deltaGroups, deltaBytesSaved       uint64
	storage                            *StorageManager
	mtrs                               *MTRManager
	dirty                              map[uint32]bool
	size                               int64
	appendedBytes                      uint64 // cumulative physical frame bytes, independent of retirement
	written, durable                   uint64
	checkpoint                         uint64              // last complete group retired from the page stream
	groups                             []pageGroupBoundary // append order since startup replay or last checkpoint
	syncs, replayed, skipped           uint64
	failure                            error
}

func openPageWAL(dir string) (*pageWAL, error) {
	w := &pageWAL{deltaWindow: deltaRestart, segmentTarget: pageSegmentTarget, path: filepath.Join(dir, "mtr.wal"), dirty: map[uint32]bool{}, mtrs: NewMTRManager(&MTRConfig{MaxLogEntries: maxFramePages})}
	f, err := os.OpenFile(w.path, os.O_RDWR, 0600)
	if os.IsNotExist(err) {
		for slot := range pageSegmentSlots {
			if _, e := os.Lstat(w.segmentPath(slot)); !os.IsNotExist(e) {
				return nil, errors.New("missing page WAL manifest with existing segment files")
			}
		}
		return w, nil
	}
	if err != nil {
		return nil, err
	}
	var magic [4]byte
	if _, err = f.ReadAt(magic[:], 0); err == nil && string(magic[:]) == "XWR2" {
		defer f.Close()
		if err := w.readManifest(f); err != nil {
			return nil, err
		}
		high, err := w.scanSegments(nil)
		if err != nil {
			return nil, err
		}
		w.written, w.durable = high, high
		return w, nil
	}
	high, err := w.scanLegacyLog(f, nil)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err = f.Seek(st.Size(), 0); err != nil {
		_ = f.Close()
		return nil, err
	}
	w.file, w.size, w.written, w.durable = f, st.Size(), high, high
	return w, nil
}

func (w *pageWAL) closeFile() error {
	if w.file == nil {
		return nil
	}
	err := errors.Join(w.reserve.trim(w.file), w.file.Close())
	w.file = nil
	return err
}

func (w *pageWAL) failLocked(err error) error {
	if w.failure == nil {
		w.failure = fmt.Errorf("physical redo requires restart: %w", err)
	}
	return w.failure
}

func (w *pageWAL) status() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failure
}

// PageRedoError reports failures for which proceeding could expose a partial
// structural update. Only startup replay can clear such a failure.
func (r *RedoLogManager) PageRedoError() error {
	if r == nil || r.pages == nil {
		return nil
	}
	return r.pages.status()
}

// BindPageRedo is called once during startup, after doublewrite repair and
// before opening an index. A failed recovery must never fall back to no-WAL.
func (sm *StorageManager) BindPageRedo(r *RedoLogManager) error {
	if r == nil || r.pages == nil || r.closed.Load() {
		return errors.New("invalid page redo manager")
	}
	if sm.pageRedo != nil && !sm.pageRedo.closed.Load() {
		return errors.New("page redo already bound")
	}
	w := r.pages
	w.gate.Lock()
	defer w.gate.Unlock()
	if w.storage != nil || r.closed.Load() {
		return errors.New("page redo already in use or closed")
	}
	if sm.GetBufferPoolManager() == nil || sm.spaceMgr == nil {
		return errors.New("page recovery requires storage")
	}
	sm.GetBufferPoolManager().discardTreeFrames()
	sm.pageRedo, w.storage = r, sm
	sm.GetBufferPoolManager().pageWriter.Store(sm)
	sm.GetBufferPoolManager().pageLog.Store(r)
	if w.size <= walPreamble {
		if len(w.segments) > 0 {
			// Crash after manifest publication but before the first complete append.
			w.mu.Lock()
			defer w.mu.Unlock()
			if err := w.checkpointSegments(w.checkpoint, 0, 0); err != nil {
				return w.failLocked(err)
			}
		}
		return nil
	}
	bpm := sm.GetBufferPoolManager()
	err := w.replayPageLog(func(name string, space, no uint32, b []byte, tree bool) error {
		sp, err := sm.spaceMgr.GetSpace(space)
		if err == nil && replacedWALSpace(name, sp) {
			w.skipped++
			return nil
		}
		if err != nil || walSpaceKey(sp) != name {
			return fmt.Errorf("WAL tablespace mismatch for %q (%d): %v", name, space, err)
		}
		w.dirty[space] = true
		old, err := bpm.storage.ReadPage(space, no)
		if err != nil {
			return fmt.Errorf("read redo target %d:%d: %w", space, no, err)
		}
		bpm.lruCache.Remove(space, no)
		if bytes.Equal(old, b) || (tree && verifyImage(old, no) == nil && pageField(old, 34) == space && imageLSN(old) >= imageLSN(b)) {
			w.skipped++
			return nil
		}
		w.replayed++
		return bpm.storage.WritePage(space, no, b)
	})
	if err != nil {
		return w.failLocked(err)
	}
	return w.checkpointLocked()
}

// CheckpointPages drains all groups in flight. Only a durable replacement
// preamble permits reuse of log space, including when redo.log is empty.
func (r *RedoLogManager) CheckpointPages() error {
	w := r.pages
	if w == nil {
		return nil
	}
	w.gate.Lock()
	defer w.gate.Unlock()
	if r.closed.Load() {
		return os.ErrClosed
	}
	return w.checkpointLocked()
}

func (w *pageWAL) checkpointLocked() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failure != nil {
		return w.failure
	}
	if w.size <= walPreamble {
		return nil
	}
	if w.storage == nil {
		return errors.New("page WAL recovery required before checkpoint")
	}
	if err := w.drainTreeLocked(nil, 0); err != nil {
		return err
	}
	return w.retireGroupsLocked(len(w.groups), w.size-walPreamble, w.durable)
}

// Serialize assignment and append, but release mu during fsync. Callers
// arriving during fsync wait for an fsync that covers their own end LSN.
func (w *pageWAL) appendGroup(r *RedoLogManager, space uint32, name string, m *MiniTransaction, tree bool, batch *unifiedBatch) (uint64, uint64, error) {
	w.mu.Lock()
	// Rotation closes the old descriptor. Follow syncUntil's lock order and
	// recheck after dropping mu, since a competing writer may rotate first.
	if w.needsSegment() {
		w.mu.Unlock()
		w.syncMu.Lock()
		defer w.syncMu.Unlock()
		w.mu.Lock()
	}
	defer w.mu.Unlock()
	if w.failure != nil {
		return 0, 0, w.failure
	}
	first, last := r.lsnManager.AllocateLSNRange(uint64(len(m.logEntries)))
	if uint64(first) <= w.written || last < first {
		return 0, 0, w.failLocked(errors.New("LSN exhausted"))
	}
	if w.needsSegment() {
		if err := w.rotateSegment(uint64(first)); err != nil {
			return 0, 0, w.failLocked(err)
		}
	}
	b, depends := w.encodeGroup(name, m.logEntries, uint64(first), uint64(last), tree)
	imageSize := len(b)
	if batch != nil {
		b = batch.frame(b, name)
	}
	if _, err := w.file.Write(b); err != nil {
		return 0, 0, w.failLocked(err)
	}
	seg := &w.segments[len(w.segments)-1]
	seg.size += int64(len(b))
	if err := w.reserve.extend(w.file, walPreamble+seg.size, int(min(int64(len(logPad)), w.segmentTarget-seg.size))); err != nil {
		return 0, 0, w.failLocked(err)
	}
	seg.last = uint64(last)
	w.written = uint64(last)
	if batch != nil {
		batch.lsn = uint64(last)
		w.pending = append(w.pending, batch.unifiedSummary)
	}
	w.size += int64(len(b))
	w.appendedBytes += uint64(len(b))
	if depends != 0 {
		w.deltaGroups++
		w.deltaBytesSaved += uint64(frameHeader + len(name) + 8 + PAGE_SIZE + frameFooter - imageSize)
	}
	w.groups = append(w.groups, pageGroupBoundary{last: uint64(last), size: int64(len(b)), space: space, depends: depends})
	w.dirty[space] = true
	return uint64(first), uint64(last), nil
}

func (w *pageWAL) syncUntil(lsn uint64) error {
	// A later group can be syncing while our prefix is already durable.
	w.mu.Lock()
	if w.failure != nil || w.durable >= lsn {
		err := w.failure
		w.mu.Unlock()
		return err
	}
	w.mu.Unlock()
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	w.mu.Lock()
	if w.failure != nil || w.durable >= lsn {
		err := w.failure
		w.mu.Unlock()
		return err
	}
	through := w.written
	w.mu.Unlock()
	syncFile := w.syncFile
	if syncFile == nil {
		syncFile = syncLogData
	}
	start := time.Now()
	err := syncFile(w.file)
	w.reserve.observe(time.Since(start))
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil {
		return w.failLocked(err)
	}
	w.syncs++
	w.durable = through
	return w.failure
}

func (idx *EnhancedBTreeIndex) publishLogged(images map[uint32][]byte) error {
	r := idx.storageManager.pageRedo
	space := idx.metadata.SpaceID
	return r.publishPages(space, idx.GetRootPageNo(), images, true, nil)
}

// WritePageGroup commits opaque images together. The caller serializes
// ownership of these pages against index allocation and deallocation.
func (sm *StorageManager) WritePageGroup(space uint32, images map[uint32][]byte) error {
	bpm := sm.GetBufferPoolManager()

	if sm.pageRedo == nil {
		for no, b := range images {
			if err := bpm.storage.WritePage(space, no, b); err != nil {
				return err
			}
		}
		return nil
	}
	w := sm.pageRedo.pages
	w.rawMu.Lock()
	defer w.rawMu.Unlock()
	return sm.pageRedo.publishPages(space, 0, images, false, nil)
}

func (r *RedoLogManager) publishPages(space, root uint32, images map[uint32][]byte, tree bool, batch *unifiedBatch) error {
	w := r.pages
	w.mu.Lock()
	full := w.size >= pageLogLimit
	w.mu.Unlock()
	capacity := 0
	if tree {
		bpm := w.storage.GetBufferPoolManager()
		capacity = int(bpm.config.PoolSize)
		if !full {
			full = bpm.treeCount.Load() >= int64(capacity)
		}
	}
	if full {
		if err := r.relievePagePressure(pageLogLimit, capacity); err != nil {
			return err
		}
	}
	w.gate.RLock()
	defer w.gate.RUnlock()
	if r.closed.Load() {
		return os.ErrClosed
	}
	sp, err := w.storage.spaceMgr.GetSpace(space)
	if err != nil {
		return err
	}
	name := walSpaceKey(sp)
	if len(name) == 0 || len(name) > maxSpaceName || len(images) == 0 || len(images) > maxFramePages {
		return errors.New("invalid page WAL group size or tablespace")
	}

	ids := make([]uint32, 0, len(images))
	for no := range images {
		if !tree || no != root {
			ids = append(ids, no)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if tree {
		if _, ok := images[root]; ok {
			ids = append(ids, root)
		}
	}
	m := w.mtrs.BeginMTR(0)
	defer w.mtrs.AbortMTR(m)
	for _, no := range ids {
		b := images[no]
		if len(b) != PAGE_SIZE || (tree && (verifyImage(b, no) != nil || pageField(b, 34) != space)) {
			return fmt.Errorf("invalid MTR page %d:%d", space, no)
		}
		if !tree {
			if _, pending := w.storage.GetBufferPoolManager().pendingTree(space, no); pending {
				return fmt.Errorf("opaque write conflicts with logged tree page %d:%d", space, no)
			}
			// A bad address must fail before the durable commit point.
			if _, err = w.storage.GetBufferPoolManager().storage.ReadPage(space, no); err != nil {
				return err
			}
		}
		if err = m.AddLogEntry(RedoLogEntry{Type: LOG_TYPE_PAGE_MODIFY, PageID: uint64(space)<<32 | uint64(no), Data: b}); err != nil {
			return err
		}
	}
	if err = m.Prepare(); err != nil {
		return err
	}
	first, last, err := w.appendGroup(r, space, name, m, tree, batch)
	if err != nil {
		return err
	}
	if batch != nil {
		batch.openNextBatch()
	}
	if err = w.syncUntil(last); err != nil {
		return err
	}
	if batch != nil {
		w.mu.Lock()
		w.unifiedGroups++
		w.unifiedTransactions += uint64(len(batch.tickets))
		w.mu.Unlock()
	}
	if err = w.mtrs.commitPrepared(m, first, last); err == nil {
		for _, entry := range m.logEntries {
			if tree {
				err = w.storage.GetBufferPoolManager().publishTreeFrame(w, first, entry)
			} else {
				err = w.storage.GetBufferPoolManager().storage.WritePage(space, uint32(entry.PageID), entry.Data)
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.failLocked(fmt.Errorf("MTR %d-%d durable, page publication failed: %w", first, last, err))
	}
	return nil
}
