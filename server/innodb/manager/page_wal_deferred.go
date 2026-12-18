package manager

import (
	"bytes"
	"fmt"
	"sort"
	"sync/atomic"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/buffer_pool"
)

// A tree after-image already has a durable MTR. It must never be logged
// again as a RAW1 page by the generic dirty-page writer. The buffer pool
// retains it across LRU eviction. Replacements get a new frame identity.
type loggedTreeFrame struct {
	wal       *pageWAL
	page      *buffer_pool.BufferPage
	oldestLSN uint64 // first LSN of the oldest unflushed MTR touching this page
	sequence  uint64 // WAL entry order, including root-last within a group
	endLSN    uint64
}

// The caller owns the tree write latch (or leaf reservation) and WAL gate
// through publication. Cache admission cannot require a disk write.
func (bpm *OptimizedBufferPoolManager) publishTreeFrame(w *pageWAL, first uint64, entry RedoLogEntry) error {
	id := entry.PageID
	space, no := uint32(id>>32), uint32(id)
	lock := bpm.loadLock(space, no)
	lock.Lock()
	defer lock.Unlock()

	p := buffer_pool.NewBufferPageWithContent(space, no, entry.Data)
	lsn := imageLSN(entry.Data)
	p.SetLSN(lsn)
	p.MarkDirty()
	d := bpm.shardFor(id)
	d.dirtyMutex.Lock()
	if old, ok := d.treeDirty[id]; ok {
		first = min(first, old.oldestLSN)
	} else {
		bpm.treeCount.Add(1)
	}
	if e := d.dirtyPageList[id]; e != nil {
		old := e.Value.(*buffer_pool.BufferPage)
		old.SetDirty(false)
		e.Value = p
		d.dirtyOrder.MoveToBack(e)
	} else {
		bpm.trackDirtyLocked(p)
	}
	atomic.AddUint64(&bpm.stats.treePublished, 1)
	d.treeDirty[id] = loggedTreeFrame{wal: w, page: p, oldestLSN: first, sequence: entry.LSN, endLSN: lsn}
	d.dirtyMutex.Unlock()
	bpm.prefetched.Delete(id)
	if err := bpm.lruCache.Set(space, no, buffer_pool.NewBufferBlock(p)); err != nil {
		bpm.lruCache.Remove(space, no)
		if err != buffer_pool.ErrAllFramesPinned {
			return err
		}
	}
	return nil
}

func (bpm *OptimizedBufferPoolManager) pendingTree(space, no uint32) (loggedTreeFrame, bool) {
	d := bpm.shardFor(makePageID(space, no))
	d.dirtyMutex.RLock()
	frame, ok := d.treeDirty[makePageID(space, no)]
	d.dirtyMutex.RUnlock()
	return frame, ok
}

// Logical reads include unflushed roots, free-list nodes and siblings.
// Recovery and WAL verification must continue to read the physical provider.
func (bpm *OptimizedBufferPoolManager) readTreeImage(space, no uint32) ([]byte, error) {
	if frame, ok := bpm.pendingTree(space, no); ok {
		return bytes.Clone(frame.page.GetContent()), nil
	}
	return bpm.storage.ReadPage(space, no)
}

// Writers can publish newer images during disk I/O. Only data writes at
// the same address are serialized. A checkpoint holds gate exclusively
// and therefore never waits on a flush lock while holding the WAL mutex.
func (bpm *OptimizedBufferPoolManager) flushLoggedTree(frames []loggedTreeFrame) (int, error) {
	w := frames[0].wal
	w.gate.RLock()
	defer w.gate.RUnlock()
	if current := bpm.pageLog.Load(); current == nil || current.pages != w || current.closed.Load() {
		return 0, nil
	}
	var numbers [cleanerRunPages]uint32
	for i, f := range frames {
		numbers[i] = f.page.GetPageNo()
		if f.wal != w || f.page.GetSpaceID() != frames[0].page.GetSpaceID() {
			return 0, fmt.Errorf("inconsistent tree write run")
		}
	}
	unlock := lockPageStripes(&w.treeIO, numbers[:len(frames)])
	defer unlock()
	w.mu.Lock()
	durable, failure := w.durable, w.failure
	w.mu.Unlock()
	if failure != nil {
		return 0, failure
	}
	return bpm.writeLoggedRun(frames, durable)
}

// The caller holds the WAL gate and all I/O stripes, or the exclusive gate
// during a sharp checkpoint. Never clear a replacement published during I/O.
func (bpm *OptimizedBufferPoolManager) writeLoggedRun(frames []loggedTreeFrame, durable uint64) (int, error) {
	space := frames[0].page.GetSpaceID()
	first := frames[0].page.GetPageNo()
	var data []byte
	if len(frames) > 1 {
		data = make([]byte, 0, len(frames)*PAGE_SIZE)
	}
	var versions [cleanerRunPages]uint64
	for i, frame := range frames {
		p := frame.page
		no := p.GetPageNo()
		d := bpm.shardFor(makePageID(space, no))
		d.dirtyMutex.RLock()
		current := d.treeDirty[makePageID(space, no)].page == p
		if !current {
			d.dirtyMutex.RUnlock()
			// A hole cannot be filled by a stale image. Split around it.
			written := 0
			if i > 0 {
				n, err := bpm.writeLoggedRun(frames[:i], durable)
				if err != nil {
					return n, err
				}
				written = n
			}
			if i+1 == len(frames) {
				return written, nil
			}
			n, err := bpm.writeLoggedRun(frames[i+1:], durable)
			return written + n, err
		}
		image, version, dirty := p.SnapshotForFlush()
		d.dirtyMutex.RUnlock()
		if !dirty || frame.endLSN == 0 || frame.endLSN > durable || verifyImage(image, no) != nil || pageField(image, 34) != space || imageLSN(image) != frame.endLSN {
			return 0, fmt.Errorf("invalid or undurable tree frame %d:%d (LSN %d, durable %d)", space, no, frame.endLSN, durable)
		}
		versions[i] = version
		if len(frames) == 1 {
			data = image
		} else {
			data = append(data, image...)
		}
	}
	var err error
	if len(frames) == 1 {
		err = bpm.storage.WritePage(space, first, data)
	} else {
		var numbers [cleanerRunPages]uint32
		adjacent := true
		for i, f := range frames {
			numbers[i] = f.page.GetPageNo()
			adjacent = adjacent && uint64(numbers[i]) == uint64(first)+uint64(i)
		}
		if writer, ok := bpm.storage.(pageRunWriter); ok && adjacent {
			err = writer.WritePageRun(space, first, data)
		} else if writer, ok := bpm.storage.(pageBatchWriter); ok {
			err = writer.WritePageBatch(space, numbers[:len(frames)], data)
		} else {
			return 0, fmt.Errorf("no batch writer for %d:%d", space, first)
		}
	}
	if err != nil {
		return 0, fmt.Errorf("write tree page %d:%d at LSN %d: %w", space, first, frames[0].endLSN, err)
	}
	if len(frames) > 1 {
		bpm.io.runs.Add(1)
		bpm.io.runPages.Add(uint64(len(frames)))
	}
	for i, frame := range frames {
		p := frame.page
		no := p.GetPageNo()
		id := makePageID(space, no)
		d := bpm.shardFor(id)
		d.dirtyMutex.Lock()
		if d.treeDirty[id].page == p {
			if !p.CompleteFlush(versions[i]) {
				d.dirtyMutex.Unlock()
				return 0, fmt.Errorf("logged tree frame %d:%d changed outside MTR", space, no)
			}
			delete(d.treeDirty, id)
			bpm.treeCount.Add(-1)
			bpm.removeDirtyLocked(id)
		}
		d.dirtyMutex.Unlock()
	}
	n := uint64(len(frames))
	atomic.AddUint64(&bpm.stats.treeWritten, n)
	atomic.AddUint64(&bpm.stats.flushes, n)
	atomic.AddUint64(&bpm.stats.pageWrites, n)
	for range frames {
		bpm.recordLRUIO()
	}
	return len(frames), nil
}

// Called with gate exclusive. Do not acquire a tree latch or reenter
// WritePageGroup here. A failed write remains registered for retry.
func (w *pageWAL) drainTreeLocked(space *uint32, through uint64) error {
	bpm := w.storage.GetBufferPoolManager()
	frames := make([]loggedTreeFrame, 0, bpm.treeCount.Load())
	for i := range bpm.dirty {
		d := &bpm.dirty[i]
		d.dirtyMutex.RLock()
		for _, frame := range d.treeDirty {
			if (through == 0 || frame.oldestLSN <= through) && (space == nil || frame.page.GetSpaceID() == *space) {
				frames = append(frames, frame)
			}
		}
		d.dirtyMutex.RUnlock()
	}
	sort.Slice(frames, func(i, j int) bool { return frames[i].sequence < frames[j].sequence })
	_, batch := bpm.storage.(pageBatchWriter)
	for len(frames) > 0 {
		if frames[0].wal != w {
			return fmt.Errorf("unrecovered tree frame from another WAL")
		}
		n := 1
		for batch && n < len(frames) && n < cleanerRunPages && frames[n].wal == w && frames[n].page.GetSpaceID() == frames[0].page.GetSpaceID() {
			n++
		}
		if _, err := bpm.writeLoggedRun(frames[:n], w.durable); err != nil {
			return err
		}
		frames = frames[n:]
	}
	return nil
}

func (r *RedoLogManager) syncTreeSpace(space uint32) error {
	w := r.pages
	w.gate.Lock()
	defer w.gate.Unlock()
	if err := w.status(); err != nil {
		return err
	}
	if err := w.drainTreeLocked(&space, 0); err != nil {
		return err
	}
	return w.storage.GetBufferPoolManager().storage.Sync(space)
}

// Rebinding a stopped WAL simulates restart in embedded servers. Drop
// volatile tree versions before replay, including queued eviction work.
func (bpm *OptimizedBufferPoolManager) discardTreeFrames() {
	ids := make([]uint64, 0, bpm.treeCount.Load())
	for i := range bpm.dirty {
		d := &bpm.dirty[i]
		d.dirtyMutex.Lock()
		for id, frame := range d.treeDirty {
			ids = append(ids, id)
			frame.page.SetDirty(false)
			bpm.removeDirtyLocked(id)
		}
		bpm.treeCount.Add(-int64(len(d.treeDirty)))
		clear(d.treeDirty)
		d.dirtyMutex.Unlock()
	}
	for _, id := range ids {
		bpm.lruCache.Remove(uint32(id>>32), uint32(id))
	}
}
