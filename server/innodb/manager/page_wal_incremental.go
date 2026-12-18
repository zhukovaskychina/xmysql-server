package manager

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/buffer_pool"
)

// Only needed for live appends. Startup always scans and checkpoints the
// entire stream before permitting new appends, including a retained suffix.
type pageGroupBoundary struct {
	last    uint64
	depends uint64 // predecessor LSN for DLT1, zero for independent groups
	size    int64
	space   uint32
}

// Recheck after taking the gate. Many writers may have seen the same high
// water mark. A full pool only needs reusable frames. A full log needs a
// prefix ending on a group boundary, including all pages of a large split.
func (r *RedoLogManager) relievePagePressure(logLimit int64, capacity int) error {
	w := r.pages
	w.gate.Lock()
	defer w.gate.Unlock()
	if r.closed.Load() {
		return os.ErrClosed
	}
	if err := w.status(); err != nil {
		return err
	}

	var through uint64
	if w.size >= logLimit {
		var bytes int64
		for _, g := range w.groups {
			through = g.last
			bytes += g.size
			if bytes >= logLimit/16 {
				break
			}
		}
	}
	if capacity > 0 {
		bpm := w.storage.GetBufferPoolManager()
		if bpm.treeCount.Load() >= int64(capacity) {
			var oldest uint64
			for i := range bpm.dirty {
				d := &bpm.dirty[i]
				d.dirtyMutex.RLock()
				for _, frame := range d.treeDirty {
					if oldest == 0 || frame.oldestLSN < oldest {
						oldest = frame.oldestLSN
					}
				}
				d.dirtyMutex.RUnlock()
			}
			through = max(through, oldest)
		}
	}
	if through == 0 {
		return nil
	}
	if err := w.drainTreeLocked(nil, through); err != nil {
		return err
	}
	if w.size < logLimit {
		return nil
	}
	_, err := w.advanceLocked(0)
	return err
}

// AdvancePageCheckpoint retires only groups whose data writes are complete.
// The gate excludes unpublished commits and in-flight writebacks. Never take
// the absence of a dirty page as proof of durability until space sync succeeds.
func (r *RedoLogManager) AdvancePageCheckpoint() error {
	w := r.pages
	if w == nil {
		return nil
	}
	w.gate.Lock()
	defer w.gate.Unlock()
	if r.closed.Load() {
		return os.ErrClosed
	}
	_, err := w.advanceLocked(0)
	return err
}

// Batch background manifest updates. A fully checkpointed log can
// always be reset, even below the background threshold.
func (w *pageWAL) advanceLocked(minBytes int64) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failure != nil {
		return false, w.failure
	}
	if w.size <= walPreamble {
		return false, nil
	}
	if w.storage == nil {
		return false, errors.New("page WAL recovery required before checkpoint")
	}
	bpm := w.storage.GetBufferPoolManager()
	var oldest uint64
	for i := range bpm.dirty {
		d := &bpm.dirty[i]
		d.dirtyMutex.RLock()
		for _, frame := range d.treeDirty {
			if frame.wal != w || frame.oldestLSN <= w.checkpoint || frame.oldestLSN > frame.endLSN || frame.endLSN > w.durable {
				d.dirtyMutex.RUnlock()
				return false, errors.New("invalid dirty tree frame at checkpoint")
			}
			if oldest == 0 || frame.oldestLSN < oldest {
				oldest = frame.oldestLSN
			}
		}
		d.dirtyMutex.RUnlock()
	}

	// A retained delta pins its predecessor even if its own data page
	// has already been written. Walk backwards to include transitive bases.
	if oldest != 0 {
		for i := len(w.groups) - 1; i >= 0; i-- {
			g := w.groups[i]
			if g.last < oldest {
				break
			}
			if g.depends != 0 {
				oldest = min(oldest, g.depends)
			}
		}
	}

	// The transaction stream shares the allocator. The previous physical
	// group's last LSN may be strictly less than oldest-1.
	var retired int64
	n := 0
	for _, g := range w.groups {
		if oldest != 0 && g.last >= oldest {
			break
		}
		retired += g.size
		n++
	}
	if n == 0 || (n < len(w.groups) && retired < minBytes) {
		return false, nil
	}
	if err := w.retireGroupsLocked(n, retired, w.groups[n-1].last); err != nil {
		return false, err
	}
	return true, nil
}

// Called with gate exclusive and mu held. Full recovery also enters here
// with an empty in-memory group directory and a nonempty on-disk log.
func (w *pageWAL) retireGroupsLocked(n int, retired int64, high uint64) error {
	remaining := w.size - walPreamble - retired
	if retired <= 0 || remaining < 0 || high <= w.checkpoint || high > w.durable || (remaining == 0) != (high == w.durable) {
		return w.failLocked(errors.New("invalid page WAL checkpoint boundary"))
	}
	// Unrelated tablespaces in the retained suffix do not need a sync.
	spaces := w.dirty
	if remaining > 0 {
		spaces = make(map[uint32]bool)
		for _, g := range w.groups[:n] {
			spaces[g.space] = true
		}
	}
	for id := range spaces {
		if err := w.storage.GetBufferPoolManager().storage.Sync(id); err != nil {
			return fmt.Errorf("sync tablespace %d: %w", id, err)
		}
	}
	if err := w.projectUnifiedLocked(high); err != nil {
		return w.failLocked(fmt.Errorf("checkpoint unified decisions: %w", err))
	}
	if err := w.checkpointSegments(high, retired, remaining); err != nil {
		return w.failLocked(err)
	}
	w.size = walPreamble + remaining
	w.checkpoint = high
	w.resetDeltas()
	left := copy(w.groups, w.groups[n:])
	w.groups = w.groups[:left]
	clear(w.dirty)
	for _, g := range w.groups {
		w.dirty[g.space] = true
	}
	return nil
}

// CheckpointPage captures the oldest dirty group and the latest page LSN
// under the same latch, even when a concurrent writer replaces the frame.
type CheckpointPage struct {
	Page                 *buffer_pool.BufferPage
	OldestLSN, LatestLSN uint64
	sequence             uint64
}

// CheckpointPagesByAge prioritizes logged tree frames holding back WAL
// reclamation. Ties preserve entry order (children before the root).
func (bpm *OptimizedBufferPoolManager) CheckpointPagesByAge() []CheckpointPage {
	unlock := bpm.lockDirtySnapshot()
	var pages []CheckpointPage
	for i := range bpm.dirty {
		d := &bpm.dirty[i]
		for e := d.dirtyOrder.Front(); e != nil; e = e.Next() {
			p := e.Value.(*buffer_pool.BufferPage)
			lsn := p.GetLSN()
			info := CheckpointPage{Page: p, OldestLSN: lsn, LatestLSN: lsn}
			if frame, ok := d.treeDirty[makePageID(p.GetSpaceID(), p.GetPageNo())]; ok {
				info.OldestLSN, info.LatestLSN, info.sequence = frame.oldestLSN, frame.endLSN, frame.sequence
			}
			pages = append(pages, info)
		}
	}
	unlock()
	sort.SliceStable(pages, func(i, j int) bool {
		a, b := pages[i], pages[j]
		if a.sequence == 0 || b.sequence == 0 {
			return a.sequence > b.sequence
		}
		if a.OldestLSN != b.OldestLSN {
			return a.OldestLSN < b.OldestLSN
		}
		return a.sequence < b.sequence
	})
	return pages
}

// FlushCheckpointBatch attempts at most limit snapshots. writeBack checks
// identity again so a concurrently replaced frame remains dirty.
func (bpm *OptimizedBufferPoolManager) FlushCheckpointBatch(limit int) (int, error) {
	return bpm.flushCheckpointBatch(limit, time.Time{})
}

func (bpm *OptimizedBufferPoolManager) flushCheckpointBatch(limit int, deadline time.Time) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	return bpm.flushPages(bpm.checkpointCandidates(limit), deadline)
}

func (bpm *OptimizedBufferPoolManager) checkpointCandidates(limit int) []*buffer_pool.BufferPage {
	entries := bpm.CheckpointPagesByAge()
	pages := make([]*buffer_pool.BufferPage, min(limit, len(entries)))
	for i := range pages {
		pages[i] = entries[i].Page
	}
	return pages
}
