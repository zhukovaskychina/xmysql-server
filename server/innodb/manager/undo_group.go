package manager

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A compensation is enqueued only after the physical reversal is durable.
// Publish the pop and any BLOB retirements before a generation can change.
type undoCompensation struct {
	record RetiredRecord
	tasks  []byte
	finish bool
}

type undoRequest struct {
	chain      []*undoRequest // one unsplittable group of private row versions
	duringSync func()
	staged     chan struct{}
	compensate *undoCompensation
	entry      *UndoLogEntry
	prepare    func(uint64) (*UndoLogEntry, error)
	done       chan error
}
type undoGroup struct {
	undoTime, pageTime stageTimer
	wake               chan struct{} // guarded by mu
	reserve            logReserve
	mu                 sync.Mutex
	running            bool
	queue              []*undoRequest
	// Only the background writer touches the reusable encoding buffer.
	buffer   []byte
	flight   atomic.Pointer[undoFlight]
	syncFile func(*os.File) error
}

// Immutable transaction membership lets independent committers proceed
// without joining the foreground writer's mutex queue.
type undoFlight struct {
	entries []UndoLogEntry
	done    chan struct{}
}

func (u *UndoLogManager) pendingUndo(tx int64) <-chan struct{} {
	f := u.group.flight.Load()
	if f == nil {
		return nil
	}
	for _, e := range f.entries {
		if tx == 0 || e.TrxID == tx {
			return f.done
		}
	}
	return nil
}

// tx == 0 fences the journal generation. Always return holding u.mu.
func (u *UndoLogManager) waitUndoLocked(tx int64) {
	for {
		done := u.pendingUndo(tx)
		if done == nil {
			return
		}
		u.mu.Unlock()
		<-done
		u.mu.Lock()
	}
}

func (u *UndoLogManager) submit(r *undoRequest) error {
	g := &u.group
	r.done = make(chan error, max(1, len(r.chain)))
	for _, member := range r.chain {
		member.done = r.done
	}
	if r.duringSync != nil {
		r.staged = make(chan struct{})
	}
	g.mu.Lock()
	g.queue = append(g.queue, r)
	if g.wake != nil {
		close(g.wake)
		g.wake = nil
	}
	if !g.running {
		g.running = true
		go u.drainGroup()
	}
	g.mu.Unlock()
	if len(r.chain) > 0 {
		// One result per member, including validation failures. Drain all
		// of them before the leader may proceed to the page MTR.
		var err error
		for range r.chain {
			if e := <-r.done; e != nil {
				err = e
			}
		}
		return err
	}
	if r.staged != nil {
		select {
		case <-r.staged:
			r.duringSync()
		case err := <-r.done:
			return err
		}
	}
	return <-r.done
}
func (u *UndoLogManager) drainGroup() {
	g := &u.group
	for {
		g.mu.Lock()
		if len(g.queue) > 0 {
			if delay, paired := g.reserve.beginWindow(len(g.queue) != 1 || g.queue[0].staged != nil || g.queue[0].chain != nil); delay > 0 {
				wake := make(chan struct{})
				g.wake = wake
				g.mu.Unlock()
				timer := time.NewTimer(delay)
				select {
				case <-wake:
					timer.Stop()
					g.reserve.coalesced.Add(1)
				case <-paired:
					timer.Stop()
				case <-timer.C:
				}
				g.reserve.endWindow(paired)
				g.mu.Lock()
				g.wake = nil
			}
		}
		n := min(128, len(g.queue))
		if n == 0 {
			g.queue = nil
			g.running = false
			g.mu.Unlock()
			return
		}
		// Adjacent ordinary requests may share a flush. A chain must stay
		// intact even when it exceeds the normal 128-request dequeue cap.
		for i, r := range g.queue[:n] {
			if r.chain != nil {
				n = max(1, i)
				break
			}
		}
		batch := g.queue[:n:n]
		g.queue = g.queue[n:]
		g.mu.Unlock()
		if group := batch[0].chain; group != nil {
			clear(batch)
			u.writeGroup(group)
			continue
		}
		u.writeGroup(batch)
		clear(batch)
	}
}

// The same mutex guards key ownership, page publication and the in-memory
// version directory. The journal is always durable before tree changes.
// Only groups containing page descriptors require an earlier page barrier.
func (u *UndoLogManager) writeGroup(batch []*undoRequest) {
	u.mu.Lock()
	defer u.mu.Unlock()
	frames := u.group.buffer[:0]
	defer func() {
		if cap(frames) <= 256<<10 {
			u.group.buffer = frames[:0]
		} else {
			u.group.buffer = nil
		}
	}()
	high := u.highLSN
	staged := make([]UndoLogEntry, 0, len(batch))
	type identity struct{ table, address string }
	var owners map[identity]int64
	var pageWrites bool
	var base int64 = -1
	pending := make([]*undoRequest, 0, len(batch))
	for _, r := range batch {
		if u.failure != nil {
			r.done <- u.failure
			continue
		}
		if u.closed {
			r.done <- os.ErrClosed
			continue
		}
		if r.prepare != nil {
			var err error
			r.entry, err = r.prepare(high + 1)
			if err != nil || r.entry == nil {
				r.done <- err
				continue
			}
		}
		e := r.entry
		if e == nil || len(e.Data) > maxUndoPayload {
			r.done <- errors.New("invalid undo payload")
			continue
		}
		if c := r.compensate; c != nil {
			logs := u.logs[e.TrxID]
			if !u.reverting[e.TrxID] || len(logs) == 0 || logs[len(logs)-1].LSN != e.LSN || (c.finish && len(logs) != 1) {
				r.done <- fmt.Errorf("undo order changed for transaction %d", e.TrxID)
				continue
			}
			frames = append(frames, undoFrame(undoCompensated, UndoLogEntry{TrxID: e.TrxID, LSN: e.LSN, Data: c.tasks})...)
			if c.finish {
				frames = append(frames, undoFrame(undoFinished, UndoLogEntry{TrxID: e.TrxID})...)
			}
			staged = append(staged, *e)
			pending = append(pending, r)
			continue
		}
		if u.reverting[e.TrxID] || !u.committed[e.TrxID].IsZero() {
			r.done <- errors.New("inactive undo transaction")
			continue
		}
		inline := false
		if e.Type == LOG_TYPE_CLUSTERED {
			row, err := decodeRowUndo(*e)
			if err != nil {
				r.done <- err
				continue
			}
			inline = len(e.Data) <= inlineUndoLimit && len(row.Before) != 0 && len(row.After) != 0
			// prepare checks durable heads. Reserve keys of earlier requests
			// in this same unpublished batch as well.
			if len(batch) > 1 {
				if owners == nil {
					owners = make(map[identity]int64)
				}
				k := identity{strings.ToLower(row.Table), row.address()}
				if owner, ok := owners[k]; ok && owner != e.TrxID && r.prepare != nil {
					r.done <- fmt.Errorf("clustered key held by transaction %d", owner)
					continue
				}
				owners[k] = e.TrxID
			}
		}
		if e.LSN == 0 {
			e.LSN = high + 1
		}
		e.Timestamp = time.Now()
		owned := *e
		if inline {
			// The existing checksummed frame is authoritative until Purge
			// moves this image to a rollback segment. Retain just its offset.
			if base < 0 {
				pos, err := u.undoFile.Seek(0, io.SeekCurrent)
				if err != nil {
					u.failure = fmt.Errorf("undo journal position: %w", err)
					r.done <- u.failure
					continue
				}
				base = pos
			}
			owned.slot = journalSlot(base+int64(len(frames)), owned.Data)
			frames = append(frames, undoFrame(undoImage, owned)...)
		} else {
			frame, err := u.pages.frame(u.undoDir, &owned)
			if err != nil {
				u.failure = fmt.Errorf("undo page write: %w", err)
				r.done <- u.failure
				continue
			}
			pageWrites = pageWrites || owned.slot.size != 0
			frames = append(frames, frame...)
		}
		high = max(high, owned.LSN)
		staged = append(staged, owned)
		pending = append(pending, r)
	}
	if len(pending) > 0 && u.failure == nil {
		start := time.Now()
		var err error
		if pageWrites {
			err = u.pages.sync()
		}
		if err == nil {
			_, err = u.undoFile.Write(frames)
			if err == nil && u.group.reserve.until.Load() != 0 {
				var pos int64
				pos, err = u.undoFile.Seek(0, io.SeekCurrent)
				if err == nil {
					err = u.group.reserve.extend(u.undoFile, pos, 256<<10)
				}
			}
		}
		if err == nil {
			// No unconfirmed image is in the public directory. Let existing
			// snapshots and unrelated durable commits proceed during fsync.
			file, syncFile := u.undoFile, u.group.syncFile
			// A private replacement may reserve its pointer while we sync.
			u.highLSN = high
			f := &undoFlight{entries: staged, done: make(chan struct{})}
			u.group.flight.Store(f)
			u.mu.Unlock()
			for _, r := range pending {
				if r.staged != nil {
					close(r.staged)
				}
			}
			if syncFile != nil {
				err = syncFile(file)
			} else {
				err = syncLogData(file)
			}
			u.mu.Lock()
			defer func() { u.group.flight.Store(nil); close(f.done) }()
		}
		if err != nil {
			u.failure = fmt.Errorf("undo group requires restart: %w", err)
		} else if u.failure == nil {
			for i, entry := range staged {
				if c := pending[i].compensate; c != nil {
					if !u.popLocked(entry.TrxID, entry.LSN) {
						u.failure = fmt.Errorf("undo compensation requires restart for transaction %d", entry.TrxID)
						break
					}
					u.retired.add(c.record.Blobs)
					_ = u.updateVersionChain(&entry)
					continue
				}
				u.addLocked(entry)
				if p := u.points[entry.TrxID]; p != nil && p.row.LSN == entry.LSN {
					delete(u.points, entry.TrxID)
				}
			}
			u.writeGroups++
			now := time.Now()
			u.group.reserve.observe(now.Sub(start))
			u.observeUndoSyncLocked(now, now.Sub(start))
		}
	}
	for _, r := range pending {
		r.done <- u.failure
	}
}
