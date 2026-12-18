package manager

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type jointCommit struct {
	coalescedFrames, coalescedBatches, coalescedTransactions atomic.Uint64
	depthLimit, depthPeak                                    atomic.Uint64
	overlapPrepared                                          atomic.Uint64
	overlapHandoffs                                          atomic.Uint64
	sharedUndoGroups, sharedPageGroups, sharedPageUpdates    atomic.Uint64
	pointWindow, pointLimit, pointTrims, pointBackoffs       atomic.Uint64
	chains, members, longest, expirations                    atomic.Uint64
	collect                                                  stageTimer
	failure                                                  atomic.Pointer[error]
	early                                                    atomic.Uint64
	commit, journal, queue, redo, publication                stageTimer
	pipelined, reused                                        atomic.Uint64
	mu                                                       sync.Mutex
	running                                                  bool
	pending                                                  []*commitTicket
	groups                                                   atomic.Uint64
	hotGroups                                                atomic.Uint64
	yieldHot                                                 bool
}
type commitTicket struct {
	combined          []*commitTicket // physical leader only, original child chains remain intact
	delegated         bool            // read after the direct predecessor closes done
	prepareCost       time.Duration
	pending           *pointPrefix // under tm.mu while a private batch awaits its predecessor
	unified           bool
	write             *pointWrite
	offer             *pointHandoff
	child             *commitTicket
	reserved          *rangeWait
	queued, submitted time.Time
	lsn               uint64
	followers         int
	tx                *Transaction
	done              chan struct{}
	err               error
}

// Sessions can sync independent journal files concurrently. Only tickets
// with a successful journal vote can enter the redo stage. A lone commit
// pays no timer, and arrivals during IO form the next bounded group.
func (tm *TransactionManager) flushJoint(tx *Transaction, journal func() error, followers int) error {
	if len(tx.CommitMetadata) > 65535 {
		return fmt.Errorf("invalid redo entry or payload too large")
	}
	for _, entry := range tx.RedoLogs {
		if len(entry.Data) > 65535 {
			return fmt.Errorf("invalid redo entry or payload too large")
		}
	}
	g := &tm.joint
	ticket := &commitTicket{tx: tx, done: make(chan struct{}), followers: followers}
	if journal != nil {
		// Admit only durable votes. A slow or failed session journal must
		// not hold up independent transactions already ready for redo.
		start := time.Now()
		err := journal()
		g.journal.record(start)
		if err != nil {
			return err
		}
	}
	// A transaction with a pending undo fence must not stall ready groups.
	fence := tm.undoManager.pendingUndo(tx.ID)
	if fence != nil {
		<-fence
	}
	ticket.queued = time.Now()
	if tx.point.key != "" {
		ticket.write = tm.undoManager.pointWrite(tx.ID)
	}
	if handled, err := tm.collectPointChain(ticket); handled {
		return err
	}
	if ticket.write != nil {
		err := tm.persistPointChain(ticket, true)
		if ticket.delegated {
			<-ticket.done
			return ticket.err
		}
		if err != nil || ticket.unified {
			batch := ticket.combined
			if batch == nil {
				for t := ticket; t != nil; t = t.child {
					batch = append(batch, t)
				}
			}
			tm.finishJoint(batch, err)
			return err
		}
	}
	g.mu.Lock()
	g.pending = append(g.pending, ticket)
	if !g.running {
		g.running = true
		go tm.drainJoint()
	}
	g.mu.Unlock()
	<-ticket.done
	return ticket.err
}

// Promote at most one ready owner into the group and preserve the order
// of the other tickets. If a promoted chain displaces the oldest
// ticket, let that ticket lead the next group.
func (g *jointCommit) take(n int) []*commitTicket {
	best := 0
	if !g.yieldHot && (g.pending[0].queued.IsZero() || time.Since(g.pending[0].queued) < 5*time.Millisecond) {
		for i, t := range g.pending {
			if t.followers > g.pending[best].followers {
				best = i
			}
		}
	}
	if best > 0 {
		leader := g.pending[best]
		copy(g.pending[1:best+1], g.pending[:best])
		g.pending[0] = leader
	}
	// A promotion can move a chain to the front. Count actual transactions
	// only after promotion, never split an already admitted chain.
	tickets, size := 0, 0
	for _, t := range g.pending[:min(n, len(g.pending))] {
		weight := 1
		for next := t.child; next != nil; next = next.child {
			weight++
		}
		if tickets > 0 && size+weight > n {
			break
		}
		size += weight
		tickets++
	}
	g.yieldHot = best > 0 && tickets == 1
	batch := g.pending[:tickets:tickets]
	g.pending = g.pending[tickets:]
	if size > tickets {
		flat := make([]*commitTicket, 0, size)
		for _, root := range batch {
			for t := root; t != nil; t = t.child {
				flat = append(flat, t)
			}
		}
		clear(batch)
		batch = flat
	}
	if batch[0].followers > 0 {
		g.hotGroups.Add(1)
	}
	return batch
}

func (tm *TransactionManager) drainJoint() {
	g := &tm.joint
	for {
		g.mu.Lock()
		n := max(1, tm.redoManager.groupCommit.GetMaxBatchSize())
		if len(g.pending) == 0 {
			g.running = false
			g.pending = nil
			g.mu.Unlock()
			return
		}
		batch := g.take(n)
		g.mu.Unlock()
		g.groups.Add(1)
		if err := tm.submitJoint(batch); err != nil {
			tm.finishJoint(batch, err)
		}
	}
}

func (tm *TransactionManager) finishJoint(batch []*commitTicket, err error) {
	for _, t := range batch {
		tm.joint.redo.record(t.submitted)
	}
	if err == nil {
		start := time.Now()
		tm.publishCommitted(batch)
		tm.joint.publication.record(start)
	} else {
		tm.mu.Lock()
		if failure := tm.PointCommitError(); failure != nil && batch[0].write != nil {
			tm.ranges.failPointWaiters(batch[0].tx.point.guard, failure)
		}
		for _, t := range batch {
			tm.finishPoint(t, err)
		}
		tm.mu.Unlock()
	}
	tm.finishPointChains(batch, err)
	for _, t := range batch {
		t.err = err
		close(t.done)
	}
	clear(batch)
}

func (tm *TransactionManager) submitJoint(batch []*commitTicket) error {
	// Undo groups publish only after syncing both the pages and the directory.
	// Observe their result once, never defer before-image durability to COMMIT.
	u := tm.undoManager
	u.mu.RLock()
	err := u.failure
	if u.closed && err == nil {
		err = os.ErrClosed
	}
	u.mu.RUnlock()
	if err != nil {
		return err
	}
	// publishPages synchronously waits for its MTR end LSN before making
	// a mutation visible or returning to SQL. The global written watermark
	// can include unrelated in-flight MTRs. Check the failure latch here,
	// but never join those writers' sync queue from the commit path.
	r := tm.redoManager
	r.enqueue.RLock()
	defer r.enqueue.RUnlock()
	if r.closed.Load() {
		return os.ErrClosed
	}
	if r.pages != nil {
		if err := r.pages.status(); err != nil {
			return err
		}
	}
	for _, t := range batch {
		if dep := t.tx.prior; !r.dependencyDurable(dep) {
			return fmt.Errorf("undurable predecessor %d at LSN %d", dep.tx, dep.lsn)
		}
	}
	// Publish the validated group as one contiguous prefix. Background
	// flush and buffer pressure cannot split the append loop.
	r.mu.Lock()
	if err := r.writeFailure; err != nil {
		r.mu.Unlock()
		return err
	}
	for _, t := range batch {
		if t.followers >= 4 {
			u.group.reserve.pressure(t.followers)
			r.pipeline.control.pressure(t.followers)
			if r.pages != nil {
				r.pages.reserve.pressure(t.followers)
			}
		}
	}
	var last uint64
	for _, t := range batch {
		for _, entry := range t.tx.RedoLogs {
			r.appendLocked(&entry)
		}
		last = r.appendLocked(&RedoLogEntry{TrxID: t.tx.ID, Type: LOG_TYPE_TXN_COMMIT, Data: t.tx.CommitMetadata})
		t.lsn = last
	}
	r.mu.Unlock()
	// Keep the writer pipelined while the previous group's fsync runs.
	// The bounded writer queue provides backpressure. No client completes
	// until the flusher confirms the entire group's LSN.
	req := redoFence{target: last, done: make(chan error, 1), batchable: len(batch) == 1 && batch[0].followers == 0 && batch[0].tx.prior.lsn == 0}
	for _, t := range batch {
		tm.joint.queue.record(t.queued)
		t.submitted = time.Now()
	}
	r.pipeline.writeQ <- req
	// Never hold up WAL submission behind the lifecycle mutex. Only this
	// goroutine can publish the batch, even if the fence already completed.
	for _, t := range batch {
		if t.followers > 0 && t.offer == nil && t.tx.parent == nil {
			tm.reservePoint(t, nil)
		}
	}
	go func() { tm.finishJoint(batch, <-req.done) }()
	return nil
}
