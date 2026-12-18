package manager

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Only a local, single-row replacement may be handed to another writer.
// This is deliberately separate from the read-only preparation permission.
type pointCommitKey struct{}
type pointTarget struct {
	guard keyGuard
	key   string
}

type pointIntent struct {
	target   pointTarget
	eligible func() bool
}

// WithPointCommit names the sole permitted row. The metadata check runs
// before entering the exclusive lifecycle section.
func WithPointCommit(ctx context.Context, table string, span KeyRange, key string, eligible func() bool) context.Context {
	target := pointTarget{keyGuard{strings.ToLower(table), span}, key}
	return context.WithValue(ctx, pointCommitKey{}, pointIntent{target, eligible})
}

// A pointHandoff links two consecutive writers of the same physical row.
// The predecessor has passed its SQL vote but still needs a commit marker.
// vote is unbuffered: a late sender cannot be orphaned after the deadline.
type pointHandoff struct {
	ready *unifiedBatch // protected by tm.mu until done closes
	// nextBatch separates a sealed batch from the next collector.
	// prefix identifies its outstanding predecessors as publication advances.
	nextBatch      bool
	prefix         *pointPrefix
	write          *pointWrite
	owner          int64
	table, address string
	vote           chan *commitTicket
	stop           chan struct{}
	done           chan struct{}
	err            error // published by close(done)
}

func (p *pointHandoff) wait() error {
	if p == nil {
		return nil
	}
	select {
	case p.stop <- struct{}{}:
	default:
	}
	<-p.done
	return p.err
}

// AwaitPointParent orders a full rollback after its predecessor without
// publishing a private image just to undo it.
func (tm *TransactionManager) AwaitPointParent(tx *Transaction) error {
	if tx == nil {
		return nil
	}
	tm.mu.RLock()
	p := tx.parent
	tm.mu.RUnlock()
	return p.wait()
}

// Further statements must see their own write through ordinary MVCC.
func (tm *TransactionManager) AwaitPointCommit(tx *Transaction) error {
	if err := tm.AwaitPointParent(tx); err != nil || tx == nil {
		return err
	}
	return tm.materializePoint(tx)
}
func (tm *TransactionManager) PointCommitError() error {
	if e := tm.joint.failure.Load(); e != nil {
		return *e
	}
	return nil
}
func (tm *TransactionManager) allowHandoff(t *commitTicket, w *rangeWait, prefix *pointPrefix) bool {
	target := w.pointTarget
	if target.guard != w.guard || target != t.tx.point || w.successor.parent != nil ||
		w.successor.IsReadOnly || len(w.successor.RedoLogs) != 0 {
		return false
	}
	u := tm.undoManager
	// This optimization must not block the lifecycle mutex on a purge.
	if !u.mu.TryRLock() {
		return false
	}
	defer u.mu.RUnlock()
	if len(u.logs[w.tx]) != 0 || u.points[w.tx] != nil || u.failure != nil {
		return false
	}
	if t.write != nil {
		row := t.write.row
		writer, ok := w.ctx.Value(pointWriterKey{}).(pointWriter)
		if u.points[t.tx.ID] != t.write ||
			row.Table != target.guard.table || string(row.Key) != target.key || !ok || writer.tm != tm || writer.tx != w.successor {
			return false
		}
		addr := row.address()
		logs := u.logs[t.tx.ID]
		if prefix != nil && prefix.depth == 0 {
			head := u.rows[row.Table][addr]
			if len(logs) != 1 || logs[0].LSN != row.LSN || !u.activeTxns[t.tx.ID] ||
				head == nil || head.tx != t.tx.ID || head.lsn != row.LSN {
				return false
			}
		} else if len(logs) != 0 {
			return false
		}
		if prefix != nil && prefix.depth > 0 {
			if u.history.pressure() {
				tm.joint.depthLimit.Store(1)
				return false
			}
			if prefix.depth >= maxPointDepth {
				return false
			}
			// The active head may move to any earlier sealed batch while
			// we calculate later private versions, but never an unrelated row.
			if head := u.rows[row.Table][addr]; head != nil && u.activeTxns[head.tx] && !prefix.permits(head) {
				return false
			}
		}
		t.offer = newPointHandoff(t.tx.ID, row.Table, addr, t.write)
		if prefix != nil {
			t.offer.nextBatch = true
			f := pointFence{tx: t.tx.ID, lsn: row.LSN, done: t.offer.done, granted: time.Now()}
			if prefix.depth > 0 {
				f.appended = make(chan struct{})
			}
			prefix.fences[prefix.depth] = f
			prefix.depth++
			t.offer.prefix = prefix
		} else if p := t.tx.parent; p != nil {
			t.offer.prefix = p.prefix
		}
		w.successor.parent = t.offer
		return true
	}
	if prefix != nil {
		return false
	}
	logs := u.logs[t.tx.ID]
	if len(logs) != 1 || logs[0].Type != LOG_TYPE_CLUSTERED || !u.activeTxns[t.tx.ID] {
		return false
	}
	link := u.links[logs[0].LSN]
	// The row directory address starts with space, root and epoch.
	if link == nil || link.next != nil || link.table != target.guard.table ||
		len(link.addr) < 16 || link.addr[16:] != target.key {
		return false
	}
	// A live predecessor must be the immediate physical before-image.
	// After a deadline the committed version may already have been purged.
	if parent := t.tx.parent; parent != nil && u.activeTxns[parent.owner] {
		if link.prev == nil || link.prev.tx != parent.owner || link.addr != parent.address || link.table != parent.table {
			return false
		}
	}
	p := newPointHandoff(t.tx.ID, link.table, link.addr, nil)
	t.offer = p
	w.successor.parent = p
	return true
}

// No lifecycle, lock-directory or writer mutex is held while waiting for
// SQL. A chain enters the normal commit queue as one indivisible ticket.
func (tm *TransactionManager) collectPointChain(t *commitTicket) (bool, error) {
	if p := t.tx.parent; p != nil && !(p.nextBatch && t.write != nil) {
		// A rejected or rolled-back statement has no image to join.
		if (p.write != nil) != (t.write != nil) {
			if err := p.wait(); err != nil {
				return true, err
			}
		} else {
			select {
			case p.vote <- t:
				<-t.done
				return true, t.err
			case <-p.done:
				if p.err != nil {
					return true, p.err
				}
			}
		}
	}
	if t.followers == 0 || t.tx.point.key == "" {
		return false, nil
	}
	r := tm.redoManager
	window, limit := r.groupCommit.limits()
	if limit < 2 || window <= 0 {
		return false, nil
	}
	// One collector and one deadline for the entire chain. A sender is
	// waiting for its ticket to complete before it can return to SQL.
	batch := pointBatch{start: time.Now(), window: min(window, time.Second), limit: limit,
		syncTime: time.Duration(r.pipeline.control.avgNS.Load())}
	if t.write != nil && !r.disableUnified.Load() && r.pages != nil {
		r.pages.reserve.pressure(t.followers)
		if d := time.Duration(r.pages.reserve.avgNS.Load()); d > 0 {
			batch.syncTime = d
		}
	}
	tail := t
	var timer *time.Timer
	var elapsed time.Duration
	width := 1
	expired := false
	var upstream <-chan struct{}
	if p := t.tx.parent; p != nil && p.nextBatch {
		upstream = p.done
	}
collect:
	for width < batch.limit && tail.followers > 0 && tail.tx.point.key != "" {
		previous := batch.deadline
		if timer != nil && !batch.canOffer(time.Now(), false) {
			break
		}
		tm.reservePoint(tail, &batch)
		p := tail.offer
		if p == nil {
			break
		}
		if timer == nil {
			timer = time.NewTimer(time.Until(batch.deadline))
		} else if batch.deadline.Before(previous) {
			timer.Reset(time.Until(batch.deadline))
		}
		for {
			select {
			case <-upstream:
				// Don't hold an upstream I/O error behind a missing SQL vote.
				// Success leaves the original collection deadline unchanged.
				upstream = nil
				if t.tx.parent.err != nil {
					break collect
				}
				continue
			case next := <-p.vote:
				tail.child = next
				tail = next
				width++
				elapsed = time.Since(batch.start)
			case <-p.stop:
				break collect
			case <-timer.C:
				tm.joint.expirations.Add(1)
				expired = true
				break collect
			}
			break
		}
	}
	if batch.trimmed {
		tm.joint.pointTrims.Add(1)
	}
	if timer != nil {
		timer.Stop()
		tm.joint.collect.record(batch.start)
		tm.joint.pointWindow.Store(uint64(max(0, batch.deadline.Sub(batch.start))))
		tm.joint.pointLimit.Store(uint64(batch.limit))
		if expired && !batch.trimmed {
			tm.joint.pointBackoffs.Add(1)
		}
		batch.observe(width, elapsed, expired && !batch.trimmed)
	}
	return false, nil
}

// Fsync may have persisted any prefix. Fence the whole chain on error.
// Also notify an offered but unjoined tail: it can only start a new
// chain after this one has published successfully.
func (tm *TransactionManager) finishPointChains(batch []*commitTicket, err error) {
	g := &tm.joint
	width := uint64(1)
	for _, t := range batch {
		if err != nil && (t.write != nil || t.offer != nil) {
			failure := fmt.Errorf("point commit requires restart: %w", err)
			g.failure.CompareAndSwap(nil, &failure)
		}
		if p := t.offer; p != nil {
			if err != nil {
				p.err = tm.PointCommitError()
			}
			close(p.done)
		}
		if t.child != nil {
			width++
			continue
		}
		if err == nil && width > 1 {
			g.chains.Add(1)
			g.members.Add(width)
			for peak := g.longest.Load(); width > peak && !g.longest.CompareAndSwap(peak, width); peak = g.longest.Load() {
			}
		}
		width = 1
	}
}

// Only consecutive singleton updates can overlap at a physical row.
// Undo LSN, not transaction ID or map iteration order, determines which
// before-image must be restored first after a crash.
func (u *UndoLogManager) RecoveryOrder() []int64 {
	u.mu.RLock()
	defer u.mu.RUnlock()
	ids := make([]int64, 0, len(u.activeTxns))
	for id := range u.activeTxns {
		ids = append(ids, id)
	}
	last := func(id int64) uint64 {
		logs := u.logs[id]
		if len(logs) == 0 {
			return 0
		}
		return logs[len(logs)-1].LSN
	}
	sort.Slice(ids, func(i, j int) bool { return last(ids[i]) > last(ids[j]) })
	return ids
}

func (p *pointHandoff) permits(v ClusteredUndo, head *rowLink) bool {
	if p == nil || p.table != strings.ToLower(v.Table) || p.address != v.address() {
		return false
	}
	return head.tx == p.owner && (p.write == nil || p.write.row.LSN == head.lsn) || p.prefix.permits(head)
}
