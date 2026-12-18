package manager

import (
	"context"
	"math/bits"
	"sync/atomic"
	"time"
)

// Fixed log2 microsecond buckets, no per-key labels or retained samples.
type stageTimer struct {
	total, peak atomic.Uint64
	buckets     [48]atomic.Uint64
}

// StageLatency is cumulative since startup. P99Upper is the upper bound
// of the bucket containing the 99th percentile at snapshot time.
type StageLatency struct {
	Count                uint64
	Total, Max, P99Upper time.Duration
}

func (s *stageTimer) record(start time.Time) {
	if start.IsZero() {
		return
	}
	ns := uint64(max(time.Since(start), 0))
	s.total.Add(ns)
	for p := s.peak.Load(); ns > p && !s.peak.CompareAndSwap(p, ns); p = s.peak.Load() {
	}
	s.buckets[min(len(s.buckets)-1, bits.Len64(ns/1000))].Add(1)
}
func (s *stageTimer) snapshot() StageLatency {
	var bins [48]uint64
	var v StageLatency
	for i := range bins {
		bins[i] = s.buckets[i].Load()
		v.Count += bins[i]
	}
	v.Max = time.Duration(s.peak.Load())
	v.Total = time.Duration(s.total.Load())
	k := v.Count - v.Count/100
	for i, n := range bins {
		if n >= k {
			v.P99Upper = min(v.Max, time.Microsecond<<i)
			break
		}
		k -= n
	}
	return v
}

type preparationKey struct{}

// WithPointPreparation permits only private, read-only work by the caller
// during a reserved X handoff. Discard its results on any lock error.
// It runs on the waiting goroutine, never on the log writer.
func WithPointPreparation(ctx context.Context, prepare func()) context.Context {
	return context.WithValue(ctx, preparationKey{}, prepare)
}

// Both transactions must own no other range lock. A live collector
// permits one dependent write during collection. A nil collector allows
// only private preparation while an already submitted fence is pending.
func (tm *TransactionManager) reservePoint(t *commitTicket, batch *pointBatch) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.reservePointLocked(t, batch, nil)
}

// A sealed unified batch may transfer the exclusive grant once.
// The successor can collect its own batch, but cannot submit it yet.
func (tm *TransactionManager) reservePointLocked(t *commitTicket, batch *pointBatch, prefix *pointPrefix) {
	d := &tm.ranges
	if tm.draining || !tm.finishing[t.tx.ID] || t.tx.coordinatorOwned || t.offer != nil || tm.PointCommitError() != nil {
		return
	}
	var node *rangeGrant
	var key heldKey
	for i := range d.shards {
		for k, g := range d.shards[i].held[t.tx.ID] {
			if node != nil {
				return
			}
			key, node = k, g
		}
	}
	if node == nil {
		return
	}
	s := d.shard(key.table)
	b := s.buckets[key.scope()]
	if !b.hot || len(b.queue) == 0 {
		return
	}
	w := b.queue[0]
	if w.prepare == nil || !w.hotPoint() || w.ctx.Err() != nil || w.err != nil ||
		int64(w.edges[0].BlockingTxID) != t.tx.ID || w.successor == nil ||
		tm.activeTransactions[w.tx] != w.successor || w.successor.rollbackOnly ||
		w.successor.coordinatorOwned || tm.finishing[w.tx] {
		return
	}
	k, bit := recordKey(w.guard)
	if k != key || bit == 0 || node.records != bit || node.writers != bit {
		return
	}
	for i := range d.shards {
		if len(d.shards[i].held[w.tx]) != 0 {
			return
		}
	}
	// Recheck after acquiring the lifecycle lock. A slow holder must not
	// start a new speculative write after the collector window elapsed.
	if batch != nil {
		first := batch.history == nil
		if first {
			if node.point == nil {
				node.point = &pointHistory{}
			}
			batch.plan(node.point, len(b.queue))
		}
		batch.protectWaiter(b.queue)
		if !batch.canOffer(time.Now(), first) {
			return
		}
	}
	if prefix != nil && !tm.admitDepth(prefix, t.prepareCost, node.point, b.queue) {
		return
	}
	if (batch != nil || prefix != nil) && !tm.allowHandoff(t, w, prefix) {
		return
	}
	s.held[w.tx] = s.held[t.tx.ID]
	delete(s.held, t.tx.ID)
	node.tx = w.tx
	d.hold.record(node.acquired)
	node.acquired = time.Now()
	delete(d.waiting, w.tx)
	b.queue[0] = nil
	b.queue = b.queue[1:]
	b.hot = len(b.queue) > 0
	if batch != nil || prefix != nil {
		if prefix != nil {
			t.tx.sealed = nil
			tm.joint.overlapHandoffs.Add(1)
			depth := uint64(prefix.depth)
			for old := tm.joint.depthPeak.Load(); depth > old && !tm.joint.depthPeak.CompareAndSwap(old, depth); old = tm.joint.depthPeak.Load() {
			}
		}
		tm.joint.early.Add(1)
		d.complete(w, nil)
		return
	}
	tm.finishing[w.tx] = true
	w.ticket = t
	t.reserved = w
	tm.joint.early.Add(1)
	close(w.prepare)
}

// Called with tm.mu held. On failure put the exact original grant back
// before waking the failed follower. Rollback still owns the old row.
func (tm *TransactionManager) finishPoint(t *commitTicket, err error) {
	t.tx.sealed = nil
	w := t.reserved
	if w == nil {
		return
	}
	t.reserved = nil
	w.ticket = nil
	delete(tm.finishing, w.tx)
	d := &tm.ranges
	if err == nil && tm.draining {
		err = ErrInvalidTrxState
	}
	if err == nil {
		err = w.ctx.Err()
	}
	if err != nil {
		s := d.shard(w.guard.table)
		key, _ := recordKey(w.guard)
		node := s.held[w.tx][key]
		node.tx = t.tx.ID
		d.hold.record(node.acquired)
		node.acquired = time.Now()
		s.held[t.tx.ID] = s.held[w.tx]
		delete(s.held, w.tx)
		b := s.buckets[key.scope()]
		b.hot = false
		d.schedule(key.scope())
	} else {
		w.successor.prior = commitDependency{tx: t.tx.ID, lsn: t.lsn, physical: t.unified}
	}
	d.complete(w, err)
}
