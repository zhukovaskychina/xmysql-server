package manager

import (
	"context"
	"errors"
	"strings"
)

var errGapPurgeBusy = errors.New("defer purge until gap ownership is stable")

// PurgeGap uses the same numeric order as the locking scan. The tree's
// physical slots and leaf numbers never identify a transaction lock.
type PurgeGap struct {
	Manager      *TransactionManager
	Table, Index string
	First, Last  []byte
	Decode       func([]byte) (string, error)
	Interval     func(index string, width int, n IndexNeighbors) KeyRange
}

// Called with the topology latch after checking the tombstone owner.
// The exact key may still exist on a nonunique secondary index.
func (p *PurgeGap) inheritLocked(ctx context.Context, idx *EnhancedBTreeIndex, key []byte) error {
	if p == nil || p.Manager == nil {
		return nil
	}
	scope := rangeScope{strings.ToLower(p.Table), p.Index}
	tm := p.Manager
	shard := tm.ranges.shard(scope.table)
	if shard.gaps.Load() == 0 {
		return nil
	}
	k, err := p.Decode(key)
	if err != nil || k == "" {
		return err
	}
	n, err := idx.neighborsLocked(ctx, p.First, p.Last, k, k, p.Decode)
	if err != nil || n.Exact {
		return err
	}
	gap := p.Interval(p.Index, len(k), n)
	// Never wait for a transaction that may itself be waiting on this tree.
	if !tm.mu.TryLock() {
		return errGapPurgeBusy
	}
	defer tm.mu.Unlock()
	return tm.inheritGap(scope, gap)
}

// Keep the original guard (it may also span other gaps). All owners
// touching the newly joined interval inherit it until transaction end.
func (tm *TransactionManager) inheritGap(scope rangeScope, gap KeyRange) error {
	d := &tm.ranges
	b := d.shard(scope.table).buckets[scope]
	if b == nil {
		return nil
	}
	owners := make(map[int64]bool)
	busy := false
	b.visit(&gap, func(n *rangeGrant) {
		if n.span.Mode == LOCK_MODE_GAP {
			if gap.Index == "" && n.span.Low <= gap.Low && n.span.High >= gap.High {
				return
			}
			if gap.Index != "" && n.span.Start <= gap.Start && n.span.End >= gap.End {
				return
			}
			owners[n.tx] = owners[n.tx] || n.exclusive
		} else if _, ok := n.conflict(&gap, true); ok {
			busy = true
		}
	})
	if len(owners) == 0 {
		return nil
	}
	if busy {
		return errGapPurgeBusy
	}
	for tx := range owners {
		trx := tm.activeTransactions[tx]
		// A prepared XA manifest is immutable. Do not create a new wait
		// cycle by extending the predicate of a blocked transaction.
		if trx == nil || trx.coordinatorOwned || d.waiting[tx] != nil {
			return errGapPurgeBusy
		}
	}
	for tx, x := range owners {
		d.grant(b, tx, keyGuard{scope.table, gap}, x)
	}
	if len(b.queue) > 0 {
		d.schedule(scope)
	}
	return nil
}
