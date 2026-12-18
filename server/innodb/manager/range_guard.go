package manager

import (
	"context"
	"hash/maphash"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// KeyRange is inclusive. Integer predicates use exact signed boundaries.
// Opaque carries the exact serialized key. A nonempty End gives the
// inclusive upper bound of a byte-ordered string or composite prefix.
type KeyRange struct {
	Low, High int64
	Opaque    string
	// Index identifies an ordered integer tuple. Empty names use clustered
	// record identity or the scalar primary interval used by older releases.
	Index       string
	Start, End  string
	Mutation    bool
	Mode        LockMode
	StatementID uint64
}

func (s KeyRange) opaqueHigh() string {
	if s.End != "" {
		return s.End
	}
	return s.Opaque
}

func (a KeyRange) overlaps(b KeyRange) bool {
	if a.Index != b.Index {
		return false
	}
	// Gap holders do not conflict with each other, even for FOR UPDATE.
	// An insert also owns its clustered record. Distinct inserts may
	// therefore share a gap without allowing duplicate primary keys.
	if a.Mode == LOCK_MODE_GAP || b.Mode == LOCK_MODE_GAP {
		if a.Mode != LOCK_MODE_INSERT_INTENTION && b.Mode != LOCK_MODE_INSERT_INTENTION {
			return false
		}
	}
	// The predicate protects the scan from concurrent mutations. Readers
	// arbitrate S/X access on the records they find, not on an empty range.
	if a.Mode == LOCK_MODE_NEXT_KEY && b.Mode == LOCK_MODE_NEXT_KEY {
		return false
	}
	if a.Index != "" {
		// Distinct rows may share a non-unique secondary value. Writers still
		// take exclusive clustered record locks, independently of these intents.
		if a.Mutation && b.Mutation {
			return false
		}
		return a.Start <= b.End && b.Start <= a.End
	}
	if a.Opaque != "" && b.Opaque != "" {
		return a.Opaque <= b.opaqueHigh() && b.Opaque <= a.opaqueHigh()
	}
	if a.Opaque != "" || b.Opaque != "" {
		return true
	}
	return a.Low <= b.High && b.Low <= a.High
}

type keyGuard struct {
	table string
	span  KeyRange
}
type rangeScope struct{ table, index string }

func (g keyGuard) scope() rangeScope { return rangeScope{g.table, g.span.Index} }

type rangeWait struct {
	pointTarget pointTarget
	prepare     chan struct{}
	ticket      *commitTicket
	successor   *Transaction
	// The point holder remains a transitive blocker of every follower.
	// It must be able to take the mutation lock that finishes its UPDATE.
	pointOwner int64
	tx         int64
	guard      keyGuard
	x          bool
	ctx        context.Context
	since      time.Time
	edges      []WaitEdge
	ready      chan struct{}
	err        error
}

type rangeBucket struct {
	shard           *rangeShard
	ordered, opaque *rangeGrant
	serial          uint64
	queue           []*rangeWait
	hot             bool // one exclusive point holder followed by identical X requests
}

// Lock order: tm.mu.RLock then one shard for uncontended grants. The
// exclusive tm.mu freezes all shards for the global wait graph, release,
// transaction outcomes and atomic XA snapshots. Never upgrade in place.
type rangeShard struct {
	gaps    atomic.Int64
	mu      sync.Mutex
	held    map[int64]map[heldKey]*rangeGrant
	buckets map[rangeScope]*rangeBucket
}

var rangeSeed = maphash.MakeSeed()

type rangeDirectory struct {
	wait, hold                           stageTimer
	releasing                            commitDependency // set only during durable release under tm.mu
	shards                               [32]rangeShard
	waiting                              map[int64]*rangeWait
	waits, deadlocks, timeouts, canceled uint64
}

func (d *rangeDirectory) shard(table string) *rangeShard {
	return &d.shards[maphash.String(rangeSeed, table)%uint64(len(d.shards))]
}

func (d *rangeDirectory) bucket(g keyGuard) *rangeBucket {
	s := d.shard(g.table)
	if s.buckets == nil {
		s.buckets = make(map[rangeScope]*rangeBucket)
		s.held = make(map[int64]map[heldKey]*rangeGrant)
	}
	scope := g.scope()
	if b := s.buckets[scope]; b != nil {
		return b
	}
	b := &rangeBucket{shard: s}
	s.buckets[scope] = b
	return b
}

func (d *rangeDirectory) grant(b *rangeBucket, tx int64, g keyGuard, x bool) {
	held := b.shard.held
	if held[tx] == nil {
		held[tx] = make(map[heldKey]*rangeGrant)
	}
	key, bit := recordKey(g)
	node := held[tx][key]
	if node == nil {
		node = &rangeGrant{tx: tx, span: key.interval()}
		if bit != 0 && x {
			node.acquired = time.Now()
		}
		held[tx][key] = node
		b.add(node)
	}
	node.records |= bit
	if x {
		node.exclusive = true
		node.writers |= bit
	}
}

func rangeLockType(x bool) LockType {
	if x {
		return LOCK_X
	}
	return LOCK_S
}

// Include earlier incompatible requests in the graph. A transaction already
// blocking a waiter may finish acquiring its own record/intent combination;
// otherwise a single UPDATE could form a cycle with its own waiting follower.
func (d *rangeDirectory) blockers(b *rangeBucket, w *rangeWait, prior []*rangeWait) []WaitEdge {
	edges := w.edges[:0]
	index := w.guard.span.Index
	if index == "" {
		index = "PRIMARY"
	}
	add := func(tx int64, span KeyRange, x bool) {
		edges = append(edges, WaitEdge{
			WaitingTxID: uint64(w.tx), BlockingTxID: uint64(tx), ResourceID: w.guard.table + "/" + index,
			Since: w.since, LockType: rangeLockType(w.x), Mode: w.guard.span.Mode, IndexName: index,
			BlockingType: rangeLockType(x), BlockingMode: span.Mode,
		})
	}
	// A homogeneous exclusive queue already identifies the sole blocker
	// of the head. An identical follower needs only its predecessor edge.
	if b.hot && len(prior) > 0 && w.x && prior[0].guard == w.guard && int64(prior[0].edges[0].BlockingTxID) != w.tx {
		last := prior[len(prior)-1]
		add(last.tx, last.guard.span, true)
		return edges
	}
	owners := make(map[int64]bool)
	b.visit(&w.guard.span, func(g *rangeGrant) {
		if g.tx == w.tx || owners[g.tx] {
			return
		}
		writer, conflict := g.conflict(&w.guard.span, w.x)
		if !conflict {
			return
		}
		owners[g.tx] = true
		add(g.tx, g.span, writer)
	})
	if b.hot && len(prior) > 0 {
		head := prior[0]
		// All followers request the same point. A disjoint request cannot
		// conflict with any of them. The owner can still finish its mutation.
		if int64(head.edges[0].BlockingTxID) == w.tx || !head.guard.span.overlaps(w.guard.span) {
			return edges
		}
	}
	for i := len(prior) - 1; i >= 0; i-- {
		p := prior[i]
		if !(p.x || w.x) || !p.guard.span.overlaps(w.guard.span) {
			continue
		}
		// Prior requests have already been evaluated in FIFO order.
		// An edge to this later request can only be to a granted lock.
		blockedByUs := p.pointOwner != 0 && p.pointOwner == w.tx
		for _, edge := range p.edges {
			if int64(edge.BlockingTxID) == w.tx {
				blockedByUs = true
				break
			}
		}
		if blockedByUs {
			continue
		}
		if !owners[p.tx] {
			add(p.tx, p.guard.span, p.x)
		}
		// A preceding exclusive request for the identical guard already
		// depends on every conflicting request ahead of it.
		if p.x && p.guard == w.guard {
			break
		}
	}
	return edges
}

// tryRangeGrant returns a bucket only if this request must wait. The
// caller holds either the shared lifecycle lock and the table shard,
// or the exclusive lifecycle lock.
func (tm *TransactionManager) tryRangeGrant(w *rangeWait, s *rangeShard) (*rangeBucket, error) {
	if err := tm.PointCommitError(); err != nil {
		return nil, err
	}
	d := &tm.ranges
	tx, g := w.tx, w.guard
	if err := w.ctx.Err(); err != nil {
		return nil, err
	}
	if tm.draining || tm.activeTransactions[tx] == nil || tm.activeTransactions[tx].rollbackOnly || tm.activeTransactions[tx].coordinatorOwned || tm.finishing[tx] || d.waiting[tx] != nil {
		return nil, ErrInvalidTrxState
	}
	key, bit := recordKey(g)
	if old := s.held[tx][key]; old != nil && old.covers(bit, w.x) {
		return nil, nil
	}
	// An existing X record covers its own mutation. Avoid adding a
	// second tree node and rescheduling the same queue on every UPDATE.
	// Statement leases and gap/insert intentions have separate lifetimes.
	if bit != 0 && w.x && key.span.Mutation && key.span.Mode == LOCK_MODE_RECORD {
		record := key
		record.span.Mutation = false
		if old := s.held[tx][record]; old != nil && old.covers(bit, true) {
			return nil, nil
		}
	}
	// Do not allow an in-flight dependent writer to widen its lock set.
	if p := tm.activeTransactions[tx].parent; p != nil {
		select {
		case <-p.done:
			if p.err != nil {
				return nil, p.err
			}
		default:
			return nil, ErrInvalidTrxState
		}
	}
	b := d.bucket(g)
	w.edges = d.blockers(b, w, b.queue)
	if len(w.edges) != 0 {
		return b, nil
	}
	d.grant(b, tx, g, w.x)
	return nil, nil
}

func (tm *TransactionManager) LockKeyRange(ctx context.Context, tx int64, table string, span KeyRange, exclusive bool) error {
	if span.Low > span.High || span.Start > span.End {
		return nil
	}
	d := &tm.ranges
	g := keyGuard{strings.ToLower(table), span}
	s := d.shard(g.table)
	request := rangeWait{tx: tx, guard: g, x: exclusive, ctx: ctx}
	tm.mu.RLock()
	s.mu.Lock()
	b, err := tm.tryRangeGrant(&request, s)
	s.mu.Unlock()
	tm.mu.RUnlock()
	if b == nil {
		return err
	}
	if intent, ok := ctx.Value(pointCommitKey{}).(pointIntent); ok && request.exclusivePoint() && intent.target.guard == g && intent.eligible != nil && intent.eligible() {
		request.pointTarget = intent.target
	}
	// Recheck admission and blockers after changing lock modes. A holder
	// may have committed, or the transaction itself may have rolled back.
	tm.mu.Lock()
	w := new(rangeWait)
	*w = request
	w.since = time.Now()
	w.successor = tm.activeTransactions[tx]
	b, err = tm.tryRangeGrant(w, s)
	if b == nil {
		tm.mu.Unlock()
		return err
	}
	if d.waiting == nil {
		d.waiting = make(map[int64]*rangeWait)
	}
	for {
		d.waiting[tx] = w
		var cycle []int64
		// A new waiter without any granted locks cannot be a blocker.
		for i := range d.shards {
			if len(d.shards[i].held[tx]) > 0 {
				cycle = d.cycle(tx)
				break
			}
		}
		if cycle == nil {
			break
		}
		delete(d.waiting, tx)
		victim := tm.rangeVictim(cycle)
		tm.activeTransactions[victim].rollbackOnly = true
		d.deadlocks++
		if victim == tx {
			tm.mu.Unlock()
			return ErrDeadlockDetected
		}
		// Wake the selected waiter through its own SQL rollback boundary.
		// Keep its granted locks until undo has completed.
		d.cancel(victim, ErrDeadlockDetected)
		b, err = tm.tryRangeGrant(w, s)
		if b == nil {
			tm.mu.Unlock()
			return err
		}
	}
	d.waits++
	w.ready = make(chan struct{})
	prepare, _ := ctx.Value(preparationKey{}).(func())
	if prepare != nil && w.exclusivePoint() {
		w.prepare = make(chan struct{})
	}
	mixed := b.hot && (!w.x || b.queue[0].guard != w.guard)
	if len(b.queue) == 0 {
		b.hot = w.hotPoint()
	}
	b.queue = append(b.queue, w)
	if mixed {
		b.hot = false
		d.schedule(g.scope())
	} else if b.hot {
		tm.offerSealedHead(b.queue)
	}
	tm.mu.Unlock()
	select {
	case <-w.prepare:
		prepare()
		select {
		case <-w.ready:
			return w.err
		case <-ctx.Done():
		}
	case <-w.ready:
		// complete publishes the final result before closing ready. A successful
		// handoff need not race the next committer for the global lifecycle lock.
		return w.err
	case <-ctx.Done():
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	// A grant and cancellation may race. The first decision under mu wins.
	if w.ticket != nil {
		tm.finishPoint(w.ticket, ctx.Err())
	} else if d.waiting[tx] == w {
		d.cancel(tx, ctx.Err())
	}
	return w.err
}

func (d *rangeDirectory) complete(w *rangeWait, err error) {
	d.wait.record(w.since)
	delete(d.waiting, w.tx)
	w.err = err
	if err == context.DeadlineExceeded {
		d.timeouts++
	} else if err != nil && err != ErrDeadlockDetected {
		d.canceled++
	}
	close(w.ready)
}

func (w *rangeWait) exclusivePoint() bool {
	s := w.guard.span
	point := s.Index == "" && s.End == "" && s.Low == s.High || s.Index == "PRIMARY" && s.Start != "" && s.Start == s.End
	return point && w.x && s.Mode == LOCK_MODE_RECORD && !s.Mutation && s.StatementID == 0
}
func (w *rangeWait) hotPoint() bool {
	return w.exclusivePoint() && len(w.edges) == 1 && w.edges[0].BlockingType == LOCK_X && w.edges[0].BlockingMode == LOCK_MODE_RECORD
}

// Only the head needs a fresh ownership check. The successor already
// points to that transaction. Mixed queues require a full rebuild.
func (d *rangeDirectory) handoff(b *rangeBucket) bool {
	head := b.queue[0]
	if head.err != nil || head.ctx.Err() != nil {
		return false
	}
	head.edges = d.blockers(b, head, nil)
	if len(head.edges) != 0 {
		return head.hotPoint()
	}
	d.grant(b, head.tx, head.guard, true)
	d.wakeHead(b)
	return true
}

func (d *rangeDirectory) wakeHead(b *rangeBucket) {
	head := b.queue[0]
	if tx := head.successor; tx != nil && d.releasing.lsn > tx.prior.lsn {
		tx.prior = d.releasing
	}
	d.complete(head, nil)
	b.queue[0] = nil
	b.queue = b.queue[1:]
	b.hot = len(b.queue) > 0
}

// Called with tm.mu held exclusively. Only prioritize a confirmed point
// owner; mixed predicate queues continue to use ordinary commit ordering.
func (d *rangeDirectory) pointFollowers(tx int64) int {
	if len(d.waiting) == 0 {
		return 0
	}
	n := 0
	for i := range d.shards {
		s := &d.shards[i]
		for key := range s.held[tx] {
			b := s.buckets[key.scope()]
			if b != nil && b.hot && len(b.queue) > n && len(b.queue[0].edges) > 0 && int64(b.queue[0].edges[0].BlockingTxID) == tx {
				n = len(b.queue)
			}
		}
	}
	return n
}

// The interval tree orders by interval and serial, never tx. For a
// single-bit X owner, move the node in place instead of removing, searching
// for conflicts, allocating and rebalancing it again. All other grants of
// the outgoing tx are released under the same exclusive lifecycle lock.
func (d *rangeDirectory) transferPoint(b *rangeBucket, key heldKey, node *rangeGrant) bool {
	if !b.hot || len(b.queue) == 0 {
		return false
	}
	w := b.queue[0]
	if !w.hotPoint() || w.err != nil || w.ctx.Err() != nil || int64(w.edges[0].BlockingTxID) != node.tx {
		return false
	}
	k, bit := recordKey(w.guard)
	held := b.shard.held
	if k != key || bit == 0 || node.records != bit || node.writers != bit || held[w.tx][k] != nil {
		return false
	}
	if held[w.tx] == nil {
		held[w.tx] = make(map[heldKey]*rangeGrant)
	}
	node.acquired = time.Now()
	node.tx = w.tx
	held[w.tx][k] = node
	d.wakeHead(b)
	return true
}

// Recompute dependencies in FIFO order before unlocking. Disjoint requests
// and compatible readers can advance together. No stale edges survive a grant.
func (d *rangeDirectory) schedule(scope rangeScope) {
	s := d.shard(scope.table)
	b := s.buckets[scope]
	if b.hot && d.handoff(b) {
		return
	}
	b.hot = false
	// With several contended keys in one bucket, compare only each
	// point's head against the ownership tree. Any shared/range request
	// or mixed numeric/byte domain requires the general FIFO algorithm.
	var tails map[keyGuard]*rangeWait
	if len(b.queue) >= 4 {
		eligible := true
		opaque := b.queue[0].guard.span.opaqueKey()
		for _, w := range b.queue {
			if !w.exclusivePoint() || w.guard.span.opaqueKey() != opaque {
				eligible = false
				break
			}
		}
		if eligible {
			tails = make(map[keyGuard]*rangeWait)
		}
	}
	remaining := b.queue[:0]
	for _, w := range b.queue {
		if w.err != nil {
			d.complete(w, w.err)
			continue
		}
		if err := w.ctx.Err(); err != nil {
			d.complete(w, err)
			continue
		}
		w.pointOwner = 0
		if tails == nil {
			w.edges = d.blockers(b, w, remaining)
		} else if prev := tails[w.guard]; prev != nil {
			// Earlier requests for this key already depend on all current
			// holders. The successor cannot overtake its immediate predecessor.
			w.pointOwner = prev.pointOwner
			e := prev.edges[0]
			e.WaitingTxID = uint64(w.tx)
			e.BlockingTxID = uint64(prev.tx)
			e.Since = w.since
			e.BlockingType = LOCK_X
			e.BlockingMode = LOCK_MODE_RECORD
			w.edges = append(w.edges[:0], e)
		} else {
			w.edges = d.blockers(b, w, nil)
			if w.hotPoint() {
				w.pointOwner = int64(w.edges[0].BlockingTxID)
			} else if len(w.edges) > 0 {
				tails = nil
			}
		}
		if len(w.edges) > 0 {
			if tails != nil {
				tails[w.guard] = w
			}
			remaining = append(remaining, w)
			continue
		}
		d.grant(b, w.tx, w.guard, w.x)
		d.complete(w, nil)
	}
	clear(b.queue[len(remaining):])
	b.queue = remaining
	// A cancellation or a departing reader can leave a homogeneous queue
	// again. Normalize the graph back to one predecessor per follower.
	if len(remaining) > 0 && remaining[0].hotPoint() {
		b.hot = true
		for _, w := range remaining[1:] {
			if !w.x || w.guard != remaining[0].guard {
				b.hot = false
				break
			}
		}
		if b.hot {
			for i := 1; i < len(remaining); i++ {
				w := remaining[i]
				w.edges = d.blockers(b, w, remaining[:i])
			}
		}
	}
	if b.ordered == nil && b.opaque == nil && len(remaining) == 0 {
		delete(s.buckets, scope)
	}
}

func (d *rangeDirectory) cancel(tx int64, err error) {
	if w := d.waiting[tx]; w != nil {
		w.err = err
		scope := w.guard.scope()
		b := d.shard(scope.table).buckets[scope]
		// In a homogeneous X queue only the immediate successor has an
		// edge to this waiter. Splice it out without rewalking the tree
		// and reconstructing the whole graph on every timeout.
		if b.hot && w.hotPoint() {
			for i, q := range b.queue {
				if q != w {
					continue
				}
				if i+1 < len(b.queue) {
					next := b.queue[i+1]
					next.edges[0].BlockingTxID = w.edges[0].BlockingTxID
				}
				if i == 0 {
					b.queue[0] = nil
					b.queue = b.queue[1:]
				} else {
					copy(b.queue[i:], b.queue[i+1:])
					b.queue[len(b.queue)-1] = nil
					b.queue = b.queue[:len(b.queue)-1]
				}
				b.hot = len(b.queue) > 0
				d.complete(w, err)
				return
			}
		}
		b.hot = false
		d.schedule(scope)
	}
}

// A failed point WAL fence leaves the X owner pinned until recovery.
// Wake dependent requests with the storage failure, never a lock timeout.
func (d *rangeDirectory) failPointWaiters(g keyGuard, err error) {
	scope := g.scope()
	b := d.shard(g.table).buckets[scope]
	if b == nil || len(b.queue) == 0 {
		return
	}
	for _, w := range b.queue {
		if w.guard.span.overlaps(g.span) {
			w.err = err
		}
	}
	d.schedule(scope)
}

func (d *rangeDirectory) stopWaiting() {
	for _, w := range d.waiting {
		w.err = ErrInvalidTrxState
	}
	for i := range d.shards {
		for scope, b := range d.shards[i].buckets {
			if len(b.queue) > 0 {
				d.schedule(scope)
			}
		}
	}
}

// ReleaseScan removes only this statement lease, retaining record locks.
func (tm *TransactionManager) ReleaseScan(tx int64, table string, span KeyRange) {
	if span.StatementID == 0 {
		return
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	d := &tm.ranges
	key := heldKey{keyGuard: keyGuard{strings.ToLower(table), span}}
	s := d.shard(key.table)
	grant := s.held[tx][key]
	if grant == nil {
		return
	}
	delete(s.held[tx], key)
	if len(s.held[tx]) == 0 {
		delete(s.held, tx)
	}
	b := s.buckets[key.scope()]
	b.remove(grant)
	d.schedule(key.scope())
}

// Only members of a closed path can be victims. A reachable transaction
// on a different branch of the wait graph must not be rolled back.
func (d *rangeDirectory) cycle(tx int64) []int64 {
	parent := map[int64]int64{tx: tx}
	stack := []int64{tx}
	for len(stack) > 0 {
		current := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		w := d.waiting[current]
		if w == nil {
			continue
		}
		for _, edge := range w.edges {
			next := int64(edge.BlockingTxID)
			if next == tx {
				path := []int64{tx}
				for id := current; id != tx; id = parent[id] {
					path = append(path, id)
				}
				return path
			}
			if _, seen := parent[next]; !seen && d.waiting[next] != nil {
				parent[next] = current
				stack = append(stack, next)
			}
		}
	}
	return nil
}

// Estimate rollback work from the live undo directory without loading
// spilled payloads. Preserve requester-as-victim on equal cost.
func (tm *TransactionManager) rangeVictim(path []int64) int64 {
	u := tm.undoManager
	if u != nil {
		u.mu.RLock()
		defer u.mu.RUnlock()
	}
	victim := path[0]
	best := ^uint64(0)
	for _, id := range path {
		trx := tm.activeTransactions[id]
		if trx == nil || trx.coordinatorOwned || tm.finishing[id] {
			continue
		}
		var size uint64
		if u != nil {
			for _, entry := range u.logs[id] {
				size += uint64(max(len(entry.Data), int(entry.slot.size))) + 1
			}
		}
		cost := max(size, trx.UndoLogSize)
		if cost < best {
			best = cost
			victim = id
		}
	}
	return victim
}

func (d *rangeDirectory) release(tx int64) {
	d.cancel(tx, ErrInvalidTrxState)
	for i := range d.shards {
		s := &d.shards[i]
		held := s.held[tx]
		if len(held) == 0 {
			continue
		}
		delete(s.held, tx)
		// Remove every interval of this owner before handing off a queue.
		queued := make(map[rangeScope]bool)
		for g, node := range held {
			scope := g.scope()
			b := s.buckets[scope]
			d.hold.record(node.acquired)
			if d.transferPoint(b, g, node) {
				continue
			}
			b.remove(node)
			if len(b.queue) > 0 {
				// A homogeneous queue depends on just one owner. Unrelated
				// commits need neither a tree search nor a queue reschedule.
				if !b.hot || int64(b.queue[0].edges[0].BlockingTxID) == tx {
					queued[scope] = true
				}
			} else if b.ordered == nil && b.opaque == nil {
				delete(s.buckets, scope)
			}
		}
		for scope := range queued {
			d.schedule(scope)
		}
	}
}

func (tm *TransactionManager) RangeWaitEdges() []WaitEdge {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	var out []WaitEdge
	for _, w := range tm.ranges.waiting {
		for _, edge := range w.edges {
			edge.WaitDuration = time.Since(edge.Since)
			out = append(out, edge)
		}
	}
	return out
}

type RangeLockStats struct {
	Pending                              int
	Waits, Deadlocks, Timeouts, Canceled uint64
}

func (tm *TransactionManager) RangeLockStats() RangeLockStats {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	d := &tm.ranges
	return RangeLockStats{Pending: len(d.waiting), Waits: d.waits, Deadlocks: d.deadlocks, Timeouts: d.timeouts, Canceled: d.canceled}
}
