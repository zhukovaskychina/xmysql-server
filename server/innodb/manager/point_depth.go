package manager

import "time"

// Depth counts unpublished batches ahead of a new collector, including
// the physical writer. Only that writer can install public undo links.
// Keep identities and completion channels, never upstream images/tickets.
const maxPointDepth = 4

type pointFence struct {
	tx       int64
	lsn      uint64
	done     <-chan struct{}
	granted  time.Time
	appended chan struct{} // nil when the frame was already appended at handoff
}

// Immutable once ownership is transferred. All votes in the same batch
// share the exact same bounded list of predecessors.
type pointPrefix struct {
	fences [maxPointDepth]pointFence
	depth  int
}

func (p *pointPrefix) live() pointPrefix {
	var pending pointPrefix
	for _, f := range p.fences[:p.depth] {
		select {
		case <-f.done:
		default:
			pending.fences[pending.depth] = f
			pending.depth++
		}
	}
	return pending
}

func (p *pointPrefix) permits(head *rowLink) bool {
	if p != nil {
		for _, f := range p.fences[:p.depth] {
			if f.tx == head.tx && f.lsn == head.lsn {
				return true
			}
		}
	}
	return false
}

// Normally require a full batch of waiters. A tight FIFO deadline can
// admit a smaller batch, never extend the vote window or exceed the cap.
func pointDepthLimit(live, queued, width int, syncCost, prepareCost, untilDeadline time.Duration, backoff bool) int {
	if backoff || live == 0 || queued == 0 || width < 2 {
		return 1
	}
	cost := max(prepareCost, 50*time.Microsecond)
	urgent := untilDeadline > 0 && untilDeadline/time.Duration(live+1) <= max(syncCost, cost)
	if queued < width && !urgent {
		return 1
	}
	target := 1 + min(maxPointDepth-1, int(max(syncCost, 0)/cost))
	if urgent {
		target = max(target, live+1)
	}
	return min(maxPointDepth, target, live+max(1, queued/width))
}

// Called under tm.mu before the tail transfers its sole grant. History
// follows the grant, so no other collector can be updating it here.
func (tm *TransactionManager) admitDepth(prefix *pointPrefix, prep time.Duration, h *pointHistory, queue []*rangeWait) bool {
	if tm.redoManager.disableUnified.Load() {
		return false
	}
	if prefix.depth == 0 {
		return true // already appended
	}
	now := time.Now()
	width := tm.redoManager.groupCommit.GetMaxBatchSize()
	if h != nil && h.target > 0 {
		width = min(width, h.target)
		prep = max(prep, h.step*time.Duration(min(width, maxUnifiedMembers)))
	} else {
		width = min(width, initialPointBatch)
	}
	var deadline time.Duration
	if end, ok := queue[0].ctx.Deadline(); ok {
		deadline = end.Sub(now)
	}
	cost := time.Duration(tm.redoManager.pages.reserve.avgNS.Load())
	// The current wait supplies a lower bound even before the first sample.
	if oldest := prefix.fences[0]; oldest.appended == nil {
		cost = max(cost, now.Sub(oldest.granted))
	}
	limit := pointDepthLimit(prefix.depth, len(queue), width, cost, prep, deadline, h != nil && h.misses > 0)
	tm.joint.depthLimit.Store(uint64(limit))
	return prefix.depth < limit
}

// A sealed private batch can start one more collector without publishing
// itself. At capacity, wake on the oldest completion to slide the window.
// No goroutine is spawned, and no lock is held across a dependency wait.
func (b *unifiedBatch) prepareAhead(p *pointHandoff) {
	tail := b.tickets[len(b.tickets)-1]
	tm := b.tm
	if p.prefix == nil {
		return
	}
	// Exclude subsequent stalls at the depth limit from the service
	// time estimate. They are time spent waiting for another batch.
	tail.prepareCost = time.Since(p.prefix.fences[p.prefix.depth-1].granted)
	tm.mu.Lock()
	// The payload is immutable from this point. A predecessor that is
	// already submitting its frame simply leaves us to commit separately.
	select {
	case <-p.done:
		tm.mu.Unlock()
		return
	default:
	}
	p.ready = b
	tm.joint.overlapPrepared.Add(uint64(len(b.group)))
	if tail.offer != nil {
		tm.mu.Unlock()
		return
	}
	// Coordinate late arrivals and window refill under the same lock.
	// Clear this registration before the physical writer can use the tail.
	tail.tx.sealed = tail
	tail.pending = p.prefix
	for !b.taken && tail.offer == nil && !tm.draining && tm.PointCommitError() == nil && !tm.redoManager.disableUnified.Load() {
		pending := p.prefix.live()
		if pending.depth == 0 {
			break
		}
		// Refill only after the new physical writer has installed its
		// undo links. Racing that short critical section could make the
		// writer fall back to separate fences, or lose a refill opportunity.
		oldest := pending.fences[0]
		if !oldest.ready() {
			tm.mu.Unlock()
			select {
			case <-oldest.appended:
			case <-oldest.done:
			}
			tm.mu.Lock()
			continue
		}
		if len(tm.ranges.waiting) > 0 {
			tm.reservePointLocked(tail, nil, &pending)
			if tail.offer != nil {
				break
			}
		}
		tm.mu.Unlock()
		<-oldest.done
		tm.mu.Lock()
	}
	if !b.taken {
		tail.tx.sealed = nil
		tail.pending = nil
	}
	tm.mu.Unlock()
}

// The first waiting writer may have arrived alone. Retry its transfer
// when more writers join the FIFO and make a full batch possible.
func (tm *TransactionManager) offerSealedHead(queue []*rangeWait) {
	head := queue[0]
	if head.prepare == nil || !head.hotPoint() {
		return
	}
	owner := tm.activeTransactions[int64(head.edges[0].BlockingTxID)]
	if owner == nil || owner.sealed == nil {
		return
	}
	t := owner.sealed
	if t.pending == nil {
		if len(queue) == 1 {
			tm.reservePointLocked(t, nil, &pointPrefix{})
		}
		return
	}
	pending := t.pending.live()
	if pending.depth > 0 && pending.depth < maxPointDepth && pending.fences[0].ready() {
		tm.reservePointLocked(t, nil, &pending)
	}
}

func (f pointFence) ready() bool {
	if f.appended == nil {
		return true
	}
	select {
	case <-f.appended:
		return true
	default:
		return false
	}
}
