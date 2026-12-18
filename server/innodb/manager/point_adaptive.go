package manager

import "time"

const initialPointBatch = 8

// The history travels with the exclusive grant across direct transfers.
// Only the collecting leader accesses it. A new leader can start after
// the previous one finishes observing its batch and seals the WAL frame.
// Removing the grant also drops its history. No key directory is retained.
type pointHistory struct {
	step    time.Duration // smoothed time from one vote to the next
	target  int
	backoff time.Duration
	misses  int
}

type pointBatch struct {
	start, deadline  time.Time
	window, syncTime time.Duration
	limit            int
	history          *pointHistory
	trimmed          bool
}

// Plan once per chain, using the live FIFO depth at the first transfer.
// The configured caps apply even if the previous collector saw larger ones.
func (b *pointBatch) plan(h *pointHistory, depth int) {
	b.history = h
	if h.target == 0 {
		h.target = initialPointBatch
	}
	ceiling := b.window
	b.syncTime = max(b.syncTime, 0)
	floor := max(time.Nanosecond, ceiling/8)
	// Budget two recent syncs, or four if an entire batch is queued.
	// A cold row gets half the ceiling to sample its first handoffs.
	cost := 2 * min(b.syncTime, ceiling)
	if depth >= h.target {
		cost *= 2
	}
	if h.step == 0 {
		cost = max(cost, ceiling/2)
	} else {
		cost = max(cost, 2*h.step)
	}
	b.window = min(ceiling, max(floor, cost))
	if h.misses >= 4 {
		// A slow period can make all subsequent votes miss the reduced
		// window. Occasionally give one successor a full bounded probe.
		b.window = ceiling
		b.limit = 2
	} else if h.backoff > 0 {
		b.window = min(b.window, max(floor, h.backoff))
	}
	b.limit = min(b.limit, depth+1, h.target)
	if h.step > 0 {
		b.limit = min(b.limit, 1+max(1, int(b.window/h.step)))
	}
	b.deadline = b.start.Add(b.window)
}

// queue[0] is about to receive the lock. Protect the first writer that
// will still be waiting. Never renew the deadline on a later transfer.
func (b *pointBatch) protectWaiter(queue []*rangeWait) {
	if len(queue) < 2 {
		return
	}
	if end, ok := queue[1].ctx.Deadline(); ok {
		if cutoff := end.Add(-b.syncTime); cutoff.Before(b.deadline) {
			b.deadline = cutoff
			b.trimmed = true
		}
	}
}

func (b *pointBatch) canOffer(now time.Time, first bool) bool {
	// Always allow an initial sample, but don't start another write
	// when the estimated handoff no longer fits in the remaining budget.
	remaining := b.deadline.Sub(now)
	return remaining > 0 && (first || remaining >= b.history.step)
}

// Measure only admitted votes. Idle time waiting for a missing vote is
// not a service-time sample. Misses reduce both budgets; a fast full
// batch can grow by half on the next round.
func (b *pointBatch) observe(width int, elapsed time.Duration, expired bool) {
	h := b.history
	if width > 1 {
		sample := max(time.Nanosecond, elapsed/time.Duration(width-1))
		if h.step == 0 {
			h.step = sample
		} else {
			h.step += (sample - h.step) / 4
		}
	}
	if expired {
		h.misses = h.misses%4 + 1
		h.target = max(2, h.target/2)
		h.backoff = max(time.Nanosecond, b.window/2)
		return
	}
	if width > 1 {
		h.misses = 0
		h.backoff = 0
		if width == h.target && elapsed <= b.window/2 {
			h.target += h.target / 2
		}
	}
}
