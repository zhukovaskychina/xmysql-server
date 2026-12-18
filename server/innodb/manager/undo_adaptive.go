package manager

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/logger"
)

// PurgePlan is a snapshot of the last selection, not a promise to free
// these records. Publication still checks the read views under u.mu.
type PurgePlan struct {
	Eligible    int // undo records, excluding pinned and unexpired transactions
	Pinned      int // expired transactions protected by one or more snapshots
	Workers     int
	Batch       int
	Pause       time.Duration
	Pressure    int // 0 normal, 1 busy, 2 saturated
	SyncLatency time.Duration
	Queued      int
	started     time.Time
}

type purgeControl struct {
	last   atomic.Pointer[PurgePlan]
	pauses atomic.Uint64

	// Protected by UndoLogManager.mu along with foreground group writes.
	avg     time.Duration
	sampled time.Time
	samples int

	// A single earliest deadline coalesces commits. A later commit must
	// never push back an already scheduled pass.
	mu  sync.Mutex
	due time.Time
}

const purgeSampleLifetime = 15 * time.Second

func (u *UndoLogManager) observeUndoSyncLocked(now time.Time, elapsed time.Duration) {
	c := &u.control
	if c.samples == 0 || now.Sub(c.sampled) >= purgeSampleLifetime {
		c.avg = elapsed
		c.samples = 1
	} else {
		c.avg += (elapsed - c.avg) / 8
		c.samples = min(c.samples+1, 3)
	}
	c.sampled = now
}

func (u *UndoLogManager) syncLatencyLocked(now time.Time) time.Duration {
	if u.control.samples < 3 || now.Sub(u.control.sampled) >= purgeSampleLifetime {
		return 0
	}
	return u.control.avg
}

// The pending group queue and the foreground page + control-log barrier
// are local signals of contention, not system-wide disk utilization.
func purgePolicy(limit, tables, eligible int, latency time.Duration, queued int) PurgePlan {
	p := PurgePlan{Eligible: eligible, SyncLatency: latency, Queued: queued, Workers: 2, Batch: 128, Pause: time.Millisecond}
	switch {
	case latency >= 20*time.Millisecond || queued >= 32:
		p.Pressure, p.Workers, p.Batch, p.Pause = 2, 1, 32, 4*time.Millisecond
	case latency >= 5*time.Millisecond || queued >= 8:
		p.Pressure, p.Workers, p.Batch, p.Pause = 1, 2, 64, 2*time.Millisecond
	case eligible >= 256:
		p.Workers = min(16, 4+4*(eligible/1024))
		p.Batch, p.Pause = 512, 250*time.Microsecond
	}
	p.Workers = min(p.Workers, limit, tables)
	return p
}

// Only called outside the undo directory and tree latches. Shutdown
// bypasses voluntary delays but never interrupts a generation switch.
func (u *UndoLogManager) purgePause(p PurgePlan) {
	u.control.pauses.Add(1)
	timer := time.NewTimer(p.Pause)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-u.shutdown:
	}
}

func (u *UndoLogManager) wakePurge(after time.Duration) {
	if after >= time.Minute {
		return
	} // the periodic sweep will reevaluate it
	when := time.Now().Add(max(after, 50*time.Millisecond))
	c := &u.control
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.due.IsZero() && !when.Before(c.due) {
		return
	}
	c.due = when
	select {
	case u.purgeChan <- struct{}{}:
	default:
	}
}

// SchedulePurge preserves the existing asynchronous API. A pass scans all
// eligible transactions rather than just the caller's ID.
func (u *UndoLogManager) SchedulePurge(_ int64) { u.wakePurge(0) }

// A generation switch copies every retained image, even if just one row
// expired. Batch expiry waves for large histories. Bound the extra delay
// from the last successful switch, never from the most recent write.
// Explicit Purge, short retention and small histories stay responsive.
func (u *UndoLogManager) backgroundPurgeDelayLocked(now time.Time) time.Duration {
	if u.totalLogs < 4096 || u.purgeThreshold < time.Minute || u.lastCompaction.IsZero() {
		return 0
	}
	interval := min(15*time.Second, u.purgeThreshold/20)
	if u.history.pressure() {
		interval = min(interval, 3*time.Second)
	}
	return max(0, u.lastCompaction.Add(interval).Sub(now))
}

func (u *UndoLogManager) purgeWorker() {
	defer u.worker.Done()
	c := &u.control
	for {
		c.mu.Lock()
		if c.due.IsZero() {
			c.due = time.Now().Add(time.Minute)
		}
		wait := time.Until(c.due)
		c.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-u.shutdown:
			timer.Stop()
			return
		case <-u.purgeChan:
			timer.Stop()
			continue
		case <-timer.C:
		}
		c.mu.Lock()
		c.due = time.Time{}
		c.mu.Unlock()
		u.mu.RLock()
		delay := u.backgroundPurgeDelayLocked(time.Now())
		u.mu.RUnlock()
		if delay > 0 {
			u.wakePurge(delay)
			continue
		}
		if err := u.Purge(); err != nil && !errors.Is(err, os.ErrClosed) {
			logger.Warnf("undo purge: %v", err)
			u.wakePurge(5 * time.Second)
		}
	}
}
