package manager

import (
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/buffer_pool"
)

// Called under the instance latch. Never block on the I/O worker. Even
// when the queue fills the registry owns the frame until a successful write.
func (bpm *OptimizedBufferPoolManager) scheduleEviction(p *buffer_pool.BufferPage) {
	if !p.IsDirty() {
		return
	}
	d := bpm.shardFor(makePageID(p.GetSpaceID(), p.GetPageNo()))
	d.dirtyMutex.Lock()
	if !p.IsDirty() {
		d.dirtyMutex.Unlock()
		return
	}
	bpm.trackDirtyLocked(p)
	d.dirtyMutex.Unlock()
	atomic.AddUint64(&bpm.stats.pendingLRUFlushes, 1)
	select {
	case bpm.lruFlushQueue <- p:
	default:
		decrementAtomicIfPositive(&bpm.stats.pendingLRUFlushes)
		select {
		case bpm.cleanerWake <- struct{}{}:
		default:
		}
	}
}

// A bounded pass starts at the oldest unattempted frame. Rotate attempts
// so a failing or continually redirtied page cannot starve the tail.
func (bpm *OptimizedBufferPoolManager) dirtyBatch(limit int) []*buffer_pool.BufferPage {
	start := 0
	if limit > 0 {
		start = int(bpm.dirtyCursor.Add(1)-1) % len(bpm.dirty)
	}
	var pages []*buffer_pool.BufferPage
	for i := range bpm.dirty {
		d := &bpm.dirty[(start+i)%len(bpm.dirty)]
		d.dirtyMutex.Lock()
		n := d.dirtyOrder.Len()
		if limit > 0 {
			n = min(n, limit-len(pages))
		}
		e := d.dirtyOrder.Front()
		for range n {
			next := e.Next()
			pages = append(pages, e.Value.(*buffer_pool.BufferPage))
			if limit > 0 {
				d.dirtyOrder.MoveToBack(e)
			}
			e = next
		}
		d.dirtyMutex.Unlock()
		if limit > 0 && len(pages) == limit {
			break
		}
	}
	return pages
}

func (bpm *OptimizedBufferPoolManager) flushBatch(pages []*buffer_pool.BufferPage) error {
	_, err := bpm.flushPages(pages, time.Time{})
	return err
}

func (bpm *OptimizedBufferPoolManager) backgroundFlush() {
	defer bpm.wg.Done()
	interval := bpm.config.FlushInterval
	// The ticker may have started just before this goroutine was scheduled.
	next := time.Now().Add(interval - min(interval, cleanerQuantum)/2)
	for {
		pressureOnly := false
		select {
		case <-bpm.stopChan:
			return
		case tick := <-bpm.flushTicker.C:
			pressureOnly = tick.Before(next)
			if !pressureOnly {
				next = tick.Add(interval)
			}
		case <-bpm.cleanerWake:
		}
		ran, err := bpm.runCleaner(pageLogSoftLimit, pressureOnly)
		if !ran {
			continue
		}
		if err != nil {
			atomic.AddUint64(&bpm.stats.cleanerErrors, 1)
		}
		atomic.AddUint64(&bpm.stats.backgroundOps, 1)
	}
}

func cleanerBudget(dirty, capacity uint64) int {
	budget := uint64(1)
	switch {
	case dirty*4 >= capacity*3:
		budget = BATCH_FLUSH_SIZE
	case dirty*2 >= capacity:
		budget = 32
	case dirty*4 >= capacity:
		budget = 8
	}
	return int(min(dirty, budget))
}

func (bpm *OptimizedBufferPoolManager) cleanerPass(logThreshold int64) error {
	_, err := bpm.runCleaner(logThreshold, false)
	return err
}

// Between ordinary ticks sample pressure without flushing idle/cold pages
// faster. Eviction wakeups share the same credit as periodic work.
func (bpm *OptimizedBufferPoolManager) runCleaner(logThreshold int64, pressureOnly bool) (bool, error) {
	bpm.cleanerMu.Lock()
	defer bpm.cleanerMu.Unlock()
	s := flushSample{
		now:        time.Now(),
		dirty:      atomic.LoadUint64(&bpm.stats.dirtyPages),
		pool:       uint64(bpm.config.PoolSize),
		admissions: atomic.LoadUint64(&bpm.stats.dirtyAdmissions),
	}
	r := bpm.pageLog.Load()
	var size int64
	var cfg flushSettings
	if r != nil && !r.closed.Load() {
		w := r.pages
		cfg = w.storage.sysVarManager.flushSettings()
		if cfg.enabled || !pressureOnly {
			w.mu.Lock()
			size, s.appended = w.size, w.appendedBytes
			w.mu.Unlock()
			s.live = max(0, size-walPreamble)
		}
	}
	c := &bpm.controller
	if c.source != r || !cfg.enabled {
		*c = flushController{source: r}
	}
	if pressureOnly {
		if !cfg.enabled {
			return false, nil
		}
		cold := float64(s.dirty) <= float64(s.pool)*cfg.dirtyLow
		if cold && (s.live == 0 || float64(s.live) < cfg.walLow*pageLogLimit) {
			// Keep a baseline before a burst without spending any credit.
			c.observeLoad(s)
			return false, nil
		}
	}
	atomic.AddUint64(&bpm.stats.cleanerCycles, 1)
	plan := flushPlan{budget: cleanerBudget(s.dirty, s.pool)}
	obs := flushObservation{live: uint64(s.live)}
	minRetire := min(logThreshold/8, pageLogReclaim)
	if cfg.enabled {
		plan = c.plan(s, cfg)
		obs.enabled = 1
		obs.redo, obs.dirty, obs.target = uint64(c.redoRate), uint64(c.dirtyRate), uint64(plan.target)
		// Reclaim a safe prefix before the soft limit, amortizing manifest sync.
		logThreshold = min(logThreshold, max(int64(pageLogReclaim), int64(cfg.walLow*pageLogLimit)))
	} else if size >= pageLogSoftLimit {
		plan.budget = min(int(s.dirty), BATCH_FLUSH_SIZE)
	}
	atomic.StoreUint64(&bpm.stats.cleanerBudget, uint64(plan.budget))
	due := size > walPreamble && size >= logThreshold
	var err error
	if plan.budget > 0 {
		start := time.Now()
		var completed int
		if due || plan.byAge {
			var deadline time.Time
			if cfg.enabled {
				deadline = start.Add(cleanerQuantum)
			}
			completed, err = bpm.flushCheckpointBatch(plan.budget, deadline)
		} else {
			completed, err = bpm.flushPages(bpm.dirtyBatch(plan.budget), time.Time{})
		}
		if cfg.enabled {
			c.observeIO(completed, time.Since(start))
		}
	}
	obs.io = uint64(c.ioRate)
	bpm.cleanerSample.Store(&obs)
	if err != nil || !due {
		return true, err
	}
	// Even with no pending pages a previous space sync may need retrying.
	w := r.pages
	if !w.gate.TryLock() {
		return true, nil
	}
	defer w.gate.Unlock()
	if r.closed.Load() || w.size <= walPreamble || w.size < logThreshold {
		return true, nil
	}
	advanced, err := w.advanceLocked(minRetire)
	if advanced {
		atomic.AddUint64(&bpm.stats.cleanerCheckpoints, 1)
	}
	return true, err
}
