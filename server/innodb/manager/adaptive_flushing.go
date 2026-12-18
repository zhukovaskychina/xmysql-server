package manager

import (
	"math"
	"time"
)

const cleanerQuantum = 100 * time.Millisecond

// Admissions count clean-to-dirty transitions. Appended counts actual frame
// bytes, monotonically across checkpoints. LSN gaps can belong to redo.log.
type flushSample struct {
	now                               time.Time
	dirty, pool, admissions, appended uint64
	live                              int64
}

type flushPlan struct {
	budget int
	target float64
	byAge  bool
}

type flushController struct {
	source                      *RedoLogManager
	sample                      flushSample
	last                        time.Time
	dirtyRate, redoRate, ioRate float64
	credit                      float64
}

func (c *flushController) observeIO(pages int, elapsed time.Duration) {
	if pages <= 0 || elapsed <= 0 {
		return
	}
	rate := float64(pages) / elapsed.Seconds()
	// Back off immediately after a slow batch. Recover gradually, so a single
	// cached write cannot make a slow device look arbitrarily fast.
	if c.ioRate == 0 || rate < c.ioRate {
		c.ioRate = rate
		return
	}
	c.ioRate += 0.25 * (min(rate, c.ioRate*4) - c.ioRate)
}

func ramp(v, lo, hi float64) float64 {
	return min(1, max(0, (v-lo)/(hi-lo)))
}

func (c *flushController) observeLoad(s flushSample) {
	prev := c.sample
	if prev.now.IsZero() || s.admissions < prev.admissions || s.appended < prev.appended {
		c.sample = s
		c.dirtyRate, c.redoRate = 0, 0
	} else if dt := s.now.Sub(prev.now); dt >= cleanerQuantum {
		// One-second time constant, independent of ticker frequency.
		alpha := -math.Expm1(-dt.Seconds())
		c.dirtyRate += alpha * (float64(s.admissions-prev.admissions)/dt.Seconds() - c.dirtyRate)
		c.redoRate += alpha * (float64(s.appended-prev.appended)/dt.Seconds() - c.redoRate)
		c.sample = s
	}
}

func (c *flushController) plan(s flushSample, cfg flushSettings) flushPlan {
	c.observeLoad(s)
	dirtyRatio := float64(s.dirty) / float64(max(s.pool, 1))
	age := float64(s.live) / pageLogLimit
	// Give the cleaner up to two seconds of headroom before the WAL soft
	// limit. Never translate a logical LSN distance into physical bytes.
	logPressure := 0.0
	if age >= cfg.walLow {
		logPressure = ramp(age+2*c.redoRate/pageLogLimit, cfg.walLow, float64(pageLogSoftLimit)/pageLogLimit)
	}
	dirtyPressure := ramp(dirtyRatio, cfg.dirtyLow, cfg.dirtyHigh)
	pressure := max(dirtyPressure, logPressure)
	rate := 1.0
	if pressure > 0 {
		// Match incoming dirty pages first, then drain the backlog. Normal
		// capacity is the midpoint. Only pressure can borrow the peak budget.
		normal := min(float64(cfg.io), float64(cfg.maxIO))
		rate = min(normal, max(1, c.dirtyRate+2*normal*pressure))
		rate += (float64(cfg.maxIO) - normal) * ramp(pressure, 0.5, 1)
	}
	ceiling := float64(cfg.maxIO)
	if c.ioRate > 0 {
		ceiling = min(ceiling, max(1, c.ioRate*0.8))
	}
	rate = min(rate, ceiling)
	// A token bucket bounds extra queue wakeups and very short ticker periods.
	// Do not accumulate more than a single batch while idle.
	burst := min(float64(BATCH_FLUSH_SIZE), ceiling, max(2, math.Ceil(2*rate*cleanerQuantum.Seconds())))
	if c.last.IsZero() {
		c.credit = burst
	} else {
		c.credit = min(burst, c.credit+max(0, s.now.Sub(c.last).Seconds())*rate)
	}
	c.last = s.now
	budget := min(int(s.dirty), int(c.credit), int(math.Ceil(rate*cleanerQuantum.Seconds())))
	c.credit -= float64(budget)
	return flushPlan{budget: budget, target: rate, byAge: pressure > 0}
}

type flushObservation struct {
	enabled, live, redo, dirty, io, target uint64
}
