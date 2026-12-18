package manager

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

func TestBufferPoolAdaptivePressureAndDecay(t *testing.T) {
	cfg := defaultFlushSettings()
	now := time.Unix(1000, 0)
	input := flushSample{now: now, dirty: 200, pool: 1000}
	var c flushController
	steady := c.plan(input, cfg)
	require.Positive(t, steady.budget)
	input.now = now.Add(time.Second)
	input.admissions = 300
	input.appended = 26 << 20
	input.live = 26 << 20
	burst := c.plan(input, cfg)
	require.Greater(t, burst.budget, steady.budget)
	require.Greater(t, burst.target, float64(cfg.io))
	require.True(t, burst.byAge)
	require.Positive(t, c.dirtyRate)
	require.Positive(t, c.redoRate)
	// Retirement shrinks the checkpoint age, never the generated-byte counter.
	input.now = input.now.Add(time.Second)
	input.live = 1 << 20
	input.appended += 4 << 20
	_ = c.plan(input, cfg)
	require.Greater(t, c.redoRate, float64(4<<20))
	input.dirty = 0
	input.live = 0
	for range 20 {
		input.now = input.now.Add(time.Second)
		require.Zero(t, c.plan(input, cfg).budget)
	}
	require.Less(t, c.dirtyRate, 1.0)
	require.Less(t, c.redoRate, 1024.0)
}

func TestBufferPoolAdaptiveRateLimitAndSlowIO(t *testing.T) {
	cfg := defaultFlushSettings()
	cfg.io, cfg.maxIO = 10, 20
	input := flushSample{now: time.Unix(1000, 0), dirty: 950, pool: 1000, live: pageLogSoftLimit}
	var c flushController
	total := 0
	for range 100 {
		total += c.plan(input, cfg).budget
		input.now = input.now.Add(10 * time.Millisecond)
	}
	require.LessOrEqual(t, total, 40, "frequent wakes exceeded one second plus one burst")
	require.GreaterOrEqual(t, total, 20)
	c.observeIO(2, time.Second)
	input.now = input.now.Add(time.Second)
	slow := c.plan(input, cfg)
	require.Less(t, slow.target, 5.0)
	require.LessOrEqual(t, slow.budget, 2)
	for range 12 {
		c.observeIO(10, time.Millisecond)
	}
	input.now = input.now.Add(time.Second)
	require.Greater(t, c.plan(input, cfg).target, slow.target)
}

func TestBufferPoolAdaptiveLowPressureWakeups(t *testing.T) {
	var c flushController
	s := flushSample{now: time.Unix(10, 0), dirty: 10, pool: 1000}
	var pages int
	for range 100 {
		pages += c.plan(s, defaultFlushSettings()).budget
		s.now = s.now.Add(10 * time.Millisecond)
	}
	require.LessOrEqual(t, pages, 2)
}

type slowCleanerStorage struct{ basic.StorageProvider }

func (s slowCleanerStorage) WritePage(space, no uint32, b []byte) error {
	time.Sleep(cleanerQuantum + 20*time.Millisecond)
	return s.StorageProvider.WritePage(space, no, b)
}

func TestBufferPoolAdaptiveSlowBatchDeadline(t *testing.T) {
	a, idx, pool, _ := deferredTree(t, 36)
	vars := idx.storageManager.GetSystemVariablesManager()
	// One in-flight request is allowed per worker when the deadline expires.
	require.NoError(t, vars.SetVariable("", "innodb_page_cleaners", 1, GlobalScope))
	require.NoError(t, vars.SetVariable("", "innodb_max_dirty_pages_pct_lwm", 0, GlobalScope))
	require.NoError(t, vars.SetVariable("", "innodb_max_dirty_pages_pct", 1, GlobalScope))
	for i := 0; i < 8; i++ {
		require.NoError(t, a.Insert(context.Background(), fmt.Sprintf("k%04dx", i*4), []byte("v")))
	}
	before := pool.GetStatistics().DirtyPages
	original := pool.storage
	pool.storage = slowCleanerStorage{original}
	ran, err := pool.runCleaner(pageLogSoftLimit, true)
	pool.storage = original
	require.NoError(t, err)
	require.True(t, ran)
	stats := pool.GetStats()
	require.Greater(t, stats["cleaner_budget"].(uint64), uint64(1))
	require.Equal(t, before-1, pool.GetStatistics().DirtyPages)
	require.LessOrEqual(t, stats["cleaner_io_rate"].(uint64), uint64(9))
	require.NoError(t, pool.cleanerPass(pageLogSoftLimit))
	require.LessOrEqual(t, pool.GetStats()["cleaner_target_rate"].(uint64), uint64(8))
}

func TestBufferPoolAdaptiveColdSampling(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 0)
	vars := idx.storageManager.GetSystemVariablesManager()
	require.NoError(t, vars.SetStartupVariable("innodb_io_capacity_max", "17"))
	require.Error(t, vars.SetStartupVariable("innodb_io_capacity_max", "0"))
	require.Equal(t, 17, vars.flushSettings().maxIO)
	for i := 0; i < 5; i++ {
		require.NoError(t, a.Insert(context.Background(), fmt.Sprintf("k%d", i), []byte("v")))
	}
	ran, err := pool.runCleaner(pageLogSoftLimit, true)
	require.NoError(t, err)
	require.False(t, ran)
	pool.cleanerMu.Lock()
	s := pool.controller.sample
	pool.cleanerMu.Unlock()
	require.EqualValues(t, 1, s.admissions, "replacing one dirty page must not count as five new pages")
	require.EqualValues(t, r.GetStats().PageWALBytes-walPreamble, s.appended)
	require.EqualValues(t, 1, pool.GetStatistics().DirtyPages)
}

func TestBufferPoolAdaptiveIndependentSignals(t *testing.T) {
	cfg := defaultFlushSettings()
	s := flushSample{now: time.Unix(1, 0), pool: 1000, dirty: 1, live: pageLogSoftLimit}
	var c flushController
	require.EqualValues(t, cfg.maxIO, c.plan(s, cfg).target)
	s.live = 0
	s.dirty = 750
	require.EqualValues(t, cfg.maxIO, c.plan(s, cfg).target)
	s.dirty = 110
	low := c.plan(s, cfg)
	s.now = s.now.Add(time.Second)
	s.admissions = 100
	require.Greater(t, c.plan(s, cfg).target, low.target)
}

func TestBufferPoolAdaptiveCheckpointAndRetry(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 36)
	vars := idx.storageManager.GetSystemVariablesManager()
	require.NoError(t, vars.SetVariable("", "innodb_io_capacity", int64(2), GlobalScope))
	require.NoError(t, vars.SetVariable("", "innodb_io_capacity_max", int64(2), GlobalScope))
	for i := 0; i < 8; i++ {
		require.NoError(t, a.Insert(context.Background(), fmt.Sprintf("k%04dx", i*4), []byte("v")))
	}
	before := r.GetStats()
	original := pool.storage
	pool.storage = rejectSpaceSync{original}
	err := pool.cleanerPass(1)
	pool.storage = original
	require.ErrorContains(t, err, "injected sync failure")
	require.Equal(t, before.PageWALBytes, r.GetStats().PageWALBytes)
	require.Equal(t, before.PageCheckpointLSN, r.GetStats().PageCheckpointLSN)
	require.NoError(t, pool.cleanerPass(1))
	require.Greater(t, r.GetStats().PageCheckpointLSN, before.PageCheckpointLSN)
	require.Less(t, r.GetStats().PageCheckpointLSN, before.PageDurableLSN)
	require.EqualValues(t, 1, pool.GetStats()["cleaner_adaptive"])
	require.Positive(t, pool.GetStats()["cleaner_age_bytes"])
	require.NoError(t, vars.SetVariable("", "innodb_adaptive_flushing", "OFF", GlobalScope))
	require.NoError(t, pool.cleanerPass(1))
	require.EqualValues(t, 0, pool.GetStats()["cleaner_adaptive"])
	require.NoError(t, r.CheckpointPages())
	require.Zero(t, pool.GetStatistics().DirtyPages)
}

// Use the real cleaner and page WAL. Measure the backlog before shutdown,
// then recover the retained tail and verify the entire tree outside the timer.
func BenchmarkBufferPoolAdaptiveFlushing(b *testing.B) {
	const rows = 64000
	ctx := context.Background()
	value := bytes.Repeat([]byte{0x61}, 128)
	for _, mode := range []string{"OFF", "ON"} {
		b.Run(mode, func(b *testing.B) {
			b.StopTimer()
			var pending, writes, checkpoints, live float64
			for range b.N {
				a, idx := routingFixture(b, 0)
				sm := idx.storageManager
				pool := sm.GetBufferPoolManager()
				require.NoError(b, sm.GetSystemVariablesManager().SetVariable("", "innodb_adaptive_flushing", mode, GlobalScope))
				dir := b.TempDir()
				r, err := NewRedoLogManager(dir, 8)
				require.NoError(b, err)
				require.NoError(b, sm.BindPageRedo(r))
				start := pool.GetStatistics().PageWrites
				b.StartTimer()
				for i := 0; i < rows; i++ {
					if err := a.Insert(ctx, fmt.Sprintf("k%06d", i), value); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				pool.flushTicker.Stop()
				pool.cleanerMu.Lock()
				stats := pool.GetStatistics()
				pending += float64(stats.DirtyPages)
				writes += float64(stats.PageWrites - start)
				checkpoints += float64(pool.GetStats()["cleaner_checkpoints"].(uint64))
				live += float64(r.GetStats().PageWALBytes-walPreamble) / (1 << 20)
				pool.cleanerMu.Unlock()
				require.NoError(b, r.Close())
				next, err := NewRedoLogManager(dir, 8)
				require.NoError(b, err)
				require.NoError(b, sm.BindPageRedo(next))
				require.NoError(b, idx.LoadFromStorage(ctx))
				all, err := a.FullScan(ctx)
				require.NoError(b, err)
				require.Len(b, all, rows)
				require.NoError(b, a.CheckConsistency(ctx))
				require.NoError(b, a.Close())
				require.NoError(b, sm.Close())
				require.NoError(b, next.Close())
			}
			b.ReportMetric(pending/float64(b.N), "pending-pages")
			b.ReportMetric(writes/float64(b.N), "writes")
			b.ReportMetric(checkpoints/float64(b.N), "checkpoints")
			b.ReportMetric(live/float64(b.N), "live-MiB")
		})
	}
}
