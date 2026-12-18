package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPageWALIncrementalPressure(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 24)
	ctx := context.Background()
	var highs []uint64
	for _, key := range []string{"k0000a", "k0006a", "k0012a", "k0018a"} {
		require.NoError(t, a.Insert(ctx, key, []byte("new")))
		highs = append(highs, r.GetStats().PageDurableLSN)
	}
	require.Len(t, pool.GetDirtyPages(), 4)
	// Lower the two thresholds independently without changing the live pool.
	before := r.GetStats().PageWALBytes
	require.NoError(t, r.relievePagePressure(pageLogLimit, 4))
	require.Len(t, pool.GetDirtyPages(), 3)
	require.Equal(t, before, r.GetStats().PageWALBytes)
	require.NoError(t, r.relievePagePressure(before, 0))
	require.Len(t, pool.GetDirtyPages(), 3)
	require.Equal(t, highs[0], r.GetStats().PageCheckpointLSN)
	// A second partial replacement has no intervening append or open file.
	require.NoError(t, r.relievePagePressure(r.GetStats().PageWALBytes, 0))
	require.Len(t, pool.GetDirtyPages(), 2)
	require.Equal(t, highs[1], r.GetStats().PageCheckpointLSN)
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.EqualValues(t, 2, next.GetStats().PagesReplayed)
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 28)
}

// Each iteration measures the first insert at the real foreground threshold.
// Filling a fresh WAL and verifying all rows after restart are outside timing.
// Run with -benchtime=1x to avoid repeatedly filling a 64 MiB log.
func BenchmarkPageWALIncrementalPressure(b *testing.B) {
	benchmarkPageWALPressure(b, 1)
}

func BenchmarkPageWALDeltaPressure(b *testing.B) {
	benchmarkPageWALPressure(b, deltaRestart)
}

func benchmarkPageWALPressure(b *testing.B, window int) {
	ctx := context.Background()
	value := bytes.Repeat([]byte{0x61}, 128)
	b.StopTimer()
	for i := 0; i < b.N; i++ {
		a, idx := routingFixture(b, 0)
		sm := idx.storageManager
		pool := sm.GetBufferPoolManager()
		pool.flushTicker.Stop()
		dir := b.TempDir()
		r, err := NewRedoLogManager(dir, 8)
		require.NoError(b, err)
		r.pages.deltaWindow = window
		require.NoError(b, sm.BindPageRedo(r))
		count := 0
		for r.GetStats().PageWALBytes < pageLogLimit {
			require.Less(b, count, 100000)
			require.NoError(b, a.Insert(ctx, fmt.Sprintf("k%06d", count), value))
			count++
		}
		dirty := len(pool.GetDirtyPages())
		writes := pool.GetStatistics().PageWrites
		before := r.GetStats().PageWALBytes
		b.StartTimer()
		err = a.Insert(ctx, fmt.Sprintf("k%06d", count), value)
		b.StopTimer()
		require.NoError(b, err)
		after := r.GetStats().PageWALBytes
		delta := pool.GetStatistics().PageWrites - writes
		require.Less(b, after, before)
		require.Greater(b, after, int64(walPreamble+PAGE_SIZE*2))
		require.Less(b, int(delta), dirty)
		b.ReportMetric(float64(r.GetStats().PageDeltaGroups), "deltas")
		b.ReportMetric(float64(dirty), "pending-pages")
		b.ReportMetric(float64(delta), "writes")
		b.ReportMetric(float64(before-after)/(1<<20), "net-MiB-reclaimed")
		require.NoError(b, r.Close())
		next, err := NewRedoLogManager(dir, 8)
		require.NoError(b, err)
		require.NoError(b, sm.BindPageRedo(next))
		require.NoError(b, idx.LoadFromStorage(ctx))
		rows, err := a.FullScan(ctx)
		require.NoError(b, err)
		require.Len(b, rows, count+1)
		require.NoError(b, a.CheckConsistency(ctx))
		b.ReportMetric(float64(len(rows)), "rows")
		require.NoError(b, a.Close())
		require.NoError(b, sm.Close())
		require.NoError(b, next.Close())
	}
}

// RAW1 before the split can be reclaimed. A partially flushed split must be
// kept whole even when only its final (root) image is still dirty.
func TestPageWALIncrementalSplitRecovery(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 3)
	ctx := context.Background()
	pm := idx.storageManager.GetPageManager()
	no, err := pm.AllocPage(a.spaceID)
	require.NoError(t, err)
	raw := bytes.Repeat([]byte{0x71}, PAGE_SIZE)
	require.NoError(t, pm.WritePage(a.spaceID, no, raw))
	before := r.GetStats()
	r.GetLSNManager().AllocateLSNRange(7) // shared allocator, gaps between page groups
	require.NoError(t, a.Insert(ctx, "k0003", bytes.Repeat([]byte{3}, 5000)))
	split := r.GetStats()
	segment := r.pages.file.Name()
	original, err := os.ReadFile(segment)
	require.NoError(t, err)
	dirty := pool.GetDirtyPages()
	require.Greater(t, len(dirty), 1)
	for _, page := range dirty {
		if page.GetPageNo() != a.rootPageNo {
			require.NoError(t, pool.writeBack(page))
		}
	}
	require.Len(t, pool.GetDirtyPages(), 1)
	old := pool.storage
	pool.storage = rejectSpaceSync{old}
	require.ErrorContains(t, r.AdvancePageCheckpoint(), "injected sync failure")
	pool.storage = old
	require.Equal(t, split.PageWALBytes, r.GetStats().PageWALBytes)
	require.NoError(t, r.AdvancePageCheckpoint())
	after := r.GetStats()
	require.Equal(t, before.PageDurableLSN, after.PageCheckpointLSN)
	require.Equal(t, split.PageDurableLSN, after.PageDurableLSN)
	require.Equal(t, split.PageWALBytes-before.PageWALBytes+walPreamble, after.PageWALBytes)
	log, err := os.ReadFile(r.pages.path)
	require.NoError(t, err)
	require.Equal(t, before.PageDurableLSN, binary.LittleEndian.Uint64(log[8:]))
	require.Equal(t, "XWR2", string(log[:4]))
	require.EqualValues(t, before.PageWALBytes-walPreamble, binary.LittleEndian.Uint64(log[16:]))
	unchanged, err := os.ReadFile(segment)
	require.NoError(t, err)
	require.True(t, bytes.Equal(original, unchanged), "partial checkpoint rewrote the retained segment")
	require.NoError(t, r.AdvancePageCheckpoint())
	require.Equal(t, after.PageWALBytes, r.GetStats().PageWALBytes)
	// Append a RAW1 group after replacement, then simulate loss of that data write.
	raw[0] = 0x72
	require.NoError(t, pm.WritePage(a.spaceID, no, raw))
	end := r.GetStats().PageDurableLSN
	require.NoError(t, r.Close())
	require.NoError(t, pool.storage.WritePage(a.spaceID, no, make([]byte, PAGE_SIZE)))
	next := openPageRedo(t, r.logDir)
	require.Equal(t, end, next.GetStats().PageDurableLSN)
	require.Equal(t, before.PageDurableLSN, next.GetStats().PageCheckpointLSN)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.EqualValues(t, 2, next.GetStats().PagesReplayed)
	require.Equal(t, end, next.GetStats().PageCheckpointLSN)
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 4)
	got, err := pm.GetPage(a.spaceID, no)
	require.NoError(t, err)
	require.Equal(t, raw, got)
}

// Replacing a dirty frame moves it to the back of the ordinary cleaner
// queue. Under WAL pressure its first modification still takes priority.
func TestPageWALIncrementalHotLeaf(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 12)
	// Keep all three groups independent across rotations. The same-segment
	// case must retain A's base (TestPageWALDeltaCheckpointDependencies).
	r.pages.segmentTarget = 1
	ctx := context.Background()
	require.NoError(t, a.Insert(ctx, "k0000a", []byte("a")))
	first := r.GetStats()
	require.NoError(t, a.Insert(ctx, "k0006a", []byte("b")))
	require.NoError(t, a.Insert(ctx, "k0000b", []byte("c")))
	last := r.GetStats()
	require.Len(t, pool.GetDirtyPages(), 2)
	require.NoError(t, r.AdvancePageCheckpoint())
	require.Equal(t, last.PageWALBytes, r.GetStats().PageWALBytes)
	require.NoError(t, pool.cleanerPass(1))
	require.Len(t, pool.GetDirtyPages(), 1)
	require.Equal(t, first.PageDurableLSN, r.GetStats().PageCheckpointLSN)
	require.Equal(t, last.PageWALBytes-first.PageWALBytes+walPreamble, r.GetStats().PageWALBytes)
	require.EqualValues(t, 1, pool.GetStats()["tree_pages_written"])
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.EqualValues(t, 1, next.GetStats().PagesReplayed)
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 15)
}
