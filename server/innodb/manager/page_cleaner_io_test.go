package manager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/store/ibd"
)

type gatedCleanerStore struct {
	basic.StorageProvider
	entered chan uint32
	release chan struct{}
	fail    uint32
}

func (s *gatedCleanerStore) WritePage(space, no uint32, b []byte) error {
	s.entered <- no
	<-s.release
	if no == s.fail {
		return errors.New("page failure")
	}
	return s.StorageProvider.WritePage(space, no, b)
}

func TestBufferPoolAsyncWALWorkersAndRetry(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 36)
	require.NoError(t, idx.storageManager.GetSystemVariablesManager().SetVariable("", "innodb_page_cleaners", 2, GlobalScope))
	for i := 0; i < 8; i++ {
		require.NoError(t, a.Insert(context.Background(), fmt.Sprintf("k%04dx", i*4), []byte("v")))
	}
	pages := pool.CheckpointPagesByAge()
	require.Greater(t, len(pages), 3)
	store := &gatedCleanerStore{pool.storage, make(chan uint32, 32), make(chan struct{}), pages[0].Page.GetPageNo()}
	pool.storage = store
	resume := sync.OnceFunc(func() { close(store.release) })
	defer resume()
	groups := r.GetStats().PageGroups
	done, err := pool.FlushCheckpointBatchAsync(10)
	require.NoError(t, err)
	for range 2 {
		select {
		case <-store.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("WAL page writes did not overlap")
		}
	}
	require.Empty(t, store.entered)
	if r.pages.gate.TryLock() {
		r.pages.gate.Unlock()
		t.Fatal("checkpoint passed in-flight data")
	}
	require.EqualValues(t, 2, pool.GetStats()["cleaner_inflight"])
	resume()
	result := <-done
	require.ErrorContains(t, result.Err, "page failure")
	require.Equal(t, len(pages)-1, result.Written)
	require.EqualValues(t, 1, pool.GetStatistics().DirtyPages)
	require.Equal(t, groups, r.GetStats().PageGroups)
	pool.storage = store.StorageProvider
	require.NoError(t, pool.FlushAllPages())
	require.NoError(t, r.CheckpointPages())
	require.Zero(t, pool.GetStatistics().DirtyPages)
}

func TestBufferPoolAsyncQueueAndClose(t *testing.T) {
	store := &gatedCleanerStore{newMockOptimizedStorageProvider(), make(chan uint32, 32), make(chan struct{}), 0}
	pool, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{StorageProvider: store, PoolSize: 32, FlushInterval: time.Hour})
	require.NoError(t, err)
	resume := sync.OnceFunc(func() { close(store.release) })
	defer pool.Close()
	defer resume()
	page, err := pool.GetDirtyPage(7, 1)
	require.NoError(t, err)
	page.SetContent([]byte("old"))
	first, err := pool.FlushCheckpointBatchAsync(1)
	require.NoError(t, err)
	select {
	case <-store.entered:
	case <-time.After(time.Second):
		t.Fatal("no async write")
	}
	page.SetContent([]byte("new"))
	require.NoError(t, pool.MarkDirty(7, 1))
	for range cleanerQueueDepth {
		_, err = pool.FlushCheckpointBatchAsync(1)
		require.NoError(t, err)
	}
	_, err = pool.FlushCheckpointBatchAsync(1)
	require.ErrorIs(t, err, ErrCleanerQueueFull)
	closed := make(chan error, 1)
	go func() { closed <- pool.Close() }()
	require.Eventually(t, pool.closed.Load, time.Second, time.Millisecond)
	select {
	case <-closed:
		t.Fatal("close returned during I/O")
	default:
	}
	resume()
	require.NoError(t, (<-first).Err)
	require.NoError(t, <-closed)
	got, err := store.ReadPage(7, 1)
	require.NoError(t, err)
	require.Equal(t, "new", string(got))
	_, err = pool.FlushCheckpointBatchAsync(1)
	require.Error(t, err)
}

func TestBufferPoolAsyncRawGroup(t *testing.T) {
	a, _, pool, r := deferredTree(t, 0)
	for i := 0; i < 6; i++ {
		p, err := pool.AllocatePage(a.spaceID)
		require.NoError(t, err)
		p.SetContent(bytes.Repeat([]byte{byte(10 + i)}, PAGE_SIZE))
		require.NoError(t, pool.MarkDirty(a.spaceID, p.GetPageNo()))
	}
	before := r.GetStats().PageGroups
	n, err := pool.FlushCheckpointBatch(6)
	require.NoError(t, err)
	require.Equal(t, 6, n)
	require.EqualValues(t, 1, r.GetStats().PageGroups-before)
	require.Zero(t, pool.GetStatistics().DirtyPages)
}

type heldRunStore struct {
	basic.StorageProvider
	started chan struct{}
	resume  chan struct{}
}

func (s heldRunStore) WritePageRun(space, first uint32, data []byte) error {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-s.resume
	return s.StorageProvider.(pageRunWriter).WritePageRun(space, first, data)
}

func TestBufferPoolAsyncReplacementAndRecovery(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 36)
	require.NoError(t, idx.storageManager.GetSystemVariablesManager().SetVariable("", "innodb_page_cleaners", 1, GlobalScope))
	ctx := context.Background()
	for i := range 36 {
		require.NoError(t, a.Insert(ctx, fmt.Sprintf("k%04dx", i), []byte("old")))
	}
	store := heldRunStore{pool.storage, make(chan struct{}, 1), make(chan struct{})}
	pool.storage = store
	resume := sync.OnceFunc(func() { close(store.resume) })
	defer resume()
	first, err := pool.FlushCheckpointBatchAsync(100)
	require.NoError(t, err)
	select {
	case <-store.started:
	case <-time.After(3 * time.Second):
		t.Fatal("no contiguous I/O")
	}
	stale, err := pool.FlushCheckpointBatchAsync(100)
	require.NoError(t, err)
	// Replace every leaf while one old run is in flight and another batch is queued.
	writes := make(chan error, 1)
	go func() {
		for i := range 36 {
			if err := a.Insert(ctx, fmt.Sprintf("k%04dy", i), []byte("new")); err != nil {
				writes <- err
				return
			}
		}
		writes <- nil
	}()
	select {
	case err := <-writes:
		require.NoError(t, err)
	case <-time.After(4 * time.Second):
		t.Fatal("data write blocked tree publication")
	}
	before := r.GetStats()
	resume()
	completed := <-first
	require.NoError(t, completed.Err)
	require.Positive(t, completed.Written)
	replayed := <-stale
	require.NoError(t, replayed.Err)
	require.Zero(t, replayed.Written)
	require.Positive(t, pool.GetStatistics().DirtyPages)
	require.Equal(t, before.PageGroups, r.GetStats().PageGroups)
	pool.storage = store.StorageProvider
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 108)
	require.NoError(t, a.CheckConsistency(ctx))
}

type partialRunStore struct{ basic.StorageProvider }

func (s partialRunStore) WritePageRun(space, first uint32, b []byte) error {
	if err := s.WritePage(space, first, b[:PAGE_SIZE]); err != nil {
		return err
	}
	return errors.New("short tree write")
}

func TestBufferPoolAsyncPartialRunRetry(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 36)
	for i := 0; i < 36; i++ {
		require.NoError(t, a.Insert(context.Background(), fmt.Sprintf("k%04dx", i), []byte("v")))
	}
	before := r.GetStats()
	original := pool.storage
	require.NoError(t, idx.storageManager.GetSystemVariablesManager().SetVariable("", "innodb_max_dirty_pages_pct", 1, GlobalScope))
	pool.storage = partialRunStore{original}
	err := pool.cleanerPass(1)
	pool.storage = original
	require.ErrorContains(t, err, "short tree write")
	require.Equal(t, before.PageWALBytes, r.GetStats().PageWALBytes)
	require.Equal(t, before.PageCheckpointLSN, r.GetStats().PageCheckpointLSN)
	pending := pool.GetStatistics().DirtyPages
	require.Greater(t, int(pending), 1)
	n, err := pool.FlushCheckpointBatch(100)
	require.NoError(t, err)
	require.EqualValues(t, pending, n)
	require.Positive(t, pool.GetStats()["cleaner_runs"])
	require.Equal(t, before.PageGroups, r.GetStats().PageGroups)
	require.NoError(t, r.CheckpointPages())
	require.NoError(t, idx.LoadFromStorage(context.Background()))
	rows, err := a.FullScan(context.Background())
	require.NoError(t, err)
	require.Len(t, rows, 72)
	require.NoError(t, a.CheckConsistency(context.Background()))
}

// Hide the run capability to measure the same page images one at a time.
type singlePageStore struct{ basic.StorageProvider }

func BenchmarkBufferPoolPageCleaner(b *testing.B) {
	for _, tc := range []struct {
		name    string
		workers int
		runs    bool
	}{
		{"single", 1, false}, {"batch", 1, true}, {"parallel", 4, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.StopTimer()
			var totalPages, totalRuns, totalMerged int
			for range b.N {
				a, idx := routingFixture(b, 0)
				sm := idx.storageManager
				pool := sm.GetBufferPoolManager()
				pool.flushTicker.Stop()
				dir := sm.spaceMgr.(*SpaceManagerImpl).dataDir
				dw, err := ibd.EnableDoublewrite(dir)
				require.NoError(b, err)
				r, err := NewRedoLogManager(b.TempDir(), 8)
				require.NoError(b, err)
				require.NoError(b, sm.BindPageRedo(r))
				require.NoError(b, sm.GetSystemVariablesManager().SetVariable("", "innodb_page_cleaners", tc.workers, GlobalScope))
				if !tc.runs {
					pool.storage = singlePageStore{pool.storage}
				}
				ctx := context.Background()
				for i := 0; i < 160; i++ {
					require.NoError(b, a.Insert(ctx, fmt.Sprintf("k%04d", i), bytes.Repeat([]byte{byte(i)}, 5000)))
				}
				pending := int(pool.GetStatistics().DirtyPages)
				require.LessOrEqual(b, pending, BATCH_FLUSH_SIZE)
				b.StartTimer()
				done, err := pool.FlushCheckpointBatchAsync(pending)
				if err != nil {
					b.Fatal(err)
				}
				result := <-done
				b.StopTimer()
				require.NoError(b, result.Err)
				require.Equal(b, pending, result.Written)
				require.Zero(b, pool.GetStatistics().DirtyPages)
				totalPages += pending
				totalRuns += int(pool.io.runs.Load())
				totalMerged += int(pool.io.runPages.Load())
				require.NoError(b, r.CheckpointPages())
				require.NoError(b, idx.LoadFromStorage(ctx))
				require.NoError(b, a.CheckConsistency(ctx))
				require.NoError(b, a.Close())
				require.NoError(b, sm.Close())
				require.NoError(b, r.Close())
				ibd.ReleaseDoublewrite(dir, dw)
			}
			b.ReportMetric(float64(totalPages)/float64(b.N), "pages")
			b.ReportMetric(float64(totalPages-totalMerged+totalRuns)/float64(b.N), "data-writes")
		})
	}
}
