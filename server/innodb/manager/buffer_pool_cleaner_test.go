package manager

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/buffer_pool"
)

func TestBufferPoolDirtyEvictionRetainsIdentity(t *testing.T) {
	store := &blockingOptimizedStorageProvider{mockOptimizedStorageProvider: newMockOptimizedStorageProvider(), writeStarted: make(chan struct{}), releaseWrite: make(chan struct{})}
	pool, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{StorageProvider: store, PoolSize: 1, FlushInterval: time.Hour})
	require.NoError(t, err)
	defer pool.Close()
	release := sync.OnceFunc(func() { close(store.releaseWrite) })
	defer release()
	p, err := pool.GetDirtyPage(3, 1)
	require.NoError(t, err)
	p.SetContent([]byte("before"))
	_, err = pool.GetPage(3, 2)
	require.NoError(t, err)
	select {
	case <-store.writeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("no eviction write")
	}
	again, err := pool.GetDirtyPage(3, 1)
	require.NoError(t, err)
	require.Same(t, p, again)
	again.SetContent([]byte("after"))
	release()
	require.NoError(t, pool.FlushAllPages())
	data, err := store.ReadPage(3, 1)
	require.NoError(t, err)
	require.Equal(t, "after", string(data))
	require.Zero(t, pool.GetStatistics().DirtyPages)
}

func TestBufferPoolConcurrentColdRead(t *testing.T) {
	store := &delayedOptimizedStorageProvider{mockOptimizedStorageProvider: newMockOptimizedStorageProvider(), delay: 20 * time.Millisecond}
	pool, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{StorageProvider: store, PoolSize: 16, FlushInterval: time.Hour})
	require.NoError(t, err)
	defer pool.Close()
	pool.PrefetchPage(5, 9)
	pages := make([]*buffer_pool.BufferPage, 24)
	var wg sync.WaitGroup
	for i := range pages {
		wg.Add(1)
		go func() { defer wg.Done(); pages[i], _ = pool.GetPage(5, 9) }()
	}
	wg.Wait()
	require.NotNil(t, pages[0])
	for _, p := range pages {
		require.True(t, p == pages[0], "duplicate frame")
	}
	require.EqualValues(t, 1, pool.GetStatistics().PageReads)
}

func TestBufferPoolRestoreInvalidatesDirty(t *testing.T) {
	store := newMockOptimizedStorageProvider()
	pool, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{StorageProvider: store, PoolSize: 16, FlushInterval: time.Hour})
	require.NoError(t, err)
	defer pool.Close()
	page, err := pool.GetDirtyPage(4, 11)
	require.NoError(t, err)
	page.SetContent(bytes.Repeat([]byte{7}, PAGE_SIZE))
	pool.ClearCache()
	require.False(t, page.IsDirty())
	require.NoError(t, pool.writeBack(page))
	require.NoError(t, pool.FlushAllPages())
	data, err := store.ReadPage(4, 11)
	require.NoError(t, err)
	require.Zero(t, data[0])
}

func TestBufferPoolCleanerAdaptsAndDrains(t *testing.T) {
	store := newMockOptimizedStorageProvider()
	pool, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{StorageProvider: store, PoolSize: 101, Instances: 4, FlushInterval: time.Hour})
	require.NoError(t, err)
	defer pool.Close()
	require.EqualValues(t, 4, pool.GetStats()["instances"])
	for no := uint32(1); no <= 76; no++ {
		p, err := pool.GetDirtyPage(4, no)
		require.NoError(t, err)
		p.SetContent([]byte{byte(no)})
		if no == 3 {
			require.NoError(t, pool.cleanerPass(1))
			require.EqualValues(t, 1, pool.GetStats()["cleaner_budget"])
			require.EqualValues(t, 2, pool.GetStatistics().DirtyPages)
			require.EqualValues(t, 2, pool.GetDirtyPages()[0].GetPageNo())
		}
	}
	require.NoError(t, pool.cleanerPass(1))
	require.EqualValues(t, 32, pool.GetStats()["cleaner_budget"])
	require.EqualValues(t, 43, pool.GetStatistics().DirtyPages)
	require.NoError(t, pool.cleanerPass(1))
	require.EqualValues(t, 8, pool.GetStats()["cleaner_budget"])
	require.NoError(t, pool.FlushAllPages())
	for no := uint32(1); no <= 76; no++ {
		data, err := store.ReadPage(4, no)
		require.NoError(t, err)
		require.Equal(t, []byte{byte(no)}, data)
	}
	for no := uint32(80); no <= 220; no++ {
		_, err = pool.GetPage(4, no)
		require.NoError(t, err)
	}
	require.EqualValues(t, 101, pool.GetStatistics().CacheSize)
	require.Len(t, pool.SnapshotPages(), 101)
}

func TestBufferPoolCleanerCheckpointAndRetry(t *testing.T) {
	a, idx := routingFixture(t, 0)
	sm := idx.storageManager
	r := openPageRedo(t, t.TempDir())
	require.NoError(t, sm.BindPageRedo(r))
	pool := sm.GetBufferPoolManager()
	require.NoError(t, a.Insert(context.Background(), "k", []byte("v")))
	before := r.GetStats().PageWALBytes
	require.Greater(t, before, int64(walPreamble))
	r.pages.gate.RLock()
	err := pool.cleanerPass(1)
	r.pages.gate.RUnlock()
	require.NoError(t, err)
	require.Equal(t, before, r.GetStats().PageWALBytes)
	original := pool.storage
	pool.storage = rejectSpaceSync{original}
	require.ErrorContains(t, pool.cleanerPass(1), "injected sync failure")
	require.Equal(t, before, r.GetStats().PageWALBytes)
	pool.storage = original
	require.NoError(t, pool.cleanerPass(1))
	require.EqualValues(t, walPreamble, r.GetStats().PageWALBytes)
	require.EqualValues(t, 1, pool.GetStats()["cleaner_checkpoints"])
}

func TestBufferPoolFullScanLinkedReadAhead(t *testing.T) {
	a, idx := routingFixture(t, 10)
	pool := idx.storageManager.GetBufferPoolManager()
	pool.ClearCache()
	require.NoError(t, pool.SetReadAheadPages(1))
	rows, err := a.FullScan(context.Background())
	require.NoError(t, err)
	require.Len(t, rows, 10)
	require.Eventually(t, func() bool { return pool.GetStatistics().ReadAhead > 0 }, 3*time.Second, 5*time.Millisecond)
}

func TestBufferPoolSaturatedEvictionQueue(t *testing.T) {
	store := &blockingOptimizedStorageProvider{mockOptimizedStorageProvider: newMockOptimizedStorageProvider(), writeStarted: make(chan struct{}), releaseWrite: make(chan struct{})}
	pool, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{StorageProvider: store, PoolSize: 1, MaxQueueSize: 1, FlushInterval: time.Hour})
	require.NoError(t, err)
	defer pool.Close()
	release := sync.OnceFunc(func() { close(store.releaseWrite) })
	defer release()
	done := make(chan error, 1)
	go func() {
		for no := uint32(1); no <= 8; no++ {
			page, err := pool.GetDirtyPage(4, no)
			if err != nil {
				done <- err
				return
			}
			page.SetContent([]byte{byte(no)})
		}
		done <- nil
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("blocked under LRU latch")
	}
	release()
	require.NoError(t, pool.Close())
	for no := uint32(1); no <= 8; no++ {
		data, err := store.ReadPage(4, no)
		require.NoError(t, err)
		require.Equal(t, []byte{byte(no)}, data)
	}
}

type cleanerFaultStore struct {
	*mockOptimizedStorageProvider
	released uint32
	fail     bool
}

func (s *cleanerFaultStore) FreePage(space, no uint32) error {
	s.released = no
	return s.mockOptimizedStorageProvider.FreePage(space, no)
}
func (s *cleanerFaultStore) WritePage(space, no uint32, b []byte) error {
	if s.fail {
		return errors.New("write unavailable")
	}
	return s.mockOptimizedStorageProvider.WritePage(space, no, b)
}

func TestBufferPoolPinnedAdmissionReturnsAllocation(t *testing.T) {
	store := &cleanerFaultStore{mockOptimizedStorageProvider: newMockOptimizedStorageProvider()}
	pool, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{StorageProvider: store, PoolSize: 1, FlushInterval: time.Hour})
	require.NoError(t, err)
	defer pool.Close()
	p, err := pool.GetPage(1, 42)
	require.NoError(t, err)
	p.Pin()
	defer p.Unpin()
	_, err = pool.AllocatePage(1)
	require.ErrorIs(t, err, buffer_pool.ErrAllFramesPinned)
	require.EqualValues(t, 1, store.released)
}

func TestBufferPoolFailedWritesBoundDirtyBacklog(t *testing.T) {
	store := &cleanerFaultStore{mockOptimizedStorageProvider: newMockOptimizedStorageProvider(), fail: true}
	pool, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{StorageProvider: store, PoolSize: 1, MaxQueueSize: 1, FlushInterval: time.Hour})
	require.NoError(t, err)
	defer pool.Close()
	for no := uint32(1); no <= 1+BATCH_FLUSH_SIZE; no++ {
		_, err = pool.GetDirtyPage(1, no)
		require.NoError(t, err)
	}
	_, err = pool.GetDirtyPage(1, 2+BATCH_FLUSH_SIZE)
	require.ErrorContains(t, err, "write unavailable")
	require.EqualValues(t, 1+BATCH_FLUSH_SIZE, pool.GetStatistics().DirtyPages)
	_, err = pool.GetDirtyPage(1, 1)
	require.NoError(t, err, "existing dirty addresses can still be updated")
}
