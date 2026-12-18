package manager

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

func deferredTree(t *testing.T, n int) (*EnhancedBTreeAdapter, *EnhancedBTreeIndex, *OptimizedBufferPoolManager, *RedoLogManager) {
	t.Helper()
	a, idx := routingFixture(t, n)
	pool := idx.storageManager.GetBufferPoolManager()
	// Control cleaner interleavings explicitly, independently of disk speed.
	pool.flushTicker.Stop()
	redo := openPageRedo(t, t.TempDir())
	require.NoError(t, idx.storageManager.BindPageRedo(redo))
	return a, idx, pool, redo
}

func TestPageWALDeferredCoalescesAndReloads(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 0)
	ctx := context.Background()
	space, no := a.spaceID, a.rootPageNo
	readDisk := func() []byte {
		data, err := pool.storage.ReadPage(space, no)
		require.NoError(t, err)
		return data
	}
	original := bytes.Clone(readDisk())
	for _, key := range []string{"a", "b", "c"} {
		require.NoError(t, a.Insert(ctx, key, []byte(key)))
	}
	stats := r.GetStats()
	require.EqualValues(t, 3, stats.PageGroups)
	require.EqualValues(t, 3, pool.GetStats()["tree_frames_published"])
	require.Zero(t, pool.GetStats()["tree_pages_written"])
	require.True(t, bytes.Equal(original, readDisk()), "foreground commit wrote the data page")
	require.EqualValues(t, 1, pool.GetStatistics().DirtyPages)
	p, err := pool.GetPage(space, no)
	require.NoError(t, err)
	require.True(t, p.IsDirty())
	require.Equal(t, stats.PageDurableLSN, p.GetLSN())
	pool.lruCache.Remove(space, no)
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	data, err := idx.storageManager.GetPageManager().GetPage(space, no)
	require.NoError(t, err)
	require.Equal(t, stats.PageDurableLSN, imageLSN(data))
	logical, err := idx.storageManager.GetPage(space, no)
	require.NoError(t, err)
	require.Equal(t, stats.PageDurableLSN, logical.GetLSN())
	require.Equal(t, data, logical.GetContent())
	require.True(t, logical.IsDirty())
	count := pool.GetStatistics().PageWrites
	require.NoError(t, pool.cleanerPass(pageLogLimit))
	require.Equal(t, count+1, pool.GetStatistics().PageWrites)
	require.EqualValues(t, 1, pool.GetStats()["tree_pages_written"])
	require.Zero(t, pool.GetStats()["tree_dirty_pages"])
	require.Equal(t, stats.PageDurableLSN, imageLSN(readDisk()))
	logical, err = idx.storageManager.GetPage(space, no)
	require.NoError(t, err)
	require.Equal(t, stats.PageDurableLSN, logical.GetLSN())
	require.False(t, logical.IsDirty())
	require.Zero(t, pool.GetStatistics().DirtyPages)
	require.Equal(t, stats.PageWALBytes, r.GetStats().PageWALBytes, "cleaner must not append RAW1")
	require.Equal(t, stats.PageGroups, r.GetStats().PageGroups)
}

func TestPageWALDeferredDirtyDuringWrite(t *testing.T) {
	a, _, pool, r := deferredTree(t, 0)
	ctx := context.Background()
	require.NoError(t, a.Insert(ctx, "first", []byte("before")))
	old, err := pool.GetPage(a.spaceID, a.rootPageNo)
	require.NoError(t, err)
	pause := &pausedLeafStore{StorageProvider: pool.storage, page: a.rootPageNo, entered: make(chan struct{}), resume: make(chan struct{})}
	pool.storage = pause
	release := sync.OnceFunc(func() { close(pause.resume) })
	defer release()
	done := make(chan error, 1)
	go func() { done <- pool.FlushAllPages() }()
	select {
	case <-pause.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no flush started")
	}
	updated := make(chan error, 1)
	go func() { updated <- a.Insert(ctx, "second", []byte("after")) }()
	select {
	case err := <-updated:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("commit waited for old data write")
	}
	release()
	require.NoError(t, <-done)
	require.EqualValues(t, 1, pool.GetStatistics().DirtyPages)
	require.NoError(t, r.CheckpointPages())
	require.NoError(t, pool.writeBack(old))
	disk, err := pool.storage.ReadPage(a.spaceID, a.rootPageNo)
	require.NoError(t, err)
	require.Equal(t, r.GetStats().PageDurableLSN, imageLSN(disk))
	require.EqualValues(t, walPreamble, r.GetStats().PageWALBytes)
	require.Zero(t, pool.GetStatistics().DirtyPages)
}

func TestPageWALDeferredSplitCrashBeforeFlush(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 3)
	ctx := context.Background()
	require.NoError(t, a.Insert(ctx, "k0003", bytes.Repeat([]byte{3}, 5000)))
	require.Greater(t, len(pool.GetDirtyPages()), 1)
	pool.lruCache.Purge()
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 4)
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.Greater(t, next.GetStats().PagesReplayed, uint64(1))
	require.Zero(t, pool.GetStatistics().DirtyPages)
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err = a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 4)
}

func TestPageWALDeferredFlushRetry(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 0)
	ctx := context.Background()
	store := &stopAtRoot{StorageProvider: pool.storage, root: a.rootPageNo}
	pool.storage = store
	require.NoError(t, a.Insert(ctx, "k", []byte("new")))
	require.NoError(t, idx.storageManager.CommitTransaction(1))
	before := r.GetStats()
	require.ErrorContains(t, r.CheckpointPages(), "stop at root")
	require.NoError(t, r.PageRedoError())
	require.Equal(t, before.PageWALBytes, r.GetStats().PageWALBytes)
	require.EqualValues(t, 1, pool.GetStatistics().DirtyPages)
	pool.ClearCache()
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	pool.storage = store.StorageProvider
	require.NoError(t, idx.Flush(ctx))
	require.Zero(t, pool.GetStatistics().DirtyPages)
	require.Equal(t, before.PageWALBytes, r.GetStats().PageWALBytes)
	data, err := pool.storage.ReadPage(a.spaceID, a.rootPageNo)
	require.NoError(t, err)
	require.Equal(t, before.PageDurableLSN, imageLSN(data))
	require.NoError(t, idx.storageManager.Flush())
	require.EqualValues(t, walPreamble, r.GetStats().PageWALBytes)
}

func TestPageWALDeferredDropTablespace(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 0)
	require.NoError(t, a.Insert(context.Background(), "key", []byte("value")))
	require.NoError(t, idx.storageManager.DropTablespace("app/route"))
	require.Zero(t, pool.GetStatistics().DirtyPages)
	require.EqualValues(t, walPreamble, r.GetStats().PageWALBytes)
}

func TestPageWALDeferredFreeListReuse(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 0)
	ctx := context.Background()
	data := bytes.Repeat([]byte{4}, 5000)
	for pass := 0; pass < 2; pass++ {
		// q and r survive the first round. Only reinsert the deleted keys.
		for i := 0; i < 18-pass*2; i++ {
			require.NoError(t, a.Insert(ctx, string(rune('a'+i)), data))
		}
		require.NoError(t, a.CheckConsistency(ctx))
		for i := 0; i < 16; i++ {
			require.NoError(t, a.Delete(ctx, string(rune('a'+i))))
		}
		pool.lruCache.Purge()
		require.NoError(t, idx.LoadFromStorage(ctx))
		require.NoError(t, a.CheckConsistency(ctx))
	}
	require.NoError(t, r.CheckpointPages())
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 2)
}

func TestPageWALDeferredReleaseLockOrder(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 0)
	pm := idx.storageManager.GetPageManager()
	no, err := pm.AllocPage(a.spaceID)
	require.NoError(t, err)
	// Model an opaque writer holding its stripe just before requesting
	// the shared WAL gate. Free must not take the exclusive gate first.
	lock := &pool.flushLocks[no%uint32(len(pool.flushLocks))]
	lock.Lock()
	release := sync.OnceFunc(lock.Unlock)
	defer release()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() { close(started); done <- pm.FreePage(a.spaceID, no) }()
	<-started
	require.Never(t, func() bool {
		if !r.pages.gate.TryRLock() {
			return true
		}
		r.pages.gate.RUnlock()
		return false
	}, 60*time.Millisecond, time.Millisecond)
	release()
	require.NoError(t, <-done)
}

type treeWriteCounter struct {
	basic.StorageProvider
	writes atomic.Uint64
}

func (s *treeWriteCounter) WritePage(space, no uint32, data []byte) error {
	if err := s.StorageProvider.WritePage(space, no, data); err != nil {
		return err
	}
	s.writes.Add(1)
	return nil
}

func TestPageWALDeferredHotLeafWriteCount(t *testing.T) {
	// With no concurrent cleaner, both runs update one fixed leaf. Count
	// provider calls, not physical device writes or WAL synchronizations.
	for _, logged := range []bool{false, true} {
		t.Run(fmt.Sprintf("wal=%t", logged), func(t *testing.T) {
			a, idx := routingFixture(t, 0)
			pool := idx.storageManager.GetBufferPoolManager()
			pool.flushTicker.Stop()
			store := &treeWriteCounter{StorageProvider: pool.storage}
			pool.storage = store
			var r *RedoLogManager
			if logged {
				r = openPageRedo(t, t.TempDir())
				require.NoError(t, idx.storageManager.BindPageRedo(r))
			}
			ctx := context.Background()
			for i := 0; i < 100; i++ {
				require.NoError(t, a.Insert(ctx, fmt.Sprintf("%03d", i), []byte("value")))
			}
			foreground := store.writes.Load()
			require.NoError(t, idx.storageManager.Flush())
			t.Logf("foreground=%d total=%d", foreground, store.writes.Load())
			if logged {
				require.EqualValues(t, 100, r.GetStats().PageGroups)
				require.Zero(t, foreground)
				require.EqualValues(t, 1, store.writes.Load())
			} else {
				require.EqualValues(t, 100, foreground)
				require.EqualValues(t, 100, store.writes.Load())
			}
			raw, err := store.ReadPage(a.spaceID, a.rootPageNo)
			require.NoError(t, err)
			root, err := decodeNode(raw, a.rootPageNo)
			require.NoError(t, err)
			require.Len(t, root.Records, 100)
			for i, record := range root.Records {
				require.Equal(t, fmt.Sprintf("%03d", i), string(record.Key))
				require.Equal(t, "value", string(record.Value))
			}
		})
	}
}
