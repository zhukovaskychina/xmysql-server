package manager

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/store/ibd"
)

// Pause the first writer just before actual I/O. Only the target page stalls.
type pausedLeafStore struct {
	basic.StorageProvider
	page            uint32
	entered, resume chan struct{}
	once            sync.Once
}

func (s *pausedLeafStore) WritePage(space, no uint32, b []byte) error {
	if no == s.page {
		s.once.Do(func() { close(s.entered); <-s.resume })
	}
	return s.StorageProvider.WritePage(space, no, b)
}

func TestPersistentTreeIndependentLeafWrites(t *testing.T) {
	for _, op := range []string{"insert", "delete"} {
		t.Run(op, func(t *testing.T) {
			ctx := context.Background()
			a, idx := routingFixture(t, 12)
			require.NoError(t, a.Insert(ctx, "k0000a", []byte("left")))
			require.NoError(t, a.Insert(ctx, "k0011a", []byte("right")))
			left, _, err := a.Search(ctx, "k0000a")
			require.NoError(t, err)
			right, _, err := a.Search(ctx, "k0011a")
			require.NoError(t, err)
			require.NotEqual(t, left, right)
			bpm := idx.storageManager.GetBufferPoolManager()
			pause := &pausedLeafStore{StorageProvider: bpm.storage, page: left, entered: make(chan struct{}), resume: make(chan struct{})}
			bpm.storage = pause
			var wg sync.WaitGroup
			release := sync.OnceFunc(func() { close(pause.resume) })
			defer func() { release(); wg.Wait(); bpm.storage = pause.StorageProvider }()
			run := func(k string) <-chan error {
				result := make(chan error, 1)
				wg.Add(1)
				go func() {
					defer wg.Done()
					if op == "delete" {
						result <- a.Delete(ctx, k+"a")
					} else {
						result <- a.Insert(ctx, k+"b", []byte(k))
					}
				}()
				return result
			}
			first := run("k0000")
			select {
			case <-pause.entered:
			case err := <-first:
				t.Fatalf("left writer returned early: %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("left writer did not reach leaf")
			}
			second := run("k0011")
			select {
			case err := <-second:
				require.NoError(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("unrelated leaf waited for the stalled write")
			}
			_, _, err = a.Search(ctx, "k0011")
			require.NoError(t, err)
			release()
			require.NoError(t, <-first)
			require.NoError(t, idx.LoadFromStorage(ctx))
			require.NoError(t, idx.CheckConsistency(ctx))
			rows, err := a.FullScan(ctx)
			require.NoError(t, err)
			if op == "insert" {
				require.Len(t, rows, 16)
			} else {
				require.Len(t, rows, 12)
			}
		})
	}
}

func TestPersistentTreeConcurrentMutationAndEviction(t *testing.T) {
	a, idx := routingFixture(t, 0)
	ctx := context.Background()
	idx.config.MaxCacheSize = 3
	const workers = 6
	const n = 64
	var wg sync.WaitGroup
	errors := make(chan error, workers+1)
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < n; i++ {
				key := fmt.Sprintf("%03d.%d", i, w)
				data := bytes.Repeat([]byte{byte(w)}, 300+(i%7)*71)
				if err := a.Insert(ctx, key, data); err != nil {
					errors <- err
					return
				}
				r, err := idx.Search(ctx, []byte(key))
				if err != nil || !bytes.Equal(r.Value, data) {
					errors <- fmt.Errorf("lost %s: %v", key, err)
					return
				}
				if i%3 == 0 {
					if err := a.Delete(ctx, key); err != nil {
						errors <- err
						return
					}
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 60; i++ {
			rs, err := idx.RangeSearch(ctx, []byte("000"), []byte("999"))
			if err != nil {
				errors <- err
				return
			}
			for j := 1; j < len(rs); j++ {
				if bytes.Compare(rs[j-1].Key, rs[j].Key) >= 0 {
					errors <- fmt.Errorf("out of order range")
					return
				}
			}
		}
	}()
	close(start)
	wg.Wait()
	close(errors)
	for err := range errors {
		require.NoError(t, err)
	}
	require.Equal(t, uint64(workers*42), idx.metadata.RecordCount)
	require.NoError(t, idx.LoadFromStorage(ctx))
	require.NoError(t, idx.CheckConsistency(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, workers*42)
	pos := 0
	for i := 0; i < n; i++ {
		if i%3 == 0 {
			continue
		}
		for w := 0; w < workers; w++ {
			require.Equal(t, fmt.Sprintf("%03d.%d", i, w), string(rows[pos].GetPrimaryKey().Raw().([]byte)))
			pos++
		}
	}
}

type pausedReadStore struct {
	basic.StorageProvider
	no              uint32
	entered, resume chan struct{}
	once            sync.Once
}

func (s *pausedReadStore) ReadPage(space, no uint32) ([]byte, error) {
	if no == s.no {
		s.once.Do(func() { close(s.entered); <-s.resume })
	}
	return s.StorageProvider.ReadPage(space, no)
}

func TestPersistentTreeScanRetriesOverlappingPublication(t *testing.T) {
	ctx := context.Background()
	a, idx := routingFixture(t, 12)
	middle, _, err := a.Search(ctx, "k0006")
	require.NoError(t, err)
	bpm := idx.storageManager.GetBufferPoolManager()
	idx.mu.Lock()
	idx.evictLocked(middle)
	idx.mu.Unlock()
	bpm.lruCache.Remove(a.spaceID, middle)
	pause := &pausedReadStore{StorageProvider: bpm.storage, no: middle, entered: make(chan struct{}), resume: make(chan struct{})}
	bpm.storage = pause
	release := sync.OnceFunc(func() { close(pause.resume) })
	var wg sync.WaitGroup
	defer func() { release(); wg.Wait(); bpm.storage = pause.StorageProvider }()
	wg.Add(1)
	done := make(chan error, 1)
	go func() {
		defer wg.Done()
		rs, err := idx.RangeSearch(ctx, []byte("a"), []byte("z"))
		if err == nil {
			left, right := false, false
			for _, r := range rs {
				left = left || string(r.Key) == "k0000a"
				right = right || string(r.Key) == "k0011a"
			}
			// The first insertion finished before the second began.
			if right && !left {
				err = fmt.Errorf("scan combined a stale first leaf with a newer last leaf")
			}
		}
		done <- err
	}()
	select {
	case <-pause.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("scan did not visit the cold middle leaf")
	}
	wg.Add(1)
	writes := make(chan error, 1)
	go func() {
		defer wg.Done()
		if err := a.Insert(ctx, "k0000a", []byte("first")); err != nil {
			writes <- err
			return
		}
		writes <- a.Insert(ctx, "k0011a", []byte("second"))
	}()
	select {
	case err := <-writes:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("scan blocked unrelated leaves")
	}
	release()
	require.NoError(t, <-done)
}

func TestPersistentTreeSameLeafCancellation(t *testing.T) {
	ctx := context.Background()
	a, idx := routingFixture(t, 1)
	bpm := idx.storageManager.GetBufferPoolManager()
	pause := &pausedLeafStore{StorageProvider: bpm.storage, page: a.rootPageNo, entered: make(chan struct{}), resume: make(chan struct{})}
	bpm.storage = pause
	release := sync.OnceFunc(func() { close(pause.resume) })
	var wg sync.WaitGroup
	defer func() { release(); wg.Wait(); bpm.storage = pause.StorageProvider }()
	wg.Add(1)
	done := make(chan error, 1)
	go func() { defer wg.Done(); done <- a.Insert(ctx, "first", []byte{1}) }()
	select {
	case <-pause.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not reach root leaf")
	}
	waiting, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	cancelled := make(chan error, 1)
	wg.Add(1)
	go func() { defer wg.Done(); cancelled <- a.Insert(waiting, "cancelled", []byte{2}) }()
	select {
	case err := <-cancelled:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(2 * time.Second):
		t.Fatal("same-leaf waiter ignored cancellation")
	}
	release()
	require.NoError(t, <-done)
	require.NoError(t, a.Insert(ctx, "last", []byte{3}))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	_, _, err = a.Search(ctx, "cancelled")
	require.Error(t, err)
}

// One worker per leaf. Each iteration restores the original occupancy.
func BenchmarkPersistentTreeDisjointLeaves(b *testing.B) {
	for _, workers := range []int{1, 8} {
		b.Run(fmt.Sprintf("workers-%d", workers), func(b *testing.B) {
			a, _ := routingFixture(b, workers*2+2)
			ctx := context.Background()
			var wg sync.WaitGroup
			b.ResetTimer()
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					key := fmt.Sprintf("k%04da", 2*w)
					for j := w; j < b.N; j += workers {
						if err := a.Insert(ctx, key, []byte{1}); err != nil {
							b.Error(err)
							return
						}
						if err := a.Delete(ctx, key); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()
			require.NoError(b, a.CheckConsistency(ctx))
		})
	}
}

// Exercise the recovery order used by the engine. Repair the torn root
// before following its pending links to the non-root after-images.
func TestPersistentTreeDoublewriteThenSplitRecovery(t *testing.T) {
	ctx := context.Background()
	a, idx := routingFixture(t, 3)
	sm := idx.storageManager
	dir := sm.DataDir()
	dw, err := ibd.EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ibd.ReleaseDoublewrite(dir, dw)
	space, err := sm.spaceMgr.GetSpace(a.spaceID)
	require.NoError(t, err)
	path := space.(interface{ GetFilePath() string }).GetFilePath()
	bpm := sm.GetBufferPoolManager()
	original := bpm.storage
	bpm.storage = &interruptTreeWrite{StorageProvider: original, root: a.rootPageNo}
	err = a.Insert(ctx, "k0003", bytes.Repeat([]byte{3}, 5000))
	bpm.storage = original
	require.ErrorContains(t, err, "interrupted")
	require.False(t, idx.IsLoaded())
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = f.WriteAt(make([]byte, 96), int64(a.rootPageNo)*ibd.PageSize)
	require.NoError(t, err)
	require.NoError(t, f.Sync())
	require.NoError(t, f.Close())
	require.NoError(t, ibd.Restore(dir))
	require.NoError(t, idx.LoadFromStorage(ctx))
	require.NoError(t, idx.CheckConsistency(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 4)
	for i, r := range rows {
		require.Equal(t, byte(i), r.ToByte()[0])
	}
}
