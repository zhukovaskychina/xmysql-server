package manager

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPersistentTreeSnapshotNoLatches(t *testing.T) {
	a, idx := routingFixture(t, 32)
	ctx := context.Background()
	key := []byte("k0000")
	_, hit, err := idx.optimisticPoint(ctx, key)
	require.NoError(t, err)
	require.True(t, hit)
	a.enhancedManager.mu.Lock()
	defer a.enhancedManager.mu.Unlock()
	idx.treeMu.Lock()
	idx.mu.Lock()
	done := make(chan bool, 1)
	go func() {
		rows, err := a.FetchByStorageKeys(ctx, map[string]struct{}{"k0000": {}})
		done <- err == nil && len(rows) == 1
	}()
	select {
	case ok := <-done:
		idx.mu.Unlock()
		idx.treeMu.Unlock()
		require.True(t, ok)
	case <-time.After(time.Second):
		idx.mu.Unlock()
		idx.treeMu.Unlock()
		t.Fatal("snapshot waited for cache or topology lock")
	}
	idx.mu.Lock()
	idx.evictLocked(idx.GetRootPageNo())
	idx.mu.Unlock()
	_, hit, err = idx.optimisticPoint(ctx, key)
	require.NoError(t, err)
	require.False(t, hit)
}

func TestTransactionCommitReadyBypassesBlockedJournal(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	slow, fast := begin(), begin()
	started, release := make(chan struct{}), make(chan struct{})
	a, b := make(chan error, 1), make(chan error, 1)
	go func() { a <- tm.CommitWithJournal(slow, func() error { close(started); <-release; return nil }) }()
	<-started
	go func() { b <- tm.Commit(fast) }()
	select {
	case err := <-b:
		close(release)
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		close(release)
		<-a
		<-b
		t.Fatal("ready transaction stalled behind unrelated journal")
	}
	require.NoError(t, <-a)
}

func TestRangeQueueTransferBitmap(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, k := range []KeyRange{{Low: 42, High: 42}, {Opaque: "=account"}, {Index: "PRIMARY", Start: "abc", End: "abc"}} {
		a, b := begin(), begin()
		require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", k, true))
		key, _ := recordKey(keyGuard{"app.t", k})
		s := tm.ranges.shard("app.t")
		initial := s.held[a.ID][key]
		require.NotNil(t, initial)
		wait := enqueueRange(ctx, tm, b, k, true)
		awaitRangeEdge(t, tm, b, a)
		require.NoError(t, tm.Commit(a))
		require.NoError(t, <-wait)
		require.Same(t, initial, s.held[b.ID][key])
		require.NoError(t, tm.Commit(b))
	}
}
