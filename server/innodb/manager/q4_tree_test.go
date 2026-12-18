package manager

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestPersistentTreeConcurrentMark(t *testing.T) {
	a, idx := routingFixture(t, 32)
	idx.treeMu.RLock()
	done := make(chan error, 1)
	go func() { done <- a.Delete(WithDeleteOwner(context.Background(), 88), "k0004") }()
	select {
	case err := <-done:
		idx.treeMu.RUnlock()
		require.NoError(t, err)
	case <-time.After(time.Second):
		idx.treeMu.RUnlock()
		<-done
		t.Fatal("mark required exclusive topology")
	}
	require.EqualValues(t, 32, idx.metadata.RecordCount)
	rows, err := a.FetchByStorageKeys(context.Background(), map[string]struct{}{"k0004": {}})
	require.NoError(t, err)
	require.Empty(t, rows)
	require.NoError(t, a.CheckConsistency(context.Background()))
}

func TestPersistentTreeOptimisticPointFence(t *testing.T) {
	_, idx := routingFixture(t, 32)
	ctx := context.Background()
	root, err := idx.GetPage(ctx, idx.GetRootPageNo())
	require.NoError(t, err)
	require.Positive(t, root.Level)
	_, used, err := idx.optimisticPoint(ctx, root.Records[0].Key)
	require.NoError(t, err)
	require.False(t, used)
	rows, used, err := idx.optimisticPoint(ctx, []byte("k0000"))
	require.NoError(t, err)
	require.True(t, used)
	require.Len(t, rows, 1)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = idx.optimisticPoint(canceled, []byte("k0000"))
	require.ErrorIs(t, err, context.Canceled)
}
