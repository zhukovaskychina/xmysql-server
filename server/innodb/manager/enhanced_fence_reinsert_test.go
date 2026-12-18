package manager

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPersistentTreeReinsertMarkedFence(t *testing.T) {
	ctx := context.Background()
	a, idx := routingFixture(t, 32)
	root, err := idx.GetPage(ctx, idx.GetRootPageNo())
	require.NoError(t, err)
	require.Positive(t, root.Level)
	key := bytes.Clone(root.Records[0].Key)
	before := idx.metadata.RecordCount
	for round, size := range []int{128, 12000, 5000} {
		tx := int64(round + 1)
		require.NoError(t, a.Delete(WithDeleteOwner(ctx, tx), key))
		value := bytes.Repeat([]byte{byte(tx)}, size)
		require.NoError(t, a.Insert(ctx, key, value))
		found, err := idx.Search(ctx, key)
		require.NoError(t, err, "round %d key %s", round, key)
		require.Equal(t, value, found.Value)
		require.Equal(t, before, idx.metadata.RecordCount)
		removed, err := a.PurgeMarked(ctx, key, tx)
		require.NoError(t, err)
		require.False(t, removed)
		require.NoError(t, a.CheckConsistency(ctx))
	}
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 32)
	for i, row := range rows {
		require.Equal(t, fmt.Sprintf("k%04d", i), string(row.GetPrimaryKey().Bytes()))
	}
}
