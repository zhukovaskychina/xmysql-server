package manager

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPersistentTreeReplaceSplitAndConflict(t *testing.T) {
	ctx := context.Background()
	a, idx := routingFixture(t, 3)
	key := []byte("k0001")
	before := bytes.Repeat([]byte{1}, 5000)
	after := bytes.Repeat([]byte{9}, 12000)
	count := idx.metadata.RecordCount
	pages := idx.metadata.PageCount
	require.NoError(t, a.replaceImage(ctx, key, before, after))
	require.Greater(t, idx.metadata.PageCount, pages)
	require.Equal(t, count, idx.metadata.RecordCount)
	require.Error(t, a.replaceImage(ctx, key, before, []byte("stale")))
	require.ErrorIs(t, a.replaceImage(ctx, key, after, make([]byte, 20000)), ErrRecordTooLarge)
	got, err := idx.Search(ctx, key)
	require.NoError(t, err)
	require.Equal(t, after, got.Value)
	require.NoError(t, a.replaceImage(ctx, key, after, before))
	require.NoError(t, a.Delete(WithDeleteOwner(ctx, 44), key))
	require.ErrorIs(t, a.replaceImage(ctx, key, before, after), errMissingClusteredKey)
	require.NoError(t, a.CheckConsistency(ctx))
}

func TestRangeQueueReusesOnlyMatchingXRecord(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, span := range []KeyRange{
		{Low: 12, High: 12},
		{Opaque: "key/abc"},
		{Index: "PRIMARY", Start: "a\x00b", End: "a\x00b"},
	} {
		tx := begin()
		span.Mode = LOCK_MODE_RECORD
		lock := func(k KeyRange) {
			require.NoError(t, tm.LockKeyRange(ctx, tx.ID, "app.t", k, true))
		}
		lock(span)
		span.Mutation = true
		lock(span)
		require.Len(t, tm.ranges.shard("app.t").held[tx.ID], 1)
		span.Mode = LOCK_MODE_INSERT_INTENTION
		lock(span)
		require.Len(t, tm.ranges.shard("app.t").held[tx.ID], 2)
		require.NoError(t, tm.Rollback(tx))
	}
	tx := begin()
	span := KeyRange{Low: 12, High: 12, Mode: LOCK_MODE_RECORD}
	require.NoError(t, tm.LockKeyRange(ctx, tx.ID, "app.t", span, false))
	span.Mutation = true
	require.NoError(t, tm.LockKeyRange(ctx, tx.ID, "app.t", span, true))
	require.Len(t, tm.ranges.shard("app.t").held[tx.ID], 2)
	require.NoError(t, tm.Rollback(tx))

	tx = begin()
	span.Mutation, span.StatementID = false, 1
	require.NoError(t, tm.LockKeyRange(ctx, tx.ID, "app.t", span, true))
	span.Mutation, span.StatementID = true, 0
	require.NoError(t, tm.LockKeyRange(ctx, tx.ID, "app.t", span, true))
	require.Len(t, tm.ranges.shard("app.t").held[tx.ID], 2)
	require.NoError(t, tm.Rollback(tx))
}
