package manager

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestRangeQueueAdaptivePointHandoff(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	k := [2]KeyRange{{Opaque: "=one"}, {Opaque: "=two"}}
	a, b := begin(), begin()
	prev := [2]*Transaction{a, b}
	for i, tx := range prev {
		require.NoError(t, tm.LockKeyRange(ctx, tx.ID, "app.t", k[i], true))
	}
	var list []*Transaction
	var waits []<-chan error
	for i := 0; i < 12; i++ {
		tx := begin()
		waits = append(waits, enqueueRange(ctx, tm, tx, k[i%2], true))
		awaitRangeEdge(t, tm, tx, prev[i%2])
		prev[i%2] = tx
		list = append(list, tx)
	}
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-waits[0])
	require.Len(t, tm.RangeWaitEdges(), 11)
	mutation := k[0]
	mutation.Mutation = true
	require.NoError(t, tm.LockKeyRange(ctx, list[0].ID, "app.t", mutation, true))
	require.NoError(t, tm.Rollback(list[3]))
	require.ErrorIs(t, <-waits[3], ErrInvalidTrxState)
	awaitRangeEdge(t, tm, list[5], list[1])
	require.NoError(t, tm.Commit(b))
	for _, i := range []int{1, 5, 7, 9, 11} {
		require.NoError(t, <-waits[i])
		require.NoError(t, tm.Commit(list[i]))
	}
	require.NoError(t, tm.Commit(list[0]))
	for i := 2; i < 12; i += 2 {
		require.NoError(t, <-waits[i])
		require.NoError(t, tm.Commit(list[i]))
	}
	require.Empty(t, tm.RangeWaitEdges())
}
