package manager

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestRangeQueueHotCancelResumesDirectHandoff(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, k := range []KeyRange{{Low: 42, High: 42}, {Opaque: "=account"}, {Index: "PRIMARY", Start: "12345678", End: "12345678"}} {
		a, b, c, d := begin(), begin(), begin(), begin()
		require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", k, true))
		x := enqueueRange(ctx, tm, b, k, true)
		awaitRangeEdge(t, tm, b, a)
		y := enqueueRange(ctx, tm, c, k, true)
		awaitRangeEdge(t, tm, c, b)
		z := enqueueRange(ctx, tm, d, k, true)
		awaitRangeEdge(t, tm, d, c)
		require.NoError(t, tm.Rollback(c))
		require.ErrorIs(t, <-y, ErrInvalidTrxState)
		tm.mu.Lock()
		hot := tm.ranges.bucket(keyGuard{"app.t", k}).hot
		tm.mu.Unlock()
		require.True(t, hot)
		require.Len(t, tm.RangeWaitEdges(), 2)
		require.NoError(t, tm.Commit(a))
		require.NoError(t, <-x)
		require.NoError(t, tm.Commit(b))
		require.NoError(t, <-z)
		require.NoError(t, tm.Commit(d))
	}
}
