package manager

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPointPairBatchLimitAfterPromotion(t *testing.T) {
	a, b, c := &commitTicket{}, &commitTicket{}, &commitTicket{}
	pair := &commitTicket{child: c, followers: 10}
	g := jointCommit{pending: []*commitTicket{a, b, pair}}
	require.Equal(t, []*commitTicket{pair, c}, g.take(2))
	require.Equal(t, []*commitTicket{a, b}, g.take(2))
}
func TestPointPairSyncFence(t *testing.T) {
	for _, fail := range []bool{false, true} {
		tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
		require.NoError(t, err)
		defer tm.Close()
		require.NoError(t, tm.redoManager.ConfigureGroupCommit(time.Second, 8))
		a, _ := routingFixture(t, 1)
		b, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
		require.NoError(t, err)
		first, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		k := KeyRange{Opaque: "=k0000"}
		ctx = WithPointCommit(ctx, "app.t", k, "k0000", func() bool { return true })
		require.NoError(t, tm.LockKeyRange(ctx, first.ID, "app.t", k, true))
		require.NoError(t, tm.ReplaceClustered(ctx, first, "app.t", a, "k0000", []byte("first"), nil))
		next := enqueueRange(WithPointPreparation(ctx, func() {}), tm, b, k, true)
		awaitRangeEdge(t, tm, b, first)
		entered, release := make(chan struct{}), make(chan struct{})
		fault := errors.New("sync failure")
		tm.redoManager.pipeline.syncFile = func() error {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			if fail {
				return fault
			}
			return tm.redoManager.logFile.Sync()
		}
		one, two := make(chan error, 1), make(chan error, 1)
		go func() { one <- tm.Commit(first) }()
		require.NoError(t, <-next)
		require.NoError(t, tm.ReplaceClustered(ctx, b, "app.t", a, "k0000", []byte("second"), nil))
		go func() { two <- tm.Commit(b) }()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("missing fsync")
		}
		select {
		case <-one:
			t.Fatal("leader acknowledged early")
		case <-two:
			t.Fatal("follower acknowledged early")
		default:
		}
		require.Equal(t, []int64{b.ID, first.ID}, tm.undoManager.RecoveryOrder())
		require.Len(t, tm.GetActiveTransactionIDs(), 2)
		close(release)
		if fail {
			require.ErrorIs(t, <-one, fault)
			require.ErrorIs(t, <-two, fault)
			require.ErrorIs(t, tm.PointCommitError(), fault)
			require.Error(t, tm.Rollback(first))
			require.Error(t, tm.Rollback(b))
			require.Len(t, tm.GetActiveTransactionIDs(), 2)
		} else {
			require.NoError(t, <-one)
			require.NoError(t, <-two)
			require.Empty(t, tm.GetActiveTransactionIDs())
			require.EqualValues(t, 1, tm.HotPipelineStats().SharedPointFences)
			require.EqualValues(t, 1, tm.redoManager.GetStats().TransactionSyncs)
		}
	}
}
