package manager

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPointChainPromotionAndResize(t *testing.T) {
	chain := func() *commitTicket {
		return &commitTicket{followers: 5, child: &commitTicket{child: &commitTicket{}}}
	}
	a, b := chain(), chain()
	cold := &commitTicket{}
	g := jointCommit{pending: []*commitTicket{cold, a, b}}
	require.Equal(t, []*commitTicket{a, a.child, a.child.child}, g.take(3))
	// Even under back-to-back full hot groups, the displaced commit gets its turn.
	require.Same(t, cold, g.take(3)[0])
	// A smaller runtime limit must never split an admitted chain.
	require.Equal(t, []*commitTicket{b, b.child, b.child.child}, g.take(2))
	require.Empty(t, g.pending)
}

func TestPointChainFences(t *testing.T) {
	for _, mode := range []string{"syncFailure", "journalRejection", "success"} {
		t.Run(mode, func(t *testing.T) {
			tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
			require.NoError(t, err)
			defer tm.Close()
			require.NoError(t, tm.redoManager.ConfigureGroupCommit(time.Second, 8))
			a, _ := routingFixture(t, 1)
			tm.undoManager.SetClusteredRollback(func(v ClusteredUndo) error { return a.RestoreClustered(context.Background(), v) })
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			k := KeyRange{Opaque: "=k0000"}
			ctx = WithPointCommit(ctx, "app.t", k, "k0000", func() bool { return true })
			var tx [4]*Transaction
			var wait [4]<-chan error
			for i := len(tx) - 1; i >= 0; i-- {
				tx[i], err = tm.Begin(false, TRX_ISO_REPEATABLE_READ)
				require.NoError(t, err)
			}
			require.NoError(t, tm.LockKeyRange(ctx, tx[0].ID, "app.t", k, true))
			for i := 1; i < len(tx); i++ {
				wait[i] = enqueueRange(WithPointPreparation(ctx, func() {}), tm, tx[i], k, true)
				awaitRangeEdge(t, tm, tx[i], tx[i-1])
			}
			entered, release := make(chan struct{}, 1), make(chan struct{})
			fault := errors.New("injected failure")
			tm.redoManager.pipeline.syncFile = func() error {
				select {
				case entered <- struct{}{}:
				default:
				}
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				if mode == "syncFailure" {
					return fault
				}
				return tm.redoManager.logFile.Sync()
			}
			var ack [4]chan error
			for i, v := range []string{"1", "3", "7", "15"} {
				if i > 0 {
					require.NoError(t, <-wait[i])
				}
				require.NoError(t, tm.ReplaceClustered(ctx, tx[i], "app.t", a, "k0000", []byte(v), nil))
				ack[i] = make(chan error, 1)
				go func(i int) {
					var vote func() error
					if i == 3 && mode == "journalRejection" {
						vote = func() error { return fault }
					}
					ack[i] <- tm.CommitWithJournal(tx[i], vote)
				}(i)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("missing WAL fence")
			}
			for i, c := range ack {
				select {
				case <-c:
					t.Fatalf("acknowledged %d before fsync", i)
				default:
				}
			}
			require.Equal(t, []int64{tx[3].ID, tx[2].ID, tx[1].ID, tx[0].ID}, tm.undoManager.RecoveryOrder())
			require.Len(t, tm.GetActiveTransactionIDs(), 4)
			close(release)
			for i, c := range ack {
				select {
				case err := <-c:
					if mode == "syncFailure" || (mode == "journalRejection" && i == 3) {
						require.ErrorIs(t, err, fault)
					} else {
						require.NoError(t, err)
					}
				case <-ctx.Done():
					t.Fatalf("missing acknowledgement %d", i)
				}
			}
			stats := tm.HotPipelineStats()
			if mode == "syncFailure" {
				require.ErrorIs(t, tm.PointCommitError(), fault)
				for _, x := range tx {
					require.Error(t, tm.Rollback(x))
				}
				require.Len(t, tm.GetActiveTransactionIDs(), 4)
				require.Zero(t, stats.SharedPointFences)
				require.Zero(t, stats.SharedPointTransactions)
				return
			}
			require.NoError(t, tm.PointCommitError())
			require.EqualValues(t, 1, tm.redoManager.GetStats().TransactionSyncs)
			require.EqualValues(t, 1, stats.SharedPointFences)
			if mode == "journalRejection" {
				require.EqualValues(t, 3, stats.SharedPointTransactions)
				require.NoError(t, tm.Rollback(tx[3]))
				got, err := a.currentImage(ctx, []byte("k0000"))
				require.NoError(t, err)
				require.Equal(t, "7", string(got))
			} else {
				require.EqualValues(t, 4, stats.SharedPointTransactions)
			}
			require.Equal(t, stats.SharedPointTransactions, stats.MaxPointChain)
			require.Empty(t, tm.GetActiveTransactionIDs())
		})
	}
}
