package manager

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPointWriteFailureFences(t *testing.T) {
	for _, fail := range []string{"undo", "page", "transaction", "none", "unifiedFailure", "unifiedSuccess"} {
		t.Run(fail, func(t *testing.T) {
			tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
			require.NoError(t, err)
			defer tm.Close()
			unified := fail == "unifiedFailure" || fail == "unifiedSuccess"
			tm.redoManager.SetUnifiedPointWAL(unified)
			success := fail == "none" || fail == "unifiedSuccess"
			a, idx := routingFixture(t, 0)
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			require.NoError(t, a.Insert(ctx, "k0000", []byte("base")))
			require.NoError(t, idx.storageManager.BindPageRedo(tm.redoManager))
			require.NoError(t, tm.redoManager.ConfigureGroupCommit(time.Second, 8))
			k := KeyRange{Opaque: "=k0000"}
			ctx = WithPointCommit(ctx, "app.t", k, "k0000", func() bool { return true })
			var tx [3]*Transaction
			var writers [3]context.Context
			var wait [3]<-chan error
			for i := range tx {
				tx[i], err = tm.Begin(false, TRX_ISO_REPEATABLE_READ)
				require.NoError(t, err)
				writers[i] = tm.WithPointWriter(ctx, tx[i])
				if i == 0 {
					require.NoError(t, tm.LockKeyRange(writers[i], tx[i].ID, "app.t", k, true))
				} else {
					wait[i] = enqueueRange(WithPointPreparation(writers[i], func() {}), tm, tx[i], k, true)
					awaitRangeEdge(t, tm, tx[i], tx[i-1])
				}
			}
			fault := errors.New("injected " + fail + " fault")
			stages := make(chan string, 8)
			resume := make(chan struct{})
			sync := func(name string, f *os.File) error {
				stages <- name
				select {
				case <-resume:
				case <-ctx.Done():
					return ctx.Err()
				}
				if name == fail || fail == "unifiedFailure" {
					return fault
				}
				return f.Sync()
			}
			tm.undoManager.group.syncFile = func(f *os.File) error { return sync("undo", f) }
			tm.redoManager.pages.syncFile = func(f *os.File) error { return sync("page", f) }
			tm.redoManager.pipeline.syncFile = func() error { return sync("transaction", tm.redoManager.logFile) }
			ack := make(chan error, len(tx))
			for i, value := range []string{"one", "two", "last"} {
				if i > 0 {
					require.NoError(t, <-wait[i])
				}
				require.NoError(t, tm.ReplaceClustered(writers[i], tx[i], "app.t", a, "k0000", []byte(value), nil))
				require.NotNil(t, tm.undoManager.pointWrite(tx[i].ID))
				go func(i int) { ack <- tm.Commit(tx[i]) }(i)
			}
			expected := []string{"undo", "page", "transaction"}
			if unified {
				expected = []string{"page"}
			}
			for _, name := range expected {
				select {
				case got := <-stages:
					require.Equal(t, name, got)
				case <-ctx.Done():
					t.Fatal("missing " + name)
				}
				require.Empty(t, ack)
				require.Len(t, tm.GetActiveTransactionIDs(), len(tx))
				if unified {
					for _, tr := range tx {
						seen, err := tm.redoManager.HasCommittedTransaction(tr.ID)
						require.NoError(t, err)
						require.False(t, seen)
					}
				}
				if name == "undo" {
					got, err := a.currentImage(ctx, []byte("k0000"))
					require.NoError(t, err)
					require.Equal(t, "base", string(got))
				}
				resume <- struct{}{}
				if name == fail {
					break
				}
			}
			for range tx {
				select {
				case err := <-ack:
					if success {
						require.NoError(t, err)
					} else {
						require.ErrorIs(t, err, fault)
					}
				case <-ctx.Done():
					t.Fatal("missing result")
				}
			}
			require.Empty(t, stages)
			stats := tm.HotPipelineStats()
			if fail == "undo" || fail == "unifiedFailure" {
				require.Zero(t, stats.SharedUndoGroups)
			} else {
				require.EqualValues(t, 1, stats.SharedUndoGroups)
			}
			if fail == "undo" || fail == "page" || fail == "unifiedFailure" {
				require.Zero(t, stats.SharedPageGroups)
			} else {
				require.EqualValues(t, 1, stats.SharedPageGroups)
			}
			if success {
				if unified {
					require.EqualValues(t, 3, tm.redoManager.GetStats().UnifiedTransactions)
					checkUnifiedChainTail(t, tm.redoManager.pages.file.Name())
					for _, tr := range tx {
						seen, err := tm.redoManager.HasCommittedTransaction(tr.ID)
						require.NoError(t, err)
						require.True(t, seen)
					}
				}
				require.Empty(t, tm.GetActiveTransactionIDs())
				got, err := a.currentImage(ctx, []byte("k0000"))
				require.NoError(t, err)
				require.Equal(t, "last", string(got))
			} else {
				require.ErrorIs(t, tm.PointCommitError(), fault)
				require.Len(t, tm.GetActiveTransactionIDs(), len(tx))
				require.Zero(t, tm.redoManager.GetStats().TransactionSyncs)
			}
		})
	}
}

// Simulate losing the process after an Undo prefix, before the final MTR.
// In particular, the last undo's Before has never appeared in the B+tree.
func TestPointWriteUndoOnlyRecovery(t *testing.T) {
	for _, current := range []string{"base", "unrelated", "last"} {
		t.Run(current, func(t *testing.T) {
			ctx := context.Background()
			a, idx := routingFixture(t, 0)
			require.NoError(t, a.Insert(ctx, "key", []byte(current)))
			epoch, err := idx.storageManager.SpaceEpoch(a.spaceID)
			require.NoError(t, err)
			dir := t.TempDir()
			u, err := NewUndoLogManager(dir)
			require.NoError(t, err)
			var group []*undoRequest
			prior := "base"
			for i, after := range []string{"one", "two", "last"} {
				v := ClusteredUndo{Tx: int64(3 - i), Table: "app.route", Space: a.spaceID, Root: a.rootPageNo, Epoch: epoch, Key: []byte("key"), Before: []byte(prior), After: []byte(after)}
				e := v.entry()
				group = append(group, &undoRequest{entry: &e})
				prior = after
			}
			require.NoError(t, u.submit(&undoRequest{chain: group}))
			require.NoError(t, u.Close())
			u, err = NewUndoLogManager(dir)
			require.NoError(t, err)
			defer u.Close()
			u.SetClusteredRollback(func(v ClusteredUndo) error { return a.RestoreClustered(ctx, v) })
			ids := u.RecoveryOrder()
			require.Equal(t, []int64{1, 2, 3}, ids)
			for _, tx := range ids {
				err = u.Rollback(tx)
				if current == "unrelated" {
					require.ErrorContains(t, err, "conflicting clustered undo")
					return
				}
				require.NoError(t, err)
			}
			got, err := a.currentImage(ctx, []byte("key"))
			require.NoError(t, err)
			require.Equal(t, "base", string(got))
		})
	}
}
