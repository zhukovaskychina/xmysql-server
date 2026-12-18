package manager

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A writer arriving after append can start from the sealed version.
// A rollback still waits for publication before dropping the X grant.
func TestPointChainOverlapLateRollback(t *testing.T) {
	tm, _, a, _ := unifiedFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	k := KeyRange{Opaque: "=k0000"}
	ctx = WithPointCommit(ctx, "app.t", k, "k0000", func() bool { return true })
	started, release := make(chan struct{}), make(chan struct{})
	tm.redoManager.pages.syncFile = func(f *os.File) error {
		close(started)
		select {
		case <-release:
			return f.Sync()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	begin := func() (*Transaction, context.Context) {
		tx, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
		require.NoError(t, err)
		return tx, tm.WithPointWriter(ctx, tx)
	}
	first, w1 := begin()
	require.NoError(t, tm.LockKeyRange(w1, first.ID, "app.t", k, true))
	require.NoError(t, tm.ReplaceClustered(w1, first, "app.t", a, "k0000", []byte("first"), nil))
	ack := make(chan error, 1)
	go func() { ack <- tm.Commit(first) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("missing sync")
	}
	second, w2 := begin()
	require.NoError(t, tm.LockKeyRange(WithPointPreparation(w2, func() {}), second.ID, "app.t", k, true))
	require.NoError(t, tm.ReplaceClustered(w2, second, "app.t", a, "k0000", []byte("discard"), nil))
	require.Equal(t, "first", string(tm.undoManager.pointWrite(second.ID).row.Before))
	require.ErrorIs(t, tm.LockKeyRange(w2, second.ID, "app.t", KeyRange{Opaque: "=k0001"}, true), ErrInvalidTrxState)
	reader, _ := begin()
	read := enqueueRange(ctx, tm, reader, k, false)
	awaitRangeEdge(t, tm, reader, second)
	rolled := make(chan error, 1)
	go func() { rolled <- tm.Rollback(second) }()
	select {
	case <-second.parent.stop:
	case <-ctx.Done():
		t.Fatal("rollback did not wait for the predecessor")
	}
	require.Empty(t, rolled)
	require.Empty(t, read)
	close(release)
	require.NoError(t, <-ack)
	require.NoError(t, <-rolled)
	require.NoError(t, <-read)
	require.Nil(t, tm.undoManager.pointWrite(second.ID))
	require.EqualValues(t, 1, tm.redoManager.GetStats().UnifiedTransactions)
	got, err := a.currentImage(ctx, []byte("k0000"))
	require.NoError(t, err)
	require.Equal(t, "first", string(got))
}

// Hold the real sync callback open. All speculative work must complete
// without timer-based guesses about how long a storage device takes.
func TestPointChainOverlap(t *testing.T) {
	for _, fail := range []bool{false, true} {
		name := "success"
		if fail {
			name = "failure"
		}
		t.Run(name, func(t *testing.T) {
			tm, idx, a, dir := unifiedFixture(t)
			wal := tm.redoManager
			require.NoError(t, wal.ConfigureGroupCommit(time.Second, 2))
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			k := KeyRange{Opaque: "=k0000"}
			ctx = WithPointCommit(ctx, "app.t", k, "k0000", func() bool { return true })
			firstSync, release := make(chan struct{}), make(chan struct{})
			fault := errors.New("injected upstream sync failure")
			calls := 0
			wal.pages.syncFile = func(f *os.File) error {
				calls++
				if calls == 1 {
					close(firstSync)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
					if fail {
						return fault
					}
				}
				return f.Sync()
			}
			var tx [5]*Transaction
			var writers [5]context.Context
			var waits [5]<-chan error
			for i := range tx {
				tr, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
				require.NoError(t, err)
				tx[i] = tr
				writers[i] = tm.WithPointWriter(ctx, tr)
				if i == 0 {
					require.NoError(t, tm.LockKeyRange(writers[i], tr.ID, "app.t", k, true))
				} else {
					waits[i] = enqueueRange(WithPointPreparation(writers[i], func() {}), tm, tr, k, true)
					awaitRangeEdge(t, tm, tr, tx[i-1])
				}
			}
			results := make(chan error, len(tx))
			values := []string{"base", "one", "two", "three", "four", "five"}
			update := func(i int) {
				if i != 0 {
					select {
					case err := <-waits[i]:
						require.NoError(t, err)
					case <-time.After(2 * time.Second):
						t.Fatalf("writer %d did not prepare while predecessor was syncing", i)
					}
				}
				rec := a.privatePoint(writers[i], map[string]struct{}{"k0000": {}})
				if i == 1 || i == 2 || i == 3 {
					require.NotNil(t, rec)
					require.Equal(t, values[i], string(rec.Value))
				}
				require.NoError(t, tm.ReplaceClustered(writers[i], tx[i], "app.t", a, "k0000", []byte(values[i+1]), nil))
				p := tm.undoManager.pointWrite(tx[i].ID)
				require.NotNil(t, p)
				require.Equal(t, values[i], string(p.row.Before))
				go func() { results <- tm.Commit(tx[i]) }()
			}
			update(0)
			update(1)
			select {
			case <-firstSync:
			case <-ctx.Done():
				t.Fatal("missing first sync")
			}
			update(2)
			update(3)
			require.Eventually(t, func() bool { return tm.HotPipelineStats().OverlapPrepared == 2 }, time.Second, time.Millisecond)
			require.EqualValues(t, 1, tm.HotPipelineStats().OverlapHandoffs)
			require.EqualValues(t, 2, tm.HotPipelineStats().PointCollect.Count)
			require.Empty(t, results)
			require.Empty(t, waits[4])
			require.Len(t, tm.GetActiveTransactionIDs(), 5)
			require.Zero(t, wal.GetStats().UnifiedGroups)
			require.Empty(t, tm.undoManager.GetLogs(tx[2].ID))
			require.Empty(t, tm.undoManager.GetLogs(tx[3].ID))
			// A crash retaining the complete first frame must recover only the
			// first two decisions, never private updates from the second batch.
			copyDir := t.TempDir()
			for _, file := range []string{"mtr.wal", "mtr.wal.00", "redo.log"} {
				data, err := os.ReadFile(filepath.Join(dir, file))
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(copyDir, file), data, 0600))
			}
			recovered := openPageRedo(t, copyDir)
			for i, tr := range tx {
				require.Equal(t, i < 2, recovered.recoveredCommits[tr.ID])
			}
			close(release)
			count := 4
			if !fail {
				update(4)
				count++
			}
			for range count {
				select {
				case err := <-results:
					if fail {
						require.ErrorIs(t, err, fault)
					} else {
						require.NoError(t, err)
					}
				case <-ctx.Done():
					t.Fatal("pending commit did not finish")
				}
			}
			if fail {
				require.ErrorIs(t, tm.PointCommitError(), fault)
				require.Equal(t, 1, calls)
				require.Zero(t, wal.GetStats().UnifiedTransactions)
				select {
				case err := <-waits[4]:
					require.ErrorIs(t, err, fault)
				case <-time.After(time.Second):
					t.Fatal("blocked writer did not receive the upstream error")
				}
				require.Zero(t, tm.RangeLockStats().Timeouts)
				// Even on a failed sync, a complete frame could survive.
				// Replay the captured log against the original base page.
				_ = tm.Close()
				require.NoError(t, idx.storageManager.BindPageRedo(recovered))
				require.NoError(t, idx.LoadFromStorage(ctx))
				got, err := a.currentImage(ctx, []byte("k0000"))
				require.NoError(t, err)
				require.Equal(t, "two", string(got))
			} else {
				require.EqualValues(t, 3, wal.GetStats().UnifiedGroups)
				require.EqualValues(t, 5, wal.GetStats().UnifiedTransactions)
				require.Zero(t, tm.RangeLockStats().Timeouts)
				got, err := a.currentImage(ctx, []byte("k0000"))
				require.NoError(t, err)
				require.Equal(t, "five", string(got))
			}
		})
	}
}
