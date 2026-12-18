package manager

import (
	"bytes"
	"context"
	"github.com/stretchr/testify/require"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHotPipelineDependency(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b, c := begin(), begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := KeyRange{Index: "PRIMARY", Start: "p", End: "p"}
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, true))
	one := enqueueRange(ctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	two := enqueueRange(ctx, tm, c, key, true)
	awaitRangeEdge(t, tm, c, b)
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-one)
	require.Equal(t, a.ID, b.prior.tx)
	require.NotZero(t, b.prior.lsn)
	require.LessOrEqual(t, b.prior.lsn, tm.redoManager.GetStats().TransactionDurableLSN)
	require.Zero(t, c.prior)
	require.NoError(t, tm.Commit(b))
	require.NoError(t, <-two)
	require.Equal(t, b.ID, c.prior.tx)
	require.Greater(t, c.prior.lsn, b.prior.lsn)
	require.NoError(t, tm.Rollback(c))
}

func TestWALReserveCrashAndCorruption(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		dir := t.TempDir()
		u, err := NewUndoLogManager(dir)
		require.NoError(t, err)
		u.group.reserve.pressure(32)
		require.NoError(t, u.Append(&UndoLogEntry{TrxID: 22, Data: []byte("record")}))
		pos, err := u.undoFile.Seek(0, 1)
		require.NoError(t, err)
		st, err := u.undoFile.Stat()
		require.NoError(t, err)
		require.Greater(t, st.Size(), pos)
		u.StopPurge()
		if corrupt {
			_, err = u.undoFile.WriteAt([]byte{9}, st.Size()-1)
			require.NoError(t, err)
		}
		require.NoError(t, u.undoFile.Close())
		require.NoError(t, u.pages.close())
		u, err = NewUndoLogManager(dir)
		if corrupt {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, []byte("record"), u.GetLogs(22)[0].Data)
		require.NoError(t, u.Close())
	}
}

func TestHotPipelinePrepareOverlapsSync(t *testing.T) {
	u, err := NewUndoLogManager(t.TempDir())
	require.NoError(t, err)
	defer u.Close()
	ready := make(chan struct{})
	u.group.syncFile = func(f *os.File) error {
		select {
		case <-ready:
			return f.Sync()
		case <-time.After(2 * time.Second):
			t.Error("no overlap")
			return os.ErrDeadlineExceeded
		}
	}
	r := &undoRequest{entry: &UndoLogEntry{TrxID: 1, Data: []byte("a")}, duringSync: func() { close(ready) }}
	require.NoError(t, u.submit(r))
	require.Len(t, u.GetLogs(1), 1)
}

func TestHotPipelineRechecksLeaf(t *testing.T) {
	a, idx := routingFixture(t, 14)
	ctx := context.Background()
	v := ClusteredUndo{Key: []byte("k0000"), Before: make([]byte, 5000), After: []byte("next")}
	stage := &hotStage{}
	stage.prepare(ctx, a, v)
	require.Same(t, idx, stage.index)
	require.NotEmpty(t, stage.image)
	// Another writer has published the same page while undo was syncing.
	require.NoError(t, a.replaceImage(ctx, []byte("k0001"), bytes.Repeat([]byte{1}, 5000), []byte("other")))
	require.NoError(t, a.replaceImage(context.WithValue(ctx, hotStageKey{}, stage), v.Key, v.Before, v.After))
	other, err := a.currentImage(ctx, []byte("k0001"))
	require.NoError(t, err)
	require.Equal(t, "other", string(other))
}

func TestWALReservePageRecovery(t *testing.T) {
	a, _, _, r := deferredTree(t, 0)
	w := r.pages
	w.reserve.pressure(20)
	require.NoError(t, a.Insert(context.Background(), "k", []byte("v")))
	require.NoError(t, a.Insert(context.Background(), "b", []byte("w")))
	// Crash snapshot with an open untrimmed tail. Replay must see two MTRs.
	copyDir := t.TempDir()
	for _, name := range []string{w.path, w.segmentPath(0)} {
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(copyDir, filepath.Base(name)), data, 0600))
	}
	require.Positive(t, w.reserve.end)
	next, err := openPageWAL(copyDir)
	require.NoError(t, err)
	require.Equal(t, w.durable, next.durable)
	require.Equal(t, w.size, next.size)
	require.NoError(t, next.closeFile())
}

func TestHotPipelineRejectsUncoveredDependency(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	tx := begin()
	tx.prior = commitDependency{tx: 5, lsn: tm.redoManager.GetStats().TransactionDurableLSN + 1}
	require.ErrorContains(t, tm.Commit(tx), "undurable predecessor")
	require.NoError(t, tm.Rollback(tx))
}

func TestWALReserveLatencyBudget(t *testing.T) {
	var p logReserve
	p.observe(50 * time.Millisecond)
	require.Zero(t, p.window(false))
	p.pressure(3)
	require.Zero(t, p.window(false))
	p.pressure(4)
	require.Zero(t, p.window(true))
	require.Equal(t, 2*time.Millisecond, p.window(false))
	p.until.Store(time.Now().Add(-time.Second).UnixNano())
	require.Zero(t, p.window(false))
	for range 64 {
		p.observe(500 * time.Microsecond)
	}
	p.pressure(500)
	require.Zero(t, p.window(false))
}
