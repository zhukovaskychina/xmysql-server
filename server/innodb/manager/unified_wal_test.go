package manager

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func unifiedFixture(t *testing.T) (*TransactionManager, *EnhancedBTreeIndex, *EnhancedBTreeAdapter, string) {
	t.Helper()
	a, idx := routingFixture(t, 0)
	sm := idx.storageManager
	sm.GetBufferPoolManager().flushTicker.Stop()
	require.NoError(t, a.Insert(context.Background(), "k0000", []byte("base")))
	dir := t.TempDir()
	tm, err := NewTransactionManager(dir, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tm.Close() })
	require.NoError(t, sm.BindPageRedo(tm.redoManager))
	return tm, idx, a, dir
}

func unifiedUpdate(t *testing.T, tm *TransactionManager, a *EnhancedBTreeAdapter, value string) (int64, uint64) {
	t.Helper()
	key := KeyRange{Opaque: "=k0000"}
	tx, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
	require.NoError(t, err)
	ctx := WithPointCommit(context.Background(), "app.t", key, "k0000", func() bool { return true })
	ctx = tm.WithPointWriter(ctx, tx)
	require.NoError(t, tm.LockKeyRange(ctx, tx.ID, "app.t", key, true))
	require.NoError(t, tm.ReplaceClustered(ctx, tx, "app.t", a, "k0000", []byte(value), nil))
	undo := tm.undoManager.GetCurrentLSN(tx.ID)
	tx.CommitMetadata = []byte("decision-" + value)
	require.NoError(t, tm.Commit(tx))
	return tx.ID, undo
}

// Replay copies of the three-member frame captured by the sync hook
// test. A whole first member never constitutes a commit on its own.
func checkUnifiedChainTail(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "UPD1", string(data[walPreamble:walPreamble+4]))
	body := walPreamble + frameHeader + int(pageField(data, walPreamble+24))
	first := body + 8 + int(pageField(data, body))
	second := first + unifiedMemberHeader + int(pageField(data, first+32)) + int(pageField(data, first+36))
	for _, cut := range []int{second, len(data) - frameFooter, len(data) - 1, len(data)} {
		f, err := os.CreateTemp(t.TempDir(), "tail")
		require.NoError(t, err)
		_, err = f.Write(data[:cut])
		require.NoError(t, err)
		w := &pageWAL{}
		high, err := w.scanPageFrames(f, nil, walPreamble, 0, 0, walPreamble)
		require.NoError(t, f.Close())
		require.NoError(t, err)
		if cut < len(data) {
			require.Zero(t, high)
			require.Empty(t, w.pending)
		} else {
			require.Len(t, w.pending, 1)
			require.Len(t, w.pending[0].commits, 3)
		}
	}
}

func TestUnifiedTailAndRecovery(t *testing.T) {
	tm, idx, a, dir := unifiedFixture(t)
	r := tm.redoManager
	first, lsn1 := unifiedUpdate(t, tm, a, "one")
	path := r.pages.file.Name()
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	second, lsn2 := unifiedUpdate(t, tm, a, "two")
	require.EqualValues(t, 2, r.GetStats().UnifiedGroups)
	require.Positive(t, r.pages.deltaGroups)
	require.NoError(t, tm.Close())
	all, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "UPD1", string(all[len(before):len(before)+4]))
	// Simulate loss of different parts of the active append. Do not replay
	// until the final case, so the underlying tablespace stays unchanged.
	for _, cut := range []int{len(before) + 1, len(before) + frameHeader + 8, len(all) - frameFooter - 3, len(all) - 1} {
		require.NoError(t, os.WriteFile(path, all[:cut], 0600))
		next := openPageRedo(t, dir)
		require.Equal(t, lsn1, next.recoveredUndoHigh)
		require.True(t, next.recoveredCommits[first])
		require.False(t, next.recoveredCommits[second])
		require.NoError(t, next.Close())
		repaired, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, before, repaired)
	}
	for _, pos := range []int{len(before) + 4, len(before) + frameHeader + 12, len(all) - frameFooter - 1, len(all) - 1} {
		corrupt := bytes.Clone(all)
		corrupt[pos] ^= 1
		require.NoError(t, os.WriteFile(path, corrupt, 0600))
		_, err := NewRedoLogManager(dir, 8)
		require.Error(t, err)
	}
	require.NoError(t, os.WriteFile(path, all, 0600))
	next := openPageRedo(t, dir)
	require.Equal(t, lsn2, next.recoveredUndoHigh)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(context.Background()))
	row, err := a.currentImage(context.Background(), []byte("k0000"))
	require.NoError(t, err)
	require.Equal(t, "two", string(row))
	require.Empty(t, next.pages.pending)
	require.NoError(t, next.Close())
	redo, err := os.ReadFile(filepath.Join(dir, "redo.log"))
	require.NoError(t, err)
	for _, meta := range []string{"decision-one", "decision-two"} {
		require.Equal(t, 1, bytes.Count(redo, []byte(meta)))
	}
	again, err := NewTransactionManager(dir, t.TempDir())
	require.NoError(t, err)
	defer again.Close()
	require.NoError(t, idx.storageManager.BindPageRedo(again.redoManager))
	for _, id := range []int64{first, second} {
		found, err := again.redoManager.HasCommittedTransaction(id)
		require.NoError(t, err)
		require.True(t, found)
	}
	id, lsn := unifiedUpdate(t, again, a, "three")
	require.Greater(t, id, second)
	require.Greater(t, lsn, lsn2)
}

func TestUnifiedInterruptedProjection(t *testing.T) {
	tm, idx, a, dir := unifiedFixture(t)
	r := tm.redoManager
	one, _ := unifiedUpdate(t, tm, a, "one")
	two, lsn := unifiedUpdate(t, tm, a, "two")
	fault := errors.New("checkpoint sync failed")
	r.pipeline.syncFile = func() error { return fault }
	require.ErrorContains(t, r.CheckpointPages(), fault.Error())
	require.Len(t, r.pages.pending, 2)
	require.Error(t, r.PageRedoError())
	require.Zero(t, r.pages.checkpoint)
	_ = tm.Close()
	// First decision reached disk, the second is torn. The old manifest
	// must still contain both decisions, without re-projecting the first.
	file := filepath.Join(dir, "redo.log")
	require.NoError(t, os.Truncate(file, int64(27+len("decision-one")+3)))
	next := openPageRedo(t, dir)
	require.True(t, next.recoveredCommits[one])
	require.True(t, next.recoveredCommits[two])
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, next.Close())
	data, err := os.ReadFile(file)
	require.NoError(t, err)
	for _, s := range []string{"decision-one", "decision-two"} {
		require.Equal(t, 1, bytes.Count(data, []byte(s)))
	}
	final := openPageRedo(t, dir)
	require.Equal(t, lsn, final.recoveredUndoHigh)
	require.True(t, final.recoveredCommits[one] && final.recoveredCommits[two])
}

func TestUnifiedMixedStream(t *testing.T) {
	tm, idx, a, dir := unifiedFixture(t)
	r := tm.redoManager
	first, _ := unifiedUpdate(t, tm, a, "first")
	r.SetUnifiedPointWAL(false)
	second, _ := unifiedUpdate(t, tm, a, "separate")
	r.SetUnifiedPointWAL(true)
	last, lsn := unifiedUpdate(t, tm, a, "last")
	stats := r.GetStats()
	require.EqualValues(t, 2, stats.UnifiedGroups)
	require.EqualValues(t, 1, stats.TransactionSyncs)
	require.EqualValues(t, 3, stats.PageSyncs)
	require.NoError(t, tm.Close())
	next := openPageRedo(t, dir)
	require.Equal(t, lsn, next.recoveredUndoHigh)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(context.Background()))
	for _, id := range []int64{first, second, last} {
		found, err := next.HasCommittedTransaction(id)
		require.NoError(t, err)
		require.True(t, found)
	}
	got, err := a.currentImage(context.Background(), []byte("k0000"))
	require.NoError(t, err)
	require.Equal(t, "last", string(got))
}
