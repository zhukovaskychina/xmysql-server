package manager

import (
	"errors"
	"github.com/stretchr/testify/require"
	"sync/atomic"
	"testing"
	"time"
)

func TestTransactionCommitJointFences(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	first := begin()
	const n = 12
	txs := make([]*Transaction, n)
	for i := range txs {
		txs[i] = begin()
	}
	bad := begin()
	failure := errors.New("journal failed")
	require.ErrorIs(t, tm.CommitWithJournal(bad, func() error { return failure }), failure)
	require.Same(t, bad, tm.GetTransaction(bad.ID))
	require.NoError(t, tm.Rollback(bad))
	var journals atomic.Int32
	var syncs atomic.Int32
	tm.redoManager.pipeline.syncFile = func() error {
		syncs.Add(1)
		return tm.redoManager.logFile.Sync()
	}
	done := make(chan error, n+1)
	// Pause the first group at its Undo check. Followers can complete
	// both page-WAL and journal votes and join the next group.
	tm.undoManager.mu.Lock()
	go func() { done <- tm.Commit(first) }()
	until := time.Now().Add(3 * time.Second)
	for tm.joint.groups.Load() == 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	for _, tx := range txs {
		go func() { done <- tm.CommitWithJournal(tx, func() error { journals.Add(1); return nil }) }()
	}
	queued := func() bool { tm.joint.mu.Lock(); defer tm.joint.mu.Unlock(); return len(tm.joint.pending) == n }
	deadline := time.Now().Add(3 * time.Second)
	for !queued() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	ready := queued()
	tm.undoManager.mu.Unlock()
	require.True(t, ready)
	for range n + 1 {
		require.NoError(t, <-done)
	}
	require.EqualValues(t, n, journals.Load())
	require.EqualValues(t, 2, tm.joint.groups.Load())
	require.Positive(t, syncs.Load())
	require.LessOrEqual(t, syncs.Load(), int32(2))
}

func TestTransactionCommitUndoFailureBeforeMarker(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	tx := begin()
	failure := errors.New("injected undo barrier error")
	u := tm.undoManager
	u.mu.Lock()
	u.failure = failure
	u.mu.Unlock()
	err := tm.Commit(tx)
	u.mu.Lock()
	u.failure = nil
	u.mu.Unlock()
	require.ErrorIs(t, err, failure)
	found, err := tm.redoManager.HasCommittedTransaction(tx.ID)
	require.NoError(t, err)
	require.False(t, found)
	require.Same(t, tx, tm.GetTransaction(tx.ID))
	require.NoError(t, tm.Rollback(tx))
}
