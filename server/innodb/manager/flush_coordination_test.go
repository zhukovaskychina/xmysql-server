package manager

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSharedFlushWindow(t *testing.T) {
	tm, _ := rangeQueueFixture(t)
	a, b := &tm.undoManager.group.reserve, &tm.redoManager.pipeline.control
	for _, r := range []*logReserve{a, b} {
		r.observe(10 * time.Millisecond)
		r.pressure(20)
	}
	delay, wake := a.beginWindow(false)
	require.Positive(t, delay)
	require.NotNil(t, wake)
	delay, _ = b.beginWindow(false)
	require.Zero(t, delay)
	select {
	case <-wake:
	default:
		t.Fatal("redo must wake the undo group")
	}
	a.endWindow(wake)
	delay, wake = b.beginWindow(false)
	require.Positive(t, delay)
	delay, _ = a.beginWindow(true)
	require.Zero(t, delay)
	select {
	case <-wake:
	default:
		t.Fatal("hot owner should cut short the delay")
	}
	b.endWindow(wake)
}
func TestHistoryBudgetPreservesSnapshot(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	u := tm.undoManager
	u.SetHistoryBudget(1)
	u.SetPurgeThreshold(0)
	tx := begin()
	view := tm.OpenReadView(0)
	e := ClusteredUndo{Tx: tx.ID, Table: "app.t", Key: []byte("pk"), Before: []byte("x"), After: []byte("y")}.entry()
	require.NoError(t, u.Append(&e))
	require.NoError(t, tm.Commit(tx))
	require.NoError(t, u.Purge())
	require.True(t, u.HistoryMemory().Pressure)
	require.Len(t, u.GetLogs(tx.ID), 1)
	u.ReleaseView(view)
	require.NoError(t, u.Purge())
	require.Zero(t, u.HistoryMemory().Estimated)
}
func TestHistoryMemoryPressure(t *testing.T) {
	u, err := NewUndoLogManager(t.TempDir())
	require.NoError(t, err)
	defer u.Close()
	u.SetHistoryBudget(128)
	e := ClusteredUndo{Tx: 22, Table: "app.t", Key: []byte("k"), Before: []byte("a"), After: []byte("b")}.entry()
	require.NoError(t, u.Append(&e))
	u.markCommitted(22)
	s := u.HistoryMemory()
	require.True(t, s.Pressure)
	require.Greater(t, s.Estimated, s.Budget)
	// Memory pressure is never permission to discard unexpired history.
	require.NoError(t, u.Purge())
	require.Len(t, u.GetLogs(22), 1)
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	s = u.HistoryMemory()
	require.False(t, s.Pressure)
	require.Zero(t, s.Estimated)
}
