package manager

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUndoRangeLeaseDoesNotRemoveRecord(t *testing.T) {
	tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
	require.NoError(t, err)
	defer tm.Close()
	a, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
	require.NoError(t, err)
	b, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
	require.NoError(t, err)
	r := KeyRange{Low: 5, High: 5}
	stmt := r
	stmt.StatementID = 1
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", r, true))
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", stmt, true))
	require.Len(t, tm.XARanges(a.ID), 1)
	tm.ReleaseScan(a.ID, "app.t", stmt)
	done := make(chan error, 1)
	go func() { done <- tm.LockKeyRange(ctx, b.ID, "app.t", r, true) }()
	require.Eventually(t, func() bool { return len(tm.RangeWaitEdges()) == 1 }, time.Second, 5*time.Millisecond)
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-done)
	require.NoError(t, tm.Rollback(b))
}

func TestUndoRangeLockOnlyRequiresExplicitMarker(t *testing.T) {
	tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
	require.NoError(t, err)
	defer tm.Close()
	locks := []XAKeyRange{{Table: "app.t", Low: 1, High: 2}}
	require.Error(t, tm.RecoverXAWithRanges(77, locks, false))
	require.Error(t, tm.RecoverXAWithRanges(77, nil, true))
	require.Nil(t, tm.GetTransaction(77))
	require.NoError(t, tm.RecoverXAWithRanges(77, locks, true))
	require.NoError(t, tm.Rollback(tm.GetTransaction(77)))
}
