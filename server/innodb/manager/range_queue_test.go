package manager

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func rangeQueueFixture(t *testing.T) (*TransactionManager, func() *Transaction) {
	t.Helper()
	tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tm.Close()) })
	return tm, func() *Transaction {
		tx, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
		require.NoError(t, err)
		return tx
	}
}

func awaitRangeEdge(t *testing.T, tm *TransactionManager, tx, blocker *Transaction) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, e := range tm.RangeWaitEdges() {
			if e.WaitingTxID == uint64(tx.ID) && e.BlockingTxID == uint64(blocker.ID) {
				return true
			}
		}
		return false
	}, time.Second, time.Millisecond)
}

func enqueueRange(ctx context.Context, tm *TransactionManager, tx *Transaction, span KeyRange, x bool) <-chan error {
	done := make(chan error, 1)
	go func() { done <- tm.LockKeyRange(ctx, tx.ID, "app.t", span, x) }()
	return done
}

func TestRangeQueueWriterBeforeReaders(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b, c, d := begin(), begin(), begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	key := KeyRange{Low: 1, High: 1}
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "APP.T", key, false))
	writer := enqueueRange(ctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	reader := enqueueRange(ctx, tm, c, key, false)
	awaitRangeEdge(t, tm, c, b)
	require.ErrorIs(t, tm.Commit(b), ErrInvalidTrxState)
	require.NoError(t, tm.LockKeyRange(ctx, d.ID, "app.t", KeyRange{Low: 2, High: 2}, true))
	require.NoError(t, tm.LockKeyRange(ctx, d.ID, "app.other", key, true))
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, false))
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-writer)
	select {
	case <-reader:
		t.Fatal("reader bypassed writer")
	default:
	}
	require.NoError(t, tm.Rollback(b))
	require.NoError(t, <-reader)
	require.Empty(t, tm.RangeWaitEdges())
}

func TestRangeQueueCancellationReleasesReaders(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b, c, d := begin(), begin(), begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	key := KeyRange{Low: 3, High: 5}
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, false))
	wctx, stop := context.WithCancel(ctx)
	defer stop()
	w := enqueueRange(wctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	x := enqueueRange(ctx, tm, c, key, false)
	y := enqueueRange(ctx, tm, d, key, false)
	awaitRangeEdge(t, tm, c, b)
	awaitRangeEdge(t, tm, d, b)
	stop()
	require.ErrorIs(t, <-w, context.Canceled)
	require.NoError(t, <-x)
	require.NoError(t, <-y)
	require.Empty(t, tm.RangeWaitEdges())
	require.Empty(t, tm.XARanges(b.ID))
}

func TestRangeQueueDeadlockViaQueuedWriter(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b, c := begin(), begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	key, other := KeyRange{Low: 1, High: 1}, KeyRange{Low: 2, High: 2}
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, false))
	require.NoError(t, tm.LockKeyRange(ctx, c.ID, "app.t", other, true))
	w := enqueueRange(ctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	reader := enqueueRange(ctx, tm, c, key, false)
	awaitRangeEdge(t, tm, c, b)
	require.ErrorIs(t, tm.LockKeyRange(ctx, a.ID, "app.t", other, true), ErrDeadlockDetected)
	require.NoError(t, tm.Rollback(a))
	require.NoError(t, <-w)
	require.NoError(t, tm.Commit(b))
	require.NoError(t, <-reader)
	require.Empty(t, tm.RangeWaitEdges())
}

func TestRangeQueueUpgradeCycle(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b := begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	key := KeyRange{Low: 4, High: 4}
	for _, tx := range []*Transaction{a, b} {
		require.NoError(t, tm.LockKeyRange(ctx, tx.ID, "app.t", key, false))
	}
	first := enqueueRange(ctx, tm, a, key, true)
	awaitRangeEdge(t, tm, a, b)
	require.ErrorIs(t, tm.LockKeyRange(ctx, b.ID, "app.t", key, true), ErrDeadlockDetected)
	require.NoError(t, tm.Rollback(b))
	require.NoError(t, <-first)
	require.True(t, tm.XARanges(a.ID)[0].Exclusive)
	require.Equal(t, RangeLockStats{Waits: 1, Deadlocks: 1}, tm.RangeLockStats())
}

func TestRangeQueueTimeoutAndRollback(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b, c := begin(), begin(), begin()
	key := KeyRange{Low: 2, High: 2}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, true))
	deadline, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	require.ErrorIs(t, tm.LockKeyRange(deadline, b.ID, "app.t", key, false), context.DeadlineExceeded)
	w := enqueueRange(ctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	r := enqueueRange(ctx, tm, c, key, false)
	awaitRangeEdge(t, tm, c, b)
	require.NoError(t, tm.Rollback(b))
	require.ErrorIs(t, <-w, ErrInvalidTrxState)
	require.Len(t, tm.RangeWaitEdges(), 1)
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-r)
	require.Equal(t, RangeLockStats{Waits: 3, Timeouts: 1, Canceled: 1}, tm.RangeLockStats())
	require.NoError(t, tm.Commit(c))
	require.Empty(t, tm.ranges.shard("app.t").buckets)
}

func TestRangeQueueXARespectsQueuedWriter(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b := begin(), begin()
	key := KeyRange{Low: 5, High: 5}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, false))
	w := enqueueRange(ctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	locks := []XAKeyRange{{Table: "app.t", Low: 3, High: 3}, {Table: "app.t", Low: 5, High: 5}}
	require.Error(t, tm.RecoverXAWithRanges(77, locks, true))
	require.Nil(t, tm.GetTransaction(77))
	require.Empty(t, tm.XARanges(77))
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-w)
	require.NoError(t, tm.Commit(b))
	require.NoError(t, tm.RecoverXAWithRanges(77, locks, true))
	require.NoError(t, tm.Rollback(tm.GetTransaction(77)))
}
