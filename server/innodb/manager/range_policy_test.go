package manager

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRangeQueueBitmap(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b := begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	for k := int64(-2048); k < 2048; k++ {
		if k == 12 {
			continue
		}
		require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", KeyRange{Low: k, High: k}, false))
	}
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", KeyRange{Low: 10, High: 10}, true))
	require.Len(t, tm.ranges.shard("app.t").held[a.ID], 64)
	require.NoError(t, tm.LockKeyRange(ctx, b.ID, "app.t", KeyRange{Low: 12, High: 12}, true))
	require.NoError(t, tm.LockKeyRange(ctx, b.ID, "app.t", KeyRange{Low: 11, High: 11}, false))
	locks := tm.XARanges(a.ID)
	require.Len(t, locks, 4095)
	w := enqueueRange(ctx, tm, b, KeyRange{Low: 9, High: 11}, false)
	awaitRangeEdge(t, tm, b, a)
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-w)
	require.NoError(t, tm.Rollback(b))
	require.NoError(t, tm.RecoverXAWithRanges(777, locks, true))
	recovered := tm.XARanges(777)
	require.Len(t, recovered, len(locks))
	for _, l := range recovered {
		require.NotEqualValues(t, 12, l.Low)
		require.Equal(t, l.Low == 10, l.Exclusive)
	}
	require.NoError(t, tm.Rollback(tm.GetTransaction(777)))
}

func TestRangeQueueCheaperVictim(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b := begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	p, q := KeyRange{Low: 1, High: 1}, KeyRange{Low: 2, High: 2}
	tm.UpdateTransactionUndoLogSize(b.ID, 50000)
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", p, true))
	require.NoError(t, tm.LockKeyRange(ctx, b.ID, "app.t", q, true))
	first := enqueueRange(ctx, tm, a, q, true)
	awaitRangeEdge(t, tm, a, b)
	second := enqueueRange(ctx, tm, b, p, true)
	select {
	case err := <-first:
		require.ErrorIs(t, err, ErrDeadlockDetected)
	case err := <-second:
		t.Fatalf("expensive transaction lost: %v", err)
	}
	require.ErrorIs(t, tm.Commit(a), ErrInvalidTrxState)
	require.NoError(t, tm.Rollback(a))
	require.NoError(t, <-second)
	require.NoError(t, tm.Commit(b))
	require.EqualValues(t, 1, tm.RangeLockStats().Deadlocks)
}

func BenchmarkRangePolicyDense(b *testing.B) {
	for _, size := range []int{1, 4096} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			var d rangeDirectory
			b.ReportAllocs()
			for b.Loop() {
				for k := int64(0); k < int64(size); k++ {
					g := keyGuard{"app.t", KeyRange{Low: k, High: k}}
					d.grant(d.bucket(g), 1, g, true)
				}
				d.release(1)
			}
		})
	}
}

func TestRangeQueueHotHandoff(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	const n = 64
	key := KeyRange{Low: 123, High: 123}
	holder := begin()
	require.NoError(t, tm.LockKeyRange(ctx, holder.ID, "app.t", key, true))
	var waiters []*Transaction
	var results []<-chan error
	prev := holder
	for i := 0; i < n; i++ {
		tx := begin()
		waiters = append(waiters, tx)
		results = append(results, enqueueRange(ctx, tm, tx, key, true))
		awaitRangeEdge(t, tm, tx, prev)
		prev = tx
	}
	require.Len(t, tm.RangeWaitEdges(), n)
	// Holders must be able to finish the DML that caused the wait.
	mutation := key
	mutation.Mutation = true
	require.NoError(t, tm.LockKeyRange(ctx, holder.ID, "app.t", mutation, true))
	for i, tx := range waiters {
		require.NoError(t, tm.Commit(holder))
		require.NoError(t, <-results[i])
		holder = tx
	}
	require.NoError(t, tm.Commit(holder))
	require.Empty(t, tm.RangeWaitEdges())
}

func TestRangeQueueHotCancelMiddle(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := KeyRange{Low: 5, High: 5}
	a, b, c, d := begin(), begin(), begin(), begin()
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, true))
	x := enqueueRange(ctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	y := enqueueRange(ctx, tm, c, key, true)
	awaitRangeEdge(t, tm, c, b)
	z := enqueueRange(ctx, tm, d, key, true)
	awaitRangeEdge(t, tm, d, c)
	require.NoError(t, tm.Rollback(c))
	require.ErrorIs(t, <-y, ErrInvalidTrxState)
	awaitRangeEdge(t, tm, d, b)
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-x)
	require.NoError(t, tm.Commit(b))
	require.NoError(t, <-z)
}

func TestRangeQueueGapSplitMerge(t *testing.T) {
	a, idx := routingFixture(t, 0)
	tm, begin := rangeQueueFixture(t)
	holder, writer := begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	insert := func(k int) { require.NoError(t, a.Insert(ctx, fmt.Sprintf("%04d", k), bytes.Repeat([]byte{1}, 3000))) }
	for _, k := range []int{2, 10, 30} {
		insert(k)
	}
	gap := KeyRange{Low: 3, High: 9, Mode: LOCK_MODE_GAP}
	require.NoError(t, tm.LockKeyRange(ctx, holder.ID, "app.t", gap, true))
	point := KeyRange{Low: 30, High: 30}
	require.NoError(t, tm.LockKeyRange(ctx, holder.ID, "app.t", point, true))
	check := func(k int64, mode LockMode) {
		t.Helper()
		r := KeyRange{Low: k, High: k, Mode: mode, Mutation: true}
		tx := begin()
		w := enqueueRange(ctx, tm, tx, r, true)
		awaitRangeEdge(t, tm, tx, holder)
		require.NoError(t, tm.Rollback(tx))
		require.ErrorIs(t, <-w, ErrInvalidTrxState)
	}
	for i := 31; i <= 80; i++ {
		insert(i)
	}
	root, err := idx.GetPage(ctx, idx.GetRootPageNo())
	require.NoError(t, err)
	require.Positive(t, root.Level)
	check(8, LOCK_MODE_INSERT_INTENTION)
	check(30, LOCK_MODE_RECORD)
	for i := 31; i <= 80; i++ {
		require.NoError(t, a.Delete(ctx, fmt.Sprintf("%04d", i)))
	}
	require.NoError(t, a.CheckConsistency(ctx))
	root, err = idx.GetPage(ctx, idx.GetRootPageNo())
	require.NoError(t, err)
	require.Zero(t, root.Level)
	check(8, LOCK_MODE_INSERT_INTENTION)
	check(30, LOCK_MODE_RECORD)
	key := []byte("0010")
	require.NoError(t, a.Delete(WithDeleteOwner(ctx, 99), key))
	plan := &PurgeGap{Manager: tm, Table: "app.t", Decode: func(k []byte) (string, error) { return string(k), nil },
		Interval: func(_ string, _ int, n IndexNeighbors) KeyRange {
			lo, _ := strconv.ParseInt(n.Before, 10, 64)
			hi, _ := strconv.ParseInt(n.After, 10, 64)
			return KeyRange{Low: lo + 1, High: hi - 1, Mode: LOCK_MODE_GAP}
		}}
	ok, err := a.PurgeMarkedWithGap(ctx, key, 98, plan)
	require.NoError(t, err)
	require.False(t, ok)
	require.Len(t, tm.XARanges(holder.ID), 2)
	ok, err = a.PurgeMarkedWithGap(ctx, key, 99, plan)
	require.NoError(t, err)
	require.True(t, ok)
	check(29, LOCK_MODE_INSERT_INTENTION)
	require.NoError(t, tm.LockKeyRange(ctx, writer.ID, "app.t", KeyRange{Low: 31, High: 31, Mutation: true, Mode: LOCK_MODE_INSERT_INTENTION}, true))
	require.NoError(t, tm.Commit(holder))
	require.Zero(t, tm.ranges.shard("app.t").gaps.Load())
}

func TestRangeQueueMixedAfterHot(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, b, c, reader := begin(), begin(), begin(), begin()
	key := KeyRange{Low: 18, High: 18}
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, true))
	x := enqueueRange(ctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	y := enqueueRange(ctx, tm, c, key, true)
	awaitRangeEdge(t, tm, c, b)
	r := enqueueRange(ctx, tm, reader, key, false)
	awaitRangeEdge(t, tm, reader, c)
	mutation := key
	mutation.Mutation = true
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", mutation, true))
	require.NoError(t, tm.Commit(a))
	require.NoError(t, <-x)
	require.Equal(t, 2, tm.RangeLockStats().Pending)
	require.NoError(t, tm.Commit(b))
	require.NoError(t, <-y)
	require.Equal(t, 1, tm.RangeLockStats().Pending)
	require.NoError(t, tm.Commit(c))
	require.NoError(t, <-r)
	require.NoError(t, tm.Commit(reader))
}

func TestRangeQueuePreparedGapDeferred(t *testing.T) {
	tm, _ := rangeQueueFixture(t)
	locks := []XAKeyRange{{Table: "app.t", Low: 3, High: 9, Mode: LOCK_MODE_GAP, Exclusive: true}}
	require.NoError(t, tm.RecoverXAWithRanges(77, locks, true))
	merge := func() error {
		tm.mu.Lock()
		defer tm.mu.Unlock()
		return tm.inheritGap(rangeScope{table: "app.t"}, KeyRange{Low: 3, High: 29, Mode: LOCK_MODE_GAP})
	}
	require.ErrorIs(t, merge(), errGapPurgeBusy)
	saved := tm.XARanges(77)
	require.Len(t, saved, 1)
	require.EqualValues(t, 9, saved[0].High)
	require.NoError(t, tm.Rollback(tm.GetTransaction(77)))
	require.NoError(t, merge())
}
