package manager

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHotReservedPoint(t *testing.T) {
	for _, fail := range []bool{false, true} {
		tm, begin := rangeQueueFixture(t)
		a, b, c := begin(), begin(), begin()
		key := KeyRange{Low: 7, High: 7}
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, true))
		prepared := make(chan struct{})
		one := enqueueRange(WithPointPreparation(ctx, func() { close(prepared) }), tm, b, key, true)
		awaitRangeEdge(t, tm, b, a)
		two := enqueueRange(ctx, tm, c, key, true)
		awaitRangeEdge(t, tm, c, b)
		release := make(chan struct{})
		boom := errors.New("injected sync failure")
		tm.redoManager.pipeline.syncFile = func() error {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			if fail {
				return boom
			}
			return tm.redoManager.logFile.Sync()
		}
		done := make(chan error, 1)
		go func() { done <- tm.Commit(a) }()
		select {
		case <-prepared:
		case <-ctx.Done():
			t.Fatal("no overlap")
		}
		require.ErrorIs(t, tm.Commit(b), ErrInvalidTrxState)
		select {
		case <-one:
			t.Fatal("grant before sync")
		default:
		}
		close(release)
		if fail {
			require.ErrorIs(t, <-done, boom)
			require.ErrorIs(t, <-one, boom)
			select {
			case <-two:
				t.Fatal("lost original lock")
			default:
			}
			require.NoError(t, tm.Rollback(b))
			require.NoError(t, tm.Rollback(a))
		} else {
			require.NoError(t, <-done)
			require.NoError(t, <-one)
			require.Equal(t, a.ID, b.prior.tx)
			require.NoError(t, tm.Commit(b))
		}
		require.NoError(t, <-two)
		require.NoError(t, tm.Rollback(c))
		stats := tm.HotPipelineStats()
		require.EqualValues(t, 1, stats.EarlyHandoffs)
		require.Positive(t, stats.Commit.Count)
		require.Positive(t, stats.LockWait.Count)
		require.Positive(t, stats.LockHold.Count)
		if fail {
			tm.redoManager.mu.Lock()
			tm.redoManager.writeFailure = nil
			tm.redoManager.mu.Unlock()
		}
	}
}
func TestHotReservedCancelRestoresOwner(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b, c := begin(), begin(), begin()
	key := KeyRange{Opaque: "=account"}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", key, true))
	waiting, stop := context.WithCancel(ctx)
	defer stop()
	started := make(chan struct{})
	one := enqueueRange(WithPointPreparation(waiting, func() { close(started) }), tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	two := enqueueRange(ctx, tm, c, key, true)
	awaitRangeEdge(t, tm, c, b)
	release := make(chan struct{})
	tm.redoManager.pipeline.syncFile = func() error {
		select {
		case <-release:
			return tm.redoManager.logFile.Sync()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan error, 1)
	go func() { done <- tm.Commit(a) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("no reservation")
	}
	stop()
	require.ErrorIs(t, <-one, context.Canceled)
	awaitRangeEdge(t, tm, c, a)
	require.NoError(t, tm.Rollback(b))
	close(release)
	require.NoError(t, <-done)
	require.NoError(t, <-two)
	require.NoError(t, tm.Rollback(c))
	require.EqualValues(t, 1, tm.RangeLockStats().Canceled)
}

func TestCommitOldWaiterPriority(t *testing.T) {
	old := &commitTicket{queued: time.Now().Add(-time.Second)}
	newer := &commitTicket{followers: 100, queued: time.Now()}
	g := jointCommit{pending: []*commitTicket{old, newer}}
	require.Same(t, old, g.take(1)[0])
}
