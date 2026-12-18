package manager

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPointAdaptiveBudget(t *testing.T) {
	const ms = time.Millisecond
	now := time.Now()
	h := &pointHistory{}
	plan := func(depth int, syncTime time.Duration) pointBatch {
		b := pointBatch{start: now, window: 10 * ms, limit: 100, syncTime: syncTime}
		b.plan(h, depth)
		return b
	}
	cold := plan(24, ms)
	require.Equal(t, 8, cold.limit)
	require.Equal(t, 5*ms, cold.window)
	cold.observe(8, 1400*time.Microsecond, false)
	require.Equal(t, 200*time.Microsecond, h.step)
	fast := plan(24, ms)
	require.Greater(t, fast.limit, cold.limit)
	require.Less(t, fast.window, cold.window)
	shallow := plan(1, ms)
	require.Equal(t, 2, shallow.limit)
	require.Less(t, shallow.window, fast.window)
	expensive := plan(24, 4*ms)
	require.Greater(t, expensive.window, fast.window)
	require.LessOrEqual(t, expensive.window, 10*ms)
	fast.observe(1, 0, true)
	backedOff := plan(24, ms)
	require.Less(t, backedOff.limit, fast.limit)
	require.Less(t, backedOff.window, fast.window)
	// A slow handoff bounds the number of votes that can fit.
	h.step = 4 * ms
	slow := plan(24, ms)
	require.LessOrEqual(t, slow.limit, 3)
	require.GreaterOrEqual(t, slow.limit, 2)
	// Reconfiguration must take precedence over old feedback.
	small := pointBatch{start: now, window: ms, limit: 2, syncTime: time.Second}
	small.plan(h, 30)
	require.Equal(t, 2, small.limit)
	require.LessOrEqual(t, small.window, ms)
}

func TestPointAdaptiveWaitDeadline(t *testing.T) {
	now := time.Now()
	b := pointBatch{start: now, window: time.Second, limit: 8, syncTime: 5 * time.Millisecond}
	b.plan(&pointHistory{}, 8)
	until := now.Add(90 * time.Millisecond)
	ctx, cancel := context.WithDeadline(context.Background(), until)
	defer cancel()
	q := []*rangeWait{{ctx: context.Background()}, {ctx: ctx}}
	b.protectWaiter(q)
	require.True(t, b.trimmed)
	require.Equal(t, until.Add(-b.syncTime), b.deadline)
	// Even if the waiter leaves, later offers cannot renew the budget.
	q[1].ctx = context.Background()
	b.protectWaiter(q)
	require.Equal(t, until.Add(-b.syncTime), b.deadline)
	require.False(t, b.canOffer(until, true))
}

func TestPointAdaptiveMultipleTimeouts(t *testing.T) {
	h := &pointHistory{}
	for range 6 {
		b := pointBatch{start: time.Now(), window: time.Millisecond, limit: 100, syncTime: time.Millisecond}
		b.plan(h, 80)
		require.Positive(t, b.window)
		require.LessOrEqual(t, b.window, time.Millisecond)
		require.GreaterOrEqual(t, b.limit, 2)
		b.observe(1, 0, true)
	}
	// A fast successful probe allows growth again.
	b := pointBatch{start: time.Now(), window: time.Millisecond, limit: 100, syncTime: time.Millisecond}
	b.plan(h, 80)
	require.Equal(t, 2, b.limit)
	b.observe(2, 10*time.Microsecond, false)
	next := pointBatch{start: time.Now(), window: time.Millisecond, limit: 100, syncTime: time.Millisecond}
	next.plan(h, 80)
	require.Greater(t, next.limit, 2)
	require.Greater(t, next.window, b.window)
}

func TestPointAdaptiveProbesAfterRepeatedMisses(t *testing.T) {
	h := &pointHistory{}
	plan := func() pointBatch {
		b := pointBatch{start: time.Now(), window: 10 * time.Millisecond, limit: 100}
		b.plan(h, 20)
		return b
	}
	for range 4 {
		b := plan()
		b.observe(1, 0, true)
	}
	// A burst of slow votes must not pin the row to the minimum forever.
	probe := plan()
	require.Equal(t, 2, probe.limit)
	require.Equal(t, 10*time.Millisecond, probe.window)
	probe.observe(2, 500*time.Microsecond, false)
	require.Less(t, plan().window, probe.window)
}

func TestPointAdaptiveShortBudget(t *testing.T) {
	now := time.Now()
	b := pointBatch{start: now, window: 10 * time.Millisecond, limit: 10, syncTime: time.Millisecond}
	b.plan(&pointHistory{step: time.Millisecond}, 6)
	require.True(t, b.canOffer(now, true))
	require.False(t, b.canOffer(b.deadline.Add(-time.Microsecond), false))
	// Reserve the observed sync even when it exceeds the collection cap.
	b = pointBatch{start: now, window: 10 * time.Millisecond, limit: 10, syncTime: 30 * time.Millisecond}
	b.plan(&pointHistory{}, 6)
	ctx, cancel := context.WithDeadline(context.Background(), now.Add(25*time.Millisecond))
	defer cancel()
	b.protectWaiter([]*rangeWait{{ctx: context.Background()}, {ctx: ctx}})
	require.False(t, b.canOffer(now, true))
}

func TestPointAdaptiveUrgentLockFallback(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, _ := routingFixture(t, 1)
	owner, first, second := begin(), begin(), begin()
	k := KeyRange{Opaque: "=k0000"}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx = WithPointCommit(ctx, "app.t", k, "k0000", func() bool { return true })
	require.NoError(t, tm.LockKeyRange(ctx, owner.ID, "app.t", k, true))
	require.NoError(t, tm.ReplaceClustered(ctx, owner, "app.t", a, "k0000", []byte("committed"), nil))
	wait := WithPointPreparation(ctx, func() {})
	one := enqueueRange(wait, tm, first, k, true)
	awaitRangeEdge(t, tm, first, owner)
	two := enqueueRange(wait, tm, second, k, true)
	awaitRangeEdge(t, tm, second, first)
	// Inject a cost estimate, without sleeping or slowing the real WAL.
	// Even one sync would consume all of the second writer's lock budget.
	tm.redoManager.pipeline.control.avgNS.Store(int64(12 * time.Second))
	require.NoError(t, tm.Commit(owner))
	require.NoError(t, <-one)
	require.Nil(t, first.parent)
	require.EqualValues(t, 1, tm.HotPipelineStats().PointDeadlineTrims)
	require.Zero(t, tm.HotPipelineStats().PointCollect.Count)
	require.NoError(t, tm.Rollback(first))
	require.NoError(t, <-two)
	require.NoError(t, tm.Rollback(second))
	require.Zero(t, tm.RangeLockStats().Timeouts)
	require.Zero(t, tm.RangeLockStats().Pending)
	got, err := a.currentImage(ctx, []byte("k0000"))
	require.NoError(t, err)
	require.Equal(t, "committed", string(got))
}
