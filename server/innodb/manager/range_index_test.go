package manager

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Keep the granted set constant. Look up holes inside the key space, not
// only keys beyond the upper bound. No disk I/O, SQL execution or enqueue.
func BenchmarkRangeLookup(b *testing.B) {
	for _, size := range []int{8, 256, 4096} {
		for _, owners := range []int{1, size} {
			b.Run(fmt.Sprintf("locks=%d/owners=%d", size, owners), func(b *testing.B) {
				var d rangeDirectory
				for i := range size {
					k := int64(i * 4)
					g := keyGuard{"app.t", KeyRange{Low: k, High: k + 1}}
					d.grant(d.bucket(g), int64(i%owners+1), g, true)
				}
				w := rangeWait{tx: -1, guard: keyGuard{table: "app.t"}, x: true}
				bucket := d.bucket(w.guard)
				b.ReportAllocs()
				for i := 0; b.Loop(); i++ {
					k := int64(4*(i%size) + 2)
					w.guard.span.Low, w.guard.span.High = k, k+1
					if len(d.blockers(bucket, &w, nil)) != 0 {
						b.Fatal("unexpected conflict")
					}
				}
			})
		}
	}
}

func BenchmarkRangeGrantRelease(b *testing.B) {
	var d rangeDirectory
	g := keyGuard{"app.t", KeyRange{Low: 4, High: 4}}
	b.ReportAllocs()
	for b.Loop() {
		d.grant(d.bucket(g), 1, g, true)
		d.release(1)
	}
}

func TestRangeQueueIndexMatchesScan(t *testing.T) {
	// Feed arbitrary grants to exercise overlap, upgrades and removal even
	// when many intervals for one transaction have the same left endpoint.
	rng := rand.New(rand.NewSource(442))
	var d rangeDirectory
	type lock struct {
		g  keyGuard
		tx int64
	}
	held := map[lock]bool{}
	makeKey := func() keyGuard {
		span := KeyRange{Mode: LockMode(rng.Intn(4)), Mutation: rng.Intn(2) == 0}
		lo := rng.Intn(128)
		hi := lo + rng.Intn(8)
		switch rng.Intn(5) {
		case 0:
			span.Opaque = fmt.Sprintf("=%d", lo)
		case 1, 2:
			span.Index = "ix"
			span.Start, span.End = string([]byte{0, byte(lo)}), string([]byte{0, byte(hi)})
		default:
			span.Low, span.High = int64(lo-64), int64(hi-64)
		}
		return keyGuard{table: fmt.Sprintf("t%d", rng.Intn(2)), span: span}
	}
	for i := range 3000 {
		tx := int64(rng.Intn(40) + 1)
		if i%17 == 0 {
			d.release(tx)
			for l := range held {
				if l.tx == tx {
					delete(held, l)
				}
			}
		}
		g := makeKey()
		x := rng.Intn(2) == 0
		d.grant(d.bucket(g), tx, g, x)
		held[lock{g, tx}] = x || held[lock{g, tx}]
		if i%7 == 0 {
			d.grant(d.bucket(g), tx, g, true)
			held[lock{g, tx}] = true
		}
		w := rangeWait{tx: int64(rng.Intn(40) + 1), guard: makeKey(), x: rng.Intn(2) == 0}
		want := map[int64]bool{}
		for l, exclusive := range held {
			if l.tx != w.tx && (exclusive || w.x) && l.g.table == w.guard.table && l.g.span.overlaps(w.guard.span) {
				want[l.tx] = true
			}
		}
		got := map[int64]bool{}
		if b := d.shard(w.guard.table).buckets[w.guard.scope()]; b != nil {
			for _, edge := range d.blockers(b, &w, nil) {
				id := int64(edge.BlockingTxID)
				if got[id] {
					t.Fatalf("duplicate owner %d", id)
				}
				got[id] = true
			}
		}
		require.Equal(t, want, got, "step %d, request %+v", i, w.guard)
	}
	for tx := int64(1); tx <= 40; tx++ {
		d.release(tx)
	}
	for i := range d.shards {
		require.Empty(t, d.shards[i].buckets)
		require.Empty(t, d.shards[i].held)
	}
}

func TestRangeQueueIndexOrderedDeletes(t *testing.T) {
	var d rangeDirectory
	for i := int64(1); i <= 2048; i++ {
		g := keyGuard{"t", KeyRange{Low: i, High: i}}
		d.grant(d.bucket(g), i, g, true)
	}
	full := keyGuard{"t", KeyRange{Low: math.MinInt64, High: math.MaxInt64}}
	d.grant(d.bucket(full), -1, full, true)
	b := d.bucket(full)
	require.LessOrEqual(t, int(b.ordered.height), 16)
	for i := int64(2048); i > 0; i-- {
		d.release(i)
		w := rangeWait{guard: keyGuard{"t", KeyRange{Low: i, High: i}}}
		edges := d.blockers(b, &w, nil)
		require.Len(t, edges, 1)
		require.Equal(t, int64(-1), int64(edges[0].BlockingTxID))
	}
	d.release(-1)
	for i := range d.shards {
		require.Empty(t, d.shards[i].buckets)
		require.Empty(t, d.shards[i].held)
	}
}

func TestRangeQueueShardIsolationAndCycle(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b, c := begin(), begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	left, right := "app.t", "app.u"
	for tm.ranges.shard(left) == tm.ranges.shard(right) {
		right += "x"
	}
	key := KeyRange{Low: 1, High: 1}
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, left, key, true))
	// Hold one shard while an unrelated grant completes on another.
	func() {
		busy := tm.ranges.shard(left)
		busy.mu.Lock()
		defer busy.mu.Unlock()
		done := make(chan error, 1)
		go func() { done <- tm.LockKeyRange(ctx, b.ID, right, key, true) }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("unrelated shard blocked")
		}
	}()
	w := enqueueRange(ctx, tm, b, key, true)
	awaitRangeEdge(t, tm, b, a)
	require.ErrorIs(t, tm.LockKeyRange(ctx, a.ID, right, key, true), ErrDeadlockDetected)
	require.NoError(t, tm.Rollback(a))
	require.NoError(t, <-w)
	require.Len(t, tm.XARanges(b.ID), 2)
	require.True(t, tm.HasTableRanges(right))
	require.NoError(t, tm.Commit(b))
	require.False(t, tm.HasTableRanges(left))
	require.False(t, tm.HasTableRanges(right))
	require.NoError(t, tm.LockKeyRange(ctx, c.ID, right, key, true))
}

func TestRangeQueueConcurrentTables(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	const n = 16
	errs := make(chan error, n)
	for i := range n {
		tx := begin()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 128 {
				table := fmt.Sprintf("app.t%d", (i+j)%n)
				k := KeyRange{Low: int64(i), High: int64(i), StatementID: uint64(j + 1)}
				if err := tm.LockKeyRange(ctx, tx.ID, table, k, true); err != nil {
					errs <- err
					return
				}
				if j%11 == 0 {
					tm.XARanges(tx.ID)
					tm.HasTableRanges(table)
				}
				tm.ReleaseScan(tx.ID, table, k)
			}
			errs <- tm.Rollback(tx)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Empty(t, tm.RangeWaitEdges())
}
