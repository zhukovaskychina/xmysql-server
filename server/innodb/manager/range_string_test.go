package manager

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func stringLockKey(tuple bool, n int) KeyRange {
	if tuple {
		s := fmt.Sprintf("%08d%08d", n/10, n%10)
		return KeyRange{Index: "PRIMARY", Start: s, End: s}
	}
	return KeyRange{Opaque: fmt.Sprintf("=tenant\x00user%08d", n)}
}

func BenchmarkStringRecordLocks(b *testing.B) {
	for _, tuple := range []bool{false, true} {
		b.Run(fmt.Sprintf("tuple=%t", tuple), func(b *testing.B) {
			var d rangeDirectory
			keys := make([]keyGuard, 4096)
			for i := range keys {
				keys[i] = keyGuard{"app.t", stringLockKey(tuple, i)}
			}
			b.ReportAllocs()
			for b.Loop() {
				for _, g := range keys {
					d.grant(d.bucket(g), 1, g, true)
				}
				d.release(1)
			}
		})
	}
}

func TestRangeQueueStringBitmap(t *testing.T) {
	for _, tuple := range []bool{false, true} {
		tm, begin := rangeQueueFixture(t)
		a, b := begin(), begin()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		for i := range 100 {
			if i != 12 {
				require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", stringLockKey(tuple, i), false))
			}
		}
		require.Equal(t, 10, len(tm.ranges.shard("app.t").held[a.ID]))
		require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", stringLockKey(tuple, 14), true))
		locks := tm.XARanges(a.ID)
		require.Len(t, locks, 99)
		require.NoError(t, tm.Commit(a))
		require.NoError(t, tm.RecoverXAWithRanges(777, locks, true))
		require.ElementsMatch(t, locks, tm.XARanges(777))
		require.NoError(t, tm.LockKeyRange(ctx, b.ID, "app.t", stringLockKey(tuple, 12), true))
		require.NoError(t, tm.LockKeyRange(ctx, b.ID, "app.t", stringLockKey(tuple, 15), false))
		w := enqueueRange(ctx, tm, b, stringLockKey(tuple, 14), false)
		awaitRangeEdge(t, tm, b, tm.GetTransaction(777))
		require.NoError(t, tm.Rollback(tm.GetTransaction(777)))
		require.NoError(t, <-w)
		cancel()
	}
}

func TestRangeQueueByteMaskOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(111))
	for _, tuple := range []bool{false, true} {
		var d rangeDirectory
		keys := make(map[KeyRange]bool)
		key := func(v string) KeyRange {
			if tuple {
				return KeyRange{Index: "PRIMARY", Start: v, End: v}
			}
			return KeyRange{Opaque: v}
		}
		for i := 0; i < 256; i++ {
			if i%5 == 0 {
				continue
			}
			for _, prefix := range []string{"=b", "=b\x00", "=b\x80", "=b\xff", "=北京"} {
				g := keyGuard{"app.t", key(prefix + string([]byte{byte(i)}))}
				x := i%3 == 0
				keys[g.span] = x
				d.grant(d.bucket(g), 1, g, x)
			}
		}
		random := func() string {
			v := []byte("=b")
			for n := rng.Intn(4); n > 0; n-- {
				v = append(v, byte(rng.Intn(256)))
			}
			return string(v)
		}
		for i := range 3000 {
			a, b := random(), random()
			if i%2 == 0 {
				b = a
			}
			q := key(min(a, b))
			q.End = max(a, b)
			if !tuple && a == b {
				q.End = ""
			}
			w := rangeWait{tx: 2, guard: keyGuard{"app.t", q}, x: i%3 == 0}
			want := false
			for k, x := range keys {
				if !x && !w.x {
					continue
				}
				v := k.Opaque
				if tuple {
					v = k.Start
				}
				if min(a, b) <= v && v <= max(a, b) {
					want = true
					break
				}
			}
			got := len(d.blockers(d.bucket(w.guard), &w, nil)) != 0
			if got != want {
				t.Fatalf("tuple=%t query=%+v got=%t want=%t", tuple, q, got, want)
			}
		}
		d.release(1)
	}
}
