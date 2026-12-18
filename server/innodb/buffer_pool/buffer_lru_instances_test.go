package buffer_pool

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOptimizedLRUScanResistance(t *testing.T) {
	c := NewOptimizedLRUCache(4, .5, .5, 1000)
	add := func(no uint32) { require.NoError(t, c.Set(1, no, NewBufferBlock(NewBufferPage(1, no)))) }
	add(1)
	for range 3 {
		_, err := c.Get(1, 1)
		require.NoError(t, err)
	}
	for no := uint32(2); no <= 30; no++ {
		add(no)
	}
	require.True(t, c.Has(1, 1))
	require.EqualValues(t, 4, c.Len())
	for no := uint32(29); no <= 30; no++ {
		for range 3 {
			_, err := c.Get(1, no)
			require.NoError(t, err)
		}
	}
	_, err := c.GetOld(1, 1)
	require.NoError(t, err, "demotion must not discard a hot frame")
	add(30)
	require.EqualValues(t, 4, c.Len())
	require.Len(t, c.Snapshot(), 4)
}

func TestOptimizedLRUAutomaticEvictionRespectsPins(t *testing.T) {
	c := NewOptimizedLRUCache(2, .5, .5, 1000)
	for n := uint32(1); n <= 2; n++ {
		p := NewBufferPage(1, n)
		p.Pin()
		require.NoError(t, c.Set(1, n, NewBufferBlock(p)))
	}
	require.Error(t, c.Set(1, 3, NewBufferBlock(NewBufferPage(1, 3))))
	require.True(t, c.Has(1, 1) && c.Has(1, 2))
}

func TestOptimizedLRUShardCounters(t *testing.T) {
	c := NewShardedLRUCache(64, 4, .75, .25, 1000)
	var wg sync.WaitGroup
	for no := uint32(0); no < 16; no++ {
		c.SetYoung(1, no, NewBufferBlock(NewBufferPage(1, no)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				_, _ = c.Get(1, no)
				_, _ = c.Get(1, no+100)
				_ = c.LookupCount()
			}
		}()
	}
	wg.Wait()
	require.EqualValues(t, 3200, c.LookupCount())
	require.Equal(t, 0.5, c.HitRate())
	hot, cold := c.RegionHits()
	require.EqualValues(t, 1600, hot)
	require.Zero(t, cold)
	c.Purge()
	require.Zero(t, c.LookupCount())
	require.Zero(t, c.Len())
}

func BenchmarkOptimizedLRUParallelHits(b *testing.B) {
	const workingSet = 2048
	for _, instances := range []int{1, 8} {
		b.Run(fmt.Sprintf("instances=%d", instances), func(b *testing.B) {
			c := NewShardedLRUCache(4096, instances, .75, .25, 1000)
			for n := uint32(0); n < workingSet; n++ {
				c.SetYoung(1, n, NewBufferBlock(NewBufferPage(1, n)))
			}
			var workers atomic.Uint32
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				seed := workers.Add(1)
				for pb.Next() {
					seed = seed*1664525 + 1013904223
					if _, err := c.Get(1, seed>>21); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
