package buffer_pool

import (
	"container/list"
	"errors"
	"sync"
	"time"
)

// OptimizedLRUCache routes each address to one independent two-list cache.
// A frame has exactly one directory entry throughout promotion and demotion.
type OptimizedLRUCache struct {
	shards   []lruInstance
	oldDelay time.Duration
}

type lruCounts struct {
	hitCount, missCount, madeYoung, notMadeYoung, youngHits, oldHits uint64
}

type lruInstance struct {
	counts             lruCounts
	mu                 sync.RWMutex
	capacity, hotLimit int
	items              map[uint64]*list.Element
	young, old         list.List
	evicted            EvictedFunc
}

type lruFrame struct {
	key      uint64
	block    *BufferBlock
	young    bool
	first    time.Time
	last     uint64
	accesses uint32
}

func NewOptimizedLRUCache(size int, young, old float64, delay int) *OptimizedLRUCache {
	return NewShardedLRUCache(size, 1, young, old, delay)
}

func NewShardedLRUCache(size, count int, young, old float64, delay int) *OptimizedLRUCache {
	size = max(size, 1)
	count = max(1, min(size, count, 64))
	if young <= 0 || old <= 0 {
		young, old = .75, .25
	}
	c := &OptimizedLRUCache{shards: make([]lruInstance, count), oldDelay: time.Duration(delay) * time.Millisecond}
	for i := range c.shards {
		s := &c.shards[i]
		s.capacity = size / count
		if i < size%count {
			s.capacity++
		}
		s.hotLimit = max(1, min(s.capacity-1, int(float64(s.capacity)*young/(young+old))))
		s.items = make(map[uint64]*list.Element)
	}
	return c
}

func (c *OptimizedLRUCache) Instances() int { return len(c.shards) }

func (c *OptimizedLRUCache) shard(key uint64) *lruInstance {
	// Mix the space and high page bits without grouping adjacent leaves.
	x := uint32(key) ^ uint32(key>>32)*0x9e3779b9
	x ^= x >> 16
	return &c.shards[x%uint32(len(c.shards))]
}

// The eviction hook runs before another lookup can miss the removed page.
// Hooks must not wait for I/O or reenter the cache.
func (c *OptimizedLRUCache) SetEvictedFunc(fn EvictedFunc) {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		s.evicted = fn
		s.mu.Unlock()
	}
}

func (s *lruInstance) queue(young bool) *list.List {
	if young {
		return &s.young
	}
	return &s.old
}

func (s *lruInstance) move(e *list.Element, young bool) {
	f := e.Value.(*lruFrame)
	if f.young == young {
		s.queue(young).MoveToFront(e)
		return
	}
	s.queue(f.young).Remove(e)
	f.young = young
	s.items[f.key] = s.queue(young).PushFront(f)
	if s.young.Len() > s.hotLimit {
		tail := s.young.Back()
		cold := tail.Value.(*lruFrame)
		s.young.Remove(tail)
		cold.young = false
		s.items[cold.key] = s.old.PushFront(cold)
	}
}

func (c *OptimizedLRUCache) Get(space, no uint32) (*BufferBlock, error) {
	return c.lookup(c.generateKey(space, no), nil)
}
func (c *OptimizedLRUCache) GetYoung(space, no uint32) (*BufferBlock, error) {
	young := true
	return c.lookup(c.generateKey(space, no), &young)
}
func (c *OptimizedLRUCache) GetOld(space, no uint32) (*BufferBlock, error) {
	young := false
	return c.lookup(c.generateKey(space, no), &young)
}
func (c *OptimizedLRUCache) lookup(key uint64, region *bool) (*BufferBlock, error) {
	s := c.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.items[key]
	if e == nil || region != nil && e.Value.(*lruFrame).young != *region {
		if region == nil {
			s.counts.missCount++
		}
		return nil, KeyNotFoundError
	}
	f := e.Value.(*lruFrame)
	now := time.Now()
	f.last = uint64(now.Unix())
	f.accesses++
	promote := false
	if region == nil {
		s.counts.hitCount++
		if f.young {
			s.counts.youngHits++
		} else {
			s.counts.oldHits++
			// Preserve the existing fast path for bursts of repeated point lookups.
			promote = f.accesses > 3 || now.Sub(f.first) >= c.oldDelay
			if promote {
				s.counts.madeYoung++
			} else {
				s.counts.notMadeYoung++
			}
		}
	}
	s.move(e, f.young || promote)
	return f.block, nil
}

// Keep writes local to each LRU latch. Diagnostics sum the per-instance
// counters without holding two latches at once.
func (c *OptimizedLRUCache) counters() lruCounts {
	var total lruCounts
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		n := s.counts
		s.mu.RUnlock()
		total.hitCount += n.hitCount
		total.missCount += n.missCount
		total.youngHits += n.youngHits
		total.oldHits += n.oldHits
		total.madeYoung += n.madeYoung
		total.notMadeYoung += n.notMadeYoung
	}
	return total
}

func (c *OptimizedLRUCache) RegionHits() (uint64, uint64) {
	n := c.counters()
	return n.youngHits, n.oldHits
}

func (c *OptimizedLRUCache) Set(space, no uint32, b *BufferBlock) error {
	return c.put(c.generateKey(space, no), b, nil)
}
func (c *OptimizedLRUCache) SetOld(space, no uint32, b *BufferBlock) {
	young := false
	_ = c.put(c.generateKey(space, no), b, &young)
}
func (c *OptimizedLRUCache) SetYoung(space, no uint32, b *BufferBlock) {
	young := true
	_ = c.put(c.generateKey(space, no), b, &young)
}

var ErrAllFramesPinned = errors.New("all buffer frames in instance pinned")

func (c *OptimizedLRUCache) put(key uint64, b *BufferBlock, region *bool) error {
	if b == nil || b.BufferPage == nil {
		return errors.New("missing buffer page")
	}
	s := c.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.items[key]; e != nil {
		f := e.Value.(*lruFrame)
		f.block = b
		f.last = uint64(time.Now().Unix())
		young := f.young
		if region != nil {
			young = *region
		}
		s.move(e, young)
		return nil
	}
	if len(s.items) >= s.capacity && s.evict() == nil {
		return ErrAllFramesPinned
	}
	now := time.Now()
	f := &lruFrame{key: key, block: b, first: now, last: uint64(now.Unix()), accesses: 1}
	e := s.old.PushFront(f)
	s.items[key] = e
	if region != nil && *region {
		s.move(e, true)
	}
	return nil
}

func (s *lruInstance) evict() *BufferPage {
	for _, q := range []*list.List{&s.old, &s.young} {
		for e := q.Back(); e != nil; e = e.Prev() {
			f := e.Value.(*lruFrame)
			if f.block.BufferPage.IsPinned() {
				continue
			}
			q.Remove(e)
			delete(s.items, f.key)
			if s.evicted != nil {
				s.evicted(f.key, f.block)
			}
			return f.block.BufferPage
		}
	}
	return nil
}

func (c *OptimizedLRUCache) Evict() *BufferPage {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		p := s.evict()
		s.mu.Unlock()
		if p != nil {
			return p
		}
	}
	return nil
}

func (c *OptimizedLRUCache) Remove(space, no uint32) bool {
	key := c.generateKey(space, no)
	s := c.shard(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.items[key]
	if e == nil {
		return false
	}
	s.queue(e.Value.(*lruFrame).young).Remove(e)
	delete(s.items, key)
	return true
}
func (c *OptimizedLRUCache) Has(space, no uint32) bool {
	key := c.generateKey(space, no)
	s := c.shard(key)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.items[key] != nil
}
func (c *OptimizedLRUCache) Len() uint32 {
	var n uint32
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		n += uint32(len(s.items))
		s.mu.RUnlock()
	}
	return n
}
func (c *OptimizedLRUCache) Purge() {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		clear(s.items)
		s.old.Init()
		s.counts.hitCount, s.counts.missCount = 0, 0
		s.young.Init()
		s.mu.Unlock()
	}

}

// generateKey 生成缓存键
func (c *OptimizedLRUCache) generateKey(spaceId uint32, pageNo uint32) uint64 {
	return makeLRUPageKey(spaceId, pageNo)
}

// PageSnapshot is a stable, read-only view of one page currently held by the
// optimized LRU.  It deliberately contains only diagnostic state so callers
// such as INFORMATION_SCHEMA cannot mutate cache-owned pages while reporting
// buffer-pool contents.
type PageSnapshot struct {
	SpaceID        uint32
	PageNo         uint32
	Page           *BufferPage
	FirstVisitTime uint64
	LastVisitTime  uint64
	AccessCount    uint32
	IsOld          bool
	LRUPosition    int
}

// 统计相关方法
func (c *OptimizedLRUCache) HitCount() uint64 {
	return c.counters().hitCount
}

func (c *OptimizedLRUCache) MissCount() uint64 {
	return c.counters().missCount
}

func (c *OptimizedLRUCache) LookupCount() uint64 {
	n := c.counters()
	return n.hitCount + n.missCount
}

func (c *OptimizedLRUCache) HitRate() float64 {
	n := c.counters()
	hc, mc := n.hitCount, n.missCount
	total := hc + mc
	if total == 0 {
		return 0.0
	}
	return float64(hc) / float64(total)
}

// YoungPromotionStats returns cumulative old-list page accesses that were
// promoted to the young list and accesses that remained in the old list.
func (c *OptimizedLRUCache) YoungPromotionStats() (madeYoung, notMadeYoung uint64) {
	n := c.counters()
	return n.madeYoung, n.notMadeYoung
}

func (c *OptimizedLRUCache) Range(fn func(*BufferPage) bool) {
	for _, p := range c.Snapshot() {
		if !fn(p.Page) {
			return
		}
	}
}

func (c *OptimizedLRUCache) Snapshot() []PageSnapshot {
	if c == nil {
		return nil
	}
	pages := make([]PageSnapshot, 0, c.Len())
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		for _, q := range []*list.List{&s.young, &s.old} {
			for e := q.Front(); e != nil; e = e.Next() {
				f := e.Value.(*lruFrame)
				pages = append(pages, PageSnapshot{SpaceID: uint32(f.key >> 32), PageNo: uint32(f.key), Page: f.block.BufferPage, FirstVisitTime: uint64(f.first.Unix()), LastVisitTime: f.last, AccessCount: f.accesses, IsOld: !f.young, LRUPosition: len(pages)})
			}
		}
		s.mu.RUnlock()
	}
	return pages
}
