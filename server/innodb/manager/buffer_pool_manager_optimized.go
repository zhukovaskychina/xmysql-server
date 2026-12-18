package manager

import (
	"container/list"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/buffer_pool"
)

// dirtyShard owns a disjoint subset of both raw and WAL-backed dirty pages.
type dirtyShard struct {
	dirtyMutex    sync.RWMutex
	dirtyPageList map[uint64]*list.Element
	dirtyOrder    list.List
	treeDirty     map[uint64]loggedTreeFrame
}

// All state for a page lives in one shard. Multi-shard reads take
// latches in ascending order and never hold one across storage I/O.
func (bpm *OptimizedBufferPoolManager) shardFor(id uint64) *dirtyShard {
	return &bpm.dirty[(id^(id>>32))%uint64(len(bpm.dirty))]
}

func (bpm *OptimizedBufferPoolManager) lockDirtySnapshot() func() {
	for i := range bpm.dirty {
		bpm.dirty[i].dirtyMutex.RLock()
	}
	return func() {
		for i := len(bpm.dirty) - 1; i >= 0; i-- {
			bpm.dirty[i].dirtyMutex.RUnlock()
		}
	}
}

// OptimizedBufferPoolManager coordinates LRU instances and page cleaners.
type OptimizedBufferPoolManager struct {
	pageWriter    atomic.Pointer[StorageManager]
	flushLocks    [64]sync.Mutex
	loadLocks     [128]sync.Mutex
	resetMu       sync.RWMutex
	cleanerWake   chan struct{}
	io            cleanerIO
	cleanerMu     sync.Mutex // only serializes cleaner passes, never taken by writers
	controller    flushController
	cleanerSample atomic.Pointer[flushObservation]
	pageLog       atomic.Pointer[RedoLogManager]

	// 核心组件
	lruCache *buffer_pool.OptimizedLRUCache // 使用优化的LRU缓存
	config   *BufferPoolConfig              // 配置信息
	storage  basic.StorageProvider          // 存储提供者

	// 统计信息（使用原子操作）
	stats struct {
		hits                                                            uint64 // 缓存命中次数
		misses                                                          uint64 // 缓存未命中次数
		evictions                                                       uint64 // 页面驱逐次数
		flushes                                                         uint64 // 页面刷新次数
		pageReads                                                       uint64 // 页面读取次数
		pageWrites                                                      uint64 // 页面写入次数
		pageCreates                                                     uint64 // 页面创建次数
		pagesMadeYoung                                                  uint64 // pages promoted from old to young
		pagesNotMadeYoung                                               uint64 // old-list accesses not promoted
		readAhead                                                       uint64 // pages loaded by the background read-ahead workers
		readAheadEvicted                                                uint64 // prefetched pages evicted before a cache hit
		lruIOTotal                                                      uint64 // buffer-pool I/O operations handled by the LRU path
		lruIOCurrent                                                    uint64 // LRU I/O operations since the last statistics snapshot
		pendingLRUFlushes                                               uint64 // dirty pages queued after LRU eviction
		cleanerCycles, cleanerBudget, cleanerErrors, cleanerCheckpoints uint64
		dirtyAdmissions                                                 uint64
		dirtyPages                                                      uint64 // 脏页数量

		backgroundOps              uint64 // 后台操作次数
		treePublished, treeWritten uint64
	}

	// 后台线程控制
	stopChan    chan struct{}
	flushTicker *time.Ticker
	wg          sync.WaitGroup
	closeOnce   sync.Once
	closeErr    error
	closed      atomic.Bool
	lifecycleMu sync.RWMutex
	rateMu      sync.Mutex
	rateAt      time.Time
	lastRates   struct {
		pageReads               uint64
		pageWrites              uint64
		pageCreates             uint64
		pagesMadeYoung          uint64
		pagesNotMadeYoung       uint64
		readAhead               uint64
		readAheadEvicted        uint64
		pageReadsPerSec         float64
		pageWritesPerSec        float64
		pageCreatesPerSec       float64
		pagesMadeYoungPerSec    float64
		pagesNotMadeYoungPerSec float64
		readAheadPerSec         float64
		readAheadEvictPerSec    float64
	}

	dirty       []dirtyShard
	treeCount   atomic.Int64
	dirtyCursor atomic.Uint64
	admitMu     sync.Mutex

	// 预读队列
	prefetchQueue   chan PrefetchRequest
	prefetchWg      sync.WaitGroup
	prefetched      sync.Map
	prefetchPending sync.Map

	// Dirty pages evicted from the LRU are queued for a storage flush before
	// they are allowed to disappear from the durable dirty-page lifecycle.
	lruFlushQueue chan *buffer_pool.BufferPage
}

// PrefetchRequest 预读请求
type PrefetchRequest struct {
	SpaceID uint32
	PageNo  uint32
}

// NewOptimizedBufferPoolManager 创建优化的缓冲池管理器
func NewOptimizedBufferPoolManager(config *BufferPoolConfig) (*OptimizedBufferPoolManager, error) {
	// 验证配置
	if config == nil {
		return nil, fmt.Errorf("buffer pool config is required")
	}
	if config.StorageProvider == nil {
		return nil, fmt.Errorf("storage provider is required")
	}

	// 设置默认值
	if config.PoolSize == 0 {
		config.PoolSize = DEFAULT_BUFFER_POOL_SIZE
	}
	if config.PageSize == 0 {
		config.PageSize = PAGE_SIZE
	}
	if config.FlushInterval == 0 {
		config.FlushInterval = FLUSH_INTERVAL
	}
	if config.YoungListRatio == 0 {
		config.YoungListRatio = YOUNG_LIST_RATIO
	}
	if config.OldListRatio == 0 {
		config.OldListRatio = OLD_LIST_RATIO
	}
	if config.OldBlockTime == 0 {
		config.OldBlockTime = OLD_BLOCK_TIME
	}
	if config.PrefetchWorkers == 0 {
		config.PrefetchWorkers = 2 // 默认2个预读工作线程
	}
	if config.MaxQueueSize == 0 {
		config.MaxQueueSize = 1000 // 默认队列大小
	}

	// 创建优化的LRU缓存
	instances := config.Instances
	if instances == 0 {
		instances = max(1, min(8, config.PoolSize/256))
	}
	if instances > 64 || instances > config.PoolSize {
		return nil, fmt.Errorf("invalid buffer pool instance count %d", instances)
	}
	lruCache := buffer_pool.NewShardedLRUCache(int(config.PoolSize), int(instances),
		config.YoungListRatio,
		config.OldListRatio,
		config.OldBlockTime,
	)

	// 创建管理器
	bpm := &OptimizedBufferPoolManager{
		lruCache:      lruCache,
		config:        config,
		storage:       config.StorageProvider,
		stopChan:      make(chan struct{}),
		dirty:         make([]dirtyShard, instances),
		prefetchQueue: make(chan PrefetchRequest, config.MaxQueueSize),
		cleanerWake:   make(chan struct{}, 1),
		lruFlushQueue: make(chan *buffer_pool.BufferPage, config.MaxQueueSize),
	}

	for i := range bpm.dirty {
		bpm.dirty[i].treeDirty = make(map[uint64]loggedTreeFrame)
		bpm.dirty[i].dirtyPageList = make(map[uint64]*list.Element)
	}
	lruCache.SetEvictedFunc(func(key, value interface{}) {
		atomic.AddUint64(&bpm.stats.evictions, 1)
		pageID, ok := key.(uint64)
		if !ok {
			return
		}
		if _, wasPrefetched := bpm.prefetched.LoadAndDelete(pageID); wasPrefetched {
			atomic.AddUint64(&bpm.stats.readAheadEvicted, 1)
		}
		block := value.(*buffer_pool.BufferBlock)
		bpm.scheduleEviction(block.BufferPage)
	})

	// 启动后台线程
	bpm.startBackgroundThreads()

	return bpm, nil
}

func (bpm *OptimizedBufferPoolManager) loadLock(space, no uint32) *sync.Mutex {
	return &bpm.loadLocks[(space*31+no)%uint32(len(bpm.loadLocks))]
}

func (bpm *OptimizedBufferPoolManager) GetPage(space, no uint32) (*buffer_pool.BufferPage, error) {
	if block, err := bpm.lruCache.Get(space, no); err == nil {
		bpm.prefetched.Delete(makePageID(space, no))
		atomic.AddUint64(&bpm.stats.hits, 1)
		return block.BufferPage, nil
	}
	return bpm.fetch(space, no, false, false)
}

// Misses, dirty registration and speculative reads share an address latch.
// An evicted dirty frame remains authoritative until its write completes.
func (bpm *OptimizedBufferPoolManager) fetch(spaceID, pageNo uint32, prefetch, dirty bool) (*buffer_pool.BufferPage, error) {
	bpm.resetMu.RLock()
	defer bpm.resetMu.RUnlock()
	lock := bpm.loadLock(spaceID, pageNo)
	lock.Lock()
	defer lock.Unlock()
	id := makePageID(spaceID, pageNo)
	if prefetch && bpm.lruCache.Has(spaceID, pageNo) {
		return nil, nil
	}
	var page *buffer_pool.BufferPage
	if block, err := bpm.lruCache.Get(spaceID, pageNo); err == nil {
		page = block.BufferPage
		bpm.prefetched.Delete(id)
	} else {
		d := bpm.shardFor(id)
		d.dirtyMutex.RLock()
		if e := d.dirtyPageList[id]; e != nil {
			page = e.Value.(*buffer_pool.BufferPage)
		}
		d.dirtyMutex.RUnlock()
	}
	if page != nil {
		if !prefetch {
			atomic.AddUint64(&bpm.stats.hits, 1)
		}
	} else {
		if !prefetch {
			atomic.AddUint64(&bpm.stats.misses, 1)
		}
		var err error
		page, err = bpm.loadPageFromStorage(spaceID, pageNo, prefetch)
		if err != nil {
			return nil, err
		}
	}
	if dirty {
		if _, ok := bpm.pendingTree(spaceID, pageNo); ok {
			return nil, fmt.Errorf("logged tree page %d:%d requires an MTR", spaceID, pageNo)
		}
	}
	if dirty && !bpm.registerDirtyPage(page) {
		return nil, errDirtyBacklog
	}
	return page, nil
}

func (bpm *OptimizedBufferPoolManager) loadPageFromStorage(spaceID, pageNo uint32, prefetch bool) (*buffer_pool.BufferPage, error) {
	data, err := bpm.storage.ReadPage(spaceID, pageNo)
	if err != nil {
		atomic.AddUint64(&bpm.stats.pageReads, 1)
		return nil, fmt.Errorf("failed to read page from storage: %v", err)
	}

	// 创建BufferBlock
	bufferPage := buffer_pool.NewBufferPage(spaceID, pageNo)
	bufferPage.SetContent(data)
	if treeFormat(data) && pageField(data, 34) == spaceID && verifyImage(data, pageNo) == nil {
		bufferPage.SetLSN(imageLSN(data))
	}
	block := buffer_pool.NewBufferBlock(bufferPage)
	id := makePageID(spaceID, pageNo)
	if prefetch {
		bpm.prefetched.Store(id, struct{}{})
	}
	if err := bpm.lruCache.Set(spaceID, pageNo, block); err != nil {
		bpm.prefetched.Delete(id)
		return nil, fmt.Errorf("failed to add page to cache: %w", err)
	}
	if prefetch {
		atomic.AddUint64(&bpm.stats.readAhead, 1)
	}
	atomic.AddUint64(&bpm.stats.pageReads, 1)
	bpm.recordLRUIO()

	return bufferPage, nil
}

// AllocatePage 从存储分配新页面并放入缓冲池
func (bpm *OptimizedBufferPoolManager) AllocatePage(spaceID uint32) (*buffer_pool.BufferPage, error) {
	pageNo, err := bpm.storage.AllocatePage(spaceID)
	if err != nil {
		return nil, err
	}

	page := buffer_pool.NewBufferPage(spaceID, pageNo)
	lock := bpm.loadLock(spaceID, pageNo)
	lock.Lock()
	defer lock.Unlock()
	block := buffer_pool.NewBufferBlock(page)
	if err := bpm.lruCache.Set(spaceID, pageNo, block); err != nil {
		return nil, errors.Join(err, bpm.storage.FreePage(spaceID, pageNo))
	}

	atomic.AddUint64(&bpm.stats.pageCreates, 1)
	return page, nil
}

// FreePage 释放页面并从缓冲池移除
func (bpm *OptimizedBufferPoolManager) FreePage(spaceID, pageNo uint32) error {
	unlock, err := bpm.lockPageRelease(pageNo)
	if err != nil {
		return err
	}
	defer unlock()
	return bpm.freeCheckpointedPage(spaceID, pageNo)
}

// Lock stripes in ascending order, before the WAL gate, just as a RAW1
// writer does. The checkpoint and release must be one exclusive operation:
// a recycled address may no longer be referenced by a replayable image.
func (bpm *OptimizedBufferPoolManager) lockPageRelease(pages ...uint32) (func(), error) {
	unlockStripes := lockPageStripes(&bpm.flushLocks, pages)
	r := bpm.pageLog.Load()
	if r == nil {
		return unlockStripes, nil
	}
	w := r.pages
	w.gate.Lock()
	unlock := func() { w.gate.Unlock(); unlockStripes() }
	if r.closed.Load() {
		unlock()
		return nil, fmt.Errorf("cannot free page after WAL shutdown")
	}
	if err := w.checkpointLocked(); err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

// Caller holds lockPageRelease for this page.
func (bpm *OptimizedBufferPoolManager) freeCheckpointedPage(spaceID, pageNo uint32) error {
	load := bpm.loadLock(spaceID, pageNo)
	load.Lock()
	defer load.Unlock()
	if err := bpm.storage.FreePage(spaceID, pageNo); err != nil {
		return err
	}
	bpm.lruCache.Remove(spaceID, pageNo)
	id := makePageID(spaceID, pageNo)
	bpm.prefetched.Delete(id)
	d := bpm.shardFor(id)
	d.dirtyMutex.Lock()
	if e := d.dirtyPageList[id]; e != nil {
		e.Value.(*buffer_pool.BufferPage).SetDirty(false)
		bpm.removeDirtyLocked(id)
	}
	d.dirtyMutex.Unlock()
	return nil
}

func decrementAtomicIfPositive(value *uint64) {
	for {
		current := atomic.LoadUint64(value)
		if current == 0 {
			return
		}
		if atomic.CompareAndSwapUint64(value, current, current-1) {
			return
		}
	}
}

// ClearCache discards unlogged mutations on snapshot rollback. A committed
// MTR remains authoritative until its data page is written or WAL is rebound.
func (bpm *OptimizedBufferPoolManager) ClearCache() {
	if bpm == nil {
		return
	}
	bpm.resetMu.Lock()
	defer bpm.resetMu.Unlock()
	bpm.lruCache.Purge()
	bpm.prefetched.Clear()
	for i := range bpm.dirty {
		d := &bpm.dirty[i]
		d.dirtyMutex.Lock()
		for id, e := range d.dirtyPageList {
			if _, logged := d.treeDirty[id]; logged {
				continue
			}
			e.Value.(*buffer_pool.BufferPage).SetDirty(false)
			bpm.removeDirtyLocked(id)
		}
		d.dirtyMutex.Unlock()
	}
}

func (bpm *OptimizedBufferPoolManager) GetDirtyPage(spaceID, pageNo uint32) (*buffer_pool.BufferPage, error) {
	for {
		page, err := bpm.fetch(spaceID, pageNo, false, true)
		if err != errDirtyBacklog {
			return page, err
		}
		// Apply backpressure only after releasing the LRU and address latches.
		// Already dirty pages remain writable even if storage is unavailable.
		if err := bpm.flushBatch(bpm.dirtyBatch(1)); err != nil {
			return nil, err
		}
	}
}

// Serialize flushes of the same address without holding the dirty registry
// over disk I/O. A later dirty mark keeps the page eligible for another flush.
func (bpm *OptimizedBufferPoolManager) writeBack(page *buffer_pool.BufferPage) error {
	_, err := bpm.writeCleanerRun([]*buffer_pool.BufferPage{page})
	return err
}

func (bpm *OptimizedBufferPoolManager) FlushPage(spaceID, pageNo uint32) error {
	page, err := bpm.GetPage(spaceID, pageNo)
	if err != nil {
		return err
	}
	return bpm.writeBack(page)
}

// UnpinPage 减少页面的引用计数
func (bpm *OptimizedBufferPoolManager) UnpinPage(spaceID, pageNo uint32) error {
	page, err := bpm.GetPage(spaceID, pageNo)
	if err != nil {
		return err
	}

	// 减少引用计数（简化实现，实际应该有pin count管理）
	page.Unpin()

	return nil
}

func (bpm *OptimizedBufferPoolManager) MarkDirty(spaceID, pageNo uint32) error {
	_, err := bpm.GetDirtyPage(spaceID, pageNo)
	return err
}

var errDirtyBacklog = errors.New("buffer pool dirty backlog full")

func (bpm *OptimizedBufferPoolManager) registerDirtyPage(page *buffer_pool.BufferPage) bool {
	id := makePageID(page.GetSpaceID(), page.GetPageNo())
	d := bpm.shardFor(id)
	d.dirtyMutex.Lock()
	defer d.dirtyMutex.Unlock()
	if d.dirtyPageList[id] == nil {
		bpm.admitMu.Lock()
		defer bpm.admitMu.Unlock()
	}
	limit := uint64(bpm.config.PoolSize) + uint64(max(bpm.config.MaxQueueSize, BATCH_FLUSH_SIZE))
	if atomic.LoadUint64(&bpm.stats.dirtyPages) >= limit && d.dirtyPageList[id] == nil {
		return false
	}
	page.SetDirty(true)
	bpm.trackDirtyLocked(page)
	return true
}

func (bpm *OptimizedBufferPoolManager) trackDirtyLocked(page *buffer_pool.BufferPage) {
	id := makePageID(page.GetSpaceID(), page.GetPageNo())
	d := bpm.shardFor(id)
	if d.dirtyPageList[id] == nil {
		d.dirtyPageList[id] = d.dirtyOrder.PushBack(page)
		atomic.AddUint64(&bpm.stats.dirtyPages, 1)
		atomic.AddUint64(&bpm.stats.dirtyAdmissions, 1)
	}
}

func (bpm *OptimizedBufferPoolManager) removeDirtyLocked(id uint64) {
	d := bpm.shardFor(id)
	d.dirtyOrder.Remove(d.dirtyPageList[id])
	delete(d.dirtyPageList, id)
	decrementAtomicIfPositive(&bpm.stats.dirtyPages)
}

// recordLRUIO records an I/O operation that completed through the buffer
// pool's LRU path.  This is deliberately separate from pageReads/pageWrites:
// MySQL's INNODB_BUFFER_POOL_STATS LRU_IO_* fields describe LRU-policy I/O,
// not a derived sum of the ordinary page counters.
func (bpm *OptimizedBufferPoolManager) recordLRUIO() {
	atomic.AddUint64(&bpm.stats.lruIOTotal, 1)
	atomic.AddUint64(&bpm.stats.lruIOCurrent, 1)
}

// GetLRUIOStatsAndResetCurrent returns the cumulative LRU I/O count and
// consumes the current statistics window.  The cumulative count is retained
// across snapshots, matching the total/current distinction of MySQL's
// INNODB_BUFFER_POOL_STATS view.
func (bpm *OptimizedBufferPoolManager) GetLRUIOStatsAndResetCurrent() (uint64, uint64) {
	if bpm == nil {
		return 0, 0
	}
	return atomic.LoadUint64(&bpm.stats.lruIOTotal), atomic.SwapUint64(&bpm.stats.lruIOCurrent, 0)
}

// GetDirtyPages 获取所有脏页
func (bpm *OptimizedBufferPoolManager) GetDirtyPages() []*buffer_pool.BufferPage {
	return bpm.dirtyBatch(0)
}

func (bpm *OptimizedBufferPoolManager) FlushAllPages() error {
	return bpm.flushBatch(bpm.GetDirtyPages())
}

// PrefetchPage 预读页面
func (bpm *OptimizedBufferPoolManager) PrefetchPage(spaceID, pageNo uint32) {
	bpm.lifecycleMu.RLock()
	defer bpm.lifecycleMu.RUnlock()
	if bpm.closed.Load() {
		return
	}
	readAhead := bpm.config.ReadAheadPages
	if readAhead == 0 {
		readAhead = 1
	}
	for offset := uint32(0); offset < readAhead; offset++ {
		if pageNo > ^uint32(0)-offset {
			break
		}
		if !bpm.queueRead(spaceID, pageNo+offset) {
			return
		}
	}
}
func (bpm *OptimizedBufferPoolManager) queueRead(space, no uint32) bool {
	if bpm.lruCache.Has(space, no) {
		return true
	}
	id := makePageID(space, no)
	if _, queued := bpm.prefetchPending.LoadOrStore(id, struct{}{}); queued {
		return true
	}
	select {
	case bpm.prefetchQueue <- PrefetchRequest{SpaceID: space, PageNo: no}:
		return true
	default:
		bpm.prefetchPending.Delete(id)
		return false
	}
}

// Follow the leaf link only. Physical successors can be unrelated pages.
func (bpm *OptimizedBufferPoolManager) prefetchLeaf(space, no uint32) {
	if no == 0 {
		return
	}
	bpm.lifecycleMu.RLock()
	defer bpm.lifecycleMu.RUnlock()
	if !bpm.closed.Load() && bpm.config.ReadAheadPages > 0 {
		bpm.queueRead(space, no)
	}
}

// GetStats 获取统计信息
func (bpm *OptimizedBufferPoolManager) GetStats() map[string]interface{} {
	rates := bpm.runtimeRates()
	young, old := bpm.lruCache.RegionHits()
	madeYoung := atomic.LoadUint64(&bpm.stats.pagesMadeYoung)
	notMadeYoung := atomic.LoadUint64(&bpm.stats.pagesNotMadeYoung)
	pendingFlushList := int(atomic.LoadUint64(&bpm.stats.dirtyPages))
	pendingTree := int(bpm.treeCount.Load())
	var obs flushObservation
	if p := bpm.cleanerSample.Load(); p != nil {
		obs = *p
	}
	return map[string]interface{}{
		"tree_dirty_pages":          uint64(pendingTree),
		"tree_frames_published":     atomic.LoadUint64(&bpm.stats.treePublished),
		"tree_pages_written":        atomic.LoadUint64(&bpm.stats.treeWritten),
		"hits":                      atomic.LoadUint64(&bpm.stats.hits),
		"misses":                    atomic.LoadUint64(&bpm.stats.misses),
		"hit_rate":                  bpm.calculateHitRate(),
		"evictions":                 atomic.LoadUint64(&bpm.stats.evictions),
		"flushes":                   atomic.LoadUint64(&bpm.stats.flushes),
		"page_reads":                atomic.LoadUint64(&bpm.stats.pageReads),
		"page_writes":               atomic.LoadUint64(&bpm.stats.pageWrites),
		"page_creates":              atomic.LoadUint64(&bpm.stats.pageCreates),
		"pages_made_young":          madeYoung,
		"pages_not_made_young":      notMadeYoung,
		"pending_reads":             int64(len(bpm.prefetchQueue)),
		"pending_flush_list":        int64(pendingFlushList),
		"read_ahead":                atomic.LoadUint64(&bpm.stats.readAhead),
		"read_ahead_evicted":        atomic.LoadUint64(&bpm.stats.readAheadEvicted),
		"pending_flush_lru":         int64(atomic.LoadUint64(&bpm.stats.pendingLRUFlushes)),
		"lru_io_total":              atomic.LoadUint64(&bpm.stats.lruIOTotal),
		"lru_io_current":            atomic.LoadUint64(&bpm.stats.lruIOCurrent),
		"page_reads_rate":           rates.pageReadsPerSec,
		"page_writes_rate":          rates.pageWritesPerSec,
		"page_creates_rate":         rates.pageCreatesPerSec,
		"pages_made_young_rate":     rates.pagesMadeYoungPerSec,
		"pages_not_made_young_rate": rates.pagesNotMadeYoungPerSec,
		"read_ahead_rate":           rates.readAheadPerSec,
		"read_ahead_evicted_rate":   rates.readAheadEvictPerSec,
		"young_hits":                young,
		"old_hits":                  old,
		"dirty_pages":               atomic.LoadUint64(&bpm.stats.dirtyPages),
		"total_pages":               uint64(bpm.config.PoolSize),
		"instances":                 uint64(bpm.lruCache.Instances()),
		"cleaner_workers":           uint64(bpm.cleanerWorkers()),
		"cleaner_queued":            uint64(len(bpm.io.queue)),
		"cleaner_inflight":          bpm.io.inflight.Load(),
		"cleaner_batches":           bpm.io.batches.Load(),
		"cleaner_runs":              bpm.io.runs.Load(),
		"cleaner_run_pages":         bpm.io.runPages.Load(),
		"cleaner_queue_full":        bpm.io.full.Load(),
		"cleaner_adaptive":          obs.enabled,
		"cleaner_age_bytes":         obs.live,
		"cleaner_redo_rate":         obs.redo,
		"cleaner_dirty_rate":        obs.dirty,
		"cleaner_io_rate":           obs.io,
		"cleaner_target_rate":       obs.target,
		"cleaner_cycles":            atomic.LoadUint64(&bpm.stats.cleanerCycles),
		"cleaner_budget":            atomic.LoadUint64(&bpm.stats.cleanerBudget),
		"cleaner_errors":            atomic.LoadUint64(&bpm.stats.cleanerErrors),
		"cleaner_checkpoints":       atomic.LoadUint64(&bpm.stats.cleanerCheckpoints),
		"background_ops":            atomic.LoadUint64(&bpm.stats.backgroundOps),
		"cache_size":                bpm.lruCache.Len(),
	}
}

type bufferPoolRuntimeRates struct {
	pageReadsPerSec         float64
	pageWritesPerSec        float64
	pageCreatesPerSec       float64
	pagesMadeYoungPerSec    float64
	pagesNotMadeYoungPerSec float64
	readAheadPerSec         float64
	readAheadEvictPerSec    float64
}

// runtimeRates calculates per-second deltas from successive live snapshots.
// The first snapshot establishes the baseline and intentionally reports zero.
func (bpm *OptimizedBufferPoolManager) runtimeRates() bufferPoolRuntimeRates {
	bpm.rateMu.Lock()
	defer bpm.rateMu.Unlock()
	now := time.Now()
	reads := atomic.LoadUint64(&bpm.stats.pageReads)
	writes := atomic.LoadUint64(&bpm.stats.pageWrites)
	creates := atomic.LoadUint64(&bpm.stats.pageCreates)
	madeYoung, notMadeYoung := bpm.lruCache.YoungPromotionStats()
	atomic.StoreUint64(&bpm.stats.pagesMadeYoung, madeYoung)
	atomic.StoreUint64(&bpm.stats.pagesNotMadeYoung, notMadeYoung)
	readAhead := atomic.LoadUint64(&bpm.stats.readAhead)
	readAheadEvicted := atomic.LoadUint64(&bpm.stats.readAheadEvicted)

	if bpm.rateAt.IsZero() {
		bpm.rateAt = now
		bpm.lastRates.pageReads = reads
		bpm.lastRates.pageWrites = writes
		bpm.lastRates.pageCreates = creates
		bpm.lastRates.pagesMadeYoung = madeYoung
		bpm.lastRates.pagesNotMadeYoung = notMadeYoung
		bpm.lastRates.readAhead = readAhead
		bpm.lastRates.readAheadEvicted = readAheadEvicted
		return bufferPoolRuntimeRates{}
	}
	seconds := now.Sub(bpm.rateAt).Seconds()
	if seconds > 0 {
		bpm.lastRates.pageReadsPerSec = float64(reads-bpm.lastRates.pageReads) / seconds
		bpm.lastRates.pageWritesPerSec = float64(writes-bpm.lastRates.pageWrites) / seconds
		bpm.lastRates.pageCreatesPerSec = float64(creates-bpm.lastRates.pageCreates) / seconds
		bpm.lastRates.pagesMadeYoungPerSec = float64(madeYoung-bpm.lastRates.pagesMadeYoung) / seconds
		bpm.lastRates.pagesNotMadeYoungPerSec = float64(notMadeYoung-bpm.lastRates.pagesNotMadeYoung) / seconds
		bpm.lastRates.readAheadPerSec = float64(readAhead-bpm.lastRates.readAhead) / seconds
		bpm.lastRates.readAheadEvictPerSec = float64(readAheadEvicted-bpm.lastRates.readAheadEvicted) / seconds
		bpm.rateAt = now
		bpm.lastRates.pageReads = reads
		bpm.lastRates.pageWrites = writes
		bpm.lastRates.pageCreates = creates
		bpm.lastRates.pagesMadeYoung = madeYoung
		bpm.lastRates.pagesNotMadeYoung = notMadeYoung
		bpm.lastRates.readAhead = readAhead
		bpm.lastRates.readAheadEvicted = readAheadEvicted
	}
	return bufferPoolRuntimeRates{
		pageReadsPerSec:         bpm.lastRates.pageReadsPerSec,
		pageWritesPerSec:        bpm.lastRates.pageWritesPerSec,
		pageCreatesPerSec:       bpm.lastRates.pageCreatesPerSec,
		pagesMadeYoungPerSec:    bpm.lastRates.pagesMadeYoungPerSec,
		pagesNotMadeYoungPerSec: bpm.lastRates.pagesNotMadeYoungPerSec,
		readAheadPerSec:         bpm.lastRates.readAheadPerSec,
		readAheadEvictPerSec:    bpm.lastRates.readAheadEvictPerSec,
	}
}

// SnapshotPages returns a point-in-time diagnostic view of pages resident in
// the optimized buffer pool.  It is intentionally read-only and is used by
// INFORMATION_SCHEMA buffer-page views.
func (bpm *OptimizedBufferPoolManager) SnapshotPages() []buffer_pool.PageSnapshot {
	if bpm == nil || bpm.lruCache == nil {
		return nil
	}
	return bpm.lruCache.Snapshot()
}

// GetStatistics returns BufferPoolStatistics in a structured form.
func (bpm *OptimizedBufferPoolManager) GetStatistics() *BufferPoolStatistics {
	madeYoung, notMadeYoung := bpm.lruCache.YoungPromotionStats()
	young, old := bpm.lruCache.RegionHits()
	resident := bpm.lruCache.Len()
	return &BufferPoolStatistics{
		Hits:              atomic.LoadUint64(&bpm.stats.hits),
		Misses:            atomic.LoadUint64(&bpm.stats.misses),
		Evictions:         atomic.LoadUint64(&bpm.stats.evictions),
		Flushes:           atomic.LoadUint64(&bpm.stats.flushes),
		PageReads:         atomic.LoadUint64(&bpm.stats.pageReads),
		PageWrites:        atomic.LoadUint64(&bpm.stats.pageWrites),
		PageCreates:       atomic.LoadUint64(&bpm.stats.pageCreates),
		PagesMadeYoung:    madeYoung,
		PagesNotMadeYoung: notMadeYoung,
		ReadAhead:         atomic.LoadUint64(&bpm.stats.readAhead),
		ReadAheadEvicted:  atomic.LoadUint64(&bpm.stats.readAheadEvicted),
		YoungHits:         young,
		OldHits:           old,
		DirtyPages:        atomic.LoadUint64(&bpm.stats.dirtyPages),
		TotalPages:        uint64(resident),
		BackgroundOps:     atomic.LoadUint64(&bpm.stats.backgroundOps),
		HitRate:           bpm.calculateHitRate(),
		CacheSize:         resident,
	}
}

// ApplyHint applies a buffer pool tuning hint to the live read-ahead policy.
func (bpm *OptimizedBufferPoolManager) ApplyHint(hint string) error {
	normalized := strings.ToUpper(strings.TrimSpace(hint))
	if normalized == "" {
		return fmt.Errorf("buffer pool hint cannot be empty")
	}
	switch normalized {
	case "OFF", "NONE", "DISABLED":
		return bpm.SetReadAheadPages(0)
	case "CONSERVATIVE":
		return bpm.SetReadAheadPages(1)
	case "NORMAL":
		return bpm.SetReadAheadPages(4)
	case "AGGRESSIVE":
		return bpm.SetReadAheadPages(16)
	}
	if strings.HasPrefix(normalized, "READ_AHEAD=") {
		pages, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(normalized, "READ_AHEAD=")))
		if err != nil {
			return fmt.Errorf("invalid buffer pool read-ahead hint %q", hint)
		}
		return bpm.SetReadAheadPages(pages)
	}
	return fmt.Errorf("unsupported buffer pool hint %q", hint)
}

// SetReadAheadPages sets the number of pages to prefetch when read ahead is
// enabled. A value of zero disables the extra read-ahead pages.
func (bpm *OptimizedBufferPoolManager) SetReadAheadPages(pages int) error {
	if pages < 0 {
		return fmt.Errorf("read-ahead pages cannot be negative")
	}
	if uint64(pages) > uint64(^uint32(0)) {
		return fmt.Errorf("read-ahead pages exceed uint32 range")
	}
	bpm.lifecycleMu.Lock()
	defer bpm.lifecycleMu.Unlock()
	if bpm.closed.Load() {
		return fmt.Errorf("buffer pool manager is closed")
	}
	bpm.config.ReadAheadPages = uint32(pages)
	return nil
}

// calculateHitRate 计算缓存命中率
func (bpm *OptimizedBufferPoolManager) calculateHitRate() float64 {
	hits := atomic.LoadUint64(&bpm.stats.hits)
	misses := atomic.LoadUint64(&bpm.stats.misses)
	total := hits + misses

	if total == 0 {
		return 0.0
	}

	return float64(hits) / float64(total)
}

// Close 关闭缓冲池管理器
func (bpm *OptimizedBufferPoolManager) Close() error {
	bpm.closeOnce.Do(func() {
		bpm.lifecycleMu.Lock()
		bpm.closed.Store(true)
		// 停止后台线程。
		close(bpm.stopChan)

		// 等待所有后台线程结束，确保它们不再访问缓存或预读队列。
		bpm.wg.Wait()
		bpm.prefetchWg.Wait()
		bpm.flushPendingLRUQueue()

		// 即使刷新失败，也继续释放内存和后台资源；调用方仍能收到刷新错误。
		if err := bpm.FlushAllPages(); err != nil {
			bpm.closeErr = fmt.Errorf("failed to flush pages during close: %v", err)
		}

		bpm.stopCleanerIO()

		// 清空缓存。
		bpm.lruCache.Purge()

		// 停止定时器。
		if bpm.flushTicker != nil {
			bpm.flushTicker.Stop()
		}

		// 关闭预读队列；worker 已经在上面的 Wait 中退出。
		close(bpm.prefetchQueue)
		bpm.lifecycleMu.Unlock()
	})

	return bpm.closeErr
}

// startBackgroundThreads 启动后台线程
func (bpm *OptimizedBufferPoolManager) startBackgroundThreads() {
	bpm.startCleanerIO()
	// 启动刷新线程
	tick := bpm.config.FlushInterval
	if tick <= FLUSH_INTERVAL {
		tick = min(tick, cleanerQuantum)
	}
	bpm.flushTicker = time.NewTicker(tick)
	bpm.wg.Add(1)
	go bpm.backgroundFlush()

	// Keep pending-LRU flushes separate from the periodic dirty-page flush so
	// PENDING_FLUSH_LRU reports the real eviction queue rather than a dirty-page
	// approximation.
	bpm.wg.Add(1)
	go bpm.backgroundLRUFlush()

	// 启动预读工作线程
	for i := uint32(0); i < bpm.config.PrefetchWorkers; i++ {
		bpm.prefetchWg.Add(1)
		go bpm.prefetchWorker()
	}
}

func (bpm *OptimizedBufferPoolManager) backgroundLRUFlush() {
	defer bpm.wg.Done()
	for {
		select {
		case <-bpm.stopChan:
			return
		case page := <-bpm.lruFlushQueue:
			bpm.flushLRUEvictedPage(page)
		}
	}
}

// flushLRUEvictedPage persists a dirty page that has already left the cache's
// LRU list. It intentionally does not call FlushPage because that method
// performs a cache lookup and this page is no longer cache-owned.
func (bpm *OptimizedBufferPoolManager) flushLRUEvictedPage(page *buffer_pool.BufferPage) {
	defer decrementAtomicIfPositive(&bpm.stats.pendingLRUFlushes)
	if page == nil || !page.IsDirty() {
		return
	}
	// A failed write remains registered for FlushAllPages, including on close.
	if err := bpm.writeBack(page); err != nil {
		atomic.AddUint64(&bpm.stats.cleanerErrors, 1)
	}
}

func (bpm *OptimizedBufferPoolManager) flushPendingLRUQueue() {
	for {
		select {
		case page := <-bpm.lruFlushQueue:
			bpm.flushLRUEvictedPage(page)
		default:
			return
		}
	}
}

// backgroundFlush 后台刷新线程
func (bpm *OptimizedBufferPoolManager) prefetchWorker() {
	defer bpm.prefetchWg.Done()
	for {
		select {
		case <-bpm.stopChan:
			return
		case req := <-bpm.prefetchQueue:
			_, _ = bpm.fetch(req.SpaceID, req.PageNo, true, false)
			bpm.prefetchPending.Delete(makePageID(req.SpaceID, req.PageNo))
		}
	}
}
