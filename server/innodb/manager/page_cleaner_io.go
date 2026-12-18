package manager

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/buffer_pool"
)

const (
	cleanerQueueDepth     = 8
	maxCleanerWorkers     = 8
	defaultCleanerWorkers = 4
	cleanerRunPages       = 8
)

var ErrCleanerQueueFull = errors.New("page cleaner submission queue full")

// FlushBatchResult describes completed data writes. A stale snapshot or an
// expired budget is not a completed write. Checkpointing is a separate barrier.
type FlushBatchResult struct {
	Written int
	Err     error
}

type cleanerBatch struct {
	pages    []*buffer_pool.BufferPage
	deadline time.Time
	done     chan FlushBatchResult
}

type cleanerIO struct {
	mu                                      sync.RWMutex // guards queue closure against submitters
	stopped                                 bool
	queue                                   chan cleanerBatch
	stoppedCh                               chan struct{}
	inflight, batches, runs, runPages, full atomic.Uint64
}

func (bpm *OptimizedBufferPoolManager) cleanerWorkers() int {
	if sm := bpm.pageWriter.Load(); sm != nil && sm.sysVarManager != nil {
		v, err := sm.sysVarManager.GetVariable("", "innodb_page_cleaners", GlobalScope)
		if err == nil {
			return int(v.(int64))
		}
	}
	return defaultCleanerWorkers
}

// FlushCheckpointBatchAsync selects at most one cleaner quantum of pages.
// A successful submission owns its page references until the buffered result
// is delivered. It is safe for the caller to stop waiting.
func (bpm *OptimizedBufferPoolManager) FlushCheckpointBatchAsync(limit int) (<-chan FlushBatchResult, error) {
	if limit <= 0 || limit > BATCH_FLUSH_SIZE {
		return nil, fmt.Errorf("async page limit must be in [1,%d]", BATCH_FLUSH_SIZE)
	}
	if bpm.closed.Load() {
		return nil, os.ErrClosed
	}
	return bpm.submitCleaner(bpm.checkpointCandidates(limit), time.Time{}, true)
}

func (bpm *OptimizedBufferPoolManager) submitCleaner(pages []*buffer_pool.BufferPage, deadline time.Time, async bool) (<-chan FlushBatchResult, error) {
	q := &bpm.io
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.stopped || async && bpm.closed.Load() {
		return nil, os.ErrClosed
	}
	batch := cleanerBatch{pages: pages, deadline: deadline, done: make(chan FlushBatchResult, 1)}
	if async {
		select {
		case q.queue <- batch:
		default:
			q.full.Add(1)
			return nil, ErrCleanerQueueFull
		}
	} else {
		q.queue <- batch
	}
	return batch.done, nil
}

func (bpm *OptimizedBufferPoolManager) flushPages(pages []*buffer_pool.BufferPage, deadline time.Time) (int, error) {
	if len(pages) == 0 {
		return 0, nil
	}
	ch, err := bpm.submitCleaner(pages, deadline, false)
	if err != nil {
		return 0, err
	}
	result := <-ch
	return result.Written, result.Err
}

func (bpm *OptimizedBufferPoolManager) startCleanerIO() {
	q := &bpm.io
	q.queue = make(chan cleanerBatch, cleanerQueueDepth)
	q.stoppedCh = make(chan struct{})
	go bpm.dispatchCleaner()
}

func (bpm *OptimizedBufferPoolManager) stopCleanerIO() {
	q := &bpm.io
	q.mu.Lock()
	q.stopped = true
	close(q.queue)
	q.mu.Unlock()
	<-q.stoppedCh
}

// One dispatcher preserves submission order and a pool-wide concurrency
// limit. Workers are started on demand and reused across passes.
func (bpm *OptimizedBufferPoolManager) dispatchCleaner() {
	q := &bpm.io
	jobs := make(chan []*buffer_pool.BufferPage)
	results := make(chan FlushBatchResult, maxCleanerWorkers)
	var workers sync.WaitGroup
	started := 0
	for b := range q.queue {
		parallel := min(bpm.cleanerWorkers(), len(b.pages))
		for started < parallel {
			started++
			workers.Add(1)
			go func() {
				defer workers.Done()
				for run := range jobs {
					q.inflight.Add(1)
					n, err := bpm.writeCleanerRun(run)
					q.inflight.Add(^uint64(0))
					results <- FlushBatchResult{Written: n, Err: err}
				}
			}()
		}
		var result FlushBatchResult
		active := 0
		pages := b.pages
		for {
			for len(pages) > 0 && active < parallel {
				if len(pages) != len(b.pages) && !b.deadline.IsZero() && !time.Now().Before(b.deadline) {
					pages = nil
					break
				}
				n := bpm.cleanerRunLength(pages)
				jobs <- pages[:n:n]
				pages = pages[n:]
				active++
			}
			if active == 0 {
				break
			}
			r := <-results
			active--
			result.Written += r.Written
			if result.Err == nil {
				result.Err = r.Err
			}
		}
		q.batches.Add(1)
		b.done <- result
		close(b.done)
	}
	close(jobs)
	workers.Wait()
	close(q.stoppedCh)
}

// Preserve age order. Scattered tree writes require explicit support.
// Opaque images share a space-local RAW1 group.
func (bpm *OptimizedBufferPoolManager) cleanerRunLength(pages []*buffer_pool.BufferPage) int {
	if len(pages) == 1 || bpm.pageWriter.Load() == nil {
		return 1
	}
	p := pages[0]
	space, first := p.GetSpaceID(), p.GetPageNo()
	_, tree := bpm.pendingTree(space, first)
	_, scatter := bpm.storage.(pageBatchWriter)
	if tree {
		if _, ok := bpm.storage.(pageRunWriter); !ok {
			return 1
		}
	}
	n := 1
	for n < min(len(pages), cleanerRunPages) {
		next := pages[n]
		no := next.GetPageNo()
		if next.GetSpaceID() != space || (tree && !scatter && uint64(no) != uint64(first)+uint64(n)) {
			break
		}
		if _, ok := bpm.pendingTree(space, no); ok != tree {
			break
		}
		n++
	}
	return n
}

type pageBatchWriter interface {
	WritePageBatch(space uint32, numbers []uint32, data []byte) error
}

func (spa *StorageProviderAdapter) WritePageBatch(space uint32, numbers []uint32, data []byte) error {
	if len(numbers) == 0 || len(numbers) > cleanerRunPages || len(data) != len(numbers)*PAGE_SIZE {
		return fmt.Errorf("invalid page batch in space %d", space)
	}
	sp, err := spa.spaceManager.GetSpace(space)
	if err != nil {
		return err
	}
	if writer, ok := sp.(interface{ FlushPageBatch([]uint32, []byte) error }); ok {
		return writer.FlushPageBatch(numbers, data)
	}
	for i, no := range numbers {
		if err := sp.FlushToDisk(no, data[i*PAGE_SIZE:(i+1)*PAGE_SIZE]); err != nil {
			return err
		}
	}
	return nil
}

type pageRunWriter interface {
	WritePageRun(space, first uint32, data []byte) error
}

func (spa *StorageProviderAdapter) WritePageRun(space, first uint32, data []byte) error {
	if len(data) == 0 || len(data)%PAGE_SIZE != 0 || len(data)/PAGE_SIZE > cleanerRunPages || uint64(first)+uint64(len(data)/PAGE_SIZE) > 1<<32 {
		return fmt.Errorf("invalid tree page run at %d:%d", space, first)
	}
	sp, err := spa.spaceManager.GetSpace(space)
	if err != nil {
		return err
	}
	if writer, ok := sp.(interface{ FlushPageRun(uint32, []byte) error }); ok {
		return writer.FlushPageRun(first, data)
	}
	for len(data) > 0 {
		if err := sp.FlushToDisk(first, data[:PAGE_SIZE]); err != nil {
			return err
		}
		first++
		data = data[PAGE_SIZE:]
	}
	return nil
}

func (bpm *OptimizedBufferPoolManager) writeCleanerRun(pages []*buffer_pool.BufferPage) (int, error) {
	var frames [cleanerRunPages]loggedTreeFrame
	count := 0
	for _, p := range pages {
		if f, ok := bpm.pendingTree(p.GetSpaceID(), p.GetPageNo()); ok && f.page == p {
			frames[count] = f
			count++
		}
	}
	if count == 0 {
		return bpm.writeRawRun(pages)
	}
	if count == len(pages) {
		return bpm.flushLoggedTree(frames[:count])
	}
	// A version was replaced between selection and dispatch. Revalidate each
	// address individually, without ever treating a logged image as RAW1.
	var written int
	var first error
	for i := range pages {
		n, err := bpm.writeCleanerRun(pages[i : i+1])
		written += n
		if first == nil {
			first = err
		}
	}
	return written, first
}

func (bpm *OptimizedBufferPoolManager) writeRawRun(pages []*buffer_pool.BufferPage) (int, error) {
	bpm.resetMu.RLock()
	defer bpm.resetMu.RUnlock()
	var numbers [cleanerRunPages]uint32
	for i, p := range pages {
		numbers[i] = p.GetPageNo()
	}
	unlock := lockPageStripes(&bpm.flushLocks, numbers[:len(pages)])
	defer unlock()
	space := pages[0].GetSpaceID()
	var versions [cleanerRunPages]uint64
	images := make(map[uint32][]byte, len(pages))
	for i, p := range pages {
		no := numbers[i]
		id := makePageID(space, no)
		d := bpm.shardFor(id)
		d.dirtyMutex.RLock()
		entry := d.dirtyPageList[id]
		_, tree := d.treeDirty[id]
		stale := tree || entry != nil && entry.Value != p
		d.dirtyMutex.RUnlock()
		if stale {
			continue
		}
		data, version, dirty := p.SnapshotForFlush()
		if !dirty {
			d.dirtyMutex.Lock()
			if e := d.dirtyPageList[id]; e != nil && e.Value == p && !p.IsDirty() {
				bpm.removeDirtyLocked(id)
			}
			d.dirtyMutex.Unlock()
			continue
		}
		images[no] = data
		versions[i] = version
	}
	if len(images) == 0 {
		return 0, nil
	}
	var err error
	if sm := bpm.pageWriter.Load(); sm != nil {
		err = sm.WritePageGroup(space, images)
	} else {
		err = bpm.storage.WritePage(space, numbers[0], images[numbers[0]])
	}
	if err != nil {
		return 0, fmt.Errorf("failed to write page to storage: %w", err)
	}
	for i, p := range pages {
		no := numbers[i]
		if _, ok := images[no]; !ok {
			continue
		}
		id := makePageID(space, no)
		d := bpm.shardFor(id)
		d.dirtyMutex.Lock()
		if e := d.dirtyPageList[id]; p.CompleteFlush(versions[i]) && e != nil && e.Value == p {
			bpm.removeDirtyLocked(id)
		}
		d.dirtyMutex.Unlock()
	}
	atomic.AddUint64(&bpm.stats.flushes, uint64(len(images)))
	atomic.AddUint64(&bpm.stats.pageWrites, uint64(len(images)))
	for range images {
		bpm.recordLRUIO()
	}
	return len(images), nil
}

func lockPageStripes(locks *[64]sync.Mutex, pages []uint32) func() {
	var held [64]bool
	for _, no := range pages {
		held[no%uint32(len(held))] = true
	}
	for i, take := range held {
		if take {
			locks[i].Lock()
		}
	}
	return func() {
		for i := len(held) - 1; i >= 0; i-- {
			if held[i] {
				locks[i].Unlock()
			}
		}
	}
}
