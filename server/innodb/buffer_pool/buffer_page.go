package buffer_pool

import (
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"sync"
	"sync/atomic"
	"time"
)

/*
*
这个可以理解为另外一个数据页的控制体，大部分的数据页信息存在其中，例如space_id, page_no, page state, newest_modification，
oldest_modification，access_time以及压缩页的所有信息等。压缩页的信息包括压缩页的大小，压缩页的数据指针(真正的压缩页数据是存储在由伙伴
系统分配的数据页上)。这里需要注意一点，如果某个压缩页被解压了，解压页的数据指针是存储在buf_block_t的frame字段里。

*
*/
type BufferPage struct {
	// 基本信息
	spaceId   uint32
	pageNo    uint32
	pageState BufferPageState
	flushType BufferFlushType
	iofix     buffer_io_fix

	// 版本控制
	newestModification common.LSNT
	oldestModification common.LSNT
	accessTime         uint64
	modifyCount        uint32
	flushVersion       uint64

	// 页面内容
	content []byte

	// 状态标记
	dirty           bool
	pinCount        int32
	mu              sync.RWMutex
	isInYoungRegion bool
}

// GetContent 获取页面内容
func (bp *BufferPage) GetContent() []byte {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.accessTime = uint64(time.Now().UnixNano())
	return bp.content
}

// SetContent 设置页面内容
func (bp *BufferPage) SetContent(content []byte) {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.flushVersion++
	bp.content = content
	bp.accessTime = uint64(time.Now().UnixNano())
}

// GetSpaceID 获取表空间ID
func (bp *BufferPage) GetSpaceID() uint32 {
	return bp.spaceId
}

// GetPageNo 获取页面号
func (bp *BufferPage) GetPageNo() uint32 {
	return bp.pageNo
}

// GetLSN 获取LSN
func (bp *BufferPage) GetLSN() uint64 {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return uint64(bp.newestModification)
}

// SetLSN 设置LSN
func (bp *BufferPage) SetLSN(lsn uint64) {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.newestModification = common.LSNT(lsn)
}

// IsDirty 检查是否为脏页
func (bp *BufferPage) IsDirty() bool {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return bp.dirty
}

// MarkDirty 标记为脏页
func (bp *BufferPage) MarkDirty() {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.modifyCount++
	bp.flushVersion++
	bp.dirty = true
}

// ClearDirty 清除脏页标记
func (bp *BufferPage) ClearDirty() {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.dirty = false
}

// Reset resets the buffer page to initial state
func (bp *BufferPage) Reset() {
	bp.mu.Lock()
	defer bp.mu.Unlock()

	bp.spaceId = 0
	bp.pageNo = 0
	bp.pageState = BUF_BLOCK_NOT_USED
	bp.flushType = BUF_FLUSH_NONE
	bp.iofix = BUF_IO_NONE
	bp.newestModification = 0
	bp.oldestModification = 0
	bp.accessTime = 0
	bp.modifyCount = 0
	bp.dirty = false
	atomic.StoreInt32(&bp.pinCount, 0)
	bp.content = make([]byte, common.PageSize)
}

// Release drops the page frame owned by a buffer pool that is being closed.
// Reset intentionally allocates a reusable frame, while shutdown must make
// the backing memory unreachable so a closed engine can be reclaimed.
func (bp *BufferPage) Release() {
	if bp == nil {
		return
	}
	bp.mu.Lock()
	bp.content = nil
	bp.mu.Unlock()
}

// IsFree returns true if the page is free
func (bp *BufferPage) IsFree() bool {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return bp.pageState == BUF_BLOCK_NOT_USED
}

// Init initializes the buffer page
func (bp *BufferPage) Init(spaceID uint32, pageNo uint32, content []byte) {
	bp.mu.Lock()
	defer bp.mu.Unlock()

	bp.spaceId = spaceID
	bp.pageNo = pageNo
	bp.pageState = BUF_BLOCK_READY_FOR_USE
	bp.flushType = BUF_FLUSH_NONE
	bp.iofix = BUF_IO_NONE
	bp.newestModification = 0
	bp.oldestModification = 0
	bp.accessTime = uint64(time.Now().UnixNano())
	bp.dirty = false
	atomic.StoreInt32(&bp.pinCount, 0)

	// Copy content
	if len(content) > 0 {
		if bp.content == nil {
			bp.content = make([]byte, common.PageSize)
		}
		copy(bp.content, content)
	}
}

// SetDirty sets the dirty flag
func (bp *BufferPage) SetDirty(dirty bool) {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	if dirty {
		bp.flushVersion++
	}
	if dirty && !bp.dirty {
		bp.modifyCount++
	}
	bp.dirty = dirty
}

// SnapshotForFlush pins a private copy while the WAL and data writes run.
func (bp *BufferPage) SnapshotForFlush() ([]byte, uint64, bool) {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	if !bp.dirty {
		return nil, 0, false
	}
	return append([]byte(nil), bp.content...), bp.flushVersion, true
}

// CompleteFlush must not clear a dirty mark published during I/O.
func (bp *BufferPage) CompleteFlush(version uint64) bool {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	if version != bp.flushVersion || !bp.dirty {
		return false
	}
	bp.dirty = false
	return true
}

// GetModifyCount returns the number of dirty transitions since page load.
func (bp *BufferPage) GetModifyCount() uint32 {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return bp.modifyCount
}

// GetData returns the page data
func (bp *BufferPage) GetData() []byte {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.accessTime = uint64(time.Now().UnixNano())
	return bp.content
}

// GetAccessTime returns the last observed access timestamp in Unix nanoseconds.
func (bp *BufferPage) GetAccessTime() uint64 {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return bp.accessTime
}

// IsInYoungRegion returns whether the page is in young region
func (bp *BufferPage) IsInYoungRegion() bool {
	bp.mu.RLock()
	defer bp.mu.RUnlock()
	return bp.isInYoungRegion
}

// SetInYoungRegion sets whether the page is in young region
func (bp *BufferPage) SetInYoungRegion(young bool) {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	bp.isInYoungRegion = young
}

func (bp *BufferPage) Pin() {
	atomic.AddInt32(&bp.pinCount, 1)
}

func (bp *BufferPage) Unpin() {
	if atomic.AddInt32(&bp.pinCount, -1) < 0 {
		atomic.StoreInt32(&bp.pinCount, 0)
	}
}

func (bp *BufferPage) GetPinCount() int32 {
	return atomic.LoadInt32(&bp.pinCount)
}

func (bp *BufferPage) IsPinned() bool {
	return bp.GetPinCount() > 0
}

// NewBufferPage creates a new buffer page
func NewBufferPage(spaceID uint32, pageNo uint32) *BufferPage {
	return NewBufferPageWithContent(spaceID, pageNo, make([]byte, common.PageSize))
}

// NewBufferPageWithContent takes ownership of an already encoded page.
// The caller must not modify the image after publishing it to the cache.
func NewBufferPageWithContent(spaceID, pageNo uint32, content []byte) *BufferPage {
	bp := &BufferPage{
		spaceId:    spaceID,
		pageNo:     pageNo,
		pageState:  BUF_BLOCK_NOT_USED,
		flushType:  BUF_FLUSH_NONE,
		iofix:      BUF_IO_NONE,
		content:    content,
		accessTime: uint64(time.Now().UnixNano()),
	}
	return bp
}
