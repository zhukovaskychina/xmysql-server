package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

var enhancedBTreeRecordBlockMagic = []byte("XBTREC1")
var enhancedBTreeFreeListMagic = []byte("XBTFRE1")

const enhancedBTreeRecordBlockOffset = 256
const enhancedBTreeFreeListOffset = 128

// ctxKey is the type used for context keys in this package.
type ctxKey string

// ctxTxnIDKey is the context key used to store the current transaction ID.
const ctxTxnIDKey ctxKey = "txn_id"

// EnhancedBTreeIndex 增强版B+树索引实例
type EnhancedBTreeIndex struct {
	// Lock order: tree topology, one leaf reservation, cache mutex.
	// A structural change releases the shared locks and descends again.
	treeMu      sync.RWMutex
	leafVersion atomic.Uint64
	// Even during stable topology. Structural publishers bracket all slot
	// changes with odd/even transitions while holding the cache mutex.
	topologySeq      atomic.Uint64
	snapshotSlots    []atomic.Pointer[BTreePage]
	reservations     [64]leafReservations
	freeHead, shadow uint32
	// 基本信息
	metadata       *IndexMetadata  // 索引元信息
	storageManager *StorageManager // 存储管理器
	config         *BTreeConfig    // 配置

	// 页面缓存
	mu            sync.RWMutex          // 读写锁
	pageCache     map[uint32]*BTreePage // 页面缓存
	pageLoadOrder []uint32              // 页面访问顺序（LRU）
	// 统计信息
	statistics *EnhancedIndexStatistics // 索引统计

	// 引用计数
	refCount int32 // 引用计数，使用atomic操作

	// 状态管理
	isLoaded  uint32    // 是否已加载，使用atomic操作（0=false, 1=true）
	lastFlush time.Time // 最后刷新时间
}

// NewEnhancedBTreeIndex 创建增强版B+树索引实例
func NewEnhancedBTreeIndex(metadata *IndexMetadata, storageManager *StorageManager, config *BTreeConfig) *EnhancedBTreeIndex {
	index := &EnhancedBTreeIndex{
		metadata:       metadata,
		storageManager: storageManager,
		config:         config,
		pageCache:      make(map[uint32]*BTreePage),
		snapshotSlots:  make([]atomic.Pointer[BTreePage], 1+2*min(32768, max(1, int(config.MaxCacheSize)))),
		pageLoadOrder:  make([]uint32, 0),

		statistics: &EnhancedIndexStatistics{
			Cardinality:  0,
			NullCount:    0,
			AvgKeyLength: 0,
			LeafPages:    0,
			NonLeafPages: 0,
			SplitCount:   0,
			MergeCount:   0,
			LastAnalyze:  time.Now(),
		},
		lastFlush: time.Now(),
	}

	return index
}

// 实现 BTreeIndex 接口

// GetIndexID 获取索引ID
func (idx *EnhancedBTreeIndex) GetIndexID() uint64 {
	return idx.metadata.IndexID
}

// GetTableID 获取表ID
func (idx *EnhancedBTreeIndex) GetTableID() uint64 {
	return idx.metadata.TableID
}

// GetSpaceID 获取表空间ID
func (idx *EnhancedBTreeIndex) GetSpaceID() uint32 {
	return idx.metadata.SpaceID
}

// GetRootPageNo 获取根页号
func (idx *EnhancedBTreeIndex) GetRootPageNo() uint32 {
	return idx.metadata.RootPageNo
}

// GetMetadata 获取元信息
func (idx *EnhancedBTreeIndex) GetMetadata() *IndexMetadata {
	return idx.metadata
}

// GetFirstLeafPage 获取第一个叶子页面
func (idx *EnhancedBTreeIndex) GetFirstLeafPage(ctx context.Context) (uint32, error) {
	idx.treeMu.RLock()
	defer idx.treeMu.RUnlock()
	return idx.getFirstLeafPage(ctx)
}

func (idx *EnhancedBTreeIndex) getFirstLeafPage(ctx context.Context) (uint32, error) {
	seen := make(map[uint32]bool)
	currentPageNo := idx.metadata.RootPageNo
	for {
		if seen[currentPageNo] {
			return 0, fmt.Errorf("cycle at page %d", currentPageNo)
		}
		seen[currentPageNo] = true
		page, err := idx.GetPage(ctx, currentPageNo)
		if err != nil {
			return 0, fmt.Errorf("failed to get page %d: %v", currentPageNo, err)
		}

		// 如果是叶子页面，返回页号
		if page.PageType == BTreePageTypeLeaf {
			return currentPageNo, nil
		}

		// 继续向左子页面搜索
		if len(page.Records) == 0 {
			return 0, fmt.Errorf("empty non-leaf page %d", currentPageNo)
		}

		// 获取第一个子页面（简化实现）
		// 实际应该从page内容中解析子页面号
		currentPageNo = idx.getFirstChildPageNo(page)
		if currentPageNo == 0 {
			return 0, fmt.Errorf("invalid child page number")
		}
	}
}

// GetAllLeafPages 获取所有叶子页面
func (idx *EnhancedBTreeIndex) GetAllLeafPages(ctx context.Context) ([]uint32, error) {
	idx.treeMu.RLock()
	defer idx.treeMu.RUnlock()
	var leafPages []uint32

	// 获取第一个叶子页面
	firstLeafPageNo, err := idx.getFirstLeafPage(ctx)
	if err != nil {
		return nil, err
	}

	seen := map[uint32]bool{}
	currentPageNo := firstLeafPageNo
	for currentPageNo != 0 {
		if seen[currentPageNo] {
			return nil, fmt.Errorf("leaf chain cycle at %d", currentPageNo)
		}
		seen[currentPageNo] = true
		leafPages = append(leafPages, currentPageNo)

		page, err := idx.GetPage(ctx, currentPageNo)
		if err != nil {
			return nil, fmt.Errorf("failed to get page %d: %v", currentPageNo, err)
		}

		currentPageNo = page.NextPage
	}

	return leafPages, nil
}

// Iterator 创建索引迭代器
func (idx *EnhancedBTreeIndex) Iterator(ctx context.Context) (IndexIterator, error) {
	return NewIndexIterator(idx, ctx)
}

// GetPage 获取页面
func (idx *EnhancedBTreeIndex) GetPage(ctx context.Context, pageNo uint32) (*BTreePage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !idx.IsLoaded() {
		return nil, fmt.Errorf("index requires recovery")
	}
	idx.mu.Lock()
	page, exists := idx.pageCache[pageNo]
	if exists {
		page.LastAccess = time.Now()
		page.PinCount++
	}
	idx.mu.Unlock()
	if exists {
		return page, nil
	}

	// A miss must not repopulate the cache with an old image after a
	// concurrent write has published its replacement.
	if err := idx.reservePage(ctx, pageNo); err != nil {
		return nil, err
	}
	defer idx.releasePage(pageNo)
	return idx.reservedPage(ctx, pageNo)
}

func (idx *EnhancedBTreeIndex) reservedPage(ctx context.Context, pageNo uint32) (*BTreePage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx.mu.RLock()
	page := idx.pageCache[pageNo]
	idx.mu.RUnlock()
	if page != nil {
		return page, nil
	}

	// 从存储加载页面
	bufferPage, err := idx.storageManager.GetBufferPoolManager().GetPage(idx.metadata.SpaceID, pageNo)
	if err != nil {
		return nil, fmt.Errorf("failed to get page from buffer pool: %v", err)
	}

	// 解析页面内容
	page, err = decodeNode(bufferPage.GetContent(), pageNo)
	if err != nil {
		return nil, fmt.Errorf("failed to parse page content: %v", err)
	}

	// reservedPage owns the only in-flight load or write for this page.
	idx.mu.Lock()
	idx.cacheNodeLocked(page)
	idx.mu.Unlock()
	return page, nil
}

// AllocatePage 分配新页面
func (idx *EnhancedBTreeIndex) AllocatePage(ctx context.Context) (uint32, error) {
	// 使用存储管理器通过缓冲池管理器分配页面
	bufferPage, err := idx.storageManager.GetBufferPoolManager().AllocatePage(idx.metadata.SpaceID)
	if err != nil {
		return 0, err
	}

	return bufferPage.GetPageNo(), nil
}

// DeallocatePage 释放页面
func (idx *EnhancedBTreeIndex) DeallocatePage(ctx context.Context, pageNo uint32) error {
	// 先通过存储管理器释放页面
	if err := idx.storageManager.GetBufferPoolManager().FreePage(idx.metadata.SpaceID, pageNo); err != nil {
		return err
	}

	// 再从缓存中移除
	idx.mu.Lock()
	idx.evictLocked(pageNo)
	idx.mu.Unlock()
	return nil
}

func (idx *EnhancedBTreeIndex) evictLocked(pageNo uint32) {
	if _, ok := idx.pageCache[pageNo]; !ok {
		return
	}
	idx.dropSnapshotLocked(pageNo)
	delete(idx.pageCache, pageNo)
	for i, no := range idx.pageLoadOrder {
		if no == pageNo {
			idx.pageLoadOrder = append(idx.pageLoadOrder[:i], idx.pageLoadOrder[i+1:]...)
			break
		}
	}
}

// GetStatistics 获取统计信息
func (idx *EnhancedBTreeIndex) GetStatistics() *EnhancedIndexStatistics {
	return idx.statistics
}

// Flush 刷新索引
func (idx *EnhancedBTreeIndex) Flush(ctx context.Context) error {
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	if !idx.IsLoaded() {
		return fmt.Errorf("index requires recovery")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := idx.syncPages(); err != nil {
		return err
	}
	idx.lastFlush = time.Now()
	return nil
}

// IsLoaded 检查是否已加载
func (idx *EnhancedBTreeIndex) IsLoaded() bool {
	return atomic.LoadUint32(&idx.isLoaded) == 1
}

// GetRefCount 获取引用计数
func (idx *EnhancedBTreeIndex) GetRefCount() int32 {
	return atomic.LoadInt32(&idx.refCount)
}

// AddRef 增加引用计数
func (idx *EnhancedBTreeIndex) AddRef() int32 {
	return atomic.AddInt32(&idx.refCount, 1)
}

// Release 释放引用
func (idx *EnhancedBTreeIndex) Release() int32 {
	return atomic.AddInt32(&idx.refCount, -1)
}

// 索引生命周期方法

func (idx *EnhancedBTreeIndex) indexRecordBlockCapacity() int {
	pageSize := PAGE_SIZE
	if idx != nil && idx.config.PageSize > 0 {
		pageSize = min(pageSize, int(idx.config.PageSize))
	}
	return pageSize - enhancedBTreeRecordBlockOffset
}

// initializeEmptyPageForPage 初始化空页面
func (idx *EnhancedBTreeIndex) initializeEmptyPageForPage(pageNo uint32) []byte {
	pageSize := 16384 // 标准InnoDB页面大小
	pageContent := make([]byte, pageSize)

	// 文件头（38字节）
	// [4字节校验和] + [4字节页号] + [4字节前一页] + [4字节后一页] + [8字节LSN] + [2字节页类型] + ...
	binary.LittleEndian.PutUint32(pageContent[4:8], pageNo)                 // 页号
	binary.LittleEndian.PutUint16(pageContent[24:26], 17855)                // 页面类型：INDEX页面
	binary.LittleEndian.PutUint32(pageContent[34:38], idx.metadata.SpaceID) // 表空间ID

	// 页面头（56字节，从偏移38开始）
	pageHeaderOffset := 38
	binary.LittleEndian.PutUint16(pageContent[pageHeaderOffset+2:pageHeaderOffset+4], 2)                      // 记录数（infimum+supremum）
	binary.LittleEndian.PutUint16(pageContent[pageHeaderOffset+4:pageHeaderOffset+6], 112)                    // 堆顶指针
	binary.LittleEndian.PutUint16(pageContent[pageHeaderOffset+6:pageHeaderOffset+8], 2)                      // 堆中记录数
	binary.LittleEndian.PutUint16(pageContent[pageHeaderOffset+20:pageHeaderOffset+22], 0)                    // 页面级别
	binary.LittleEndian.PutUint64(pageContent[pageHeaderOffset+22:pageHeaderOffset+30], idx.metadata.IndexID) // 索引ID

	// Infimum和Supremum记录（26字节，从偏移94开始）
	infimumSupremumOffset := 94
	// Infimum记录（13字节）
	copy(pageContent[infimumSupremumOffset:infimumSupremumOffset+8], []byte("infimum\x00"))
	pageContent[infimumSupremumOffset+8] = 0x01                                                       // 记录头信息
	pageContent[infimumSupremumOffset+9] = 0x00                                                       // 记录头信息
	pageContent[infimumSupremumOffset+10] = 0x02                                                      // 记录类型：infimum
	binary.LittleEndian.PutUint16(pageContent[infimumSupremumOffset+11:infimumSupremumOffset+13], 13) // 下一记录偏移

	// Supremum记录（13字节）
	supremumOffset := infimumSupremumOffset + 13
	copy(pageContent[supremumOffset:supremumOffset+8], []byte("supremum"))
	pageContent[supremumOffset+8] = 0x01                                               // 记录头信息
	pageContent[supremumOffset+9] = 0x00                                               // 记录头信息
	pageContent[supremumOffset+10] = 0x03                                              // 记录类型：supremum
	binary.LittleEndian.PutUint16(pageContent[supremumOffset+11:supremumOffset+13], 0) // 下一记录偏移（最后一条）

	// 页面目录（最后8字节保留给文件尾）
	directoryOffset := pageSize - 8 - 4                                                                          // 页面目录在文件尾之前
	binary.LittleEndian.PutUint16(pageContent[directoryOffset:directoryOffset+2], uint16(infimumSupremumOffset)) // infimum位置
	binary.LittleEndian.PutUint16(pageContent[directoryOffset+2:directoryOffset+4], uint16(supremumOffset))      // supremum位置

	// 文件尾（8字节）
	trailerOffset := pageSize - 8
	binary.LittleEndian.PutUint32(pageContent[trailerOffset+4:trailerOffset+8], 0) // LSN低32位

	return pageContent
}

// SimpleRow 简单的Row实现，用于接口适配
type SimpleRow struct {
	data   []byte
	pageNo uint32
}

func (r *SimpleRow) Less(than basic.Row) bool {
	if r == nil || than == nil {
		return false
	}
	return bytes.Compare(r.data, than.ToByte()) < 0
}

func (r *SimpleRow) ToByte() []byte      { return r.data }
func (r *SimpleRow) IsInfimumRow() bool  { return false }
func (r *SimpleRow) IsSupremumRow() bool { return false }
func (r *SimpleRow) GetPageNumber() uint32 {
	if r == nil {
		return 0
	}
	return r.pageNo
}
func (r *SimpleRow) WriteWithNull(content []byte) {
	r.data = append(r.data, content...)
	r.data = append(r.data, 0)
}
func (r *SimpleRow) GetRowLength() uint16    { return uint16(len(r.data)) }
func (r *SimpleRow) GetHeaderLength() uint16 { return 5 }
func (r *SimpleRow) GetPrimaryKey() basic.Value {
	if r == nil {
		return basic.NewNull()
	}
	return basic.NewBytes(r.data)
}
func (r *SimpleRow) ReadValueByIndex(index int) basic.Value {
	if r == nil || index != 0 {
		return basic.NewNull()
	}
	return basic.NewBytes(r.data)
}
func (r *SimpleRow) GetFieldLength() int { return 1 }
func (r *SimpleRow) GetHeapNo() uint16 {
	if r == nil || len(r.data) < 5 {
		return 0
	}
	return binary.LittleEndian.Uint16(r.data[3:5])
}
func (r *SimpleRow) GetNOwned() byte {
	if r == nil || len(r.data) == 0 {
		return 0
	}
	return r.data[0]
}
func (r *SimpleRow) GetNextRowOffset() uint16 {
	if r == nil || len(r.data) < 3 {
		return 0
	}
	return binary.LittleEndian.Uint16(r.data[1:3])
}
func (r *SimpleRow) SetNextRowOffset(offset uint16) {
	r.ensureHeader()
	binary.LittleEndian.PutUint16(r.data[1:3], offset)
}
func (r *SimpleRow) SetHeapNo(heapNo uint16) {
	r.ensureHeader()
	binary.LittleEndian.PutUint16(r.data[3:5], heapNo)
}
func (r *SimpleRow) SetTransactionId(trxId uint64) {
	if len(r.data) < 13 {
		next := make([]byte, 13)
		copy(next, r.data)
		r.data = next
	}
	binary.LittleEndian.PutUint64(r.data[5:13], trxId)
}
func (r *SimpleRow) GetValueByColName(colName string) basic.Value {
	if r == nil {
		return basic.NewNull()
	}
	switch strings.ToLower(colName) {
	case "data", "value", "key":
		return basic.NewBytes(r.data)
	default:
		return basic.NewNull()
	}
}
func (r *SimpleRow) WriteBytesWithNullWithsPos(content []byte, index byte) {
	if r == nil {
		return
	}
	end := len(r.data)
	if int(index)+1 < end {
		end = int(index) + 1
	}
	r.data = append(append(append([]byte(nil), r.data[:end]...), content...), 0)
}
func (r *SimpleRow) SetNOwned(cnt byte) {
	r.ensureHeader()
	r.data[0] = cnt
}
func (r *SimpleRow) ToString() string {
	if r == nil {
		return ""
	}
	return string(r.data)
}

func (r *SimpleRow) ensureHeader() {
	if len(r.data) >= 5 {
		return
	}
	next := make([]byte, 5)
	copy(next, r.data)
	r.data = next
}

// deleteFromPage 从页面删除记录
func parsePersistentFreePageList(content []byte) []uint32 {
	if len(content) < enhancedBTreeFreeListOffset+len(enhancedBTreeFreeListMagic)+2 {
		return nil
	}
	offset := enhancedBTreeFreeListOffset
	if string(content[offset:offset+len(enhancedBTreeFreeListMagic)]) != string(enhancedBTreeFreeListMagic) {
		return nil
	}
	offset += len(enhancedBTreeFreeListMagic)
	count := int(binary.BigEndian.Uint16(content[offset : offset+2]))
	offset += 2
	freePages := make([]uint32, 0, count)
	for i := 0; i < count; i++ {
		if offset+4 > len(content) || offset+4 > enhancedBTreeRecordBlockOffset {
			return freePages
		}
		pageNo := binary.BigEndian.Uint32(content[offset : offset+4])
		offset += 4
		if pageNo != 0 && !uint32SliceContains(freePages, pageNo) {
			freePages = append(freePages, pageNo)
		}
	}
	return freePages
}

func uint32SliceContains(values []uint32, needle uint32) bool {
	for _, value := range values {
		if value == needle {
			return true
		}
	}
	return false
}

func parsePersistentIndexRecords(content []byte, pageNo uint32) ([]IndexRecord, error) {
	if len(content) < enhancedBTreeRecordBlockOffset+len(enhancedBTreeRecordBlockMagic)+2 {
		return nil, fmt.Errorf("index record block not present")
	}
	offset := enhancedBTreeRecordBlockOffset
	if string(content[offset:offset+len(enhancedBTreeRecordBlockMagic)]) != string(enhancedBTreeRecordBlockMagic) {
		return nil, fmt.Errorf("index record block magic not present")
	}
	offset += len(enhancedBTreeRecordBlockMagic)

	count := int(binary.BigEndian.Uint16(content[offset : offset+2]))
	offset += 2
	if count > (len(content)-offset)/9 {
		return nil, fmt.Errorf("invalid record count %d", count)
	}
	records := make([]IndexRecord, 0, count)
	for i := 0; i < count; i++ {
		if offset+9 > len(content) {
			return nil, fmt.Errorf("index record block entry %d header truncated", i)
		}
		deleted := content[offset] == 1
		offset++
		keyLen := int(binary.BigEndian.Uint32(content[offset : offset+4]))
		offset += 4
		valueLen := int(binary.BigEndian.Uint32(content[offset : offset+4]))
		offset += 4
		if keyLen < 0 || valueLen < 0 || offset+keyLen+valueLen > len(content) {
			return nil, fmt.Errorf("index record block entry %d value truncated", i)
		}
		key := append([]byte(nil), content[offset:offset+keyLen]...)
		offset += keyLen
		value := append([]byte(nil), content[offset:offset+valueLen]...)
		offset += valueLen
		records = append(records, IndexRecord{
			Key:        key,
			Value:      value,
			PageNo:     pageNo,
			SlotNo:     uint16(i),
			DeleteMark: deleted,
		})
	}
	return records, nil
}

// Call with mu held. Replace an existing version in place, including
// when the writer's original cached node was evicted during I/O.
func (idx *EnhancedBTreeIndex) cacheNodeLocked(page *BTreePage) {
	if idx.pageCache[page.PageNo] == nil {
		if len(idx.pageCache) >= max(1, int(idx.config.MaxCacheSize)) {
			idx.dropSnapshotLocked(idx.pageLoadOrder[0])
			delete(idx.pageCache, idx.pageLoadOrder[0])
			idx.pageLoadOrder = idx.pageLoadOrder[1:]
		}
		idx.pageLoadOrder = append(idx.pageLoadOrder, page.PageNo)
	}
	idx.pageCache[page.PageNo] = page
	if slot := idx.snapshotSlot(page.PageNo); slot != nil {
		slot.Store(page)
	}
}

// A bounded direct-mapped directory mirrors immutable cache entries. Slot
// zero is reserved for the fixed root. A collision only costs a cache miss.
func (idx *EnhancedBTreeIndex) snapshotSlot(no uint32) *atomic.Pointer[BTreePage] {
	if len(idx.snapshotSlots) == 0 {
		return nil
	}
	if no == idx.GetRootPageNo() {
		return &idx.snapshotSlots[0]
	}
	return &idx.snapshotSlots[1+int(no%uint32(len(idx.snapshotSlots)-1))]
}
func (idx *EnhancedBTreeIndex) dropSnapshotLocked(no uint32) {
	if slot := idx.snapshotSlot(no); slot != nil && slot.Load() == idx.pageCache[no] {
		slot.Store(nil)
	}
}

// compareKeys 比较键值
func (idx *EnhancedBTreeIndex) compareKeys(a, b []byte) int {
	return bytes.Compare(a, b)
}

// getFirstChildPageNo 获取第一个子页面号
func (idx *EnhancedBTreeIndex) getFirstChildPageNo(page *BTreePage) uint32 {
	if page == nil || len(page.Records) == 0 {
		return 0
	}
	firstChild := page.Records[0].Value
	if len(firstChild) < 4 {
		return 0
	}
	return binary.LittleEndian.Uint32(firstChild[:4])
}

// countNonZeroBytes 统计非零字节数量
func (idx *EnhancedBTreeIndex) countNonZeroBytes(data []byte) int {
	count := 0
	for _, b := range data {
		if b != 0 {
			count++
		}
	}
	return count
}

// getRecordCountFromPage 从页面头部获取记录数量
func (idx *EnhancedBTreeIndex) getRecordCountFromPage(content []byte) uint16 {
	if len(content) < 42 {
		return 0
	}
	// 页面头部偏移38，记录数量在偏移40-42
	return binary.LittleEndian.Uint16(content[40:42])
}
