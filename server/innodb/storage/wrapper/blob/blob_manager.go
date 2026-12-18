package blob

import (
	"crypto/rand"
	"fmt"
	"sync"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/store/pages"
)

/*
BlobManager BLOB页面管理器

核心功能：
1. BLOB页面分配
   - 从BLOB段分配页面
   - 链式页面管理
   - 页面复用机制

2. BLOB读写操作
   - 流式写入大字段
   - 部分读取支持
   - 并发访问控制

3. BLOB删除
   - 级联删除链式页面
   - 页面空间回收
   - 碎片整理

设计要点：
- 支持单页和多页BLOB
- 链式结构管理大BLOB
- 高效的空间回收
- 并发安全
*/

const (
	// BLOB分配阈值
	BlobInlineThreshold = 8000  // 小于8KB内联存储
	BlobPageThreshold   = 16318 // 单页BLOB阈值

	// BLOB页面数据大小
	BlobPageDataSize = 16318 // 每页可存储的BLOB数据大小
)

// SegmentPageAllocator allocates and frees pages inside a segment.
type SegmentPageAllocator interface {
	AllocatePage(segmentID uint32) (uint32, error)
	FreePage(segmentID uint32, pageNo uint32) error
}

// BlobStore reads and writes serialized blob pages.
type BlobStore interface {
	ReadPage(spaceID, pageNo uint32) ([]byte, error)
	WritePage(spaceID, pageNo uint32, data []byte) error
}

// BlobManager BLOB管理器
type BlobManager struct {
	sync.RWMutex

	// Narrow dependencies used by the pointer-based API.
	alloc SegmentPageAllocator
	store BlobStore

	// 段管理器引用（旧接口兼容）
	segmentManager basic.SegmentManager

	// 空间管理器引用（旧接口兼容）
	spaceManager basic.SpaceManager

	// BLOB索引：BlobID -> FirstPageNo
	blobIndex map[uint64]uint32

	// BLOB元数据
	blobMeta   map[uint64]*BlobMetadata
	nextBlobID uint64

	// 统计信息
	stats *BlobStats
}

// BlobMetadata BLOB元数据
type BlobMetadata struct {
	BlobID    uint64 // BLOB ID
	TotalSize uint32 // 总大小
	PageCount uint32 // 页面数量
	FirstPage uint32 // 第一个页面号
	LastPage  uint32 // 最后一个页面号
	SegmentID uint32 // 所属段ID
	Created   int64  // 创建时间
}

// BlobStats BLOB统计信息
type BlobStats struct {
	sync.RWMutex

	TotalBlobs      uint64 // 总BLOB数
	TotalPages      uint64 // 总页面数
	TotalSize       uint64 // 总大小（字节）
	InlineBlobs     uint64 // 内联BLOB数
	SinglePageBlobs uint64 // 单页BLOB数
	MultiPageBlobs  uint64 // 多页BLOB数

	AllocatedPages uint64 // 已分配页面数
	FreedPages     uint64 // 已释放页面数
	ReclaimedSpace uint64 // 回收的空间（字节）
}

// BlobChain BLOB页面链
type BlobChain struct {
	Pages    []*pages.BlobPage // 页面列表
	PageNos  []uint32          // 页面号列表
	TotalLen uint32            // 总长度
}

// NewBlobManager 创建BLOB管理器
func NewBlobManager(alloc SegmentPageAllocator, store BlobStore) *BlobManager {
	return &BlobManager{
		alloc:      alloc,
		store:      store,
		blobIndex:  make(map[uint64]uint32),
		blobMeta:   make(map[uint64]*BlobMetadata),
		nextBlobID: 1,
		stats:      &BlobStats{},
	}
}

// WriteBlob stores data in a chain of blob pages and returns its pointer.
// Unlike AllocateBlob there is no inline-size threshold: callers decide
// whether the value belongs on the overflow chain.
func (bm *BlobManager) WriteBlob(spaceID, segmentID uint32, data []byte) (basic.OffPageRef, error) {
	if bm.alloc == nil || bm.store == nil {
		return basic.OffPageRef{}, fmt.Errorf("blob manager is not configured")
	}
	if len(data) == 0 {
		return basic.OffPageRef{}, fmt.Errorf("blob data is empty")
	}

	// File flush LSN is only meaningful on the tablespace header. On
	// overflow pages this field distinguishes successive allocations of
	// identical data at the same physical addresses.
	var generation [8]byte
	if _, err := rand.Read(generation[:]); err != nil {
		return basic.OffPageRef{}, err
	}
	pageCount := (len(data) + BlobPageDataSize - 1) / BlobPageDataSize
	pageNos := make([]uint32, 0, pageCount)
	for i := 0; i < pageCount; i++ {
		pageNo, err := bm.alloc.AllocatePage(segmentID)
		if err != nil {
			bm.freeAllocatedPages(segmentID, pageNos)
			return basic.OffPageRef{}, fmt.Errorf("allocate blob page %d: %w", i, err)
		}
		pageNos = append(pageNos, pageNo)
	}

	batch, grouped := bm.store.(interface {
		WritePageGroup(uint32, map[uint32][]byte) error
	})
	var images map[uint32][]byte
	if grouped {
		images = make(map[uint32][]byte, len(pageNos))
	}
	for i, pageNo := range pageNos {
		next := uint32(0)
		if i+1 < len(pageNos) {
			next = pageNos[i+1]
		}
		offset := i * BlobPageDataSize
		end := offset + BlobPageDataSize
		if end > len(data) {
			end = len(data)
		}
		page := pages.NewBlobPage(spaceID, pageNo, uint64(segmentID))
		page.FileHeader.FilePageFileFlushLSN = generation
		if err := page.SetBlobData(data[offset:end], uint32(len(data)), uint32(offset), next); err != nil {
			bm.freeAllocatedPages(segmentID, pageNos)
			return basic.OffPageRef{}, fmt.Errorf("set blob data on page %d: %w", pageNo, err)
		}
		if grouped {
			images[pageNo] = page.Serialize()
			continue
		}
		if err := bm.store.WritePage(spaceID, pageNo, page.Serialize()); err != nil {
			bm.freeAllocatedPages(segmentID, pageNos)
			return basic.OffPageRef{}, fmt.Errorf("write blob page %d: %w", pageNo, err)
		}
	}

	if grouped {
		if err := batch.WritePageGroup(spaceID, images); err != nil {
			bm.freeAllocatedPages(segmentID, pageNos)
			return basic.OffPageRef{}, fmt.Errorf("write blob page group: %w", err)
		}
	}
	bm.Lock()
	bm.stats.TotalBlobs++
	bm.stats.TotalPages += uint64(pageCount)
	bm.stats.TotalSize += uint64(len(data))
	bm.stats.AllocatedPages += uint64(pageCount)
	if pageCount == 1 {
		bm.stats.SinglePageBlobs++
	} else {
		bm.stats.MultiPageBlobs++
	}
	bm.Unlock()

	return basic.OffPageRef{
		SpaceID: spaceID,
		PageNo:  pageNos[0],
		Offset:  0,
		Length:  uint64(len(data)),
	}, nil
}

// ReadBlobByPointer reads offset/length bytes from the page chain that ref
// points at. length 0 means "through the end of the blob".
func (bm *BlobManager) ReadBlobByPointer(ref basic.OffPageRef, offset, length uint32) ([]byte, error) {
	if bm.store == nil {
		return nil, fmt.Errorf("blob manager is not configured")
	}
	if ref.Length > uint64(^uint32(0)) {
		return nil, fmt.Errorf("blob length %d exceeds 32-bit range", ref.Length)
	}
	total := uint32(ref.Length)
	if offset > total {
		return nil, fmt.Errorf("offset %d exceeds blob size %d", offset, total)
	}
	end := total
	if length > 0 && uint64(offset)+uint64(length) < uint64(total) {
		end = offset + length
	}
	if offset == end {
		return []byte{}, nil
	}

	collected := make([]byte, 0, end)
	pageNo := ref.PageNo
	for pageNo != 0 && uint32(len(collected)) < end {
		page, err := bm.loadBlobPage(ref.SpaceID, pageNo)
		if err != nil {
			return nil, err
		}
		collected = append(collected, page.GetBlobData()...)
		pageNo = page.GetNextPageNo()
	}
	if uint32(len(collected)) < end {
		return nil, fmt.Errorf("blob page chain truncated: read %d bytes, want %d", len(collected), end)
	}
	return collected[offset:end], nil
}

// FreeBlob releases every page in the chain starting at ref.PageNo.
func (bm *BlobManager) FreeBlob(ref basic.OffPageRef) error {
	if bm.alloc == nil || bm.store == nil {
		return fmt.Errorf("blob manager is not configured")
	}

	var firstErr error
	pageNo := ref.PageNo
	seen := make(map[uint32]struct{})
	for pageNo != 0 {
		if _, ok := seen[pageNo]; ok {
			return fmt.Errorf("blob page chain loops at page %d", pageNo)
		}
		seen[pageNo] = struct{}{}

		page, err := bm.loadBlobPage(ref.SpaceID, pageNo)
		if err != nil {
			return err
		}
		next := page.GetNextPageNo()
		if err := bm.alloc.FreePage(uint32(page.BlobHeader.SegmentID), pageNo); err != nil && firstErr == nil {
			firstErr = err
		}
		pageNo = next
	}
	return firstErr
}

func (bm *BlobManager) loadBlobPage(spaceID, pageNo uint32) (*pages.BlobPage, error) {
	data, err := bm.store.ReadPage(spaceID, pageNo)
	if err != nil {
		return nil, fmt.Errorf("read blob page %d: %w", pageNo, err)
	}
	page := pages.NewBlobPage(spaceID, pageNo, 0)
	if err := page.Deserialize(data); err != nil {
		return nil, fmt.Errorf("deserialize blob page %d: %w", pageNo, err)
	}
	return page, nil
}

func (bm *BlobManager) freeAllocatedPages(segmentID uint32, pageNos []uint32) {
	for _, pageNo := range pageNos {
		_ = bm.alloc.FreePage(segmentID, pageNo)
	}
}

// AllocateBlob 分配BLOB存储
func (bm *BlobManager) AllocateBlob(segmentID uint32, data []byte) (uint64, uint32, error) {
	bm.Lock()
	defer bm.Unlock()

	if bm.segmentManager == nil || bm.spaceManager == nil {
		return 0, 0, fmt.Errorf("legacy blob allocation requires segment and space managers")
	}

	dataSize := uint32(len(data))

	// 检查是否需要BLOB存储
	if dataSize < BlobInlineThreshold {
		// 小于阈值，建议内联存储（返回特殊标识）
		bm.stats.InlineBlobs++
		return 0, 0, fmt.Errorf("data size %d below threshold, use inline storage", dataSize)
	}

	// 生成BLOB ID
	blobID := bm.generateBlobID()

	// 计算需要的页面数
	pageCount := (dataSize + BlobPageDataSize - 1) / BlobPageDataSize

	// 分配页面链
	chain, err := bm.allocateBlobChain(segmentID, dataSize, pageCount)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to allocate blob chain: %v", err)
	}

	// 写入数据到页面链
	if err := bm.writeBlobData(chain, data); err != nil {
		// 回滚：释放已分配的页面
		bm.freeBlobChain(chain)
		return 0, 0, fmt.Errorf("failed to write blob data: %v", err)
	}

	// 保存元数据
	meta := &BlobMetadata{
		BlobID:    blobID,
		TotalSize: dataSize,
		PageCount: pageCount,
		FirstPage: chain.PageNos[0],
		LastPage:  chain.PageNos[len(chain.PageNos)-1],
		SegmentID: segmentID,
		Created:   getCurrentTimestamp(),
	}

	bm.blobIndex[blobID] = chain.PageNos[0]
	bm.blobMeta[blobID] = meta

	// 更新统计
	bm.stats.TotalBlobs++
	bm.stats.TotalPages += uint64(pageCount)
	bm.stats.TotalSize += uint64(dataSize)
	bm.stats.AllocatedPages += uint64(pageCount)

	if pageCount == 1 {
		bm.stats.SinglePageBlobs++
	} else {
		bm.stats.MultiPageBlobs++
	}

	return blobID, chain.PageNos[0], nil
}

// ReadBlob 读取完整BLOB数据
func (bm *BlobManager) ReadBlob(blobID uint64) ([]byte, error) {
	bm.RLock()
	defer bm.RUnlock()

	// 获取元数据
	meta, exists := bm.blobMeta[blobID]
	if !exists {
		return nil, fmt.Errorf("blob %d not found", blobID)
	}

	// 读取页面链
	chain, err := bm.readBlobChain(meta.SegmentID, meta.FirstPage, meta.TotalSize)
	if err != nil {
		return nil, fmt.Errorf("failed to read blob chain: %v", err)
	}

	// 提取数据
	data := make([]byte, 0, meta.TotalSize)
	for _, page := range chain.Pages {
		data = append(data, page.GetBlobData()...)
	}
	if uint32(len(data)) < meta.TotalSize {
		return nil, fmt.Errorf("blob %d is truncated: read %d bytes, want %d", blobID, len(data), meta.TotalSize)
	}

	return data[:meta.TotalSize], nil
}

// ReadBlobPartial 部分读取BLOB数据
func (bm *BlobManager) ReadBlobPartial(blobID uint64, offset, length uint32) ([]byte, error) {
	bm.RLock()
	defer bm.RUnlock()

	// 获取元数据
	meta, exists := bm.blobMeta[blobID]
	if !exists {
		return nil, fmt.Errorf("blob %d not found", blobID)
	}

	// 验证范围
	if offset > meta.TotalSize {
		return nil, fmt.Errorf("offset %d exceeds blob size %d", offset, meta.TotalSize)
	}
	if length == 0 || offset == meta.TotalSize {
		return []byte{}, nil
	}

	// 调整长度
	if length > meta.TotalSize-offset {
		length = meta.TotalSize - offset
	}

	// 计算起始和结束页面
	startPageIdx := offset / BlobPageDataSize
	endPageIdx := (offset + length - 1) / BlobPageDataSize

	// 读取需要的页面
	data := make([]byte, 0, length)
	currentPage := meta.FirstPage

	for i := uint32(0); i <= endPageIdx && currentPage != 0; i++ {
		page, err := bm.readBlobPage(meta.SegmentID, currentPage)
		if err != nil {
			return nil, err
		}

		if i >= startPageIdx {
			pageData := page.GetBlobData()

			// 计算当前页面的读取范围
			pageOffset := uint32(0)
			pageLength := uint32(len(pageData))

			if i == startPageIdx {
				pageOffset = offset % BlobPageDataSize
			}

			if i == endPageIdx {
				pageLength = ((offset + length - 1) % BlobPageDataSize) + 1 - pageOffset
			} else {
				pageLength = pageLength - pageOffset
			}

			data = append(data, pageData[pageOffset:pageOffset+pageLength]...)
		}

		currentPage = page.GetNextPageNo()
	}

	return data, nil
}

// DeleteBlob 删除BLOB（级联删除所有页面）
func (bm *BlobManager) DeleteBlob(blobID uint64) error {
	bm.Lock()
	defer bm.Unlock()

	// 获取元数据
	meta, exists := bm.blobMeta[blobID]
	if !exists {
		return fmt.Errorf("blob %d not found", blobID)
	}

	// 读取页面链以获取所有页面号
	chain, err := bm.readBlobChain(meta.SegmentID, meta.FirstPage, meta.TotalSize)
	if err != nil {
		return fmt.Errorf("failed to read blob chain for deletion: %v", err)
	}

	// 释放所有页面
	if err := bm.freeBlobChain(chain); err != nil {
		return fmt.Errorf("failed to free blob chain: %v", err)
	}

	// 删除元数据
	delete(bm.blobIndex, blobID)
	delete(bm.blobMeta, blobID)

	// 更新统计
	bm.stats.TotalBlobs--
	bm.stats.TotalPages -= uint64(meta.PageCount)
	bm.stats.TotalSize -= uint64(meta.TotalSize)
	bm.stats.FreedPages += uint64(meta.PageCount)
	bm.stats.ReclaimedSpace += uint64(meta.TotalSize)

	return nil
}

// allocateBlobChain 分配BLOB页面链
func (bm *BlobManager) allocateBlobChain(segmentID uint32, totalSize, pageCount uint32) (*BlobChain, error) {
	chain := &BlobChain{
		Pages:    make([]*pages.BlobPage, 0, pageCount),
		PageNos:  make([]uint32, 0, pageCount),
		TotalLen: totalSize,
	}

	for i := uint32(0); i < pageCount; i++ {
		// 从段分配页面
		pageNo, err := bm.segmentManager.AllocatePage(segmentID)
		if err != nil {
			// 分配失败，回滚已分配的页面
			bm.freeBlobChain(chain)
			return nil, fmt.Errorf("failed to allocate page %d: %v", i, err)
		}

		// 创建BLOB页面
		page := pages.NewBlobPage(0, pageNo, uint64(segmentID))

		// 设置链接
		if i < pageCount-1 {
			// 不是最后一页，设置下一页指针（将在实际分配下一页后更新）
			page.BlobHeader.NextPage = 0 // 临时设为0
		} else {
			// 最后一页
			page.BlobHeader.NextPage = 0
		}

		chain.Pages = append(chain.Pages, page)
		chain.PageNos = append(chain.PageNos, pageNo)
	}

	// 更新页面链接
	for i := 0; i < len(chain.Pages)-1; i++ {
		chain.Pages[i].BlobHeader.NextPage = chain.PageNos[i+1]
	}

	return chain, nil
}

// writeBlobData 写入BLOB数据到页面链
func (bm *BlobManager) writeBlobData(chain *BlobChain, data []byte) error {
	spaceID, err := bm.segmentSpaceID(uint32(chain.Pages[0].BlobHeader.SegmentID))
	if err != nil {
		return err
	}
	space, err := bm.spaceManager.GetTableSpace(spaceID)
	if err != nil {
		return fmt.Errorf("failed to get table space %d: %v", spaceID, err)
	}

	offset := uint32(0)

	for i, page := range chain.Pages {
		// 计算当前页面要写入的数据量
		remaining := chain.TotalLen - offset
		pageDataSize := BlobPageDataSize
		if remaining < BlobPageDataSize {
			pageDataSize = int(remaining)
		}

		// 设置BLOB数据
		pageData := data[offset : offset+uint32(pageDataSize)]
		err := page.SetBlobData(pageData, chain.TotalLen, offset, page.BlobHeader.NextPage)
		if err != nil {
			return fmt.Errorf("failed to set blob data on page %d: %v", i, err)
		}

		// 持久化页面（这里需要与存储层集成）
		// 直接落盘：按空间页号写入对应页
		space.FlushToDisk(page.FileHeader.GetCurrentPageOffset(), page.Serialize())

		offset += uint32(pageDataSize)
	}

	return nil
}

// readBlobChain 读取BLOB页面链
func (bm *BlobManager) readBlobChain(segmentID uint32, firstPageNo, totalSize uint32) (*BlobChain, error) {
	chain := &BlobChain{
		Pages:    make([]*pages.BlobPage, 0),
		PageNos:  make([]uint32, 0),
		TotalLen: totalSize,
	}

	currentPageNo := firstPageNo

	for currentPageNo != 0 {
		page, err := bm.readBlobPage(segmentID, currentPageNo)
		if err != nil {
			return nil, fmt.Errorf("failed to read blob page %d: %v", currentPageNo, err)
		}

		chain.Pages = append(chain.Pages, page)
		chain.PageNos = append(chain.PageNos, currentPageNo)

		currentPageNo = page.GetNextPageNo()

		// 防止无限循环
		if len(chain.Pages) > 10000 {
			return nil, fmt.Errorf("blob chain too long, possible corruption")
		}
	}

	return chain, nil
}

// readBlobPage 读取单个BLOB页面
func (bm *BlobManager) readBlobPage(segmentID, pageNo uint32) (*pages.BlobPage, error) {
	spaceID, err := bm.segmentSpaceID(segmentID)
	if err != nil {
		return nil, err
	}
	space, err := bm.spaceManager.GetTableSpace(spaceID)
	if err != nil {
		return nil, fmt.Errorf("failed to get table space %d: %v", spaceID, err)
	}

	pageData, err := space.LoadPageByPageNumber(pageNo)
	if err != nil {
		return nil, fmt.Errorf("failed to load blob page %d: %v", pageNo, err)
	}

	page := pages.NewBlobPage(0, pageNo, 0)
	if err := page.Deserialize(pageData); err != nil {
		return nil, fmt.Errorf("failed to deserialize blob page %d: %v", pageNo, err)
	}

	return page, nil
}

// freeBlobChain 释放BLOB页面链
func (bm *BlobManager) freeBlobChain(chain *BlobChain) error {
	for i, pageNo := range chain.PageNos {
		// 从段释放页面
		page := chain.Pages[i]
		err := bm.segmentManager.FreePage(uint32(page.BlobHeader.SegmentID), pageNo)
		if err != nil {
			// 记录错误但继续释放其他页面
			fmt.Printf("Warning: failed to free blob page %d: %v\n", pageNo, err)
		}
	}
	return nil
}

// generateBlobID 生成BLOB ID
func (bm *BlobManager) generateBlobID() uint64 {
	if bm.nextBlobID == 0 {
		bm.nextBlobID = 1
	}
	for {
		id := bm.nextBlobID
		bm.nextBlobID++
		if _, exists := bm.blobMeta[id]; !exists {
			return id
		}
	}
}

func (bm *BlobManager) segmentSpaceID(segmentID uint32) (uint32, error) {
	if bm.segmentManager == nil {
		return 0, fmt.Errorf("segment manager is not configured")
	}
	info, err := bm.segmentManager.GetSegmentInfo(0, segmentID)
	if err != nil {
		return 0, fmt.Errorf("failed to resolve segment %d tablespace: %v", segmentID, err)
	}
	return info.SpaceID, nil
}

// getCurrentTimestamp 获取当前时间戳
func getCurrentTimestamp() int64 {
	return time.Now().Unix()
}

// GetStats 获取统计信息
func (bm *BlobManager) GetStats() *BlobStats {
	bm.stats.RLock()
	defer bm.stats.RUnlock()

	statsCopy := *bm.stats
	return &statsCopy
}

// GetBlobMetadata 获取BLOB元数据
func (bm *BlobManager) GetBlobMetadata(blobID uint64) (*BlobMetadata, error) {
	bm.RLock()
	defer bm.RUnlock()

	meta, exists := bm.blobMeta[blobID]
	if !exists {
		return nil, fmt.Errorf("blob %d not found", blobID)
	}

	// 返回副本
	metaCopy := *meta
	return &metaCopy, nil
}
