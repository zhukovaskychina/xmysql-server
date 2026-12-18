package manager

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/util"
)

// EnhancedBTreeAdapter 适配器，让 EnhancedBTreeManager 兼容 basic.BPlusTreeManager 接口
type EnhancedBTreeAdapter struct {
	online          atomic.Pointer[OnlineIndexBuild]
	enhancedManager *EnhancedBTreeManager
	defaultIndexID  uint64 // 默认索引ID，用于兼容旧接口
	spaceID         uint32 // 表空间ID
	rootPageNo      uint32 // 根页号
}

// NewEnhancedBTreeAdapter 创建增强版B+树适配器
func NewEnhancedBTreeAdapter(storageManager *StorageManager, config *BTreeConfig) *EnhancedBTreeAdapter {
	enhancedManager := NewEnhancedBTreeManager(storageManager, config)

	return &EnhancedBTreeAdapter{
		enhancedManager: enhancedManager,
		defaultIndexID:  1, // 默认使用索引ID 1
	}
}

// Init 初始化，从rootPage开始建立树结构
func (adapter *EnhancedBTreeAdapter) Init(ctx context.Context, spaceId uint32, rootPage uint32) error {
	adapter.spaceID = spaceId
	adapter.rootPageNo = rootPage

	// 创建默认索引元信息
	metadata := &IndexMetadata{
		IndexID:    adapter.defaultIndexID,
		TableID:    1, // 默认表ID
		SpaceID:    spaceId,
		RootPageNo: rootPage,
		IndexName:  "PRIMARY",
		IndexType:  IndexTypePrimary,
		IndexState: EnhancedIndexStateBuilding,
		Columns: []IndexColumn{
			{
				ColumnName: "id",
				ColumnPos:  0,
				KeyLength:  8,
				IsDesc:     false,
			},
		},
		KeyLength: 8,
	}

	// 检查索引是否已存在
	existingIndex, err := adapter.enhancedManager.GetIndex(adapter.defaultIndexID)
	if err == nil && existingIndex != nil {
		// 索引已存在，直接返回
		return nil
	}

	if rootPage != 0 {
		metadata.IndexState = EnhancedIndexStateActive
		metadata.IsLoaded = true
		metadata.RootPageNo = rootPage
		index := NewEnhancedBTreeIndex(metadata, adapter.enhancedManager.storageManager, adapter.enhancedManager.config)
		if err := adapter.enhancedManager.metadataManager.RegisterIndex(metadata); err == nil {
			if err := index.LoadFromStorage(ctx); err != nil {
				_ = adapter.enhancedManager.metadataManager.RemoveIndex(metadata.IndexID)
				return fmt.Errorf("open clustered root %d: %w", rootPage, err)
			} else {
				adapter.enhancedManager.mu.Lock()
				adapter.enhancedManager.loadedIndexes[metadata.IndexID] = index
				adapter.enhancedManager.publishSoleIndexLocked()
				adapter.enhancedManager.indexLoadOrder = append(adapter.enhancedManager.indexLoadOrder, metadata.IndexID)
				adapter.enhancedManager.mu.Unlock()
				return nil
			}
		}
	}

	// 创建新索引
	_, err = adapter.enhancedManager.CreateIndex(ctx, metadata)
	if err != nil {
		return fmt.Errorf("failed to create default index: %v", err)
	}
	adapter.rootPageNo = metadata.RootPageNo

	return nil
}

// RootPageNo returns the current root page selected during Init.
func (adapter *EnhancedBTreeAdapter) RootPageNo() uint32 {
	if adapter == nil {
		return 0
	}
	return adapter.rootPageNo
}

// Reset replaces the default clustered index with a fresh empty root without
// tearing down the manager or its background workers.
func (adapter *EnhancedBTreeAdapter) Reset(ctx context.Context) (uint32, error) {
	if adapter == nil || adapter.enhancedManager == nil {
		return 0, fmt.Errorf("btree adapter is not initialized")
	}
	manager := adapter.enhancedManager
	metadata, err := manager.metadataManager.GetIndexMetadata(adapter.defaultIndexID)
	if err != nil {
		return 0, err
	}
	if current, getErr := manager.GetIndex(adapter.defaultIndexID); getErr == nil && current != nil {
		if err := current.Flush(ctx); err != nil {
			return 0, fmt.Errorf("flush current index before reset failed: %v", err)
		}
	}
	rootPageNo, err := manager.allocateRootPage(ctx, adapter.spaceID)
	if err != nil {
		return 0, err
	}
	metadata.RootPageNo = rootPageNo
	metadata.RecordCount = 0
	metadata.PageCount = 1
	metadata.IndexState = EnhancedIndexStateBuilding
	metadata.IsLoaded = true
	fresh := NewEnhancedBTreeIndex(metadata, manager.storageManager, manager.config)
	if err := fresh.InitializeEmptyIndex(ctx); err != nil {
		return 0, err
	}
	manager.mu.Lock()
	manager.loadedIndexes[adapter.defaultIndexID] = fresh
	manager.publishSoleIndexLocked()
	if len(manager.indexLoadOrder) == 0 || manager.indexLoadOrder[len(manager.indexLoadOrder)-1] != adapter.defaultIndexID {
		manager.indexLoadOrder = append(manager.indexLoadOrder, adapter.defaultIndexID)
	}
	manager.mu.Unlock()
	metadata.IndexState = EnhancedIndexStateActive
	adapter.rootPageNo = rootPageNo
	return rootPageNo, nil
}

// GetAllLeafPages 遍历所有叶子页号
func (adapter *EnhancedBTreeAdapter) GetAllLeafPages(ctx context.Context) ([]uint32, error) {
	index, err := adapter.enhancedManager.GetIndex(adapter.defaultIndexID)
	if err != nil {
		return nil, fmt.Errorf("failed to get index: %v", err)
	}

	enhancedIndex, ok := index.(*EnhancedBTreeIndex)
	if !ok {
		return nil, fmt.Errorf("invalid index type")
	}

	return enhancedIndex.GetAllLeafPages(ctx)
}

// Search 查找一个主键，返回所在页号和记录槽位
func (adapter *EnhancedBTreeAdapter) Search(ctx context.Context, key interface{}) (uint32, int, error) {
	// 将 interface{} 类型的 key 转换为 []byte
	keyBytes, err := adapter.convertKeyToBytes(key)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to convert key: %v", err)
	}

	record, err := adapter.enhancedManager.Search(ctx, adapter.defaultIndexID, keyBytes)
	if err != nil {
		return 0, 0, err
	}

	return record.PageNo, int(record.SlotNo), nil
}

// Insert 插入一个键值对
func (adapter *EnhancedBTreeAdapter) Insert(ctx context.Context, key interface{}, value []byte) error {
	// 将 interface{} 类型的 key 转换为 []byte
	keyBytes, err := adapter.convertKeyToBytes(key)
	if err != nil {
		return fmt.Errorf("failed to convert key: %v", err)
	}

	if err := adapter.enhancedManager.Insert(ctx, adapter.defaultIndexID, keyBytes, value); err != nil {
		return err
	}
	if b := adapter.online.Load(); b != nil {
		b.changed(keyBytes)
	}
	return nil
}

// Delete 删除一个键值对
func (adapter *EnhancedBTreeAdapter) Delete(ctx context.Context, key interface{}) error {
	keyBytes, err := adapter.convertKeyToBytes(key)
	if err != nil {
		return fmt.Errorf("failed to convert key: %v", err)
	}

	if err := adapter.enhancedManager.Delete(ctx, adapter.defaultIndexID, keyBytes); err != nil {
		return err
	}
	if b := adapter.online.Load(); b != nil {
		b.changed(keyBytes)
	}
	return nil
}

// RangeSearch 范围查询
func (adapter *EnhancedBTreeAdapter) RangeSearch(ctx context.Context, startKey, endKey interface{}) ([]basic.Row, error) {
	// 将 interface{} 类型的 key 转换为 []byte
	startKeyBytes, err := adapter.convertKeyToBytes(startKey)
	if err != nil {
		return nil, fmt.Errorf("failed to convert start key: %v", err)
	}

	endKeyBytes, err := adapter.convertKeyToBytes(endKey)
	if err != nil {
		return nil, fmt.Errorf("failed to convert end key: %v", err)
	}

	records, err := adapter.enhancedManager.RangeSearch(ctx, adapter.defaultIndexID, startKeyBytes, endKeyBytes)
	if err != nil {
		return nil, err
	}

	// 将 IndexRecord 转换为 basic.Row
	var rows []basic.Row
	for _, record := range records {
		row := &IndexRecordRowAdapter{
			record: &record,
		}
		rows = append(rows, row)
	}

	return rows, nil
}

// FullScan 顺序扫描默认索引的全部未删除记录。
func (adapter *EnhancedBTreeAdapter) FullScan(ctx context.Context) ([]basic.Row, error) {
	index, err := adapter.enhancedManager.GetIndex(adapter.defaultIndexID)
	if err != nil {
		return nil, fmt.Errorf("failed to get index: %v", err)
	}

	enhancedIndex, ok := index.(*EnhancedBTreeIndex)
	if !ok {
		return nil, fmt.Errorf("invalid index type")
	}

	return readTreeScan(enhancedIndex, func() ([]basic.Row, error) {
		firstLeafPageNo, err := enhancedIndex.getFirstLeafPage(ctx)
		if err != nil {
			return nil, err
		}

		rows := make([]basic.Row, 0)
		currentPageNo := firstLeafPageNo
		seen := map[uint32]bool{}
		for currentPageNo != 0 {
			if seen[currentPageNo] {
				return nil, fmt.Errorf("leaf chain cycle at %d", currentPageNo)
			}
			seen[currentPageNo] = true
			page, err := enhancedIndex.GetPage(ctx, currentPageNo)
			if err != nil {
				return nil, err
			}
			enhancedIndex.storageManager.GetBufferPoolManager().prefetchLeaf(enhancedIndex.metadata.SpaceID, page.NextPage)
			for idx := range page.Records {
				record := page.Records[idx]
				if record.DeleteMark {
					continue
				}
				recordCopy := record
				row := &IndexRecordRowAdapter{record: &recordCopy}
				rows = append(rows, row)
			}
			currentPageNo = page.NextPage
		}
		return rows, nil
	})
}

// GetFirstLeafPage 获取第一个叶子节点
func (adapter *EnhancedBTreeAdapter) GetFirstLeafPage(ctx context.Context) (uint32, error) {
	index, err := adapter.enhancedManager.GetIndex(adapter.defaultIndexID)
	if err != nil {
		return 0, fmt.Errorf("failed to get index: %v", err)
	}

	enhancedIndex, ok := index.(*EnhancedBTreeIndex)
	if !ok {
		return 0, fmt.Errorf("invalid index type")
	}

	return enhancedIndex.GetFirstLeafPage(ctx)
}

// CheckConsistency validates the default clustered index exposed through the
// legacy BPlusTreeManager adapter. This keeps CHECK TABLE on the same durable
// index path as normal scans instead of treating a successful row count as a
// complete structural check.
func (adapter *EnhancedBTreeAdapter) CheckConsistency(ctx context.Context) error {
	if adapter == nil || adapter.enhancedManager == nil {
		return fmt.Errorf("enhanced btree manager is not initialized")
	}
	index, err := adapter.enhancedManager.GetIndex(adapter.defaultIndexID)
	if err != nil {
		return fmt.Errorf("get default index for consistency check: %w", err)
	}
	if index == nil {
		return fmt.Errorf("default index is not initialized")
	}
	if err := index.CheckConsistency(ctx); err != nil {
		return fmt.Errorf("check default index consistency: %w", err)
	}
	return nil
}

// convertKeyToBytes 将 interface{} 类型的 key 转换为 []byte
func (adapter *EnhancedBTreeAdapter) convertKeyToBytes(key interface{}) ([]byte, error) {
	switch v := key.(type) {
	case []byte:
		return v, nil
	case string:
		return []byte(v), nil
	case int:
		return []byte(fmt.Sprintf("%d", v)), nil
	case int32:
		return []byte(fmt.Sprintf("%d", v)), nil
	case int64:
		return []byte(fmt.Sprintf("%d", v)), nil
	case uint32:
		return []byte(fmt.Sprintf("%d", v)), nil
	case uint64:
		return []byte(fmt.Sprintf("%d", v)), nil
	case float32:
		return []byte(fmt.Sprintf("%f", v)), nil
	case float64:
		return []byte(fmt.Sprintf("%f", v)), nil
	default:
		return []byte(fmt.Sprintf("%v", v)), nil
	}
}

// IndexRecordRowAdapter 将 IndexRecord 适配为 basic.Row 接口
type IndexRecordRowAdapter struct {
	record *IndexRecord
}

func (r *IndexRecordRowAdapter) Less(than basic.Row) bool {
	if r == nil || r.record == nil || than == nil {
		return false
	}
	return bytes.Compare(r.record.Key, than.GetPrimaryKey().Bytes()) < 0
}

func (r *IndexRecordRowAdapter) ToByte() []byte {
	if r.record != nil {
		return r.record.Value
	}
	return nil
}

func (r *IndexRecordRowAdapter) IsInfimumRow() bool {
	return false
}

func (r *IndexRecordRowAdapter) IsSupremumRow() bool {
	return false
}

func (r *IndexRecordRowAdapter) GetPageNumber() uint32 {
	if r.record != nil {
		return r.record.PageNo
	}
	return 0
}

func (r *IndexRecordRowAdapter) WriteWithNull(content []byte) {
	if r.record == nil {
		return
	}
	r.record.Value = util.WriteWithNull(r.record.Value, content)
}

func (r *IndexRecordRowAdapter) WriteBytesWithNullWithsPos(content []byte, index byte) {
	if r.record == nil {
		return
	}
	r.record.Value = util.WriteWithNull(r.record.Value, content)
}

func (r *IndexRecordRowAdapter) GetRowLength() uint16 {
	if r.record != nil {
		return uint16(len(r.record.Value))
	}
	return 0
}

func (r *IndexRecordRowAdapter) GetHeaderLength() uint16 {
	// IndexRecord 没有单独的头部信息
	return 0
}

func (r *IndexRecordRowAdapter) GetPrimaryKey() basic.Value {
	if r.record == nil {
		return basic.NewNull()
	}
	return basic.NewBytes(r.record.Key)
}

func (r *IndexRecordRowAdapter) GetFieldLength() int {
	return 1 // 简化实现
}

func (r *IndexRecordRowAdapter) ReadValueByIndex(index int) basic.Value {
	if r.record == nil {
		return basic.NewNull()
	}
	if index == 0 {
		return basic.NewBytes(r.record.Value)
	}
	return basic.NewNull()
}

func (r *IndexRecordRowAdapter) SetNOwned(cnt byte) {
	// IndexRecord 不维护该信息，忽略
}

func (r *IndexRecordRowAdapter) GetNOwned() byte {
	return 0
}

func (r *IndexRecordRowAdapter) GetNextRowOffset() uint16 {
	return 0
}

func (r *IndexRecordRowAdapter) SetNextRowOffset(offset uint16) {
	// IndexRecord 不维护该信息，忽略
}

func (r *IndexRecordRowAdapter) GetHeapNo() uint16 {
	return 0
}

func (r *IndexRecordRowAdapter) SetHeapNo(heapNo uint16) {
	// IndexRecord 不维护该信息，忽略
}

func (r *IndexRecordRowAdapter) SetTransactionId(trxId uint64) {
	if r.record != nil {
		r.record.TxnID = trxId
	}
}

func (r *IndexRecordRowAdapter) GetValueByColName(colName string) basic.Value {
	if r.record == nil {
		return basic.NewNull()
	}
	switch colName {
	case "key", "KEY":
		return basic.NewBytes(r.record.Key)
	case "value", "VALUE":
		return basic.NewBytes(r.record.Value)
	default:
		return basic.NewNull()
	}
}

func (r *IndexRecordRowAdapter) ToString() string {
	if r.record != nil {
		return string(r.record.Value)
	}
	return ""
}

// GetEnhancedManager 获取底层的增强版B+树管理器
func (adapter *EnhancedBTreeAdapter) GetEnhancedManager() *EnhancedBTreeManager {
	return adapter.enhancedManager
}

// Close 关闭适配器
func (adapter *EnhancedBTreeAdapter) Close() error {
	return adapter.enhancedManager.Close()
}
