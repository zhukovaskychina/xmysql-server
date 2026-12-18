package manager

import (
	"context"
	"fmt"
)

// IndexIteratorImpl 索引迭代器实现
type IndexIteratorImpl struct {
	index *EnhancedBTreeIndex // 索引实例
	ctx   context.Context     // 上下文

	// 当前位置
	currentPageNo uint32       // 当前页号
	currentSlot   uint16       // 当前槽位
	currentRecord *IndexRecord // 当前记录

	// 迭代状态
	isValid   bool // 是否有效
	isAtBegin bool // 是否在开始位置
	isAtEnd   bool // 是否在结束位置

	// 缓存
	currentPage *BTreePage // 当前页面
}

// NewIndexIterator 创建索引迭代器
func NewIndexIterator(index *EnhancedBTreeIndex, ctx context.Context) (*IndexIteratorImpl, error) {
	iterator := &IndexIteratorImpl{
		index:     index,
		ctx:       ctx,
		isValid:   false,
		isAtBegin: true,
		isAtEnd:   false,
	}

	return iterator, nil
}

// HasNext 检查是否有下一个记录
func (it *IndexIteratorImpl) HasNext() bool {
	if it.isAtEnd {
		return false
	}

	// 如果当前位置无效，尝试定位到第一个记录
	if !it.isValid {
		return it.isAtBegin && it.trySeekFirst()
	}

	if it.isAtBegin {
		return true // HasNext already prefetched the first slot.
	}

	_, _, err := it.adjacent(1)
	return err == nil
}

func (it *IndexIteratorImpl) adjacent(step int) (*BTreePage, int, error) {
	it.index.treeMu.RLock()
	defer it.index.treeMu.RUnlock()
	return it.liveSlot(it.currentPage, int(it.currentSlot)+step, step)
}

// Skip marked runs, including complete leaves pending purge.
func (it *IndexIteratorImpl) liveSlot(p *BTreePage, i, step int) (*BTreePage, int, error) {
	for p != nil {
		for i >= 0 && i < len(p.Records) {
			if !p.Records[i].DeleteMark {
				return p, i, nil
			}
			i += step
		}
		no := p.NextPage
		if step < 0 {
			no = p.PrevPage
		}
		if no == 0 {
			break
		}
		var err error
		p, err = it.index.GetPage(it.ctx, no)
		if err != nil {
			return nil, 0, err
		}
		i = 0
		if step < 0 {
			i = len(p.Records) - 1
		}
	}
	return nil, 0, fmt.Errorf("no more records")
}
func (it *IndexIteratorImpl) position(p *BTreePage, i int) *IndexRecord {
	it.currentPage, it.currentPageNo, it.currentSlot = p, p.PageNo, uint16(i)
	it.currentRecord = &p.Records[i]
	it.isValid = true
	it.isAtBegin = false
	it.isAtEnd = false
	return it.currentRecord
}
func (it *IndexIteratorImpl) Next() (*IndexRecord, error) {
	if !it.isValid && it.isAtBegin {
		return it.seekToFirst()
	}
	if it.isAtBegin && it.isValid {
		it.isAtBegin = false
		return it.currentRecord, nil
	}
	p, i, err := it.adjacent(1)
	if err != nil {
		it.isAtEnd = true
		return nil, err
	}
	return it.position(p, i), nil
}

// SeekFirst 定位到第一个记录
func (it *IndexIteratorImpl) SeekFirst() error {
	_, err := it.seekToFirst()
	return err
}

// HasPrev 检查是否有前一个记录
func (it *IndexIteratorImpl) HasPrev() bool {
	if it.isAtBegin || !it.isValid {
		return false
	}

	// 检查当前页面是否还有前一个记录
	_, _, err := it.adjacent(-1)
	return err == nil
}
func (it *IndexIteratorImpl) Prev() (*IndexRecord, error) {
	if it.isAtBegin || !it.isValid {
		return nil, fmt.Errorf("no previous records")
	}
	p, i, err := it.adjacent(-1)
	if err != nil {
		return nil, err
	}
	return it.position(p, i), nil
}

// SeekLast 定位到最后一个记录
func (it *IndexIteratorImpl) SeekLast() error {
	it.index.treeMu.RLock()
	defer it.index.treeMu.RUnlock()
	lastPage, err := it.index.GetPage(it.ctx, it.index.GetRootPageNo())
	if err != nil {
		return err
	}
	for lastPage.Level > 0 {
		level := lastPage.Level
		lastPage, err = it.index.GetPage(it.ctx, childPage(lastPage.Records[len(lastPage.Records)-1]))
		if err != nil {
			return err
		}
		if lastPage.Level != level-1 {
			return fmt.Errorf("invalid rightmost branch")
		}
	}
	p, i, err := it.liveSlot(lastPage, len(lastPage.Records)-1, -1)
	if err != nil {
		it.isValid = false
		it.isAtEnd = true
		return err
	}
	it.position(p, i)
	return nil
}

// SeekTo 定位到指定键值
func (it *IndexIteratorImpl) SeekTo(key []byte) error {
	it.index.treeMu.RLock()
	defer it.index.treeMu.RUnlock()
	p, _, slot, err := it.index.lowerBound(it.ctx, key)
	if err != nil {
		return err
	}
	if slot >= len(p.Records) || p.Records[slot].DeleteMark || it.index.compareKeys(p.Records[slot].Key, key) != 0 {
		return fmt.Errorf("record not found")
	}
	it.currentPage, it.currentPageNo, it.currentSlot = p, p.PageNo, uint16(slot)
	it.currentRecord = &p.Records[slot]
	it.isValid, it.isAtBegin, it.isAtEnd = true, false, false
	return nil
}

// Current 获取当前记录
func (it *IndexIteratorImpl) Current() (*IndexRecord, error) {
	if !it.isValid || it.currentRecord == nil {
		return nil, fmt.Errorf("iterator is not positioned at valid record")
	}

	return it.currentRecord, nil
}

// GetPosition 获取当前位置
func (it *IndexIteratorImpl) GetPosition() (uint32, uint16) {
	return it.currentPageNo, it.currentSlot
}

// Close 关闭迭代器
func (it *IndexIteratorImpl) Close() error {
	it.isValid = false
	it.currentRecord = nil
	it.currentPage = nil
	return nil
}

// 内部辅助方法

// trySeekFirst 尝试定位到第一个记录
func (it *IndexIteratorImpl) trySeekFirst() bool {
	err := it.SeekFirst()
	it.isAtBegin = err == nil
	return err == nil
}

// seekToFirst 定位到第一个记录
func (it *IndexIteratorImpl) seekToFirst() (*IndexRecord, error) {
	// 获取第一个叶子页面
	it.index.treeMu.RLock()
	defer it.index.treeMu.RUnlock()
	firstLeafPageNo, err := it.index.getFirstLeafPage(it.ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get first leaf page: %v", err)
	}

	// 获取第一个叶子页面
	firstPage, err := it.index.GetPage(it.ctx, firstLeafPageNo)
	if err != nil {
		return nil, fmt.Errorf("failed to get first page: %v", err)
	}

	p, i, err := it.liveSlot(firstPage, 0, 1)
	if err != nil {
		it.isValid = false
		it.isAtEnd = true
		return nil, err
	}
	it.position(p, i)
	return it.currentRecord, nil
}
