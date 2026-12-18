package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sort"
	"sync/atomic"
	"time"
)

func (idx *EnhancedBTreeIndex) InitializeEmptyIndex(ctx context.Context) error {
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	p := &BTreePage{PageNo: idx.GetRootPageNo()}
	idx.shadow, idx.freeHead = 0, 0
	e := idx.edit(ctx)
	e.active = 1
	e.dirty[p.PageNo] = p
	if err := e.commit(); err != nil {
		return err
	}
	idx.metadata.PageCount = 1
	idx.metadata.RecordCount = 0
	atomic.StoreUint32(&idx.isLoaded, 1)
	return nil
}

func (idx *EnhancedBTreeIndex) LoadFromStorage(ctx context.Context) error {
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	idx.invalidate()
	if r := idx.storageManager.pageRedo; r != nil {
		if err := r.pages.status(); err != nil {
			return err
		}
	}
	idx.mu.Lock()
	idx.pageCache = make(map[uint32]*BTreePage)
	idx.topologySeq.Add(2)
	for i := range idx.snapshotSlots {
		idx.snapshotSlots[i].Store(nil)
	}
	idx.pageLoadOrder = nil
	idx.mu.Unlock()
	root := idx.GetRootPageNo()
	b, err := idx.readImage(root)
	if err != nil {
		return err
	}
	if len(b) != PAGE_SIZE {
		return fmt.Errorf("invalid root page size %d", len(b))
	}
	idx.shadow, idx.freeHead = 0, 0
	if treeFormat(b) {
		if err := verifyImage(b, root); err != nil {
			return err
		}
		if pageField(b, pendingImages) != 0 {
			if err := idx.finishPending(b); err != nil {
				return err
			}
			b, err = idx.readImage(root)
			if err != nil {
				return err
			}
		}
		p, err := decodeNode(b, root)
		if err != nil {
			return err
		}
		idx.shadow = pageField(b, scratchHead)
		idx.metadata.PageCount = binary.LittleEndian.Uint64(b[activePageCount:])
		idx.metadata.RecordCount = 0
		if free := parsePersistentFreePageList(b); len(free) > 0 {
			idx.freeHead = free[0]
		}
		idx.metadata.Height = p.Level + 1
		idx.mu.Lock()
		idx.cacheNodeLocked(p)
		idx.mu.Unlock()
		if p.Level == 0 {
			idx.metadata.RecordCount = uint64(len(p.Records))
			idx.metadata.PageCount = 1
		}
	} else {
		if err := idx.upgradeLeaves(ctx, b); err != nil {
			return fmt.Errorf("upgrade leaf chain: %w", err)
		}
	}
	atomic.StoreUint32(&idx.isLoaded, 1)
	return nil
}

// XBTREC1 chains may have overlapping ranges. Read every reachable record
// before staging any changes. Unformatted roots are allowed for new tables.
func (idx *EnhancedBTreeIndex) upgradeLeaves(ctx context.Context, b []byte) error {
	root := idx.GetRootPageNo()
	old := parsePersistentFreePageList(b)
	seen := make(map[uint32]bool)
	var records []IndexRecord
	for no := root; no != 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if seen[no] {
			return fmt.Errorf("cycle at legacy page %d", no)
		}
		seen[no] = true
		if no != root {
			var err error
			b, err = idx.readImage(no)
			if err != nil {
				return err
			}
			old = append(old, no)
		}
		if len(b) != PAGE_SIZE || treeFormat(b) {
			return fmt.Errorf("unexpected legacy page %d", no)
		}
		if !bytes.HasPrefix(b[enhancedBTreeRecordBlockOffset:], enhancedBTreeRecordBlockMagic) {
			if no == root && bytes.Equal(b[enhancedBTreeRecordBlockOffset:PAGE_SIZE-12], make([]byte, PAGE_SIZE-12-enhancedBTreeRecordBlockOffset)) {
				break
			}
			return fmt.Errorf("missing legacy records on page %d", no)
		}
		if pageField(b, treeCRC) != 0 || pageField(b, treeMarker) != 0 {
			return fmt.Errorf("unrecognized page version on %d", no)
		}
		rs, err := parsePersistentIndexRecords(b, no)
		if err != nil {
			return err
		}
		for _, r := range rs {
			if !r.DeleteMark {
				records = append(records, r)
			}
		}
		no = pageField(b, 12)
	}
	return idx.repack(ctx, records, old)
}

func (idx *EnhancedBTreeIndex) repack(ctx context.Context, records []IndexRecord, pages []uint32) error {
	sort.SliceStable(records, func(i, j int) bool { return bytes.Compare(records[i].Key, records[j].Key) < 0 })
	e := idx.edit(ctx)
	defer e.abort()
	root := idx.GetRootPageNo()
	e.dirty[root] = &BTreePage{PageNo: root}
	e.active = 1 + uint64(len(pages))
	for _, no := range pages {
		if no == 0 || e.dirty[no] != nil {
			return fmt.Errorf("invalid page %d during rebuild", no)
		}
		e.release(no)
	}
	for _, r := range records {
		if usedBytes([]IndexRecord{r}) > idx.capacity() {
			return ErrRecordTooLarge
		}
		if err := e.insert(r); err != nil {
			return err
		}
	}
	if err := e.commit(); err != nil {
		return err
	}
	idx.metadata.RecordCount = uint64(len(records))
	return nil
}

type treeInventory struct {
	pages, free, shadows []uint32
	leaves               uint32
	records              uint64
	data                 []IndexRecord
}

// Inspect disk rather than the cache. Verify both navigation structures:
// every child must be reachable once and DFS leaf order must match both links.
func (idx *EnhancedBTreeIndex) inspect(ctx context.Context, collect bool) (treeInventory, error) {
	var inv treeInventory
	seen := make(map[uint32]bool)
	var prev, next uint32
	var visit func(uint32, int, []byte, []byte) error
	visit = func(no uint32, level int, low, high []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if seen[no] {
			return fmt.Errorf("duplicate page %d", no)
		}
		seen[no] = true
		b, err := idx.readImage(no)
		if err != nil {
			return err
		}
		p, err := decodeNode(b, no)
		if err != nil {
			return err
		}
		if int(p.Level) != level {
			return fmt.Errorf("wrong level on page %d", no)
		}
		inv.pages = append(inv.pages, no)
		if level > 0 {
			if len(p.Records) < 2 {
				return fmt.Errorf("unary internal page %d", no)
			}
			for i, r := range p.Records {
				hi := high
				if i < len(p.Records)-1 {
					hi = r.Key
				}
				if err := visit(childPage(r), level-1, low, hi); err != nil {
					return err
				}
				low = hi
			}
			return nil
		}
		if p.PrevPage != prev || (prev != 0 && next != no) {
			return fmt.Errorf("broken leaf links at %d", no)
		}
		prev, next = no, p.NextPage
		if len(p.Records) == 0 && no != idx.GetRootPageNo() {
			return fmt.Errorf("empty leaf %d", no)
		}
		for _, r := range p.Records {
			if (low != nil && bytes.Compare(r.Key, low) < 0) || (high != nil && bytes.Compare(r.Key, high) > 0) {
				return fmt.Errorf("key outside parent bounds on page %d", no)
			}
		}
		inv.leaves++
		inv.records += uint64(len(p.Records))
		if collect {
			inv.data = append(inv.data, p.Records...)
		}
		return nil
	}
	if err := visit(idx.GetRootPageNo(), int(idx.metadata.Height)-1, nil, nil); err != nil {
		return inv, err
	}
	if next != 0 {
		return inv, fmt.Errorf("unexpected leaf successor %d", next)
	}
	for no := idx.freeHead; no != 0; {
		if seen[no] {
			return inv, fmt.Errorf("overlapping free page %d", no)
		}
		seen[no] = true
		inv.free = append(inv.free, no)
		n, err := idx.freeNext(no)
		if err != nil {
			return inv, err
		}
		no = n
	}
	var err error
	inv.shadows, err = idx.shadowPages(ctx, 0)
	if err != nil {
		return inv, err
	}
	for _, no := range inv.shadows {
		if seen[no] {
			return inv, fmt.Errorf("overlapping shadow page %d", no)
		}
	}
	return inv, nil
}

func (idx *EnhancedBTreeIndex) CheckConsistency(ctx context.Context) error {
	// Disk inspection must exclude writers, including single-page writes.
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	_, err := idx.inspect(ctx, false)
	return err
}
func (idx *EnhancedBTreeIndex) UpdateStatistics(ctx context.Context) error {
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	inv, err := idx.inspect(ctx, false)
	if err != nil {
		return err
	}
	idx.metadata.PageCount = uint64(len(inv.pages))
	idx.metadata.RecordCount = inv.records
	idx.statistics.Cardinality = inv.records
	idx.statistics.LeafPages = inv.leaves
	idx.statistics.NonLeafPages = uint32(len(inv.pages)) - inv.leaves
	idx.statistics.LastAnalyze = time.Now()
	return nil
}

func (m *EnhancedBTreeManager) RebuildIndex(ctx context.Context, indexID uint64) error {
	raw, err := m.GetIndex(indexID)
	if err != nil {
		return err
	}
	idx := raw.(*EnhancedBTreeIndex)
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	inv, err := idx.inspect(ctx, true)
	if err != nil {
		return err
	}
	if err := idx.repack(ctx, inv.data, inv.pages[1:]); err != nil {
		return err
	}
	idx.metadata.IndexState = EnhancedIndexStateActive
	idx.metadata.IsLoaded = true
	return nil
}
