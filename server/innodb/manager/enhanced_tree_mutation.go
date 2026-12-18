package manager

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync/atomic"
	"time"
)

// Writers work on private copies until all affected pages have been published.
// The page cache holds immutable versions, not pointers to staged slots.
type treeEdit struct {
	idx            *EnhancedBTreeIndex
	ctx            context.Context
	dirty          map[uint32]*BTreePage
	free           uint32
	splits, merges uint64
	replaced       bool
	allocated      []uint32
	active         uint64
}

func (idx *EnhancedBTreeIndex) edit(ctx context.Context) *treeEdit {
	return &treeEdit{idx: idx, ctx: ctx, dirty: make(map[uint32]*BTreePage), free: idx.freeHead, active: idx.metadata.PageCount}
}
func (e *treeEdit) copy(p *BTreePage) *BTreePage {
	if staged := e.dirty[p.PageNo]; staged != nil {
		return staged
	}
	next := cloneTreeNode(p)
	e.dirty[p.PageNo] = next
	return next
}

func cloneTreeNode(p *BTreePage) *BTreePage {
	// LastAccess and PinCount are cache bookkeeping, updated by readers.
	// Only immutable node fields belong in a staged copy.
	next := BTreePage{PageNo: p.PageNo, Level: p.Level, PrevPage: p.PrevPage, NextPage: p.NextPage}
	// A split can add two child references. Reserve their slots while
	// cloning so a normal insertion does not copy the entire page twice.
	next.Records = make([]IndexRecord, len(p.Records), len(p.Records)+2)
	copy(next.Records, p.Records)
	return &next
}
func (e *treeEdit) read(no uint32) (*BTreePage, error) {
	if p := e.dirty[no]; p != nil {
		return p, nil
	}
	return e.idx.GetPage(e.ctx, no)
}
func (e *treeEdit) page(no uint32) (*BTreePage, error) {
	if p := e.dirty[no]; p != nil {
		return p, nil
	}
	p, err := e.idx.GetPage(e.ctx, no)
	if err != nil {
		return nil, err
	}
	return e.copy(p), nil
}
func (e *treeEdit) newPage(level uint8) (*BTreePage, error) {
	if err := e.ctx.Err(); err != nil {
		return nil, err
	}
	no := e.free
	if no != 0 {
		if p := e.dirty[no]; p != nil {
			if len(p.Records) != 0 {
				return nil, fmt.Errorf("invalid free page %d", no)
			}
			e.free = p.NextPage
		} else {
			next, err := e.idx.freeNext(no)
			if err != nil {
				return nil, err
			}
			e.free = next
		}
	} else {
		var err error
		no, err = e.idx.AllocatePage(e.ctx)
		if err != nil {
			return nil, err
		}
		e.allocated = append(e.allocated, no)
	}
	if no == 0 || no == e.idx.GetRootPageNo() {
		return nil, fmt.Errorf("invalid allocation %d", no)
	}
	e.active++
	p := &BTreePage{PageNo: no, Level: level}
	e.dirty[no] = p
	return p, nil
}
func (idx *EnhancedBTreeIndex) freeNext(no uint32) (uint32, error) {
	b, err := idx.readImage(no)
	if err != nil {
		return 0, err
	}
	if err = verifyImage(b, no); err != nil {
		return 0, err
	}
	if no == idx.GetRootPageNo() || b[freeFlag] != 1 || pageField(b, scratchTarget) != 0 || pageField(b, 12) == no {
		return 0, fmt.Errorf("invalid free node %d", no)
	}
	return pageField(b, 12), nil
}
func (e *treeEdit) release(no uint32) {
	e.active--
	e.dirty[no] = &BTreePage{PageNo: no, NextPage: e.free}
	e.free = no
}
func (idx *EnhancedBTreeIndex) invalidate() { atomic.StoreUint32(&idx.isLoaded, 0) }
func (e *treeEdit) abort() {
	for _, no := range e.allocated {
		_ = e.idx.DeallocatePage(context.Background(), no)
	}
}

func (e *treeEdit) commit() error {
	idx := e.idx
	root := idx.GetRootPageNo()
	if len(e.dirty) > 1 || idx.freeHead != e.free {
		if _, err := e.page(root); err != nil {
			return err
		}
	}
	images := make(map[uint32][]byte, len(e.dirty))
	for no, p := range e.dirty {
		if err := e.ctx.Err(); err != nil {
			return err
		}
		b, err := idx.pageImage(p, e.free, e.active)
		if err != nil {
			return err
		}
		images[no] = b
	}
	if err := e.publish(images); err != nil {
		return err
	}
	e.allocated = nil
	idx.freeHead = e.free
	idx.metadata.PageCount = e.active
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.topologySeq.Add(1)
	defer idx.topologySeq.Add(1)
	for no, p := range e.dirty {
		if no != root && len(p.Records) == 0 {
			idx.evictLocked(no)
			continue
		}
		idx.cacheNodeLocked(p)
	}
	if p := e.dirty[root]; p != nil {
		idx.metadata.Height = p.Level + 1
	}
	idx.statistics.SplitCount += e.splits
	idx.statistics.MergeCount += e.merges
	idx.touchLocked()
	return nil
}

func (idx *EnhancedBTreeIndex) touchLocked() {
	now := time.Now()
	if !now.After(idx.metadata.UpdateTime) {
		now = idx.metadata.UpdateTime.Add(time.Nanosecond)
	}
	idx.metadata.UpdateTime = now
}

func (idx *EnhancedBTreeIndex) Insert(ctx context.Context, key, value []byte) error {
	if len(key)+len(value)+recordOverhead > idx.capacity() {
		return ErrRecordTooLarge
	}
	idx.AddRef()
	defer idx.Release()
	rec := IndexRecord{Key: bytes.Clone(key), Value: bytes.Clone(value)}
	switch id := ctx.Value(ctxTxnIDKey).(type) {
	case uint64:
		rec.TxnID = id
	case int64:
		rec.TxnID = uint64(id)
	case *Transaction:
		rec.TxnID = uint64(id.ID)
	}
	if done, err := idx.tryLeafEdit(ctx, rec.Key, &rec); done || err != nil {
		return err
	}
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	e := idx.edit(ctx)
	defer e.abort()
	if err := e.insertOrRevive(rec); err != nil {
		return err
	}
	if err := e.commit(); err != nil {
		return err
	}
	if !e.replaced {
		idx.metadata.RecordCount++
	}
	return nil
}

// A point lookup and a delete use the first matching slot. Reuse that
// slot if marked, even when upper-bound insertion routes to another leaf.
// Live duplicates still use the original upper-bound insertion order.
func (e *treeEdit) insertOrRevive(rec IndexRecord) error {
	leaf, path, slot, err := e.idx.lowerBound(e.ctx, rec.Key)
	if err != nil {
		return err
	}
	if slot < len(leaf.Records) && leaf.Records[slot].DeleteMark && bytes.Equal(leaf.Records[slot].Key, rec.Key) {
		p := e.copy(leaf)
		p.Records[slot] = rec
		e.replaced = true
		return e.splitUp(p, path)
	}
	return e.insert(rec)
}

func (e *treeEdit) insert(rec IndexRecord) error {
	var path []treeStep
	p, err := e.read(e.idx.GetRootPageNo())
	if err != nil {
		return err
	}
	for p.Level > 0 {
		i := sort.Search(len(p.Records)-1, func(i int) bool { return bytes.Compare(p.Records[i].Key, rec.Key) > 0 })
		path = append(path, treeStep{p, i})
		parent := p
		p, err = e.read(childPage(p.Records[i]))
		if err != nil {
			return err
		}
		if p.Level != parent.Level-1 {
			return fmt.Errorf("invalid child level %d", p.Level)
		}
	}
	p = e.copy(p)
	e.replaced = insertSlot(p, rec)
	return e.splitUp(p, path)
}

func insertSlot(p *BTreePage, rec IndexRecord) bool {
	i := sort.Search(len(p.Records), func(i int) bool { return bytes.Compare(p.Records[i].Key, rec.Key) > 0 })
	if i > 0 && p.Records[i-1].DeleteMark && bytes.Equal(p.Records[i-1].Key, rec.Key) {
		p.Records[i-1] = rec
		return true
	}
	p.Records = append(p.Records, IndexRecord{})
	copy(p.Records[i+1:], p.Records[i:])
	p.Records[i] = rec
	return false
}

// Redistributing variable-length keys on delete can also grow a parent.
func (e *treeEdit) splitUp(p *BTreePage, path []treeStep) error {
	for usedBytes(p.Records) > e.idx.capacity() {
		if len(path) == 0 {
			if p.Level >= 64 {
				return fmt.Errorf("tree height exhausted")
			}
			left, err := e.newPage(p.Level)
			if err != nil {
				return err
			}
			left.Records = p.Records
			p.Level++
			p.Records = []IndexRecord{childRef(left, nil)}
			p.PrevPage, p.NextPage = 0, 0
			path = append(path, treeStep{p, 0})
			p = left
		}
		last := len(path) - 1
		parent := path[last]
		parent.node = e.copy(parent.node)
		path = path[:last]
		if err := e.split(p, parent); err != nil {
			return err
		}
		p = parent.node
	}
	return nil
}

// Split on byte occupancy, not slot count. A very large middle record can
// require three pages, even though each individual record fits on a leaf.
func (e *treeEdit) split(p *BTreePage, parent treeStep) error {
	limit := e.idx.capacity()
	rs := p.Records
	total := usedBytes(rs)
	left, best, delta := 0, 0, total+1
	for i := 1; i < len(rs); i++ {
		left += recordSize(rs[i-1])
		right := total - left
		cost := left
		if p.Level > 0 {
			if i < 2 || len(rs)-i < 2 {
				continue
			}
			cost -= len(rs[i-1].Key)
		}
		if cost > limit || right > limit {
			continue
		}
		diff := max(cost, right) - min(cost, right)
		if diff < delta {
			best, delta = i, diff
		}
	}
	if best == 0 {
		// At most one new leaf record caused the overflow. Split off a
		// maximal prefix; the remaining records will be split once more.
		if p.Level > 0 {
			return ErrRecordTooLarge
		}
		for size := 0; best < len(rs) && size+recordSize(rs[best]) <= limit; best++ {
			size += recordSize(rs[best])
		}
	}
	if best == 0 || best == len(rs) {
		return ErrRecordTooLarge
	}
	right, err := e.newPage(p.Level)
	if err != nil {
		return err
	}
	fence := rs[best-1].Key
	// Reserve room for at least three separators in an internal node.
	// A long value may still fill a leaf; only promoted keys are bounded.
	if 3*(len(fence)+recordOverhead+4) > limit {
		return fmt.Errorf("%w: internal separator", ErrRecordTooLarge)
	}
	p.Records = rs[:best:best]
	right.Records = rs[best:]
	if p.Level > 0 {
		p.Records[best-1].Key = nil
	} else {
		right.PrevPage = p.PageNo
		right.NextPage = p.NextPage
		if p.NextPage != 0 {
			next, err := e.page(p.NextPage)
			if err != nil {
				return err
			}
			next.PrevPage = right.PageNo
		}
		p.NextPage = right.PageNo
	}
	pr, i := parent.node, parent.slot
	old := pr.Records[i].Key
	pr.Records = append(pr.Records, IndexRecord{})
	copy(pr.Records[i+2:], pr.Records[i+1:])
	pr.Records[i] = childRef(p, fence)
	pr.Records[i+1] = childRef(right, old)
	e.splits++
	if usedBytes(right.Records) > limit {
		return e.split(right, treeStep{pr, i + 1})
	}
	return nil
}

func (idx *EnhancedBTreeIndex) Delete(ctx context.Context, key []byte) error {
	idx.AddRef()
	defer idx.Release()
	if tx, _ := ctx.Value(deleteOwnerKey{}).(int64); tx > 0 {
		if done, err := idx.tryLeafEdit(ctx, key, nil); done || err != nil {
			return err
		}
		return idx.markDeleted(ctx, key, tx)
	}
	if done, err := idx.tryLeafEdit(ctx, key, nil); done || err != nil {
		return err
	}
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	return idx.deleteLocked(ctx, key)
}
func (idx *EnhancedBTreeIndex) deleteLocked(ctx context.Context, key []byte) error {
	leaf, path, i, err := idx.lowerBound(ctx, key)
	if err != nil {
		return err
	}
	if i == len(leaf.Records) || !bytes.Equal(leaf.Records[i].Key, key) {
		return fmt.Errorf("record not found")
	}
	e := idx.edit(ctx)
	defer e.abort()
	p := e.copy(leaf)
	p.Records = append(p.Records[:i], p.Records[i+1:]...)
	for len(path) > 0 && idx.underfull(p) {
		last := len(path) - 1
		step := path[last]
		path = path[:last]
		parent := e.copy(step.node)
		merged, err := e.rebalance(parent, step.slot)
		if err != nil {
			return err
		}
		if !merged {
			if err := e.splitUp(parent, path); err != nil {
				return err
			}
			break
		}
		p = parent
	}
	root := e.dirty[idx.GetRootPageNo()]
	for root != nil && root.Level > 0 && len(root.Records) == 1 {
		child, err := e.page(childPage(root.Records[0]))
		if err != nil {
			return err
		}
		root.Level = child.Level
		root.Records = child.Records
		root.PrevPage, root.NextPage = 0, 0
		e.release(child.PageNo)
	}
	if err = e.commit(); err != nil {
		return err
	}
	if idx.metadata.RecordCount > 0 {
		idx.metadata.RecordCount--
	}
	return nil
}

func (e *treeEdit) rebalance(parent *BTreePage, slot int) (bool, error) {
	if len(parent.Records) < 2 {
		return false, fmt.Errorf("missing sibling on page %d", parent.PageNo)
	}
	i := min(slot, len(parent.Records)-2)
	left, err := e.page(childPage(parent.Records[i]))
	if err != nil {
		return false, err
	}
	right, err := e.page(childPage(parent.Records[i+1]))
	if err != nil {
		return false, err
	}
	if left.Level != right.Level || left.Level+1 != parent.Level {
		return false, fmt.Errorf("invalid sibling level")
	}
	all := append([]IndexRecord(nil), left.Records...)
	if left.Level > 0 {
		all[len(all)-1].Key = parent.Records[i].Key
	}
	all = append(all, right.Records...)
	limit := e.idx.capacity()
	if usedBytes(all) <= limit {
		left.Records = all
		if left.Level == 0 {
			left.NextPage = right.NextPage
			if right.NextPage != 0 {
				next, err := e.page(right.NextPage)
				if err != nil {
					return false, err
				}
				next.PrevPage = left.PageNo
			}
		}
		parent.Records[i] = childRef(left, parent.Records[i+1].Key)
		parent.Records = append(parent.Records[:i+1], parent.Records[i+2:]...)
		e.release(right.PageNo)
		e.merges++
		return true, nil
	}
	// A longer separator may require splitting the parent.
	total := usedBytes(all)
	best, score, size := 0, 0, 0
	for j := 1; j < len(all); j++ {
		size += recordSize(all[j-1])
		a, b := size, total-size
		if left.Level > 0 {
			if j < 2 || len(all)-j < 2 {
				continue
			}
			a -= len(all[j-1].Key)
		}
		if 3*(len(all[j-1].Key)+recordOverhead+4) <= limit && a <= limit && b <= limit && min(a, b) > score {
			score, best = min(a, b), j
		}
	}
	if best == 0 && left.Level > 0 && min(len(left.Records), len(right.Records)) < 2 {
		return false, ErrRecordTooLarge
	}
	if best != 0 {
		parent.Records[i].Key = all[best-1].Key
		left.Records = all[:best:best]
		right.Records = all[best:]
		if left.Level > 0 {
			left.Records[best-1].Key = nil
		}
	}
	return false, nil
}
