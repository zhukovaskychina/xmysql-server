package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sync"
)

type leafReservations struct {
	mu       sync.Mutex
	pageBusy map[uint32]chan struct{}
}

// Reservations belong to page numbers, so eviction cannot create two
// independent latches for the same leaf. Never wait with the cache locked.
func (idx *EnhancedBTreeIndex) reservePage(ctx context.Context, no uint32) error {
	r := &idx.reservations[no%uint32(len(idx.reservations))]
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.mu.Lock()
		pending := r.pageBusy[no]
		if pending == nil {
			if r.pageBusy == nil {
				r.pageBusy = make(map[uint32]chan struct{})
			}
			r.pageBusy[no] = make(chan struct{})
			r.mu.Unlock()
			return nil
		}
		r.mu.Unlock()
		select {
		case <-pending:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (idx *EnhancedBTreeIndex) releasePage(no uint32) {
	r := &idx.reservations[no%uint32(len(idx.reservations))]
	r.mu.Lock()
	pending := r.pageBusy[no]
	delete(r.pageBusy, no)
	r.mu.Unlock()
	close(pending)
}

// Published node contents are immutable. A scan overlapping publication
// might mix two versions. Retry once under the topology write lock to
// guarantee progress even under continuous writes. Callbacks are read-only.
func readTreeScan[T any](idx *EnhancedBTreeIndex, read func() (T, error)) (T, error) {
	idx.treeMu.RLock()
	version := idx.leafVersion.Load()
	rows, err := read()
	stable := version == idx.leafVersion.Load()
	idx.treeMu.RUnlock()
	if stable || err != nil {
		return rows, err
	}
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	return read()
}

func (idx *EnhancedBTreeIndex) underfull(p *BTreePage) bool {
	return len(p.Records) < 2 || usedBytes(p.Records) < idx.capacity()/3
}

// A nil insertion removes the first matching record, or marks it for Undo. Return false
// without making any changes when the operation needs parent or sibling I/O.
func (idx *EnhancedBTreeIndex) tryLeafEdit(ctx context.Context, key []byte, insert *IndexRecord) (bool, error) {
	return idx.editLeaf(ctx, key, insert, nil)
}

// A non-nil expected image is a guarded replacement, never an upsert.
func (idx *EnhancedBTreeIndex) editLeaf(ctx context.Context, key []byte, insert *IndexRecord, expected []byte) (bool, error) {
	idx.treeMu.RLock()
	defer idx.treeMu.RUnlock()
	var leaf *BTreePage
	var err error
	if insert != nil && expected == nil {
		var path []treeStep
		leaf, path, err = idx.descend(ctx, key, true)
		// A key equal to an inclusive fence can have a delete mark in the
		// left child. Resolve it under the topology latch before appending
		// a duplicate to the right child.
		for _, step := range path {
			if step.slot > 0 && bytes.Equal(step.node.Records[step.slot-1].Key, key) {
				return false, nil
			}
		}
	} else {
		leaf, _, _, err = idx.lowerBound(ctx, key)
	}
	if err != nil {
		return false, err
	}
	no := leaf.PageNo
	if err = idx.reservePage(ctx, no); err != nil {
		return false, err
	}
	defer idx.releasePage(no)
	// A writer ahead of us could have replaced or evicted this page.
	leaf, err = idx.reservedPage(ctx, no)
	if err != nil {
		return false, err
	}
	if expected == nil && insert != nil && usedBytes(leaf.Records)+recordSize(*insert) > idx.capacity() {
		return false, nil
	}
	owner, _ := ctx.Value(deleteOwnerKey{}).(int64)
	var p *BTreePage
	var b []byte
	if stage, _ := ctx.Value(hotStageKey{}).(*hotStage); expected != nil && stage != nil && stage.index == idx && stage.base == leaf {
		p, b = stage.next, stage.image
		if stage.stats != nil {
			stage.stats.reused.Add(1)
		}
	} else {
		p = cloneTreeNode(leaf)
	}
	replaced := b != nil
	if expected != nil && !replaced {
		i := lowerSlot(p, key)
		if err := checkReplace(p, i, key, expected); err != nil {
			return false, err
		}
		if usedBytes(p.Records)+len(insert.Value)-len(expected) > idx.capacity() {
			return false, nil
		}
		p.Records[i].Value = insert.Value
		replaced = true
	} else if insert != nil && !replaced {
		replaced = insertSlot(p, *insert)
	} else if insert == nil {
		i := lowerSlot(p, key)
		if i == len(p.Records) || !bytes.Equal(p.Records[i].Key, key) {
			// A duplicate may now start on the next leaf. Retry from the root.
			if i == len(p.Records) && p.NextPage != 0 {
				return false, nil
			}
			if owner > 0 {
				return false, errMissingClusteredKey
			}
			return false, fmt.Errorf("record not found")
		}
		if owner > 0 {
			if p.Records[i].DeleteMark {
				return false, errMissingClusteredKey
			}
			if len(p.Records[i].Value) < 8 {
				return false, nil
			}
			p.Records[i].DeleteMark = true
			p.Records[i].Value = binary.LittleEndian.AppendUint64(nil, uint64(owner))
		} else {
			p.Records = append(p.Records[:i], p.Records[i+1:]...)
			if no != idx.GetRootPageNo() && idx.underfull(p) {
				return false, nil
			}
		}
	}
	if b == nil {
		b, err = idx.pageImage(p, idx.freeHead, idx.metadata.PageCount)
	}
	if err != nil {
		return false, err
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	if r := idx.storageManager.pageRedo; r != nil {
		if batch, _ := ctx.Value(unifiedKey{}).(*unifiedBatch); batch != nil {
			if err = batch.installLinks(); err != nil {
				return false, err
			}
			err = r.publishPages(idx.metadata.SpaceID, idx.GetRootPageNo(), map[uint32][]byte{no: b}, true, batch)
		} else {
			err = idx.publishLogged(map[uint32][]byte{no: b})
		}
		if err != nil && r.pages.status() != nil {
			idx.invalidate()
		}
	} else {
		err = idx.writeImage(no, b)
	}
	if err != nil {
		return false, err
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.cacheNodeLocked(p)
	if insert != nil {
		if !replaced {
			idx.metadata.RecordCount++
		}
	} else if owner == 0 && idx.metadata.RecordCount > 0 {
		idx.metadata.RecordCount--
	}
	idx.touchLocked()
	idx.leafVersion.Add(1)
	return true, nil
}
