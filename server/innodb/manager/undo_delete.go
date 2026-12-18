package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
)

type deleteOwnerKey struct{}

func WithDeleteOwner(ctx context.Context, tx int64) context.Context {
	if tx <= 0 {
		return ctx
	}
	return context.WithValue(ctx, deleteOwnerKey{}, tx)
}

// A delete mark keeps the slot and routing fences in place. Its original
// value is already in undo. The owner token makes purge safe across key reuse.
func (idx *EnhancedBTreeIndex) markDeleted(ctx context.Context, key []byte, tx int64) error {
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	leaf, _, i, err := idx.lowerBound(ctx, key)
	if err != nil {
		return err
	}
	if i == len(leaf.Records) || !bytes.Equal(leaf.Records[i].Key, key) || leaf.Records[i].DeleteMark {
		return errMissingClusteredKey
	}
	if len(leaf.Records[i].Value) < 8 {
		return idx.deleteLocked(ctx, key)
	}
	e := idx.edit(ctx)
	defer e.abort()
	p := e.copy(leaf)
	p.Records[i].DeleteMark = true
	p.Records[i].Value = binary.LittleEndian.AppendUint64(nil, uint64(tx))
	return e.commit()
}
func (a *EnhancedBTreeAdapter) PurgeMarked(ctx context.Context, key []byte, tx int64) (bool, error) {
	return a.PurgeMarkedWithGap(ctx, key, tx, nil)
}

func (a *EnhancedBTreeAdapter) PurgeMarkedWithGap(ctx context.Context, key []byte, tx int64, gap *PurgeGap) (bool, error) {
	raw, err := a.enhancedManager.GetIndex(a.defaultIndexID)
	if err != nil {
		return false, err
	}
	idx, ok := raw.(*EnhancedBTreeIndex)
	if !ok {
		return false, fmt.Errorf("unsupported purge index")
	}
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	leaf, _, i, err := idx.lowerBound(ctx, key)
	if err != nil {
		return false, err
	}
	if i == len(leaf.Records) {
		return false, nil
	}
	r := leaf.Records[i]
	if !bytes.Equal(r.Key, key) || !r.DeleteMark || len(r.Value) != 8 || binary.LittleEndian.Uint64(r.Value) != uint64(tx) {
		return false, nil
	}
	if err := gap.inheritLocked(ctx, idx, key); err != nil {
		return false, err
	}
	err = idx.deleteLocked(ctx, key)
	return err == nil, err
}
func (im *IndexManager) PurgeSecondary(tableID uint64, values map[string]any, key []byte, tx int64) (int, error) {
	return im.PurgeSecondaryWithGaps(tableID, values, key, tx, nil)
}

func (im *IndexManager) PurgeSecondaryWithGaps(tableID uint64, values map[string]any, key []byte, tx int64, plan func(metadata.IndexMeta) (*PurgeGap, error)) (int, error) {
	im.mu.Lock()
	defer im.mu.Unlock()
	count := 0
	for _, idx := range im.getSecondaryIndexesByTable(tableID) {
		tree, err := im.secondaryIndexManager(idx)
		if err != nil {
			return count, err
		}
		a, ok := tree.(*EnhancedBTreeAdapter)
		if !ok {
			continue
		}
		def := metadata.IndexMeta{Name: idx.Name, Columns: indexColumnNames(idx), Unique: idx.IsUnique}
		for {
			k, err := EncodeSecondaryIndexKey(tableID, def, values, key)
			if err != nil {
				return count, err
			}
			var gap *PurgeGap
			if plan != nil {
				gap, err = plan(def)
				if err != nil {
					return count, err
				}
			}
			removed, err := a.PurgeMarkedWithGap(context.Background(), k, tx, gap)
			if err != nil {
				return count, err
			}
			if removed {
				count++
			}
			if !def.Unique || removed {
				break
			}
			def.Unique = false
		}
	}
	return count, nil
}
