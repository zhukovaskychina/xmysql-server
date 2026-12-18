package manager

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
)

const onlineIndexLogBudget = 64 << 20

// OnlineIndexBuild owns an unpublished XSI1 prefix in the table's existing
// tree. Only the DDL goroutine touches the shadow. Writers (including undo
// compensation) record changed storage keys, never an uncommitted row image.
type OnlineIndexBuild struct {
	a         *EnhancedBTreeAdapter
	meta      *metadata.TableMeta
	def       metadata.IndexMeta
	tableID   uint64
	byPK      map[string][]byte
	nulls     map[string]map[string][]byte
	published bool

	mu       sync.Mutex
	dirty    map[string]struct{}
	budget   int
	overflow bool
}

func (a *EnhancedBTreeAdapter) BeginOnlineIndex(tableID uint64, meta *metadata.TableMeta, def metadata.IndexMeta) (*OnlineIndexBuild, error) {
	b := &OnlineIndexBuild{
		a: a, meta: meta, tableID: tableID, def: def,
		byPK: make(map[string][]byte), nulls: make(map[string]map[string][]byte),
		dirty: make(map[string]struct{}), budget: onlineIndexLogBudget,
	}
	if !a.online.CompareAndSwap(nil, b) {
		return nil, fmt.Errorf("online index build already active for %s", meta.Name)
	}
	return b, nil
}

func (b *OnlineIndexBuild) changed(key []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.overflow {
		return
	}
	if _, ok := b.dirty[string(key)]; ok {
		return
	}
	b.budget -= len(key) + 32
	if b.budget < 0 {
		b.overflow = true
		return
	}
	b.dirty[string(key)] = struct{}{}
}

// Unpublished keys can remain after a process crash or an earlier DROP.
// Only remove entries carrying the secondary value header.
func (b *OnlineIndexBuild) clear(ctx context.Context) error {
	start, end, err := SecondaryIndexFullRange(b.tableID, b.def)
	if err != nil {
		return err
	}
	entries, err := b.a.enhancedManager.RangeSearch(ctx, b.a.defaultIndexID, start, end)
	if err != nil {
		return err
	}
	for _, r := range entries {
		if _, err := DecodeSecondaryIndexValue(r.Value); err != nil {
			return fmt.Errorf("unexpected record in shadow index %s: %w", b.def.Name, err)
		}
		if err := b.a.enhancedManager.Delete(ctx, b.a.defaultIndexID, r.Key); err != nil {
			return err
		}
	}
	return nil
}

func (b *OnlineIndexBuild) Close() error {
	if b.a.online.Load() != b {
		return nil
	}
	defer b.a.online.CompareAndSwap(b, nil)
	if b.published {
		return nil
	}
	return b.clear(context.Background())
}

func (b *OnlineIndexBuild) Backfill(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.clear(ctx); err != nil {
		return err
	}
	rows, err := b.a.FullScan(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, ok := secondaryRepairStorageKey(row)
		if !ok {
			return fmt.Errorf("missing storage key during online build")
		}
		if err := b.add(ctx, string(key), row.ToByte()); err != nil {
			return err
		}
	}
	return nil
}

func (b *OnlineIndexBuild) add(ctx context.Context, storageKey string, data []byte) error {
	row, ok, err := decodeClusteredRecordForIndexRepair(data, b.meta)
	if err != nil || !ok {
		return err
	}
	pk, err := buildSecondaryPrimaryKey(row, b.meta)
	if err != nil {
		if len(b.meta.PrimaryKey) > 0 {
			return err
		}
		pk = []byte(storageKey)
	}
	key, err := EncodeSecondaryIndexKey(b.tableID, b.def, row, pk)
	if err != nil {
		return err
	}
	nullable := b.def.Unique && secondaryIndexKeyContainsNull(key)
	if b.def.Unique && !nullable {
		current, err := b.a.currentImage(ctx, key)
		if err != nil {
			return err
		}
		if current != nil {
			return fmt.Errorf("duplicate key for unique index %s", b.def.Name)
		}
	}
	value := EncodeSecondaryIndexValue(pk)
	if err := b.a.enhancedManager.Insert(ctx, b.a.defaultIndexID, key, value); err != nil {
		return err
	}
	b.byPK[storageKey] = key
	if nullable {
		if b.nulls[string(key)] == nil {
			b.nulls[string(key)] = make(map[string][]byte)
		}
		b.nulls[string(key)][storageKey] = value
	}
	return nil
}

// Apply the final images of changed keys. Remove old entries as a batch
// first so swapping two unique values does not create a false duplicate.
// The final pass must run under both table metadata barriers.
func (b *OnlineIndexBuild) CatchUp(ctx context.Context) error {
	b.mu.Lock()
	if b.overflow {
		b.mu.Unlock()
		return fmt.Errorf("online index change log exceeded budget")
	}
	dirty := b.dirty
	b.dirty = make(map[string]struct{})
	b.budget = onlineIndexLogBudget
	b.mu.Unlock()
	rebuilt := make(map[string]bool)
	for pk := range dirty {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, ok := b.byPK[pk]
		if !ok {
			continue
		}
		delete(b.byPK, pk)
		// UNIQUE permits several NULLs with identical physical keys.
		// Delete(key) alone cannot choose the correct primary locator.
		if bucket := b.nulls[string(key)]; bucket != nil {
			if !rebuilt[string(key)] {
				for range bucket {
					if err := b.a.enhancedManager.Delete(ctx, b.a.defaultIndexID, key); err != nil {
						return err
					}
				}
				rebuilt[string(key)] = true
			}
			delete(bucket, pk)
			continue
		}
		if err := b.a.enhancedManager.Delete(ctx, b.a.defaultIndexID, key); err != nil {
			return err
		}
	}
	for key := range rebuilt {
		for _, value := range b.nulls[key] {
			if err := b.a.enhancedManager.Insert(ctx, b.a.defaultIndexID, []byte(key), value); err != nil {
				return err
			}
		}
	}
	for pk := range dirty {
		if err := ctx.Err(); err != nil {
			return err
		}
		image, err := b.a.currentImage(ctx, []byte(pk))
		if err != nil {
			return err
		}
		if image != nil {
			if err := b.add(ctx, pk, image); err != nil {
				return err
			}
		}
	}
	return nil
}

// The atomic dictionary write is the publication point. No reader can
// discover a building index or trigger an eager rebuild during the switch.
func (b *OnlineIndexBuild) Publish(ctx context.Context, im *IndexManager, persist func() error) error {
	if err := b.CatchUp(ctx); err != nil {
		return err
	}
	id := SecondaryIndexID(b.tableID, b.def.Name)
	cols := make([]Column, len(b.def.Columns))
	for i, col := range b.def.Columns {
		cols[i] = Column{Name: col, Position: uint8(i)}
	}
	now := time.Now()
	idx := &Index{
		IndexID: id, TableID: b.tableID, SpaceID: b.a.spaceID, RootPageNo: b.a.rootPageNo,
		Name: b.def.Name, Type: INDEX_TYPE_BTREE, Columns: cols, IsUnique: b.def.Unique,
		IsVisible: b.def.IsVisible, VisibilitySet: b.def.VisibilitySet, State: IndexStateActive,
		KeyCount: uint64(len(b.byPK)), Height: 1, PageCount: 1, LeafPages: 1, CreateTime: now, UpdateTime: now,
	}
	im.mu.Lock()
	defer im.mu.Unlock()
	if im.indexes[id] != nil {
		return fmt.Errorf("index already exists: %s", idx.Name)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := persist(); err != nil {
		return err
	}
	im.indexes[id] = idx
	b.published = true
	return nil
}

// A detached prepared XA branch can outlive its connection's table lease.
func (tm *TransactionManager) HasTableRanges(table string) bool {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	table = strings.ToLower(table)
	shard := tm.ranges.shard(table)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	for scope, b := range shard.buckets {
		if scope.table == table && (b.ordered != nil || b.opaque != nil) {
			return true
		}
	}
	return false
}
