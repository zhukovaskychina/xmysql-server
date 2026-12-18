package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/wrapper/blob"
)

func (dml *StorageIntegratedDMLExecutor) undoOwner(txn any) int64 {
	t, _ := txn.(*StorageTransactionContext)
	if t != nil && t.RealTransaction != nil && len(t.clusteredTables) > 0 {
		return t.RealTransaction.ID
	}
	return 0
}

// The tree may have reused the key while the old read view was pinned.
// PurgeMarked compares the delete owner under the tree latch. BLOB chains
// are freed only after the new undo directory has been published.
func (e *XMySQLExecutor) purgeClustered(v manager.ClusteredUndo) (manager.RetiredRecord, error) {
	var result manager.RetiredRecord
	schema, table, ok := strings.Cut(v.Table, ".")
	if !ok {
		return result, fmt.Errorf("invalid undo target %s", v.Table)
	}
	ctx := context.Background()
	info, err := e.tableStorageManager.GetTableStorageInfo(schema, table)
	if err != nil {
		if err = e.tableStorageManager.EnsureTableStorage(ctx, e.infosSchemaManager, schema, table); err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "does not exist") {
				return result, nil
			}
			return result, err
		}
		info, err = e.tableStorageManager.GetTableStorageInfo(schema, table)
		if err != nil {
			return result, err
		}
	}
	match, err := currentUndoTarget(e.storageManager, info, v)
	if err != nil {
		return result, err
	}
	if !match {
		return result, nil
	}
	dml, err := e.newStorageIntegratedDMLExecutor()
	if err != nil {
		return result, err
	}
	meta, info, tree, err := dml.transactionTableResources(ctx, v.Table)
	if err != nil {
		return result, err
	}
	if p, ok := tree.(*partitionedBTreeManager); ok {
		for _, part := range p.partitions {
			if part.info.SpaceID == v.Space && part.info.RootPageNo == v.Root {
				tree = part.btree
				break
			}
		}
	}
	a, ok := tree.(*manager.EnhancedBTreeAdapter)
	if !ok {
		return result, fmt.Errorf("missing purge tree for %s", v.Table)
	}
	data := v.Before
	if len(data) == 0 {
		data = v.After
	}
	row, err := DecodeClusteredRecord(data, meta)
	if err != nil {
		return result, err
	}
	if len(v.Before) > 0 {
		// Match guardNextKey's supported domains. Partitioned and non-integer
		// indexes use predicate locks, which need no physical gap inheritance.
		physical := len(info.Partitioning) == 0 && len(info.Partitions) == 0
		eligible := func(cols []string) bool {
			if !physical || len(cols) == 0 {
				return false
			}
			for _, col := range cols {
				if !integralKey(meta, col) {
					return false
				}
			}
			return true
		}
		var primary *manager.PurgeGap
		pkCols := effectivePrimaryKeyColumns(meta)
		if eligible(pkCols) {
			primary = &manager.PurgeGap{Manager: e.txManager, Table: v.Table, Interval: neighborGap, Decode: func(key []byte) (string, error) { return orderedPrimary(key, len(pkCols)) }}
			if len(pkCols) > 1 {
				primary.Index = "PRIMARY"
			}
		}
		result.Removed, err = a.PurgeMarkedWithGap(ctx, v.Key, v.Tx, primary)
		if err != nil {
			return result, err
		}
		if hasAnyIndexMetadata(meta) {
			if err = dml.indexManager.EnsureSecondaryIndexes(info, meta); err != nil {
				return result, err
			}
			pk, err := dml.generatePrimaryKeyBytesFromRowDataWithStorageKey(row.ColumnValues, meta, v.Key)
			if err != nil {
				return result, err
			}
			tableID := dml.secondaryIndexTableID(meta)
			result.Indexes, err = dml.indexManager.PurgeSecondaryWithGaps(tableID, row.ColumnValues, pk, v.Tx, func(def metadata.IndexMeta) (*manager.PurgeGap, error) {
				if !eligible(def.Columns) {
					return nil, nil
				}
				first, last, err := manager.SecondaryIndexFullRange(tableID, def)
				if err != nil {
					return nil, err
				}
				return &manager.PurgeGap{Manager: e.txManager, Table: v.Table, Index: strings.ToLower(def.Name), First: first, Last: last, Decode: orderedSecondary(def), Interval: neighborGap}, nil
			})
			if err != nil {
				return result, err
			}
		}
	}
	for _, value := range row.ColumnValues {
		if ref, ok := value.(basic.OffPageRef); ok && (ref.SpaceID == v.Space || ref.SpaceID == info.SpaceID) {
			store := pageManagerBlobStore{storage: e.storageManager, pageManager: e.storageManager.GetPageManager()}
			job, err := blob.NewBlobManager(nil, store).PlanReclaim(ref)
			if err != nil {
				return result, err
			}
			result.Blobs = append(result.Blobs, job)
		}
	}
	return result, nil
}
func (e *XMySQLExecutor) freeUndoBlob(job basic.BlobReclaim) error {
	return e.storageManager.ReclaimBlob(job)
}
