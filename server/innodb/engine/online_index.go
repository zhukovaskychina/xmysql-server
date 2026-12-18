package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
)

// Called after privilege checks and implicit commit, only for LOCK=NONE.
func (e *XMySQLExecutor) tryOnlineAddIndex(exec *ExecutionContext, q, db, table string, l *tableDDLTableLock) (bool, error) {
	name, ops, handled, err := parseAlterOperations(q)
	if !handled || err != nil || len(ops) != 1 || ops[0].Kind != AlterAddIndex || ops[0].FullText || strings.Contains(strings.ToLower(q), "add spatial") {
		return false, nil
	}
	if e.tableStorageManager == nil || e.indexManager == nil || e.infosSchemaManager == nil {
		return true, fmt.Errorf("online index build requires storage")
	}
	for _, part := range alterCompatibilityParts(q) {
		option, value, ok := alterExecutionOption(part)
		if ok && strings.EqualFold(option, "algorithm") && !strings.EqualFold(value, "inplace") && !strings.EqualFold(value, "default") {
			return true, fmt.Errorf("ALGORITHM=%s is incompatible with online ADD INDEX", value)
		}
	}
	ctx := exec.Context
	if ctx == nil {
		ctx = context.Background()
	}
	return true, e.onlineAddIndex(ctx, db, name, table, l, ops[0])
}

func (e *XMySQLExecutor) onlineAddIndex(ctx context.Context, db, name, table string, l *tableDDLTableLock, op AlterOperation) (err error) {
	busy := fmt.Errorf("metadata busy for %s, retry LOCK=NONE", table)
	// Both shared barriers allow ordinary reads and writes. A conflicting
	// DDL cannot replace the table or index namespace while backfilling.
	if !l.readBarrier.TryRLock() {
		return busy
	}
	readRelease := l.readBarrier.RUnlock
	defer func() {
		if readRelease != nil {
			readRelease()
		}
	}()
	if !l.writeBarrier.TryRLock() {
		return busy
	}
	writeRelease := l.writeBarrier.RUnlock
	defer func() {
		if writeRelease != nil {
			writeRelease()
		}
	}()

	path := filepath.Join(e.getDataDir(), db, name+".frm")
	dict, err := e.metadataRepo().ReadTableMetadata(path)
	if err != nil {
		return err
	}
	indexes, _ := dict["indexes"].([]any)
	if indexExists(indexes, op.IndexName) {
		if op.IfNotExists {
			return nil
		}
		return fmt.Errorf("duplicate key name '%s'", op.IndexName)
	}
	if op.IndexName == "" || strings.EqualFold(op.IndexName, "PRIMARY") || len(op.Columns) == 0 {
		return fmt.Errorf("invalid online index definition")
	}
	meta, err := (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), db, name)
	if err != nil {
		return err
	}
	for i, c := range op.Columns {
		col := findColumnMeta(meta, c)
		if col == nil {
			return fmt.Errorf("unknown index column %s", c)
		}
		op.Columns[i] = col.Name
	}
	info, err := e.tableStorageManager.GetTableStorageInfo(db, name)
	if err != nil {
		return err
	}
	if len(info.Partitions) != 0 || len(info.Partitioning) != 0 {
		return fmt.Errorf("online ADD INDEX on partitioned tables is not supported")
	}
	tree, err := e.tableStorageManager.CreateBTreeManagerForTable(ctx, db, name)
	if err != nil {
		return err
	}
	a, ok := tree.(*manager.EnhancedBTreeAdapter)
	if !ok {
		return fmt.Errorf("online ADD INDEX requires enhanced B+Tree")
	}
	tableID := manager.SecondaryIndexTableID(db, name)
	if e.indexManager.GetIndexByName(tableID, op.IndexName) != nil {
		return fmt.Errorf("duplicate index %s", op.IndexName)
	}
	def := metadata.IndexMeta{Name: op.IndexName, Columns: op.Columns, Unique: op.Unique, IsVisible: op.Visible, VisibilitySet: op.VisibilitySet}
	build, err := a.BeginOnlineIndex(tableID, meta, def)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, build.Close()) }()
	if err = build.Backfill(ctx); err != nil {
		return err
	}
	if e.onlineIndexBackfilled != nil {
		e.onlineIndexBackfilled()
	}
	// Drain the bulk of the journal before excluding writers. Leave UNIQUE
	// validation to the final pass so key swaps can complete first.
	if !def.Unique {
		if err = build.CatchUp(ctx); err != nil {
			return err
		}
	}
	writeRelease()
	writeRelease = nil
	if !l.writeBarrier.TryLock() {
		return busy
	}
	writeRelease = l.writeBarrier.Unlock
	readRelease()
	readRelease = nil
	if !l.readBarrier.TryLock() {
		return busy
	}
	readRelease = l.readBarrier.Unlock
	if e.txManager != nil && e.txManager.HasTableRanges(table) {
		return busy
	}
	// Read the latest dictionary to preserve counters changed by DML.
	dict, err = e.metadataRepo().ReadTableMetadata(path)
	if err != nil {
		return err
	}
	if err = applyAlterOperations(dict, []AlterOperation{op}); err != nil {
		return err
	}
	return build.Publish(ctx, e.indexManager, func() error {
		if e.storageManager != nil {
			if err := e.storageManager.GetTableManager().InvalidateTableMetadata(db, name); err != nil {
				return err
			}
		}
		if err := e.infosSchemaManager.RefreshMetadata(ctx, db); err != nil {
			return err
		}
		return e.metadataRepo().WriteTableMetadataAtomic(path, dict)
	})
}
