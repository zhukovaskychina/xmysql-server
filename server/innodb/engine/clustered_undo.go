package engine

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	formatmvcc "github.com/zhukovaskychina/xmysql-server/server/innodb/storage/format/mvcc"
)

func canReplaceClustered(meta *metadata.TableMeta) bool {
	if meta == nil || len(meta.PrimaryKey) == 0 || tableHasVectorColumns(meta) {
		return false
	}
	for _, index := range meta.Indices {
		if !strings.EqualFold(index.Name, "PRIMARY") {
			return false
		}
	}
	for _, c := range meta.Columns {
		if c.IsUnique && !c.IsPrimary || strings.Contains(strings.ToUpper(string(c.Type)), "BLOB") {
			return false
		}
	}
	return true
}

// Use the leaf's physical address even when a logical table spans partitions.
func (dml *StorageIntegratedDMLExecutor) logRow(ctx context.Context, txn any, bt basic.BPlusTreeManager, info *manager.TableStorageInfo, key any, after []byte) ([]byte, error) {
	t, _ := txn.(*StorageTransactionContext)
	if t == nil || t.RealTransaction == nil || dml.txManager == nil {
		return after, nil
	}
	if p, ok := bt.(*partitionedBTreeManager); ok {
		if after != nil {
			row, err := DecodeClusteredRecord(after, p.tableMeta)
			if err != nil {
				return nil, err
			}
			i, err := p.partitionForRow(row)
			if err != nil {
				return nil, err
			}
			bt = p.partitions[i].btree
		} else {
			for _, part := range p.partitions {
				if _, _, err := part.btree.Search(ctx, key); err == nil {
					bt = part.btree
					break
				}
			}
			if bt == p {
				return nil, fmt.Errorf("partitioned undo key not found")
			}
		}
	}
	a, ok := bt.(*manager.EnhancedBTreeAdapter)
	if !ok {
		return after, nil
	}
	table := dml.transactionTableName()
	if info != nil && info.SchemaName != "" && info.TableName != "" {
		table = info.SchemaName + "." + info.TableName
	}
	stamped, err := dml.txManager.GetUndoLogManager().LogClustered(ctx, t.RealTransaction.ID, table, a, key, after, stampClusteredRow)
	if err != nil {
		return nil, err
	}
	if t.clusteredTables == nil {
		t.clusteredTables = make(map[string]bool)
	}
	t.clusteredTables[strings.ToLower(table)] = true
	return stamped, nil
}

func (e *XMySQLExecutor) restoreClustered(v manager.ClusteredUndo) error {
	ctx := context.Background()
	schema, table, ok := strings.Cut(v.Table, ".")
	if !ok {
		return fmt.Errorf("invalid undo table %q", v.Table)
	}
	if _, err := e.tableStorageManager.GetTableStorageInfo(schema, table); err != nil {
		if err = e.tableStorageManager.EnsureTableStorage(ctx, e.infosSchemaManager, schema, table); err != nil {
			return err
		}
	}
	dml, err := e.newStorageIntegratedDMLExecutor()
	if err != nil {
		return err
	}
	meta, info, tree, err := dml.transactionTableResources(ctx, v.Table)
	if err != nil {
		return err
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
		return fmt.Errorf("unsupported undo target %s", v.Table)
	}
	match, err := currentUndoTarget(e.storageManager, info, v)
	if err != nil {
		return err
	}
	if !match {
		return fmt.Errorf("undo target changed for %s", v.Table)
	}
	row, err := decodeUndoRow(v, meta, e.storageManager)
	if err != nil {
		return err
	}
	if err = a.RestoreClustered(ctx, v); err != nil {
		return err
	}
	// Use exact clustered bytes and repair the derived indexes without running
	// user triggers or creating another SQL transaction during recovery.
	if len(v.Before) > 0 {
		dml.notifyVectorIndexInsert(v.Key, row)
		return dml.updateIndexesForInsert(ctx, nil, row, meta, info)
	}
	dml.notifyVectorIndexDelete(v.Key, row)
	if !hasAnyIndexMetadata(meta) {
		return nil
	}
	if err = dml.indexManager.EnsureSecondaryIndexes(info, meta); err != nil {
		return err
	}
	return dml.updateIndexesForDelete(ctx, nil, []*RowUpdateInfo{{StorageKey: v.Key, OldValues: row.ColumnValues, SchemaName: schema, TableName: table}}, meta, info)
}

func decodeUndoRow(v manager.ClusteredUndo, meta *metadata.TableMeta, sm *manager.StorageManager) (*InsertRowData, error) {
	image := v.Before
	if len(image) == 0 {
		image = v.After
	}
	row, err := DecodeClusteredRecord(image, meta)
	if err != nil {
		return nil, err
	}
	if len(effectivePrimaryKeyColumns(meta)) == 0 {
		row.ColumnValues[hiddenRowIDColumnName] = string(v.Key)
	}
	if tableHasVectorColumns(meta) {
		if err = resolveOffPageVectorValues(row, newOffPageVectorLoader(sm)); err != nil {
			return nil, err
		}
	}
	return row, nil
}

func (e *XMySQLExecutor) recoverClusteredUndo() error {
	if e.txManager == nil {
		return nil
	}
	if err := e.recoverXAStorage(); err != nil {
		return err
	}
	u := e.txManager.GetUndoLogManager()
	for _, id := range u.RecoveryOrder() {
		if e.txManager.GetTransaction(id) != nil || !u.HasClusteredUndo(id) {
			continue
		}
		if err := u.Rollback(id); err != nil {
			return fmt.Errorf("undo transaction %d: %w", id, err)
		}
	}
	return nil
}

const sqlReadViewKey = "xmysql_clustered_read_view"

type sqlReadView struct {
	log  *manager.UndoLogManager
	view *formatmvcc.ReadView
}
type sqlReadKey struct{}

func releaseSQLReadView(s server.MySQLServerSession) {
	if v, ok := s.GetParamByName(sqlReadViewKey).(*sqlReadView); ok && v != nil {
		v.log.ReleaseView(v.view)
		s.SetParamByName(sqlReadViewKey, nil)
	}
}

func (e *XMySQLExecutor) withSQLReadView(ctx context.Context, s server.MySQLServerSession) (context.Context, func()) {
	noop := func() {}
	if e.txManager == nil || s == nil {
		return ctx, noop
	}
	if ctx.Value(sqlReadKey{}) != nil {
		return ctx, noop
	}
	if transactionIsolationForMetadata(s) == "READ UNCOMMITTED" {
		return context.WithValue(ctx, sqlReadKey{}, &sqlReadView{}), noop
	}
	if v, ok := s.GetParamByName(sqlReadViewKey).(*sqlReadView); ok && v != nil && v.log == e.txManager.GetUndoLogManager() {
		return context.WithValue(ctx, sqlReadKey{}, v), noop
	}
	v := &sqlReadView{log: e.txManager.GetUndoLogManager(), view: e.txManager.OpenReadView(0)}
	ctx = context.WithValue(ctx, sqlReadKey{}, v)
	if transactionSnapshotCaptured(s) {
		s.SetParamByName(sqlReadViewKey, v)
		return ctx, noop
	}
	return ctx, func() { v.log.ReleaseView(v.view) }
}

// A write that starts during an index lookup may invalidate the candidate
// keys. Retry without pruning. A full scan can reconstruct any later write
// from its pinned before-image, but a rollback may have removed that image.
func scanWithUndoCheck(ctx context.Context, schema, table string, scan func(full bool) error) error {
	if ctx == nil {
		return scan(false)
	}
	v, _ := ctx.Value(sqlReadKey{}).(*sqlReadView)
	if v == nil || v.view == nil {
		return scan(false)
	}
	name := schema + "." + table
	// Retry short races immediately. During rollback bursts let writers
	// finish before sampling the next epoch. Never wait with a tree or
	// undo latch held, and never accept a scan across a rollback.
	const maxAttempts = 32
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt >= 3 {
			delay := time.Millisecond << min(attempt-3, 4)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		before := v.log.ChangesForTable(name)
		full := attempt > 0
		if err := scan(full); err != nil {
			return err
		}
		after := v.log.ChangesForTable(name)
		if before.Rollbacks == after.Rollbacks && (full || before.Published == after.Published) {
			return nil
		}
	}
	return fmt.Errorf("retry statement after concurrent rollback interrupted consistent scan of %s", name)
}

func sqlRowView(ctx context.Context) (*sqlReadView, int64) {
	if ctx == nil {
		return nil, 0
	}
	v, _ := ctx.Value(sqlReadKey{}).(*sqlReadView)
	if v == nil || v.view == nil {
		return nil, 0
	}
	if s, ok := ctx.Value(storageTransactionSessionContextKey).(server.MySQLServerSession); ok && s != nil {
		for _, key := range []string{clientStorageTransactionContextKey, replicationStorageTransactionContextKey} {
			if t, ok := s.GetParamByName(key).(*StorageTransactionContext); ok && t != nil {
				return v, int64(t.TransactionID)
			}
		}
	}
	return v, 0
}
func hasInvisibleRows(ctx context.Context, schema, table string) bool {
	v, owner := sqlRowView(ctx)
	return v != nil && v.log.HasInvisible(schema+"."+table, v.view, owner)
}
func invisibleClusteredRows(ctx context.Context, schema, table string, rows []*InsertRowData) ([]manager.ClusteredUndo, error) {
	v, owner := sqlRowView(ctx)
	if v == nil {
		return nil, nil
	}
	var ptrs []uint64
	for _, row := range rows {
		if row.DBRollPtr != 0 && row.DBTrxID != owner && !v.view.IsVisible(uint64(row.DBTrxID)) {
			ptrs = append(ptrs, row.DBRollPtr)
		}
	}
	return v.log.InvisibleRows(schema+"."+table, v.view, owner, ptrs)
}

func currentUndoTarget(sm *manager.StorageManager, info *manager.TableStorageInfo, v manager.ClusteredUndo) (bool, error) {
	if !matchesUndoSpace(info, v) {
		return false, nil
	}
	if sm == nil {
		return v.Epoch == 0, nil
	}
	epoch, err := sm.SpaceEpoch(v.Space)
	if err != nil {
		return false, err
	}
	if epoch == 0 && v.Epoch != 0 {
		return false, fmt.Errorf("missing tablespace identity for %s", v.Table)
	}
	return epoch == v.Epoch, nil
}

func matchesUndoSpace(info *manager.TableStorageInfo, v manager.ClusteredUndo) bool {
	if info == nil || info.SpaceID == v.Space && info.RootPageNo == v.Root {
		return true
	}
	for _, p := range info.Partitions {
		if p.SpaceID == v.Space && p.RootPageNo == v.Root {
			return true
		}
	}
	return false
}

// Restore only the earliest invisible image of a key. A DELETE followed by
// INSERT on that same key must show the original value, not an absent row.
func (se *SelectExecutor) visibleRows(ctx context.Context, schema, table string, rows []*InsertRowData, meta *metadata.TableMeta) ([]*InsertRowData, error) {
	return se.visibleRowsAtKey(ctx, schema, table, rows, meta, nil, "")
}
func (se *SelectExecutor) visibleRowsAtKey(ctx context.Context, schema, table string, rows []*InsertRowData, meta *metadata.TableMeta, a *manager.EnhancedBTreeAdapter, key string) ([]*InsertRowData, error) {
	if ctx != nil {
		if v, ok := ctx.Value(sqlReadKey{}).(*sqlReadView); ok && v.view == nil {
			return rows, nil
		}
	}
	var versions []manager.ClusteredUndo
	var err error
	if v, owner := sqlRowView(ctx); a != nil && v != nil {
		versions, err = v.log.InvisiblePoint(schema+"."+table, v.view, owner, a, key)
	} else {
		versions, err = invisibleClusteredRows(ctx, schema, table, rows)
	}
	if err != nil {
		return nil, err
	}
	if len(versions) == 0 {
		return applyPendingClientTransactionVisibility(ctx, schema, table, rows, meta), nil
	}
	originals := make(map[string]*InsertRowData, len(versions))
	var current *manager.TableStorageInfo
	if se.storageManager != nil && se.storageManager.GetTableStorageManager() != nil {
		current, _ = se.storageManager.GetTableStorageManager().GetTableStorageInfo(schema, table)
	}
	for _, v := range versions {
		match, err := currentUndoTarget(se.storageManager, current, v)
		if err != nil {
			return nil, err
		}
		if !match {
			continue
		}
		row, err := decodeUndoRow(v, meta, se.storageManager)
		if err != nil {
			return nil, err
		}
		key := transactionRowIdentityKey(row, meta)
		if len(v.Before) == 0 {
			row = nil
		}
		if _, seen := originals[key]; !seen {
			originals[key] = row
		}
	}
	out := make([]*InsertRowData, 0, len(rows))
	for _, row := range rows {
		key := transactionRowIdentityKey(row, meta)
		if old, ok := originals[key]; ok {
			row = old
			delete(originals, key)
		}
		if row != nil {
			out = append(out, row)
		}
	}
	for _, old := range originals {
		if old != nil {
			out = append(out, old)
		}
	}
	return out, nil
}
