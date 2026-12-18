package engine

import (
	"context"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

// Only allow local single-key DML that cannot run another statement,
// acquire another row or return a value from the predecessor's version.
func (d *StorageIntegratedDMLExecutor) pointCommitContext(ctx context.Context, txn any, stmt *sqlparser.Update, meta *metadata.TableMeta, exprs []*UpdateExpression) context.Context {
	t, _ := txn.(*StorageTransactionContext)
	if d.owner == nil || t == nil || t.Session == nil || len(exprs) != 1 || len(meta.PrimaryKey) != 1 || stmt.Where == nil || updateTouchesPrimaryKey(exprs, meta) || !d.owner.physicalUpdateJournalSufficient(t.Session, nil) {
		return ctx
	}
	cmp, ok := stmt.Where.Expr.(*sqlparser.ComparisonExpr)
	if !ok || cmp.Operator != "=" {
		return ctx
	}
	switch x := exprs[0].Expr.(type) {
	case *sqlparser.BinaryExpr:
		col, isCol := x.Left.(*sqlparser.ColName)
		_, isInt := lockInteger(x.Right)
		if !isCol || !isInt || !strings.EqualFold(col.Name.String(), exprs[0].ColumnName) || (x.Operator != "+" && x.Operator != "-") || !integralKey(meta, exprs[0].ColumnName) {
			return ctx
		}
	case *sqlparser.SQLVal:
		if !sessionBoolParam(t.Session, "autocommit_dml_boundary") {
			return ctx
		}
	default:
		return ctx
	}
	keys := primaryProbe(meta, stmt.Where)
	if len(keys) != 1 {
		return ctx
	}
	span := scanSpan(meta, stmt.Where)
	var key string
	for key = range keys {
	}
	if primaryPoint(meta, key) != span {
		return ctx
	}
	ctx = manager.WithPointCommit(ctx, d.transactionTableName(), span, key, d.singleTablePointUpdate)
	return d.txManager.WithPointWriter(ctx, t.RealTransaction)
}
func (d *StorageIntegratedDMLExecutor) singleTablePointUpdate() bool {
	if len(loadTableTriggers(d.dataDir, d.schemaName, d.tableName, "update", "before")) != 0 || len(loadTableTriggers(d.dataDir, d.schemaName, d.tableName, "update", "after")) != 0 {
		return false
	}
	if fk, err := d.loadTableForeignKeys(d.schemaName, d.tableName); err != nil || len(fk) > 0 {
		return false
	}
	refs, err := d.loadReferencingForeignKeys(d.schemaName, d.tableName)
	return err == nil && len(refs) == 0
}

func (e *XMySQLExecutor) pointStatementFence(s server.MySQLServerSession, sql string) error {
	if e == nil || e.txManager == nil {
		return nil
	}
	if err := e.txManager.PointCommitError(); err != nil {
		return err
	}
	command := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(sql), ";"))
	if s == nil || strings.EqualFold(command, "commit") {
		return nil
	}
	if t, _ := s.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext); t != nil {
		if strings.EqualFold(command, "rollback") {
			return e.txManager.AwaitPointParent(t.RealTransaction)
		}
		return e.txManager.AwaitPointCommit(t.RealTransaction)
	}
	return nil
}
