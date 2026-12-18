package engine

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

func pointSpan(key any) manager.KeyRange {
	raw := fmt.Sprint(key)
	if b, ok := key.([]byte); ok {
		raw = string(b)
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return manager.KeyRange{Opaque: "=" + raw}
	}
	return manager.KeyRange{Low: n, High: n}
}

func (d *StorageIntegratedDMLExecutor) guard(ctx context.Context, txn any, table string, r manager.KeyRange, write bool) error {
	t, ok := txn.(*StorageTransactionContext)
	if !ok || t.RealTransaction == nil || d.txManager == nil {
		return nil
	}
	session, _ := ctx.Value(storageTransactionSessionContextKey).(server.MySQLServerSession)
	wait, cancel := tableLockContext(ctx, session)
	defer cancel()
	err := d.txManager.LockKeyRange(wait, t.RealTransaction.ID, table, r, write)
	if errors.Is(err, manager.ErrDeadlockDetected) && d.owner != nil && t.Session != nil && ctx.Value(replicationStorageTransactionContextKey) == nil {
		// Use the ordinary rollback boundary to clear undo, metadata leases,
		// journal state, read views and the SQL transaction together.
		results := make(chan *Result, 1)
		d.owner.executeTransactionCommand(&ExecutionContext{Context: ctx, Session: t.Session, Results: results}, "rollback", "", t.Session)
		if result := <-results; result.Err != nil {
			return errors.Join(err, result.Err)
		}
	}
	return tableLockWaitError(err)
}

func (e *XMySQLExecutor) guardSelect(ctx context.Context, session server.MySQLServerSession, stmt *sqlparser.Select, db string, lease *scanLease) (context.Context, error) {
	if session == nil || !sessionTransactionActive(session) || stmt == nil {
		return ctx, nil
	}
	mode := strings.TrimSpace(strings.ToLower(stmt.Lock))
	if mode == "" && transactionIsolationForMetadata(session) != "SERIALIZABLE" {
		return ctx, nil
	}
	if len(stmt.From) != 1 {
		return ctx, errors.New("locking read requires one base table")
	}
	source, ok := stmt.From[0].(*sqlparser.AliasedTableExpr)
	if !ok {
		return ctx, errors.New("locking read requires a base table")
	}
	name, ok := source.Expr.(sqlparser.TableName)
	if !ok {
		return ctx, errors.New("locking read requires a named table")
	}
	if !name.Qualifier.IsEmpty() {
		db = name.Qualifier.String()
	}
	table := db + "." + name.Name.String()
	d, err := e.newStorageIntegratedDMLExecutor()
	if err != nil {
		return ctx, err
	}
	if err = d.setTransactionTable(table); err != nil {
		return ctx, err
	}
	meta, err := d.getTableMetadata()
	if err != nil {
		return ctx, err
	}
	txctx := transactionContextForSession(ctx, session)
	txn, err := d.beginStorageTransaction(txctx)
	if err != nil {
		return ctx, err
	}
	write := mode == "for update"
	*lease, err = d.guardScan(txctx, txn, table, meta, stmt.Where, write)
	if err != nil {
		return ctx, err
	}
	if lease.needsRecords() {
		lease.lockRow = func(key any) error {
			if key == nil {
				return errors.New("locking read requires a clustered key")
			}
			return d.guard(txctx, txn, table, primaryPoint(meta, key), write)
		}
	}
	// A locking read sees the current committed image after waiting, even
	// when this session also holds an older consistent read view.
	return context.WithValue(ctx, sqlReadKey{}, &sqlReadView{}), nil
}
