package engine

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/replication"
)

func TestSQLUndoInterruptedXAResolution(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	for _, q := range []string{"create table t(id int primary key)", "XA START 'pending'", "insert into t values(1),(2)", "XA END 'pending'", "XA PREPARE 'pending'"} {
		mustExecSessionSQL(t, e, s, "app", q)
	}
	calls := 0
	e.txManager.GetUndoLogManager().SetClusteredRollback(func(v manager.ClusteredUndo) error {
		calls++
		if calls == 2 {
			return fmt.Errorf("interrupted XA rollback")
		}
		return e.QueryExecutor.restoreClustered(v)
	})
	require.ErrorContains(t, (<-e.ExecuteQuery(s, "XA ROLLBACK 'pending'", "app")).Err, "interrupted XA rollback")
	require.Equal(t, 2, calls)
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	require.Empty(t, e.txManager.GetUndoLogManager().GetActiveTxns())
	require.Empty(t, e.QueryExecutor.xaPrepared)
	require.Empty(t, mustQuerySQL(t, e, "app", "select id from t"))
}

func TestSQLUndoXAAndReplay(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	for _, q := range []string{"create table t(id int primary key,v int)", "insert into t values(1,1)", "XA START 'hold'", "update t set v=2 where id=1", "XA END 'hold'", "XA PREPARE 'hold'"} {
		mustExecSessionSQL(t, e, s, "app", q)
	}
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	r := newTestMySQLSession()
	u := e.txManager.GetUndoLogManager()
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	require.Len(t, u.GetActiveTxns(), 1)
	check := func(value string) {
		require.Equal(t, value, fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select id,v from t order by id")))
	}
	check("[[1 1]]")
	mustExecSessionSQL(t, e, r, "app", "XA COMMIT 'hold'")
	check("[[1 2]]")
	require.Empty(t, u.GetActiveTxns())
	err := e.applyReplicationStatementsWithID("bad-undo", []replication.Statement{{Database: "app", SQL: "insert into t values(2,2)"}, {Database: "app", SQL: "insert into missing_table values(2)"}})
	require.Error(t, err)
	check("[[1 2]]")
	require.Empty(t, u.GetActiveTxns())
	for i := 0; i < 2; i++ {
		require.NoError(t, e.applyReplicationStatementsWithID("ok-undo", []replication.Statement{{Database: "app", SQL: "insert into t values(3,3)"}}))
	}
	check("[[1 2] [3 3]]")
}

func TestSQLUndoPurgePhysical(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	w, r := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, w, "", "CREATE DATABASE app")
	run := func(q string) { mustExecSessionSQL(t, e, w, "app", q) }
	run("create table t(id bigint primary key,k int, v vector(4096), key ix(k))")
	run(fmt.Sprintf("insert into t values(1,20,string_to_vector('%s'))", vectorLiteral(4096, 2)))
	u := e.txManager.GetUndoLogManager()
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	mustExecSessionSQL(t, e, r, "app", "start transaction with consistent snapshot")
	run("delete from t where id=1")
	require.NoError(t, u.Purge())
	require.Zero(t, u.GetStats().PurgedRows)
	require.Equal(t, "[[4096]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select vector_dim(v) from t where k=20")))
	require.Empty(t, mustQuerySessionSQL(t, e, w, "app", "select id from t where k=20"))
	mustExecSessionSQL(t, e, r, "app", "commit")
	require.NoError(t, u.Purge())
	stats := u.GetStats()
	require.Equal(t, uint64(1), stats.PurgedRows)
	require.Equal(t, uint64(1), stats.PurgedIndexes)
	require.Equal(t, uint64(1), stats.FreedBlobs)
	run("insert into t values(1,20,null)")
	run("delete from t where id=1")
	run("insert into t values(1,20,null)")
	require.NoError(t, u.Purge())
	require.Equal(t, "[[1]]", fmt.Sprint(mustQuerySessionSQL(t, e, w, "app", "select id from t where k=20")))
}

func TestSQLUndoPartitionMove(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s, r := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	run := func(q string) { mustExecSessionSQL(t, e, s, "app", q) }
	run("create table events (id int primary key,v varchar(30)) partition by range (id) (partition p0 values less than (10), partition p1 values less than (maxvalue))")
	run("insert into events values(1,'old')")
	run("begin")
	run("update events set id=20,v='new' where id=1")
	tx := s.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext)
	logs := e.txManager.GetUndoLogManager().GetLogs(tx.RealTransaction.ID)
	require.Len(t, logs, 2)
	require.NotEqual(t, logs[0].TableID, logs[1].TableID)
	require.Equal(t, "[[1 old]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select id,v from events")))
	run("rollback")
	require.Equal(t, "[[1 old]]", fmt.Sprint(mustQuerySessionSQL(t, e, s, "app", "select id,v from events")))
}

func TestSQLUndoRollPointer(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	run := func(q string) { mustExecSessionSQL(t, e, s, "app", q) }
	run("create table t(id int primary key,v varchar(12))")
	run("insert into t values(1,'before')")
	u := e.txManager.GetUndoLogManager()
	view := e.txManager.OpenReadView(0)
	defer u.ReleaseView(view)
	run("update t set v='middle' where id=1")
	run("update t set v='last' where id=1")
	d, err := e.QueryExecutor.newStorageIntegratedDMLExecutor()
	require.NoError(t, err)
	meta, _, bt, err := d.transactionTableResources(context.Background(), "app.t")
	require.NoError(t, err)
	rows, err := NewClusteredIndexScanner(bt, meta).Scan(context.Background(), nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Positive(t, rows[0].DBTrxID)
	require.Positive(t, rows[0].DBRollPtr)
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	prior, ok, err := u.VisibleBefore(rows[0].DBRollPtr, view, 0)
	require.NoError(t, err)
	require.True(t, ok)
	original, err := DecodeClusteredRecord(prior.Before, meta)
	require.NoError(t, err)
	require.Equal(t, "before", original.ColumnValues["v"])
}
