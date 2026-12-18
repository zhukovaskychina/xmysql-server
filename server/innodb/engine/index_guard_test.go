package engine

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQLUndoLockIndex(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	reader, writer := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, reader, "", "create database app")
	for _, q := range []string{"create table t(id bigint primary key, tenant int, score int, key ix(tenant,score))", "insert into t values(1,7,14),(2,7,30),(3,8,13)", "begin"} {
		mustExecSessionSQL(t, e, reader, "app", q)
	}
	require.Len(t, mustQuerySessionSQL(t, e, reader, "app", "select id from t where tenant=7 and score>=10 and score<20 for update"), 1)
	run := func(q string) { mustExecSessionSQL(t, e, writer, "app", q) }
	run("set session innodb_lock_wait_timeout=1")
	run("insert into t values(4,8,12)")
	run("insert into t values(5,7,20)")
	run("update t set score=35 where id=2")
	for _, q := range []string{"insert into t values(6,7,11)", "update t set score=16 where id=2", "delete from t where id=1"} {
		require.ErrorContains(t, execSessionSQLErr(e, writer, "app", q), "lock wait timeout", q)
	}
	mustExecSessionSQL(t, e, reader, "app", "commit")
	run("insert into t values(6,7,11)")
	run("update t set score=16 where id=2")
}

func TestSQLUndoLockComposite(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	mustExecSessionSQL(t, e, a, "app", "create table t(tenant int, k bigint, primary key(tenant,k))")
	mustExecSessionSQL(t, e, a, "app", "begin")
	mustQuerySessionSQL(t, e, a, "app", "select k from t where tenant=4 and k between 2 and 11 lock in share mode")
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=1")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(4,12),(5,3)")
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", "insert into t values(4,10)"), "lock wait timeout")
	mustExecSessionSQL(t, e, a, "app", "rollback")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(4,10)")
}

func TestSQLUndoLockRC(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id int primary key, score int, key ix(score))", "insert into t values(2,20),(7,70)", "set transaction isolation level read committed", "begin"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	require.Len(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where score between 10 and 30 for update"), 1)
	run := func(q string) { mustExecSessionSQL(t, e, b, "app", q) }
	run("set session innodb_lock_wait_timeout=1")
	run("insert into t values(3,20)")
	run("update t set score=22 where id=7")
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", "delete from t where id=2"), "lock wait timeout")
	mustExecSessionSQL(t, e, a, "app", "update t set score=90 where id between 10 and 19")
	run("insert into t values(12,91)")
	mustExecSessionSQL(t, e, a, "app", "commit")
	run("delete from t where id=2")
}

func TestSQLUndoLockReadOnlyXA(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	a := newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	mustExecSessionSQL(t, e, a, "app", "create table t(id int primary key,k int,key ix(k))")
	mustExecSessionSQL(t, e, a, "app", "xa start 'ro'")
	mustQuerySessionSQL(t, e, a, "app", "select id from t where k=8 for update")
	mustExecSessionSQL(t, e, a, "app", "xa end 'ro'")
	mustExecSessionSQL(t, e, a, "app", "xa prepare 'ro'")
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	b := newTestMySQLSession()
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=1")
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", "insert into t values(1,8)"), "lock wait timeout")
	mustExecSessionSQL(t, e, b, "app", "xa commit 'ro'")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(1,8)")
}

func TestSQLUndoLockProjectedResidual(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id int primary key, grp int,k int, key ix(grp))", "insert into t values(1,4,8),(2,4,9)", "set transaction isolation level read committed", "begin"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	rows := mustQuerySessionSQL(t, e, a, "app", "select k from t where grp=4 and k=8 for update")
	require.Len(t, rows, 1)
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=1")
	mustExecSessionSQL(t, e, b, "app", "delete from t where id=2")
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", "delete from t where id=1"), "lock wait timeout")
	mustExecSessionSQL(t, e, a, "app", "rollback")
}

func TestSQLUndoLockCrossIndex(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id int primary key, n int, k int, key ix(n), key iy(k))", "insert into t values(1,2,3),(2,4,5)", "begin"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	mustQuerySessionSQL(t, e, a, "app", "select id from t where n=2 for update")
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=1")
	mustExecSessionSQL(t, e, b, "app", "begin")
	require.Len(t, mustQuerySessionSQL(t, e, b, "app", "select id from t where k=5 for update"), 1)
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", "select id from t where k=3 for update"), "lock wait timeout")
	mustExecSessionSQL(t, e, b, "app", "rollback")
	mustExecSessionSQL(t, e, a, "app", "commit")
}

func TestSQLUndoLockXAIndex(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	a := newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id int primary key, k int, key ix(k))", "xa start 'idx'", "insert into t values(1,50)"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	mustQuerySessionSQL(t, e, a, "app", "select id from t where k between 11 and 19 for update")
	mustExecSessionSQL(t, e, a, "app", "xa end 'idx'")
	mustExecSessionSQL(t, e, a, "app", "xa prepare 'idx'")
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	b := newTestMySQLSession()
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=3")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(2,20)")
	pending := e.ExecuteQuery(b, "insert into t values(3,17)", "app")
	require.Eventually(t, func() bool {
		edges := e.txManager.RangeWaitEdges()
		return len(edges) == 1 && edges[0].ResourceID == "app.t/ix"
	}, 2*time.Second, 10*time.Millisecond)
	mustExecSessionSQL(t, e, newTestMySQLSession(), "app", "xa rollback 'idx'")
	require.NoError(t, (<-pending).Err)
}

func TestSQLUndoLockIsolation(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id int primary key, k int, key ix(k))", "insert into t values(1,8)", "set transaction isolation level serializable", "begin"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	// A plain SERIALIZABLE read shares an empty interval with another
	// reader but keeps an insert out until the transaction commits.
	const empty = "select id from t where k between 9 and 12"
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", empty))
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=5")
	mustExecSessionSQL(t, e, b, "app", "begin")
	require.Empty(t, mustQuerySessionSQL(t, e, b, "app", empty+" lock in share mode"))
	mustExecSessionSQL(t, e, b, "app", "commit")
	pending := e.ExecuteQuery(b, "insert into t values(2,10)", "app")
	awaitIndex := func(index string) {
		t.Helper()
		require.Eventually(t, func() bool {
			edges := e.txManager.RangeWaitEdges()
			return len(edges) == 1 && edges[0].ResourceID == "app.t/"+index
		}, 3*time.Second, 10*time.Millisecond)
	}
	awaitIndex("ix")
	mustExecSessionSQL(t, e, a, "app", "commit")
	require.NoError(t, (<-pending).Err)

	// At READ UNCOMMITTED the same locking read keeps the matched
	// record, while a new row with the same secondary key can enter.
	mustExecSessionSQL(t, e, a, "app", "set transaction isolation level read uncommitted")
	mustExecSessionSQL(t, e, a, "app", "begin")
	require.Len(t, mustQuerySessionSQL(t, e, a, "app", empty+" for update"), 1)
	mustExecSessionSQL(t, e, b, "app", "insert into t values(3,10)")
	pending = e.ExecuteQuery(b, "delete from t where id=2", "app")
	awaitIndex("PRIMARY")
	mustExecSessionSQL(t, e, a, "app", "rollback")
	require.NoError(t, (<-pending).Err)
}
