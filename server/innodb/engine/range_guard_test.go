package engine

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestSQLUndoLockXARestart(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	a := newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id bigint primary key)", "xa start 'range'", "insert into t values(2)"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	mustQuerySessionSQL(t, e, a, "app", "select id from t where id between 10 and 20 for update")
	mustExecSessionSQL(t, e, a, "app", "xa end 'range'")
	mustExecSessionSQL(t, e, a, "app", "xa prepare 'range'")
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	b := newTestMySQLSession()
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=1")
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", "insert into t values(15)"), "lock wait timeout")
	mustExecSessionSQL(t, e, b, "app", "xa rollback 'range'")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(15)")
}

func TestSQLUndoLockDeadlock(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	mustExecSessionSQL(t, e, a, "app", "create table t(id bigint primary key)")
	mustExecSessionSQL(t, e, a, "app", "begin")
	mustExecSessionSQL(t, e, b, "app", "begin")
	mustExecSessionSQL(t, e, a, "app", "insert into t values(1)")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(2)")
	wait := e.ExecuteQuery(a, "select id from t where id=2 for update", "app")
	require.Eventually(t, func() bool { return len(e.txManager.RangeWaitEdges()) == 1 }, 3*time.Second, 10*time.Millisecond)
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", "select id from t where id=1 for update"), "deadlock")
	select {
	case result := <-wait:
		require.NoError(t, result.Err)
	case <-time.After(3 * time.Second):
		t.Fatal("survivor remained blocked")
	}
	require.Empty(t, e.txManager.RangeWaitEdges())
	mustExecSessionSQL(t, e, a, "app", "commit")
	require.Empty(t, mustQuerySessionSQL(t, e, b, "app", "select id from t where id=2"))
}

func TestSQLUndoLockRange(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id bigint primary key)", "insert into t values(5),(30)", "begin"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where id >= 10 and id < 20 for update"))
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=1")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(20)")
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", "insert into t values(11)"), "lock wait timeout")
	mustExecSessionSQL(t, e, a, "app", "rollback")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(11)")
	mustExecSessionSQL(t, e, a, "app", "begin")
	mustQuerySessionSQL(t, e, a, "app", "select id from t where id=11 lock in share mode")
	done := e.ExecuteQuery(b, "delete from t where id=11", "app")
	select {
	case r := <-done:
		t.Fatalf("delete did not wait: %v", r.Err)
	case <-time.After(100 * time.Millisecond):
	}
	mustExecSessionSQL(t, e, a, "app", "commit")
	require.NoError(t, (<-done).Err)
}
