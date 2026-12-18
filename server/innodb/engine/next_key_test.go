package engine

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQLUndoLockNextGap(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b, c := newTestMySQLSession(), newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id int primary key, k int)", "insert into t values(2,1),(30,1),(100,1)", "set session xmysql_next_key_locking=1", "begin"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	// Two exclusive searches for absent records can share the physical gap.
	const miss = "select id from t where id=10 for update"
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", miss))
	for _, q := range []string{"set session xmysql_next_key_locking=1", "set session innodb_lock_wait_timeout=2", "begin"} {
		mustExecSessionSQL(t, e, b, "app", q)
	}
	require.Empty(t, mustQuerySessionSQL(t, e, b, "app", miss))
	mustExecSessionSQL(t, e, c, "app", "set session innodb_lock_wait_timeout=5")
	mustExecSessionSQL(t, e, c, "app", "update t set k=2 where id=30")
	mustExecSessionSQL(t, e, c, "app", "insert into t values(31,1)")
	wait := e.ExecuteQuery(c, "insert into t values(29,1)", "app")
	require.Eventually(t, func() bool { return len(e.txManager.RangeWaitEdges()) == 2 }, 2*time.Second, 10*time.Millisecond)
	locks := <-e.ExecuteQuery(nil, "select lock_mode,lock_index from information_schema.innodb_locks", "")
	require.NoError(t, locks.Err)
	var modes []string
	for _, r := range locks.Data.(*SelectResult).Records {
		values := r.GetValues()
		require.Equal(t, "PRIMARY", values[1].String())
		modes = append(modes, values[0].String())
	}
	require.ElementsMatch(t, []string{"X,GAP", "X,GAP", "X,GAP,INSERT_INTENTION"}, modes)
	mustExecSessionSQL(t, e, b, "app", "commit")
	require.Eventually(t, func() bool { return len(e.txManager.RangeWaitEdges()) == 1 }, 2*time.Second, 10*time.Millisecond)
	mustExecSessionSQL(t, e, a, "app", "commit")
	require.NoError(t, (<-wait).Err)
	mustExecSessionSQL(t, e, a, "app", "begin")
	require.Len(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where id=30 for update"), 1)
	mustExecSessionSQL(t, e, c, "app", "insert into t values(28,1),(32,1)")
	wait = e.ExecuteQuery(c, "delete from t where id=30", "app")
	require.Eventually(t, func() bool { return len(e.txManager.RangeWaitEdges()) == 1 }, 2*time.Second, 10*time.Millisecond)
	mustExecSessionSQL(t, e, a, "app", "rollback")
	require.NoError(t, (<-wait).Err)
}

func TestSQLUndoLockNextSecondaryXA(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	a := newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id int primary key, tenant int, k int, key ix(tenant,k))", "insert into t values(1,7,-5),(2,7,20),(3,8,4)", "set session xmysql_next_key_locking=1", "xa start 'g'"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where tenant=7 and k between 4 and 6 for update"))
	mustExecSessionSQL(t, e, a, "app", "xa end 'g'")
	mustExecSessionSQL(t, e, a, "app", "xa prepare 'g'")
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	b := newTestMySQLSession()
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=5")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(4,8,8)")
	pending := e.ExecuteQuery(b, "update t set tenant=7,k=12 where id=3", "app")
	require.Eventually(t, func() bool {
		edges := e.txManager.RangeWaitEdges()
		return len(edges) == 1 && edges[0].ResourceID == "app.t/ix"
	}, 2*time.Second, 10*time.Millisecond)
	mustExecSessionSQL(t, e, newTestMySQLSession(), "app", "xa rollback 'g'")
	require.NoError(t, (<-pending).Err)
}

func TestSQLUndoLockNextEnds(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(id int primary key, v int,unique key uv(v))", "insert into t values(2,10),(30,50)", "set session xmysql_next_key_locking=1"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=5")
	for _, test := range []struct{ read, insert string }{
		{"id=1", "(-10,3)"}, {"id>100", "(75,4)"}, {"v=25", "(9,11)"},
	} {
		mustExecSessionSQL(t, e, a, "app", "begin")
		require.Empty(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where "+test.read+" lock in share mode"))
		wait := e.ExecuteQuery(b, "insert into t values"+test.insert, "app")
		require.Eventually(t, func() bool { return len(e.txManager.RangeWaitEdges()) == 1 }, 2*time.Second, 10*time.Millisecond, test.read)
		mustExecSessionSQL(t, e, a, "app", "rollback")
		require.NoError(t, (<-wait).Err)
	}
	mustExecSessionSQL(t, e, a, "app", "begin")
	require.Len(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where v=50 for update"), 1)
	mustExecSessionSQL(t, e, b, "app", "insert into t values(21,49),(22,51)")
	mustExecSessionSQL(t, e, a, "app", "commit")
	mustExecSessionSQL(t, e, a, "app", "set transaction isolation level read committed")
	mustExecSessionSQL(t, e, a, "app", "begin")
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where id=7 for update"))
	mustExecSessionSQL(t, e, b, "app", "insert into t values(7,7)")
	mustExecSessionSQL(t, e, a, "app", "rollback")
}

func TestSQLUndoLockNextComposite(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(tenant int, k bigint, primary key(tenant,k))", "insert into t values(1,-5),(1,100),(2,5)", "set session xmysql_next_key_locking=1", "begin"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", "select k from t where tenant=1 and k=5 for update"))
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=5")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(2,6)")
	wait := e.ExecuteQuery(b, "insert into t values(1,20)", "app")
	require.Eventually(t, func() bool { return len(e.txManager.RangeWaitEdges()) == 1 }, 2*time.Second, 10*time.Millisecond)
	mustExecSessionSQL(t, e, a, "app", "commit")
	require.NoError(t, (<-wait).Err)
}
