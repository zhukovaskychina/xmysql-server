package engine

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQLStringGuard(t *testing.T) {
	for _, tc := range []struct{ name, ddl, seed, condition, free, busy string }{
		{"varchar", "k varchar(32) primary key,n int", "('a',0),('b',0)", "k='a'", "k='b'", "k='a'"},
		{"numericText", "k varchar(32) primary key,n int", "('01',0),('1',0)", "k='01'", "k='1'", "k='01'"},
		{"mixed", "tenant int,k varchar(32),n int,primary key(tenant,k)", "(7,'a',0),(7,'b',0)", "tenant=7 and k='a'", "tenant=7 and k='b'", "tenant=7 and k='a'"},
		{"prefix", "tenant varchar(32),k int,n int,primary key(tenant,k)", "('a',1,0),('aa',1,0)", "tenant='a'", "tenant='aa' and k=1", "tenant='a' and k=1"},
		{"twoText", "tenant varchar(32),k varchar(32),n int,primary key(tenant,k)", "('a','bc',0),('ab','c',0)", "k='bc' and tenant='a'", "tenant='ab' and k='c'", "tenant='a' and k='bc'"},
		{"reversed", "k varchar(32) primary key,n int", "('abc',0),('xyz',0)", "'a' <= k and 'c' > k", "k='xyz'", "k='abc'"},
		{"range", "k varchar(32) primary key,n int", "('abc',0),('xyz',0)", "k between 'a' and 'c'", "k='xyz'", "k='abc'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestStorageIntegratedExecutor(t, t.TempDir())
			a, b := newTestMySQLSession(), newTestMySQLSession()
			mustExecSessionSQL(t, e, a, "", "create database app")
			mustExecSessionSQL(t, e, a, "app", "create table t("+tc.ddl+")")
			mustExecSessionSQL(t, e, a, "app", "insert into t values"+tc.seed)
			mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=2")
			mustExecSessionSQL(t, e, a, "app", "begin")
			require.Len(t, mustQuerySessionSQL(t, e, a, "app", "select n from t where "+tc.condition+" for update"), 1)
			mustExecSessionSQL(t, e, b, "app", "update t set n=n+1 where "+tc.free)
			w := e.ExecuteQuery(b, "update t set n=n+1 where "+tc.busy, "app")
			require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, time.Second, time.Millisecond)
			mustExecSessionSQL(t, e, a, "app", "commit")
			require.NoError(t, (<-w).Err)
			require.Empty(t, e.txManager.RangeWaitEdges())
		})
	}
}

func TestSQLStringGuardXAPrefix(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	a := newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	for _, q := range []string{"create table t(acct varchar(32),k int,primary key(acct,k))", "xa start 'prefix'"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", "select k from t where acct='alpha' for update"))
	for _, q := range []string{"xa end 'prefix'", "xa prepare 'prefix'"} {
		mustExecSessionSQL(t, e, a, "app", q)
	}
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	b := newTestMySQLSession()
	mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=5")
	mustExecSessionSQL(t, e, b, "app", "insert into t values('alphax',2)")
	w := e.ExecuteQuery(b, "insert into t values('alpha',9)", "app")
	require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, 2*time.Second, time.Millisecond)
	mustExecSessionSQL(t, e, newTestMySQLSession(), "app", "xa rollback 'prefix'")
	require.NoError(t, (<-w).Err)
}

func TestSQLStringGuardRollbackBurst(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	w, r := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, w, "", "create database app")
	run := func(q string) { mustExecSessionSQL(t, e, w, "app", q) }
	run("create table t(k varchar(12) primary key,n int)")
	run("insert into t values('a',0)")
	executor := &XMySQLExecutor{txManager: e.txManager}
	ctx, release := executor.withSQLReadView(context.Background(), r)
	defer release()
	n := 0
	err := scanWithUndoCheck(ctx, "app", "t", func(full bool) error {
		require.Equal(t, n > 0, full)
		n++
		if n <= 10 {
			run("begin")
			run("update t set n=1 where k='a'")
			run("rollback")
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 11, n)
	ctx, cancel := context.WithCancel(ctx)
	err = scanWithUndoCheck(ctx, "app", "t", func(full bool) error {
		run("begin")
		run("update t set n=2 where k='a'")
		run("rollback")
		if full {
			cancel()
		}
		return nil
	})
	cancel()
	require.ErrorIs(t, err, context.Canceled)
}
