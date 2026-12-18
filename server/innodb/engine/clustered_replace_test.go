package engine

import (
	"fmt"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestSQLUndoSingleImageUpdate(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	w, r := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, w, "", "create database app")
	exec := func(q string) { mustExecSessionSQL(t, e, w, "app", q) }
	exec("create table t(id int primary key,n int)")
	exec("insert into t values (1,9),(2,7)")
	u := e.txManager.GetUndoLogManager()
	mustExecSessionSQL(t, e, r, "app", "start transaction with consistent snapshot")
	before := u.ChangesForTable("app.t")
	exec("begin")
	exec("update t set n=n+1 where id=1")
	require.EqualValues(t, 1, u.ChangesForTable("app.t").Writes-before.Writes)
	require.Equal(t, before.Published, u.ChangesForTable("app.t").Published)
	exec("commit")
	require.EqualValues(t, 1, u.ChangesForTable("app.t").Writes-before.Writes)
	require.EqualValues(t, 1, u.ChangesForTable("app.t").Published-before.Published)
	exec("begin")
	exec("update t set n=n+1 where id=1")
	exec("savepoint s")
	exec("update t set n=n+1 where id=1")
	exec("rollback to savepoint s")
	require.Equal(t, "[[11]]", fmt.Sprint(mustQuerySessionSQL(t, e, w, "app", "select n from t where id=1")))
	exec("rollback")
	require.Equal(t, "[[9]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=1")))
	mustExecSessionSQL(t, e, r, "app", "commit")
	require.Equal(t, "[[10]]", fmt.Sprint(mustQuerySessionSQL(t, e, w, "app", "select n from t where id=1")))
	require.Equal(t, "[[1 10] [2 7]]", fmt.Sprint(mustQuerySessionSQL(t, e, w, "app", "select id,n from t order by id")))
	mustExecSessionSQL(t, e, r, "app", "start transaction with consistent snapshot")
	exec("update t set n=44 where id=2")
	exec("delete from t where id=1")
	require.Equal(t, "[[10]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=1 and n=10")))
	require.Empty(t, mustQuerySessionSQL(t, e, r, "app", "select n from t where id=2 and n=44"))
	require.Equal(t, "[[7]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=2 and n=7")))
	mustExecSessionSQL(t, e, r, "app", "commit")
	require.Empty(t, mustQuerySessionSQL(t, e, r, "app", "select n from t where id=1"))
}
