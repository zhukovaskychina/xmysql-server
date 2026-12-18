package engine

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/common"
)

func TestSQLHotPointHandoff(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b, snap := newTestMySQLSession(), newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	run := func(q string) { mustExecSessionSQL(t, e, a, "app", q) }
	run("create table t(id int primary key,n int)")
	run("insert into t values(7,0)")
	mustExecSessionSQL(t, e, snap, "app", "start transaction with consistent snapshot")
	run("begin")
	run("update t set n=n+1 where id=7")
	mustExecSessionSQL(t, e, b, "app", "begin")
	done := make(chan error, 1)
	go func() { done <- (<-e.ExecuteQuery(b, "update t set n=n+1 where id=7", "app")).Err }()
	require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, 3*time.Second, time.Millisecond)
	run("commit")
	require.NoError(t, <-done)
	mustExecSessionSQL(t, e, b, "app", "commit")
	require.Equal(t, "[[0]]", fmt.Sprint(mustQuerySessionSQL(t, e, snap, "app", "select n from t where id=7")))
	mustExecSessionSQL(t, e, snap, "app", "rollback")
	require.Equal(t, "[[2]]", fmt.Sprint(mustQuerySessionSQL(t, e, a, "app", "select n from t where id=7")))
	require.EqualValues(t, 1, e.txManager.HotPipelineStats().EarlyHandoffs)
	a.SetParamByName("global_privileges", []common.PrivilegeType{common.AllPriv})
	result := <-e.ExecuteQuery(a, "select count from information_schema.innodb_metrics where name='xmysql_hot_early_handoffs'", "app")
	require.NoError(t, result.Err)
	rows := result.Data.(*SelectResult).Records
	require.Len(t, rows, 1)
	require.EqualValues(t, 1, rows[0].GetValues()[0].Int())
}
