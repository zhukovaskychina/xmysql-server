package engine

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"testing"
)

func TestPrimaryProbeAccess(t *testing.T) {
	m := autoIncrementTestTableMeta()
	d := &StorageIntegratedDMLExecutor{}
	for _, tc := range []struct{ pred, msg string }{
		{"id=42", "page for key 42"}, {"42=id and id>0", "page for key 42"}, {"id=1 or id=42", "unexpected full scan"}, {"id=9007199254740993", "unexpected full scan"}, {"id='42'", "unexpected full scan"}} {
		q, err := sqlparser.Parse("select * from t where " + tc.pred)
		require.NoError(t, err)
		_, err = d.scanRowsForTableConditions(context.Background(), "app", "t", []string{tc.pred}, m, &manager.TableStorageInfo{}, primaryOnlySource{}, q.(*sqlparser.Select).Where)
		require.ErrorContains(t, err, tc.msg, tc.pred)
	}
}
func TestPrimaryProbeSQL(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	run := func(q string) { mustExecSessionSQL(t, e, a, "app", q) }
	read := func(pred string) string {
		return fmt.Sprint(mustQuerySessionSQL(t, e, a, "app", "select n from t where "+pred))
	}
	run("create table t(id int primary key,n int unique)")
	run("insert into t values(1,11),(2,22),(3,33)")
	run("begin")
	require.Equal(t, "[[11]]", read("id=1"))
	mustExecSessionSQL(t, e, b, "app", "update t set id=4 where id=1")
	require.Equal(t, "[[11]]", read("id=1"))
	require.Equal(t, "[]", read("id=4"))
	run("commit")
	require.Equal(t, "[[11]]", read("id=4"))
	require.Error(t, execSessionSQLErr(e, a, "app", "update t set n=22 where id=4"))
	run("delete from t where id=4")
	require.Equal(t, "[]", read("id=4"))
	run("create table c(k varchar(32),id int,n int,primary key(k,id))")
	run("insert into c values('01',1,42),('1',1,11)")
	run("update c set n=n+1 where id=1 and k='01'")
	require.Equal(t, "[[43]]", fmt.Sprint(mustQuerySessionSQL(t, e, a, "app", "select n from c where k='01' and id=1")))
}

func TestPrimaryProbeExaminesOnlyCandidate(t *testing.T) {
	dir := t.TempDir()
	e := newP0SecondaryIndexTestEngine(dir)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	mustExecSQL(t, e, "", "create database app")
	mustExecSQL(t, e, "app", "create table t(id int primary key,n int)")
	mustExecSQL(t, e, "app", "insert into t values(1,5),(2,10),(3,15)")
	mustExecSQL(t, e, "app", "create table c(k varchar(32),id int,n int,primary key(k,id))")
	mustExecSQL(t, e, "app", "insert into c values('01',1,5),('1',1,10),('1',2,15)")
	se := newP0SecondaryIndexTestSelectExecutor(t, e, dir)
	for _, tc := range []struct {
		q        string
		rows     int
		examined int64
	}{
		{"select n from t where id=3", 1, 1},
		{"select n from t where id=7", 0, 0},
		{"select n from t where id=3 and n=14", 0, 1},
		{"select n from c where id=1 and k='01'", 1, 1},
		{"select n from c where id=1 and k='a'", 0, 0},
	} {
		require.Len(t, mustQueryRows(t, se, "app", tc.q), tc.rows, tc.q)
		require.Equal(t, "primary_point", se.lastAccessPath, tc.q)
		require.EqualValues(t, tc.examined, se.rowsExamined, tc.q)
	}
	require.Len(t, mustQueryRows(t, se, "app", "select n from t where id=1 or id=3"), 2)
	require.NotEqual(t, "primary_point", se.lastAccessPath)
	require.Len(t, mustQueryRows(t, se, "app", "select n from c where k='1'"), 2)
	require.NotEqual(t, "primary_point", se.lastAccessPath)
}
