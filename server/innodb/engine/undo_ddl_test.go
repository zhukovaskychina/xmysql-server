package engine

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestSQLUndoDDLBusySnapshot(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	mustExecSessionSQL(t, e, a, "app", "create table t(id bigint primary key)")
	mustExecSessionSQL(t, e, a, "app", "begin")
	mustQuerySessionSQL(t, e, a, "app", "select * from t")
	q := "alter table t add column note varchar(20), algorithm=inplace, lock=none"
	require.ErrorContains(t, execSessionSQLErr(e, b, "app", q), "metadata")
	mustExecSessionSQL(t, e, a, "app", "commit")
	mustExecSessionSQL(t, e, b, "app", q)
	mustQuerySessionSQL(t, e, b, "app", "select note from t")
}
