package engine

import (
	"fmt"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

func TestPrimaryProbeWindowBounds(t *testing.T) {
	m := autoIncrementTestTableMeta()
	for _, tc := range []struct{ pred, low, high string }{
		{"id>=10000000 and id<=10049999", "10000000", "10049999"},
		{"id>=99 and id<=101", "", ""},
		{"id>=42 or id<=51", "", ""},
		{"id>=-5 and id<=-1", "", ""},
		{"id>=20 and other<=25", "", ""},
	} {
		q, err := sqlparser.Parse("select * from t where " + tc.pred)
		require.NoError(t, err)
		lo, hi := primaryWindow(m, q.(*sqlparser.Select).Where)
		require.Equal(t, tc.low, lo)
		require.Equal(t, tc.high, hi)
	}
}

func TestSQLUndoHotUpdateCrash(t *testing.T) {
	const child = "XMYSQL_TEST_HOT_CRASH_CHILD"
	if dir := os.Getenv(child); dir != "" {
		e := newTestStorageIntegratedExecutor(t, dir)
		w, r := newTestMySQLSession(), newTestMySQLSession()
		mustExecSessionSQL(t, e, w, "", "create database app")
		run := func(sql string) { mustExecSessionSQL(t, e, w, "app", sql) }
		run("create table t(id int primary key,n int)")
		run("insert into t values(10,0),(11,7),(100,1)")
		mustExecSessionSQL(t, e, r, "app", "start transaction with consistent snapshot")
		for range 64 {
			run("begin")
			run("update t set n=n+1 where id=10")
			run("commit")
		}
		u := e.txManager.GetUndoLogManager()
		u.SetPurgeThreshold(0)
		require.NoError(t, u.Purge())
		require.Equal(t, "[[0]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=10")))
		run("begin")
		run("update t set n=n+100 where id=10")
		run("update t set n=n+100 where id=11")
		require.NoFileExists(t, transactionJournalPath(dir, e.QueryExecutor.transactionJournalID(w)))
		// No rollback, clean shutdown, checkpoint, or test cleanup.
		os.Exit(77)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSQLUndoHotUpdateCrash$")
	cmd.Env = append(os.Environ(), child+"="+dir)
	out, err := cmd.CombinedOutput()
	var status *exec.ExitError
	require.ErrorAs(t, err, &status)
	require.Equal(t, 77, status.ExitCode(), "%s", out)
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	rows := mustQuerySessionSQL(t, e, s, "app", "select id,n from t where id>=10 and id<=11 order by id")
	require.Equal(t, "[[10 64] [11 7]]", fmt.Sprint(rows))
}

func TestSQLUndoLocalUpdateNeedsNoPostCommitFile(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "create database app")
	run := func(q string) { mustExecSessionSQL(t, e, s, "app", q) }
	run("create table t(id int primary key,n int)")
	run("insert into t values(1,0)")
	run("begin")
	run("update t set n=n+1 where id=1")
	count := 0
	e.QueryExecutor.transactionJournalSyncHook = func(id string) error {
		count++
		require.NoFileExists(t, transactionJournalPath(dir, id))
		return nil
	}
	run("commit")
	require.Equal(t, 1, count)
	require.Equal(t, "[[1]]", fmt.Sprint(mustQuerySessionSQL(t, e, s, "app", "select n from t where id=1")))
}
