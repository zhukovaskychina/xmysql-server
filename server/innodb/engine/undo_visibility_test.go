package engine

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSQLUndoScanChangesWhileReading(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	w, r := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, w, "", "CREATE DATABASE app")
	run := func(q string) { mustExecSessionSQL(t, e, w, "app", q) }
	run("CREATE TABLE t(id BIGINT PRIMARY KEY, v VARCHAR(20))")
	run("INSERT INTO t VALUES(1,'old')")
	executor := &XMySQLExecutor{txManager: e.txManager}
	ctx, release := executor.withSQLReadView(context.Background(), r)
	defer release()
	var attempts []bool
	err := scanWithUndoCheck(ctx, "app", "t", func(full bool) error {
		attempts = append(attempts, full)
		switch len(attempts) {
		case 1:
			run("BEGIN")
			run("UPDATE t SET v='dirty' WHERE id=1")
		case 2:
			run("ROLLBACK")
		case 3:
			run("UPDATE t SET v='new' WHERE id=1")
			// The full scan can use the still-pinned before image.
			require.True(t, hasInvisibleRows(ctx, "app", "t"))
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []bool{false, true, true}, attempts)
}

func TestSQLUndoConsistentStartAndIsolation(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s, r, dirty := newTestMySQLSession(), newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	run := func(sql string) { mustExecSessionSQL(t, e, s, "app", sql) }
	run("CREATE TABLE t(id BIGINT PRIMARY KEY,v VARCHAR(20))")
	run("INSERT INTO t VALUES(1,'old')")
	mustExecSessionSQL(t, e, r, "app", "START TRANSACTION WITH CONSISTENT SNAPSHOT")
	run("UPDATE t SET v='committed' WHERE id=1")
	require.Equal(t, "[[old]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "SELECT v FROM t")))
	mustExecSessionSQL(t, e, r, "app", "COMMIT")
	mustExecSessionSQL(t, e, r, "app", "SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
	mustExecSessionSQL(t, e, r, "app", "BEGIN")
	mustExecSessionSQL(t, e, dirty, "app", "SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED")
	mustExecSessionSQL(t, e, dirty, "app", "BEGIN")
	run("BEGIN")
	run("UPDATE t SET v='dirty' WHERE id=1")
	require.Equal(t, "[[dirty]]", fmt.Sprint(mustQuerySessionSQL(t, e, dirty, "app", "SELECT v FROM t")))
	require.Equal(t, "[[committed]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "SELECT v FROM t")))
	run("COMMIT")
	require.Equal(t, "[[dirty]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "SELECT v FROM t")))
	mustExecSessionSQL(t, e, r, "app", "COMMIT")
	mustExecSessionSQL(t, e, dirty, "app", "ROLLBACK")
}
func TestSQLUndoSnapshotSurvivesPurge(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	w, r, rc := newTestMySQLSession(), newTestMySQLSession(), newTestMySQLSession()
	run := func(sql string) { mustExecSessionSQL(t, e, w, "app", sql) }
	mustExecSessionSQL(t, e, w, "", "CREATE DATABASE app")
	run("CREATE TABLE t (id BIGINT PRIMARY KEY,v VARCHAR(30))")
	run("INSERT INTO t VALUES(1,'one'),(2,'two')")
	u := e.txManager.GetUndoLogManager()
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	mustExecSessionSQL(t, e, r, "app", "BEGIN")
	mustExecSessionSQL(t, e, rc, "app", "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
	mustExecSessionSQL(t, e, rc, "app", "BEGIN")
	query := "SELECT id,v FROM t ORDER BY id"
	rr := func() string { return fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", query)) }
	current := func() string { return fmt.Sprint(mustQuerySessionSQL(t, e, rc, "app", query)) }
	require.Equal(t, "[[1 one] [2 two]]", rr())
	require.Equal(t, rr(), current())
	run("BEGIN")
	run("UPDATE t SET v='changed' WHERE id=1")
	run("DELETE FROM t WHERE id=2")
	run("INSERT INTO t VALUES(2,'replacement')")
	require.NotEmpty(t, u.GetActiveTxns())
	require.Equal(t, "[[1 one] [2 two]]", current())
	run("COMMIT")
	run("UPDATE t SET v='later' WHERE id=1")
	require.NoError(t, u.Purge())
	require.Positive(t, u.GetStats().PendingPurge)
	metric := func(name string) int64 {
		result := <-e.ExecuteQuery(nil, "select count from information_schema.innodb_metrics where name = '"+name+"'", "")
		require.NoError(t, result.Err)
		rows := result.Data.(*SelectResult).Records
		require.Len(t, rows, 1)
		return rows[0].GetValues()[0].Int()
	}
	require.Equal(t, int64(u.GetStats().PendingPurge), metric("trx_rseg_history_len"))
	require.Equal(t, "[[1 one] [2 two]]", rr())
	require.Equal(t, "[[1 later] [2 replacement]]", current())
	mustExecSessionSQL(t, e, r, "app", "COMMIT")
	mustExecSessionSQL(t, e, rc, "app", "COMMIT")
	require.NoError(t, u.Purge())
	require.Zero(t, u.GetStats().TotalLogs)
	require.Zero(t, metric("trx_rseg_history_len"))
	require.Positive(t, metric("purge_undo_compactions"))
}

func TestSQLUndoProcessExitWithoutJournal(t *testing.T) {
	const key = "XMYSQL_UNDO_CHILD"
	if dir := os.Getenv(key); dir != "" {
		e := newTestStorageIntegratedExecutor(t, dir)
		s := newTestMySQLSession()
		mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
		for _, q := range []string{"CREATE TABLE t(id BIGINT PRIMARY KEY,v VARCHAR(30))", "INSERT INTO t VALUES(1,'one'),(2,'two')", "BEGIN", "UPDATE t SET v='lost' WHERE id=1", "DELETE FROM t WHERE id=2", "INSERT INTO t VALUES(3,'lost')"} {
			mustExecSessionSQL(t, e, s, "app", q)
		}
		os.Exit(49)
	}
	dir := t.TempDir()
	child := exec.Command(os.Args[0], "-test.run=^TestSQLUndoProcessExitWithoutJournal$")
	child.Env = append(os.Environ(), key+"="+dir)
	out, err := child.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	require.Equal(t, 49, exit.ExitCode(), "%s", out)
	// Model a crash before the SQL journal was published.
	active := filepath.Join(dir, "transactions", "active")
	if _, err = os.Stat(active); err == nil {
		require.NoError(t, os.Rename(active, active+".offline"))
	}
	for i := 0; i < 2; i++ {
		e := newTestStorageIntegratedExecutor(t, dir)
		require.NoError(t, e.Start(context.Background()))
		require.Equal(t, "[[1 one] [2 two]]", fmt.Sprint(mustQuerySQL(t, e, "app", "SELECT id,v FROM t ORDER BY id")))
		require.Empty(t, e.txManager.GetUndoLogManager().GetActiveTxns())
		require.NoError(t, e.Close())
	}
}
