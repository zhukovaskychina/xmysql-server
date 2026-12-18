package engine

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

// Exit between physical release and the durable acknowledgement. The next
// process must tolerate an already-free chain and only acknowledge it once.
func TestSQLUndoBlobExitBeforeAck(t *testing.T) {
	const key = "XMYSQL_BLOB_RECLAIM_CHILD"
	if dir := os.Getenv(key); dir != "" {
		e := newTestStorageIntegratedExecutor(t, dir)
		s := newTestMySQLSession()
		mustExecSessionSQL(t, e, s, "", "create database app")
		mustExecSessionSQL(t, e, s, "app", "create table docs(id bigint primary key, v vector(4096))")
		mustExecSessionSQL(t, e, s, "app", fmt.Sprintf("insert into docs values(1,string_to_vector('%s'))", vectorLiteral(4096, 3)))
		mustExecSessionSQL(t, e, s, "app", "delete from docs where id=1")
		u := e.txManager.GetUndoLogManager()
		u.SetReclaimer(e.QueryExecutor.purgeClustered, func(job basic.BlobReclaim) error {
			if err := e.storageMgr.ReclaimBlob(job); err != nil {
				return err
			}
			os.Exit(51)
			return nil
		})
		u.SetPurgeThreshold(0)
		require.NoError(t, u.Purge())
		t.Fatal("reclaim callback did not run")
	}
	dir := t.TempDir()
	child := exec.Command(os.Args[0], "-test.run=^TestSQLUndoBlobExitBeforeAck$")
	child.Env = append(os.Environ(), key+"="+dir)
	out, err := child.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	require.Equal(t, 51, exit.ExitCode(), "%s", out)
	for _, n := range []int{1, 0} {
		e := newTestStorageIntegratedExecutor(t, dir)
		u := e.txManager.GetUndoLogManager()
		require.Equal(t, n, u.GetStats().PendingBlobs)
		require.NoError(t, e.Start(context.Background()))
		require.Zero(t, u.GetStats().PendingBlobs)
		require.Equal(t, uint64(n), u.GetStats().FreedBlobs)
		require.Empty(t, mustQuerySQL(t, e, "app", "select id from docs"))
		require.NoError(t, e.Close())
	}
}

func TestSQLUndoBlobPendingAfterRestart(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "create database app")
	run := func(query string) { mustExecSessionSQL(t, e, s, "app", query) }
	run("create table docs(id bigint primary key, v vector(4096))")
	insert := fmt.Sprintf("insert into docs values(1,string_to_vector('%s'))", vectorLiteral(4096, 2))
	run(insert)
	run("delete from docs where id=1")
	u := e.txManager.GetUndoLogManager()
	var original basic.BlobReclaim
	u.SetReclaimer(e.QueryExecutor.purgeClustered, func(job basic.BlobReclaim) error {
		original = job
		if len(job.Pages) != 2 {
			return fmt.Errorf("expected two pages")
		}
		job.Pages = job.Pages[:1]
		if err := e.storageMgr.ReclaimBlob(job); err != nil {
			return err
		}
		return os.ErrPermission
	})
	u.SetPurgeThreshold(0)
	require.ErrorIs(t, u.Purge(), os.ErrPermission)
	metric := func(name string) int64 {
		result := <-e.ExecuteQuery(nil, "select count from information_schema.innodb_metrics where name = '"+name+"'", "")
		require.NoError(t, result.Err)
		rows := result.Data.(*SelectResult).Records
		require.Len(t, rows, 1)
		return rows[0].GetValues()[0].Int()
	}
	require.Equal(t, 1, u.GetStats().PendingBlobs)
	require.Equal(t, int64(1), metric("purge_blob_pending"))
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	u = e.txManager.GetUndoLogManager()
	require.Equal(t, 1, u.GetStats().PendingBlobs)
	require.NoError(t, e.Start(context.Background()))
	require.Zero(t, u.GetStats().PendingBlobs)
	require.Zero(t, metric("purge_blob_pending"))
	require.Equal(t, int64(1), metric("purge_blob_completed"))
	require.Equal(t, uint64(1), u.GetStats().FreedBlobs)
	for _, p := range original.Pages {
		_, err := e.storageMgr.GetPageManager().GetPage(original.SpaceID, p.No)
		require.Error(t, err)
	}
	s = newTestMySQLSession()
	run(insert)
	for _, p := range original.Pages {
		_, err := e.storageMgr.GetPageManager().GetPage(original.SpaceID, p.No)
		require.NoError(t, err)
	}
	// Simulate a lost acknowledgement after both addresses have been reused.
	require.NoError(t, e.storageMgr.ReclaimBlob(original))
	require.Equal(t, "[[4096]]", fmt.Sprint(mustQuerySessionSQL(t, e, s, "app", "select vector_dim(v) from docs")))
}
