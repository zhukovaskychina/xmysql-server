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

func TestPageWALCorruptionBlocksStartupAndEmbeddedSQL(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "redo", "mtr.wal")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	raw := []byte("broken preamble!")
	require.NoError(t, os.WriteFile(path, raw, 0600))
	e := newTestStorageIntegratedExecutor(t, dir)
	require.ErrorContains(t, e.Start(context.Background()), "physical redo")
	require.ErrorContains(t, (<-e.ExecuteQuery(nil, "SELECT 1", "")).Err, "physical redo")
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, raw, got)
}

// Force the server process to exit before any shutdown/checkpoint code.
// Simulate a lost data-file write while keeping the durable log.
func TestPageWALProcessRecovery(t *testing.T) {
	const key = "XMYSQL_PAGE_WAL_CHILD"
	if dir := os.Getenv(key); dir != "" {
		e := newTestStorageIntegratedExecutor(t, dir)
		require.NoError(t, e.Start(context.Background()))
		mustExecSQL(t, e, "", "CREATE DATABASE app")
		mustExecSQL(t, e, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(20))")
		mustExecSQL(t, e, "app", "INSERT INTO t VALUES (1,'alpha'),(2,'beta')")
		mustExecSQL(t, e, "app", "CREATE TABLE vectors (id BIGINT PRIMARY KEY, v VECTOR(4096))")
		mustExecSQL(t, e, "app", fmt.Sprintf("INSERT INTO vectors VALUES (1,STRING_TO_VECTOR('%s'))", vectorLiteral(4096, 4095)))
		info, err := e.QueryExecutor.tableStorageManager.GetTableStorageInfo("app", "t")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "root"), []byte(fmt.Sprint(info.RootPageNo)), 0600))
		os.Exit(48)
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestPageWALProcessRecovery$")
	cmd.Env = append(os.Environ(), key+"="+dir)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	require.Equal(t, 48, exit.ExitCode(), "%s", out)
	raw, err := os.ReadFile(filepath.Join(dir, "root"))
	require.NoError(t, err)
	var root int64
	_, err = fmt.Sscan(string(raw), &root)
	require.NoError(t, err)
	require.Positive(t, root)
	f, err := os.OpenFile(filepath.Join(dir, "app", "t.ibd"), os.O_RDWR, 0600)
	require.NoError(t, err)
	_, err = f.WriteAt(make([]byte, 16384), root*16384)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	// Zero every page in this dedicated space, including the complete BLOB chain.
	vf, err := os.OpenFile(filepath.Join(dir, "app", "vectors.ibd"), os.O_RDWR, 0600)
	require.NoError(t, err)
	stat, err := vf.Stat()
	require.NoError(t, err)
	_, err = vf.WriteAt(make([]byte, stat.Size()), 0)
	require.NoError(t, err)
	require.NoError(t, vf.Close())
	e := newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	require.Equal(t, "[[1 alpha] [2 beta]]", fmt.Sprint(mustQuerySQL(t, e, "app", "SELECT id,v FROM t ORDER BY id")))
	require.Equal(t, "[[4096]]", fmt.Sprint(mustQuerySQL(t, e, "app", "SELECT VECTOR_DIM(v) FROM vectors")))
	mustExecSQL(t, e, "app", "INSERT INTO t VALUES (3,'gamma')")
	require.NoError(t, e.checkpointManager.WriteSharpCheckpoint(uint64(e.txManager.GetRedoLogManager().GetLSNManager().GetCurrentLSN())))
	st, err := os.Stat(filepath.Join(dir, "redo", "mtr.wal"))
	require.NoError(t, err)
	require.EqualValues(t, 16, st.Size())
}

func TestPageWALIncrementalFuzzySQL(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	require.NoError(t, e.Start(context.Background()))
	mustExecSQL(t, e, "", "create database app")
	for i := 0; i < 5; i++ {
		mustExecSQL(t, e, "app", fmt.Sprintf("create table t%d(id bigint primary key, v bigint)", i))
	}
	sm := e.GetStorageManager()
	r := e.txManager.GetRedoLogManager()
	require.NoError(t, sm.Flush())
	for i := 0; i < 5; i++ {
		mustExecSQL(t, e, "app", fmt.Sprintf("insert into t%d values(1,10)", i))
		mustExecSQL(t, e, "app", fmt.Sprintf("insert into t%d values(2,20)", i))
	}
	cm := e.checkpointManager
	end := r.GetStats().PageDurableLSN
	require.NoError(t, cm.WriteFuzzyCheckpoint(end, 0, end))
	cp, err := cm.ReadLatestCheckpoint()
	require.NoError(t, err)
	require.Greater(t, len(cp.DirtyPages), 1, "fuzzy checkpoint drained the whole pool")
	last := cp.DirtyPages[len(cp.DirtyPages)-1]
	require.Less(t, last.OldestLSN, last.LatestLSN)
	require.Less(t, r.GetStats().PageCheckpointLSN, last.OldestLSN)
	n, err := cm.IncrementalFlush(1)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.GreaterOrEqual(t, r.GetStats().PageCheckpointLSN, cp.DirtyPages[0].LatestLSN)
	require.Less(t, r.GetStats().PageCheckpointLSN, end)
	rows := mustSelectResultSQL(t, e, "", "select count from information_schema.innodb_metrics where name='xmysql_page_checkpoint_lsn'").Records
	require.Len(t, rows, 1)
	require.EqualValues(t, r.GetStats().PageCheckpointLSN, rows[0].GetValues()[0].Int())
	segments := func() int64 {
		rows := mustSelectResultSQL(t, e, "", "select count from information_schema.innodb_metrics where name='xmysql_page_wal_segments'").Records
		require.Len(t, rows, 1)
		return rows[0].GetValues()[0].Int()
	}
	require.Positive(t, segments())
	require.NoError(t, cm.WriteSharpCheckpoint(end))
	require.Zero(t, segments())
	require.Equal(t, end, r.GetStats().PageCheckpointLSN)
	require.EqualValues(t, 16, r.GetStats().PageWALBytes)
}

func TestPageWALDeltaSQLUpdate(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, e, "", "create database app")
	mustExecSQL(t, e, "app", "create table counters(id bigint primary key, v int)")
	mustExecSQL(t, e, "app", "insert into counters values(1,0)")
	r := e.txManager.GetRedoLogManager()
	before := r.GetStats()
	for i := 1; i <= 10; i++ {
		mustExecSQL(t, e, "app", fmt.Sprintf("update counters set v=%d where id=1", i))
	}
	after := r.GetStats()
	require.Greater(t, after.PageDeltaGroups, before.PageDeltaGroups)
	require.Greater(t, after.PageDeltaBytesSaved, before.PageDeltaBytesSaved)
	for name, want := range map[string]uint64{"groups": after.PageDeltaGroups, "bytes_saved": after.PageDeltaBytesSaved} {
		rows := mustSelectResultSQL(t, e, "", "select count from information_schema.innodb_metrics where name='xmysql_page_delta_"+name+"'").Records
		require.Len(t, rows, 1)
		require.EqualValues(t, want, rows[0].GetValues()[0].Int())
	}
	require.Equal(t, "[[1 10]]", fmt.Sprint(mustQuerySQL(t, e, "app", "select id,v from counters")))
	t.Logf("10 updates: groups=%d deltas=%d saved=%d", after.PageGroups-before.PageGroups, after.PageDeltaGroups-before.PageDeltaGroups, after.PageDeltaBytesSaved-before.PageDeltaBytesSaved)
}

func TestPageWALDeferredSQLMetricsAndReopen(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	metric := func(name string) int64 {
		rows := mustSelectResultSQL(t, e, "", "select count from information_schema.innodb_metrics where name='xmysql_btree_"+name+"'").Records
		require.Len(t, rows, 1)
		return rows[0].GetValues()[0].Int()
	}
	mustExecSQL(t, e, "", "create database app")
	mustExecSQL(t, e, "app", "create table delayed(id bigint primary key, v varchar(32))")
	before := metric("frames_published")
	mustExecSQL(t, e, "app", "insert into delayed values(1,'alpha'),(2,'beta')")
	mustExecSQL(t, e, "app", "update delayed set v='new' where id=1")
	require.Greater(t, metric("frames_published"), before)
	require.NoError(t, e.GetStorageManager().Flush())
	require.Zero(t, metric("dirty_pages"))
	require.Positive(t, metric("pages_written"))
	mustExecSQL(t, e, "app", "insert into delayed values(3,'close')")
	require.NoError(t, e.Close())
	reopened := newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, reopened.Start(context.Background()))
	require.Equal(t, "[[1 new] [2 beta] [3 close]]", fmt.Sprint(mustQuerySQL(t, reopened, "app", "select id,v from delayed order by id")))
}
