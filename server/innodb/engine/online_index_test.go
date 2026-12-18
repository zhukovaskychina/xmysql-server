package engine

import (
	"context"
	"errors"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
)

const onlineAdd = "alter table t add index ix(k), algorithm=inplace, lock=none"

func pauseOnlineIndex(t *testing.T, e *XMySQLEngine, sql string) func() error {
	t.Helper()
	ready, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	e.QueryExecutor.onlineIndexBackfilled = func() { close(ready); <-resume }
	result := e.ExecuteQuery(newTestMySQLSession(), sql, "app")
	t.Cleanup(release)
	select {
	case <-ready:
	case got := <-result:
		t.Fatalf("online backfill skipped: %v", got.Err)
	case <-time.After(5 * time.Second):
		t.Fatal("backfill blocked")
	}
	return func() error { release(); r := <-result; e.QueryExecutor.onlineIndexBackfilled = nil; return r.Err }
}

func TestOnlineIndexConcurrentDML(t *testing.T) {
	dir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dir)
	s := newTestMySQLSession()
	mustExecSQL(t, e, "", "create database app")
	mustExecSQL(t, e, "app", "create table t(id int primary key, k int)")
	mustExecSQL(t, e, "app", "insert into t values(1,10),(2,20),(3,30),(5,50)")
	finish := pauseOnlineIndex(t, e, onlineAdd)
	im := e.QueryExecutor.indexManager
	id := manager.SecondaryIndexTableID("app", "t")
	require.Nil(t, im.GetIndexByName(id, "ix"))
	for _, q := range []string{"set session innodb_lock_wait_timeout=1", "insert into t values(4,40)", "update t set k=11 where id=1", "update t set k=12 where id=1", "delete from t where id=2", "update t set id=6 where id=5", "begin", "update t set k=31 where id=3", "rollback"} {
		mustExecSessionSQL(t, e, s, "app", q)
	}
	require.Len(t, mustQuerySessionSQL(t, e, s, "app", "select id from t where k=12"), 1)
	require.Nil(t, im.GetIndexByName(id, "ix"))
	require.NoError(t, finish())
	idx := im.GetIndexByName(id, "ix")
	require.NotNil(t, idx)
	require.Equal(t, uint64(4), idx.KeyCount)
	require.NoError(t, im.ValidateIndex(idx.IndexID))
	check := func() {
		se := newP0SecondaryIndexTestSelectExecutor(t, e, dir)
		for k, want := range map[string]int64{"12": 1, "30": 3, "40": 4, "50": 6} {
			require.Equal(t, [][]interface{}{{want}}, mustQueryRows(t, se, "app", "select id from t where k="+k))
			require.True(t, se.lastAccessPathWasSecondaryIndex("ix"))
		}
	}
	check()
	mustExecSessionSQL(t, e, s, "app", "insert into t values(7,70)")
	require.NoError(t, im.ValidateIndex(idx.IndexID))
	require.NoError(t, e.Close())
	e = newTestStorageIntegratedExecutor(t, dir)
	require.NoError(t, e.Start(context.Background()))
	check()
}

func TestOnlineIndexAbortAndRetry(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, e, "", "create database app")
	mustExecSQL(t, e, "app", "create table t(id int primary key,k int)")
	mustExecSQL(t, e, "app", "insert into t values(1,10),(2,20)")
	s := newTestMySQLSession()
	const unique = "alter table t add unique index ix(k), lock=none"
	finish := pauseOnlineIndex(t, e, unique)
	mustExecSessionSQL(t, e, s, "app", "insert into t values(3,10)")
	require.ErrorContains(t, finish(), "duplicate")
	im := e.QueryExecutor.indexManager
	id := manager.SecondaryIndexTableID("app", "t")
	require.Nil(t, im.GetIndexByName(id, "ix"))
	mustExecSessionSQL(t, e, s, "app", "delete from t where id=3")
	finish = pauseOnlineIndex(t, e, unique)
	mustExecSessionSQL(t, e, s, "app", "begin")
	mustQuerySessionSQL(t, e, s, "app", "select id from t")
	require.ErrorContains(t, finish(), "metadata busy")
	mustExecSessionSQL(t, e, s, "app", "commit")
	mustExecSessionSQL(t, e, s, "app", unique)
	idx := im.GetIndexByName(id, "ix")
	require.NotNil(t, idx)
	require.True(t, idx.IsUnique)
	require.NoError(t, im.ValidateIndex(idx.IndexID))
}

type failOnlineDictionary struct{ MetadataRepository }

func (f failOnlineDictionary) WriteTableMetadataAtomic(string, map[string]interface{}) error {
	return errors.New("injected dictionary failure")
}

func TestOnlineIndexPublicationFailure(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, e, "", "create database app")
	mustExecSQL(t, e, "app", "create table t(id int primary key,k int)")
	mustExecSQL(t, e, "app", "insert into t values(1,10),(2,20)")
	q := e.QueryExecutor
	repo := q.metadataRepo()
	q.metadata = failOnlineDictionary{repo}
	err := execSessionSQLErr(e, nil, "app", onlineAdd)
	q.metadata = repo
	require.ErrorContains(t, err, "injected dictionary failure")
	id := manager.SecondaryIndexTableID("app", "t")
	require.Nil(t, q.indexManager.GetIndexByName(id, "ix"))
	meta, err := (&SelectExecutor{}).loadTableMetaFromFrm(q.getDataDir(), "app", "t")
	require.NoError(t, err)
	for _, idx := range meta.Indices {
		require.NotEqual(t, "ix", idx.Name)
	}
	ctx := context.Background()
	tree, err := q.tableStorageManager.CreateBTreeManagerForTable(ctx, "app", "t")
	require.NoError(t, err)
	def := metadata.IndexMeta{Name: "ix", Columns: []string{"k"}}
	lo, hi, err := manager.SecondaryIndexFullRange(id, def)
	require.NoError(t, err)
	rows, err := tree.RangeSearch(ctx, lo, hi)
	require.NoError(t, err)
	require.Empty(t, rows)
	// Simulate a crash before publishing .frm. Retry must remove this orphan.
	stale, err := manager.EncodeSecondaryIndexKey(id, def, map[string]any{"k": 99}, []byte("99"))
	require.NoError(t, err)
	require.NoError(t, tree.Insert(ctx, stale, manager.EncodeSecondaryIndexValue([]byte("99"))))
	mustExecSQL(t, e, "app", onlineAdd)
	require.NoError(t, q.indexManager.ValidateIndex(manager.SecondaryIndexID(id, "ix")))
}

func TestOnlineIndexEmptyAndConcurrentBuilders(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, e, "", "create database app")
	mustExecSQL(t, e, "app", "create table t(id int primary key,k int)")
	require.ErrorContains(t, execSessionSQLErr(e, nil, "app", "alter table t add index bad(k), algorithm=copy,lock=none"), "ALGORITHM")
	require.ErrorContains(t, execSessionSQLErr(e, nil, "app", "alter table t add index bad(no_such_column),lock=none"), "unknown index column")
	finish := pauseOnlineIndex(t, e, onlineAdd)
	require.ErrorContains(t, execSessionSQLErr(e, newTestMySQLSession(), "app", "alter table t add index iy(k),lock=none"), "already active")
	mustExecSQL(t, e, "app", "insert into t values(1,44)")
	require.NoError(t, finish())
	require.NoError(t, e.QueryExecutor.indexManager.ValidateIndex(manager.SecondaryIndexID(manager.SecondaryIndexTableID("app", "t"), "ix")))
}
