package engine

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQLUndoAdaptiveLongSnapshot(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	w, r := newTestMySQLSession(), newTestMySQLSession()
	u := e.txManager.GetUndoLogManager()
	mustExecSessionSQL(t, e, w, "", "create database app")
	for _, q := range []string{"create table t(id int primary key,k int,key ix(k))", "insert into t values(1,10)"} {
		mustExecSessionSQL(t, e, w, "app", q)
	}
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	mustExecSessionSQL(t, e, r, "app", "start transaction with consistent snapshot")
	for i := 0; i < 4; i++ {
		mustExecSessionSQL(t, e, w, "app", fmt.Sprintf("update t set k=%d where id=1", 20+i))
	}
	mustExecSessionSQL(t, e, w, "app", "delete from t where id=1")
	require.NoError(t, u.Purge())
	metric := func(name string) int64 {
		got := <-e.ExecuteQuery(nil, "select count from information_schema.innodb_metrics where name='"+name+"'", "")
		require.NoError(t, got.Err)
		rows := got.Data.(*SelectResult).Records
		require.Len(t, rows, 1, name)
		return rows[0].GetValues()[0].Int()
	}
	require.GreaterOrEqual(t, metric("purge_snapshot_pinned"), int64(5))
	require.Zero(t, metric("purge_eligible_records"))
	require.Zero(t, metric("purge_worker_count"))
	require.Positive(t, metric("purge_worker_limit"))
	require.Positive(t, metric("purge_batch_size"))
	require.Positive(t, metric("purge_pause_us"))
	for _, m := range []string{"purge_io_pressure", "purge_group_queue", "purge_sync_latency_us", "purge_throttle_count"} {
		require.GreaterOrEqual(t, metric(m), int64(0))
	}
	require.Equal(t, "[[10]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select k from t where id=1")))
	require.Empty(t, mustQuerySessionSQL(t, e, w, "app", "select k from t where id=1"))
	mustExecSessionSQL(t, e, r, "app", "commit")
	require.Eventually(t, func() bool {
		s := u.GetStats()
		return s.PendingPurge == 0 && s.Pages == 0 && s.PurgedRows > 0 && s.PurgedIndexes > 0
	}, 4*time.Second, 10*time.Millisecond)
	require.Zero(t, metric("purge_snapshot_pinned"))
}
