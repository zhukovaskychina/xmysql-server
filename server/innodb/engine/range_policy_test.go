package engine

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
)

func TestSQLRangeQueueUndoVictim(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	mustExecSessionSQL(t, e, a, "app", "create table t(id int primary key,n int)")
	for _, s := range []*testMySQLSession{a, b} {
		mustExecSessionSQL(t, e, s, "app", "set session innodb_lock_wait_timeout=5")
		mustExecSessionSQL(t, e, s, "app", "begin")
	}
	mustExecSessionSQL(t, e, a, "app", "insert into t values(1,10)")
	mustExecSessionSQL(t, e, b, "app", "insert into t values(2,20),(3,30),(4,40)")
	first := e.ExecuteQuery(a, "select id from t where id=2 for update", "app")
	require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, 2*time.Second, time.Millisecond)
	require.Empty(t, mustQuerySessionSQL(t, e, b, "app", "select id from t where id=1 for update"))
	require.ErrorContains(t, (<-first).Err, "deadlock")
	mustExecSessionSQL(t, e, b, "app", "commit")
	rows := mustQuerySessionSQL(t, e, a, "app", "select id from t order by id")
	require.Len(t, rows, 3)
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where id=1"))
	require.Empty(t, e.txManager.RangeWaitEdges())
}

func TestSQLRangeQueuePurgeGap(t *testing.T) {
	for _, tc := range []struct{ name, insert string }{
		{"primary", "(20,40)"}, {"secondary", "(40,20)"}, {"duplicate", "(40,20)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestStorageIntegratedExecutor(t, t.TempDir())
			a, b := newTestMySQLSession(), newTestMySQLSession()
			mustExecSessionSQL(t, e, a, "", "create database app")
			mustExecSessionSQL(t, e, a, "app", "create table t(id int primary key,k int,key ix(k))")
			mustExecSessionSQL(t, e, a, "app", "insert into t values(2,2),(10,10),(30,30)")
			if tc.name == "duplicate" {
				mustExecSessionSQL(t, e, a, "app", "insert into t values(11,10)")
			}
			u := e.txManager.GetUndoLogManager()
			u.SetPurgeThreshold(time.Hour)
			// An RR transaction pins the old image and defers purge. Install
			// the same gap directly in an unpinned transaction so that real
			// SQL DELETE, physical reclamation and INSERT can run concurrently.
			owner, err := e.txManager.Begin(false, manager.TRX_ISO_READ_UNCOMMITTED)
			require.NoError(t, err)
			index := ""
			if tc.name != "primary" {
				index = "ix"
			}
			gap := neighborGap(index, 8, manager.IndexNeighbors{Before: string(appendPart(nil, 2)), After: string(appendPart(nil, 10))})
			require.NoError(t, e.txManager.LockKeyRange(context.Background(), owner.ID, "app.t", gap, true))
			mustExecSessionSQL(t, e, b, "app", "set session innodb_lock_wait_timeout=5")
			mustExecSessionSQL(t, e, b, "app", "delete from t where id=10")
			u.SetPurgeThreshold(0)
			require.NoError(t, u.Purge())
			require.Positive(t, u.GetStats().PurgedRows, "%+v", u.GetStats())
			if index != "" {
				require.Positive(t, u.GetStats().PurgedIndexes, "%+v", u.GetStats())
			}
			w := e.ExecuteQuery(b, "insert into t values"+tc.insert, "app")
			if tc.name == "duplicate" {
				require.NoError(t, (<-w).Err)
				require.NoError(t, e.txManager.Commit(owner))
				return
			}
			require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, time.Second, time.Millisecond)
			require.NoError(t, e.txManager.Commit(owner))
			require.NoError(t, (<-w).Err)
		})
	}
}

func TestSQLRangeQueueGapPinned(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b := newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	mustExecSessionSQL(t, e, a, "app", "create table t(id int primary key)")
	mustExecSessionSQL(t, e, a, "app", "insert into t values(2),(10),(30)")
	u := e.txManager.GetUndoLogManager()
	u.SetPurgeThreshold(time.Hour)
	mustExecSessionSQL(t, e, a, "app", "set session xmysql_next_key_locking=1")
	mustExecSessionSQL(t, e, a, "app", "begin")
	require.Empty(t, mustQuerySessionSQL(t, e, a, "app", "select id from t where id=5 for update"))
	mustExecSessionSQL(t, e, b, "app", "delete from t where id=10")
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	require.Zero(t, u.GetStats().PurgedRows)
	require.Positive(t, u.GetStats().PurgePlan.Pinned)
	mustExecSessionSQL(t, e, a, "app", "commit")
	require.NoError(t, u.Purge())
	require.Positive(t, u.GetStats().PurgedRows)
}
