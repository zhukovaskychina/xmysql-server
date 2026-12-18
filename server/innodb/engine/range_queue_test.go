package engine

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSQLRangeQueueWriterPriority(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b, c := newTestMySQLSession(), newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	mustExecSessionSQL(t, e, a, "app", "create table t(id int primary key, n int)")
	mustExecSessionSQL(t, e, a, "app", "insert into t values(1,0),(2,10)")
	for _, s := range []*testMySQLSession{a, b, c} {
		mustExecSessionSQL(t, e, s, "app", "set session innodb_lock_wait_timeout=4")
		mustExecSessionSQL(t, e, s, "app", "begin")
	}
	const read = "select n from t where id=1 lock in share mode"
	require.Len(t, mustQuerySessionSQL(t, e, a, "app", read), 1)
	writer := e.ExecuteQuery(b, "select n from t where id=1 for update", "app")
	require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, 2*time.Second, time.Millisecond)
	reader := e.ExecuteQuery(c, read, "app")
	require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 2 }, 2*time.Second, time.Millisecond)
	metrics := mustSelectResultSQL(t, e, "", "select count from information_schema.innodb_metrics where name='xmysql_range_lock_pending'")
	require.Len(t, metrics.Records, 1)
	require.EqualValues(t, 2, metrics.Records[0].GetValues()[0].Int())
	mustExecSessionSQL(t, e, newTestMySQLSession(), "app", "update t set n=11 where id=2")
	mustExecSessionSQL(t, e, a, "app", "commit")
	require.NoError(t, (<-writer).Err)
	select {
	case <-reader:
		t.Fatal("reader passed the write lock")
	default:
	}
	mustExecSessionSQL(t, e, b, "app", "update t set n=1 where id=1")
	mustExecSessionSQL(t, e, b, "app", "commit")
	result := <-reader
	require.NoError(t, result.Err)
	require.EqualValues(t, 1, result.Data.(*SelectResult).Records[0].GetValues()[0].Int())
	mustExecSessionSQL(t, e, c, "app", "commit")
	require.Empty(t, e.txManager.RangeWaitEdges())
	require.Zero(t, e.txManager.RangeLockStats().Deadlocks)
}

func TestSQLRangeQueueHotRow(t *testing.T) {
	for _, physical := range []bool{false, true} {
		t.Run(fmt.Sprintf("next_key=%t", physical), func(t *testing.T) { testSQLRangeHotRow(t, physical) })
	}
}

func testSQLRangeHotRow(t *testing.T, physical bool) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	admin := newTestMySQLSession()
	mustExecSessionSQL(t, e, admin, "", "create database app")
	mustExecSessionSQL(t, e, admin, "app", "create table counter(id int primary key, n int)")
	mustExecSessionSQL(t, e, admin, "app", "insert into counter values(1,0)")
	const clients = 8
	const rounds = 10
	start := make(chan struct{})
	results := make(chan error, clients)
	for range clients {
		s := newTestMySQLSession()
		mustExecSessionSQL(t, e, s, "app", "set session innodb_lock_wait_timeout=5")
		if physical {
			mustExecSessionSQL(t, e, s, "app", "set session xmysql_next_key_locking=1")
		}
		go func() {
			<-start
			for i := range rounds {
				for _, sql := range []string{"begin", "update counter set n=n+1 where id=1", "commit"} {
					if err := execSessionSQLErr(e, s, "app", sql); err != nil {
						_ = execSessionSQLErr(e, s, "app", "rollback")
						results <- fmt.Errorf("round %d %s: %w", i, sql, err)
						return
					}
				}
			}
			results <- nil
		}()
	}
	close(start)
	var failure error
	for range clients {
		failure = errors.Join(failure, <-results)
	}
	require.NoError(t, failure)
	rows := mustQuerySessionSQL(t, e, admin, "app", "select n from counter where id=1")
	require.Equal(t, fmt.Sprint(clients*rounds), fmt.Sprint(rows[0][0]))
	require.Empty(t, e.txManager.RangeWaitEdges())
	t.Logf("transactions=%d stats=%+v", clients*rounds, e.txManager.RangeLockStats())
}

func TestSQLRangeQueueDeleteOpensGap(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	a, b, c := newTestMySQLSession(), newTestMySQLSession(), newTestMySQLSession()
	mustExecSessionSQL(t, e, a, "", "create database app")
	mustExecSessionSQL(t, e, a, "app", "create table t(id int primary key)")
	mustExecSessionSQL(t, e, a, "app", "insert into t values(2),(10),(30)")
	for _, s := range []*testMySQLSession{a, b, c} {
		mustExecSessionSQL(t, e, s, "app", "set session innodb_lock_wait_timeout=5")
	}
	mustExecSessionSQL(t, e, b, "app", "set session xmysql_next_key_locking=1")
	for _, s := range []*testMySQLSession{a, b} {
		mustExecSessionSQL(t, e, s, "app", "begin")
	}
	const lock = "select id from t where id=10 for update"
	require.Len(t, mustQuerySessionSQL(t, e, a, "app", lock), 1)
	reader := e.ExecuteQuery(b, lock, "app")
	require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, 2*time.Second, time.Millisecond)
	mustExecSessionSQL(t, e, a, "app", "delete from t where id=10")
	mustExecSessionSQL(t, e, a, "app", "commit")
	result := <-reader
	require.NoError(t, result.Err)
	require.Empty(t, result.Data.(*SelectResult).Records)
	insert := e.ExecuteQuery(c, "insert into t values(29)", "app")
	require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, 2*time.Second, time.Millisecond)
	mustExecSessionSQL(t, e, b, "app", "commit")
	require.NoError(t, (<-insert).Err)
	require.Empty(t, e.txManager.RangeWaitEdges())
}
