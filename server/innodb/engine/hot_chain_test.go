package engine

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/common"
)

// Queue in a known order. Each transaction uses a different increment
// so a missing or duplicated version cannot pass the final value check.
func pointChainFixture(t *testing.T, dir string, count, limit int, auto bool, before ...func(*XMySQLEngine)) (*XMySQLEngine, []*testMySQLSession, []<-chan *Result) {
	t.Helper()
	e := newTestStorageIntegratedExecutor(t, dir)
	sessions := make([]*testMySQLSession, count)
	updates := make([]<-chan *Result, count)
	for i := range sessions {
		sessions[i] = newTestMySQLSession()
	}
	owner := sessions[0]
	mustExecSessionSQL(t, e, owner, "", "create database app")
	mustExecSessionSQL(t, e, owner, "app", "create table t(id int primary key,n int)")
	mustExecSessionSQL(t, e, owner, "app", "insert into t values(7,0)")
	require.NoError(t, e.txManager.GetRedoLogManager().ConfigureGroupCommit(time.Second, limit))
	for _, observe := range before {
		observe(e)
	}
	for i, s := range sessions {
		if i == 0 || !auto {
			mustExecSessionSQL(t, e, s, "app", "begin")
		}
		sql := fmt.Sprintf("update t set n=n+%d where id=7", 1<<i)
		if i == 0 {
			mustExecSessionSQL(t, e, s, "app", sql)
			continue
		}
		updates[i] = e.ExecuteQuery(s, sql, "app")
		require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == i }, 3*time.Second, time.Millisecond)
	}
	return e, sessions, updates
}

func TestSQLPointChainPhysicalFences(t *testing.T) {
	for _, auto := range []bool{false, true} {
		t.Run(fmt.Sprintf("auto=%t", auto), func(t *testing.T) {
			counts := func(e *XMySQLEngine) []uint64 {
				r := e.txManager.GetRedoLogManager().GetStats()
				return []uint64{uint64(e.txManager.GetUndoLogManager().GetStats().WriteGroups), uint64(r.PageSyncs), uint64(r.TransactionSyncs)}
			}
			var before []uint64
			e, s, updates := pointChainFixture(t, t.TempDir(), 4, 8, auto, func(e *XMySQLEngine) { before = counts(e) })
			commits := []<-chan *Result{e.ExecuteQuery(s[0], "commit", "app")}
			for i := 1; i < len(s); i++ {
				require.NoError(t, (<-updates[i]).Err)
				if !auto {
					require.Equal(t, before, counts(e))
					commits = append(commits, e.ExecuteQuery(s[i], "commit", "app"))
				}
			}
			for _, c := range commits {
				require.NoError(t, (<-c).Err)
			}
			after := counts(e)
			logStats := e.txManager.GetRedoLogManager().GetStats()
			require.EqualValues(t, 1, logStats.UnifiedGroups)
			require.EqualValues(t, 4, logStats.UnifiedTransactions)
			stats := e.txManager.HotPipelineStats()
			require.EqualValues(t, 1, stats.SharedUndoGroups)
			require.EqualValues(t, 1, stats.SharedPageGroups)
			require.EqualValues(t, 4, stats.SharedPageUpdates)
			for i, name := range []string{"Undo", "Page WAL", "transaction WAL"} {
				require.EqualValues(t, []int{0, 1, 0}[i], after[i]-before[i], name)
			}
			require.Equal(t, "[[15]]", fmt.Sprint(mustQuerySessionSQL(t, e, s[0], "app", "select n from t where id=7")))
		})
	}
}

func TestSQLPointChainStatementBoundary(t *testing.T) {
	e, s, _ := pointChainFixture(t, t.TempDir(), 1, 8, false)
	w, r := s[0], newTestMySQLSession()
	run := func(sql string) { mustExecSessionSQL(t, e, w, "app", sql) }
	read := func(s *testMySQLSession) string {
		return fmt.Sprint(mustQuerySessionSQL(t, e, s, "app", "select n from t where id=7"))
	}
	u, wal := e.txManager.GetUndoLogManager(), e.txManager.GetRedoLogManager()
	undo, pages := u.GetStats().WriteGroups, wal.GetStats().PageSyncs
	run("rollback")
	require.Equal(t, undo, u.GetStats().WriteGroups)
	require.Equal(t, pages, wal.GetStats().PageSyncs)
	require.Equal(t, "[[0]]", read(r))
	run("begin")
	run("update t set n=n+3 where id=7")
	run("savepoint keep")
	require.Equal(t, "[[3]]", read(w))
	require.Equal(t, "[[0]]", read(r))
	run("update t set n=n+4 where id=7")
	run("rollback to savepoint keep")
	require.Equal(t, "[[3]]", read(w))
	run("commit")
	require.Equal(t, "[[3]]", read(r))
}

func TestSQLPointChain(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		limit, rollback, syncs, value int
		auto                          bool
	}{
		{"explicit", 8, -1, 1, 15, false},
		{"automatic", 8, -1, 1, 15, true},
		{"capped", 3, -1, 2, 15, false},
		{"middleRollback", 8, 2, 2, 11, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, s, updates := pointChainFixture(t, t.TempDir(), 4, tc.limit, tc.auto)
			wal := e.txManager.GetRedoLogManager()
			before := pointCommitBatches(wal)
			old := newTestMySQLSession()
			mustExecSessionSQL(t, e, old, "app", "start transaction with consistent snapshot")
			query := func(r *testMySQLSession) string {
				return fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=7"))
			}
			commits := []<-chan *Result{e.ExecuteQuery(s[0], "commit", "app")}
			for i := 1; i < len(s); i++ {
				require.NoError(t, (<-updates[i]).Err)
				if tc.auto {
					continue
				}
				if i == tc.rollback {
					mustExecSessionSQL(t, e, s[i], "app", "rollback")
					continue
				}
				if tc.syncs == 1 {
					require.Equal(t, before, pointCommitBatches(wal))
					require.Equal(t, "[[0]]", query(newTestMySQLSession()))
				}
				commits = append(commits, e.ExecuteQuery(s[i], "commit", "app"))
			}
			for _, c := range commits {
				require.NoError(t, (<-c).Err)
			}
			require.EqualValues(t, tc.syncs, pointCommitBatches(wal)-before)
			stats := e.txManager.HotPipelineStats()
			require.EqualValues(t, 1, stats.SharedPointFences)
			width := min(tc.limit, len(s))
			if tc.rollback >= 0 {
				width = tc.rollback
			}
			require.EqualValues(t, width, stats.SharedPointTransactions)
			require.EqualValues(t, width, stats.MaxPointChain)
			require.EqualValues(t, 1, stats.PointCollect.Count)
			require.Zero(t, stats.PointWindowExpirations)
			require.Equal(t, "[[0]]", query(old))
			mustExecSessionSQL(t, e, old, "app", "rollback")
			require.Equal(t, fmt.Sprintf("[[%d]]", tc.value), query(old))
			require.Zero(t, e.txManager.RangeLockStats().Pending)
		})
	}
}

func TestSQLPointChainLateVoteStartsNextBatch(t *testing.T) {
	e, s, updates := pointChainFixture(t, t.TempDir(), 5, 8, false)
	wal := e.txManager.GetRedoLogManager()
	before := pointCommitBatches(wal)
	first := e.ExecuteQuery(s[0], "commit", "app")
	require.NoError(t, (<-updates[1]).Err)
	second := e.ExecuteQuery(s[1], "commit", "app")
	require.NoError(t, (<-updates[2]).Err)
	require.Equal(t, before, pointCommitBatches(wal))
	// Leave the third transaction open past the collector deadline.
	for _, c := range []<-chan *Result{first, second} {
		select {
		case result := <-c:
			require.NoError(t, result.Err)
		case <-time.After(3 * time.Second):
			t.Fatal("late voter blocked the prefix")
		}
	}
	require.Equal(t, before+1, pointCommitBatches(wal))
	firstPlan := e.txManager.HotPipelineStats()
	require.EqualValues(t, 5, firstPlan.PointBatchLimit)
	require.EqualValues(t, 1, firstPlan.PointBackoffs)
	reader := newTestMySQLSession()
	query := func() string {
		return fmt.Sprint(mustQuerySessionSQL(t, e, reader, "app", "select n from t where id=7"))
	}
	require.Equal(t, "[[3]]", query())
	require.Equal(t, 2, e.txManager.RangeLockStats().Pending)
	third := e.ExecuteQuery(s[2], "commit", "app")
	require.NoError(t, (<-updates[3]).Err)
	fourth := e.ExecuteQuery(s[3], "commit", "app")
	require.NoError(t, (<-updates[4]).Err)
	require.Equal(t, "[[3]]", query())
	mustExecSessionSQL(t, e, s[4], "app", "commit")
	require.NoError(t, (<-third).Err)
	require.NoError(t, (<-fourth).Err)
	require.Equal(t, before+2, pointCommitBatches(wal))
	require.Equal(t, "[[31]]", query())
	nextPlan := e.txManager.HotPipelineStats()
	require.Positive(t, nextPlan.PointWindow)
	require.LessOrEqual(t, nextPlan.PointWindow, firstPlan.PointWindow/2)
	require.EqualValues(t, 3, nextPlan.PointBatchLimit)
	require.Zero(t, e.txManager.RangeLockStats().Timeouts)
	reader.SetParamByName("global_privileges", []common.PrivilegeType{common.AllPriv})
	for name, want := range map[string]int{
		"unified_wal_groups": 2, "unified_wal_transactions": 5,
		"overlap_handoffs": int(nextPlan.OverlapHandoffs), "overlap_prepared": int(nextPlan.OverlapPrepared),
		"coalesced_frames": 0, "coalesced_batches": 0, "coalesced_transactions": 0,
		"point_depth_limit": int(nextPlan.PointDepthLimit), "point_depth_peak": int(nextPlan.PointDepthPeak),
		"shared_point_fences": 2, "shared_point_transactions": 5, "max_point_chain": 3,
		"point_window_expirations": 1, "point_collect_count": 2, "point_batch_limit": 3,
		"point_backoffs": 1, "point_deadline_trims": 0,
		"shared_undo_groups": 2, "shared_page_groups": 2, "shared_page_updates": 5,
		"point_window_us": int(nextPlan.PointWindow.Microseconds()),
	} {
		result := <-e.ExecuteQuery(reader, "select count from information_schema.innodb_metrics where name='xmysql_hot_"+name+"'", "app")
		require.NoError(t, result.Err)
		rows := result.Data.(*SelectResult).Records
		require.Len(t, rows, 1, name)
		require.EqualValues(t, want, rows[0].GetValues()[0].Int(), name)
	}
}

func TestSQLPointChainOverlapSnapshot(t *testing.T) {
	e, s, updates := pointChainFixture(t, t.TempDir(), 4, 2, false)
	old := newTestMySQLSession()
	mustExecSessionSQL(t, e, old, "app", "start transaction with consistent snapshot")
	query := func(session *testMySQLSession) string {
		return fmt.Sprint(mustQuerySessionSQL(t, e, session, "app", "select n from t where id=7"))
	}
	first := e.ExecuteQuery(s[0], "commit", "app")
	require.NoError(t, (<-updates[1]).Err)
	second := e.ExecuteQuery(s[1], "commit", "app")
	require.NoError(t, (<-updates[2]).Err)
	require.NoError(t, (<-first).Err)
	require.NoError(t, (<-second).Err)
	middle := newTestMySQLSession()
	mustExecSessionSQL(t, e, middle, "app", "start transaction with consistent snapshot")
	require.Equal(t, "[[3]]", query(middle))
	third := e.ExecuteQuery(s[2], "commit", "app")
	require.NoError(t, (<-updates[3]).Err)
	mustExecSessionSQL(t, e, s[3], "app", "commit")
	require.NoError(t, (<-third).Err)
	require.Equal(t, "[[0]]", query(old))
	require.Equal(t, "[[3]]", query(middle))
	require.Equal(t, "[[15]]", query(newTestMySQLSession()))
	mustExecSessionSQL(t, e, old, "app", "rollback")
	mustExecSessionSQL(t, e, middle, "app", "rollback")
	require.EqualValues(t, 2, e.txManager.GetRedoLogManager().GetStats().UnifiedGroups)
	require.Zero(t, e.txManager.RangeLockStats().Timeouts)
}

func TestSQLPointChainAdaptiveSize(t *testing.T) {
	// The configured cap allows ten, but a fresh row admits at most eight.
	e, s, updates := pointChainFixture(t, t.TempDir(), 10, 16, true)
	wal := e.txManager.GetRedoLogManager()
	before := pointCommitBatches(wal)
	mustExecSessionSQL(t, e, s[0], "app", "commit")
	for _, done := range updates[1:] {
		require.NoError(t, (<-done).Err)
	}
	stats := e.txManager.HotPipelineStats()
	require.Equal(t, before+2, pointCommitBatches(wal))
	require.EqualValues(t, 8, stats.MaxPointChain)
	require.EqualValues(t, 2, stats.SharedPointFences)
	require.EqualValues(t, 10, stats.SharedPointTransactions)
	require.EqualValues(t, 2, stats.PointBatchLimit)
	require.Zero(t, stats.PointWindowExpirations)
	require.Zero(t, e.txManager.RangeLockStats().Pending)
	require.Equal(t, "[[1023]]", fmt.Sprint(mustQuerySessionSQL(t, e, s[0], "app", "select n from t where id=7")))
}

func TestSQLPointChainUnifiedCrash(t *testing.T) {
	const child = "XMYSQL_UNIFIED_CRASH_DIR"
	if dir := os.Getenv(child); dir != "" {
		e, s, updates := pointChainFixture(t, dir, 4, 8, false)
		ids := e.txManager.GetActiveTransactionIDs()
		require.Len(t, ids, 4)
		raw, err := json.Marshal(ids)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "ids.json"), raw, 0600))
		var commits []<-chan *Result
		for i, session := range s {
			if i > 0 {
				require.NoError(t, (<-updates[i]).Err)
			}
			commits = append(commits, e.ExecuteQuery(session, "commit", "app"))
		}
		for _, c := range commits {
			require.NoError(t, (<-c).Err)
		}
		w := e.txManager.GetRedoLogManager()
		require.EqualValues(t, 4, w.GetStats().UnifiedTransactions)
		if os.Getenv("XMYSQL_UNIFIED_CHECKPOINT") == "true" {
			require.NoError(t, w.CheckpointPages())
		}
		os.Exit(77)
	}
	for _, checkpoint := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkpoint=%t", checkpoint), func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestSQLPointChainUnifiedCrash$")
			cmd.Env = append(os.Environ(), child+"="+dir, fmt.Sprintf("XMYSQL_UNIFIED_CHECKPOINT=%t", checkpoint))
			out, err := cmd.CombinedOutput()
			var status *exec.ExitError
			require.ErrorAs(t, err, &status)
			require.Equal(t, 77, status.ExitCode(), "%s", out)
			var ids []uint64
			raw, err := os.ReadFile(filepath.Join(dir, "ids.json"))
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(raw, &ids))
			e := newTestStorageIntegratedExecutor(t, dir)
			for _, id := range ids {
				found, err := e.txManager.GetRedoLogManager().HasCommittedTransaction(int64(id))
				require.NoError(t, err)
				require.True(t, found, "missing transaction %d", id)
			}
			r := newTestMySQLSession()
			query := func() string { return fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=7")) }
			require.Equal(t, "[[15]]", query())
			mustExecSessionSQL(t, e, r, "app", "update t set n=n+16 where id=7")
			require.Equal(t, "[[31]]", query())
		})
	}
}

func TestSQLPointChainCrashRecovery(t *testing.T) {
	const child = "XMYSQL_CHAIN_CRASH_DIR"
	if dir := os.Getenv(child); dir != "" {
		e, s, updates := pointChainFixture(t, dir, 4, 8, false)
		wal := e.txManager.GetRedoLogManager()
		wal.SetUnifiedPointWAL(false) // legacy per-member marker truncation
		before := pointCommitBatches(wal)
		var commits []<-chan *Result
		for i, session := range s {
			if i > 0 {
				require.NoError(t, (<-updates[i]).Err)
			}
			require.Equal(t, before, pointCommitBatches(wal))
			if i == 3 && os.Getenv("XMYSQL_CHAIN_BEFORE_SYNC") == "true" {
				os.Exit(77)
			}
			commits = append(commits, e.ExecuteQuery(session, "commit", "app"))
		}
		for _, c := range commits {
			require.NoError(t, (<-c).Err)
		}
		require.Equal(t, before+1, pointCommitBatches(wal))
		os.Exit(77)
	}
	// -1 stops while versions are private. 0 keeps the page MTR but
	// tears the first transaction marker.
	for prefix := -1; prefix <= 4; prefix++ {
		t.Run(fmt.Sprintf("prefix%d", prefix), func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestSQLPointChainCrashRecovery$")
			cmd.Env = append(os.Environ(), child+"="+dir, fmt.Sprintf("XMYSQL_CHAIN_BEFORE_SYNC=%t", prefix < 0))
			out, err := cmd.CombinedOutput()
			var status *exec.ExitError
			require.ErrorAs(t, err, &status)
			require.Equal(t, 77, status.ExitCode(), "%s", out)
			if prefix >= 0 && prefix < 4 {
				tearPointCommit(t, dir, 4-prefix)
			}
			e := newTestStorageIntegratedExecutor(t, dir)
			r := newTestMySQLSession()
			value := (1 << max(0, prefix)) - 1
			query := func() string { return fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=7")) }
			require.Equal(t, fmt.Sprintf("[[%d]]", value), query())
			mustExecSessionSQL(t, e, r, "app", "update t set n=n+16 where id=7")
			require.Equal(t, fmt.Sprintf("[[%d]]", value+16), query())
		})
	}
}
