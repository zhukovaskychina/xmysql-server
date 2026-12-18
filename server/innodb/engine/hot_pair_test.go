package engine

import (
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
)

func pointCommitBatches(wal *manager.RedoLogManager) uint64 {
	s := wal.GetStats()
	return s.TransactionSyncs + s.UnifiedGroups
}

func TestSQLPointPairCrashRecovery(t *testing.T) {
	const child = "XMYSQL_POINT_PAIR_CRASH"
	if dir := os.Getenv(child); dir != "" {
		e := newTestStorageIntegratedExecutor(t, dir)
		a, b := newTestMySQLSession(), newTestMySQLSession()
		mustExecSessionSQL(t, e, a, "", "create database app")
		run := func(q string) { mustExecSessionSQL(t, e, a, "app", q) }
		run("create table t(id int primary key,n int)")
		run("insert into t values(7,0)")
		wal := e.txManager.GetRedoLogManager()
		wal.SetUnifiedPointWAL(false) // legacy per-member marker truncation
		require.NoError(t, wal.ConfigureGroupCommit(time.Second, 8))
		run("begin")
		run("update t set n=n+1 where id=7")
		mustExecSessionSQL(t, e, b, "app", "begin")
		second := e.ExecuteQuery(b, "update t set n=n+1 where id=7", "app")
		require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, 3*time.Second, time.Millisecond)
		before := pointCommitBatches(wal)
		first := e.ExecuteQuery(a, "commit", "app")
		require.NoError(t, (<-second).Err)
		require.Equal(t, before, pointCommitBatches(wal))
		switch os.Getenv("XMYSQL_PAIR_PREFIX") {
		case "1":
			// A non-commit command forces just the first marker.
			mustQuerySessionSQL(t, e, b, "app", "select n from t where id=7")
			require.NoError(t, (<-first).Err)
		case "2", "torn":
			mustExecSessionSQL(t, e, b, "app", "commit")
			require.NoError(t, (<-first).Err)
			require.EqualValues(t, 1, e.txManager.HotPipelineStats().SharedPointFences)
		}
		os.Exit(77)
	}
	for _, prefix := range []string{"0", "1", "2", "torn"} {
		t.Run(prefix, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestSQLPointPairCrashRecovery$")
			cmd.Env = append(os.Environ(), child+"="+dir, "XMYSQL_PAIR_PREFIX="+prefix)
			out, err := cmd.CombinedOutput()
			var status *exec.ExitError
			require.ErrorAs(t, err, &status)
			require.Equal(t, 77, status.ExitCode(), "%s", out)
			want := prefix
			if prefix == "torn" {
				// Model a short write of the second marker using only the
				// isolated crash fixture. The first complete marker must survive.
				tearPointCommit(t, dir, 1)
				want = "1"
			}
			e := newTestStorageIntegratedExecutor(t, dir)
			r := newTestMySQLSession()
			require.Equal(t, "[["+want+"]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=7")))
		})
	}
}
func TestSQLPointPairOneFence(t *testing.T) {
	for _, mode := range []string{"explicit", "autocommit", "rollback", "read", "late", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			e := newTestStorageIntegratedExecutor(t, t.TempDir())
			a, b, r := newTestMySQLSession(), newTestMySQLSession(), newTestMySQLSession()
			mustExecSessionSQL(t, e, a, "", "create database app")
			run := func(q string) { mustExecSessionSQL(t, e, a, "app", q) }
			run("create table t(id int primary key,n int)")
			run("insert into t values(7,0)")
			wal := e.txManager.GetRedoLogManager()
			require.NoError(t, wal.ConfigureGroupCommit(500*time.Millisecond, 8))
			if mode == "late" {
				require.NoError(t, wal.ConfigureGroupCommit(15*time.Millisecond, 8))
			}
			if mode == "disabled" {
				require.NoError(t, wal.ConfigureGroupCommit(500*time.Millisecond, 1))
			}
			run("begin")
			run("update t set n=n+1 where id=7")
			if mode != "autocommit" {
				mustExecSessionSQL(t, e, b, "app", "begin")
			}
			second := e.ExecuteQuery(b, "update t set n=n+1 where id=7", "app")
			require.Eventually(t, func() bool { return e.txManager.RangeLockStats().Pending == 1 }, 3*time.Second, time.Millisecond)
			before := pointCommitBatches(wal)
			first := e.ExecuteQuery(a, "commit", "app")
			require.NoError(t, (<-second).Err)
			if mode == "late" || mode == "disabled" {
				select {
				case result := <-first:
					require.NoError(t, result.Err)
				case <-time.After(2 * time.Second):
					t.Fatal("leader stuck waiting for follower")
				}
				require.Equal(t, before+1, pointCommitBatches(wal))
				require.Equal(t, "[[1]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=7")))
				mustExecSessionSQL(t, e, b, "app", "commit")
				require.Equal(t, before+2, pointCommitBatches(wal))
				require.Zero(t, e.txManager.HotPipelineStats().SharedPointFences)
				return
			}
			if mode != "autocommit" {
				require.Equal(t, before, pointCommitBatches(wal), "predecessor flushed alone")
				require.Equal(t, "[[0]]", fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=7")))
			}
			if mode == "read" {
				require.Equal(t, "[[2]]", fmt.Sprint(mustQuerySessionSQL(t, e, b, "app", "select n from t where id=7")))
				require.Equal(t, before+1, pointCommitBatches(wal))
			}
			if mode == "rollback" {
				mustExecSessionSQL(t, e, b, "app", "rollback")
			} else if mode != "autocommit" {
				mustExecSessionSQL(t, e, b, "app", "commit")
			}
			require.NoError(t, (<-first).Err)
			want := "[[2]]"
			if mode == "rollback" {
				want = "[[1]]"
			}
			if mode != "read" {
				require.EqualValues(t, 1, pointCommitBatches(wal)-before)
			}
			require.Equal(t, want, fmt.Sprint(mustQuerySessionSQL(t, e, r, "app", "select n from t where id=7")))
		})
	}
}

// Leave a partial commit header at the specified distance from the end
// of this test's private transaction WAL.
func tearPointCommit(t *testing.T, dir string, fromEnd int) {
	t.Helper()
	cut := false
	require.NoError(t, filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.Name() != "redo.log" || info.Size() < 54 {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var offsets []int
		for pos := 0; pos < len(data); {
			require.GreaterOrEqual(t, len(data)-pos, 27)
			if data[pos+24] == manager.LOG_TYPE_TXN_COMMIT {
				offsets = append(offsets, pos)
			}
			pos += 27 + int(binary.BigEndian.Uint16(data[pos+25:]))
		}
		require.False(t, cut)
		cut = true
		require.GreaterOrEqual(t, len(offsets), fromEnd)
		return os.Truncate(path, int64(offsets[len(offsets)-fromEnd]+12))
	}))
	require.True(t, cut)
}
