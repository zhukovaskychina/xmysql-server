package engine

import (
	"fmt"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"
	servercommon "github.com/zhukovaskychina/xmysql-server/server/common"
)

// Exit without Close or test cleanups immediately after the commit response.
func TestVectorCommittedRowsSurviveProcessExit(t *testing.T) {
	const env = "XMYSQL_TEST_VECTOR_EXIT_DIR"
	if dir := os.Getenv(env); dir != "" {
		e := newTestStorageIntegratedExecutor(t, dir)
		s := newTestMySQLSession()
		s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
		mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
		run := func(sql string) { mustExecSessionSQL(t, e, s, "app", sql) }
		run("CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
		run("INSERT INTO t VALUES (1, STRING_TO_VECTOR('[9,0,0]'))")
		run("CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
		run("BEGIN")
		run("INSERT INTO t VALUES (2, STRING_TO_VECTOR('[0,0,0]'))")
		run("COMMIT")
		os.Exit(47)
	}
	dir := t.TempDir()
	child := exec.Command(os.Args[0], "-test.run=^TestVectorCommittedRowsSurviveProcessExit$")
	child.Env = append(os.Environ(), env+"="+dir)
	output, err := child.CombinedOutput()
	var status *exec.ExitError
	require.ErrorAs(t, err, &status, "%s", output)
	require.Equal(t, 47, status.ExitCode(), "%s", output)
	e := newTestStorageIntegratedExecutor(t, dir)
	rows := mustQuerySQL(t, e, "app", "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[0,0,0]'), 'EUCLIDEAN') LIMIT 1")
	require.Equal(t, "[[2]]", fmt.Sprint(rows))
	graph, ok := e.QueryExecutor.vectorIndexManager.Index("app", "t", "v")
	require.True(t, ok)
	require.Equal(t, 2, graph.Len())
}
