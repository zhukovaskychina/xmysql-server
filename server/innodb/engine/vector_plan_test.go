package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func markIndexStaleForTest(t *testing.T, e *XMySQLEngine, schema, table, index string) {
	t.Helper()
	require.NoError(t, e.QueryExecutor.vectorIndexManager.MarkStaleByIndex(schema, table, index, "test stale"))
}

func TestExplainUsesVectorIndexScan(t *testing.T) {
	e, s := newVectorIndexedExecutor(t)
	got := <-e.ExecuteQuery(s, "EXPLAIN SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 5", "app")
	require.NoError(t, got.Err)
	require.Contains(t, strings.ToLower(fmt.Sprint(got.Data)), "vector index scan")
}

func TestStaleIndexFallsBackToExact(t *testing.T) {
	e, s := newVectorIndexedExecutor(t)
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('[1,0,0]'))")
	markIndexStaleForTest(t, e, "app", "t", "idx_v")
	rows := mustQuerySessionSQL(t, e, s, "app",
		"SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 1")
	require.Len(t, rows, 1)
}

func TestVectorQueryDimMismatch(t *testing.T) {
	e, s := newVectorIndexedExecutor(t)
	err := execSessionSQLErr(e, s, "app",
		"SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0]')) LIMIT 1")
	require.ErrorContains(t, err, "dimension")
}
