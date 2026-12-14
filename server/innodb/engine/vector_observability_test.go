package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server"
)

func executeRawRows(t *testing.T, e *XMySQLEngine, s server.MySQLServerSession, databaseName, sql string) [][]interface{} {
	t.Helper()
	got := <-e.ExecuteQuery(s, sql, databaseName)
	require.NoError(t, got.Err)
	data, ok := got.Data.(map[string]interface{})
	require.True(t, ok, "expected raw row payload, got %T", got.Data)
	rows, ok := data["rows"].([][]interface{})
	require.True(t, ok, "expected raw rows, got %T", data["rows"])
	return rows
}

func TestVectorVariablesAndShowIndex(t *testing.T) {
	e, s := newVectorIndexedExecutor(t)
	mustExecSessionSQL(t, e, s, "app", "SET vector_ef_search = 100")
	got := mustSelectResultSessionSQL(t, e, s, "app", "SELECT @@vector_ef_search")
	require.Len(t, got.Records, 1)
	require.Equal(t, int64(100), got.Records[0].GetValues()[0].Int())

	rows := executeRawRows(t, e, s, "app", "SHOW INDEX FROM t")
	display := strings.ToLower(fmt.Sprint(rows))
	require.Contains(t, display, "hnsw")
	require.Contains(t, display, "metric=l2")

	rows = mustQuerySessionSQL(t, e, s, "app",
		"SELECT state, index_name FROM information_schema.xmysql_vector_indexes WHERE index_name='idx_v'")
	require.Len(t, rows, 1)
	require.Equal(t, "READY", rows[0][0])
	require.Equal(t, "idx_v", rows[0][1])

	rows = mustQuerySessionSQL(t, e, s, "app",
		"SELECT state, processed FROM information_schema.xmysql_vector_index_progress WHERE index_name='idx_v'")
	require.Len(t, rows, 1)
	require.Equal(t, "READY", rows[0][0])
}
