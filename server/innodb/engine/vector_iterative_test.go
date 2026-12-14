package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server"
)

func sessionHasWarning(session server.MySQLServerSession, code string) bool {
	if session == nil {
		return false
	}
	warnings, _ := session.GetParamByName("warnings").([]Warning)
	for _, warning := range warnings {
		if strings.Contains(warning.Message, code) || fmt.Sprint(warning.Code) == code {
			return true
		}
	}
	return false
}

func newFilteredVectorExecutor(t *testing.T) (*XMySQLEngine, server.MySQLServerSession) {
	t.Helper()
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3), category VARCHAR(20))")
	for batch := 0; batch < 10; batch++ {
		var builder strings.Builder
		builder.WriteString("INSERT INTO t (id, v, category) VALUES ")
		for i := 0; i < 100; i++ {
			id := batch*100 + i + 1
			category := "common"
			if id == 501 || id == 777 || id == 999 {
				category = "rare"
			}
			if i > 0 {
				builder.WriteString(",")
			}
			builder.WriteString(fmt.Sprintf("(%d, STRING_TO_VECTOR('[%d,0,0]'), '%s')", id, id%100, category))
		}
		mustExecSessionSQL(t, e, s, "app", builder.String())
	}
	mustExecSessionSQL(t, e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
	return e, s
}

func TestVectorScanSkipsInvisibleAndUnderReturn(t *testing.T) {
	e, s := newFilteredVectorExecutor(t)
	rows := mustQuerySessionSQL(t, e, s, "app",
		"SELECT id FROM t WHERE category='rare' ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 2")
	require.Len(t, rows, 2)

	mustExecSessionSQL(t, e, s, "app", "SET vector_max_scan_tuples = 1")
	rows = mustQuerySessionSQL(t, e, s, "app",
		"SELECT id FROM t WHERE category='rare' ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 2")
	require.Less(t, len(rows), 2)
	require.True(t, sessionHasWarning(s, "ER_VECTOR_INDEX_SCAN_INSUFFICIENT"))
}
