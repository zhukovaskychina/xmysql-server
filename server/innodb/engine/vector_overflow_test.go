package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	servercommon "github.com/zhukovaskychina/xmysql-server/server/common"
)

func vectorLiteral(dim, hot int) string {
	values := make([]string, dim)
	for i := range values {
		if i == hot {
			values[i] = "1"
		} else {
			values[i] = "0"
		}
	}
	return "[" + strings.Join(values, ",") + "]"
}

func TestVectorOverflowInsertAndExactQuery(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(4096))")

	first := vectorLiteral(4096, 0)
	second := vectorLiteral(4096, 1)
	mustExecSessionSQL(t, e, s, "app", fmt.Sprintf("INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('%s'))", first))
	mustExecSessionSQL(t, e, s, "app", fmt.Sprintf("INSERT INTO t (id, v) VALUES (2, STRING_TO_VECTOR('%s'))", second))

	rows := mustQuerySessionSQL(t, e, s, "app", "SELECT id, VECTOR_DIM(v) FROM t WHERE id=1")
	require.Len(t, rows, 1)
	require.Equal(t, "1", fmt.Sprint(rows[0][0]))
	require.Equal(t, "4096", fmt.Sprint(rows[0][1]))

	rows = mustQuerySessionSQL(t, e, s, "app",
		fmt.Sprintf("SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('%s'), 'EUCLIDEAN') LIMIT 1", second))
	require.Len(t, rows, 1)
	require.Equal(t, "2", fmt.Sprint(rows[0][0]))
}
