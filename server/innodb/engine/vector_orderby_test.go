package engine

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server"
)

func newVectorTableExecutor(t *testing.T) (*XMySQLEngine, server.MySQLServerSession) {
	t.Helper()
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
	for i, literal := range []string{"[0,0,1]", "[0,1,0]", "[1,0,0]"} {
		id := i + 1
		mustExecSessionSQL(t, e, s, "app", fmt.Sprintf("INSERT INTO t (id) VALUES (%d)", id))
		mustExecSessionSQL(t, e, s, "app", fmt.Sprintf("UPDATE t SET v = STRING_TO_VECTOR('%s') WHERE id = %d", literal, id))
	}
	return e, s
}

func TestOrderByVectorDistanceAndAlias(t *testing.T) {
	e, s := newVectorTableExecutor(t)
	aliased := mustQuerySessionSQL(t, e, s, "app",
		"SELECT id, DISTANCE(v, STRING_TO_VECTOR('[1,0,0]'), 'EUCLIDEAN') AS d FROM t ORDER BY d LIMIT 2")
	require.Equal(t, "3", fmt.Sprint(aliased[0][0]))

	rows := mustQuerySessionSQL(t, e, s, "app",
		"SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]'), 'EUCLIDEAN') LIMIT 2")
	require.Equal(t, "3", fmt.Sprint(rows[0][0]))
}
