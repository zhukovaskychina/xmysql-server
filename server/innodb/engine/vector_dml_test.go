package engine

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vectorindex"
)

func newVectorIndexedExecutor(t *testing.T) (*XMySQLEngine, server.MySQLServerSession) {
	t.Helper()
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
	require.NoError(t, e.QueryExecutor.vectorIndexManager.RegisterIndex(
		"app", "t", "v", 3, vector.L2,
		vectorindex.Params{M: 16, EfConstruction: 64, MaxLevel: 16, Metric: vector.L2, Seed: 1},
	))
	require.NoError(t, e.QueryExecutor.vectorIndexManager.AddMeta(VectorIndexMeta{
		SchemaName: "app", TableName: "t", IndexName: "idx_v", ColumnName: "v",
		Dim: 3, Metric: "l2", M: 16, EfConstruction: 64, State: VectorIndexReady,
	}))
	return e, s
}

func testVector(t *testing.T, literal string) []byte {
	t.Helper()
	vec, err := vector.ParseString(literal)
	require.NoError(t, err)
	return vec
}

func TestVectorIndexMaintainsOnDML(t *testing.T) {
	e, s := newVectorIndexedExecutor(t)
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('[1,0,0]')), (2, STRING_TO_VECTOR('[0,1,0]'))")
	rows := mustQuerySessionSQL(t, e, s, "app", "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 1")
	require.Equal(t, "1", fmt.Sprint(rows[0][0]))

	idx, ok := e.QueryExecutor.vectorIndexManager.Index("app", "t", "v")
	require.True(t, ok)
	require.Equal(t, 2, idx.Len())
	hits := idx.Search(testVector(t, "[1,0,0]"), 1, 50)
	require.Len(t, hits, 1)
	locator, ok := idx.Locator(hits[0].ID)
	require.True(t, ok)
	require.Equal(t, []byte("1"), locator.Key)

	mustExecSessionSQL(t, e, s, "app", "UPDATE t SET v = STRING_TO_VECTOR('[0,0,1]') WHERE id = 1")
	mustExecSessionSQL(t, e, s, "app", "DELETE FROM t WHERE id = 2")
	rows = mustQuerySessionSQL(t, e, s, "app", "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[0,1,0]')) LIMIT 1")
	require.Equal(t, "1", fmt.Sprint(rows[0][0]))

	require.Equal(t, 1, idx.Len())
	hits = idx.Search(testVector(t, "[0,0,1]"), 1, 50)
	require.Len(t, hits, 1)
	locator, ok = idx.Locator(hits[0].ID)
	require.True(t, ok)
	require.Equal(t, []byte("1"), locator.Key)
}

func TestVectorIndexStaleSkipsDML(t *testing.T) {
	e, s := newVectorIndexedExecutor(t)
	manager := e.QueryExecutor.vectorIndexManager
	manager.MarkStale("app", "t", "v", "test stale")

	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('[1,0,0]'))")
	idx, ok := manager.Index("app", "t", "v")
	require.True(t, ok)
	require.Equal(t, 0, idx.Len())
}
