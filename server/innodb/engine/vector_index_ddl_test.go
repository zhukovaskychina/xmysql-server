package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server"
	servercommon "github.com/zhukovaskychina/xmysql-server/server/common"
)

func newVectorTestExecutor(t *testing.T) (*XMySQLEngine, server.MySQLServerSession) {
	t.Helper()
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	return e, s
}

func TestCreateVectorIndexOnPrimaryKeyTable(t *testing.T) {
	e, s := newVectorTestExecutor(t)
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
	mustExecSessionSQL(t, e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW WITH (metric='cosine', m=16, ef_construction=64)")
	rows := mustQuerySessionSQL(t, e, s, "app", "SELECT state FROM mysql.xmysql_vector_indexes WHERE table_name='t' AND index_name='idx_v'")
	require.Len(t, rows, 1)
	require.Equal(t, "READY", rows[0][0])
}

func TestCreateVectorIndexBuildsExistingRowsAndMaintainsDML(t *testing.T) {
	e, s := newVectorTestExecutor(t)
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('[1,0,0]')), (2, STRING_TO_VECTOR('[0,1,0]')), (3, STRING_TO_VECTOR('[0,0,1]'))")
	mustExecSessionSQL(t, e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
	idx, ok := e.QueryExecutor.vectorIndexManager.Index("app", "t", "v")
	require.True(t, ok)
	require.Equal(t, 3, idx.Len())
	hits := idx.Search(testVector(t, "[1,0,0]"), 1, 50)
	require.Len(t, hits, 1)
	locator, ok := idx.Locator(hits[0].ID)
	require.True(t, ok)
	require.Equal(t, []byte("1"), locator.Key)

	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (4, STRING_TO_VECTOR('[0,0,1]'))")
	require.Equal(t, 4, idx.Len())
}

func TestCreateVectorIndexRejectsNoPK(t *testing.T) {
	e, s := newVectorTestExecutor(t)
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (v VECTOR(3))")
	err := execSessionSQLErr(e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v)")
	require.ErrorContains(t, err, "primary key")
}

func TestCreateVectorIndexRejectsNonVectorColumn(t *testing.T) {
	e, s := newVectorTestExecutor(t)
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(10))")
	err := execSessionSQLErr(e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v)")
	require.ErrorContains(t, err, "vector")
}

func TestCreateIndexBuildFailureMarksFailed(t *testing.T) {
	e, s := newVectorTestExecutor(t)
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
	mustExecSessionSQL(t, e, s, "app", "SET GLOBAL vector_index_build_mem = 0")
	err := execSessionSQLErr(e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
	require.Error(t, err)
	rows := mustQuerySessionSQL(t, e, s, "app",
		"SELECT state FROM mysql.xmysql_vector_indexes WHERE index_name='idx_v'")
	require.Len(t, rows, 1)
	require.Equal(t, "FAILED", rows[0][0])
}
