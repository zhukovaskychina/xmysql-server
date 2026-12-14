package engine

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	servercommon "github.com/zhukovaskychina/xmysql-server/server/common"
)

func TestDropVectorIndexRemovesStateAndAllowsRebuild(t *testing.T) {
	dataDir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dataDir)
	s := newTestMySQLSession()
	s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('[1,0,0]'))")
	mustExecSessionSQL(t, e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")

	sidecar := vectorIndexSidecarPath(dataDir, "app", "t", "v")
	_, err := os.Stat(sidecar)
	require.NoError(t, err)

	mustExecSessionSQL(t, e, s, "app", "DROP INDEX idx_v ON t")

	rows := mustQuerySessionSQL(t, e, s, "app", "SELECT index_name FROM mysql.xmysql_vector_indexes")
	require.Empty(t, rows)
	_, ok := e.QueryExecutor.vectorIndexManager.Index("app", "t", "v")
	require.False(t, ok)
	_, err = os.Stat(sidecar)
	require.True(t, os.IsNotExist(err))

	mustExecSessionSQL(t, e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
	rows = mustQuerySessionSQL(t, e, s, "app", "SELECT state FROM mysql.xmysql_vector_indexes WHERE index_name='idx_v'")
	require.Len(t, rows, 1)
	require.Equal(t, "READY", rows[0][0])
}

func TestDropTableRemovesVectorIndexState(t *testing.T) {
	dataDir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dataDir)
	s := newTestMySQLSession()
	s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
	mustExecSessionSQL(t, e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
	sidecar := vectorIndexSidecarPath(dataDir, "app", "t", "v")

	mustExecSessionSQL(t, e, s, "app", "DROP TABLE t")

	rows := mustQuerySessionSQL(t, e, s, "app", "SELECT index_name FROM mysql.xmysql_vector_indexes")
	require.Empty(t, rows)
	_, ok := e.QueryExecutor.vectorIndexManager.Index("app", "t", "v")
	require.False(t, ok)
	_, err := os.Stat(sidecar)
	require.True(t, os.IsNotExist(err))
}
