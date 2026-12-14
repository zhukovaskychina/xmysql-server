package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
	servercommon "github.com/zhukovaskychina/xmysql-server/server/common"
)

func TestCreateVectorIndexEnforcesBuildMemory(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(16))")
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]')), (2, STRING_TO_VECTOR('[0,1,0,0,0,0,0,0,0,0,0,0,0,0,0,0]'))")
	mustExecSessionSQL(t, e, s, "app", "SET GLOBAL vector_index_build_mem = 64")

	err := execSessionSQLErr(e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
	require.ErrorContains(t, err, "ER_VECTOR_INDEX_BUILD_MEMORY")
	rows := mustQuerySessionSQL(t, e, s, "app", "SELECT state FROM mysql.xmysql_vector_indexes WHERE index_name='idx_v'")
	require.Len(t, rows, 1)
	require.Equal(t, "FAILED", rows[0][0])
}
