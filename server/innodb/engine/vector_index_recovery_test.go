package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
	servercommon "github.com/zhukovaskychina/xmysql-server/server/common"
)

func TestVectorIndexRecoversSidecarAndReplaysWAL(t *testing.T) {
	dataDir := t.TempDir()
	e := newTestStorageIntegratedExecutor(t, dataDir)
	s := newTestMySQLSession()
	s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('[1,0,0]')), (2, STRING_TO_VECTOR('[0,1,0]')), (3, STRING_TO_VECTOR('[0,0,1]'))")
	mustExecSessionSQL(t, e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (4, STRING_TO_VECTOR('[0,0,1]'))")

	old := e.QueryExecutor.vectorIndexManager
	require.NoError(t, old.Close())
	recovered := NewVectorIndexManager(dataDir)
	t.Cleanup(func() { _ = recovered.Close() })

	idx, ok := recovered.Index("app", "t", "v")
	require.True(t, ok, "sidecar graph must be reopened after restart")
	require.Equal(t, 4, idx.Len(), "WAL insert after build must be replayed")

	hits := idx.Search(testVector(t, "[0,0,1]"), 2, 50)
	require.Len(t, hits, 2)
	keys := make(map[string]bool, len(hits))
	for _, hit := range hits {
		locator, ok := idx.Locator(hit.ID)
		require.True(t, ok)
		keys[string(locator.Key)] = true
	}
	require.True(t, keys["4"], "WAL-replayed row must be searchable")

	e.QueryExecutor.SetVectorIndexManager(recovered)
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (5, STRING_TO_VECTOR('[1,0,0]'))")
	require.Equal(t, 5, idx.Len(), "DML must keep maintaining the recovered index")
}
