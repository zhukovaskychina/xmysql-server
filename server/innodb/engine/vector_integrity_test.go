package engine

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	servercommon "github.com/zhukovaskychina/xmysql-server/server/common"
)

func TestVectorRollbackRestoresGraph(t *testing.T) {
	e, s := newVectorIndexedExecutor(t)
	run := func(sql string) { mustExecSessionSQL(t, e, s, "app", sql) }
	run("INSERT INTO t VALUES (1, STRING_TO_VECTOR('[0,0,0]')), (2, STRING_TO_VECTOR('[5,0,0]'))")
	run("BEGIN")
	run("UPDATE t SET v = STRING_TO_VECTOR('[9,0,0]') WHERE id=1")
	run("SAVEPOINT sp")
	run("DELETE FROM t WHERE id=2")
	run("INSERT INTO t VALUES (3, STRING_TO_VECTOR('[1,0,0]'))")
	run("ROLLBACK TO SAVEPOINT sp")
	idx, ok := e.QueryExecutor.vectorIndexManager.Index("app", "t", "v")
	require.True(t, ok)
	nearest := func() string {
		hits := idx.Search(testVector(t, "[0,0,0]"), 1, 30)
		require.Len(t, hits, 1)
		loc, ok := idx.Locator(hits[0].ID)
		require.True(t, ok)
		return string(loc.Key)
	}
	require.Equal(t, "2", nearest())
	run("ROLLBACK")
	require.Equal(t, "1", nearest())
	require.Equal(t, 2, idx.Len())
}

func TestVectorDamagedWALForcesExactFallback(t *testing.T) {
	for _, damage := range []string{"missing", "truncated", "checksum", "lost-record"} {
		t.Run(damage, func(t *testing.T) {
			dir := t.TempDir()
			e := newTestStorageIntegratedExecutor(t, dir)
			s := newTestMySQLSession()
			s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
			mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
			run := func(sql string) { mustExecSessionSQL(t, e, s, "app", sql) }
			run("CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
			run("INSERT INTO t VALUES (1, STRING_TO_VECTOR('[9,0,0]'))")
			run("CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
			run("INSERT INTO t VALUES (2, STRING_TO_VECTOR('[0,0,0]'))")
			m := e.QueryExecutor.vectorIndexManager
			path := m.walPath("app", "t", "v")
			require.NoError(t, m.Close())
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NotEmpty(t, data)
			switch damage {
			case "lost-record":
				require.NoError(t, os.Truncate(path, 0))
			case "missing":
				require.NoError(t, os.Remove(path))
			case "truncated":
				require.NoError(t, os.Truncate(path, int64(len(data)-1)))
			case "checksum":
				data[len(data)-1] ^= 1
				require.NoError(t, os.WriteFile(path, data, 0644))
			}
			m = NewVectorIndexManager(dir)
			e.QueryExecutor.SetVectorIndexManager(m)
			defer m.Close()
			rows := mustQuerySessionSQL(t, e, s, "app", "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[0,0,0]'), 'EUCLIDEAN') LIMIT 1")
			require.Len(t, rows, 1)
			require.Equal(t, "2", fmt.Sprint(rows[0][0]))
			require.Equal(t, VectorIndexStale, m.CatalogRows()[0].State)
		})
	}
}

func TestVectorPointFetchExaminesOnlyCandidates(t *testing.T) {
	e, _ := newVectorIndexedExecutor(t)
	s := newTestMySQLSession()
	enableAllPerformanceSchemaConsumersForTest(t, e)
	s.ctx.SetConnectionID(734)
	mustExecSessionSQL(t, e, s, "app", "INSERT INTO t VALUES (1, STRING_TO_VECTOR('[9,0,0]')), (2, STRING_TO_VECTOR('[0,0,0]')), (3, STRING_TO_VECTOR('[3,0,0]'))")
	query := "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[0,0,0]'), 'EUCLIDEAN') LIMIT 1"
	rows := mustQuerySessionSQL(t, e, s, "app", query)
	require.Len(t, rows, 1)
	require.Equal(t, "2", fmt.Sprint(rows[0][0]))
	history := selectResultRows(mustSelectResultSQL(t, e, "", "select sql_text, rows_examined from performance_schema.events_statements_history_long where thread_id = 734"))
	for _, row := range history {
		if row[0] == query {
			require.Equal(t, "1", fmt.Sprint(row[1]))
			return
		}
	}
	t.Fatalf("statement missing: %v", history)
}

func TestVectorFailedMutationPersistsStale(t *testing.T) {
	e, _ := newVectorIndexedExecutor(t)
	m := e.QueryExecutor.vectorIndexManager
	err := m.OnInsert([]byte("app.t"), []byte("4"), &InsertRowData{ColumnValues: map[string]interface{}{"v": testVector(t, "[1,2]")}})
	require.Error(t, err)
	require.Equal(t, VectorIndexStale, m.CatalogRows()[0].State)
	recovered := NewVectorIndexManager(m.dataDir)
	defer recovered.Close()
	require.Equal(t, VectorIndexStale, recovered.CatalogRows()[0].State)
}
