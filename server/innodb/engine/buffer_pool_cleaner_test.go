package engine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	servercommon "github.com/zhukovaskychina/xmysql-server/server/common"
)

func TestInformationSchemaInnoDBBufferCleaner(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	rows := mustSelectResultSQL(t, executor, "", "select count from information_schema.innodb_metrics where name='xmysql_buffer_pool_instances'")
	require.Len(t, rows.Records, 1)
	require.Positive(t, rows.Records[0].GetValues()[0].Int())
}

func TestInformationSchemaInnoDBBufferAdaptiveFlushing(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
	pool := e.GetStorageManager().GetBufferPoolManager()
	for _, setting := range []string{
		"innodb_page_cleaners = 0", "innodb_page_cleaners = 9",
		"innodb_io_capacity = 0", "innodb_io_capacity_max = 1001",
		"innodb_max_dirty_pages_pct = 101", "innodb_max_dirty_pages_pct_lwm = 100",
		"innodb_adaptive_flushing_lwm = 75", "innodb_adaptive_flushing = 'maybe'",
	} {
		require.Error(t, execSessionSQLErr(e, s, "", "SET GLOBAL "+setting), setting)
	}
	mustExecSessionSQL(t, e, s, "", "SET GLOBAL innodb_io_capacity_max = 25")
	mustExecSessionSQL(t, e, s, "", "SET GLOBAL innodb_page_cleaners = 3")
	workers := mustSelectResultSQL(t, e, "", "select count from information_schema.innodb_metrics where name='xmysql_buffer_cleaner_workers'")
	require.Len(t, workers.Records, 1)
	require.EqualValues(t, 3, workers.Records[0].GetValues()[0].Int())
	for _, tc := range []struct {
		state   string
		enabled uint64
	}{{"OFF", 0}, {"ON", 1}} {
		mustExecSessionSQL(t, e, s, "", "SET GLOBAL innodb_adaptive_flushing = "+tc.state)
		cycles := pool.GetStats()["cleaner_cycles"].(uint64)
		require.Eventually(t, func() bool {
			stats := pool.GetStats()
			return stats["cleaner_cycles"].(uint64) > cycles && stats["cleaner_adaptive"] == tc.enabled
		}, 5*time.Second, 20*time.Millisecond)
		rows := mustSelectResultSQL(t, e, "", "select count from information_schema.innodb_metrics where name='xmysql_buffer_cleaner_adaptive'")
		require.Len(t, rows.Records, 1)
		require.EqualValues(t, tc.enabled, rows.Records[0].GetValues()[0].Int())
	}
}

func TestInformationSchemaInnoDBBufferAdaptivePersist(t *testing.T) {
	dir := t.TempDir()
	s := newTestMySQLSession()
	s.SetParamByName("global_privileges", []servercommon.PrivilegeType{servercommon.AllPriv})
	check := func(t *testing.T, e *XMySQLEngine, name, want string) {
		t.Helper()
		rows := mustSelectResultSQL(t, e, "", "select variable_value from performance_schema.global_variables where variable_name = '"+name+"'")
		require.Len(t, rows.Records, 1)
		require.Equal(t, want, rows.Records[0].GetValues()[0].String())
	}
	t.Run("save", func(t *testing.T) {
		e := newTestStorageIntegratedExecutor(t, dir)
		mustExecSessionSQL(t, e, s, "", "SET PERSIST innodb_io_capacity = 57")
		mustExecSessionSQL(t, e, s, "", "SET PERSIST_ONLY innodb_adaptive_flushing = OFF")
		check(t, e, "innodb_io_capacity", "57")
		check(t, e, "innodb_adaptive_flushing", "ON")
		require.Error(t, execSessionSQLErr(e, s, "", "SET PERSIST_ONLY innodb_io_capacity = 0"))
	})
	e := newTestStorageIntegratedExecutor(t, dir)
	check(t, e, "innodb_io_capacity", "57")
	check(t, e, "innodb_adaptive_flushing", "OFF")
}
