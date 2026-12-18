package engine

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestInformationSchemaInnoDBMetricsTransactionDurability(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	tm := e.QueryExecutor.txManager
	trx, err := tm.Begin(false, 0)
	require.NoError(t, err)
	require.NoError(t, tm.Commit(trx))
	stats := tm.GetRedoLogManager().GetStats()
	for name, want := range map[string]uint64{
		"xmysql_redo_written_lsn":    stats.TransactionWrittenLSN,
		"xmysql_redo_durable_lsn":    stats.TransactionDurableLSN,
		"xmysql_redo_writes":         stats.TransactionWrites,
		"xmysql_redo_syncs":          stats.TransactionSyncs,
		"xmysql_redo_flush_requests": stats.TransactionFlushRequests,
	} {
		rows := mustSelectResultSQL(t, e, "", "select count from information_schema.innodb_metrics where name='"+name+"'")
		require.Len(t, rows.Records, 1, name)
		require.Positive(t, want)
		require.EqualValues(t, want, rows.Records[0].GetValues()[0].Int())
	}
}
