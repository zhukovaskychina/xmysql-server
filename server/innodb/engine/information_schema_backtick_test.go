package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInformationSchemaAcceptsBacktickQuotedIdentifiers(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, executor, "", "create database app")

	queries := []string{
		"select * from `information_schema`.`schemata`",
		"select * from `information_schema`.`tables`",
		"select * from `information_schema`.`columns`",
		"select * from `information_schema`.`statistics`",
		"/* ApplicationName=DataGrip 2024.1 */ SELECT * FROM information_schema.tables",
		"/* c */ SELECT * FROM `information_schema`.`schemata`",
		"-- comment\nSELECT * FROM information_schema.tables",
	}
	for _, query := range queries {
		result := <-executor.ExecuteQuery(nil, query, "app")
		require.NoError(t, result.Err, query)
		_, ok := result.Data.(*SelectResult)
		require.True(t, ok, query)
	}
}
