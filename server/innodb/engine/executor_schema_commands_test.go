package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

// TestDDLCommandsPreserveResults asserts end-to-end DDL semantics (ALTER, RENAME,
// TRUNCATE, DROP) through the public engine entry point. It intentionally does not
// exercise the command wrappers directly; those are covered by
// TestTableCommandResultsMatchExecutionPath.
func TestDDLCommandsPreserveResults(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, executor, "", "create database app")
	mustExecSQL(t, executor, "app", "create table t (id int primary key)")
	mustExecSQL(t, executor, "app", "alter table t add column v int")
	mustExecSQL(t, executor, "app", "insert into t values (1, 2)")
	mustExecSQL(t, executor, "app", "rename table t to t2")
	mustExecSQL(t, executor, "app", "truncate table t2")
	require.Empty(t, mustQuerySQL(t, executor, "app", "select id from t2"))
	mustExecSQL(t, executor, "app", "drop table t2")
}

func TestTableCommandSelection(t *testing.T) {
	executor := &XMySQLExecutor{}
	cases := []struct {
		name     string
		stmt     *sqlparser.DDL
		wantName string
	}{
		{name: "alter", stmt: &sqlparser.DDL{Action: "alter"}, wantName: "alter"},
		{name: "drop", stmt: &sqlparser.DDL{Action: "drop"}, wantName: "drop"},
		{name: "truncate", stmt: &sqlparser.DDL{Action: "truncate"}, wantName: "truncate"},
		{name: "create is not wrapped", stmt: &sqlparser.DDL{Action: "create"}},
		{name: "unknown action", stmt: &sqlparser.DDL{Action: "analyze"}},
		{name: "nil statement", stmt: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			command := executor.tableCommandFor(tc.stmt)
			if tc.wantName == "" {
				require.Nil(t, command)
				return
			}
			require.NotNil(t, command)
			require.Equal(t, tc.wantName, command.Name())
		})
	}
}

func TestTableCommandValidateIsNoOp(t *testing.T) {
	executor := &XMySQLExecutor{}
	commands := []TableCommand{
		&alterTableCommand{executor: executor, stmt: &sqlparser.DDL{Action: "alter"}},
		&dropTableCommand{executor: executor, stmt: &sqlparser.DDL{Action: "drop"}},
		&truncateTableCommand{executor: executor, stmt: &sqlparser.DDL{Action: "truncate"}},
	}
	for _, command := range commands {
		require.NoError(t, command.Validate(nil, "", ""))
	}
}

// TestTableCommandResultsMatchExecutionPath drives real ALTER/TRUNCATE/DROP SQL
// through executeDDL (the command wrapping boundary) and asserts the emitted
// result shape is unchanged.
func TestTableCommandResultsMatchExecutionPath(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, executor, "", "create database app")
	mustExecSQL(t, executor, "app", "create table t (id int primary key)")

	queryExecutor := executor.QueryExecutor

	runDDL := func(query string) *Result {
		t.Helper()
		parsed, err := sqlparser.Parse(query)
		require.NoError(t, err)
		ddl, ok := parsed.(*sqlparser.DDL)
		require.True(t, ok, "expected *sqlparser.DDL, got %T", parsed)
		results := make(chan *Result, 1)
		queryExecutor.executeDDL(ddl, nil, "app", results, query)
		return <-results
	}

	alterResult := runDDL("alter table t add column v int")
	require.NoError(t, alterResult.Err)
	require.Equal(t, common.RESULT_TYPE_DDL, alterResult.ResultType)
	require.Equal(t, "Table 't' altered successfully", alterResult.Message)

	mustExecSQL(t, executor, "app", "insert into t values (1, 2)")

	truncateResult := runDDL("truncate table t")
	require.NoError(t, truncateResult.Err)
	require.Equal(t, common.RESULT_TYPE_DDL, truncateResult.ResultType)
	require.Equal(t, "Table 't' truncated successfully", truncateResult.Message)
	require.Empty(t, mustQuerySQL(t, executor, "app", "select id from t"))

	dropResult := runDDL("drop table t")
	require.NoError(t, dropResult.Err)
	require.Equal(t, common.RESULT_TYPE_DDL, dropResult.ResultType)
	require.Equal(t, "Table 't' dropped successfully", dropResult.Message)
}
