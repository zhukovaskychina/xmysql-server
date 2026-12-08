package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

// findStructuredHandler locates a handler in the production chain (compat
// segment plus structured dispatch segment).
func findStructuredHandler(t *testing.T, executor *XMySQLExecutor, name string) StatementHandler {
	t.Helper()
	for _, handler := range allStatementHandlers(executor) {
		if handler.Name() == name {
			return handler
		}
	}
	t.Fatalf("statement handler %q is not registered", name)
	return nil
}

// TestStructuredHandlerOrderSnapshot pins the full production dispatch order:
// the migrated compatibility segment followed by the structured parse and
// statement families. The expectations are hardcoded on purpose.
func TestStructuredHandlerOrderSnapshot(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	names := make([]string, 0, 86)
	for _, handler := range allStatementHandlers(executor) {
		names = append(names, handler.Name())
	}
	require.Equal(t, []string{
		"compat-raw-json-value",
		"compat-temporary-table",
		"compat-tablespace",
		"compat-handler",
		"rewrite-temporary-table-refs",
		"rewrite-extract-date",
		"rewrite-nested-cte",
		"lock-statement-tables",
		"lock-global-read",
		"validate-cte-syntax",
		"clear-warnings",
		"user-variable-assignment",
		"parsed-prepared-statement",
		"parsed-component-lifecycle",
		"parsed-replication-admin",
		"sql-prepared-statement",
		"transaction-command",
		"compat-xa",
		"compat-parsed-admin",
		"compat-admin",
		"compat-optimizer-cost-mutation",
		"compat-reject-unsupported-constraints",
		"compat-show-create-database",
		"compat-show-full-tables-raw",
		"compat-account-statement",
		"compat-raw-create-table-like",
		"compat-stored-object-call",
		"compat-stored-function-call",
		"compat-show-create-stored-object",
		"compat-stored-object-alter",
		"compat-stored-object-ddl",
		"compat-raw-create-index-visibility",
		"compat-raw-fulltext-spatial-create",
		"compat-raw-standalone-index",
		"compat-parse-alter-side-effect",
		"compat-structured-alter-tablespace-partition",
		"compat-raw-create-partition",
		"compat-raw-partition-maintenance",
		"compat-raw-table-tablespace",
		"compat-fulltext-query",
		"compat-spatial-query",
		"compat-parse-alter-cache",
		"compat-structured-alter",
		"compat-raw-alter",
		"compat-raw-drop-table",
		"general-window",
		"advanced-window",
		"cte-compat",
		"correlated-scalar",
		"correlated-predicate",
		"correlated-derived-outer",
		"correlated-subquery",
		"rewrite-correlated-dml",
		"simple-window",
		"view-ddl",
		"show-create-view",
		"rewrite-simple-cte",
		"rewrite-view-query",
		"admin-read",
		"ps-threads-update",
		"ps-setup-actors",
		"ps-setup-objects",
		"ps-setup-update",
		"info-schema-metadata-select",
		"derived-table",
		"set-operations",
		"rewrite-simple-in",
		"rewrite-quantified",
		"rewrite-scalar-subquery",
		"rewrite-session-user-variables",
		"rewrite-session-metadata-functions",
		"rewrite-qualified-system-variables",
		"xa-compat-second",
		"parse-statement",
		"select",
		"union",
		"insert",
		"update",
		"delete",
		"ddl",
		"dbddl",
		"show",
		"explain",
		"set",
		"use",
		"unsupported",
	}, names)
}

// TestStructuredHandlerParseError drives invalid SQL through executeQuery and
// pins the legacy parse failure contract: the wrapped error is emitted with the
// fixed Message, the statement is flagged as a parser failure, and the failed
// statement metric is not marked.
func TestStructuredHandlerParseError(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir()).QueryExecutor
	session := newTestMySQLSession()
	results := make(chan *Result, 4)
	ctx := &ExecutionContext{Context: context.Background(), Results: results, Session: session}

	executor.executeQuery(ctx, session, "this is not valid sql", "", results)

	emitted := drainResults(results)
	require.Len(t, emitted, 1)
	result := emitted[0]
	require.Error(t, result.Err)
	var executionErr *ExecutionError
	require.ErrorAs(t, result.Err, &executionErr)
	require.Equal(t, "sql-parse", executionErr.Stage)
	require.Equal(t, "Failed to parse SQL statement", result.Message)
	require.Equal(t, "QUERY", result.ResultType)
	require.True(t, ctx.statementParseError)
	require.False(t, ctx.MetricError)
}

// TestStructuredHandlerSelectHitAndMiss proves a plain SELECT reaches the
// structured select handler and that a query consumed by an earlier
// compatibility handler never reaches it.
func TestStructuredHandlerSelectHitAndMiss(t *testing.T) {
	engine := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, engine, "", "create database app")
	mustExecSQL(t, engine, "app", "create table t (id int primary key, v int)")
	mustExecSQL(t, engine, "app", "insert into t values (1, 10)")

	selectResult := mustSelectResultSQL(t, engine, "app", "select id, v from t")
	require.Equal(t, 1, selectResult.RowCount)

	// A UNION query is consumed by the set-operations compatibility handler, so
	// the structured parse/select segment must never run.
	session := newTestMySQLSession()
	results := make(chan *Result, 4)
	ctx := &ExecutionContext{Context: context.Background(), Results: results, Session: session}
	executor := engine.QueryExecutor
	executor.executeQuery(ctx, session, "select 1 union select 2", "app", results)
	emitted := drainResults(results)
	require.Len(t, emitted, 1)
	require.Nil(t, ctx.Statement)
}

// TestStructuredHandlerDML drives INSERT/UPDATE/DELETE through the production
// chain and pins the returned affected rows, the selected statement type, and
// the row_count session parameter.
func TestStructuredHandlerDML(t *testing.T) {
	engine := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, engine, "", "create database app")
	mustExecSQL(t, engine, "app", "create table t (id int primary key, v int)")

	session := newTestMySQLSession()
	executor := engine.QueryExecutor
	run := func(sql string) (*Result, *ExecutionContext) {
		t.Helper()
		results := make(chan *Result, 8)
		ctx := &ExecutionContext{Context: context.Background(), Results: results, Session: session}
		executor.executeQuery(ctx, session, sql, "app", results)
		emitted := drainResults(results)
		require.Len(t, emitted, 1)
		return emitted[0], ctx
	}

	inserted, ctx := run("insert into t values (1, 10)")
	require.NoError(t, inserted.Err)
	require.Equal(t, 1, inserted.AffectedRows)
	require.Equal(t, int64(1), session.GetParamByName("row_count"))
	require.IsType(t, &sqlparser.Insert{}, ctx.Statement)

	updated, ctx := run("update t set v = 20 where id = 1")
	require.NoError(t, updated.Err)
	require.Equal(t, 1, updated.AffectedRows)
	require.Equal(t, int64(1), session.GetParamByName("row_count"))
	require.IsType(t, &sqlparser.Update{}, ctx.Statement)

	deleted, ctx := run("delete from t where id = 1")
	require.NoError(t, deleted.Err)
	require.Equal(t, 1, deleted.AffectedRows)
	require.Equal(t, int64(1), session.GetParamByName("row_count"))
	require.IsType(t, &sqlparser.Delete{}, ctx.Statement)
}

// TestStructuredHandlerDDLShowSetUse covers the remaining structured families
// with real SQL against the storage-integrated executor.
func TestStructuredHandlerDDLShowSetUse(t *testing.T) {
	engine := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, engine, "", "create database app")
	mustExecSQL(t, engine, "app", "create table t (id int primary key)")

	showResult := <-engine.ExecuteQuery(nil, "show create table t", "app")
	require.NoError(t, showResult.Err)
	require.NotNil(t, showResult.Data)

	executor := engine.QueryExecutor
	run := func(session *testMySQLSession, sql string) (*Result, *ExecutionContext) {
		t.Helper()
		results := make(chan *Result, 8)
		ctx := &ExecutionContext{Context: context.Background(), Results: results, Session: session}
		executor.executeQuery(ctx, session, sql, "app", results)
		emitted := drainResults(results)
		require.Len(t, emitted, 1)
		return emitted[0], ctx
	}

	session := newTestMySQLSession()
	setResult, setCtx := run(session, "set autocommit=1")
	require.NoError(t, setResult.Err)
	require.IsType(t, &sqlparser.Set{}, setCtx.Statement)

	useResult, useCtx := run(session, "use app")
	require.NoError(t, useResult.Err)
	require.Equal(t, "Database changed to 'app'", useResult.Message)
	require.Equal(t, "app", session.GetParamByName("database"))
	require.IsType(t, &sqlparser.Use{}, useCtx.Statement)
}

// TestStructuredHandlerUnion pins both branches of the structured UNION
// handler: the information_schema metadata path and the unsupported fallback.
func TestStructuredHandlerUnion(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir()).QueryExecutor
	handler := findStructuredHandler(t, executor, "union")

	parseUnion := func(query string) *sqlparser.Union {
		t.Helper()
		stmt, err := sqlparser.Parse(query)
		require.NoError(t, err)
		union, ok := stmt.(*sqlparser.Union)
		require.True(t, ok, "expected *sqlparser.Union, got %T", stmt)
		return union
	}

	t.Run("information schema metadata", func(t *testing.T) {
		query := "select table_name from information_schema.tables union select table_name from information_schema.tables"
		ctx := &ExecutionContext{
			Context:   context.Background(),
			Results:   make(chan *Result, 4),
			Statement: parseUnion(query),
			Session:   newTestMySQLSession(),
		}
		handled, err := runSingleHandler(t, handler, ctx, query, "app")
		require.True(t, handled)
		require.NoError(t, err)
		result := <-ctx.Results
		require.NoError(t, result.Err)
		require.Equal(t, "QUERY", result.ResultType)
		require.NotNil(t, result.Data)
	})

	t.Run("unsupported union", func(t *testing.T) {
		query := "select 1 union select 2"
		ctx := &ExecutionContext{
			Context:   context.Background(),
			Results:   make(chan *Result, 4),
			Statement: parseUnion(query),
			Session:   newTestMySQLSession(),
		}
		handled, err := runSingleHandler(t, handler, ctx, query, "app")
		require.True(t, handled)
		require.NoError(t, err)
		result := <-ctx.Results
		require.Error(t, result.Err)
		require.Equal(t, "QUERY", result.ResultType)
		require.Equal(t, "Unsupported statement type", result.Message)
	})
}

// TestStructuredHandlerUnsupportedStatement proves an AST with no structured
// handler reaches the final fallback and emits the legacy message.
func TestStructuredHandlerUnsupportedStatement(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	handler := findStructuredHandler(t, executor, "unsupported")
	ctx := &ExecutionContext{
		Context:   context.Background(),
		Results:   make(chan *Result, 4),
		Statement: &sqlparser.OtherAdmin{},
	}
	handled, err := runSingleHandler(t, handler, ctx, "flush something", "app")
	require.True(t, handled)
	require.NoError(t, err)
	result := <-ctx.Results
	require.Error(t, result.Err)
	var executionErr *ExecutionError
	require.True(t, errors.As(result.Err, &executionErr))
	require.Equal(t, "statement-dispatch", executionErr.Stage)
	require.Equal(t, "QUERY", result.ResultType)
	require.Equal(t, "Unsupported statement type", result.Message)
}

func drainResults(results chan *Result) []*Result {
	emitted := make([]*Result, 0, 4)
	for result := range results {
		emitted = append(emitted, result)
	}
	return emitted
}
