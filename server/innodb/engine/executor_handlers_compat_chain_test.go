package engine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

// TestDefaultHandlerOrderMatchesLegacyDispatch pins the compatibility segment
// dispatch order. The expectations are hardcoded on purpose: deriving them from
// defaultStatementHandlers would make the test tautological.
func TestDefaultHandlerOrderMatchesLegacyDispatch(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	names := make([]string, 0)
	for _, handler := range defaultStatementHandlers(executor) {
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
	}, names)
}

// TestCompatibilityChainPropagatesRewrites proves that a rewrite handler
// updates ctx.RawQuery and that Dispatch feeds the rewritten query to the next
// handler. The chain is the real production list plus a terminal capture.
func TestCompatibilityChainPropagatesRewrites(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	capture := &captureStub{name: "capture"}
	handlers := append(defaultStatementHandlers(executor), capture)
	registry := NewHandlerRegistry(handlers...)

	ctx := &ExecutionContext{Context: context.Background(), Results: make(chan *Result, 8), Session: newTestMySQLSession()}
	handled, err := registry.Dispatch(ctx, "select extract(year from created)", "", ctx.Results)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "select YEAR(created)", capture.gotQuery)
	require.Equal(t, "select YEAR(created)", ctx.RawQuery)
}

// TestCompatibilityChainLockCleanupDrains verifies the lock handlers register
// their release functions with the context and that RunCleanups drains them in
// LIFO order. A plain SELECT without table references still installs the two
// no-op releases, which is enough to prove the lifecycle without a storage
// engine.
func TestCompatibilityChainLockCleanupDrains(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	registry := NewHandlerRegistry(defaultStatementHandlers(executor)...)

	ctx := &ExecutionContext{Context: context.Background(), Results: make(chan *Result, 8), Session: newTestMySQLSession()}
	handled, err := registry.Dispatch(ctx, "select 1", "", ctx.Results)
	require.NoError(t, err)
	require.False(t, handled)
	require.Len(t, ctx.cleanups, 2)

	ctx.RunCleanups()
	require.Empty(t, ctx.cleanups)
	// Running again must be a safe no-op.
	ctx.RunCleanups()
	require.Empty(t, ctx.cleanups)
}

// TestCompatibilityChainRepresentativeHandlers exercises one hit and one miss
// per migrated handler family through the production registry.
func TestCompatibilityChainRepresentativeHandlers(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	registry := NewHandlerRegistry(defaultStatementHandlers(executor)...)

	tests := []struct {
		name    string
		query   string
		parsed  *sqlparser.ParsedStatement
		handled bool
		// mayFail marks handlers whose success depends on storage managers that a
		// bare executor does not own. The chain test only pins routing (handled)
		// for those; the underlying feature has its own integration tests.
		mayFail bool
	}{
		{
			name:    "raw json value hit",
			query:   `select json_value('{"n":"42"}', '$.n' returning unsigned)`,
			handled: true,
		},
		{
			name:    "temporary table hit",
			query:   "create temporary table if not exists missing_table (id int)",
			handled: true,
			mayFail: true,
		},
		{
			name:    "tablespace hit",
			query:   "create tablespace compat_ts",
			handled: true,
			mayFail: true,
		},
		{
			name:    "handler compatibility hit",
			query:   "handler users open",
			handled: true,
		},
		{
			name:  "parsed prepared statement hit",
			query: "prepare stmt from 'select 1'",
			parsed: &sqlparser.ParsedStatement{
				Complete: true,
				RawSQL:   "prepare stmt from 'select 1'",
				AST:      &sqlparser.PreparedStatement{Kind: "prepare", Name: "stmt", SourceExpression: "'select 1'"},
			},
			handled: true,
		},
		{
			name:    "transaction command hit",
			query:   "begin",
			handled: true,
		},
		{
			name:    "xa statement hit",
			query:   "xa start 'compat-xid'",
			handled: true,
		},
		{
			name:    "plain select miss",
			query:   "select 1",
			handled: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := &ExecutionContext{Context: context.Background(), Results: make(chan *Result, 8), Session: newTestMySQLSession(), RawQuery: test.query, Parsed: test.parsed}
			handled, err := registry.Dispatch(ctx, test.query, "app", ctx.Results)
			if !test.mayFail {
				require.NoError(t, err)
			}
			require.Equal(t, test.handled, handled)
			ctx.RunCleanups()
		})
	}
}

// TestCompatibilityChainEmptyQueryAndNilSession ensures the chain tolerates an
// empty statement and missing session/context without panicking.
func TestCompatibilityChainEmptyQueryAndNilSession(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	registry := NewHandlerRegistry(defaultStatementHandlers(executor)...)

	ctx := &ExecutionContext{Context: context.Background(), Results: make(chan *Result, 4)}
	handled, err := registry.Dispatch(ctx, "", "", ctx.Results)
	require.NoError(t, err)
	require.False(t, handled)

	handled, err = registry.Dispatch(nil, "", "", nil)
	require.NoError(t, err)
	require.False(t, handled)
}

// TestCompatibilityChainEarlyHandlersEmitTheirOwnErrors pins the legacy
// behavior of the first four handlers: an error is emitted directly (so the
// statement metric stays "success") and Dispatch reports handled=true with a
// nil error.
func TestCompatibilityChainEarlyHandlersEmitTheirOwnErrors(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	registry := NewHandlerRegistry(defaultStatementHandlers(executor)...)

	tests := []struct {
		name         string
		query        string
		databaseName string
		resultType   string
	}{
		{
			name:       "raw json value error",
			query:      `select json_value('{}')`,
			resultType: "QUERY",
		},
		{
			name:       "temporary table error",
			query:      "create temporary table compat_tmp (id int)",
			resultType: "DDL",
		},
		{
			name:       "tablespace error",
			query:      "create tablespace compat_err_ts",
			resultType: "DDL",
		},
		{
			name:         "handler compatibility error",
			query:        "handler users close",
			databaseName: "app",
			resultType:   "QUERY",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := &ExecutionContext{Context: context.Background(), Results: make(chan *Result, 4), Session: newTestMySQLSession(), RawQuery: test.query}
			handled, err := registry.Dispatch(ctx, test.query, test.databaseName, ctx.Results)
			require.True(t, handled)
			require.NoError(t, err)
			require.Len(t, ctx.Results, 1)
			result := <-ctx.Results
			require.NotNil(t, result.Err)
			require.Equal(t, test.resultType, result.ResultType)
			require.Equal(t, result.Err.Error(), result.Message)
		})
	}
}

// TestCompatibilityChainPreservesCTEErrorMessage verifies the CTE validation
// error keeps the wrapped ExecutionError in Result.Err and the raw parse text
// in Result.Message, exactly like the legacy inline emission.
func TestCompatibilityChainPreservesCTEErrorMessage(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	query := "with cte as (select 1), cte as (select 2) select * from cte"
	rawErr := validateCTEQuerySyntax(query)
	require.Error(t, rawErr)

	session := newTestMySQLSession()
	results := make(chan *Result, 8)
	ctx := &ExecutionContext{Context: context.Background(), Results: results, Session: session, RawQuery: query}
	executor.executeQuery(ctx, session, query, "app", results)

	emitted := make([]*Result, 0, 1)
	for result := range results {
		emitted = append(emitted, result)
	}
	require.Len(t, emitted, 1)
	result := emitted[0]
	var executionErr *ExecutionError
	require.ErrorAs(t, result.Err, &executionErr)
	require.NotEqual(t, rawErr.Error(), result.Err.Error())
	require.Equal(t, rawErr.Error(), result.Message)
	require.Equal(t, "QUERY", result.ResultType)

	// At the registry level the wrapped error is returned to the caller and
	// Dispatch emits nothing itself.
	dispatchCtx := &ExecutionContext{Context: context.Background(), Results: make(chan *Result, 4), Session: newTestMySQLSession()}
	handled, dispatchErr := NewHandlerRegistry(defaultStatementHandlers(executor)...).Dispatch(dispatchCtx, query, "app", dispatchCtx.Results)
	require.True(t, handled)
	var wrapped *ExecutionError
	require.ErrorAs(t, dispatchErr, &wrapped)
	require.Equal(t, rawErr.Error(), dispatchCtx.ResultMessage)
	require.Empty(t, dispatchCtx.Results)
}

func TestExecutionContextRunCleanupsRunsLIFO(t *testing.T) {
	ctx := &ExecutionContext{}
	order := make([]string, 0, 2)
	ctx.AddCleanup(func() { order = append(order, "first") })
	ctx.AddCleanup(func() { order = append(order, "second") })
	ctx.RunCleanups()
	require.Equal(t, []string{"second", "first"}, order)

	var nilContext *ExecutionContext
	nilContext.AddCleanup(func() {})
	nilContext.RunCleanups()
}
