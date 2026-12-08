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
	}, names)
}

func findStatementHandler(t *testing.T, executor *XMySQLExecutor, name string) StatementHandler {
	t.Helper()
	for _, handler := range defaultStatementHandlers(executor) {
		if handler.Name() == name {
			return handler
		}
	}
	t.Fatalf("statement handler %q is not registered", name)
	return nil
}

func runSingleHandler(t *testing.T, handler StatementHandler, ctx *ExecutionContext, query, databaseName string) (bool, error) {
	t.Helper()
	if !handler.CanHandle(ctx, query) {
		return false, nil
	}
	return handler.Execute(ctx, query, databaseName, ctx.Results)
}

// TestCompatibilityChainMovedHandlersHitAndMiss pins the routing of the
// compatibility blocks moved out of executeQuery. Each family gets a
// representative hit and a miss; storage-backed steps are allowed to return an
// error because a bare executor owns no database state, but the handler must
// still report handled=true so the statement cannot fall through.
func TestCompatibilityChainMovedHandlersHitAndMiss(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	parse := func(sql string) *sqlparser.ParsedStatement {
		t.Helper()
		parsed, err := sqlparser.ParseForExecution(sql)
		require.NoError(t, err)
		return parsed
	}

	tests := []struct {
		name           string
		handler        string
		query          string
		databaseName   string
		parsed         *sqlparser.ParsedStatement
		withSession    bool
		wantHandled    bool
		wantErr        bool
		emitted        int // -1 skips the emission-count assertion
		wantResultType string
	}{
		{
			name:           "parsed admin hit",
			handler:        "compat-parsed-admin",
			query:          "kill 12",
			parsed:         parse("kill 12"),
			withSession:    true,
			wantHandled:    true,
			wantErr:        true,
			emitted:        0,
			wantResultType: "QUERY",
		},
		{
			name:        "parsed admin miss",
			handler:     "compat-parsed-admin",
			query:       "select 1",
			parsed:      parse("select 1"),
			withSession: true,
			wantHandled: false,
			emitted:     0,
		},
		{
			name:        "admin compat hit",
			handler:     "compat-admin",
			query:       "unlock tables",
			withSession: true,
			wantHandled: true,
			wantErr:     false,
			emitted:     1,
		},
		{
			name:        "admin compat miss",
			handler:     "compat-admin",
			query:       "select 1",
			withSession: true,
			wantHandled: false,
			emitted:     0,
		},
		{
			name:           "show create database hit",
			handler:        "compat-show-create-database",
			query:          "show create database compat_missing_db",
			withSession:    true,
			wantHandled:    true,
			wantErr:        true,
			emitted:        0,
			wantResultType: "QUERY",
		},
		{
			name:        "show create database miss",
			handler:     "compat-show-create-database",
			query:       "select 1",
			withSession: true,
			wantHandled: false,
			emitted:     0,
		},
		{
			name:        "account statement hit",
			handler:     "compat-account-statement",
			query:       "create user 'compat_user'@'localhost'",
			withSession: true,
			wantHandled: true,
			emitted:     -1,
		},
		{
			name:           "raw create table like hit",
			handler:        "compat-raw-create-table-like",
			query:          "create table copied_users like source_users",
			databaseName:   "app",
			wantHandled:    true,
			wantErr:        true,
			emitted:        0,
			wantResultType: "DDL",
		},
		{
			name:         "raw create table like miss",
			handler:      "compat-raw-create-table-like",
			query:        "select 1",
			databaseName: "app",
			wantHandled:  false,
			emitted:      0,
		},
		{
			name:         "stored object ddl hit",
			handler:      "compat-stored-object-ddl",
			query:        "create procedure compat_proc() select 1",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			emitted:      -1,
		},
		{
			name:         "stored object ddl miss",
			handler:      "compat-stored-object-ddl",
			query:        "select 1",
			databaseName: "app",
			withSession:  true,
			wantHandled:  false,
			emitted:      0,
		},
		{
			name:           "structured alter hit",
			handler:        "compat-structured-alter",
			query:          "alter table compat_missing add column note varchar(20)",
			databaseName:   "app",
			parsed:         parse("alter table compat_missing add column note varchar(20)"),
			withSession:    true,
			wantHandled:    true,
			wantErr:        true,
			emitted:        0,
			wantResultType: "DDL",
		},
		{
			name:        "structured alter miss",
			handler:     "compat-structured-alter",
			query:       "select 1",
			parsed:      parse("select 1"),
			withSession: true,
			wantHandled: false,
			emitted:     0,
		},
		{
			name:           "raw alter hit",
			handler:        "compat-raw-alter",
			query:          "alter table compat_missing add column note varchar(20), add column extra int",
			databaseName:   "app",
			withSession:    true,
			wantHandled:    true,
			wantErr:        true,
			emitted:        0,
			wantResultType: "DDL",
		},
		{
			name:         "raw alter miss",
			handler:      "compat-raw-alter",
			query:        "select 1",
			databaseName: "app",
			withSession:  true,
			wantHandled:  false,
			emitted:      0,
		},
		{
			name:         "raw create partition hit",
			handler:      "compat-raw-create-partition",
			query:        "create table events (id int primary key) partition by range (id) (partition p0 values less than (10), partition p1 values less than (maxvalue))",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			emitted:      -1,
		},
		{
			name:         "raw create partition miss",
			handler:      "compat-raw-create-partition",
			query:        "select 1",
			databaseName: "app",
			withSession:  true,
			wantHandled:  false,
			emitted:      0,
		},
		{
			name:           "raw partition maintenance hit",
			handler:        "compat-raw-partition-maintenance",
			query:          "alter table events add partition (partition p2 values less than (20))",
			databaseName:   "app",
			withSession:    true,
			wantHandled:    true,
			wantErr:        true,
			emitted:        0,
			wantResultType: "DDL",
		},
		{
			name:         "raw partition maintenance miss",
			handler:      "compat-raw-partition-maintenance",
			query:        "select 1",
			databaseName: "app",
			withSession:  true,
			wantHandled:  false,
			emitted:      0,
		},
		{
			name:           "raw drop table hit",
			handler:        "compat-raw-drop-table",
			query:          "drop table app.compat_missing_one, app.compat_missing_two",
			databaseName:   "app",
			withSession:    true,
			wantHandled:    true,
			wantErr:        true,
			emitted:        0,
			wantResultType: "DDL",
		},
		{
			name:         "raw drop table miss",
			handler:      "compat-raw-drop-table",
			query:        "select 1",
			databaseName: "app",
			withSession:  true,
			wantHandled:  false,
			emitted:      0,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler := findStatementHandler(t, executor, test.handler)
			ctx := &ExecutionContext{
				Context:      context.Background(),
				Results:      make(chan *Result, 8),
				RawQuery:     test.query,
				DatabaseName: test.databaseName,
				Parsed:       test.parsed,
			}
			if test.withSession {
				ctx.Session = newTestMySQLSession()
			}
			handled, err := runSingleHandler(t, handler, ctx, test.query, test.databaseName)
			require.Equal(t, test.wantHandled, handled, "handled")
			if test.wantErr {
				require.Error(t, err, "handler must return the error for the caller to emit")
			} else {
				require.NoError(t, err)
			}
			if test.emitted >= 0 {
				require.Len(t, ctx.Results, test.emitted)
			}
			if test.wantResultType != "" {
				require.Equal(t, test.wantResultType, ctx.ResultType)
			}
		})
	}
}

// TestCompatibilityChainRawStandaloneIndexErrorEmitsItsOwnResult pins the one
// moved block that does not mark the statement metric as failed: the handler
// emits the DDL error itself and Dispatch returns (true, nil).
func TestCompatibilityChainRawStandaloneIndexErrorEmitsItsOwnResult(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	registry := NewHandlerRegistry(defaultStatementHandlers(executor)...)
	query := "create index idx_missing_target on compat_missing_index (value)"

	ctx := &ExecutionContext{Context: context.Background(), Results: make(chan *Result, 8), Session: newTestMySQLSession()}
	handled, err := registry.Dispatch(ctx, query, "app", ctx.Results)
	require.True(t, handled)
	require.NoError(t, err, "Dispatch must not report an error; the handler emits it")
	require.Len(t, ctx.Results, 1)
	result := <-ctx.Results
	require.Error(t, result.Err)
	require.Equal(t, "DDL", result.ResultType)
	require.Equal(t, result.Err.Error(), result.Message)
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
