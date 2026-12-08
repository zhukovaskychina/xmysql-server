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
