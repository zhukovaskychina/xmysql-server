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

// TestCompatibilityChainPreParseHandlersHitAndMiss pins the routing of the
// pre-parse blocks moved from executeQuery. Storage-backed handlers may return
// an error from a bare executor, but they must still report handled=true so the
// statement cannot fall through to the parser.
func TestCompatibilityChainPreParseHandlersHitAndMiss(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir()).QueryExecutor

	tests := []struct {
		name         string
		handler      string
		query        string
		databaseName string
		withSession  bool
		wantHandled  bool
		mayFail      bool
		emitted      int // -1 skips the emission-count assertion
	}{
		{
			name:         "general window hit",
			handler:      "general-window",
			query:        "select id, row_number() over (order by id) as rn from users",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "general window miss",
			handler:     "general-window",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "advanced window hit",
			handler:      "advanced-window",
			query:        "select id, row_number() over (partition by team order by id) as rn from scores",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "advanced window miss",
			handler:     "advanced-window",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "cte compatibility hit",
			handler:      "cte-compat",
			query:        "with recursive cte as (select 1 as n union all select n + 1 from cte where n < 3) select * from cte",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "cte compatibility miss",
			handler:     "cte-compat",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "correlated scalar hit",
			handler:      "correlated-scalar",
			query:        "select p.id, (select max(c.score) from children c where c.parent_id = p.id) as max_score from parents p",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "correlated scalar miss",
			handler:     "correlated-scalar",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "correlated predicate hit",
			handler:      "correlated-predicate",
			query:        "select p.id from parents p where p.id=any(select c.parent_id from children c where c.parent_id = p.id)",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "correlated predicate miss",
			handler:     "correlated-predicate",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "correlated derived outer hit",
			handler:      "correlated-derived-outer",
			query:        "select d.id from (select id from parents) d where exists (select 1 from children c where c.parent_id = d.id)",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "correlated derived outer miss",
			handler:     "correlated-derived-outer",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "correlated subquery hit",
			handler:      "correlated-subquery",
			query:        "select id from parents where exists(select 1 from children c where c.parent_id = parents.id",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "correlated subquery miss",
			handler:     "correlated-subquery",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "rewrite correlated dml hit",
			handler:      "rewrite-correlated-dml",
			query:        "delete from parents where exists (select 1 from children c where c.parent_id = parents.id)",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      0,
		},
		{
			name:        "rewrite correlated dml miss",
			handler:     "rewrite-correlated-dml",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "simple window hit",
			handler:      "simple-window",
			query:        "select id, row_number() over (order by id) as rn from scores",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "simple window miss",
			handler:     "simple-window",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "view ddl hit",
			handler:      "view-ddl",
			query:        "drop view if exists missing_view",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "view ddl miss",
			handler:     "view-ddl",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "show create view hit",
			handler:      "show-create-view",
			query:        "show create view missing_view",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "show create view miss",
			handler:     "show-create-view",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "rewrite simple cte unsupported hit",
			handler:      "rewrite-simple-cte",
			query:        "with cte as (select 1) select 2",
			databaseName: "app",
			wantHandled:  true,
			mayFail:      true,
			emitted:      0,
		},
		{
			name:        "rewrite simple cte miss",
			handler:     "rewrite-simple-cte",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "rewrite view query miss",
			handler:      "rewrite-view-query",
			query:        "select 1",
			databaseName: "app",
			wantHandled:  false,
			emitted:      0,
		},
		{
			name:         "admin read hit",
			handler:      "admin-read",
			query:        "explain select 1",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "admin read miss",
			handler:     "admin-read",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "ps threads update hit",
			handler:      "ps-threads-update",
			query:        "update performance_schema.threads set instrumented = 'YES' where thread_id = 1",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "ps threads update miss",
			handler:     "ps-threads-update",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "ps setup actors hit",
			handler:      "ps-setup-actors",
			query:        "insert into performance_schema.setup_actors (host, user, role, enabled, history) values ('%', 'root', '%', 'YES', 'YES')",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "ps setup actors miss",
			handler:     "ps-setup-actors",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "ps setup objects hit",
			handler:      "ps-setup-objects",
			query:        "insert into performance_schema.setup_objects (object_type, object_schema, object_name, enabled) values ('TABLE', '%', '%', 'YES')",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "ps setup objects miss",
			handler:     "ps-setup-objects",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "ps setup update hit",
			handler:      "ps-setup-update",
			query:        "update performance_schema.setup_instruments set enabled = 'YES' where name = 'statement/sql/select'",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "ps setup update miss",
			handler:     "ps-setup-update",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "information schema metadata select hit",
			handler:      "info-schema-metadata-select",
			query:        "select * from information_schema.tables",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "information schema metadata select miss",
			handler:     "info-schema-metadata-select",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "derived table hit",
			handler:      "derived-table",
			query:        "select d.x from (select 1 as x) d",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "derived table miss",
			handler:     "derived-table",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "set operation union hit",
			handler:      "set-operations",
			query:        "select 1 union select 2",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:         "set operation intersect hit",
			handler:      "set-operations",
			query:        "select 1 intersect select 2",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "set operation miss",
			handler:     "set-operations",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
		},
		{
			name:         "xa compatibility second hit",
			handler:      "xa-compat-second",
			query:        "xa start 'compat-second-xid'",
			databaseName: "app",
			withSession:  true,
			wantHandled:  true,
			mayFail:      true,
			emitted:      -1,
		},
		{
			name:        "xa compatibility second miss",
			handler:     "xa-compat-second",
			query:       "select 1",
			wantHandled: false,
			emitted:     0,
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
			}
			if test.withSession {
				ctx.Session = newTestMySQLSession()
			}
			handled, err := runSingleHandler(t, handler, ctx, test.query, test.databaseName)
			require.Equal(t, test.wantHandled, handled, "handled")
			if !test.mayFail {
				require.NoError(t, err)
			}
			if test.emitted >= 0 {
				require.Len(t, ctx.Results, test.emitted)
			}
		})
	}
}

// TestCompatibilityChainPreParseRewriteHandlers pins the rewrite-only blocks:
// they report handled=false so executeQuery keeps going, but they must publish
// the rewritten statement through ctx.RawQuery.
func TestCompatibilityChainPreParseRewriteHandlers(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir()).QueryExecutor

	tests := []struct {
		name    string
		handler string
		query   string
	}{
		{
			name:    "rewrite simple cte",
			handler: "rewrite-simple-cte",
			query:   "with cte as (select 1) select * from cte",
		},
		{
			name:    "rewrite quantified",
			handler: "rewrite-quantified",
			query:   "select 1 where 1> all(select 1)",
		},
		{
			name:    "rewrite scalar subquery",
			handler: "rewrite-scalar-subquery",
			query:   "select 1 where 1 = (select 1)",
		},
		{
			name:    "rewrite session user variables",
			handler: "rewrite-session-user-variables",
			query:   "select @compat_missing_value",
		},
		{
			name:    "rewrite session metadata functions",
			handler: "rewrite-session-metadata-functions",
			query:   "select schema()",
		},
		{
			name:    "rewrite qualified system variables",
			handler: "rewrite-qualified-system-variables",
			query:   "select @@session.sql_mode",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler := findStatementHandler(t, executor, test.handler)
			ctx := &ExecutionContext{
				Context:  context.Background(),
				Results:  make(chan *Result, 8),
				RawQuery: test.query,
				Session:  newTestMySQLSession(),
			}
			handled, err := runSingleHandler(t, handler, ctx, test.query, "app")
			require.False(t, handled)
			if err != nil {
				// A storage-backed rewrite may fail when the referenced objects
				// do not exist; the statement then keeps its original text.
				require.Equal(t, test.query, ctx.RawQuery)
				return
			}
			require.NotEqual(t, test.query, ctx.RawQuery)
		})
	}

	// Miss: none of the rewrite handlers change a plain statement.
	// rewrite-simple-in is miss-only here because findPredicateCall cannot
	// match a spaced IN operator, so the production rewrite is inert for the
	// ordinary "col IN (SELECT ...)" shape.
	for _, name := range []string{
		"rewrite-simple-cte",
		"rewrite-simple-in",
		"rewrite-quantified",
		"rewrite-scalar-subquery",
		"rewrite-session-user-variables",
		"rewrite-session-metadata-functions",
		"rewrite-qualified-system-variables",
	} {
		handler := findStatementHandler(t, executor, name)
		ctx := &ExecutionContext{Context: context.Background(), Results: make(chan *Result, 8), RawQuery: "select 1", Session: newTestMySQLSession()}
		handled, err := runSingleHandler(t, handler, ctx, "select 1", "app")
		require.False(t, handled, name)
		require.NoError(t, err, name)
		require.Equal(t, "select 1", ctx.RawQuery, name)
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
	require.NotNil(t, dispatchCtx.ResultMessage)
	require.Equal(t, rawErr.Error(), *dispatchCtx.ResultMessage)
	require.Empty(t, dispatchCtx.Results)
}

// TestCompatibilityChainHandlerMetricAndMessageContract pins the post-dispatch
// emission contract per handler: MetricError mirrors the legacy
// metricStatus = "error" assignments, and ResultMessage overrides the error
// Message (nil means err.Error(), a pointer may point at "").
func TestCompatibilityChainHandlerMetricAndMessageContract(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir()).QueryExecutor

	tests := []struct {
		name          string
		handler       string
		query         string
		databaseName  string
		wantMetric    bool
		wantMessage   *string // nil means "use err.Error()"
		wantHandled   bool
		wantResultTyp string
	}{
		{
			name:          "general window marks metric error",
			handler:       "general-window",
			query:         "select id, row_number() over (order by id) as rn from users",
			databaseName:  "app",
			wantMetric:    true,
			wantHandled:   true,
			wantResultTyp: "QUERY",
		},
		{
			name:          "advanced window marks metric error and empties message",
			handler:       "advanced-window",
			query:         "select id, row_number() over (partition by team order by id) as rn from scores",
			databaseName:  "app",
			wantMetric:    true,
			wantMessage:   ptrString(""),
			wantHandled:   true,
			wantResultTyp: "QUERY",
		},
		{
			name:          "simple window keeps metric and empties message",
			handler:       "simple-window",
			query:         "select id, row_number() over (order by id) as rn from scores",
			databaseName:  "app",
			wantMetric:    false,
			wantMessage:   ptrString(""),
			wantHandled:   true,
			wantResultTyp: "QUERY",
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
				Session:      newTestMySQLSession(),
			}
			handled, err := runSingleHandler(t, handler, ctx, test.query, test.databaseName)
			require.Equal(t, test.wantHandled, handled)
			require.Error(t, err)
			require.Equal(t, test.wantMetric, ctx.MetricError, "MetricError")
			require.Equal(t, test.wantResultTyp, ctx.ResultType)
			if test.wantMessage == nil {
				require.Nil(t, ctx.ResultMessage)
			} else {
				require.NotNil(t, ctx.ResultMessage)
				require.Equal(t, *test.wantMessage, *ctx.ResultMessage)
			}
		})
	}
}

// TestCompatibilityChainEmptyMessageErrorEmission drives a real advanced-window
// failure through executeQuery and asserts the emitted Result.Message is the
// empty override rather than err.Error(), while the failed-statement metric is
// still recorded.
func TestCompatibilityChainEmptyMessageErrorEmission(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir()).QueryExecutor
	// Normal window SQL always matches the general-window handler first, so
	// restrict the registry to the advanced-window handler to reach its error
	// path. The handler and the emission under test are the production ones.
	original := executor.handlers
	executor.handlers = NewHandlerRegistry(findStatementHandler(t, executor, "advanced-window"))
	t.Cleanup(func() { executor.handlers = original })

	session := newTestMySQLSession()
	results := make(chan *Result, 4)
	ctx := &ExecutionContext{Context: context.Background(), Results: results, Session: session}

	query := "select id, row_number() over (order by id) as rn from compat_missing_window"
	executor.executeQuery(ctx, session, query, "app", results)

	emitted := make([]*Result, 0, 1)
	for result := range results {
		emitted = append(emitted, result)
	}
	require.Len(t, emitted, 1)
	result := emitted[0]
	require.Error(t, result.Err)
	require.Equal(t, "QUERY", result.ResultType)
	require.Equal(t, "", result.Message)
	require.True(t, ctx.MetricError, "advanced-window errors must mark the failed-statement metric")
	require.Equal(t, "error", ctx.statementMetricStatus)
}

func ptrString(value string) *string { return &value }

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
