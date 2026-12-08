package engine

import (
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

// compatibilityHandler adapts one migrated executeQuery compatibility step to
// the StatementHandler contract. The wrapped original functions keep their
// signatures and emission behavior; this type only holds their name and the
// small amount of protocol glue (result type, rewrite propagation, cleanup
// registration) that the old inline code performed.
type compatibilityHandler struct {
	name      string
	phase     HandlerPhase
	canHandle func(ctx *ExecutionContext, query string) bool
	execute   func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error)
}

func (h *compatibilityHandler) Name() string { return h.name }

func (h *compatibilityHandler) Phase() HandlerPhase { return h.phase }

func (h *compatibilityHandler) CanHandle(ctx *ExecutionContext, query string) bool {
	if h.canHandle == nil {
		return true
	}
	return h.canHandle(ctx, query)
}

func (h *compatibilityHandler) Execute(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
	return h.execute(ctx, query, databaseName, results)
}

// defaultStatementHandlers returns the production handler chain in dispatch
// order. The compatibility segment migrated from executeQuery occupies the
// list; later decomposition tasks append their handlers here. The optional
// executor binds the handlers to their owner; the no-argument form exists only
// for order-snapshot tests.
func defaultStatementHandlers(executors ...*XMySQLExecutor) []StatementHandler {
	var executor *XMySQLExecutor
	if len(executors) > 0 {
		executor = executors[0]
	}
	return []StatementHandler{
		// 1. executeRawJSONValueCompatibility: emits its own result. Its error
		// path emits directly so it is not recorded as a failed statement,
		// matching the legacy inline branch.
		&compatibilityHandler{
			name:  "compat-raw-json-value",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
				}
				handled, err := executor.executeRawJSONValueCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
				}
				return true, nil
			},
		},
		// 2. executeRawTemporaryTableCompatibility: emits its own result. Its
		// error path emits directly so it is not recorded as a failed statement,
		// matching the legacy inline branch.
		&compatibilityHandler{
			name:  "compat-temporary-table",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
				}
				handled, err := executor.executeRawTemporaryTableCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
				}
				return true, nil
			},
		},
		// 3. executeTablespaceCompatibility: emits its own result. Its error
		// path emits directly so it is not recorded as a failed statement,
		// matching the legacy inline branch.
		&compatibilityHandler{
			name:  "compat-tablespace",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
				}
				handled, err := executor.executeTablespaceCompatibility(ctx, query)
				if !handled {
					return false, nil
				}
				if err != nil {
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
				}
				return true, nil
			},
		},
		// 4. executeHandlerCompatibility: emits its own result. Its error path
		// emits directly so it is not recorded as a failed statement, matching
		// the legacy inline branch.
		&compatibilityHandler{
			name:  "compat-handler",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				ctx.ResultType = common.RESULT_TYPE_QUERY
				handled, err := executor.executeHandlerCompatibility(ctx, ctx.Session, query, databaseName, results)
				if !handled {
					return false, nil
				}
				if err != nil {
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
				}
				return true, nil
			},
		},
		// 5. rewriteTemporaryTableReferences: rewrite only.
		&compatibilityHandler{
			name:  "rewrite-temporary-table-refs",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				if rewritten := executor.rewriteTemporaryTableReferences(ctx.Session, query); rewritten != query {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 6. rewriteExtractDateFunctions: rewrite or error.
		&compatibilityHandler{
			name:  "rewrite-extract-date",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				rewritten, err := rewriteExtractDateFunctions(query)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					return true, err
				}
				if rewritten != query {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 7. rewriteNestedCTESubqueries: rewrite or error.
		&compatibilityHandler{
			name:  "rewrite-nested-cte",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				rewritten, err := executor.rewriteNestedCTESubqueries(query)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					return true, err
				}
				if rewritten != "" && rewritten != query {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 8. acquireStatementTableLocks: release at statement return.
		&compatibilityHandler{
			name:  "lock-statement-tables",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				unlock, err := executor.acquireStatementTableLocks(ctx, ctx.Session, query, databaseName)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					return true, err
				}
				ctx.AddCleanup(unlock)
				return false, nil
			},
		},
		// 9. acquireGlobalReadLockForStatement: release at statement return.
		&compatibilityHandler{
			name:  "lock-global-read",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				globalUnlock, err := executor.acquireGlobalReadLockForStatement(ctx.Context, ctx.Session, query)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					return true, err
				}
				ctx.AddCleanup(globalUnlock)
				return false, nil
			},
		},
		// 10. validateCTEQuerySyntax: validation only.
		&compatibilityHandler{
			name:  "validate-cte-syntax",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if err := validateCTEQuerySyntax(query); err != nil {
					if ctx != nil {
						ctx.ResultType = common.RESULT_TYPE_QUERY
						// Legacy emitted the wrapped error but kept the raw parse
						// text as Result.Message.
						ctx.ResultMessage = err.Error()
					}
					return true, newExecutorErrorf("cte-parse", ExecutionErrorCodeValidation, databaseName, "", query, err, "invalid CTE statement")
				}
				return false, nil
			},
		},
		// 11. shouldClearSessionWarnings + clearSessionWarnings: side effect.
		&compatibilityHandler{
			name:  "clear-warnings",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				if shouldClearSessionWarnings(query) {
					clearSessionWarnings(ctx.Session)
				}
				return false, nil
			},
		},
		// 12. executeUserVariableAssignment: emits its own result.
		&compatibilityHandler{
			name:  "user-variable-assignment",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeUserVariableAssignment(ctx, query, ctx.Session), nil
			},
		},
		// 13. executeParsedPreparedStatement: emits its own result.
		&compatibilityHandler{
			name:  "parsed-prepared-statement",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				if ctx == nil || ctx.Parsed == nil {
					return false
				}
				_, ok := ctx.Parsed.AST.(*sqlparser.PreparedStatement)
				return ok
			},
			execute: func(ctx *ExecutionContext, _ string, databaseName string, results chan *Result) (bool, error) {
				prepared, ok := ctx.Parsed.AST.(*sqlparser.PreparedStatement)
				if !ok {
					return false, nil
				}
				ctx.ResultType = common.RESULT_TYPE_QUERY
				return executor.executeParsedPreparedStatement(ctx, ctx.Session, prepared, databaseName, results)
			},
		},
		// 14. executeParsedComponentLifecycle: emits its own result.
		&compatibilityHandler{
			name:  "parsed-component-lifecycle",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				if ctx == nil || ctx.Parsed == nil {
					return false
				}
				_, ok := ctx.Parsed.AST.(*sqlparser.ComponentStatement)
				return ok
			},
			execute: func(ctx *ExecutionContext, _ string, _ string, _ chan *Result) (bool, error) {
				component, ok := ctx.Parsed.AST.(*sqlparser.ComponentStatement)
				if !ok {
					return false, nil
				}
				ctx.ResultType = common.RESULT_TYPE_QUERY
				return executor.executeParsedComponentLifecycle(ctx, ctx.Session, component)
			},
		},
		// 15. executeParsedReplicationAdmin: caller emits the success result.
		&compatibilityHandler{
			name:  "parsed-replication-admin",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				if ctx == nil || ctx.Parsed == nil {
					return false
				}
				_, ok := ctx.Parsed.AST.(*sqlparser.AdminStatement)
				return ok
			},
			execute: func(ctx *ExecutionContext, _ string, _ string, results chan *Result) (bool, error) {
				admin, ok := ctx.Parsed.AST.(*sqlparser.AdminStatement)
				if !ok {
					return false, nil
				}
				ctx.ResultType = common.RESULT_TYPE_QUERY
				handled, err := executor.executeParsedReplicationAdmin(admin)
				if !handled {
					return false, nil
				}
				if err != nil {
					return true, err
				}
				results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "statement executed successfully"}
				return true, nil
			},
		},
		// 16. executeSQLPreparedStatementCompatibility: emits its own result.
		&compatibilityHandler{
			name:  "sql-prepared-statement",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				ctx.ResultType = common.RESULT_TYPE_QUERY
				return executor.executeSQLPreparedStatementCompatibility(ctx, ctx.Session, query, databaseName, results)
			},
		},
		// 17. normalizedTransactionCommand + executeTransactionCommand: emits
		// its own result.
		&compatibilityHandler{
			name:  "transaction-command",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				cmd, name, ok := normalizedTransactionCommand(query)
				if !ok {
					return false, nil
				}
				ctx.ResultType = common.RESULT_TYPE_QUERY
				executor.executeTransactionCommand(ctx, cmd, name, ctx.Session)
				return true, nil
			},
		},
		// 18. executeXACompatibility: caller emits the success result.
		&compatibilityHandler{
			name:  "compat-xa",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				ctx.ResultType = common.RESULT_TYPE_QUERY
				handled, err := executor.executeXACompatibility(ctx, ctx.Session, query)
				if !handled {
					return false, nil
				}
				if err != nil {
					return true, err
				}
				if !isXARecoverQuery(query) {
					results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "XA statement executed successfully"}
				}
				return true, nil
			},
		},
	}
}
