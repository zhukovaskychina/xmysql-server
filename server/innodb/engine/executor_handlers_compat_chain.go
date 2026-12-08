package engine

import (
	"fmt"
	"strings"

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
					ctx.MetricError = true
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
					ctx.MetricError = true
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
					ctx.MetricError = true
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
					ctx.MetricError = true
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
						ctx.MetricError = true
						// Legacy emitted the wrapped error but kept the raw parse
						// text as Result.Message.
						message := err.Error()
						ctx.ResultMessage = &message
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
				handled, err := executor.executeParsedPreparedStatement(ctx, ctx.Session, prepared, databaseName, results)
				if err != nil {
					ctx.MetricError = true
				}
				return handled, err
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
				handled, err := executor.executeParsedComponentLifecycle(ctx, ctx.Session, component)
				if err != nil {
					ctx.MetricError = true
				}
				return handled, err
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
					ctx.MetricError = true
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
				handled, err := executor.executeSQLPreparedStatementCompatibility(ctx, ctx.Session, query, databaseName, results)
				if err != nil {
					ctx.MetricError = true
				}
				return handled, err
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
					ctx.MetricError = true
					return true, err
				}
				if !isXARecoverQuery(query) {
					results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "XA statement executed successfully"}
				}
				return true, nil
			},
		},
		// 19. executeParsedAdmin: caller emits the success result. The metric is
		// marked by the caller on error (ResultType QUERY).
		&compatibilityHandler{
			name:  "compat-parsed-admin",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				if ctx == nil || ctx.Parsed == nil {
					return false
				}
				_, ok := ctx.Parsed.AST.(*sqlparser.AdminStatement)
				return ok
			},
			execute: func(ctx *ExecutionContext, _ string, _ string, results chan *Result) (bool, error) {
				if ctx == nil || ctx.Parsed == nil {
					return false, nil
				}
				admin, ok := ctx.Parsed.AST.(*sqlparser.AdminStatement)
				if !ok {
					return false, nil
				}
				result, err := executor.executeParsedAdmin(ctx, admin, ctx.Session)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				if result == nil {
					return false, nil
				}
				results <- result
				return true, nil
			},
		},
		// 20. executeAdminCompatibility: caller emits the success result. The
		// metric is marked by the caller on error (ResultType QUERY).
		&compatibilityHandler{
			name:  "compat-admin",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeAdminCompatibility(ctx, ctx.Session, query)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				if ctx.AdminResult != nil {
					results <- ctx.AdminResult
					return true, nil
				}
				results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "statement executed successfully"}
				return true, nil
			},
		},
		// 21. executeMySQLOptimizerCostMutation: caller emits the success result.
		// The metric is marked by the caller on error (ResultType QUERY).
		&compatibilityHandler{
			name:  "compat-optimizer-cost-mutation",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeMySQLOptimizerCostMutation(ctx, ctx.Session, query)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "statement executed successfully"}
				return true, nil
			},
		},
		// 22. rejectUnsupportedCreateTableConstraintsSQL: validation. The metric
		// is marked by the caller on error (ResultType QUERY).
		&compatibilityHandler{
			name:  "compat-reject-unsupported-constraints",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if err := rejectUnsupportedCreateTableConstraintsSQL(query); err != nil {
					if ctx != nil {
						ctx.ResultType = common.RESULT_TYPE_QUERY
						ctx.MetricError = true
					}
					return true, err
				}
				return false, nil
			},
		},
		// 23. executeShowCreateDatabaseCompatibility: emits its own result. The
		// metric is marked by the caller on error (ResultType QUERY).
		&compatibilityHandler{
			name:  "compat-show-create-database",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeShowCreateDatabaseCompatibility(ctx, query)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 24. executeShowFullTablesRaw: emits its own result.
		&compatibilityHandler{
			name:  "compat-show-full-tables-raw",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, query string) bool {
				return ctx != nil && ctx.Parsed == nil && isShowFullTablesQuery(query)
			},
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				executor.executeShowFullTablesRaw(ctx, ctx.Session, query, databaseName)
				return true, nil
			},
		},
		// 25. executeAccountStatement: emits its own result.
		&compatibilityHandler{
			name:  "compat-account-statement",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeAccountStatement(ctx, query), nil
			},
		},
		// 26. executeRawCreateTableLikeCompatibility: caller emits the success
		// result. The metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-raw-create-table-like",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeRawCreateTableLikeCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 27. executeStoredObjectCall: emits its own result.
		&compatibilityHandler{
			name:  "compat-stored-object-call",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeStoredObjectCall(ctx, query, databaseName), nil
			},
		},
		// 28. executeStoredFunctionCall: emits its own result.
		&compatibilityHandler{
			name:  "compat-stored-function-call",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeStoredFunctionCall(ctx, query, databaseName), nil
			},
		},
		// 29. executeShowCreateStoredObject: emits its own result.
		&compatibilityHandler{
			name:  "compat-show-create-stored-object",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeShowCreateStoredObject(ctx, query, databaseName), nil
			},
		},
		// 30. executeStoredObjectAlter: emits its own result.
		&compatibilityHandler{
			name:  "compat-stored-object-alter",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeStoredObjectAlter(ctx, query, databaseName), nil
			},
		},
		// 31. executeStoredObjectDDL: emits its own result.
		&compatibilityHandler{
			name:  "compat-stored-object-ddl",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeStoredObjectDDL(ctx, query, databaseName), nil
			},
		},
		// 32. executeRawCreateTableIndexVisibility: caller emits the success
		// result. The metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-raw-create-index-visibility",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeRawCreateTableIndexVisibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 33. executeRawFullTextSpatialCreate: caller emits the success result.
		// The metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-raw-fulltext-spatial-create",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeRawFullTextSpatialCreate(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 34. executeRawStandaloneIndexCompatibility: metric-rule exception. It
		// emits both the success and the error result itself, so Dispatch reports
		// handled=true with a nil error and the statement metric stays "success".
		&compatibilityHandler{
			name:  "compat-raw-standalone-index",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeRawStandaloneIndexCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
				} else {
					results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: "index executed successfully"}
				}
				return true, nil
			},
		},
		// 35. ALTER pre-parse side effect: gives the structured ALTER handlers a
		// typed statement when the initial execution parse declined the query.
		&compatibilityHandler{
			name:  "compat-parse-alter-side-effect",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				return ctx != nil && ctx.Parsed == nil
			},
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if family, classifyErr := sqlparser.ClassifyStatement(query); classifyErr == nil && family == sqlparser.StatementFamilyAlter {
					if parsed, parseErr := executor.ensureParsedStatement(ctx, query); parseErr == nil {
						ctx.Parsed = parsed
					}
				}
				return false, nil
			},
		},
		// 36. executeStructuredAlterCompatibility for TABLESPACE/PARTITION clauses:
		// caller emits the success result. The metric is marked by the caller on
		// error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-structured-alter-tablespace-partition",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				if ctx == nil || ctx.Parsed == nil || ctx.Parsed.Family != sqlparser.StatementFamilyAlter {
					return false
				}
				alterStmt, ok := ctx.Parsed.AST.(*sqlparser.AlterTable)
				if !ok || len(alterStmt.Operations) != 1 {
					return false
				}
				kind := alterStmt.Operations[0].Kind
				return kind == sqlparser.AlterOperationTablespace || kind == sqlparser.AlterOperationPartition
			},
			execute: func(ctx *ExecutionContext, _ string, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil || ctx.Parsed == nil || ctx.Parsed.Family != sqlparser.StatementFamilyAlter {
					return false, nil
				}
				alterStmt, ok := ctx.Parsed.AST.(*sqlparser.AlterTable)
				if !ok || len(alterStmt.Operations) != 1 {
					return false, nil
				}
				kind := alterStmt.Operations[0].Kind
				if kind != sqlparser.AlterOperationTablespace && kind != sqlparser.AlterOperationPartition {
					return false, nil
				}
				handled, err := executor.executeStructuredAlterCompatibility(ctx, alterStmt, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				message := "ALTER TABLE TABLESPACE executed successfully"
				if kind == sqlparser.AlterOperationPartition {
					message = "ALTER TABLE PARTITION executed successfully"
				}
				results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: message}
				return true, nil
			},
		},
		// 37. executeRawCreatePartitionCompatibility: caller emits the success
		// result. The metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-raw-create-partition",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeRawCreatePartitionCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 38. executeRawPartitionMaintenance: caller emits the success result.
		// The metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-raw-partition-maintenance",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeRawPartitionMaintenance(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 39. executeRawTableTablespaceCompatibility: caller emits the success
		// result. The metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-raw-table-tablespace",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeRawTableTablespaceCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 40. executeFullTextQuery: caller emits the success result. The metric is
		// marked by the caller on error (ResultType QUERY).
		&compatibilityHandler{
			name:  "compat-fulltext-query",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeFullTextQuery(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 41. executeSpatialQuery: caller emits the success result. The metric is
		// marked by the caller on error (ResultType QUERY).
		&compatibilityHandler{
			name:  "compat-spatial-query",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeSpatialQuery(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 42. Staged parse for the structured ALTER handler: side effect only.
		&compatibilityHandler{
			name:  "compat-parse-alter-cache",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				return ctx != nil && ctx.Parsed == nil
			},
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				// ensureParsedStatement installs ctx.Parsed/ctx.RawQuery on success.
				_, _ = executor.ensureParsedStatement(ctx, query)
				return false, nil
			},
		},
		// 43. executeStructuredAlterCompatibility: caller emits the success
		// result. The metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-structured-alter",
			phase: PhaseCompatibility,
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				if ctx == nil || ctx.Parsed == nil || ctx.Parsed.Family != sqlparser.StatementFamilyAlter {
					return false
				}
				_, ok := ctx.Parsed.AST.(*sqlparser.AlterTable)
				return ok
			},
			execute: func(ctx *ExecutionContext, _ string, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil || ctx.Parsed == nil || ctx.Parsed.Family != sqlparser.StatementFamilyAlter {
					return false, nil
				}
				alterStmt, ok := ctx.Parsed.AST.(*sqlparser.AlterTable)
				if !ok {
					return false, nil
				}
				handled, err := executor.executeStructuredAlterCompatibility(ctx, alterStmt, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: "ALTER TABLE executed successfully"}
				return true, nil
			},
		},
		// 44. executeRawAlterCompatibility: caller emits the success result. The
		// metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-raw-alter",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeRawAlterCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: "ALTER TABLE executed successfully"}
				return true, nil
			},
		},
		// 45. executeRawDropTableCompatibility: caller emits the success result.
		// The metric is marked by the caller on error (ResultType DDL).
		&compatibilityHandler{
			name:  "compat-raw-drop-table",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, dropped, err := executor.executeRawDropTableCompatibility(ctx, query, databaseName, ctx.Session)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_DDL
					ctx.MetricError = true
					return true, err
				}
				results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("%d table(s) dropped successfully", dropped)}
				return true, nil
			},
		},
		// 46. executeGeneralWindowQuery: emits its own result on success. Its
		// error is recorded as a failed statement (ResultType QUERY).
		&compatibilityHandler{
			name:  "general-window",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeGeneralWindowQuery(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 47. executeAdvancedWindowQuery: emits its own result on success. Its
		// error is recorded as a failed statement but carries an empty
		// Result.Message, matching the legacy inline branch.
		&compatibilityHandler{
			name:  "advanced-window",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeAdvancedWindowQuery(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					message := ""
					ctx.ResultMessage = &message
					return true, err
				}
				return true, nil
			},
		},
		// 48. executeCTECompatibility: emits its own result on success. Its
		// error is recorded as a failed statement (ResultType QUERY).
		&compatibilityHandler{
			name:  "cte-compat",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeCTECompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 49. executeCorrelatedScalarSubqueryCompatibility: emits its own
		// result on success. Its error is recorded as a failed statement.
		&compatibilityHandler{
			name:  "correlated-scalar",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeCorrelatedScalarSubqueryCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 50. executeCorrelatedPredicateSubqueryCompatibility: emits its own
		// result on success. Its error is recorded as a failed statement.
		&compatibilityHandler{
			name:  "correlated-predicate",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeCorrelatedPredicateSubqueryCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 51. executeCorrelatedDerivedOuterCompatibility: emits its own result
		// on success. Its error is recorded as a failed statement.
		&compatibilityHandler{
			name:  "correlated-derived-outer",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeCorrelatedDerivedOuterCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 52. executeCorrelatedSubqueryCompatibility: emits its own result on
		// success. Its error is recorded as a failed statement.
		&compatibilityHandler{
			name:  "correlated-subquery",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeCorrelatedSubqueryCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return true, nil
			},
		},
		// 53. rewriteCorrelatedDMLSubquery: on a successful rewrite it updates
		// ctx.RawQuery and lets the chain continue; on error it is recorded as a
		// failed statement.
		&compatibilityHandler{
			name:  "rewrite-correlated-dml",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				rewritten, handled, err := executor.rewriteCorrelatedDMLSubquery(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				ctx.RawQuery = rewritten
				return false, nil
			},
		},
		// 54. executeSimpleWindowQuery: emits its own result on success. Its
		// error carries an empty Result.Message and does not fail the statement
		// metric, matching the legacy inline branch.
		&compatibilityHandler{
			name:  "simple-window",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeSimpleWindowQuery(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := ""
					ctx.ResultMessage = &message
					return true, err
				}
				return true, nil
			},
		},
		// 55. executeViewDDL: emits its own result; boolean handled only.
		&compatibilityHandler{
			name:  "view-ddl",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeViewDDL(ctx, query, databaseName), nil
			},
		},
		// 56. executeShowCreateView: emits its own result; boolean handled only.
		&compatibilityHandler{
			name:  "show-create-view",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeShowCreateView(ctx, query, databaseName), nil
			},
		},
		// 57. rewriteSimpleCTEQuery: rewrite-only on success. A parse error
		// carries an empty Result.Message and does not fail the statement metric;
		// an unsupported non-recursive CTE is a failed statement.
		&compatibilityHandler{
			name:  "rewrite-simple-cte",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				rewritten, err := executor.rewriteSimpleCTEQuery(query)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := ""
					ctx.ResultMessage = &message
					return true, err
				}
				if rewritten != "" {
					ctx.RawQuery = rewritten
					return false, nil
				}
				if withStatementPrefix(query) && !strings.HasPrefix(strings.ToLower(strings.TrimSpace(query)), "with recursive ") {
					err := common.NewErr(common.ErrNotSupportedYet, "CTE")
					ctx.ResultType = common.RESULT_TYPE_QUERY
					ctx.MetricError = true
					return true, err
				}
				return false, nil
			},
		},
		// 58. rewriteViewQueryForExecution: rewrite-only. Its error carries an
		// empty Result.Message and does not fail the statement metric.
		&compatibilityHandler{
			name:  "rewrite-view-query",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				rewritten, err := executor.rewriteViewQueryForExecution(query, databaseName)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := ""
					ctx.ResultMessage = &message
					return true, err
				}
				if rewritten != "" {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 59. executeAdminReadQuery: emits its own result; boolean handled only.
		&compatibilityHandler{
			name:  "admin-read",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				return executor.executeAdminReadQuery(ctx, query, databaseName), nil
			},
		},
		// 60. executePerformanceSchemaThreadsUpdate: caller emits the returned
		// result. Its error does not fail the statement metric.
		&compatibilityHandler{
			name:  "ps-threads-update",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				result, handled, err := executor.executePerformanceSchemaThreadsUpdate(query, ctx.Session)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					return true, err
				}
				results <- result
				return true, nil
			},
		},
		// 61. executePerformanceSchemaSetupActorsMutation: caller emits the
		// returned result. Its error does not fail the statement metric.
		&compatibilityHandler{
			name:  "ps-setup-actors",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				result, handled, err := executor.executePerformanceSchemaSetupActorsMutation(query, ctx.Session)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					return true, err
				}
				results <- result
				return true, nil
			},
		},
		// 62. executePerformanceSchemaSetupObjectsMutation: caller emits the
		// returned result. Its error does not fail the statement metric.
		&compatibilityHandler{
			name:  "ps-setup-objects",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				result, handled, err := executor.executePerformanceSchemaSetupObjectsMutation(query, ctx.Session)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					return true, err
				}
				results <- result
				return true, nil
			},
		},
		// 63. executePerformanceSchemaSetupUpdate: caller emits the returned
		// result. Its error does not fail the statement metric.
		&compatibilityHandler{
			name:  "ps-setup-update",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				result, handled, err := executor.executePerformanceSchemaSetupUpdate(query, ctx.Session)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					return true, err
				}
				results <- result
				return true, nil
			},
		},
		// 64. executeInformationSchemaMetadataSelect: emits its own result. Its
		// error is wrapped and does not fail the statement metric.
		&compatibilityHandler{
			name:  "info-schema-metadata-select",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				selectResult, handled, err := executor.executeInformationSchemaMetadataSelect(query, ctx.Session)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := "metadata SELECT query failed"
					ctx.ResultMessage = &message
					return true, newExecutorErrorf("execute-metadata-select", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute metadata SELECT failed")
				}
				selectResult = normalizeInformationSchemaAggregate(query, selectResult)
				results <- &Result{
					ResultType: common.RESULT_TYPE_QUERY,
					Data:       selectResult,
					Message:    fmt.Sprintf("SELECT query executed successfully, %d rows returned", selectResult.RowCount),
				}
				return true, nil
			},
		},
		// 65. executeDerivedTableCompatibility: emits its own result on success.
		// Its error is wrapped and does not fail the statement metric.
		&compatibilityHandler{
			name:  "derived-table",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeDerivedTableCompatibility(ctx, query, databaseName)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := "derived table query failed"
					ctx.ResultMessage = &message
					return true, newExecutorErrorf("execute-derived-table", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute derived table failed")
				}
				return true, nil
			},
		},
		// 66. Set operation dispatch (mixed, UNION, INTERSECT/EXCEPT): emits its
		// own result. Its errors do not fail the statement metric.
		&compatibilityHandler{
			name:  "set-operations",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				if isInsertOrReplaceQuery(query) {
					return false, nil
				}
				if branches, operators, ok := splitSetOperationQuery(query); ok && hasNonUnionSetOperator(operators) {
					selectResult, err := executor.executeMixedSetOperationQuery(ctx, branches, operators, databaseName)
					if err != nil {
						ctx.ResultType = common.RESULT_TYPE_QUERY
						message := "set operation failed"
						ctx.ResultMessage = &message
						return true, newExecutorErrorf("execute-set-operation", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute set operation failed")
					}
					results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: selectResult, Message: fmt.Sprintf("set operation executed successfully, %d rows returned", selectResult.RowCount)}
					return true, nil
				}
				if branches, unionAll, ok := splitUnionQuery(query); ok {
					selectResult, err := executor.executeUnionQuery(ctx, branches, unionAll, databaseName)
					if err != nil {
						ctx.ResultType = common.RESULT_TYPE_QUERY
						message := "UNION query failed"
						ctx.ResultMessage = &message
						return true, newExecutorErrorf("execute-union", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute UNION failed")
					}
					results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: selectResult, Message: fmt.Sprintf("UNION query executed successfully, %d rows returned", selectResult.RowCount)}
					return true, nil
				}
				if branches, operators, ok := splitIntersectExceptQuery(query); ok {
					selectResult, err := executor.executeIntersectExceptQuery(ctx, branches, operators, databaseName)
					if err != nil {
						ctx.ResultType = common.RESULT_TYPE_QUERY
						message := "set operation failed"
						ctx.ResultMessage = &message
						return true, newExecutorErrorf("execute-set-operation", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute set operation failed")
					}
					results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: selectResult, Message: fmt.Sprintf("set operation executed successfully, %d rows returned", selectResult.RowCount)}
					return true, nil
				}
				return false, nil
			},
		},
		// 67. rewriteSimpleInSubquery: rewrite-only. Its error is wrapped and does
		// not fail the statement metric.
		&compatibilityHandler{
			name:  "rewrite-simple-in",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				rewritten, err := executor.rewriteSimpleInSubquery(ctx, query, databaseName)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := "subquery failed"
					ctx.ResultMessage = &message
					return true, newExecutorErrorf("execute-subquery", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute subquery failed")
				}
				if rewritten != "" {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 68. rewriteSimpleQuantifiedSubqueries: rewrite-only. Its error is
		// wrapped and does not fail the statement metric.
		&compatibilityHandler{
			name:  "rewrite-quantified",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				rewritten, err := executor.rewriteSimpleQuantifiedSubqueries(ctx, query, databaseName)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := "quantified subquery failed"
					ctx.ResultMessage = &message
					return true, newExecutorErrorf("execute-quantified-subquery", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute quantified subquery failed")
				}
				if rewritten != "" {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 69. rewriteSimpleScalarSubqueries: rewrite-only. Its error is wrapped
		// and does not fail the statement metric.
		&compatibilityHandler{
			name:  "rewrite-scalar-subquery",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				rewritten, err := executor.rewriteSimpleScalarSubqueries(ctx, query, databaseName)
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := "scalar subquery failed"
					ctx.ResultMessage = &message
					return true, newExecutorErrorf("execute-scalar-subquery", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute scalar subquery failed")
				}
				if rewritten != "" {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 70. rewriteSessionUserVariables: rewrite only.
		&compatibilityHandler{
			name:  "rewrite-session-user-variables",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				if rewritten := executor.rewriteSessionUserVariables(query, ctx.Session); rewritten != query {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 71. rewriteSessionMetadataFunctions: rewrite only.
		&compatibilityHandler{
			name:  "rewrite-session-metadata-functions",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				if rewritten := rewriteSessionMetadataFunctions(query); rewritten != query {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 72. rewriteQualifiedSystemVariables: rewrite only.
		&compatibilityHandler{
			name:  "rewrite-qualified-system-variables",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				if rewritten := rewriteQualifiedSystemVariables(query); rewritten != query {
					ctx.RawQuery = rewritten
				}
				return false, nil
			},
		},
		// 73. executeXACompatibility (second pass): caller emits the success
		// result. Its error does not fail the statement metric.
		&compatibilityHandler{
			name:  "xa-compat-second",
			phase: PhaseCompatibility,
			execute: func(ctx *ExecutionContext, query, _ string, results chan *Result) (bool, error) {
				if ctx == nil {
					return false, nil
				}
				handled, err := executor.executeXACompatibility(ctx, ctx.Session, query)
				if !handled {
					return false, nil
				}
				if err != nil {
					ctx.ResultType = common.RESULT_TYPE_QUERY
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
