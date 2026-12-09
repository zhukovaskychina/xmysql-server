package engine

import (
	"fmt"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	innodbcommon "github.com/zhukovaskychina/xmysql-server/server/innodb/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

// structuredHandler adapts one structured dispatch step (statement parsing and
// the SELECT/DML/DDL/SHOW/SET/USE switch) to the StatementHandler contract.
// CanHandle is a pure type check on ctx.Statement for the statement handlers;
// Execute always emits its result directly and reports handled=true.
type structuredHandler struct {
	name      string
	canHandle func(ctx *ExecutionContext, query string) bool
	execute   func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error)
}

func (h *structuredHandler) Name() string { return h.name }

func (h *structuredHandler) Phase() HandlerPhase { return PhaseStructuredExecution }

func (h *structuredHandler) CanHandle(ctx *ExecutionContext, query string) bool {
	if ctx == nil {
		return false
	}
	if h.canHandle == nil {
		return true
	}
	return h.canHandle(ctx, query)
}

func (h *structuredHandler) Execute(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
	return h.execute(ctx, query, databaseName, results)
}

// allStatementHandlers returns the full production chain in dispatch order: the
// migrated compatibility segment followed by the structured parse and
// statement-family handlers. The compatibility segment stays available on its
// own for focused registry tests.
func allStatementHandlers(executors ...*XMySQLExecutor) []StatementHandler {
	var executor *XMySQLExecutor
	if len(executors) > 0 {
		executor = executors[0]
	}
	return append(defaultStatementHandlers(executor), structuredStatementHandlers(executor)...)
}

// structuredStatementHandlers returns the structured segment migrated from the
// parse block and switch at the end of executeQuery. Handlers are appended
// after the 73 compatibility handlers, in legacy dispatch order.
func structuredStatementHandlers(executor *XMySQLExecutor) []StatementHandler {
	e := executor
	return []StatementHandler{
		// 74. Parse the rewritten statement exactly like the legacy inline
		// block. SHOW/DESCRIBE/EXPLAIN/SET/DDL consume the staged AST; other
		// families use sqlparser.Parse. A parse failure is surfaced to the
		// dispatch caller so executeQuery emits it with the legacy message and
		// metric behavior.
		&structuredHandler{
			name: "parse-statement",
			execute: func(ctx *ExecutionContext, query, _ string, _ chan *Result) (bool, error) {
				var stmt sqlparser.Statement
				var err error
				if parsed, stagedErr := e.ensureParsedStatement(ctx, query); stagedErr == nil &&
					(parsed.Family == sqlparser.StatementFamilyShow || parsed.Family == sqlparser.StatementFamilyExplain ||
						parsed.Family == sqlparser.StatementFamilySet || parsed.Family == sqlparser.StatementFamilyDDL) {
					if tableDDL, ok := parsed.AST.(*sqlparser.TableDDLStatement); ok && tableDDL.Primary != nil {
						stmt = tableDDL.Primary
					} else {
						stmt = parsed.AST
					}
				} else {
					stmt, err = sqlparser.Parse(query)
				}
				if err != nil {
					ctx.statementParseError = true
					ctx.ResultType = common.RESULT_TYPE_QUERY
					message := "Failed to parse SQL statement"
					ctx.ResultMessage = &message
					return true, newExecutorErrorf("sql-parse", ExecutionErrorCodeValidation, "", "", query, err, "SQL parse error")
				}
				ctx.Statement = stmt
				return false, nil
			},
		},
		// 75. SELECT
		&structuredHandler{
			name: "select",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.Select)
				return ok
			},
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				stmt := ctx.Statement.(*sqlparser.Select)
				selectResult, err := e.executeSelectStatement(ctx, stmt, databaseName)
				if err != nil {
					results <- &Result{
						Err:        newExecutorErrorf("execute-select", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute SELECT failed"),
						ResultType: common.RESULT_TYPE_QUERY,
						Message:    "SELECT query failed",
					}
				} else {
					e.recordInnoDBNonLockingAutocommitReadOnlyCommit(ctx.Session, query, stmt)
					results <- &Result{
						ResultType: common.RESULT_TYPE_QUERY,
						Data:       selectResult,
						Message:    fmt.Sprintf("SELECT query executed successfully, %d rows returned", selectResult.RowCount),
					}
				}
				return true, nil
			},
		},
		// 76. UNION: information_schema metadata union, otherwise the legacy
		// unsupported-statement fallback.
		&structuredHandler{
			name: "union",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.Union)
				return ok
			},
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				stmt := ctx.Statement
				if selectResult, handled, err := e.executeInformationSchemaMetadataSelect(query, ctx.Session); handled {
					if err != nil {
						results <- &Result{
							Err:        newExecutorErrorf("execute-metadata-union", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute metadata UNION failed"),
							ResultType: common.RESULT_TYPE_QUERY,
							Message:    "metadata UNION query failed",
						}
						return true, nil
					}
					selectResult = normalizeInformationSchemaAggregate(query, selectResult)
					results <- &Result{
						ResultType: common.RESULT_TYPE_QUERY,
						Data:       selectResult,
						Message:    fmt.Sprintf("SELECT query executed successfully, %d rows returned", selectResult.RowCount),
					}
					return true, nil
				}
				results <- &Result{
					Err:        newExecutorErrorf("statement-dispatch", ExecutionErrorCodeValidation, databaseName, "", query, fmt.Errorf("unsupported statement type: %T", stmt), "unsupported statement type"),
					ResultType: common.RESULT_TYPE_QUERY,
					Message:    "Unsupported statement type",
				}
				return true, nil
			},
		},
		// 77. INSERT
		&structuredHandler{
			name: "insert",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.Insert)
				return ok
			},
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				stmt := ctx.Statement.(*sqlparser.Insert)
				if err := e.prepareTransactionalDML(ctx.Session); err != nil {
					ctx.observeStatementResult(&Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()})
					results <- &Result{
						Err:        err,
						ResultType: innodbcommon.RESULT_TYPE_ERROR,
						Message:    err.Error(),
					}
					return true, nil
				}
				dmlResult, err := e.executeInsertStatement(ctx, stmt, databaseName, ctx.Session)
				if err != nil {
					result := &Result{Err: newExecutorErrorf("execute-insert", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute INSERT failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "INSERT failed"}
					ctx.observeStatementResult(result)
					results <- &Result{
						Err:        result.Err,
						ResultType: common.RESULT_TYPE_QUERY,
						Message:    "INSERT failed",
					}
				} else {
					if ctx.Session != nil {
						ctx.Session.SetParamByName("row_count", int64(dmlResult.AffectedRows))
					}
					result := &Result{
						ResultType:   common.RESULT_TYPE_QUERY,
						Data:         dmlResult,
						AffectedRows: dmlResult.AffectedRows,
						LastInsertID: dmlResult.LastInsertId,
						Warnings:     dmlResult.Warnings,
						Message:      dmlResult.Message,
					}
					ctx.observeStatementResult(result)
					results <- result
				}
				return true, nil
			},
		},
		// 78. UPDATE
		&structuredHandler{
			name: "update",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.Update)
				return ok
			},
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				stmt := ctx.Statement.(*sqlparser.Update)
				if err := e.prepareTransactionalDML(ctx.Session); err != nil {
					ctx.observeStatementResult(&Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()})
					results <- &Result{
						Err:        err,
						ResultType: innodbcommon.RESULT_TYPE_ERROR,
						Message:    err.Error(),
					}
					return true, nil
				}
				dmlResult, err := e.executeUpdateStatement(ctx, stmt, databaseName, ctx.Session)
				if err != nil {
					result := &Result{Err: newExecutorErrorf("execute-update", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute UPDATE failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "UPDATE failed"}
					ctx.observeStatementResult(result)
					results <- &Result{
						Err:        result.Err,
						ResultType: common.RESULT_TYPE_QUERY,
						Message:    "UPDATE failed",
					}
				} else {
					if ctx.Session != nil {
						ctx.Session.SetParamByName("row_count", int64(dmlResult.AffectedRows))
					}
					result := &Result{
						ResultType:   common.RESULT_TYPE_QUERY,
						Data:         dmlResult,
						AffectedRows: dmlResult.AffectedRows,
						LastInsertID: dmlResult.LastInsertId,
						Warnings:     dmlResult.Warnings,
						Message:      dmlResult.Message,
					}
					ctx.observeStatementResult(result)
					results <- result
				}
				return true, nil
			},
		},
		// 79. DELETE
		&structuredHandler{
			name: "delete",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.Delete)
				return ok
			},
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				stmt := ctx.Statement.(*sqlparser.Delete)
				if err := e.prepareTransactionalDML(ctx.Session); err != nil {
					ctx.observeStatementResult(&Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()})
					results <- &Result{
						Err:        err,
						ResultType: innodbcommon.RESULT_TYPE_ERROR,
						Message:    err.Error(),
					}
					return true, nil
				}
				dmlResult, err := e.executeDeleteStatement(ctx, stmt, databaseName, ctx.Session)
				if err != nil {
					result := &Result{Err: newExecutorErrorf("execute-delete", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute DELETE failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "DELETE failed"}
					ctx.observeStatementResult(result)
					results <- &Result{
						Err:        result.Err,
						ResultType: common.RESULT_TYPE_QUERY,
						Message:    "DELETE failed",
					}
				} else {
					if ctx.Session != nil {
						ctx.Session.SetParamByName("row_count", int64(dmlResult.AffectedRows))
					}
					result := &Result{
						ResultType:   common.RESULT_TYPE_QUERY,
						Data:         dmlResult,
						AffectedRows: dmlResult.AffectedRows,
						LastInsertID: dmlResult.LastInsertId,
						Warnings:     dmlResult.Warnings,
						Message:      dmlResult.Message,
					}
					ctx.observeStatementResult(result)
					results <- result
				}
				return true, nil
			},
		},
		// 80. DDL
		&structuredHandler{
			name: "ddl",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.DDL)
				return ok
			},
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				e.executeDDL(ctx.Statement.(*sqlparser.DDL), ctx.Session, databaseName, results, query)
				return true, nil
			},
		},
		// 81. DBDDL
		&structuredHandler{
			name: "dbddl",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.DBDDL)
				return ok
			},
			execute: func(ctx *ExecutionContext, _ string, _ string, results chan *Result) (bool, error) {
				stmt := ctx.Statement.(*sqlparser.DBDDL)
				e.normalizeDBDDLOptions(stmt)
				e.executeDBDDL(stmt, ctx.Session, results)
				return true, nil
			},
		},
		// 82. SHOW
		&structuredHandler{
			name: "show",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.Show)
				return ok
			},
			execute: func(ctx *ExecutionContext, query string, _ string, _ chan *Result) (bool, error) {
				e.executeShowStatementWithQuery(ctx, ctx.Statement.(*sqlparser.Show), ctx.Session, query)
				return true, nil
			},
		},
		// 83. EXPLAIN
		&structuredHandler{
			name: "explain",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.ExplainStatement)
				return ok
			},
			execute: func(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
				e.executeExplainQuery(ctx, query, databaseName)
				return true, nil
			},
		},
		// 84. SET
		&structuredHandler{
			name: "set",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.Set)
				return ok
			},
			execute: func(ctx *ExecutionContext, _ string, _ string, _ chan *Result) (bool, error) {
				e.executeSetStatement(ctx, ctx.Statement.(*sqlparser.Set), ctx.Session)
				return true, nil
			},
		},
		// 85. USE
		&structuredHandler{
			name: "use",
			canHandle: func(ctx *ExecutionContext, _ string) bool {
				_, ok := ctx.Statement.(*sqlparser.Use)
				return ok
			},
			execute: func(ctx *ExecutionContext, _ string, _ string, results chan *Result) (bool, error) {
				stmt := ctx.Statement.(*sqlparser.Use)
				dbName := stmt.DBName.String()
				logger.Debugf(" 处理USE语句: %s", dbName)

				if ctx.Session != nil {
					ctx.Session.SetParamByName("database", dbName)
					logger.Debugf(" 会话数据库上下文已设置为: %s", dbName)
				}

				results <- &Result{
					ResultType: common.RESULT_TYPE_QUERY,
					Message:    fmt.Sprintf("Database changed to '%s'", dbName),
				}
				return true, nil
			},
		},
		// 86. Unsupported statement type (final fallback).
		&structuredHandler{
			name: "unsupported",
			execute: func(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
				results <- &Result{
					Err:        newExecutorErrorf("statement-dispatch", ExecutionErrorCodeValidation, databaseName, "", query, fmt.Errorf("unsupported statement type: %T", ctx.Statement), "unsupported statement type"),
					ResultType: common.RESULT_TYPE_QUERY,
					Message:    "Unsupported statement type",
				}
				return true, nil
			},
		},
	}
}
