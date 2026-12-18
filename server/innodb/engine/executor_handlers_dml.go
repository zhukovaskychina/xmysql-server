package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"os"
	"path/filepath"
	"strings"
)

// rejectReadOnlyDML enforces the session transaction read-only flags at the
// SQL execution boundary. Replication applies statements through the same
// executor, so those statements explicitly bypass the client-facing guard and
// retain the replica's own write policy.
func rejectReadOnlyDML(session server.MySQLServerSession, statementType string) error {
	return rejectReadOnlyDMLForQuery(session, statementType, "", "")
}

func rejectReadOnlyDMLForQuery(session server.MySQLServerSession, statementType, query, databaseName string) error {
	if session == nil || sessionBoolParam(session, "replication_replay") {
		return nil
	}
	if isTemporaryTableDML(session, query, databaseName) {
		return nil
	}
	xaState := strings.ToUpper(strings.TrimSpace(fmt.Sprint(session.GetParamByName("xa_state"))))
	if xaState != "" && xaState != "<NIL>" && xaState != "ACTIVE" {
		return fmt.Errorf("XAER_PROTO: cannot execute %s statement while an XA transaction is %s", strings.ToUpper(strings.TrimSpace(statementType)), xaState)
	}
	readOnly := false
	if sessionBoolParam(session, "in_transaction") {
		readOnly = sessionBoolParam(session, "tx_read_only") || sessionBoolParam(session, "transaction_read_only")
	} else {
		if pending := session.GetParamByName("next_transaction_read_only"); pending != nil {
			readOnly = sessionBoolValue(pending)
		}
	}
	if !readOnly {
		return nil
	}
	return fmt.Errorf("Cannot execute %s statement in a READ ONLY transaction", strings.ToUpper(strings.TrimSpace(statementType)))
}

func isTemporaryTableDML(session server.MySQLServerSession, query, databaseName string) bool {
	if session == nil {
		return false
	}
	parsed, err := sqlparser.ParseForExecution(query)
	var ast sqlparser.SQLNode
	if err == nil && parsed != nil {
		ast = parsed.AST
	} else if legacy, parseErr := sqlparser.Parse(strings.TrimSpace(strings.TrimSuffix(query, ";"))); parseErr == nil {
		ast = legacy
	} else {
		return false
	}
	var target sqlparser.TableName
	switch statement := ast.(type) {
	case *sqlparser.Insert:
		target = statement.Table
	case *sqlparser.Update:
		if len(statement.TableExprs) == 0 {
			return false
		}
		aliased, ok := statement.TableExprs[0].(*sqlparser.AliasedTableExpr)
		if !ok {
			return false
		}
		target, ok = aliased.Expr.(sqlparser.TableName)
		if !ok {
			return false
		}
	case *sqlparser.Delete:
		if len(statement.TableExprs) == 0 {
			return false
		}
		aliased, ok := statement.TableExprs[0].(*sqlparser.AliasedTableExpr)
		if !ok {
			return false
		}
		target, ok = aliased.Expr.(sqlparser.TableName)
		if !ok {
			return false
		}
	default:
		return false
	}
	rawTarget := target.Name.String()
	if target.Qualifier.String() != "" {
		rawTarget = target.Qualifier.String() + "." + rawTarget
	}
	targetDB, targetTable := compatibilityQualifiedTable(rawTarget, databaseName)
	if targetDB == "" || targetTable == "" {
		return false
	}
	if _, temporary := temporaryPhysicalTableName(session, targetDB, targetTable); temporary {
		return true
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(targetTable)), "__xmysql_tmp_") {
		_, temporary := temporaryMetadataTableName(session, targetDB, targetTable)
		return temporary
	}
	return false
}

// executeInsertStatement 执行 INSERT 语句
func (e *XMySQLExecutor) executeInsertStatement(ctx *ExecutionContext, stmt *sqlparser.Insert, databaseName string, session server.MySQLServerSession) (*DMLResult, error) {
	if err := rejectReadOnlyDMLForQuery(session, "INSERT", sqlparser.String(stmt), databaseName); err != nil {
		return nil, err
	}
	// 类型断言获取具体的管理器类型
	var optimizerManager *manager.OptimizerManager
	var bufferPoolManager *manager.OptimizedBufferPoolManager
	var btreeManager basic.BPlusTreeManager
	var tableManager *manager.TableManager

	if e.optimizerManager != nil {
		if om, ok := e.optimizerManager.(*manager.OptimizerManager); ok {
			optimizerManager = om
		}
	}
	if e.bufferPoolManager != nil {
		if bpm, ok := e.bufferPoolManager.(*manager.OptimizedBufferPoolManager); ok {
			bufferPoolManager = bpm
		}
	}
	if e.btreeManager != nil {
		if btm, ok := e.btreeManager.(basic.BPlusTreeManager); ok {
			btreeManager = btm
		}
	}
	if e.tableManager != nil {
		if tm, ok := e.tableManager.(*manager.TableManager); ok {
			tableManager = tm
		}
	}

	// 使用实际的存储管理器字段
	indexManager := e.indexManager
	storageManager := e.storageManager
	tableStorageManager := e.tableStorageManager
	txManager, err := e.getTransactionManager()
	if err != nil {
		return nil, err
	}

	// 根据配置选择DML执行器类型
	useStorageIntegrated := true // 可以从配置中读取
	targetSchema := e.resolveDmlSchema(ctx, databaseName, strings.TrimSpace(stmt.Table.Qualifier.String()))
	ctxSchema := ""
	if ctx != nil {
		ctxSchema = ctx.DatabaseName
	}
	tableName := strings.TrimSpace(stmt.Table.Name.String())
	rawSchema := strings.TrimSpace(stmt.Table.Qualifier.String())
	logger.Debugf("INSERT schema resolve: databaseName=%q ctx.DatabaseName=%q stmt.Table.Qualifier=%q table=%q => targetSchema=%q",
		databaseName, ctxSchema, rawSchema, tableName, targetSchema)
	if err := e.checkTableOrColumnPrivileges(ctx, targetSchema, tableName, "INSERT", insertPrivilegeColumns(e, targetSchema, tableName, stmt)); err != nil {
		return nil, err
	}
	if strings.EqualFold(stmt.Action, sqlparser.ReplaceStr) {
		if err := e.checkTablePrivilege(ctx, targetSchema, tableName, "DELETE"); err != nil {
			return nil, err
		}
	} else if len(stmt.OnDup) > 0 {
		if err := e.checkTableOrColumnPrivileges(ctx, targetSchema, tableName, "UPDATE", updatePrivilegeColumns(sqlparser.UpdateExprs(stmt.OnDup))); err != nil {
			return nil, err
		}
	}

	if useStorageIntegrated && (indexManager == nil || storageManager == nil || tableStorageManager == nil) {
		return nil, e.missingStorageIntegratedDMLManagersError("execute-insert", targetSchema, tableName, indexManager, storageManager, tableStorageManager)
	}

	logger.Debugf("🚀 Using storage-integrated DML executor for INSERT")
	storageIntegratedExecutor := NewStorageIntegratedDMLExecutor(
		optimizerManager,
		bufferPoolManager,
		btreeManager,
		tableManager,
		txManager,
		indexManager,
		storageManager,
		tableStorageManager,
	)
	storageIntegratedExecutor.SetDataDir(e.getDataDir())
	storageIntegratedExecutor.owner = e
	storageIntegratedExecutor.SetVectorIndexManager(e.vectorIndexManager)
	storageIntegratedExecutor.SetClientFoundRows(sessionFoundRowsEnabled(session))
	storageIntegratedExecutor.SetForeignKeyChecks(sessionForeignKeyChecksEnabled(session))
	storageIntegratedExecutor.SetCheckConstraintChecks(sessionCheckConstraintChecksEnabled(session))
	storageIntegratedExecutor.SetUniqueChecks(sessionUniqueChecksEnabled(session))
	storageIntegratedExecutor.SetSQLMode(sessionSQLMode(session))
	storageIntegratedExecutor.SetSelectExecutor(func(selectCtx context.Context, selectStmt *sqlparser.Select, schema string) (*SelectResult, error) {
		if selectStmt == nil {
			return nil, fmt.Errorf("INSERT SELECT来源查询为空")
		}
		queryText := sqlparser.String(selectStmt)
		if selectHasDerivedSource(selectStmt) {
			return e.executeDerivedJoinSelect(&ExecutionContext{
				Context:      selectCtx,
				Session:      session,
				DatabaseName: schema,
				RawQuery:     queryText,
			}, selectStmt, schema)
		}
		return e.executeSelectStatement(&ExecutionContext{
			Context:      selectCtx,
			Session:      session,
			DatabaseName: schema,
			RawQuery:     queryText,
		}, selectStmt, schema)
	})
	storageIntegratedExecutor.SetUnionExecutor(func(selectCtx context.Context, unionStmt *sqlparser.Union, schema string) (*SelectResult, error) {
		if unionStmt == nil {
			return nil, fmt.Errorf("INSERT SELECT UNION来源查询为空")
		}
		queryText := sqlparser.String(unionStmt)
		if branches, operators, ok := splitSetOperationQuery(queryText); ok && hasNonUnionSetOperator(operators) {
			return e.executeMixedSetOperationQuery(&ExecutionContext{Context: selectCtx, Session: session, DatabaseName: schema, RawQuery: queryText}, branches, operators, schema)
		}
		if branches, unionAll, ok := splitUnionQuery(queryText); ok {
			return e.executeUnionQuery(&ExecutionContext{Context: selectCtx, Session: session, DatabaseName: schema, RawQuery: queryText}, branches, unionAll, schema)
		}
		return nil, fmt.Errorf("INSERT SELECT UNION来源无法解析")
	})
	storageIntegratedExecutor.SetTransactionChangeRecorder(func(changes []transactionDMLChange) {
		e.recordTransactionDMLChanges(session, changes)
	})
	storageIntegratedExecutor.SetBeforeTriggerObserver(func(schema, tableName, triggerName string, timerWait int64, triggerErr error) {
		e.recordPerformanceSchemaProgramExecution("TRIGGER", schema, triggerName, timerWait, 1, timerWait, timerWait, timerWait,
			boolToInt64(triggerErr != nil), 0, 0, 0, 0,
		)
	})
	storageIntegratedExecutor.SetAfterTriggerExecutor(func(schema, statement, sourceTable, triggerName string) error {
		return e.executeAfterTriggerStatement(ctx, session, schema, statement, sourceTable, triggerName)
	})
	storageIntegratedExecutor.SetAfterTriggerAtomicBegin(func(string, string, string) (func(bool), error) {
		return e.beginAfterTriggerAtomicJournal(session)
	})
	storageIntegratedExecutor.SetTriggerMetadataLockAcquirer(func(lockCtx context.Context, schema, table string) (func(), error) {
		return e.acquireTriggerExecutionLocks(lockCtx, session, schema, table)
	})

	autocommitBoundary := e.beginAutocommitDMLBoundary(session)
	result, err := storageIntegratedExecutor.ExecuteInsert(transactionContextForSession(ctx.Context, session), stmt, targetSchema)
	if err != nil {
		if autocommitBoundary {
			_ = e.finishAutocommitDMLBoundary(session, false)
		}
		e.finishAfterTriggerAtomicJournal(ctx, session, false)
		return nil, newExecutorErrorf(
			"execute-insert",
			ExecutionErrorCodeUnknown,
			targetSchema,
			tableName,
			"",
			err,
			"execute storage-integrated INSERT failed",
		)
	}
	e.finishAfterTriggerAtomicJournal(ctx, session, true)
	if autocommitBoundary {
		if err := e.finishAutocommitDMLBoundary(session, true); err != nil {
			return nil, err
		}
	}
	if session != nil && result.LastInsertId > 0 {
		session.SetParamByName("last_insert_id", result.LastInsertId)
	}
	setSessionWarnings(ctx, result.Warnings)
	e.invalidateTableStatistics(targetSchema, tableName)
	if session == nil || autocommitBoundary {
		if err := e.refreshFullTextIndexStateForTable(targetSchema, tableName); err != nil {
			logger.Warnf("refresh FULLTEXT index state after INSERT for %s.%s failed: %v", targetSchema, tableName, err)
		}
	} else {
		e.queueFullTextIndexRefresh(session, targetSchema, tableName)
	}

	return result, nil
}

// executeUpdateStatement 执行 UPDATE 语句
func (e *XMySQLExecutor) executeUpdateStatement(ctx *ExecutionContext, stmt *sqlparser.Update, databaseName string, session server.MySQLServerSession) (*DMLResult, error) {
	if err := rejectReadOnlyDMLForQuery(session, "UPDATE", sqlparser.String(stmt), databaseName); err != nil {
		return nil, err
	}
	// 类型断言获取具体的管理器类型
	var optimizerManager *manager.OptimizerManager
	var bufferPoolManager *manager.OptimizedBufferPoolManager
	var btreeManager basic.BPlusTreeManager
	var tableManager *manager.TableManager
	var indexManager *manager.IndexManager
	var storageManager *manager.StorageManager
	var tableStorageManager *manager.TableStorageManager

	if e.optimizerManager != nil {
		if om, ok := e.optimizerManager.(*manager.OptimizerManager); ok {
			optimizerManager = om
		}
	}
	if e.bufferPoolManager != nil {
		if bpm, ok := e.bufferPoolManager.(*manager.OptimizedBufferPoolManager); ok {
			bufferPoolManager = bpm
		}
	}
	if e.btreeManager != nil {
		if btm, ok := e.btreeManager.(basic.BPlusTreeManager); ok {
			btreeManager = btm
		}
	}
	if e.tableManager != nil {
		if tm, ok := e.tableManager.(*manager.TableManager); ok {
			tableManager = tm
		}
	}
	indexManager = e.indexManager
	storageManager = e.storageManager
	tableStorageManager = e.tableStorageManager
	txManager, err := e.getTransactionManager()
	if err != nil {
		return nil, err
	}

	// 根据配置选择DML执行器类型
	useStorageIntegrated := true // 可以从配置中读取
	targetSchema := ""
	if joinedDMLHasJoin(stmt.TableExprs) {
		return e.executeJoinedUpdateCompatibility(ctx, stmt, e.resolveDmlSchema(ctx, databaseName, ""), session)
	}
	if len(stmt.TableExprs) > 0 {
		tableSchema, err := e.resolveTableExprSchema(stmt.TableExprs[0])
		if err != nil {
			return nil, err
		}
		targetSchema = tableSchema
	}
	targetSchema = e.resolveDmlSchema(ctx, databaseName, targetSchema)
	tableName := tableNameFromExpr(stmt.TableExprs[0])
	if err := e.checkTableOrColumnPrivileges(ctx, targetSchema, tableName, "UPDATE", updatePrivilegeColumns(stmt.Exprs)); err != nil {
		return nil, err
	}
	if err := e.checkUpdateReadColumnPrivileges(ctx, stmt, targetSchema, tableName); err != nil {
		return nil, err
	}

	if useStorageIntegrated && (indexManager == nil || storageManager == nil || tableStorageManager == nil) {
		return nil, e.missingStorageIntegratedDMLManagersError("execute-update", targetSchema, "", indexManager, storageManager, tableStorageManager)
	}

	storageIntegratedExecutor := NewStorageIntegratedDMLExecutor(
		optimizerManager,
		bufferPoolManager,
		btreeManager,
		tableManager,
		txManager,
		indexManager,
		storageManager,
		tableStorageManager,
	)
	storageIntegratedExecutor.SetDataDir(e.getDataDir())
	storageIntegratedExecutor.owner = e
	storageIntegratedExecutor.SetVectorIndexManager(e.vectorIndexManager)
	storageIntegratedExecutor.SetClientFoundRows(sessionFoundRowsEnabled(session))
	storageIntegratedExecutor.SetForeignKeyChecks(sessionForeignKeyChecksEnabled(session))
	storageIntegratedExecutor.SetCheckConstraintChecks(sessionCheckConstraintChecksEnabled(session))
	storageIntegratedExecutor.SetUniqueChecks(sessionUniqueChecksEnabled(session))
	storageIntegratedExecutor.SetSQLMode(sessionSQLMode(session))
	storageIntegratedExecutor.SetTransactionChangeRecorder(func(changes []transactionDMLChange) {
		e.recordTransactionDMLChanges(session, changes)
	})
	storageIntegratedExecutor.SetBeforeTriggerObserver(func(schema, tableName, triggerName string, timerWait int64, triggerErr error) {
		e.recordPerformanceSchemaProgramExecution("TRIGGER", schema, triggerName, timerWait, 1, timerWait, timerWait, timerWait,
			boolToInt64(triggerErr != nil), 0, 0, 0, 0,
		)
	})
	storageIntegratedExecutor.SetAfterTriggerExecutor(func(schema, statement, sourceTable, triggerName string) error {
		return e.executeAfterTriggerStatement(ctx, session, schema, statement, sourceTable, triggerName)
	})
	storageIntegratedExecutor.SetAfterTriggerAtomicBegin(func(string, string, string) (func(bool), error) {
		return e.beginAfterTriggerAtomicJournal(session)
	})
	storageIntegratedExecutor.SetTriggerMetadataLockAcquirer(func(lockCtx context.Context, schema, table string) (func(), error) {
		return e.acquireTriggerExecutionLocks(lockCtx, session, schema, table)
	})

	autocommitBoundary := e.beginAutocommitDMLBoundary(session)
	result, err := storageIntegratedExecutor.ExecuteUpdate(transactionContextForSession(ctx.Context, session), stmt, targetSchema)
	if err != nil {
		if autocommitBoundary {
			_ = e.finishAutocommitDMLBoundary(session, false)
		}
		e.finishAfterTriggerAtomicJournal(ctx, session, false)
		return nil, newExecutorErrorf(
			"execute-update",
			ExecutionErrorCodeUnknown,
			targetSchema,
			"",
			"",
			err,
			"execute storage-integrated UPDATE failed",
		)
	}
	e.finishAfterTriggerAtomicJournal(ctx, session, true)
	if autocommitBoundary {
		if err := e.finishAutocommitDMLBoundary(session, true); err != nil {
			return nil, err
		}
	}
	setSessionWarnings(ctx, result.Warnings)
	e.invalidateTableStatistics(targetSchema, tableName)
	if session == nil || autocommitBoundary {
		if err := e.refreshFullTextIndexStateForTable(targetSchema, tableName); err != nil {
			logger.Warnf("refresh FULLTEXT index state after UPDATE for %s.%s failed: %v", targetSchema, tableName, err)
		}
	} else {
		e.queueFullTextIndexRefresh(session, targetSchema, tableName)
	}

	return result, nil
}

// executeDeleteStatement 执行 DELETE 语句
func (e *XMySQLExecutor) executeDeleteStatement(ctx *ExecutionContext, stmt *sqlparser.Delete, databaseName string, session server.MySQLServerSession) (*DMLResult, error) {
	if err := rejectReadOnlyDMLForQuery(session, "DELETE", sqlparser.String(stmt), databaseName); err != nil {
		return nil, err
	}
	// 类型断言获取具体的管理器类型
	var optimizerManager *manager.OptimizerManager
	var bufferPoolManager *manager.OptimizedBufferPoolManager
	var btreeManager basic.BPlusTreeManager
	var tableManager *manager.TableManager
	var indexManager *manager.IndexManager
	var storageManager *manager.StorageManager
	var tableStorageManager *manager.TableStorageManager

	if e.optimizerManager != nil {
		if om, ok := e.optimizerManager.(*manager.OptimizerManager); ok {
			optimizerManager = om
		}
	}
	if e.bufferPoolManager != nil {
		if bpm, ok := e.bufferPoolManager.(*manager.OptimizedBufferPoolManager); ok {
			bufferPoolManager = bpm
		}
	}
	if e.btreeManager != nil {
		if btm, ok := e.btreeManager.(basic.BPlusTreeManager); ok {
			btreeManager = btm
		}
	}
	if e.tableManager != nil {
		if tm, ok := e.tableManager.(*manager.TableManager); ok {
			tableManager = tm
		}
	}
	indexManager = e.indexManager
	storageManager = e.storageManager
	tableStorageManager = e.tableStorageManager
	txManager, err := e.getTransactionManager()
	if err != nil {
		return nil, err
	}

	// 根据配置选择DML执行器类型
	useStorageIntegrated := true // 可以从配置中读取
	targetSchema := ""
	if joinedDMLHasJoin(stmt.TableExprs) {
		return e.executeJoinedDeleteCompatibility(ctx, stmt, e.resolveDmlSchema(ctx, databaseName, ""), session)
	}
	if len(stmt.TableExprs) > 0 {
		tableSchema, err := e.resolveTableExprSchema(stmt.TableExprs[0])
		if err != nil {
			return nil, err
		}
		targetSchema = tableSchema
	}
	targetSchema = e.resolveDmlSchema(ctx, databaseName, targetSchema)
	tableName := tableNameFromExpr(stmt.TableExprs[0])
	if err := e.checkTablePrivilege(ctx, targetSchema, tableName, "DELETE"); err != nil {
		return nil, err
	}

	if useStorageIntegrated && (indexManager == nil || storageManager == nil || tableStorageManager == nil) {
		return nil, e.missingStorageIntegratedDMLManagersError("execute-delete", targetSchema, "", indexManager, storageManager, tableStorageManager)
	}

	storageIntegratedExecutor := NewStorageIntegratedDMLExecutor(
		optimizerManager,
		bufferPoolManager,
		btreeManager,
		tableManager,
		txManager,
		indexManager,
		storageManager,
		tableStorageManager,
	)
	storageIntegratedExecutor.SetDataDir(e.getDataDir())
	storageIntegratedExecutor.owner = e
	storageIntegratedExecutor.SetVectorIndexManager(e.vectorIndexManager)
	storageIntegratedExecutor.SetClientFoundRows(sessionFoundRowsEnabled(session))
	storageIntegratedExecutor.SetForeignKeyChecks(sessionForeignKeyChecksEnabled(session))
	storageIntegratedExecutor.SetCheckConstraintChecks(sessionCheckConstraintChecksEnabled(session))
	storageIntegratedExecutor.SetUniqueChecks(sessionUniqueChecksEnabled(session))
	storageIntegratedExecutor.SetSQLMode(sessionSQLMode(session))
	storageIntegratedExecutor.SetTransactionChangeRecorder(func(changes []transactionDMLChange) {
		e.recordTransactionDMLChanges(session, changes)
	})
	storageIntegratedExecutor.SetBeforeTriggerObserver(func(schema, tableName, triggerName string, timerWait int64, triggerErr error) {
		e.recordPerformanceSchemaProgramExecution("TRIGGER", schema, triggerName, timerWait, 1, timerWait, timerWait, timerWait,
			boolToInt64(triggerErr != nil), 0, 0, 0, 0,
		)
	})
	storageIntegratedExecutor.SetAfterTriggerExecutor(func(schema, statement, sourceTable, triggerName string) error {
		return e.executeAfterTriggerStatement(ctx, session, schema, statement, sourceTable, triggerName)
	})
	storageIntegratedExecutor.SetAfterTriggerAtomicBegin(func(string, string, string) (func(bool), error) {
		return e.beginAfterTriggerAtomicJournal(session)
	})
	storageIntegratedExecutor.SetTriggerMetadataLockAcquirer(func(lockCtx context.Context, schema, table string) (func(), error) {
		return e.acquireTriggerExecutionLocks(lockCtx, session, schema, table)
	})

	autocommitBoundary := e.beginAutocommitDMLBoundary(session)
	result, err := storageIntegratedExecutor.ExecuteDelete(transactionContextForSession(ctx.Context, session), stmt, targetSchema)
	if err != nil {
		if autocommitBoundary {
			_ = e.finishAutocommitDMLBoundary(session, false)
		}
		e.finishAfterTriggerAtomicJournal(ctx, session, false)
		return nil, newExecutorErrorf(
			"execute-delete",
			ExecutionErrorCodeUnknown,
			targetSchema,
			"",
			"",
			err,
			"execute storage-integrated DELETE failed",
		)
	}
	e.finishAfterTriggerAtomicJournal(ctx, session, true)
	if autocommitBoundary {
		if err := e.finishAutocommitDMLBoundary(session, true); err != nil {
			return nil, err
		}
	}
	setSessionWarnings(ctx, result.Warnings)
	e.invalidateTableStatistics(targetSchema, tableName)
	if session == nil || autocommitBoundary {
		if err := e.refreshFullTextIndexStateForTable(targetSchema, tableName); err != nil {
			logger.Warnf("refresh FULLTEXT index state after DELETE for %s.%s failed: %v", targetSchema, tableName, err)
		}
	} else {
		e.queueFullTextIndexRefresh(session, targetSchema, tableName)
	}

	return result, nil
}

func (e *XMySQLExecutor) invalidateTableStatistics(schemaName, tableName string) {
	if e == nil || strings.TrimSpace(schemaName) == "" || strings.TrimSpace(tableName) == "" {
		return
	}
	statsPath := tableStatisticsSidecarPath(e.getDataDir(), schemaName, tableName)
	if err := e.metadataFileSystem().Remove(statsPath); err != nil && !os.IsNotExist(err) {
		logger.Warnf("remove invalidated table statistics sidecar for %s.%s failed: %v", schemaName, tableName, err)
	}
	invalidatedThroughTableManager := false
	if invalidator, ok := e.tableManager.(interface {
		InvalidateTableStats(context.Context, string, string) error
	}); ok {
		invalidatedThroughTableManager = true
		if err := invalidator.InvalidateTableStats(context.Background(), schemaName, tableName); err != nil {
			logger.Warnf("invalidate table-manager statistics for %s.%s failed: %v", schemaName, tableName, err)
		}
	}
	if !invalidatedThroughTableManager {
		if invalidator, ok := e.infosSchemaManager.(interface {
			InvalidateTableStats(context.Context, string, string) error
		}); ok {
			if err := invalidator.InvalidateTableStats(context.Background(), schemaName, tableName); err != nil {
				logger.Warnf("invalidate table statistics for %s.%s failed: %v", schemaName, tableName, err)
			}
		}
	}
	path := filepath.Join(e.getDataDir(), schemaName, tableName+".frm")
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return
	}
	var metadataMap map[string]interface{}
	if err := json.Unmarshal(raw, &metadataMap); err != nil {
		logger.Warnf("parse table statistics metadata for %s.%s failed: %v", schemaName, tableName, err)
		return
	}
	if _, exists := metadataMap["stats"]; !exists {
		return
	}
	delete(metadataMap, "stats")
	updated, err := json.MarshalIndent(metadataMap, "", "  ")
	if err != nil {
		logger.Warnf("marshal invalidated table metadata for %s.%s failed: %v", schemaName, tableName, err)
		return
	}
	if err := e.metadataRepo().WriteFileAtomic(path, updated); err != nil {
		logger.Warnf("persist invalidated table metadata for %s.%s failed: %v", schemaName, tableName, err)
	}
}

// buildWhereConditions 构建 WHERE 条件表达式（占位）
func (e *XMySQLExecutor) buildWhereConditions(where *sqlparser.Where) {}

// resolveDmlSchema 按优先级解析DML执行 schemaName: SQL 显式限定符 > 执行上下文 > 传入参数
func (e *XMySQLExecutor) resolveDmlSchema(ctx *ExecutionContext, fallbackSchema string, explicitSchema string) string {
	explicitSchema = strings.TrimSpace(explicitSchema)
	if explicitSchema != "" {
		return explicitSchema
	}

	if ctx != nil {
		ctxSchema := strings.TrimSpace(ctx.DatabaseName)
		if ctxSchema != "" {
			return ctxSchema
		}
	}

	return strings.TrimSpace(fallbackSchema)
}

// resolveTableExprSchema 从表表达式提取 schema 限定符（仅返回 qualifier，不做表名解析）
func (e *XMySQLExecutor) resolveTableExprSchema(tableExpr sqlparser.TableExpr) (string, error) {
	switch expr := tableExpr.(type) {
	case *sqlparser.AliasedTableExpr:
		switch tableName := expr.Expr.(type) {
		case sqlparser.TableName:
			return strings.TrimSpace(tableName.Qualifier.String()), nil
		default:
			return "", fmt.Errorf("不支持的表表达式类型: %T", expr.Expr)
		}
	default:
		return "", fmt.Errorf("不支持的FROM表达式类型: %T", tableExpr)
	}
}

func tableNameFromExpr(tableExpr sqlparser.TableExpr) string {
	switch expr := tableExpr.(type) {
	case *sqlparser.AliasedTableExpr:
		if tableName, ok := expr.Expr.(sqlparser.TableName); ok {
			return strings.TrimSpace(tableName.Name.String())
		}
	}
	return ""
}
