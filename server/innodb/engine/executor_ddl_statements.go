package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type renameTablePair struct {
	sourceDB       string
	sourceTable    string
	destinationDB  string
	destinationTbl string
}

type dropTableTarget struct {
	databaseName string
	tableName    string
}

// parseDropTableTargets handles the multi-target DROP TABLE form that the
// legacy parser does not represent in its DDL AST. Single-target statements
// deliberately fall through to executeDropTableStatement so their existing
// result and temporary-table behavior remains unchanged.
func parseDropTableTargets(query, currentDB string) ([]dropTableTarget, bool, bool, error) {
	trimmed := strings.TrimSpace(query)
	trimmed = strings.TrimSuffix(trimmed, ";")
	if parsed, err := sqlparser.ParseForExecution(trimmed); err == nil {
		if statement, ok := parsed.AST.(*sqlparser.TableDDLStatement); ok && strings.EqualFold(statement.Action, "drop") && len(statement.Targets) > 1 {
			targets := make([]dropTableTarget, 0, len(statement.Targets))
			seen := make(map[string]struct{})
			for _, target := range statement.Targets {
				databaseName, tableName := target.Qualifier.String(), target.Name.String()
				if databaseName == "" {
					databaseName = currentDB
				}
				if databaseName == "" || tableName == "" {
					return nil, true, true, fmt.Errorf("no database selected")
				}
				key := strings.ToLower(databaseName + "." + tableName)
				if _, exists := seen[key]; exists {
					return nil, true, true, fmt.Errorf("DROP TABLE target appears more than once: %s", key)
				}
				seen[key] = struct{}{}
				targets = append(targets, dropTableTarget{databaseName: databaseName, tableName: tableName})
			}
			return targets, statement.IfExists, true, nil
		}
	}
	return nil, false, false, nil
}

func parseDropViewTargets(query, currentDB string) ([]dropTableTarget, bool, bool, error) {
	trimmed := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	if parsed, err := sqlparser.ParseForExecution(trimmed); err == nil {
		if statement, ok := parsed.AST.(*sqlparser.ViewStatement); ok && strings.EqualFold(statement.Kind, "drop") && len(statement.Targets) > 0 {
			targets := make([]dropTableTarget, 0, len(statement.Targets))
			seen := make(map[string]struct{})
			for _, target := range statement.Targets {
				databaseName, tableName := target.Qualifier.String(), target.Name.String()
				if databaseName == "" {
					databaseName = currentDB
				}
				if databaseName == "" || tableName == "" {
					return nil, false, true, fmt.Errorf("DROP VIEW requires valid view names")
				}
				key := strings.ToLower(databaseName + "." + tableName)
				if _, exists := seen[key]; exists {
					return nil, false, true, fmt.Errorf("DROP VIEW target appears more than once: %s", key)
				}
				seen[key] = struct{}{}
				targets = append(targets, dropTableTarget{databaseName: databaseName, tableName: tableName})
			}
			return targets, statement.IfExists, true, nil
		}
	}
	return nil, false, false, nil
}

// executeRawDropTableCompatibility performs statement-wide validation before
// deleting any target. This gives multi-table DROP the important MySQL
// behavior that a missing target or dependency does not leave earlier targets
// already removed. A storage failure after validation is still surfaced; the
// underlying drop implementation is not transactional across independent
// tables.
func (e *XMySQLExecutor) executeRawDropTableCompatibility(ctx *ExecutionContext, query, currentDB string, mysqlSession server.MySQLServerSession) (bool, int, error) {
	targets, ifExists, matched, err := parseDropTableTargets(query, currentDB)
	if !matched {
		return false, 0, nil
	}
	if err != nil {
		return true, 0, err
	}
	for _, target := range targets {
		if err := e.checkTablePrivilege(ctx, target.databaseName, target.tableName, "DROP"); err != nil {
			return true, 0, err
		}
	}
	present := make([]dropTableTarget, 0, len(targets))
	for _, target := range targets {
		if err := e.validateDatabaseExists(target.databaseName); err != nil {
			return true, 0, err
		}
		exists, err := e.checkTableExists(target.databaseName, target.tableName)
		if err != nil {
			return true, 0, err
		}
		if !exists {
			if ifExists {
				continue
			}
			return true, 0, fmt.Errorf("table '%s' does not exist", target.tableName)
		}
		present = append(present, target)
	}
	for _, target := range present {
		if sessionForeignKeyChecksEnabled(mysqlSession) {
			if err := e.validateForeignKeyDependenciesBeforeTableDrop(target.databaseName, target.tableName); err != nil {
				return true, 0, err
			}
		}
		if dependency := e.findStoredObjectTableDependency(target.databaseName, target.tableName); dependency != "" {
			return true, 0, fmt.Errorf("cannot drop table '%s.%s': it is referenced by %s", target.databaseName, target.tableName, dependency)
		}
	}
	if sessionBoolParam(mysqlSession, "in_transaction") || sessionHasTransactionTableLocks(mysqlSession) {
		if err := e.commitAutocommitTransaction(mysqlSession); err != nil {
			return true, 0, err
		}
	}
	lockTargets := append([]dropTableTarget(nil), present...)
	sort.SliceStable(lockTargets, func(i, j int) bool {
		left := strings.ToLower(lockTargets[i].databaseName + "." + lockTargets[i].tableName)
		right := strings.ToLower(lockTargets[j].databaseName + "." + lockTargets[j].tableName)
		return left < right
	})
	releases := make([]func(), 0, len(lockTargets))
	for _, target := range lockTargets {
		tableKey := strings.ToLower(target.databaseName + "." + target.tableName)
		if sessionHoldsTableLock(mysqlSession, tableKey) {
			continue
		}
		release, lockErr := e.acquireDDLWriteLock(ctx, tableKey, false)
		if lockErr != nil {
			for i := len(releases) - 1; i >= 0; i-- {
				releases[i]()
			}
			return true, 0, tableLockWaitError(lockErr)
		}
		releases = append(releases, release)
	}
	defer func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}()
	for _, target := range present {
		if err := e.dropTableImpl(target.databaseName, target.tableName); err != nil {
			return true, 0, err
		}
	}
	return true, len(present), nil
}

func parseRenameTablePairs(query, currentDB string) ([]renameTablePair, bool, error) {
	trimmed := strings.TrimSpace(query)
	family, classifyErr := sqlparser.ClassifyStatement(trimmed)
	if classifyErr != nil || family != sqlparser.StatementFamilyDDL {
		return nil, false, nil
	}
	parsed, err := sqlparser.ParseForExecution(trimmed)
	if err != nil {
		return nil, true, err
	}
	statement, ok := parsed.AST.(*sqlparser.TableDDLStatement)
	if !ok || !strings.EqualFold(statement.Action, "rename") {
		return nil, false, nil
	}
	if len(statement.Targets) == 0 || len(statement.Targets) != len(statement.RenameTo) {
		return nil, true, fmt.Errorf("RENAME TABLE requires matching source and destination targets")
	}
	pairs := make([]renameTablePair, 0, len(statement.Targets))
	seenSources := make(map[string]struct{}, len(statement.Targets))
	seenTargets := make(map[string]struct{}, len(statement.Targets))
	for index, source := range statement.Targets {
		destination := statement.RenameTo[index]
		sourceDB, destinationDB := source.Qualifier.String(), destination.Qualifier.String()
		if sourceDB == "" {
			sourceDB = currentDB
		}
		if destinationDB == "" {
			destinationDB = currentDB
		}
		pair := renameTablePair{sourceDB: sourceDB, sourceTable: source.Name.String(), destinationDB: destinationDB, destinationTbl: destination.Name.String()}
		sourceKey := strings.ToLower(sourceDB + "." + source.Name.String())
		targetKey := strings.ToLower(destinationDB + "." + destination.Name.String())
		if _, exists := seenSources[sourceKey]; exists {
			return nil, true, fmt.Errorf("RENAME TABLE source appears more than once: %s", sourceKey)
		}
		if _, exists := seenTargets[targetKey]; exists {
			return nil, true, fmt.Errorf("RENAME TABLE target appears more than once: %s", targetKey)
		}
		seenSources[sourceKey] = struct{}{}
		seenTargets[targetKey] = struct{}{}
		pairs = append(pairs, pair)
	}
	return pairs, true, nil
}

func (e *XMySQLExecutor) renameTablesAtomically(pairs []renameTablePair) error {
	if len(pairs) == 0 {
		return fmt.Errorf("RENAME TABLE requires at least one table pair")
	}
	for _, pair := range pairs {
		if err := e.validateDatabaseExists(pair.sourceDB); err != nil {
			return err
		}
		if err := e.validateDatabaseExists(pair.destinationDB); err != nil {
			return err
		}
		exists, err := e.checkTableOrViewExists(pair.sourceDB, pair.sourceTable)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("table '%s.%s' does not exist", pair.sourceDB, pair.sourceTable)
		}
		targetExists, err := e.checkTableOrViewExists(pair.destinationDB, pair.destinationTbl)
		if err != nil {
			return err
		}
		if targetExists && !(strings.EqualFold(pair.sourceDB, pair.destinationDB) && strings.EqualFold(pair.sourceTable, pair.destinationTbl)) {
			return fmt.Errorf("table '%s' already exists", pair.destinationTbl)
		}
	}
	done := make([]renameTablePair, 0, len(pairs))
	for _, pair := range pairs {
		if err := e.renameTableMetadataAcrossSchemas(pair.sourceDB, pair.sourceTable, pair.destinationDB, pair.destinationTbl); err != nil {
			for index := len(done) - 1; index >= 0; index-- {
				completed := done[index]
				if rollbackErr := e.renameTableMetadataAcrossSchemas(completed.destinationDB, completed.destinationTbl, completed.sourceDB, completed.sourceTable); rollbackErr != nil {
					return fmt.Errorf("rename table failed: %v; rollback failed: %v", err, rollbackErr)
				}
			}
			return err
		}
		done = append(done, pair)
	}
	return nil
}

func (e *XMySQLExecutor) renameTableMetadata(dbName, oldName, newName string) error {
	return e.renameTableMetadataAcrossSchemas(dbName, oldName, dbName, newName)
}

func (e *XMySQLExecutor) renameTableMetadataAcrossSchemas(sourceDB, oldName, destinationDB, newName string) error {
	if sourceDB == "" || destinationDB == "" || oldName == "" || newName == "" {
		return fmt.Errorf("rename table requires database and table names")
	}
	if strings.EqualFold(sourceDB, destinationDB) && strings.EqualFold(oldName, newName) {
		return nil
	}
	viewPath := filepath.Join(e.getDataDir(), sourceDB, oldName+".view.json")
	if _, err := e.metadataFileSystem().Stat(viewPath); err == nil {
		if !strings.EqualFold(sourceDB, destinationDB) {
			return fmt.Errorf("RENAME TABLE cannot move view '%s.%s' across databases", sourceDB, oldName)
		}
		return e.renameViewDefinition(sourceDB, oldName, newName)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check source view definition failed: %v", err)
	}
	sourcePath := filepath.Join(e.getDataDir(), sourceDB)
	destinationPath := filepath.Join(e.getDataDir(), destinationDB)
	oldFrm := filepath.Join(sourcePath, oldName+".frm")
	newFrm := filepath.Join(destinationPath, newName+".frm")
	oldIbd := filepath.Join(sourcePath, oldName+".ibd")
	newIbd := filepath.Join(destinationPath, newName+".ibd")
	if _, err := e.metadataFileSystem().Stat(newFrm); err == nil {
		return fmt.Errorf("table '%s' already exists", newName)
	}
	if _, err := e.metadataFileSystem().Stat(newIbd); err == nil {
		return fmt.Errorf("table '%s' already exists", newName)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check destination table data file failed: %v", err)
	}
	oldIbdExists := false
	if _, err := e.metadataFileSystem().Stat(oldIbd); err == nil {
		oldIbdExists = true
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check source table data file failed: %v", err)
	}
	tableInfo, err := e.metadataRepo().ReadTableMetadata(oldFrm)
	if err != nil {
		return err
	}
	originalData, err := json.MarshalIndent(tableInfo, "", "  ")
	if err != nil {
		return err
	}
	tableInfo["table_name"] = newName
	tableInfo["schema_name"] = destinationDB
	data, err := json.MarshalIndent(tableInfo, "", "  ")
	if err != nil {
		return err
	}
	if err := e.metadataFileSystem().MkdirAll(destinationPath, 0755); err != nil {
		return fmt.Errorf("create destination schema directory failed: %v", err)
	}
	// Write the new dictionary before removing the old one. If the rename
	// fails, the original table remains available and the temp file is removed.
	if err := e.metadataRepo().WriteFileAtomic(newFrm, data); err != nil {
		return fmt.Errorf("write renamed table metadata failed: %v", err)
	}
	if err := e.metadataFileSystem().Remove(oldFrm); err != nil {
		_ = e.metadataFileSystem().Remove(newFrm)
		return fmt.Errorf("remove old table metadata failed: %v", err)
	}
	ibdMoved := false
	managedTablespaceRenamed := false
	renameIbd := func() error {
		if !oldIbdExists {
			return nil
		}
		oldTablespaceName := filepath.ToSlash(filepath.Join(sourceDB, oldName))
		newTablespaceName := filepath.ToSlash(filepath.Join(destinationDB, newName))
		if e.storageManager != nil {
			if err := e.storageManager.RenameTablespace(oldTablespaceName, newTablespaceName); err == nil {
				managedTablespaceRenamed = true
				ibdMoved = true
				return nil
			} else if !strings.Contains(strings.ToLower(err.Error()), "not found") {
				return err
			}
		}
		if err := e.metadataFileSystem().Rename(oldIbd, newIbd); err != nil {
			return err
		}
		ibdMoved = true
		return nil
	}
	restoreRenamedFiles := func() {
		if ibdMoved {
			if managedTablespaceRenamed && e.storageManager != nil {
				oldTablespaceName := filepath.ToSlash(filepath.Join(sourceDB, oldName))
				newTablespaceName := filepath.ToSlash(filepath.Join(destinationDB, newName))
				_ = e.storageManager.RenameTablespace(newTablespaceName, oldTablespaceName)
			} else {
				_ = e.metadataFileSystem().Rename(newIbd, oldIbd)
			}
		}
		_ = e.metadataFileSystem().Remove(newFrm)
		_ = e.metadataRepo().WriteFile(oldFrm, originalData)
	}
	// The integrated mapping is a logical name map over the same space.
	if e.tableStorageManager != nil {
		if info, lookupErr := e.tableStorageManager.GetTableStorageInfo(sourceDB, oldName); lookupErr == nil {
			infoCopy := *info
			infoCopy.Partitions = append([]manager.PartitionStorageInfo(nil), info.Partitions...)
			infoCopy.SchemaName = destinationDB
			infoCopy.TableName = newName
			oldTablespaceName := filepath.ToSlash(filepath.Join(sourceDB, oldName))
			newTablespaceName := filepath.ToSlash(filepath.Join(destinationDB, newName))
			if infoCopy.OwnsTablespace && strings.EqualFold(strings.TrimSpace(infoCopy.TablespaceName), oldTablespaceName) {
				infoCopy.TablespaceName = newTablespaceName
			}
			type renamedPartitionTablespace struct {
				oldName string
				newName string
			}
			renamedPartitionSpaces := make([]renamedPartitionTablespace, 0, len(info.Partitions))
			for index := range infoCopy.Partitions {
				partition := &infoCopy.Partitions[index]
				originalPartition := info.Partitions[index]
				oldPartitionName := filepath.ToSlash(filepath.Join(sourceDB, oldName+"#"+partition.Name))
				newPartitionName := filepath.ToSlash(filepath.Join(destinationDB, newName+"#"+partition.Name))
				if partition.OwnsTablespace && (strings.TrimSpace(partition.TablespaceName) == "" || strings.EqualFold(strings.TrimSpace(partition.TablespaceName), oldPartitionName)) {
					partition.TablespaceName = newPartitionName
				}
				if originalPartition.OwnsTablespace && strings.EqualFold(strings.TrimSpace(originalPartition.TablespaceName), oldPartitionName) && !strings.EqualFold(oldPartitionName, newPartitionName) {
					renamedPartitionSpaces = append(renamedPartitionSpaces, renamedPartitionTablespace{oldName: oldPartitionName, newName: newPartitionName})
				}
			}
			restorePartitionSpaces := func() {
				if e.storageManager == nil {
					return
				}
				for index := len(renamedPartitionSpaces) - 1; index >= 0; index-- {
					move := renamedPartitionSpaces[index]
					_ = e.storageManager.RenameTablespace(move.newName, move.oldName)
				}
			}
			if e.storageManager != nil {
				for _, move := range renamedPartitionSpaces {
					if err := e.storageManager.RenameTablespace(move.oldName, move.newName); err != nil {
						restorePartitionSpaces()
						restoreRenamedFiles()
						return fmt.Errorf("move partition data file failed: %v", err)
					}
				}
			}
			if unregisterErr := e.tableStorageManager.UnregisterTable(sourceDB, oldName); unregisterErr != nil {
				restorePartitionSpaces()
				restoreRenamedFiles()
				return fmt.Errorf("rename storage mapping failed: %v", unregisterErr)
			}
			if err := renameIbd(); err != nil {
				restorePartitionSpaces()
				_ = e.tableStorageManager.RegisterTable(context.Background(), info)
				restoreRenamedFiles()
				return fmt.Errorf("move table data file failed: %v", err)
			}
			if registerErr := e.tableStorageManager.RegisterTable(context.Background(), &infoCopy); registerErr != nil {
				restorePartitionSpaces()
				_ = e.tableStorageManager.RegisterTable(context.Background(), info)
				restoreRenamedFiles()
				return fmt.Errorf("rename storage mapping failed: %v", registerErr)
			}
			if persistErr := persistTableStorageIdentity(e.getDataDir(), &infoCopy); persistErr != nil {
				restorePartitionSpaces()
				_ = e.tableStorageManager.UnregisterTable(destinationDB, newName)
				_ = e.tableStorageManager.RegisterTable(context.Background(), info)
				restoreRenamedFiles()
				return fmt.Errorf("persist renamed storage mapping failed: %v", persistErr)
			}
			if len(infoCopy.Partitions) > 0 {
				if persistErr := persistPartitionStorageRoots(e.getDataDir(), destinationDB, newName, e.tableStorageManager); persistErr != nil {
					restorePartitionSpaces()
					_ = e.tableStorageManager.UnregisterTable(destinationDB, newName)
					_ = e.tableStorageManager.RegisterTable(context.Background(), info)
					restoreRenamedFiles()
					return fmt.Errorf("persist renamed partition mapping failed: %v", persistErr)
				}
			}
		}
	}
	if e.tableStorageManager == nil {
		if err := renameIbd(); err != nil {
			restoreRenamedFiles()
			return fmt.Errorf("move table data file failed: %v", err)
		}
	}
	if err := e.renameReferencedForeignKeyTable(sourceDB, oldName, destinationDB, newName); err != nil {
		return fmt.Errorf("update foreign-key references after rename failed: %v", err)
	}
	if e.infosSchemaManager != nil {
		dropCtx := context.Background()
		if invalidator, ok := e.tableManager.(interface {
			InvalidateTableMetadata(string, string) error
		}); ok {
			if err := invalidator.InvalidateTableMetadata(sourceDB, oldName); err != nil {
				return fmt.Errorf("invalidate source table-manager metadata after rename failed: %v", err)
			}
		}
		// A dictionary-backed table may also be present.  The .frm-backed
		// executor path normally has no dictionary entry, so a not-found result
		// is expected and harmless here.
		if err := e.infosSchemaManager.DropTable(dropCtx, sourceDB, oldName); err != nil && !strings.Contains(strings.ToLower(err.Error()), "not found") {
			return fmt.Errorf("remove source dictionary entry after rename failed: %v", err)
		}
		refreshCtx := context.Background()
		if err := e.infosSchemaManager.RefreshMetadata(refreshCtx, sourceDB); err != nil {
			return fmt.Errorf("refresh source schema metadata after rename failed: %v", err)
		}
		if !strings.EqualFold(sourceDB, destinationDB) {
			if err := e.infosSchemaManager.RefreshMetadata(refreshCtx, destinationDB); err != nil {
				return fmt.Errorf("refresh destination schema metadata after rename failed: %v", err)
			}
		}
	}
	return nil
}

func (e *XMySQLExecutor) renameViewDefinition(databaseName, oldName, newName string) error {
	sourcePath := filepath.Join(e.getDataDir(), databaseName, oldName+".view.json")
	targetPath := filepath.Join(e.getDataDir(), databaseName, newName+".view.json")
	if _, err := e.metadataFileSystem().Stat(targetPath); err == nil {
		return fmt.Errorf("table '%s' already exists", newName)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check destination view definition failed: %v", err)
	}
	raw, err := e.metadataRepo().ReadFile(sourcePath)
	if err != nil {
		return fmt.Errorf("read view definition failed: %v", err)
	}
	var viewInfo map[string]interface{}
	if err := json.Unmarshal(raw, &viewInfo); err != nil {
		return fmt.Errorf("parse view definition failed: %v", err)
	}
	viewInfo["view_name"] = newName
	viewInfo["schema"] = databaseName
	data, err := json.MarshalIndent(viewInfo, "", "  ")
	if err != nil {
		return fmt.Errorf("serialize renamed view definition failed: %v", err)
	}
	if err := e.metadataRepo().WriteFileAtomic(targetPath, data); err != nil {
		return fmt.Errorf("write renamed view definition failed: %v", err)
	}
	if err := e.metadataFileSystem().Remove(sourcePath); err != nil {
		_ = e.metadataFileSystem().Remove(targetPath)
		return fmt.Errorf("remove old view definition failed: %v", err)
	}
	return nil
}

func readTableMetadataMap(path string) (map[string]interface{}, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read table metadata failed: %v", err)
	}
	var tableInfo map[string]interface{}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return nil, fmt.Errorf("parse table metadata failed: %v", err)
	}
	return tableInfo, nil
}

func writeTableMetadataMapAtomic(path string, tableInfo map[string]interface{}) error {
	data, err := json.MarshalIndent(tableInfo, "", "  ")
	if err != nil {
		return fmt.Errorf("serialize table metadata failed: %v", err)
	}
	if err := writeMetadataFileAtomic(path, data); err != nil {
		return fmt.Errorf("write table metadata failed: %v", err)
	}
	return nil
}

func (e *XMySQLExecutor) normalizeDBDDLOptions(stmt *sqlparser.DBDDL) {
	if stmt == nil {
		return
	}
}

// executeDDL 处理 DDL 类型语句，如 CREATE TABLE, DROP TABLE
func (e *XMySQLExecutor) executeDDL(stmt *sqlparser.DDL, mysqlSession server.MySQLServerSession, databaseName string, results chan *Result, rawQuery ...string) {
	query := ""
	if len(rawQuery) > 0 {
		query = rawQuery[0]
	}
	// 创建执行上下文
	ctx := &ExecutionContext{
		Context:     context.Background(),
		Session:     mysqlSession,
		statementId: 0,
		QueryId:     0,
		Results:     results,
		Cfg:         e.conf,
		RawQuery:    query,
	}
	// 从会话中获取当前数据库
	currentDB := databaseName
	if currentDB == "" && mysqlSession != nil {
		if dbParam := mysqlSession.GetParamByName("database"); dbParam != nil {
			if db, ok := dbParam.(string); ok {
				currentDB = db
			}
		}
	}
	if stmt != nil {
		release, err := e.acquireSimpleDDLTableLock(ctx, mysqlSession, stmt.Table, stmt.Action, currentDB)
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
			return
		}
		defer release()
	}

	switch stmt.Action {
	case "create":
		logger.Debugf(" CREATE TABLE使用数据库: %s", currentDB)
		e.executeCreateTableStatement(ctx, currentDB, stmt)
	case "drop":
		logger.Debugf("🗑️ DROP TABLE使用数据库: %s", currentDB)
		e.executeDropTableStatement(ctx, currentDB, stmt, mysqlSession)
	case "truncate":
		logger.Debugf("TRUNCATE TABLE使用数据库: %s", currentDB)
		e.executeTruncateTableStatement(ctx, currentDB, stmt)
	case "alter":
		logger.Debugf("ALTER TABLE使用数据库: %s", currentDB)
		e.executeAlterTableStatement(ctx, currentDB, stmt, query)
	default:
		results <- &Result{
			Err:        newExecutorErrorf("ddl-action", ExecutionErrorCodeValidation, currentDB, "", "", fmt.Errorf("unsupported DDL action: %s", stmt.Action), "unsupported DDL action"),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("Unsupported DDL action: %s", stmt.Action),
		}
	}
}

func (e *XMySQLExecutor) executeAlterTableStatement(ctx *ExecutionContext, currentDB string, stmt *sqlparser.DDL, rawQuery ...string) {
	tableName := stmt.Table.Name.String()
	databaseName := stmt.Table.Qualifier.String()
	if databaseName == "" {
		databaseName = currentDB
	}
	if databaseName == "" || tableName == "" {
		ctx.Results <- &Result{Err: fmt.Errorf("ALTER TABLE requires database and table"), ResultType: common.RESULT_TYPE_DDL}
		return
	}
	if err := e.checkAlterTablePrivileges(ctx, databaseName, tableName); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("ALTER TABLE failed: %v", err)}
		return
	}
	if len(rawQuery) > 0 {
		foreignKeyChecksEnabled := sessionForeignKeyChecksEnabled(ctx.Session)
		if err := e.checkAlterForeignKeyPrivileges(ctx, databaseName, rawQuery[0]); err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("ALTER TABLE failed: %v", err)}
			return
		}
		handled, err := e.alterTableIndexDDL(databaseName, tableName, rawQuery[0], foreignKeyChecksEnabled)
		if handled {
			if err != nil {
				ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("ALTER TABLE failed: %v", err)}
				return
			}
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' altered successfully", tableName)}
			return
		}
		handled, err = e.alterTableColumnDDL(databaseName, tableName, rawQuery[0], foreignKeyChecksEnabled)
		if handled {
			if err != nil {
				ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("ALTER TABLE failed: %v", err)}
				return
			}
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' altered successfully", tableName)}
			return
		}
		if parsed, parseErr := sqlparser.ParseForExecution(rawQuery[0]); parseErr == nil {
			if alterStmt, ok := parsed.AST.(*sqlparser.AlterTable); ok {
				if handled, alterErr := e.executeStructuredAlterCompatibility(ctx, alterStmt, currentDB); handled {
					if alterErr != nil {
						ctx.Results <- &Result{Err: alterErr, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("ALTER TABLE failed: %v", alterErr)}
					} else {
						ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' altered successfully", tableName)}
					}
					return
				}
			}
		}
	}
	if stmt.TableSpec == nil || len(stmt.TableSpec.Columns) == 0 {
		ctx.Results <- &Result{Err: fmt.Errorf("unsupported ALTER TABLE action"), ResultType: common.RESULT_TYPE_DDL}
		return
	}
	if err := e.alterTableAddColumns(databaseName, tableName, stmt.TableSpec.Columns); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("ALTER TABLE failed: %v", err)}
		return
	}
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' altered successfully", tableName)}
}

func (e *XMySQLExecutor) alterTableIndexDDL(dbName, tableName, query string, foreignKeyChecksEnabled bool) (bool, error) {
	add, fullTextAdd, spatialAdd, drop, rename := []string(nil), []string(nil), []string(nil), []string(nil), []string(nil)
	parsed, parseErr := sqlparser.ParseForExecution(query)
	if parseErr != nil {
		return false, nil
	}
	alter, ok := parsed.AST.(*sqlparser.AlterTable)
	if !ok || len(alter.Operations) != 1 {
		return false, nil
	}
	operation := alter.Operations[0]
	definition := strings.ToLower(operation.Definition)
	switch operation.Kind {
	case sqlparser.AlterOperationAddIndex:
		columns := strings.Join(operation.Columns, ",")
		switch {
		case strings.Contains(definition, "fulltext"):
			fullTextAdd = []string{"", operation.Name, columns}
		case strings.Contains(definition, "spatial"):
			spatialAdd = []string{"", operation.Name, columns}
		default:
			unique := ""
			if strings.EqualFold(operation.ConstraintType, "unique") || strings.Contains(definition, " unique ") {
				unique = "unique"
			}
			visibility := ""
			if operation.Visible != "" {
				visibility = operation.Visible
			}
			add = []string{"", unique, operation.Name, columns, visibility}
		}
	case sqlparser.AlterOperationDropIndex:
		drop = []string{"", operation.Name}
	case sqlparser.AlterOperationRenameIndex:
		rename = []string{"", operation.Name, operation.NewName}
	default:
		return false, nil
	}
	if len(add) == 0 && len(fullTextAdd) == 0 && len(spatialAdd) == 0 && len(drop) == 0 && len(rename) == 0 {
		return false, nil
	}
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	raw, err := e.metadataRepo().ReadFile(frmPath)
	if err != nil {
		return true, fmt.Errorf("read table metadata failed: %v", err)
	}
	var tableInfo map[string]interface{}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return true, fmt.Errorf("parse table metadata failed: %v", err)
	}
	indexes, _ := tableInfo["indexes"].([]interface{})
	if len(add) > 0 || len(fullTextAdd) > 0 || len(spatialAdd) > 0 {
		name := ""
		columnsText := ""
		indexType := "INDEX"
		unique := false
		advanced := false
		if len(fullTextAdd) > 0 {
			name = fullTextAdd[1]
			columnsText = fullTextAdd[2]
			indexType = "FULLTEXT"
			advanced = true
		} else if len(spatialAdd) > 0 {
			name = spatialAdd[1]
			columnsText = spatialAdd[2]
			indexType = "SPATIAL"
			advanced = true
		} else {
			name = add[2]
			columnsText = add[3]
			if strings.TrimSpace(add[1]) != "" {
				indexType = "UNIQUE INDEX"
				unique = true
			}
		}
		for _, value := range indexes {
			if index, ok := value.(map[string]interface{}); ok && strings.EqualFold(fmt.Sprint(index["name"]), name) {
				return true, fmt.Errorf("duplicate index '%s'", name)
			}
		}
		columns := parseIdentifierList(columnsText)
		if len(columns) == 0 {
			return true, fmt.Errorf("index '%s' must contain at least one column", name)
		}
		indexes = append(indexes, map[string]interface{}{
			"name":     name,
			"type":     indexType,
			"unique":   unique,
			"primary":  false,
			"columns":  columns,
			"advanced": advanced,
		})
		if len(add) > 0 && strings.TrimSpace(add[4]) != "" {
			added := indexes[len(indexes)-1].(map[string]interface{})
			added["visible"] = !strings.EqualFold(strings.TrimSpace(add[4]), "invisible")
			added["visibility_set"] = true
		}
	} else if len(drop) > 0 {
		name := drop[1]
		filtered := make([]interface{}, 0, len(indexes))
		found := false
		for _, value := range indexes {
			index, ok := value.(map[string]interface{})
			if ok && strings.EqualFold(fmt.Sprint(index["name"]), name) {
				if primary, _ := index["primary"].(bool); primary {
					return true, fmt.Errorf("cannot drop primary key index")
				}
				found = true
				continue
			}
			filtered = append(filtered, value)
		}
		if !found {
			return true, fmt.Errorf("index '%s' does not exist", name)
		}
		if foreignKeyChecksEnabled {
			if err := validateForeignKeyIndexDrop(tableInfo, name); err != nil {
				return true, err
			}
			if err := e.validateReferencedForeignKeyIndexDrop(dbName, tableName, name, tableInfo); err != nil {
				return true, err
			}
		}
		indexes = filtered
		delete(tableInfo, "fulltext_segments_"+name)
		delete(tableInfo, "spatial_entries_"+name)
	} else {
		oldName, newName := rename[1], rename[2]
		if !strings.EqualFold(oldName, newName) {
			for _, value := range indexes {
				index, ok := value.(map[string]interface{})
				if ok && strings.EqualFold(fmt.Sprint(index["name"]), newName) {
					return true, fmt.Errorf("duplicate index '%s'", newName)
				}
			}
		}
		found := false
		for _, value := range indexes {
			if index, ok := value.(map[string]interface{}); ok && strings.EqualFold(fmt.Sprint(index["name"]), oldName) {
				index["name"] = newName
				found = true
			}
		}
		if !found {
			return true, fmt.Errorf("index '%s' does not exist", oldName)
		}
		if state, exists := tableInfo["fulltext_segments_"+oldName]; exists {
			delete(tableInfo, "fulltext_segments_"+oldName)
			tableInfo["fulltext_segments_"+newName] = state
		}
		if state, exists := tableInfo["spatial_entries_"+oldName]; exists {
			delete(tableInfo, "spatial_entries_"+oldName)
			tableInfo["spatial_entries_"+newName] = state
		}
	}
	tableInfo["indexes"] = indexes
	out, err := json.MarshalIndent(tableInfo, "", "  ")
	if err != nil {
		return true, fmt.Errorf("serialize table metadata failed: %v", err)
	}
	if err := e.metadataRepo().WriteFileAtomic(frmPath, out); err != nil {
		return true, fmt.Errorf("write table metadata failed: %v", err)
	}
	if err := e.refreshAlteredSecondaryIndexes(dbName, tableName); err != nil {
		return true, err
	}
	if len(spatialAdd) > 0 {
		if err := e.refreshSpatialIndexStateForTable(dbName, tableName); err != nil {
			return true, err
		}
	}
	if len(fullTextAdd) > 0 {
		if err := e.refreshFullTextIndexStateForTable(dbName, tableName); err != nil {
			return true, err
		}
	}
	return true, nil
}

// refreshAlteredSecondaryIndexes closes the ALTER->DML timing window. Newly
// added indexes must contain pre-existing clustered rows before the next DML
// appends its row; otherwise the first write after ALTER can leave a partial
// index that only a later read happens to repair.
func (e *XMySQLExecutor) refreshAlteredSecondaryIndexes(dbName, tableName string) error {
	if e == nil || e.indexManager == nil || e.tableStorageManager == nil || e.infosSchemaManager == nil {
		return nil
	}
	tableInfo, err := e.tableStorageManager.GetTableStorageInfo(dbName, tableName)
	if err != nil {
		return fmt.Errorf("load table storage for altered index: %w", err)
	}
	refreshCtx := context.Background()
	if err := e.infosSchemaManager.RefreshMetadata(refreshCtx, dbName); err != nil {
		return fmt.Errorf("refresh table metadata for altered index: %w", err)
	}
	tableMeta, err := e.infosSchemaManager.GetTableMetadata(refreshCtx, dbName, tableName)
	if err != nil {
		// ALTER writes the compatibility .frm before the dictionary cache is
		// refreshed. Use that authoritative file as the immediate fallback.
		tableMeta, err = (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), dbName, tableName)
		if err != nil {
			return fmt.Errorf("load table metadata for altered index: %w", err)
		}
	}
	if err := e.indexManager.EnsureSecondaryIndexesWithRebuild(tableInfo, tableMeta); err != nil {
		return fmt.Errorf("rebuild altered secondary indexes: %w", err)
	}
	return nil
}

func (e *XMySQLExecutor) alterTableColumnDDL(dbName, tableName, query string, foreignKeyChecksEnabled bool) (bool, error) {
	rename := []string(nil)
	defaultColumn, defaultValue, setDefault := "", "", false
	drop := []string(nil)
	parsed, parseErr := sqlparser.ParseForExecution(query)
	if parseErr != nil {
		return false, nil
	}
	alter, ok := parsed.AST.(*sqlparser.AlterTable)
	if !ok || len(alter.Operations) != 1 {
		return false, nil
	}
	operation := alter.Operations[0]
	switch operation.Kind {
	case sqlparser.AlterOperationRenameColumn:
		rename = []string{"", operation.Name, operation.NewName}
	case sqlparser.AlterOperationSetDefault:
		defaultColumn, defaultValue, setDefault = operation.Name, operation.Value, true
	case sqlparser.AlterOperationDropDefault:
		defaultColumn = operation.Name
	case sqlparser.AlterOperationDropColumn:
		drop = []string{"", operation.Name}
	default:
		return false, nil
	}
	if len(rename) == 3 {
		frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
		raw, err := e.metadataRepo().ReadFile(frmPath)
		if err != nil {
			return true, fmt.Errorf("read table metadata failed: %v", err)
		}
		var tableInfo map[string]interface{}
		if err := json.Unmarshal(raw, &tableInfo); err != nil {
			return true, fmt.Errorf("parse table metadata failed: %v", err)
		}
		oldMeta, err := (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), dbName, tableName)
		if err != nil {
			return true, fmt.Errorf("load table metadata before RENAME COLUMN: %v", err)
		}
		columns, _ := tableInfo["columns"].([]interface{})
		found := false
		for _, value := range columns {
			if column, ok := value.(map[string]interface{}); ok && strings.EqualFold(fmt.Sprint(column["name"]), rename[1]) {
				column["name"] = rename[2]
				found = true
			}
		}
		if !found {
			return true, fmt.Errorf("column '%s' does not exist", rename[1])
		}
		indexes, _ := tableInfo["indexes"].([]interface{})
		for _, value := range indexes {
			if index, ok := value.(map[string]interface{}); ok {
				indexColumns, _ := index["columns"].([]interface{})
				for i, column := range indexColumns {
					if strings.EqualFold(fmt.Sprint(column), rename[1]) {
						indexColumns[i] = rename[2]
					}
				}
			}
		}
		tableInfo["columns"], tableInfo["indexes"] = columns, indexes
		out, err := json.MarshalIndent(tableInfo, "", "  ")
		if err != nil {
			return true, fmt.Errorf("serialize table metadata failed: %v", err)
		}
		if err := e.metadataRepo().WriteFileAtomic(frmPath, out); err != nil {
			return true, fmt.Errorf("write table metadata failed: %v", err)
		}
		if err := e.rewriteRowsAfterSchemaChange(dbName, tableName, oldMeta, map[string]string{rename[1]: rename[2]}); err != nil {
			_ = e.metadataRepo().WriteFileAtomic(frmPath, raw)
			return true, err
		}
		if err := e.refreshAlteredSecondaryIndexes(dbName, tableName); err != nil {
			_ = e.metadataRepo().WriteFileAtomic(frmPath, raw)
			return true, err
		}
		return true, nil
	}
	if defaultColumn != "" {
		frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
		raw, err := e.metadataRepo().ReadFile(frmPath)
		if err != nil {
			return true, fmt.Errorf("read table metadata failed: %v", err)
		}
		var tableInfo map[string]interface{}
		if err := json.Unmarshal(raw, &tableInfo); err != nil {
			return true, fmt.Errorf("parse table metadata failed: %v", err)
		}
		columns, _ := tableInfo["columns"].([]interface{})
		found := false
		for _, value := range columns {
			column, ok := value.(map[string]interface{})
			if !ok || !strings.EqualFold(fmt.Sprint(column["name"]), defaultColumn) {
				continue
			}
			found = true
			if setDefault {
				column["default"] = defaultValue
			} else {
				delete(column, "default")
			}
			break
		}
		if !found {
			return true, fmt.Errorf("column '%s' does not exist", defaultColumn)
		}
		out, err := json.MarshalIndent(tableInfo, "", "  ")
		if err != nil {
			return true, fmt.Errorf("serialize table metadata failed: %v", err)
		}
		if err := e.metadataRepo().WriteFileAtomic(frmPath, out); err != nil {
			return true, fmt.Errorf("write table metadata failed: %v", err)
		}
		return true, nil
	}
	if len(drop) == 0 {
		return false, nil
	}
	columnName := drop[1]
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	raw, err := e.metadataRepo().ReadFile(frmPath)
	if err != nil {
		return true, fmt.Errorf("read table metadata failed: %v", err)
	}
	var tableInfo map[string]interface{}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return true, fmt.Errorf("parse table metadata failed: %v", err)
	}
	oldMeta, err := (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), dbName, tableName)
	if err != nil {
		return true, fmt.Errorf("load table metadata before DROP COLUMN: %v", err)
	}
	columns, _ := tableInfo["columns"].([]interface{})
	filteredColumns := make([]interface{}, 0, len(columns))
	found := false
	for _, value := range columns {
		column, ok := value.(map[string]interface{})
		if ok && strings.EqualFold(fmt.Sprint(column["name"]), columnName) {
			if primary, _ := column["primary"].(bool); primary {
				return true, fmt.Errorf("cannot drop primary key column '%s'", columnName)
			}
			found = true
			continue
		}
		filteredColumns = append(filteredColumns, value)
	}
	if !found {
		return true, fmt.Errorf("column '%s' does not exist", columnName)
	}
	if foreignKeyChecksEnabled {
		if err := e.validateReferencedForeignKeysAfterColumnDrop(dbName, tableName, columnName); err != nil {
			return true, err
		}
	}
	indexes, _ := tableInfo["indexes"].([]interface{})
	filteredIndexes := make([]interface{}, 0, len(indexes))
	for _, value := range indexes {
		index, ok := value.(map[string]interface{})
		if !ok {
			filteredIndexes = append(filteredIndexes, value)
			continue
		}
		indexColumns, _ := index["columns"].([]interface{})
		usesColumn := false
		for _, indexColumn := range indexColumns {
			if strings.EqualFold(fmt.Sprint(indexColumn), columnName) {
				usesColumn = true
				break
			}
		}
		if !usesColumn {
			filteredIndexes = append(filteredIndexes, value)
		}
	}
	tableInfo["columns"] = filteredColumns
	tableInfo["indexes"] = filteredIndexes
	if err := reconcileChecksAfterColumnDrop(tableInfo, columnName, filteredColumns); err != nil {
		return true, err
	}
	if err := reconcileForeignKeysAfterColumnDrop(tableInfo, columnName); err != nil {
		return true, err
	}
	out, err := json.MarshalIndent(tableInfo, "", "  ")
	if err != nil {
		return true, fmt.Errorf("serialize table metadata failed: %v", err)
	}
	if err := e.metadataRepo().WriteFileAtomic(frmPath, out); err != nil {
		return true, fmt.Errorf("write table metadata failed: %v", err)
	}
	if err := e.rewriteRowsAfterSchemaChange(dbName, tableName, oldMeta, nil); err != nil {
		_ = e.metadataRepo().WriteFileAtomic(frmPath, raw)
		return true, err
	}
	if err := e.refreshAlteredSecondaryIndexes(dbName, tableName); err != nil {
		_ = e.metadataRepo().WriteFileAtomic(frmPath, raw)
		return true, err
	}
	return true, nil
}

func (e *XMySQLExecutor) alterTableAddColumns(dbName, tableName string, cols []*sqlparser.ColumnDefinition) error {
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	raw, err := e.metadataRepo().ReadFile(frmPath)
	if err != nil {
		return fmt.Errorf("read table metadata failed: %v", err)
	}

	var tableInfo map[string]interface{}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return fmt.Errorf("parse table metadata failed: %v", err)
	}
	oldMeta, err := (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), dbName, tableName)
	if err != nil {
		return fmt.Errorf("load table metadata before ADD COLUMN: %v", err)
	}

	existing, _ := tableInfo["columns"].([]interface{})
	seen := map[string]struct{}{}
	for _, col := range existing {
		if m, ok := col.(map[string]interface{}); ok {
			if name, _ := m["name"].(string); name != "" {
				seen[strings.ToLower(name)] = struct{}{}
			}
		}
	}

	for _, col := range cols {
		name := col.Name.String()
		if _, ok := seen[strings.ToLower(name)]; ok {
			return fmt.Errorf("duplicate column '%s'", name)
		}

		column := map[string]interface{}{
			"name":     name,
			"type":     col.Type.Type,
			"length":   col.Type.Length,
			"scale":    col.Type.Scale,
			"unsigned": col.Type.Unsigned,
			"nullable": !col.Type.NotNull,
		}
		if col.Type.Default != nil {
			column["default"] = sqlparser.String(col.Type.Default)
		}
		existing = append(existing, column)
		seen[strings.ToLower(name)] = struct{}{}
	}
	tableInfo["columns"] = existing

	out, err := json.MarshalIndent(tableInfo, "", "  ")
	if err != nil {
		return fmt.Errorf("serialize table metadata failed: %v", err)
	}
	if err := e.metadataRepo().WriteFileAtomic(frmPath, out); err != nil {
		return fmt.Errorf("write table metadata failed: %v", err)
	}
	if err := e.rewriteRowsAfterSchemaChange(dbName, tableName, oldMeta, nil); err != nil {
		_ = e.metadataRepo().WriteFileAtomic(frmPath, raw)
		return err
	}
	if err := e.refreshAlteredSecondaryIndexes(dbName, tableName); err != nil {
		_ = e.metadataRepo().WriteFileAtomic(frmPath, raw)
		return err
	}
	return nil
}

func writeMetadataFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".frm-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := tmp.Chmod(0644); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return replaceDurableFile(tmpPath, path)
}

// executeTruncateTableStatement 执行 TRUNCATE TABLE，保留表元数据并重建表空间。
func (e *XMySQLExecutor) executeTruncateTableStatement(ctx *ExecutionContext, currentDB string, stmt *sqlparser.DDL) {
	tableName := stmt.Table.Name.String()
	databaseName := stmt.Table.Qualifier.String()
	if databaseName == "" {
		databaseName = currentDB
	}

	if tableName == "" {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("table name cannot be empty"),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    "TRUNCATE TABLE failed: table name cannot be empty",
		}
		return
	}
	if databaseName == "" {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("no database selected"),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    "TRUNCATE TABLE failed: no database selected",
		}
		return
	}
	if strings.EqualFold(databaseName, "performance_schema") {
		switch strings.ToLower(strings.TrimSpace(tableName)) {
		case "setup_objects":
			if ctx != nil && ctx.Session != nil {
				if err := e.checkTablePrivilege(ctx, "performance_schema", tableName, "DROP"); err != nil {
					ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("TRUNCATE TABLE failed: %v", err)}
					return
				}
			}
			e.performanceSchemaMu.Lock()
			e.performanceSchemaObjects = make(map[performanceSchemaObjectKey]performanceSchemaSetupSetting)
			e.performanceSchemaMu.Unlock()
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "setup_actors":
			if ctx != nil && ctx.Session != nil {
				if err := e.checkTablePrivilege(ctx, "performance_schema", tableName, "DROP"); err != nil {
					ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("TRUNCATE TABLE failed: %v", err)}
					return
				}
			}
			e.performanceSchemaMu.Lock()
			e.performanceSchemaActorRules = make(map[performanceSchemaActorKey]performanceSchemaActorSetting)
			e.performanceSchemaActors = performanceSchemaActorSetting{}
			e.performanceSchemaMu.Unlock()
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "accounts", "hosts", "users":
			var current server.MySQLServerSession
			if ctx != nil {
				current = ctx.Session
			}
			e.resetPerformanceSchemaConnectionSummary(tableName, current)
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_errors_summary_by_account_by_error",
			"events_errors_summary_by_host_by_error",
			"events_errors_summary_by_thread_by_error",
			"events_errors_summary_by_user_by_error",
			"events_errors_summary_global_by_error":
			if e.metricsRecorder != nil {
				dimension := "global"
				switch strings.ToLower(strings.TrimSpace(tableName)) {
				case "events_errors_summary_by_account_by_error":
					dimension = "account"
				case "events_errors_summary_by_host_by_error":
					dimension = "host"
				case "events_errors_summary_by_thread_by_error":
					dimension = "thread"
				case "events_errors_summary_by_user_by_error":
					dimension = "user"
				}
				e.metricsRecorder.ResetErrorSummaryDimension(dimension)
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "binary_log_transaction_compression_stats":
			// The xmysql runtime currently has no transaction-compression
			// collector, so the virtual table is empty. Preserve MySQL's
			// successful TRUNCATE contract so a future collector can attach
			// its reset hook without changing SQL behavior.
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_statements_summary_by_digest":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStatementSummaryByDigest()
				e.metricsRecorder.ResetStatementHistogramByDigest()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_statements_summary_by_program":
			e.resetPerformanceSchemaProgramSummaries()
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_statements_summary_global_by_event_name":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStatementSummaryGlobal()
				e.metricsRecorder.ResetStatementHistogramGlobal()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_statements_summary_by_thread_by_event_name",
			"events_statements_summary_by_account_by_event_name",
			"events_statements_summary_by_host_by_event_name",
			"events_statements_summary_by_user_by_event_name":
			if e.metricsRecorder != nil {
				dimension := "thread"
				switch strings.ToLower(strings.TrimSpace(tableName)) {
				case "events_statements_summary_by_account_by_event_name":
					dimension = "account"
				case "events_statements_summary_by_host_by_event_name":
					dimension = "host"
				case "events_statements_summary_by_user_by_event_name":
					dimension = "user"
				}
				e.metricsRecorder.ResetStatementSummaryDimension(dimension)
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_statements_history":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStatementHistory()
			}
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "events_statements_history_long":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStatementHistoryLong()
			}
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "events_stages_history":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStageHistory()
			}
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "events_stages_history_long":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStageHistoryLong()
			}
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "events_transactions_history":
			e.resetPerformanceSchemaTransactionHistory(false)
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "events_transactions_history_long":
			e.resetPerformanceSchemaTransactionHistory(true)
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "events_waits_history":
			e.resetPerformanceSchemaWaitHistory(false)
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "events_waits_history_long":
			e.resetPerformanceSchemaWaitHistory(true)
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("Table '%s' truncated successfully", tableName)}
			return
		case "events_transactions_summary_global_by_event_name":
			e.resetPerformanceSchemaTransactionSummaries()
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_transactions_summary_by_thread_by_event_name",
			"events_transactions_summary_by_account_by_event_name",
			"events_transactions_summary_by_host_by_event_name",
			"events_transactions_summary_by_user_by_event_name":
			dimension := "thread"
			switch strings.ToLower(strings.TrimSpace(tableName)) {
			case "events_transactions_summary_by_account_by_event_name":
				dimension = "account"
			case "events_transactions_summary_by_host_by_event_name":
				dimension = "host"
			case "events_transactions_summary_by_user_by_event_name":
				dimension = "user"
			}
			e.resetPerformanceSchemaTransactionSummaryDimension(dimension)
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_stages_summary_global_by_event_name":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStatementStageSummary()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_stages_summary_by_thread_by_event_name",
			"events_stages_summary_by_account_by_event_name",
			"events_stages_summary_by_host_by_event_name",
			"events_stages_summary_by_user_by_event_name":
			if e.metricsRecorder != nil {
				dimension := "thread"
				switch strings.ToLower(strings.TrimSpace(tableName)) {
				case "events_stages_summary_by_account_by_event_name":
					dimension = "account"
				case "events_stages_summary_by_host_by_event_name":
					dimension = "host"
				case "events_stages_summary_by_user_by_event_name":
					dimension = "user"
				}
				e.metricsRecorder.ResetStatementStageSummaryDimension(dimension)
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_waits_summary_global_by_event_name":
			e.resetPerformanceSchemaWaitSummaries()
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_waits_summary_by_instance":
			e.resetPerformanceSchemaWaitSummaryByInstance()
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_waits_summary_by_thread_by_event_name",
			"events_waits_summary_by_account_by_event_name",
			"events_waits_summary_by_host_by_event_name",
			"events_waits_summary_by_user_by_event_name":
			dimension := "thread"
			switch strings.ToLower(strings.TrimSpace(tableName)) {
			case "events_waits_summary_by_account_by_event_name":
				dimension = "account"
			case "events_waits_summary_by_host_by_event_name":
				dimension = "host"
			case "events_waits_summary_by_user_by_event_name":
				dimension = "user"
			}
			e.resetPerformanceSchemaWaitSummaryDimension(dimension)
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "objects_summary_global_by_type":
			e.resetPerformanceSchemaObjectSummaries()
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "table_io_waits_summary_by_table":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetTableIOSummary()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "table_io_waits_summary_by_index_usage":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetTableIOIndexSummary()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "table_lock_waits_summary_by_table":
			e.resetPerformanceSchemaTableLockSummaries()
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "memory_summary_global_by_event_name":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetMemorySummary()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "memory_summary_by_thread_by_event_name",
			"memory_summary_by_account_by_event_name",
			"memory_summary_by_host_by_event_name",
			"memory_summary_by_user_by_event_name":
			if e.metricsRecorder != nil {
				dimension := "thread"
				switch strings.ToLower(strings.TrimSpace(tableName)) {
				case "memory_summary_by_account_by_event_name":
					dimension = "account"
				case "memory_summary_by_host_by_event_name":
					dimension = "host"
				case "memory_summary_by_user_by_event_name":
					dimension = "user"
				}
				e.metricsRecorder.ResetMemorySummaryDimension(dimension)
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "file_summary_by_event_name", "file_summary_by_instance":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetFileSummary()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "socket_summary_by_event_name", "socket_summary_by_instance":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetSocketSummary()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_statements_histogram_global":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStatementHistogramGlobal()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "events_statements_histogram_by_digest":
			if e.metricsRecorder != nil {
				e.metricsRecorder.ResetStatementHistogramByDigest()
			}
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
			}
			return
		case "setup_threads":
			err := fmt.Errorf("TRUNCATE TABLE is not permitted for performance_schema.setup_threads")
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
			return
		case "setup_consumers", "setup_instruments":
			err := fmt.Errorf("Invalid performance_schema usage: TRUNCATE TABLE is not permitted for performance_schema.%s", tableName)
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
			return
		case "log_status":
			err := fmt.Errorf("TRUNCATE TABLE is not permitted for performance_schema.log_status")
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
			return
		case "error_log":
			err := fmt.Errorf("TRUNCATE TABLE is not permitted for performance_schema.error_log")
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
			return
		}
	}
	if err := e.checkTablePrivilege(ctx, databaseName, tableName, "DROP"); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("TRUNCATE TABLE failed: %v", err)}
		return
	}
	if sessionForeignKeyChecksEnabled(ctx.Session) {
		if err := e.validateForeignKeyDependenciesBeforeTableTruncate(databaseName, tableName); err != nil {
			truncateErr := common.NewErrf(
				common.ErrTruncateIllegalFk,
				"Cannot truncate a table referenced in a foreign key constraint (%s)",
				nil,
				err,
			)
			ctx.Results <- &Result{
				Err:        truncateErr,
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("TRUNCATE TABLE failed: %v", truncateErr),
			}
			return
		}
	}
	if err := e.truncateTableImpl(ctx, databaseName, tableName); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("TRUNCATE TABLE failed: %v", err),
		}
		return
	}

	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_DDL,
		Message:    fmt.Sprintf("Table '%s' truncated successfully", tableName),
	}
}

// executeDBDDL 处理数据库级的DDL语句，如 CREATE DATABASE
func (e *XMySQLExecutor) executeDBDDL(stmt *sqlparser.DBDDL, session server.MySQLServerSession, results chan *Result) {
	// 创建执行上下文
	ctx := &ExecutionContext{
		Context:     context.Background(),
		statementId: 0,
		QueryId:     0,
		Session:     session,
		Results:     results,
		Cfg:         e.conf,
	}
	if err := e.prepareDDLImplicitCommit(session); err != nil {
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		return
	}

	switch stmt.Action {
	case "create":
		e.executeCreateDatabaseStatement(ctx, stmt)
	case "drop":
		e.executeDropDatabaseStatement(ctx, stmt)
	default:
		results <- &Result{
			Err:        newExecutorErrorf("ddl-action", ExecutionErrorCodeValidation, "", "", "", fmt.Errorf("unsupported database DDL action: %s", stmt.Action), "unsupported database DDL action"),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("Unsupported database DDL action: %s", stmt.Action),
		}
	}
}

// globalReadOnlyWriteBlockReason enforces the server-wide read_only variables
// for client DML and persistent DDL. Replication replay is deliberately
// exempted because source changes must still be applied on a read-only replica.
// MySQL permits operations on TEMPORARY tables and ANALYZE/OPTIMIZE even in
// read-only mode; those exceptions are kept here rather than in each DDL path.
func (e *XMySQLExecutor) globalReadOnlyWriteBlockReason(session server.MySQLServerSession, query, databaseName string) string {
	if e == nil || e.storageManager == nil {
		return ""
	}
	isDML := isReplicationDMLQuery(query)
	isDDL := isReadOnlyProtectedDDLQuery(query)
	if !isDML && !isDDL {
		return ""
	}
	if (isDML && isTemporaryTableDML(session, query, databaseName)) || (isDDL && isTemporaryTableDDL(session, query, databaseName)) {
		return ""
	}
	if session != nil && sessionBoolParam(session, "replication_replay") {
		return ""
	}
	sysVars := e.storageManager.GetSystemVariablesManager()
	if sysVars == nil {
		return ""
	}
	if value, err := sysVars.GetVariable("", "super_read_only", manager.GlobalScope); err == nil && sessionBoolValue(value) {
		return "The MySQL server is running with the --super-read-only option so it cannot execute this statement"
	}
	if sessionHasGlobalReadOnlyBypass(session) {
		return ""
	}
	value, err := sysVars.GetVariable("", "read_only", manager.GlobalScope)
	if err != nil || !sessionBoolValue(value) {
		return ""
	}
	return "The MySQL server is running with the --read-only option so it cannot execute this statement"
}

func isReadOnlyProtectedDDLQuery(query string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(query))
	trimmed = strings.TrimSpace(strings.TrimSuffix(trimmed, ";"))
	switch {
	case strings.HasPrefix(trimmed, "create temporary "),
		strings.HasPrefix(trimmed, "drop temporary "),
		strings.HasPrefix(trimmed, "analyze table "),
		strings.HasPrefix(trimmed, "optimize table "),
		strings.HasPrefix(trimmed, "flush status"):
		return false
	case strings.HasPrefix(trimmed, "create "),
		strings.HasPrefix(trimmed, "alter "),
		strings.HasPrefix(trimmed, "drop "),
		strings.HasPrefix(trimmed, "truncate "),
		strings.HasPrefix(trimmed, "rename "),
		strings.HasPrefix(trimmed, "repair "),
		strings.HasPrefix(trimmed, "install "),
		strings.HasPrefix(trimmed, "uninstall "):
		return true
	default:
		return false
	}
}

func isTemporaryTableDDL(session server.MySQLServerSession, query, databaseName string) bool {
	if session == nil {
		return false
	}
	trimmed := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "create temporary ") || strings.HasPrefix(lower, "drop temporary ") {
		return true
	}
	// DROP TABLE accepts multiple targets. Allow the statement only when every
	// target belongs to this session's temporary-table namespace; a mixed
	// temporary/persistent statement must remain protected by read_only.
	parsed, parseErr := sqlparser.ParseForExecution(trimmed)
	if parseErr != nil {
		return false
	}
	targets := make([]sqlparser.TableName, 0, 2)
	switch statement := parsed.AST.(type) {
	case *sqlparser.TableDDLStatement:
		targets = append(targets, statement.Targets...)
	case *sqlparser.AlterTable:
		// ALTER on a temporary table is rewritten to its physical binding
		// before dispatch; it does not need the read-only DDL exemption here.
		return false
	default:
		return false
	}
	if len(targets) == 0 {
		return false
	}
	for _, target := range targets {
		targetDB, targetTable := target.Qualifier.String(), target.Name.String()
		if targetDB == "" {
			targetDB = databaseName
		}
		if targetDB == "" || targetTable == "" || !isSessionTemporaryTable(session, targetDB, targetTable) {
			return false
		}
	}
	return true
}

func isSessionTemporaryTable(session server.MySQLServerSession, databaseName, tableName string) bool {
	if session == nil || databaseName == "" || tableName == "" {
		return false
	}
	if _, temporary := temporaryPhysicalTableName(session, databaseName, tableName); temporary {
		return true
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(tableName)), "__xmysql_tmp_") {
		_, temporary := temporaryMetadataTableName(session, databaseName, tableName)
		return temporary
	}
	return false
}

func sessionHasGlobalReadOnlyBypass(session server.MySQLServerSession) bool {
	if session == nil {
		return false
	}
	if privileges, ok := session.GetParamByName("global_privileges").([]common.PrivilegeType); ok {
		for _, privilege := range privileges {
			if privilege == common.SuperPriv || privilege == common.AllPriv {
				return true
			}
		}
	}
	if dynamicPrivileges, ok := session.GetParamByName("dynamic_privileges").([]string); ok {
		for _, privilege := range dynamicPrivileges {
			if strings.EqualFold(strings.TrimSpace(privilege), "CONNECTION_ADMIN") {
				return true
			}
		}
	}
	return false
}
