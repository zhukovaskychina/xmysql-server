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
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// executeCreateDatabaseStatement 执行 CREATE DATABASE
func (e *XMySQLExecutor) executeCreateDatabaseStatement(ctx *ExecutionContext, stmt *sqlparser.DBDDL) {
	logger.Debugf(" Executing CREATE DATABASE: %s", stmt.DBName)
	if err := e.checkDatabasePrivilege(ctx, stmt.DBName, "CREATE"); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("CREATE DATABASE failed: %v", err)}
		return
	}

	// 获取SchemaManager (需要从引擎中获取)
	// 这里需要添加SchemaManager到XMySQLExecutor结构体中
	// 暂时使用简化的实现

	// 解析CREATE DATABASE语句的选项
	charset := stmt.Charset
	collation := stmt.Collate
	ifNotExists := stmt.IfExists

	// 设置默认值
	if charset == "" {
		charset = "utf8mb4"
	}
	if collation == "" {
		collation = "utf8mb4_general_ci"
	}

	// 创建数据库目录和元数据
	if err := e.createDatabaseImpl(stmt.DBName, charset, collation, ifNotExists); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("CREATE DATABASE failed: %v", err),
		}
		return
	}

	// 返回成功结果
	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_DDL,
		Message:    fmt.Sprintf("Database '%s' created successfully", stmt.DBName),
	}

	logger.Infof(" CREATE DATABASE '%s' executed successfully", stmt.DBName)
}

// createDatabaseImpl 实际的数据库创建实现
func (e *XMySQLExecutor) createDatabaseImpl(dbName, charset, collation string, ifNotExists bool) error {
	// 1. 验证数据库名称
	if err := validateDatabaseName(dbName); err != nil {
		return newExecutorErrorf(
			"create-database",
			ExecutionErrorCodeValidation,
			"",
			"",
			"",
			err,
			"invalid database name '%s'",
			dbName,
		)
	}

	// 2. 获取数据目录
	dataDir := e.getDataDir()

	// 3. 构建数据库路径
	dbPath := filepath.Join(dataDir, dbName)

	// 4. 检查数据库是否已存在
	if _, err := e.metadataFileSystem().Stat(dbPath); err == nil {
		if ifNotExists {
			logger.Debugf("Database '%s' already exists, skipping creation due to IF NOT EXISTS", dbName)
			return nil
		}
		return NewExecutionErrorWithCause(
			"engine",
			"create-database",
			ExecutionErrorCodeValidation,
			"",
			"",
			"",
			0,
			fmt.Errorf("database '%s' already exists", dbName),
			"database already exists",
		)
	}

	// 5. 创建数据库目录
	if err := e.metadataFileSystem().MkdirAll(dbPath, 0755); err != nil {
		return NewExecutionErrorWithCause(
			"engine",
			"create-database",
			ExecutionErrorCodeStorageWriteFailure,
			"",
			"",
			"",
			0,
			err,
			fmt.Sprintf("failed to create database directory '%s'", dbPath),
		)
	}

	// 6. 创建数据库元数据文件 (db.opt)
	if err := e.createDatabaseMetadataFile(dbPath, charset, collation); err != nil {
		// 回滚：删除已创建的目录
		e.metadataFileSystem().RemoveAll(dbPath)
		return NewExecutionErrorWithCause(
			"engine",
			"create-database",
			ExecutionErrorCodeStorageWriteFailure,
			"",
			"",
			"",
			0,
			err,
			"failed to create database metadata",
		)
	}

	logger.Infof("📂 Created database directory: %s", dbPath)
	return nil
}

// validateDatabaseName 验证数据库名称
func validateDatabaseName(name string) error {
	// 1. 检查长度
	if len(name) == 0 {
		return NewExecutionErrorWithCause("engine", "validate-database-name", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("database name cannot be empty"), "database name cannot be empty")
	}
	if len(name) > 64 {
		return NewExecutionErrorWithCause("engine", "validate-database-name", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("database name too long (max 64 characters)"), "database name too long (max 64 characters)")
	}

	// 2. 检查字符合法性 (MySQL标准)
	for i, char := range name {
		if !((char >= 'a' && char <= 'z') ||
			(char >= 'A' && char <= 'Z') ||
			(char >= '0' && char <= '9') ||
			char == '_' || char == '$') {
			return NewExecutionErrorWithCause(
				"engine",
				"validate-database-name",
				ExecutionErrorCodeValidation,
				"",
				"",
				"",
				0,
				fmt.Errorf("database name contains invalid character at position %d: '%c'", i, char),
				"database name contains invalid character",
			)
		}
	}

	// 3. 检查是否以数字开头
	if name[0] >= '0' && name[0] <= '9' {
		return NewExecutionErrorWithCause("engine", "validate-database-name", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("database name cannot start with a number"), "database name cannot start with a number")
	}

	// 4. 检查保留字
	reservedWords := []string{
		"information_schema", "mysql", "performance_schema", "sys",
	}
	lowerName := strings.ToLower(name)
	for _, reserved := range reservedWords {
		if lowerName == reserved {
			return NewExecutionErrorWithCause("engine", "validate-database-name", ExecutionErrorCodeValidation, "", "", "", 0,
				fmt.Errorf("'%s' is a reserved database name", name), "database name is reserved")
		}
	}

	return nil
}

// createDatabaseMetadataFile 创建数据库元数据文件
func (e *XMySQLExecutor) createDatabaseMetadataFile(dbPath, charset, collation string) error {
	// 创建 db.opt 文件 (MySQL兼容格式)
	dbOptPath := filepath.Join(dbPath, "db.opt")
	dbOptContent := fmt.Sprintf("default-character-set=%s\ndefault-collation=%s\n", charset, collation)

	if err := e.metadataRepo().WriteFile(dbOptPath, []byte(dbOptContent)); err != nil {
		return NewExecutionErrorWithCause(
			"engine",
			"create-database-metadata-file",
			ExecutionErrorCodeStorageWriteFailure,
			"",
			"",
			"",
			0,
			err,
			"failed to create db.opt file",
		)
	}

	logger.Debugf(" Created database metadata file: %s", dbOptPath)
	return nil
}

// getCreateTableName 返回 CREATE TABLE 解析出的表名与库名。parser 将 CREATE TABLE 的表名放在 NewName，不是 Table。
func getCreateTableName(stmt *sqlparser.DDL) (tableName, dbQualifier string) {
	if stmt.Action == sqlparser.CreateStr {
		return stmt.NewName.Name.String(), stmt.NewName.Qualifier.String()
	}
	return stmt.Table.Name.String(), stmt.Table.Qualifier.String()
}

// executeCreateTableStatement 执行 CREATE TABLE
func (e *XMySQLExecutor) executeCreateTableStatement(ctx *ExecutionContext, databaseName string, stmt *sqlparser.DDL) {
	tableName, qualifier := getCreateTableName(stmt)
	logger.Debugf(" Executing CREATE TABLE: %s", tableName)
	logger.Debugf(" [executeCreateTableStatement] DDL语句详细信息:")
	logger.Debugf("   - Action: %s", stmt.Action)
	logger.Debugf("   - Table.Name: '%s'", stmt.Table.Name.String())
	logger.Debugf("   - Table.Qualifier: '%s'", stmt.Table.Qualifier.String())
	logger.Debugf("   - NewName: '%s'", stmt.NewName.Name.String())
	logger.Debugf("   - IfExists: %v", stmt.IfExists)
	logger.Debugf("   - TableSpec: %v", stmt.TableSpec != nil)

	// 1. 获取当前数据库名称（会话库优先；若表名带库限定符则用限定符）
	currentDB := databaseName
	if qualifier != "" {
		currentDB = qualifier
	}
	if currentDB == "" {
		ctx.Results <- &Result{
			Err:        NewExecutionErrorWithCause("engine", "execute-create-table", ExecutionErrorCodeMetadataMissing, "", "", "", 0, fmt.Errorf("no database selected"), "no database selected"),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    "CREATE TABLE failed: no database selected",
		}
		return
	}
	temporaryCreate := false
	if ctx != nil && ctx.Session != nil {
		temporaryCreate, _ = ctx.Session.GetParamByName(temporaryTableCreatePrivilegeBypassParam).(bool)
	}
	if !temporaryCreate {
		if err := e.checkDatabasePrivilege(ctx, currentDB, "CREATE"); err != nil {
			ctx.Results <- &Result{
				Err:        err,
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("CREATE TABLE failed: %v", err),
			}
			return
		}
	}

	// 2. 验证数据库是否存在
	if err := e.validateDatabaseExists(currentDB); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("CREATE TABLE failed: %v", err),
		}
		return
	}

	// 3. 表名非空校验（CREATE 时表名在 NewName 中）
	if tableName == "" {
		ctx.Results <- &Result{
			Err:        NewExecutionErrorWithCause("engine", "execute-create-table", ExecutionErrorCodeValidation, currentDB, "", "", 0, fmt.Errorf("table name cannot be empty"), "table name cannot be empty"),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    "CREATE TABLE failed: table name cannot be empty",
		}
		return
	}

	// 4. 检查表是否已存在
	if exists, err := e.checkTableExists(currentDB, tableName); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("CREATE TABLE failed: %v", err),
		}
		return
	} else if exists {
		if stmt.IfExists {
			// IF NOT EXISTS 场景：表文件已存在时仅跳过建表，但需补齐存储映射，避免重播/重启后 miss。
			// createTableStorageMapping 已支持幂等：映射存在则成功返回，缺失则补建。
			if err := e.createTableStorageMapping(currentDB, tableName, ctx.RawQuery); err != nil {
				ctx.Results <- &Result{
					Err:        err,
					ResultType: common.RESULT_TYPE_DDL,
					Message:    fmt.Sprintf("CREATE TABLE failed: %v", err),
				}
				return
			}
			logger.Debugf("Table '%s.%s' already exists, skipping creation due to IF NOT EXISTS", currentDB, tableName)
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' already exists", tableName),
			}
			return
		} else {
			ctx.Results <- &Result{
				Err:        fmt.Errorf("table '%s' already exists", tableName),
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("CREATE TABLE failed: table '%s' already exists", tableName),
			}
			return
		}
	}

	// 5. 创建表实现
	rawQuery := ""
	if ctx != nil {
		rawQuery = ctx.RawQuery
	}
	if err := e.checkCreateForeignKeyPrivileges(ctx, currentDB, stmt, rawQuery); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("CREATE TABLE failed: %v", err),
		}
		return
	}
	if sessionForeignKeyChecksEnabled(ctx.Session) {
		if err := e.validateCreateTableForeignKeys(currentDB, stmt, rawQuery); err != nil {
			ctx.Results <- &Result{
				Err:        err,
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("CREATE TABLE failed: %v", err),
			}
			return
		}
	}
	if err := e.createTableImpl(currentDB, tableName, stmt, rawQuery); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("CREATE TABLE failed: %v", err),
		}
		return
	}

	// 6. 创建表存储映射
	if err := e.createTableStorageMapping(currentDB, tableName, rawQuery); err != nil {
		// 回滚：删除已创建的表文件
		e.dropTableImpl(currentDB, tableName)
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("CREATE TABLE failed: %v", err),
		}
		return
	}
	if err := e.initializeCreateTableAutoIncrement(currentDB, tableName, rawQuery); err != nil {
		e.dropTableImpl(currentDB, tableName)
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("CREATE TABLE failed: %v", err)}
		return
	}
	if descriptor, _, partitioned, err := parsePartitionedCreate(rawQuery); partitioned {
		if err != nil {
			e.dropTableImpl(currentDB, tableName)
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("CREATE TABLE failed: %v", err)}
			return
		}
		if err := e.persistPartitionMetadata(currentDB, tableName, descriptor); err != nil {
			e.dropTableImpl(currentDB, tableName)
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("CREATE TABLE failed: %v", err)}
			return
		}
	}

	// 7. 返回成功结果
	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_DDL,
		Message:    fmt.Sprintf("Table '%s' created successfully", tableName),
	}

	logger.Infof(" CREATE TABLE '%s.%s' executed successfully", currentDB, tableName)
}

// checkCreateForeignKeyPrivileges enforces the MySQL REFERENCES privilege on
// every existing parent table. A self-reference is checked by CREATE's
// database-level CREATE privilege because the parent table does not exist yet.
func (e *XMySQLExecutor) checkCreateForeignKeyPrivileges(ctx *ExecutionContext, databaseName string, stmt *sqlparser.DDL, rawQuery string) error {
	if e == nil || stmt == nil || ctx == nil {
		return nil
	}
	foreignKeys := parseTableForeignKeys(stmt.TableSpec)
	if len(foreignKeys) == 0 && strings.TrimSpace(rawQuery) != "" {
		foreignKeys = parseCreateTableForeignKeysFallback(rawQuery)
	}
	newTableName := stmt.NewName.Name.String()
	for _, foreignKey := range foreignKeys {
		if foreignKey == nil {
			continue
		}
		refSchema := foreignKeyReferencedSchema(foreignKey, databaseName)
		refTable := strings.Trim(strings.TrimSpace(fmt.Sprint(foreignKey["ref_table"])), "`")
		if refTable == "" || refTable == "<nil>" {
			continue
		}
		if strings.EqualFold(refSchema, databaseName) && strings.EqualFold(refTable, newTableName) {
			continue
		}
		if err := e.checkTablePrivilege(ctx, refSchema, refTable, "REFERENCES"); err != nil {
			name := strings.Trim(strings.TrimSpace(fmt.Sprint(foreignKey["name"])), "`")
			if name == "" || name == "<nil>" {
				name = "foreign key"
			}
			return fmt.Errorf("cannot create %s: %w", name, err)
		}
	}
	return nil
}

// checkAlterForeignKeyPrivileges covers ALTER TABLE ... ADD FOREIGN KEY,
// including self-references where the parent table already exists.
func (e *XMySQLExecutor) checkAlterForeignKeyPrivileges(ctx *ExecutionContext, databaseName, query string) error {
	if e == nil || ctx == nil {
		return nil
	}
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return nil
	}
	statement, ok := parsed.AST.(*sqlparser.AlterTable)
	if !ok {
		return nil
	}
	for _, operation := range statement.Operations {
		if operation.Kind != sqlparser.AlterOperationAddConstraint || !strings.EqualFold(operation.ConstraintType, "foreign") {
			continue
		}
		refSchema := strings.TrimSpace(operation.ReferencedSchema)
		if refSchema == "" {
			refSchema = databaseName
		}
		refTable := strings.Trim(strings.TrimSpace(operation.ReferencedTable), "`")
		if refTable == "" {
			continue
		}
		if err := e.checkTablePrivilege(ctx, refSchema, refTable, "REFERENCES"); err != nil {
			constraint := strings.Trim(strings.TrimSpace(operation.Name), "`")
			if constraint == "" {
				constraint = "foreign key"
			}
			return fmt.Errorf("cannot add %s: %w", constraint, err)
		}
	}
	return nil
}

// validateCreateTableForeignKeys checks the parent-side index contract before
// CREATE TABLE publishes any metadata. The session switch intentionally skips
// this validation when FOREIGN_KEY_CHECKS=0, matching the import/rebuild use
// case supported by the runtime path.
func (e *XMySQLExecutor) validateCreateTableForeignKeys(databaseName string, stmt *sqlparser.DDL, rawQuery string) error {
	if e == nil || stmt == nil {
		return nil
	}
	if err := validateForeignKeyReferentialActions(rawQuery); err != nil {
		return err
	}
	foreignKeys := parseTableForeignKeys(stmt.TableSpec)
	if len(foreignKeys) == 0 && strings.TrimSpace(rawQuery) != "" {
		foreignKeys = parseCreateTableForeignKeysFallback(rawQuery)
	}
	childColumns := e.parseTableColumns(stmt.TableSpec)
	if len(childColumns) == 0 && strings.TrimSpace(rawQuery) != "" {
		childColumns = parseCreateTableColumnsFallback(rawQuery)
	}
	childColumnValues := make([]interface{}, 0, len(childColumns))
	for _, column := range childColumns {
		childColumnValues = append(childColumnValues, column)
	}
	childTableInfo := map[string]interface{}{"columns": childColumnValues}
	seenConstraintNames := make(map[string]struct{}, len(foreignKeys))
	for ordinal, foreignKey := range foreignKeys {
		if foreignKey == nil {
			continue
		}
		refSchema := foreignKeyReferencedSchema(foreignKey, databaseName)
		refTable := strings.Trim(strings.TrimSpace(fmt.Sprint(foreignKey["ref_table"])), "`")
		name := strings.Trim(strings.TrimSpace(fmt.Sprint(foreignKey["name"])), "`")
		if name == "" || name == "<nil>" {
			name = fmt.Sprintf("FOREIGN_KEY_%d", ordinal+1)
		}
		nameKey := strings.ToLower(strings.TrimSpace(name))
		if _, seen := seenConstraintNames[nameKey]; seen {
			return fmt.Errorf("duplicate foreign key constraint '%s' in schema '%s'", name, databaseName)
		}
		seenConstraintNames[nameKey] = struct{}{}
		constraintExists, err := e.foreignKeyConstraintNameExists(databaseName, stmt.NewName.Name.String(), name)
		if err != nil {
			return fmt.Errorf("check foreign key constraint '%s': %w", name, err)
		}
		if constraintExists {
			return fmt.Errorf("duplicate foreign key constraint '%s' in schema '%s'", name, databaseName)
		}
		if refTable == "" || refTable == "<nil>" {
			return fmt.Errorf("cannot add foreign key '%s': referenced table is empty", name)
		}
		if _, err := e.metadataFileSystem().Stat(filepath.Join(e.getDataDir(), refSchema, refTable+".frm")); err != nil {
			if strings.EqualFold(refSchema, databaseName) && strings.EqualFold(refTable, stmt.NewName.Name.String()) {
				if err := e.validateSelfReferentialForeignKey(stmt, childTableInfo, foreignKey); err != nil {
					return fmt.Errorf("cannot add foreign key '%s': %w", name, err)
				}
				continue
			}
			return fmt.Errorf("cannot add foreign key '%s': referenced table '%s.%s' does not exist", name, refSchema, refTable)
		}
		if err := e.validateReferencedForeignKeyIndex(refSchema, refTable, foreignKey["ref_columns"]); err != nil {
			return fmt.Errorf("cannot add foreign key '%s': %w", name, err)
		}
		if err := e.validateForeignKeyColumnTypes(childTableInfo, metadataIdentifierList(foreignKey["columns"]), refSchema, refTable, metadataIdentifierList(foreignKey["ref_columns"])); err != nil {
			return fmt.Errorf("cannot add foreign key '%s': %w", name, err)
		}
		if err := validateForeignKeySetNullColumns(childTableInfo, metadataIdentifierList(foreignKey["columns"]), fmt.Sprint(foreignKey["on_delete"]), fmt.Sprint(foreignKey["on_update"])); err != nil {
			return fmt.Errorf("cannot add foreign key '%s': %w", name, err)
		}
	}
	return nil
}

func (e *XMySQLExecutor) validateSelfReferentialForeignKey(stmt *sqlparser.DDL, childTableInfo map[string]interface{}, foreignKey map[string]interface{}) error {
	if e == nil || stmt == nil {
		return fmt.Errorf("executor or table definition is nil")
	}
	localColumns := metadataIdentifierList(foreignKey["columns"])
	referencedColumns := metadataIdentifierList(foreignKey["ref_columns"])
	if len(localColumns) == 0 || len(localColumns) != len(referencedColumns) {
		return fmt.Errorf("foreign key column count does not match referenced column count")
	}
	columns, _ := childTableInfo["columns"].([]interface{})
	findColumn := func(name string) map[string]interface{} {
		for _, raw := range columns {
			column, ok := raw.(map[string]interface{})
			if ok && strings.EqualFold(strings.TrimSpace(fmt.Sprint(column["name"])), strings.TrimSpace(name)) {
				return column
			}
		}
		return nil
	}
	for index, localName := range localColumns {
		local := findColumn(localName)
		referenced := findColumn(referencedColumns[index])
		if local == nil {
			return fmt.Errorf("foreign key column '%s' does not exist", localName)
		}
		if referenced == nil {
			return fmt.Errorf("referenced column '%s' does not exist", referencedColumns[index])
		}
		if !strings.EqualFold(fmt.Sprint(local["type"]), fmt.Sprint(referenced["type"])) ||
			fmt.Sprint(local["unsigned"]) != fmt.Sprint(referenced["unsigned"]) {
			return fmt.Errorf("foreign key columns '%s' and '%s' have incompatible types", localName, referencedColumns[index])
		}
	}
	indexes := e.parseTableIndexes(stmt.TableSpec)
	for _, raw := range columns {
		column, ok := raw.(map[string]interface{})
		if !ok || (!boolValueFromMap(column, "primary") && !boolValueFromMap(column, "unique")) || len(referencedColumns) != 1 || !strings.EqualFold(fmt.Sprint(column["name"]), referencedColumns[0]) {
			continue
		}
		return nil
	}
	for _, index := range indexes {
		indexColumns := metadataIdentifierList(index["columns"])
		if len(indexColumns) < len(referencedColumns) {
			continue
		}
		covered := true
		for position, column := range referencedColumns {
			if !strings.EqualFold(indexColumns[position], column) {
				covered = false
				break
			}
		}
		if covered {
			return nil
		}
	}
	return fmt.Errorf("there is no index in the referenced table where the referenced columns are the first columns")
}

func (e *XMySQLExecutor) initializeCreateTableAutoIncrement(schemaName, tableName, rawQuery string) error {
	requestedText, found := scanAutoIncrementValue(rawQuery)
	if !found {
		return nil
	}
	requested, err := strconv.ParseUint(requestedText, 10, 64)
	if err != nil || requested == 0 {
		return fmt.Errorf("invalid AUTO_INCREMENT value %q", requestedText)
	}
	tableInfo, err := e.metadataRepo().ReadTableMetadata(filepath.Join(e.getDataDir(), schemaName, tableName+".frm"))
	if err != nil {
		return err
	}
	columns, _ := tableInfo["columns"].([]interface{})
	for _, rawColumn := range columns {
		column, ok := rawColumn.(map[string]interface{})
		if !ok {
			continue
		}
		autoIncrement, _ := column["auto_increment"].(bool)
		if !autoIncrement {
			continue
		}
		return observeAutoIncrementValue(e.getDataDir(), schemaName, tableName, fmt.Sprint(column["name"]), requested-1)
	}
	return fmt.Errorf("table '%s' does not have an AUTO_INCREMENT column", tableName)
}

// createTableStorageMapping 创建表存储映射
func (e *XMySQLExecutor) createTableStorageMapping(dbName, tableName string, rawQuery ...string) error {
	logger.Debugf("createTableStorageMapping start: dbName=%q tableName=%q", dbName, tableName)

	// 获取存储管理器
	storageManager := e.storageManager
	if storageManager == nil {
		return NewExecutionErrorWithCause("engine", "create-table-storage-mapping", ExecutionErrorCodeStorageMissing, dbName, tableName, "", 0,
			fmt.Errorf("storage manager not available"), "storage manager not available")
	}

	// A CREATE TABLE ... TABLESPACE name attaches to an existing general
	// tablespace. Without that option the engine keeps the historical
	// file-per-table mapping and owns the generated space.
	spaceName := fmt.Sprintf("%s/%s", dbName, tableName)
	ownsTablespace := true
	if len(rawQuery) > 0 {
		if requested := tableOptionTablespace(rawQuery[0]); requested != "" {
			spaceName = requested
			ownsTablespace = false
		}
	}
	var handle *manager.TablespaceHandle
	var err error
	if ownsTablespace {
		handle, err = storageManager.CreateTablespace(spaceName)
	} else {
		handle, err = storageManager.GetTablespace(spaceName)
		if err != nil {
			return NewExecutionErrorWithCause("engine", "create-table-storage-mapping", ExecutionErrorCodeStorageReadFailure,
				dbName, tableName, "", 0, err, fmt.Sprintf("general tablespace %s does not exist", spaceName))
		}
	}
	if err != nil {
		if isTablespaceAlreadyExistsError(err) {
			handle, err = storageManager.GetTablespace(spaceName)
		}
		if err != nil {
			return NewExecutionErrorWithCause("engine", "create-table-storage-mapping", ExecutionErrorCodeStorageWriteFailure,
				dbName, tableName, "", 0, err, "failed to create tablespace")
		}
	}

	// 获取表存储映射管理器
	tableStorageManager := e.tableStorageManager
	if tableStorageManager == nil {
		return NewExecutionErrorWithCause("engine", "create-table-storage-mapping", ExecutionErrorCodeMetadataMissing, dbName, tableName, "", 0,
			fmt.Errorf("table storage manager not available"), "table storage manager not available")
	}

	// 创建表存储信息
	info := &manager.TableStorageInfo{
		SchemaName:     dbName,
		TableName:      tableName,
		SpaceID:        handle.SpaceID,
		RootPageNo:     3, // 默认根页面号
		IndexPageNo:    3, // 默认索引页面号
		DataSegmentID:  handle.DataSegmentID,
		Type:           manager.TableTypeUser,
		TablespaceName: spaceName,
		OwnsTablespace: ownsTablespace,
	}
	if !ownsTablespace {
		// A general tablespace can hold multiple clustered trees. Page 3 is not
		// a safe shared default; the B+Tree manager must allocate a fresh root.
		info.RootPageNo = 0
		info.IndexPageNo = 0
	}

	logger.Debugf("createTableStorageMapping prepared info: key=%s spaceID=%d dataSegmentID=%d",
		spaceName, info.SpaceID, info.DataSegmentID)

	// 注册表存储信息（若已注册则视为成功，兼容 IF NOT EXISTS / 重试）
	if err := tableStorageManager.RegisterTable(context.Background(), info); err != nil {
		if isTableStorageAlreadyRegisteredError(err) {
			logger.Infof("Table storage already registered: %s.%s, refreshing mapping to current tablespace", dbName, tableName)
			if replaceErr := tableStorageManager.ReplaceTableStorage(context.Background(), info); replaceErr != nil {
				return NewExecutionErrorWithCause(
					"engine",
					"create-table-storage-mapping",
					ExecutionErrorCodeStorageWriteFailure,
					dbName,
					tableName,
					"",
					0,
					replaceErr,
					"failed to refresh table storage mapping",
				)
			}
			allTables := tableStorageManager.ListAllTables()
			if _, ok := allTables[fmt.Sprintf("%s.%s", dbName, tableName)]; ok {
				logger.Infof(" Existing mapping confirmed for key=%s.%s", dbName, tableName)
			} else {
				logger.Warnf(" Mapping check: key=%s.%s not found after register-already error", dbName, tableName)
			}
			if persistErr := persistTableStorageIdentityIfPresent(e.getDataDir(), info); persistErr != nil {
				return NewExecutionErrorWithCause(
					"engine",
					"create-table-storage-mapping",
					ExecutionErrorCodeStorageWriteFailure,
					dbName,
					tableName,
					"",
					0,
					persistErr,
					"failed to persist table storage identity",
				)
			}
			return nil
		}
		return NewExecutionErrorWithCause(
			"engine",
			"create-table-storage-mapping",
			ExecutionErrorCodeStorageWriteFailure,
			dbName,
			tableName,
			"",
			0,
			err,
			"failed to register table storage",
		)
	}
	if err := persistTableStorageIdentityIfPresent(e.getDataDir(), info); err != nil {
		return NewExecutionErrorWithCause(
			"engine",
			"create-table-storage-mapping",
			ExecutionErrorCodeStorageWriteFailure,
			dbName,
			tableName,
			"",
			0,
			err,
			"failed to persist table storage identity",
		)
	}

	logger.Debugf("createTableStorageMapping completed: db=%q table=%q spaceID=%d", dbName, tableName, handle.SpaceID)
	return nil
}

func isTablespaceAlreadyExistsError(err error) bool {
	return errors.Is(err, manager.ErrTablespaceExists)
}

func persistTableStorageIdentityIfPresent(dataDir string, info *manager.TableStorageInfo) error {
	if strings.TrimSpace(dataDir) == "" || info == nil {
		return nil
	}
	path := filepath.Join(dataDir, info.SchemaName, info.TableName+".frm")
	if _, err := NewFileMetadataFS().Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return persistTableStorageIdentity(dataDir, info)
}

func isTableStorageAlreadyRegisteredError(err error) bool {
	return errors.Is(err, manager.ErrTableStorageAlreadyRegistered)
}

func (e *XMySQLExecutor) truncateTableImpl(ctx *ExecutionContext, databaseName, tableName string) error {
	if err := clearAutoIncrementTable(e.getDataDir(), databaseName, tableName); err != nil {
		return fmt.Errorf("clear auto increment state failed: %v", err)
	}
	if err := validateDatabaseName(databaseName); err != nil {
		return newExecutorErrorf(
			"truncate-table",
			ExecutionErrorCodeValidation,
			databaseName,
			tableName,
			"",
			err,
			"invalid database name '%s'",
			databaseName,
		)
	}
	if err := e.validateDatabaseExists(databaseName); err != nil {
		return err
	}
	exists, err := e.checkTableExists(databaseName, tableName)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("table '%s.%s' does not exist", databaseName, tableName)
	}
	if e.storageManager == nil {
		return fmt.Errorf("storage manager not available")
	}
	if e.tableStorageManager == nil {
		return fmt.Errorf("table storage manager not available")
	}

	// A physical tablespace rebuild is not safe while a client query may still
	// hold a page/index handle. In particular, Windows rejects deleting the
	// .ibd file while those handles are live. Allocate a fresh empty clustered
	// index root inside the existing tablespace instead. This preserves the
	// table definition and tablespace identity, while clearing all rows in one
	// metadata operation. The auto-increment state was cleared above.
	info, err := e.tableStorageManager.GetTableStorageInfo(databaseName, tableName)
	if err != nil || info == nil {
		return fmt.Errorf("get table storage info during truncate failed: %v", err)
	}
	if err := clearBTreeSidecarForSpace(e.getDataDir(), info.SpaceID); err != nil {
		return fmt.Errorf("clear B+Tree sidecar records failed: %v", err)
	}
	resetContext := context.Background()
	if ctx != nil && ctx.Context != nil {
		resetContext = ctx.Context
	}
	rootPageNo, err := e.tableStorageManager.ResetTableBTree(resetContext, databaseName, tableName)
	if err != nil {
		return fmt.Errorf("reset btree during truncate failed: %v", err)
	}
	updatedInfo, infoErr := e.tableStorageManager.GetTableStorageInfo(databaseName, tableName)
	if infoErr != nil {
		return fmt.Errorf("reload truncated table storage info failed: %v", infoErr)
	}
	if err := persistTableStorageIdentity(e.getDataDir(), updatedInfo); err != nil {
		return fmt.Errorf("persist truncated table identity failed: %v", err)
	}

	logger.Infof("TRUNCATE TABLE '%s.%s' reset clustered-index root to page %d", databaseName, tableName, rootPageNo)
	return nil
}

func persistTableStorageIdentity(dataDir string, info *manager.TableStorageInfo) error {
	if strings.TrimSpace(dataDir) == "" || info == nil {
		return nil
	}
	path := filepath.Join(dataDir, info.SchemaName, info.TableName+".frm")
	return persistClusteredIdentity(path, info, true)
}

// The clustered root stays fixed during normal inserts and splits. Never
// truncate the live .frm on the read or DML path. Keep unrelated JSON values
// as raw messages so 64-bit metadata does not round through float64.
func persistClusteredIdentity(path string, info *manager.TableStorageInfo, includeAttachment bool) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read table metadata: %w", err)
	}
	var definition map[string]json.RawMessage
	if err := json.Unmarshal(raw, &definition); err != nil {
		return fmt.Errorf("decode table metadata: %w", err)
	}
	if definition == nil {
		return fmt.Errorf("empty table metadata for %s", path)
	}
	changed := false
	set := func(k, v string) {
		if string(definition[k]) != v {
			definition[k] = json.RawMessage(v)
			changed = true
		}
	}
	set("storage_root_page", strconv.FormatUint(uint64(info.RootPageNo), 10))
	set("storage_space_id", strconv.FormatUint(uint64(info.SpaceID), 10))
	if includeAttachment {
		if strings.TrimSpace(info.TablespaceName) != "" {
			name, err := json.Marshal(info.TablespaceName)
			if err != nil {
				return err
			}
			set("tablespace_name", string(name))
		}
		set("owns_tablespace", strconv.FormatBool(info.OwnsTablespace))
	}
	if !changed {
		return nil
	}
	encoded, err := json.MarshalIndent(definition, "", "  ")
	if err != nil {
		return fmt.Errorf("encode table metadata: %w", err)
	}
	if err := writeMetadataFileAtomic(path, encoded); err != nil {
		return fmt.Errorf("write table metadata: %w", err)
	}
	return nil
}

func cloneTablePartitioning(input map[string]interface{}) map[string]interface{} {
	if input == nil {
		return nil
	}
	result := make(map[string]interface{}, len(input))
	for key, value := range input {
		result[key] = value
	}
	return result
}

// executeDropTableStatement 执行 DROP TABLE
func (e *XMySQLExecutor) executeDropTableStatement(ctx *ExecutionContext, currentDB string, stmt *sqlparser.DDL, mysqlSession server.MySQLServerSession) {
	logger.Debugf("🗑️ Executing DROP TABLE: %s", stmt.Table.Name.String())

	// 1. 解析表名和数据库名
	tableName := stmt.Table.Name.String()
	databaseName := stmt.Table.Qualifier.String()
	if databaseName == "" {
		databaseName = currentDB
	}

	if tableName == "" {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("table name cannot be empty"),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    "DROP TABLE failed: table name cannot be empty",
		}
		return
	}

	// 2. 如果没有指定数据库，需要有当前数据库上下文
	if databaseName == "" {
		// 这里应该从会话中获取当前数据库，暂时使用默认逻辑
		ctx.Results <- &Result{
			Err:        fmt.Errorf("no database selected"),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    "DROP TABLE failed: no database selected",
		}
		return
	}
	if err := e.checkTablePrivilege(ctx, databaseName, tableName, "DROP"); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("DROP TABLE failed: %v", err),
		}
		return
	}

	// 3. 验证数据库是否存在
	if err := e.validateDatabaseExists(databaseName); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("DROP TABLE failed: %v", err),
		}
		return
	}

	// 4. 检查表是否存在
	exists, err := e.checkTableExists(databaseName, tableName)
	if err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("DROP TABLE failed: %v", err),
		}
		return
	}

	if !exists {
		if stmt.IfExists {
			logger.Debugf("Table '%s.%s' does not exist, skipping drop due to IF EXISTS", databaseName, tableName)
			ctx.Results <- &Result{
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("Table '%s' does not exist", tableName),
			}
			return
		} else {
			ctx.Results <- &Result{
				Err:        fmt.Errorf("table '%s' does not exist", tableName),
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("DROP TABLE failed: table '%s' does not exist", tableName),
			}
			return
		}
	}
	if sessionForeignKeyChecksEnabled(mysqlSession) {
		if err := e.validateForeignKeyDependenciesBeforeTableDrop(databaseName, tableName); err != nil {
			ctx.Results <- &Result{
				Err:        err,
				ResultType: common.RESULT_TYPE_DDL,
				Message:    fmt.Sprintf("DROP TABLE failed: %v", err),
			}
			return
		}
	}
	if dependency := e.findStoredObjectTableDependency(databaseName, tableName); dependency != "" {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("cannot drop table '%s.%s': it is referenced by %s", databaseName, tableName, dependency),
			ResultType: common.RESULT_TYPE_DDL,
			Message:    "DROP TABLE failed: stored object dependency exists",
		}
		return
	}

	// 5. 删除表实现
	if err := e.dropTableImpl(databaseName, tableName); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("DROP TABLE failed: %v", err),
		}
		return
	}

	// 6. 返回成功结果
	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_DDL,
		Message:    fmt.Sprintf("Table '%s' dropped successfully", tableName),
	}

	logger.Infof(" DROP TABLE '%s.%s' executed successfully", databaseName, tableName)
}

// executeDropDatabaseStatement 执行 DROP DATABASE
func (e *XMySQLExecutor) executeDropDatabaseStatement(ctx *ExecutionContext, stmt *sqlparser.DBDDL) {
	logger.Debugf("🗑️ Executing DROP DATABASE: %s", stmt.DBName)
	if err := e.checkDatabasePrivilege(ctx, stmt.DBName, "DROP"); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("DROP DATABASE failed: %v", err)}
		return
	}
	// DROP DATABASE is database-wide DDL. Acquire every currently managed
	// table in a deterministic order so another session's transaction-scoped
	// metadata lease cannot be bypassed by removing the database directory.
	releaseDatabaseLocks, err := e.acquireDatabaseDDLTableLocks(ctx, ctx.Session, stmt.DBName)
	if err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("DROP DATABASE failed: %v", err)}
		return
	}
	defer releaseDatabaseLocks()

	// 解析DROP DATABASE语句的选项
	ifExists := stmt.IfExists

	// 删除数据库
	if err := e.dropDatabaseImpl(stmt.DBName, ifExists); err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_DDL,
			Message:    fmt.Sprintf("DROP DATABASE failed: %v", err),
		}
		return
	}

	// 返回成功结果
	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_DDL,
		Message:    fmt.Sprintf("Database '%s' dropped successfully", stmt.DBName),
	}

	logger.Infof(" DROP DATABASE '%s' executed successfully", stmt.DBName)
}

// dropDatabaseImpl 实际的数据库删除实现
func (e *XMySQLExecutor) dropDatabaseImpl(dbName string, ifExists bool) error {
	// 1. 检查是否为系统数据库
	if isSystemDatabase(dbName) {
		return fmt.Errorf("cannot drop system database '%s'", dbName)
	}

	// 2. 获取数据目录并检查数据库是否存在。
	dataDir := e.getDataDir()
	dbPath := filepath.Join(dataDir, dbName)
	if _, err := e.metadataFileSystem().Stat(dbPath); os.IsNotExist(err) {
		if ifExists {
			logger.Debugf("Database '%s' does not exist, skipping drop due to IF EXISTS", dbName)
			return nil
		}
		return fmt.Errorf("database '%s' does not exist", dbName)
	} else if err != nil {
		return fmt.Errorf("failed to inspect database directory '%s': %w", dbPath, err)
	}

	if err := clearAutoIncrementDatabase(dataDir, dbName); err != nil {
		return fmt.Errorf("clear auto increment state failed: %v", err)
	}

	if e.tableStorageManager != nil {
		if err := e.tableStorageManager.CloseBTreeManagers(); err != nil {
			return fmt.Errorf("close table btree managers failed: %v", err)
		}
		for _, info := range e.tableStorageManager.ListAllTables() {
			if strings.EqualFold(info.SchemaName, dbName) {
				// Close and remove the managed tablespace before deleting the
				// database directory. On Windows an open IBD handle makes
				// DROP DATABASE fail even though the metadata mapping is gone.
				if e.storageManager != nil && info.SpaceID != 0 && info.OwnsTablespace {
					var deleteErr error
					for attempt := 0; attempt < 50; attempt++ {
						deleteErr = e.storageManager.DeleteSpace(info.SpaceID)
						if deleteErr == nil {
							break
						}
						// Windows can briefly retain an IBD handle after the last
						// statement releases its cursor. Match DROP TABLE's bounded
						// retry window before reporting a real cleanup failure.
						time.Sleep(20 * time.Millisecond)
					}
					if deleteErr != nil {
						return fmt.Errorf("delete tablespace %d failed: %v", info.SpaceID, deleteErr)
					}
				}
				if err := clearBTreeSidecarForSpace(dataDir, info.SpaceID); err != nil {
					return fmt.Errorf("clear B+Tree sidecar records failed: %v", err)
				}
				if err := e.tableStorageManager.UnregisterTable(info.SchemaName, info.TableName); err != nil {
					return fmt.Errorf("unregister table storage failed: %v", err)
				}
			}
		}
	}

	// 3. 删除数据库目录
	if err := e.metadataFileSystem().RemoveAll(dbPath); err != nil {
		return fmt.Errorf("failed to remove database directory '%s': %v", dbPath, err)
	}

	logger.Infof("📂 Removed database directory: %s", dbPath)
	return nil
}

// isSystemDatabase 检查是否为系统数据库
func isSystemDatabase(name string) bool {
	systemDatabases := []string{
		"information_schema",
		"mysql",
		"performance_schema",
		"sys",
	}

	lowerName := strings.ToLower(name)
	for _, sysDB := range systemDatabases {
		if lowerName == sysDB {
			return true
		}
	}
	return false
}

// virtualUserDatabases 在 INFORMATION_SCHEMA.SCHEMATA 中展示、但可能尚未在磁盘创建的库名。
// 首次被引用时自动创建目录，避免 "database 'xxx' does not exist"。
var virtualUserDatabases = map[string]struct{ charset, collation string }{
	"demo_db": {"utf8mb4", "utf8mb4_general_ci"},
}

// validateDatabaseExists 验证数据库是否存在
func (e *XMySQLExecutor) validateDatabaseExists(dbName string) error {
	// 获取数据目录
	dataDir := e.getDataDir()

	// 构建数据库路径
	dbPath := filepath.Join(dataDir, dbName)

	// 检查数据库目录是否存在
	if _, err := e.metadataFileSystem().Stat(dbPath); os.IsNotExist(err) {
		// 若为“虚拟”用户库（在 SCHEMATA 中展示），首次使用时自动创建目录
		if opt, ok := virtualUserDatabases[dbName]; ok {
			if err := e.metadataFileSystem().MkdirAll(dbPath, 0755); err != nil {
				return fmt.Errorf("database '%s' does not exist", dbName)
			}
			if err := e.createDatabaseMetadataFile(dbPath, opt.charset, opt.collation); err != nil {
				_ = e.metadataFileSystem().RemoveAll(dbPath)
				return fmt.Errorf("database '%s' does not exist", dbName)
			}
			logger.Infof("Auto-created database directory for '%s' (advertised in SCHEMATA)", dbName)
			return nil
		}
		return fmt.Errorf("database '%s' does not exist", dbName)
	}

	return nil
}

// checkTableExists 检查表是否存在
func (e *XMySQLExecutor) checkTableExists(dbName, tableName string) (bool, error) {
	// 获取数据目录
	dataDir := e.getDataDir()

	// 构建表文件路径 (.frm文件或.ibd文件)
	dbPath := filepath.Join(dataDir, dbName)
	frmPath := filepath.Join(dbPath, tableName+".frm")
	ibdPath := filepath.Join(dbPath, tableName+".ibd")

	// 检查是否存在.frm文件或.ibd文件
	if _, err := e.metadataFileSystem().Stat(frmPath); err == nil {
		return true, nil
	}
	if _, err := e.metadataFileSystem().Stat(ibdPath); err == nil {
		return true, nil
	}

	return false, nil
}

func (e *XMySQLExecutor) checkTableOrViewExists(dbName, objectName string) (bool, error) {
	exists, err := e.checkTableExists(dbName, objectName)
	if err != nil || exists {
		return exists, err
	}
	viewPath := filepath.Join(e.getDataDir(), dbName, objectName+".view.json")
	if _, err := e.metadataFileSystem().Stat(viewPath); err == nil {
		return true, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return false, nil
}

// createTableImpl 实际的表创建实现
func (e *XMySQLExecutor) createTableImpl(dbName, tableName string, stmt *sqlparser.DDL, rawQuery ...string) error {
	logger.Debugf(" Creating table %s.%s", dbName, tableName)
	if err := rejectUnsupportedCreateTableConstraints(stmt); err != nil {
		return err
	}

	// 获取数据目录
	dataDir := e.getDataDir()

	dbPath := filepath.Join(dataDir, dbName)

	// 1. 创建表结构文件 (.frm)
	query := ""
	if len(rawQuery) > 0 {
		query = rawQuery[0]
	}
	if err := e.createTableStructureFile(dbPath, tableName, stmt, query); err != nil {
		return fmt.Errorf("failed to create table structure file: %v", err)
	}

	// 2. The StorageManager creates and initializes the .ibd tablespace after
	// this method returns. Do not pre-create a one-page placeholder here:
	// CreateTablespace would mistake that file for an existing tablespace and
	// recover only the placeholder page allocation.
	logger.Infof(" Created table structure for %s.%s", dbName, tableName)
	return nil
}

// dropTableImpl 实际的表删除实现
func (e *XMySQLExecutor) dropTableImpl(dbName, tableName string) error {
	logger.Debugf("🗑️ Dropping table %s.%s", dbName, tableName)
	if e.vectorIndexManager != nil {
		if err := e.vectorIndexManager.DropTable(dbName, tableName); err != nil {
			return fmt.Errorf("drop vector indexes failed: %v", err)
		}
	}
	if err := clearAutoIncrementTable(e.getDataDir(), dbName, tableName); err != nil {
		return fmt.Errorf("clear auto increment state failed: %v", err)
	}

	// 获取数据目录
	dataDir := e.getDataDir()
	var tableInfo *manager.TableStorageInfo
	if e.tableStorageManager != nil {
		if err := e.tableStorageManager.CloseBTreeManagers(); err != nil {
			return fmt.Errorf("close table btree managers failed: %v", err)
		}
		if info, err := e.tableStorageManager.GetTableStorageInfo(dbName, tableName); err == nil {
			tableInfo = info
		}
	}
	spaceID := uint32(0)
	if tableInfo != nil {
		spaceID = tableInfo.SpaceID
	} else if raw, readErr := e.metadataRepo().ReadFile(filepath.Join(dataDir, dbName, tableName+".frm")); readErr == nil {
		var definition map[string]interface{}
		if json.Unmarshal(raw, &definition) == nil {
			if value, ok := definition["storage_space_id"].(float64); ok && value > 0 {
				spaceID = uint32(value)
			}
		}
	}
	if spaceID > 0 && (tableInfo == nil || tableInfo.OwnsTablespace) {
		if err := clearBTreeSidecarForSpace(dataDir, spaceID); err != nil {
			return fmt.Errorf("clear B+Tree sidecar records failed: %v", err)
		}
		if e.storageManager != nil {
			var deleteErr error
			for attempt := 0; attempt < 50; attempt++ {
				deleteErr = e.storageManager.DeleteSpace(spaceID)
				if deleteErr == nil {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if deleteErr != nil {
				return fmt.Errorf("delete table space failed: %v", deleteErr)
			}
		}
	}
	if tableInfo != nil && e.tableStorageManager != nil {
		if err := e.tableStorageManager.UnregisterTable(dbName, tableName); err != nil {
			return fmt.Errorf("unregister table storage failed: %v", err)
		}
	}

	dbPath := filepath.Join(dataDir, dbName)

	// 删除表相关文件
	filesToDelete := []string{
		filepath.Join(dbPath, tableName+".frm"), // 表结构文件
		filepath.Join(dbPath, tableName+".ibd"), // 表数据文件
		filepath.Join(dbPath, tableName+".MYD"), // MyISAM数据文件
		filepath.Join(dbPath, tableName+".MYI"), // MyISAM索引文件
	}

	var errors []string
	for _, filePath := range filesToDelete {
		if _, err := e.metadataFileSystem().Stat(filePath); err == nil {
			var removeErr error
			for attempt := 0; attempt < 50; attempt++ {
				removeErr = e.metadataFileSystem().Remove(filePath)
				if removeErr == nil || os.IsNotExist(removeErr) {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if removeErr != nil && !os.IsNotExist(removeErr) {
				errors = append(errors, fmt.Sprintf("failed to remove %s: %v", filePath, removeErr))
			} else {
				logger.Debugf("🗑️ Removed file: %s", filePath)
			}
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("errors during table drop: %s", strings.Join(errors, "; "))
	}

	logger.Infof("🗑️ Dropped table %s.%s", dbName, tableName)
	return nil
}

// createTableStructureFile 创建表结构文件 (.frm)
func (e *XMySQLExecutor) createTableStructureFile(dbPath, tableName string, stmt *sqlparser.DDL, rawQuery ...string) error {
	frmPath := filepath.Join(dbPath, tableName+".frm")
	columns := e.parseTableColumns(stmt.TableSpec)
	if len(columns) == 0 && len(rawQuery) > 0 {
		columns = parseCreateTableColumnsFallback(rawQuery[0])
	}
	if len(rawQuery) > 0 && len(columns) > 0 {
		mergeFallbackColumnMetadata(columns, parseCreateTableColumnsFallback(rawQuery[0]))
	}
	if len(columns) == 0 {
		return fmt.Errorf("no column definitions parsed for table %s", tableName)
	}
	indexes := e.parseTableIndexes(stmt.TableSpec)
	applyIndexMetadataToColumns(columns, indexes)
	indexes = synthesizePrimaryIndexMetadata(columns, indexes)
	indexes = synthesizeUniqueIndexMetadata(columns, indexes)
	foreignKeys := parseTableForeignKeys(stmt.TableSpec)
	if len(foreignKeys) == 0 && len(rawQuery) > 0 {
		foreignKeys = parseCreateTableForeignKeysFallback(rawQuery[0])
	}
	indexes = ensureForeignKeyIndexes(indexes, foreignKeys)
	checks := parseTableChecks(stmt.TableSpec)
	checkNames, checkEnforced := parseTableCheckMetadata(stmt.TableSpec)
	tableComment := ""
	if options := e.parseTableOptions(stmt.TableSpec); options != nil {
		if value, ok := options["comment"].(string); ok {
			tableComment = value
		}
	}

	// 构建表结构信息
	tableInfo := map[string]interface{}{
		"table_name":     tableName,
		"columns":        columns,
		"indexes":        indexes,
		"foreign_keys":   foreignKeys,
		"checks":         checks,
		"check_names":    checkNames,
		"check_enforced": checkEnforced,
		"options":        e.parseTableOptions(stmt.TableSpec),
		"table_comment":  tableComment,
		"created_at":     time.Now().Format(time.RFC3339),
	}

	// 序列化为JSON
	data, err := json.MarshalIndent(tableInfo, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to serialize table structure: %v", err)
	}

	// 写入文件
	if err := e.metadataRepo().WriteFile(frmPath, data); err != nil {
		return fmt.Errorf("failed to write .frm file: %v", err)
	}

	logger.Debugf(" Created table structure file: %s", frmPath)
	return nil
}

func parseTableChecks(spec *sqlparser.TableSpec) []string {
	if spec == nil || len(spec.Checks) == 0 {
		return nil
	}
	return append([]string(nil), spec.Checks...)
}

func parseTableCheckMetadata(spec *sqlparser.TableSpec) (map[string]string, map[string]bool) {
	names := make(map[string]string)
	enforced := make(map[string]bool)
	if spec == nil {
		return names, enforced
	}
	definitions := spec.CheckDefinitions
	if len(definitions) == 0 {
		for _, expression := range spec.Checks {
			definitions = append(definitions, sqlparser.CheckConstraintDefinition{Expression: expression, Enforced: true})
		}
	}
	for index, definition := range definitions {
		name := strings.TrimSpace(definition.Name)
		if name == "" {
			name = fmt.Sprintf("check_%d", index+1)
		}
		key := strings.ToLower(name)
		names[key] = definition.Expression
		enforced[key] = definition.Enforced
	}
	return names, enforced
}

func parseTableForeignKeys(spec *sqlparser.TableSpec) []map[string]interface{} {
	if spec == nil || len(spec.ForeignKeys) == 0 {
		return nil
	}
	foreignKeys := make([]map[string]interface{}, 0, len(spec.ForeignKeys))
	for _, fk := range spec.ForeignKeys {
		if fk == nil {
			continue
		}
		columns := make([]string, 0, len(fk.Columns))
		for _, column := range fk.Columns {
			columns = append(columns, column.String())
		}
		refColumns := make([]string, 0, len(fk.ReferencedColumns))
		for _, column := range fk.ReferencedColumns {
			refColumns = append(refColumns, column.String())
		}
		foreignKeys = append(foreignKeys, map[string]interface{}{
			"name":           fk.Name.String(),
			"columns":        columns,
			"ref_schema":     fk.ReferencedTable.Qualifier.String(),
			"ref_table":      fk.ReferencedTable.Name.String(),
			"ref_columns":    refColumns,
			"on_delete":      fk.OnDelete,
			"on_update":      fk.OnUpdate,
			"raw_definition": sqlparser.String(fk),
		})
	}
	return foreignKeys
}

func ensureForeignKeyIndexes(indexes []map[string]interface{}, foreignKeys []map[string]interface{}) []map[string]interface{} {
	if len(foreignKeys) == 0 {
		return indexes
	}
	result := append([]map[string]interface{}(nil), indexes...)
	for ordinal, foreignKey := range foreignKeys {
		columns, _ := foreignKey["columns"].([]string)
		if len(columns) == 0 {
			continue
		}
		covered := false
		for _, index := range result {
			indexColumns, _ := index["columns"].([]string)
			if len(indexColumns) < len(columns) {
				continue
			}
			covered = true
			for i := range columns {
				if !strings.EqualFold(indexColumns[i], columns[i]) {
					covered = false
					break
				}
			}
			if covered {
				break
			}
		}
		if covered {
			continue
		}
		name := fmt.Sprint(foreignKey["name"])
		if name == "" || name == "<nil>" {
			name = fmt.Sprintf("fk_%d", ordinal+1)
		}
		result = append(result, map[string]interface{}{"name": name, "type": "INDEX", "unique": false, "primary": false, "auto_foreign_key": true, "columns": append([]string(nil), columns...)})
	}
	return result
}

// parseTableColumns 解析表列定义
func (e *XMySQLExecutor) parseTableColumns(spec *sqlparser.TableSpec) []map[string]interface{} {
	if spec == nil {
		return nil
	}

	var columns []map[string]interface{}
	for _, col := range spec.Columns {
		length, scale := 0, 0
		if col.Type.Length != nil {
			length, _ = strconv.Atoi(strings.TrimSpace(sqlparser.String(col.Type.Length)))
		}
		if col.Type.Scale != nil {
			scale, _ = strconv.Atoi(strings.TrimSpace(sqlparser.String(col.Type.Scale)))
		}
		column := map[string]interface{}{
			"name":     col.Name.String(),
			"type":     col.Type.Type,
			"length":   length,
			"scale":    scale,
			"unsigned": bool(col.Type.Unsigned),
			"zerofill": bool(col.Type.Zerofill),
			"nullable": !bool(col.Type.NotNull),
			"charset":  col.Type.Charset,
			"collate":  col.Type.Collate,
		}

		// 解析列选项
		if col.Type.Autoincrement {
			column["auto_increment"] = true
		}
		typeText := strings.ToLower(sqlparser.String(&col.Type))
		if strings.Contains(typeText, "primary key") {
			column["primary"] = true
			column["unique"] = true
			column["nullable"] = false
		}
		if strings.Contains(typeText, "unique") {
			column["unique"] = true
		}

		// 解析默认值
		if col.Type.Default != nil {
			column["default"] = sqlparser.String(col.Type.Default)
		}

		// 解析ON UPDATE
		if col.Type.OnUpdate != nil {
			column["on_update"] = sqlparser.String(col.Type.OnUpdate)
		}

		// 解析注释
		if col.Type.Comment != nil {
			column["comment"] = persistedString(sqlparser.String(col.Type.Comment))
		}

		// 解析键选项
		switch col.Type.KeyOpt {
		case 1: // colKeyPrimary
			column["key"] = "PRIMARY"
		case 2: // colKeyUnique
			column["key"] = "UNIQUE"
		case 3: // colKeyUniqueKey
			column["key"] = "UNIQUE KEY"
		case 4: // colKeySpatialKey
			column["key"] = "SPATIAL KEY"
		case 5: // colKey
			column["key"] = "KEY"
		}

		// 解析枚举值
		if len(col.Type.EnumValues) > 0 {
			column["enum_values"] = col.Type.EnumValues
		}

		columns = append(columns, column)
	}

	return columns
}

func parseCreateTableColumnsFallback(query string) []map[string]interface{} {
	body := extractCreateTableBody(query)
	if body == "" {
		return nil
	}

	definitions := splitTopLevelComma(body)
	columns := make([]map[string]interface{}, 0, len(definitions))
	for _, definition := range definitions {
		column := parseCreateTableColumnDefinitionFallback(definition)
		if column != nil {
			columns = append(columns, column)
		}
	}
	return columns
}

func parseCreateTableForeignKeysFallback(query string) []map[string]interface{} {
	parsed := sqlparser.ForeignKeysInCreateTable(query)
	if len(parsed) == 0 {
		return nil
	}
	foreignKeys := make([]map[string]interface{}, 0, len(parsed))
	for _, fk := range parsed {
		if fk == nil {
			continue
		}
		columns := make([]string, 0, len(fk.Columns))
		for _, column := range fk.Columns {
			columns = append(columns, column.String())
		}
		referenced := make([]string, 0, len(fk.ReferencedColumns))
		for _, column := range fk.ReferencedColumns {
			referenced = append(referenced, column.String())
		}
		foreignKeys = append(foreignKeys, map[string]interface{}{
			"name":           strings.Trim(fk.Name.String(), "` "),
			"columns":        columns,
			"ref_schema":     strings.Trim(fk.ReferencedTable.Qualifier.String(), "` "),
			"ref_table":      strings.Trim(fk.ReferencedTable.Name.String(), "` "),
			"ref_columns":    referenced,
			"on_delete":      fk.OnDelete,
			"on_update":      fk.OnUpdate,
			"raw_definition": strings.TrimSpace(sqlparser.String(fk)),
		})
	}
	return foreignKeys
}

func parseIdentifierList(input string) []string {
	parts := strings.Split(input, ",")
	identifiers := make([]string, 0, len(parts))
	for _, part := range parts {
		identifier := strings.Trim(strings.TrimSpace(part), "`")
		if identifier != "" {
			identifiers = append(identifiers, identifier)
		}
	}
	return identifiers
}

func cascadeActionFromTail(tail, action string) string {
	lower := strings.ToLower(tail)
	marker := "on " + strings.ToLower(strings.TrimSpace(action))
	start := 0
	for {
		at := strings.Index(lower[start:], marker)
		if at < 0 {
			return ""
		}
		at += start
		if at > 0 && isSQLIdentByte(lower[at-1]) {
			start = at + len(marker)
			continue
		}
		value := strings.TrimSpace(lower[at+len(marker):])
		switch {
		case strings.HasPrefix(value, "set null"):
			return "set null"
		case strings.HasPrefix(value, "no action"):
			return "no action"
		case strings.HasPrefix(value, "cascade"):
			return "cascade"
		case strings.HasPrefix(value, "restrict"):
			return "restrict"
		default:
			return ""
		}
	}
}

func validateForeignKeyReferentialActions(definition string) error {
	lower := strings.ToLower(definition)
	for _, action := range []string{"delete", "update"} {
		marker := "on " + action
		start := 0
		for {
			at := strings.Index(lower[start:], marker)
			if at < 0 {
				break
			}
			at += start
			if at > 0 && isSQLIdentByte(lower[at-1]) {
				start = at + len(marker)
				continue
			}
			after := at + len(marker)
			if after < len(lower) && isSQLIdentByte(lower[after]) {
				start = after
				continue
			}
			if cascadeActionFromTail(lower[at:], action) == "" {
				return fmt.Errorf("unsupported foreign key ON %s action", strings.ToUpper(action))
			}
			start = after
		}
	}
	return nil
}

func extractCreateTableBody(query string) string {
	start := strings.Index(query, "(")
	if start < 0 {
		return ""
	}
	depth := 0
	for i := start; i < len(query); i++ {
		switch query[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return query[start+1 : i]
			}
		}
	}
	return ""
}

func splitTopLevelComma(input string) []string {
	var parts []string
	start := 0
	depth := 0
	quote := byte(0)
	for i := 0; i < len(input); i++ {
		ch := input[i]
		if quote != 0 {
			if ch == quote {
				quote = 0
			}
			continue
		}
		switch ch {
		case '\'', '"', '`':
			quote = ch
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				if part := strings.TrimSpace(input[start:i]); part != "" {
					parts = append(parts, part)
				}
				start = i + 1
			}
		}
	}
	if part := strings.TrimSpace(input[start:]); part != "" {
		parts = append(parts, part)
	}
	return parts
}

func parseCreateTableColumnDefinitionFallback(definition string) map[string]interface{} {
	tokens := strings.Fields(definition)
	if len(tokens) < 2 {
		return nil
	}

	first := strings.ToLower(strings.Trim(tokens[0], "`"))
	switch first {
	case "primary", "unique", "key", "index", "constraint", "foreign", "check", "fulltext":
		return nil
	}

	columnName := strings.Trim(tokens[0], "`")
	typeToken := strings.ToUpper(tokens[1])
	typeName := typeToken
	length := 0
	scale := 0
	if open := strings.Index(typeToken, "("); open >= 0 {
		typeName = typeToken[:open]
		if close := strings.LastIndex(typeToken, ")"); close > open {
			dimensions := strings.Split(typeToken[open+1:close], ",")
			if parsed, err := strconv.Atoi(strings.TrimSpace(dimensions[0])); err == nil {
				length = parsed
			}
			if len(dimensions) > 1 {
				if parsed, err := strconv.Atoi(strings.TrimSpace(dimensions[1])); err == nil {
					scale = parsed
				}
			}
		}
	}

	lowerDefinition := strings.ToLower(definition)
	column := map[string]interface{}{
		"name":     columnName,
		"type":     normalizeFallbackColumnType(typeName),
		"length":   length,
		"scale":    scale,
		"unsigned": strings.Contains(lowerDefinition, " unsigned"),
		"zerofill": strings.Contains(lowerDefinition, " zerofill"),
		"nullable": !strings.Contains(lowerDefinition, "not null"),
		"charset":  "",
		"collate":  "",
	}
	if strings.Contains(lowerDefinition, "auto_increment") {
		column["auto_increment"] = true
	}
	if strings.Contains(lowerDefinition, "primary key") {
		column["primary"] = true
		column["unique"] = true
		column["nullable"] = false
	}
	if strings.Contains(lowerDefinition, " unique") {
		column["unique"] = true
	}
	if defaultValue, hasDefault := extractFallbackDefaultValue(definition); hasDefault {
		column["default"] = defaultValue
	}
	if generatedExpression := extractFallbackGeneratedExpression(definition); generatedExpression != "" {
		column["generated"] = true
		column["generated_expression"] = generatedExpression
		column["nullable"] = false
	}
	return column
}

func extractFallbackGeneratedExpression(definition string) string {
	expression, ok := scanGeneratedExpression(definition)
	if !ok {
		return ""
	}
	return expression
}

func mergeFallbackColumnMetadata(columns, fallback []map[string]interface{}) {
	byName := make(map[string]map[string]interface{}, len(fallback))
	for _, col := range fallback {
		if name, _ := col["name"].(string); name != "" {
			byName[strings.ToLower(name)] = col
		}
	}
	for _, col := range columns {
		name, _ := col["name"].(string)
		fallbackCol, ok := byName[strings.ToLower(name)]
		if !ok {
			continue
		}
		for _, key := range []string{"generated", "generated_expression"} {
			if value, exists := fallbackCol[key]; exists {
				col[key] = value
			}
		}
	}
}

func normalizeFallbackColumnType(typeName string) string {
	switch strings.ToUpper(strings.TrimSpace(typeName)) {
	case "INTEGER":
		return string(metadata.TypeInt)
	case "BOOL":
		return string(metadata.TypeBool)
	case "BOOLEAN":
		return string(metadata.TypeBoolean)
	default:
		return strings.ToUpper(strings.TrimSpace(typeName))
	}
}

func extractFallbackDefaultValue(definition string) (string, bool) {
	text := strings.TrimSpace(definition)
	for index := 0; index < len(text); index++ {
		if !strings.EqualFold(text[index:index+1], "d") ||
			(index > 0 && (isFallbackIdentifierChar(text[index-1]) || text[index-1] == '`')) {
			continue
		}
		end := index + len("default")
		if end > len(text) || !strings.EqualFold(text[index:end], "default") ||
			(end < len(text) && isFallbackIdentifierChar(text[end])) {
			continue
		}
		valueStart := end
		for valueStart < len(text) && (text[valueStart] == ' ' || text[valueStart] == '\t' || text[valueStart] == '\r' || text[valueStart] == '\n') {
			valueStart++
		}
		if valueStart >= len(text) {
			return "", true
		}
		quote := text[valueStart]
		if quote == '\'' || quote == '"' {
			valueStart++
			for valueEnd := valueStart; valueEnd < len(text); valueEnd++ {
				if text[valueEnd] != quote {
					continue
				}
				if valueEnd+1 < len(text) && text[valueEnd+1] == quote {
					valueEnd++
					continue
				}
				return text[valueStart:valueEnd], true
			}
			return text[valueStart:], true
		}
		valueEnd := valueStart
		for valueEnd < len(text) && !strings.ContainsRune(" \t\r\n", rune(text[valueEnd])) {
			valueEnd++
		}
		return strings.Trim(text[valueStart:valueEnd], "'\""), true
	}
	return "", false
}

func isFallbackIdentifierChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
		(ch >= '0' && ch <= '9') || ch == '_' || ch == '$'
}

func applyIndexMetadataToColumns(columns []map[string]interface{}, indexes []map[string]interface{}) {
	byName := make(map[string]map[string]interface{}, len(columns))
	for _, col := range columns {
		if name, _ := col["name"].(string); name != "" {
			byName[name] = col
		}
	}
	for _, idx := range indexes {
		rawColumns, _ := idx["columns"].([]string)
		if len(rawColumns) == 0 {
			continue
		}
		isPrimary, _ := idx["primary"].(bool)
		isUnique, _ := idx["unique"].(bool)
		for _, name := range rawColumns {
			if col, ok := byName[name]; ok {
				if isPrimary {
					col["primary"] = true
					col["nullable"] = false
					if len(rawColumns) == 1 {
						col["unique"] = true
					}
				} else if isUnique && len(rawColumns) == 1 {
					col["unique"] = true
				}
			}
		}
	}
}

func synthesizePrimaryIndexMetadata(columns []map[string]interface{}, indexes []map[string]interface{}) []map[string]interface{} {
	for _, idx := range indexes {
		if isPrimary, _ := idx["primary"].(bool); isPrimary {
			return indexes
		}
	}

	primaryColumns := make([]string, 0)
	for _, col := range columns {
		isPrimary, _ := col["primary"].(bool)
		if !isPrimary {
			continue
		}
		name, _ := col["name"].(string)
		if name != "" {
			primaryColumns = append(primaryColumns, name)
		}
	}
	if len(primaryColumns) == 0 {
		return indexes
	}

	primaryIndex := map[string]interface{}{
		"name":    "PRIMARY",
		"type":    "PRIMARY KEY",
		"unique":  true,
		"primary": true,
		"columns": primaryColumns,
	}
	return append([]map[string]interface{}{primaryIndex}, indexes...)
}

// synthesizeUniqueIndexMetadata preserves the index created by a column-level
// UNIQUE attribute. The parser records the column constraint on the column,
// but the storage metadata and foreign-key validator both need the durable
// index entry as well. MySQL uses the column name as the implicit index name.
func synthesizeUniqueIndexMetadata(columns []map[string]interface{}, indexes []map[string]interface{}) []map[string]interface{} {
	result := append([]map[string]interface{}(nil), indexes...)
	for _, column := range columns {
		if column == nil {
			continue
		}
		unique, _ := column["unique"].(bool)
		primary, _ := column["primary"].(bool)
		name, _ := column["name"].(string)
		if !unique || primary || strings.TrimSpace(name) == "" {
			continue
		}
		covered := false
		for _, index := range result {
			if index == nil {
				continue
			}
			indexUnique, _ := index["unique"].(bool)
			indexColumns := metadataIdentifierList(index["columns"])
			if indexUnique && len(indexColumns) == 1 && strings.EqualFold(indexColumns[0], name) {
				covered = true
				break
			}
		}
		if covered {
			continue
		}
		result = append(result, map[string]interface{}{
			"name": name, "type": "UNIQUE", "unique": true, "primary": false,
			"columns": []string{name},
		})
	}
	return result
}

// parseTableIndexes 解析表索引定义
func (e *XMySQLExecutor) parseTableIndexes(spec *sqlparser.TableSpec) []map[string]interface{} {
	if spec == nil {
		return nil
	}

	var indexes []map[string]interface{}
	for _, idx := range spec.Indexes {
		index := map[string]interface{}{
			"name":    idx.Info.Name.String(),
			"type":    idx.Info.Type,
			"unique":  idx.Info.Unique,
			"primary": idx.Info.Primary,
			"columns": make([]string, 0),
		}

		// 解析索引列
		for _, col := range idx.Columns {
			index["columns"] = append(index["columns"].([]string), col.Column.String())
		}

		indexes = append(indexes, index)
	}

	return indexes
}

func rejectUnsupportedCreateTableConstraints(stmt *sqlparser.DDL) error {
	if stmt == nil || stmt.Action != "create" {
		return nil
	}
	return rejectUnsupportedCreateTableConstraintsSQL(sqlparser.String(stmt))
}

func rejectUnsupportedCreateTableConstraintsSQL(query string) error {
	ddl := strings.ToLower(query)
	if !strings.HasPrefix(strings.TrimSpace(ddl), "create table") {
		return nil
	}
	return nil
}

// parseTableOptions 解析表选项
func (e *XMySQLExecutor) parseTableOptions(spec *sqlparser.TableSpec) map[string]interface{} {
	options := make(map[string]interface{})

	if spec == nil {
		return options
	}

	// 设置默认选项
	options["engine"] = "InnoDB"
	options["charset"] = "utf8mb4"
	options["collation"] = "utf8mb4_general_ci"
	options["row_format"] = "Dynamic"

	// 解析表选项（如果有的话）
	if spec.Options != "" {
		// Preserve the original option text, but also expose the common MySQL
		// table options in their normalized metadata form.  The parser accepts
		// these options even when their values are not needed by the storage
		// implementation, and clients expect SHOW/INFORMATION_SCHEMA to retain
		// the requested charset and collation rather than the defaults.
		options["raw_options"] = spec.Options
		if value, ok := parseTableOptionValue(spec.Options, `engine`); ok {
			if strings.EqualFold(value, "innodb") {
				value = "InnoDB"
			}
			options["engine"] = value
		}
		if value, ok := parseTableOptionValue(spec.Options, `(?:default\s+)?(?:character\s+set|charset)`); ok {
			options["charset"] = value
			if _, hasCollation := parseTableOptionValue(spec.Options, `collate`); !hasCollation {
				options["collation"] = fmt.Sprint(informationSchemaCollationForCharacterSet(value))
			}
		}
		if value, ok := parseTableOptionValue(spec.Options, `collate`); ok {
			options["collation"] = value
		}
		if value, ok := parseTableOptionValue(spec.Options, `row_format`); ok {
			options["row_format"] = normalizeTableRowFormat(value)
		}
		if comment, ok := parseTableCommentOption(spec.Options); ok {
			options["comment"] = comment
		}
	}

	return options
}

func normalizeTableRowFormat(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "compressed":
		return "Compressed"
	case "compact":
		return "Compact"
	case "redundant":
		return "Redundant"
	case "dynamic", "default":
		return "Dynamic"
	default:
		return value
	}
}

func parseTableOptionValue(options, keyPattern string) (string, bool) {
	return scanTableOptionValue(options, keyPattern)
}

func parseTableCommentOption(options string) (string, bool) {
	return scanTableComment(options)
}
