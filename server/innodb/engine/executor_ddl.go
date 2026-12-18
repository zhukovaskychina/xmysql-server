package engine

import (
	"context"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"path/filepath"
	"strconv"
	"strings"
)

// executeRawAlterCompatibility covers ALTER variants that the legacy yacc
// grammar does not expose as a structured AST yet. It still updates the
// persisted dictionary atomically, so the statement cannot report success
// while leaving a half-written .frm file behind.
func parseAlterOptionAST(query string) (sqlparser.TableName, sqlparser.AlterTableOperation, bool) {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return sqlparser.TableName{}, sqlparser.AlterTableOperation{}, false
	}
	stmt, ok := parsed.AST.(*sqlparser.AlterTable)
	if !ok || len(stmt.Operations) != 1 {
		return sqlparser.TableName{}, sqlparser.AlterTableOperation{}, false
	}
	return stmt.Table, stmt.Operations[0], true
}

func (e *XMySQLExecutor) executeRawAlterCompatibility(ctx *ExecutionContext, query, currentDB string) (bool, error) {
	q := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	lowerQuery := strings.ToLower(q)
	if !strings.HasPrefix(lowerQuery, "alter table ") && !strings.HasPrefix(lowerQuery, "rename table ") {
		return false, nil
	}
	if ctx != nil && (sessionBoolParam(ctx.Session, "in_transaction") || sessionHasTransactionTableLocks(ctx.Session)) {
		if err := e.commitAutocommitTransaction(ctx.Session); err != nil {
			return true, err
		}
	}
	if !strings.Contains(strings.ToLower(q), " rename to ") {
		normalized, targetDB, _, qualified, err := normalizeQualifiedAlterTableTarget(q, currentDB)
		if err != nil {
			return true, err
		}
		if qualified {
			q = normalized
			currentDB = targetDB
		}
	}
	if table, ok := alterTableAccess(q, currentDB); ok {
		parts := strings.SplitN(table, ".", 2)
		if len(parts) == 2 {
			if err := e.checkAlterTablePrivileges(ctx, parts[0], parts[1]); err != nil {
				return true, err
			}
		}
	}
	if err := e.checkAlterForeignKeyPrivileges(ctx, currentDB, q); err != nil {
		return true, err
	}
	// LOCK=NONE cannot wait for old metadata leases. Refuse publication
	// when a reader or writer still owns the old layout.
	if table, ok := alterTableAccess(q, currentDB); ok && !alterRequiresWriteLock(q) && !sessionHoldsTableLock(ctx.Session, table) && !ddlWriteLockHeld(ctx, table) {
		l := e.getDDLCoordinator().lockFor(table)
		if handled, err := e.tryOnlineAddIndex(ctx, q, currentDB, table, l); handled {
			return true, err
		}
		if !l.writeBarrier.TryLock() {
			return true, fmt.Errorf("metadata busy for %s, retry LOCK=NONE", table)
		}
		if !l.readBarrier.TryLock() {
			l.writeBarrier.Unlock()
			return true, fmt.Errorf("metadata busy for %s, retry LOCK=NONE", table)
		}
		defer l.Unlock()
	}
	if table, ok := alterTableAccess(q, currentDB); ok && alterRequiresWriteLock(q) && !sessionHoldsTableLock(ctx.Session, table) {
		release, err := e.acquireDDLWriteLock(ctx, table, alterUsesSharedLock(q))
		if err != nil {
			return true, tableLockWaitError(err)
		}
		defer release()
	}
	if table, option, ok := parseAlterOptionAST(q); ok && strings.EqualFold(option.Name, "comment") {
		targetDB, targetTable := table.Qualifier.String(), table.Name.String()
		if targetDB == "" {
			targetDB = currentDB
		}
		if targetDB == "" || targetTable == "" {
			return true, fmt.Errorf("ALTER TABLE requires a database and table name")
		}
		frmPath := filepath.Join(e.getDataDir(), targetDB, targetTable+".frm")
		tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
		if err != nil {
			return true, err
		}
		tableInfo["table_comment"] = option.Value
		return true, e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
	}
	if table, option, ok := parseAlterOptionAST(q); ok && (strings.EqualFold(option.Name, "charset") || strings.EqualFold(option.Name, "character") || strings.EqualFold(option.Name, "convert")) {
		targetDB, targetTable := table.Qualifier.String(), table.Name.String()
		if targetDB == "" {
			targetDB = currentDB
		}
		return true, e.persistAlterTableCharacterOptions(targetDB, targetTable, option.Value, option.Collation, option.Definition)
	}
	if table, option, ok := parseAlterOptionAST(q); ok && strings.EqualFold(option.Name, "collate") {
		targetDB, targetTable := table.Qualifier.String(), table.Name.String()
		if targetDB == "" {
			targetDB = currentDB
		}
		return true, e.persistAlterTableCharacterOptions(targetDB, targetTable, "", option.Value, "default collate="+option.Value)
	}
	if table, option, ok := parseAlterOptionAST(q); ok && strings.EqualFold(option.Name, "row_format") {
		targetDB, targetTable := table.Qualifier.String(), table.Name.String()
		if targetDB == "" {
			targetDB = currentDB
		}
		return true, e.persistAlterTableRowFormat(targetDB, targetTable, option.Value)
	}
	if table, option, ok := parseAlterOptionAST(q); ok && strings.EqualFold(option.Name, "auto_increment") {
		requested, err := strconv.ParseUint(option.Value, 10, 64)
		if err != nil || requested == 0 {
			return true, fmt.Errorf("invalid AUTO_INCREMENT value %q", option.Value)
		}
		targetDB, targetTable := table.Qualifier.String(), table.Name.String()
		if targetDB == "" {
			targetDB = currentDB
		}
		frmPath := filepath.Join(e.getDataDir(), targetDB, targetTable+".frm")
		tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
		if err != nil {
			return true, err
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
			if err := observeAutoIncrementValue(e.getDataDir(), targetDB, targetTable, fmt.Sprint(column["name"]), requested-1); err != nil {
				return true, err
			}
			return true, nil
		}
		return true, fmt.Errorf("table '%s.%s' does not have an AUTO_INCREMENT column", targetDB, targetTable)
	}
	if handled, err := e.executeCompoundAlterCompatibility(ctx, q, currentDB); handled {
		return true, err
	}
	foreignKeyChecksEnabled := sessionForeignKeyChecksEnabled(ctx.Session)
	if handled, err := e.executeAlterOperationsCompatibility(q, currentDB, foreignKeyChecksEnabled); handled {
		return true, err
	}
	if parsed, parseErr := sqlparser.ParseForExecution(q); parseErr == nil {
		if alterStmt, ok := parsed.AST.(*sqlparser.AlterTable); ok {
			source := alterStmt.Operations
			if len(source) == 1 && (source[0].ConstraintType != "" || source[0].Kind == sqlparser.AlterOperationDropConstraint || source[0].Kind == sqlparser.AlterOperationAlterCheck || source[0].Kind == sqlparser.AlterOperationSetDefault || source[0].Kind == sqlparser.AlterOperationDropDefault) {
				if handled, structuredErr := e.executeStructuredAlterCompatibility(ctx, alterStmt, currentDB); handled {
					return true, structuredErr
				}
			}
		}
	}
	if renamePairs, matched, err := parseRenameTablePairs(q, currentDB); matched {
		if err != nil {
			return true, err
		}
		if err := e.checkRenameTablePrivileges(ctx, renamePairs); err != nil {
			return true, err
		}
		keys := make([]string, 0, len(renamePairs)*2)
		for _, pair := range renamePairs {
			keys = append(keys,
				strings.ToLower(pair.sourceDB+"."+pair.sourceTable),
				strings.ToLower(pair.destinationDB+"."+pair.destinationTbl))
		}
		release, lockErr := e.acquireDDLTableLocks(ctx, ctx.Session, keys)
		if lockErr != nil {
			return true, lockErr
		}
		defer release()
		return true, e.renameTablesAtomically(renamePairs)
	}
	if table, operation, ok := parseAlterOptionAST(q); ok && operation.Kind == sqlparser.AlterOperationRenameTable {
		sourceDB, destinationDB := table.Qualifier.String(), operation.RenameTableTo.Qualifier.String()
		if sourceDB == "" {
			sourceDB = currentDB
		}
		if destinationDB == "" {
			destinationDB = currentDB
		}
		return true, e.renameTableMetadataAcrossSchemas(sourceDB, table.Name.String(), destinationDB, operation.RenameTableTo.Name.String())
	}
	if table, operation, ok := parseAlterOptionAST(q); ok {
		databaseName := currentDB
		if table.Qualifier.String() != "" {
			databaseName = table.Qualifier.String()
		}
		tableName := table.Name.String()
		switch operation.Kind {
		case sqlparser.AlterOperationModifyColumn:
			return true, e.replaceAlterColumnMetadata(databaseName, tableName, operation.Name, operation.Name, alterDefinitionTail(operation.Definition, operation.Name))
		case sqlparser.AlterOperationChangeColumn:
			return true, e.replaceAlterColumnMetadata(databaseName, tableName, operation.Name, operation.NewName, alterDefinitionTail(operation.Definition, operation.NewName))
		case sqlparser.AlterOperationRenameColumn:
			return true, e.renameAlterColumnMetadata(databaseName, tableName, operation.Name, operation.NewName)
		}
	}

	return false, nil
}

func (e *XMySQLExecutor) persistAlterTableCharacterOptions(databaseName, tableName, charset, collation, rawOptions string) error {
	frmPath := filepath.Join(e.getDataDir(), databaseName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	options, _ := tableInfo["options"].(map[string]interface{})
	if options == nil {
		options = make(map[string]interface{})
	}
	if strings.TrimSpace(charset) != "" {
		options["charset"] = charset
	}
	if strings.TrimSpace(collation) != "" {
		options["collation"] = collation
	}
	if strings.TrimSpace(collation) != "" {
		rawOptions += " collate=" + collation
	}
	options["raw_options"] = strings.TrimSpace(rawOptions)
	tableInfo["options"] = options
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

func (e *XMySQLExecutor) persistAlterTableRowFormat(databaseName, tableName, rowFormat string) error {
	frmPath := filepath.Join(e.getDataDir(), databaseName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	options, _ := tableInfo["options"].(map[string]interface{})
	if options == nil {
		options = make(map[string]interface{})
	}
	normalized := normalizeTableRowFormat(rowFormat)
	options["row_format"] = normalized
	rawOptions, _ := options["raw_options"].(string)
	rowFormatOption := "row_format=" + strings.ToLower(normalized)
	if replaced, ok := replaceRowFormatOption(rawOptions, rowFormatOption); ok {
		rawOptions = replaced
	} else if strings.TrimSpace(rawOptions) == "" {
		rawOptions = rowFormatOption
	} else {
		rawOptions = strings.TrimSpace(rawOptions) + " " + rowFormatOption
	}
	options["raw_options"] = strings.TrimSpace(rawOptions)
	tableInfo["options"] = options
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

// executeCompoundAlterCompatibility covers ALTER TABLE statements that mix
// the metadata-only column/index path with constraints handled by the raw
// compatibility path. The legacy parser exposes these as one TableSpec, so a
// compound statement such as ADD COLUMN ..., ADD CONSTRAINT ... cannot be
// executed as a single structured AST operation. Each top-level clause is
// still executed through the same single-operation implementation used by
// MySQL-compatible statements. The original .frm is restored if a later
// clause fails, preventing a reported DDL error from leaving partial metadata.
func (e *XMySQLExecutor) executeCompoundAlterCompatibility(ctx *ExecutionContext, query, currentDB string) (bool, error) {
	parsed, parseErr := sqlparser.ParseForExecution(query)
	if parseErr != nil {
		return false, nil
	}
	statement, ok := parsed.AST.(*sqlparser.AlterTable)
	if !ok {
		return false, nil
	}
	parts := alterCompatibilityParts(query)
	if len(parts) < 2 || !alterPartsContainConstraint(parts) {
		return false, nil
	}
	rawTarget := statement.Table.Name.String()
	if statement.Table.Qualifier.String() != "" {
		rawTarget = statement.Table.Qualifier.String() + "." + rawTarget
	}
	targetDB, targetTable := compatibilityQualifiedTable(rawTarget, currentDB)
	if targetDB == "" || targetTable == "" {
		return true, fmt.Errorf("no database selected")
	}
	frmPath := filepath.Join(e.getDataDir(), targetDB, targetTable+".frm")
	original, err := e.metadataRepo().ReadFile(frmPath)
	if err != nil {
		return true, err
	}
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" || strings.EqualFold(part, "force") || isAlterExecutionOption(part) {
			continue
		}
		singleQuery := "alter table " + targetTable + " " + part
		// The structured compatibility parser intentionally declines ordinary
		// single-operation ALTERs so the normal AST path can handle them. The
		// synthetic no-op modifier keeps this clause on that same metadata path
		// while we are decomposing a compound statement.
		handled, partErr := e.executeAlterOperationsCompatibility(singleQuery+", algorithm=instant", targetDB, sessionForeignKeyChecksEnabled(ctx.Session))
		if !handled || partErr != nil {
			rawHandled, rawErr := e.executeRawAlterCompatibility(ctx, singleQuery, targetDB)
			if rawHandled {
				handled, partErr = rawHandled, rawErr
			}
		}
		if partErr != nil {
			_ = e.metadataRepo().WriteFileAtomic(frmPath, original)
			return true, partErr
		}
		if !handled {
			_ = e.metadataRepo().WriteFileAtomic(frmPath, original)
			return true, fmt.Errorf("unsupported ALTER TABLE operation %q", part)
		}
	}
	return true, nil
}

func alterPartsContainConstraint(parts []string) bool {
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		parsed, err := sqlparser.ParseForExecution("alter table __xmysql_compound_target " + trimmed)
		if err != nil {
			continue
		}
		statement, ok := parsed.AST.(*sqlparser.AlterTable)
		if !ok || len(statement.Operations) != 1 {
			continue
		}
		switch statement.Operations[0].Kind {
		case sqlparser.AlterOperationAddConstraint, sqlparser.AlterOperationDropConstraint, sqlparser.AlterOperationAlterCheck:
			return true
		}
	}
	return false
}

func alterCompatibilityParts(query string) []string {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";"))
	lower := strings.ToLower(trimmed)
	if !strings.HasPrefix(lower, "alter table") || len(trimmed) <= len("alter table") || !isSQLSpace(trimmed[len("alter table")]) {
		return nil
	}
	rest := strings.TrimSpace(trimmed[len("alter table"):])
	_, rest, ok := consumeAlterIdentifier(rest)
	if !ok {
		return nil
	}
	rest = strings.TrimSpace(rest)
	if strings.HasPrefix(rest, ".") {
		_, rest, ok = consumeAlterIdentifier(strings.TrimSpace(rest[1:]))
		if !ok {
			return nil
		}
	}
	return splitTopLevelComma(strings.TrimSpace(rest))
}

func (e *XMySQLExecutor) alterPrimaryKeyMetadata(dbName, tableName string, columns []string, add, foreignKeyChecksEnabled bool) error {
	if dbName == "" || tableName == "" {
		return fmt.Errorf("no database selected")
	}
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	indexes, _ := tableInfo["indexes"].([]interface{})
	primaryIndex := -1
	for index, raw := range indexes {
		if value, ok := raw.(map[string]interface{}); ok {
			primary, _ := value["primary"].(bool)
			if primary || strings.EqualFold(fmt.Sprint(value["name"]), "PRIMARY") {
				primaryIndex = index
				break
			}
		}
	}
	metadataColumns, _ := tableInfo["columns"].([]interface{})
	columnByName := make(map[string]map[string]interface{}, len(metadataColumns))
	for _, raw := range metadataColumns {
		if value, ok := raw.(map[string]interface{}); ok {
			columnByName[strings.ToLower(fmt.Sprint(value["name"]))] = value
		}
	}
	if add {
		if primaryIndex >= 0 {
			return fmt.Errorf("multiple primary keys defined")
		}
		if len(columns) == 0 {
			return fmt.Errorf("primary key must contain at least one column")
		}
		if rowCount, scanErr := e.physicalTableRowCountStrict(dbName, tableName); scanErr != nil {
			return scanErr
		} else if rowCount > 0 {
			stmt, parseErr := sqlparser.Parse("select * from " + quoteMaintenanceIdentifier(tableName))
			if parseErr != nil {
				return parseErr
			}
			selectStmt, ok := stmt.(*sqlparser.Select)
			if !ok {
				return fmt.Errorf("primary key validation source is not SELECT")
			}
			result, selectErr := e.executeSelectStatement(&ExecutionContext{Context: context.Background(), DatabaseName: dbName}, selectStmt, dbName)
			if selectErr != nil {
				return selectErr
			}
			positions := make([]int, len(columns))
			for index, name := range columns {
				positions[index] = findResultColumn(result.Columns, name)
				if positions[index] < 0 {
					return fmt.Errorf("column '%s' does not exist", name)
				}
			}
			seen := make(map[string]struct{}, len(result.Records))
			for _, record := range result.Records {
				values := record.GetValues()
				parts := make([]string, 0, len(positions))
				for _, position := range positions {
					if position >= len(values) || values[position] == nil || values[position].IsNull() {
						return fmt.Errorf("primary key column cannot contain NULL")
					}
					parts = append(parts, windowValueKey(values[position]))
				}
				key := strings.Join(parts, "\x00")
				if _, exists := seen[key]; exists {
					return fmt.Errorf("duplicate entry for primary key")
				}
				seen[key] = struct{}{}
			}
		}
		for _, name := range columns {
			column, exists := columnByName[strings.ToLower(strings.Trim(name, "` "))]
			if !exists {
				return fmt.Errorf("column '%s' does not exist", name)
			}
			column["primary"] = true
			column["nullable"] = false
		}
		indexes = append(indexes, map[string]interface{}{"name": "PRIMARY", "type": "PRIMARY", "unique": true, "primary": true, "columns": columns})
	} else {
		if primaryIndex < 0 {
			return fmt.Errorf("can't drop primary key; no primary key exists")
		}
		if foreignKeyChecksEnabled {
			if err := e.validateReferencedForeignKeyIndexDrop(dbName, tableName, "PRIMARY", tableInfo); err != nil {
				return err
			}
		}
		filtered := make([]interface{}, 0, len(indexes)-1)
		for index, raw := range indexes {
			if index == primaryIndex {
				continue
			}
			filtered = append(filtered, raw)
		}
		indexes = filtered
		for _, column := range columnByName {
			delete(column, "primary")
		}
	}
	tableInfo["columns"] = metadataColumns
	tableInfo["indexes"] = indexes
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

func (e *XMySQLExecutor) alterForeignKeyMetadata(dbName, tableName, name string, columns []string, refSchema string, refTable string, refColumns []string, tail string, add, foreignKeyChecksEnabled bool) error {
	if dbName == "" || tableName == "" {
		return fmt.Errorf("no database selected")
	}
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	foreignKeys, _ := tableInfo["foreign_keys"].([]interface{})
	indexes, _ := tableInfo["indexes"].([]interface{})
	if add {
		if err := validateForeignKeyReferentialActions(tail); err != nil {
			return err
		}
		if strings.TrimSpace(refSchema) == "" {
			refSchema = dbName
		}
		if name == "" {
			name = fmt.Sprintf("fk_%d", len(foreignKeys)+1)
		}
		for _, raw := range foreignKeys {
			if value, ok := raw.(map[string]interface{}); ok && strings.EqualFold(fmt.Sprint(value["name"]), name) {
				return fmt.Errorf("duplicate foreign key constraint '%s'", name)
			}
		}
		constraintExists, err := e.foreignKeyConstraintNameExists(dbName, tableName, name)
		if err != nil {
			return fmt.Errorf("check foreign key constraint '%s': %w", name, err)
		}
		if constraintExists {
			return fmt.Errorf("duplicate foreign key constraint '%s' in schema '%s'", name, dbName)
		}
		if len(columns) == 0 || len(columns) != len(refColumns) {
			return fmt.Errorf("foreign key column count does not match referenced column count")
		}
		childColumns, _ := tableInfo["columns"].([]interface{})
		for _, requested := range columns {
			found := false
			for _, raw := range childColumns {
				if column, ok := raw.(map[string]interface{}); ok && strings.EqualFold(fmt.Sprint(column["name"]), requested) {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("column '%s' does not exist", requested)
			}
		}
		if _, err := e.metadataFileSystem().Stat(filepath.Join(e.getDataDir(), refSchema, refTable+".frm")); err != nil {
			return fmt.Errorf("referenced table '%s' does not exist", refTable)
		}
		if err := e.validateReferencedForeignKeyIndex(refSchema, refTable, refColumns); err != nil {
			return fmt.Errorf("cannot add foreign key '%s': %w", name, err)
		}
		if err := e.validateForeignKeyColumnTypes(tableInfo, columns, refSchema, refTable, refColumns); err != nil {
			return fmt.Errorf("cannot add foreign key '%s': %w", name, err)
		}
		if err := validateForeignKeySetNullColumns(tableInfo, columns, cascadeActionFromTail(tail, "delete"), cascadeActionFromTail(tail, "update")); err != nil {
			return fmt.Errorf("cannot add foreign key '%s': %w", name, err)
		}
		if foreignKeyChecksEnabled {
			if err := e.validateExistingRowsAgainstForeignKey(dbName, tableName, name, columns, refSchema, refTable, refColumns); err != nil {
				return err
			}
		}
		foreignKeys = append(foreignKeys, map[string]interface{}{
			"name": name, "columns": columns, "ref_schema": refSchema, "ref_table": refTable, "ref_columns": refColumns,
			"on_delete":      cascadeActionFromTail(strings.ToLower(tail), "delete"),
			"on_update":      cascadeActionFromTail(strings.ToLower(tail), "update"),
			"raw_definition": strings.TrimSpace("foreign key (" + strings.Join(columns, ",") + ") references " + refSchema + "." + refTable + "(" + strings.Join(refColumns, ",") + ")" + tail),
		})
		covered := false
		for _, raw := range indexes {
			index, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			indexColumns, _ := index["columns"].([]interface{})
			if len(indexColumns) < len(columns) {
				continue
			}
			covered = true
			for index, column := range columns {
				if !strings.EqualFold(fmt.Sprint(indexColumns[index]), column) {
					covered = false
					break
				}
			}
			if covered {
				break
			}
		}
		if !covered {
			indexColumns := make([]interface{}, 0, len(columns))
			for _, column := range columns {
				indexColumns = append(indexColumns, column)
			}
			indexes = append(indexes, map[string]interface{}{"name": name, "type": "INDEX", "unique": false, "primary": false, "auto_foreign_key": true, "columns": indexColumns})
			tableInfo["indexes"] = indexes
		}
	} else {
		filtered := make([]interface{}, 0, len(foreignKeys))
		found := false
		for _, raw := range foreignKeys {
			value, ok := raw.(map[string]interface{})
			if ok && strings.EqualFold(fmt.Sprint(value["name"]), name) {
				found = true
				continue
			}
			filtered = append(filtered, raw)
		}
		if !found {
			return fmt.Errorf("foreign key constraint '%s' does not exist", name)
		}
		foreignKeys = filtered
		remainingForeignKeysNeedIndex := func(indexColumns []string) bool {
			for _, rawForeignKey := range foreignKeys {
				foreignKey, ok := rawForeignKey.(map[string]interface{})
				if !ok {
					continue
				}
				if identifierPrefixMatches(indexColumns, metadataIdentifierList(foreignKey["columns"])) {
					return true
				}
			}
			return false
		}
		filteredIndexes := make([]interface{}, 0, len(indexes))
		for _, rawIndex := range indexes {
			index, ok := rawIndex.(map[string]interface{})
			if !ok {
				filteredIndexes = append(filteredIndexes, rawIndex)
				continue
			}
			autoForeignKey, _ := index["auto_foreign_key"].(bool)
			if !autoForeignKey || remainingForeignKeysNeedIndex(metadataIdentifierList(index["columns"])) {
				filteredIndexes = append(filteredIndexes, rawIndex)
			}
		}
		indexes = filteredIndexes
		tableInfo["indexes"] = indexes
	}
	tableInfo["foreign_keys"] = foreignKeys
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

// validateReferencedForeignKeyIndex enforces the InnoDB requirement that the
// referenced columns are covered by an index in left-to-right order. A
// non-unique index remains valid for the compatibility path; MySQL 8.4 still
// permits this legacy InnoDB extension when restrict_fk_on_non_standard_key
// is not enabled.
func (e *XMySQLExecutor) validateReferencedForeignKeyIndex(schemaName, tableName string, referencedColumnsValue interface{}) error {
	if e == nil {
		return fmt.Errorf("executor is nil")
	}
	referencedColumns := metadataIdentifierList(referencedColumnsValue)
	if len(referencedColumns) == 0 {
		return fmt.Errorf("referenced key must contain at least one column")
	}
	info, err := e.readPersistedTableInfo(schemaName, tableName)
	if err != nil {
		return fmt.Errorf("load referenced table metadata: %w", err)
	}
	for _, column := range referencedColumns {
		found := false
		for _, rawColumn := range info.Columns {
			if strings.EqualFold(strings.TrimSpace(fmt.Sprint(rawColumn["name"])), column) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("referenced column '%s' does not exist", column)
		}
	}
	for _, index := range info.Indexes {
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

func (e *XMySQLExecutor) validateForeignKeyColumnTypes(childTableInfo map[string]interface{}, childColumns []string, refSchema, refTable string, refColumns []string) error {
	if e == nil {
		return fmt.Errorf("executor is nil")
	}
	if len(childColumns) == 0 || len(childColumns) != len(refColumns) {
		return fmt.Errorf("foreign key column count does not match referenced column count")
	}
	parentInfo, err := e.readPersistedTableInfo(refSchema, refTable)
	if err != nil {
		return fmt.Errorf("load referenced table metadata: %w", err)
	}
	childInfoColumns, _ := childTableInfo["columns"].([]interface{})
	findColumn := func(columns interface{}, name string) map[string]interface{} {
		switch typedColumns := columns.(type) {
		case []interface{}:
			for _, rawColumn := range typedColumns {
				column, ok := rawColumn.(map[string]interface{})
				if ok && strings.EqualFold(strings.TrimSpace(fmt.Sprint(column["name"])), strings.TrimSpace(name)) {
					return column
				}
			}
		case []map[string]interface{}:
			for _, column := range typedColumns {
				if strings.EqualFold(strings.TrimSpace(fmt.Sprint(column["name"])), strings.TrimSpace(name)) {
					return column
				}
			}
		}
		return nil
	}
	for index, childName := range childColumns {
		childColumn := findColumn(childInfoColumns, childName)
		parentColumn := findColumn(parentInfo.Columns, refColumns[index])
		if childColumn == nil {
			return fmt.Errorf("foreign key column '%s' does not exist", childName)
		}
		if parentColumn == nil {
			return fmt.Errorf("referenced column '%s' does not exist", refColumns[index])
		}
		if !foreignKeyColumnTypesCompatible(childColumn, parentColumn) {
			return fmt.Errorf("foreign key column '%s' type %s is incompatible with referenced column '%s' type %s", childName, foreignKeyColumnTypeDescription(childColumn), refColumns[index], foreignKeyColumnTypeDescription(parentColumn))
		}
	}
	return nil
}

func validateForeignKeySetNullColumns(childTableInfo map[string]interface{}, childColumns []string, onDelete, onUpdate string) error {
	if normalizeReferentialAction(onDelete) != "set null" && normalizeReferentialAction(onUpdate) != "set null" {
		return nil
	}
	columns, _ := childTableInfo["columns"].([]interface{})
	for _, childName := range childColumns {
		var childColumn map[string]interface{}
		for _, rawColumn := range columns {
			column, ok := rawColumn.(map[string]interface{})
			if ok && strings.EqualFold(strings.TrimSpace(fmt.Sprint(column["name"])), strings.TrimSpace(childName)) {
				childColumn = column
				break
			}
		}
		if childColumn == nil {
			continue
		}
		if nullable, present := childColumn["nullable"].(bool); present && !nullable {
			return fmt.Errorf("foreign key column '%s' must be nullable for SET NULL referential action", childName)
		}
	}
	return nil
}

func (e *XMySQLExecutor) foreignKeyConstraintNameExists(schemaName, currentTable, name string) (bool, error) {
	if e == nil || strings.TrimSpace(schemaName) == "" || strings.TrimSpace(name) == "" || strings.EqualFold(strings.TrimSpace(name), "<nil>") {
		return false, nil
	}
	entries, err := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), schemaName))
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(strings.ToLower(entry.Name()), ".frm") || strings.EqualFold(strings.TrimSuffix(entry.Name(), ".frm"), currentTable) {
			continue
		}
		info, err := e.metadataRepo().ReadTableMetadata(filepath.Join(e.getDataDir(), schemaName, entry.Name()))
		if err != nil {
			return false, err
		}
		foreignKeys, _ := info["foreign_keys"].([]interface{})
		for _, rawForeignKey := range foreignKeys {
			foreignKey, ok := rawForeignKey.(map[string]interface{})
			if ok && strings.EqualFold(strings.TrimSpace(fmt.Sprint(foreignKey["name"])), strings.TrimSpace(name)) {
				return true, nil
			}
		}
	}
	return false, nil
}

func foreignKeyColumnTypeDescription(column map[string]interface{}) string {
	if column == nil {
		return "<unknown>"
	}
	base := strings.ToUpper(strings.TrimSpace(fmt.Sprint(column["type"])))
	if base == "" || base == "<NIL>" {
		base = "<unknown>"
	}
	if unsigned, _ := column["unsigned"].(bool); unsigned {
		base += " UNSIGNED"
	}
	return base
}

func foreignKeyColumnTypesCompatible(child, parent map[string]interface{}) bool {
	childType := normalizeForeignKeyColumnType(child)
	parentType := normalizeForeignKeyColumnType(parent)
	if childType == "" || parentType == "" {
		return true
	}
	if isForeignKeyIntegerType(childType) || isForeignKeyIntegerType(parentType) {
		return childType == parentType && foreignKeyColumnUnsigned(child) == foreignKeyColumnUnsigned(parent)
	}
	if isForeignKeyDecimalType(childType) || isForeignKeyDecimalType(parentType) {
		return childType == parentType && foreignKeyColumnUnsigned(child) == foreignKeyColumnUnsigned(parent) &&
			foreignKeyColumnNumber(child, "length") == foreignKeyColumnNumber(parent, "length") &&
			foreignKeyColumnNumber(child, "scale") == foreignKeyColumnNumber(parent, "scale")
	}
	if isForeignKeyStringType(childType) || isForeignKeyStringType(parentType) {
		if childType != parentType {
			return false
		}
		return foreignKeyOptionalStringEqual(child, parent, "charset") && foreignKeyOptionalStringEqual(child, parent, "collate")
	}
	return childType == parentType
}

func normalizeForeignKeyColumnType(column map[string]interface{}) string {
	if column == nil {
		return ""
	}
	typeName := strings.ToUpper(strings.TrimSpace(fmt.Sprint(column["type"])))
	if index := strings.Index(typeName, "("); index >= 0 {
		typeName = typeName[:index]
	}
	switch typeName {
	case "INTEGER":
		return "INT"
	case "DEC":
		return "DECIMAL"
	case "NUMERIC":
		return "DECIMAL"
	case "CHARACTER VARYING":
		return "VARCHAR"
	default:
		return typeName
	}
}

func isForeignKeyIntegerType(typeName string) bool {
	switch typeName {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT", "YEAR", "BIT":
		return true
	default:
		return false
	}
}

func isForeignKeyDecimalType(typeName string) bool {
	switch typeName {
	case "DECIMAL", "FLOAT", "DOUBLE":
		return true
	default:
		return false
	}
}

func isForeignKeyStringType(typeName string) bool {
	switch typeName {
	case "CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "BINARY", "VARBINARY", "TINYBLOB", "BLOB", "MEDIUMBLOB", "LONGBLOB":
		return true
	default:
		return false
	}
}

func foreignKeyColumnUnsigned(column map[string]interface{}) bool {
	unsigned, _ := column["unsigned"].(bool)
	return unsigned
}

func foreignKeyColumnNumber(column map[string]interface{}, key string) int64 {
	if column == nil {
		return 0
	}
	switch value := column[key].(type) {
	case int:
		return int64(value)
	case int64:
		return value
	case float64:
		return int64(value)
	case string:
		parsed, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		return parsed
	default:
		parsed, _ := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(value)), 10, 64)
		return parsed
	}
}

func foreignKeyOptionalStringEqual(left, right map[string]interface{}, key string) bool {
	leftValue := strings.TrimSpace(fmt.Sprint(left[key]))
	rightValue := strings.TrimSpace(fmt.Sprint(right[key]))
	if leftValue == "" || leftValue == "<nil>" || rightValue == "" || rightValue == "<nil>" {
		return true
	}
	return strings.EqualFold(leftValue, rightValue)
}

func (e *XMySQLExecutor) validateExistingRowsAgainstForeignKey(dbName, tableName, name string, columns []string, refSchema string, refTable string, refColumns []string) error {
	if e == nil || e.tableStorageManager == nil {
		return fmt.Errorf("cannot validate foreign key '%s': table storage manager is not initialized", name)
	}
	childMeta, err := (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), dbName, tableName)
	if err != nil {
		return fmt.Errorf("cannot validate foreign key '%s': load child table metadata: %w", name, err)
	}
	parentMeta, err := (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), refSchema, refTable)
	if err != nil {
		return fmt.Errorf("cannot validate foreign key '%s': load referenced table metadata: %w", name, err)
	}
	for _, refColumn := range refColumns {
		found := false
		for _, column := range parentMeta.Columns {
			if column != nil && strings.EqualFold(column.Name, refColumn) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("referenced column '%s' does not exist", refColumn)
		}
	}
	childBTree, err := e.tableStorageManager.CreateBTreeManagerForTable(context.Background(), dbName, tableName)
	if err != nil {
		return fmt.Errorf("cannot validate foreign key '%s': create child scanner: %w", name, err)
	}
	rows, err := NewClusteredIndexScanner(childBTree, childMeta).Scan(context.Background(), nil)
	if err != nil {
		return fmt.Errorf("cannot validate foreign key '%s': scan existing rows: %w", name, err)
	}
	dml := &StorageIntegratedDMLExecutor{
		dataDir:             e.getDataDir(),
		tableStorageManager: e.tableStorageManager,
		tableName:           tableName,
	}
	if err := dml.validateRowsAgainstForeignKeys(context.Background(), rows, dbName, tableName, childMeta, []foreignKeyRuntimeMeta{{
		Columns: columns, RefSchema: refSchema, RefTable: refTable, RefColumns: refColumns,
	}}); err != nil {
		return fmt.Errorf("foreign key '%s' is violated by an existing row: %w", name, err)
	}
	return nil
}

func (e *XMySQLExecutor) alterCheckMetadata(dbName, tableName, name, expression string, enforced, add bool) error {
	if dbName == "" || tableName == "" {
		return fmt.Errorf("no database selected")
	}
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	checks, _ := tableInfo["checks"].([]interface{})
	names, _ := tableInfo["check_names"].(map[string]interface{})
	if names == nil {
		names = make(map[string]interface{})
	}
	enforcedByName, _ := tableInfo["check_enforced"].(map[string]interface{})
	if enforcedByName == nil {
		enforcedByName = make(map[string]interface{})
	}
	if add {
		if name == "" {
			name = fmt.Sprintf("check_%d", len(checks)+1)
		}
		if _, exists := names[strings.ToLower(name)]; exists {
			return fmt.Errorf("duplicate check constraint '%s'", name)
		}
		if enforced {
			if err := e.validateExistingRowsAgainstCheck(dbName, tableName, name, expression); err != nil {
				return err
			}
		}
		checks = append(checks, expression)
		names[strings.ToLower(name)] = expression
		enforcedByName[strings.ToLower(name)] = enforced
	} else {
		value, exists := names[strings.ToLower(name)]
		if !exists {
			return fmt.Errorf("check constraint '%s' does not exist", name)
		}
		expression, _ = value.(string)
		filtered := make([]interface{}, 0, len(checks))
		removed := false
		for _, check := range checks {
			if !removed && strings.EqualFold(fmt.Sprint(check), expression) {
				removed = true
				continue
			}
			filtered = append(filtered, check)
		}
		if !removed {
			return fmt.Errorf("check constraint '%s' metadata is inconsistent", name)
		}
		checks = filtered
		delete(names, strings.ToLower(name))
		delete(enforcedByName, strings.ToLower(name))
	}
	tableInfo["checks"] = checks
	tableInfo["check_names"] = names
	tableInfo["check_enforced"] = enforcedByName
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

func (e *XMySQLExecutor) validateExistingRowsAgainstCheck(dbName, tableName, name, expression string) error {
	if e == nil || e.tableStorageManager == nil {
		return fmt.Errorf("cannot validate check constraint '%s': table storage manager is not initialized", name)
	}
	tableMeta, err := (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), dbName, tableName)
	if err != nil {
		return fmt.Errorf("cannot validate check constraint '%s': load table metadata: %w", name, err)
	}
	btreeManager, err := e.tableStorageManager.CreateBTreeManagerForTable(context.Background(), dbName, tableName)
	if err != nil {
		return fmt.Errorf("cannot validate check constraint '%s': create table scanner: %w", name, err)
	}
	rows, err := NewClusteredIndexScanner(btreeManager, tableMeta).Scan(context.Background(), nil)
	if err != nil {
		return fmt.Errorf("cannot validate check constraint '%s': scan existing rows: %w", name, err)
	}
	for _, row := range rows {
		if row == nil {
			continue
		}
		truth, err := evaluateCheckConstraint(expression, row.ColumnValues)
		if err != nil {
			return fmt.Errorf("cannot validate check constraint '%s': evaluation failed: %w", name, err)
		}
		if truth != sqlTruthTrue && truth != sqlTruthUnknown {
			return fmt.Errorf("check constraint '%s' is violated by an existing row", name)
		}
	}
	return nil
}

func (e *XMySQLExecutor) alterCheckEnforcement(dbName, tableName, name string, enforced bool) error {
	if dbName == "" || tableName == "" {
		return fmt.Errorf("no database selected")
	}
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	names, _ := tableInfo["check_names"].(map[string]interface{})
	key := strings.ToLower(strings.TrimSpace(name))
	if names == nil {
		return fmt.Errorf("check constraint '%s' does not exist", name)
	}
	if _, exists := names[key]; !exists {
		return fmt.Errorf("check constraint '%s' does not exist", name)
	}
	if enforced {
		expression, ok := names[key].(string)
		if !ok || strings.TrimSpace(expression) == "" {
			return fmt.Errorf("check constraint '%s' metadata is invalid", name)
		}
		if err := e.validateExistingRowsAgainstCheck(dbName, tableName, name, expression); err != nil {
			return err
		}
	}
	enforcedByName, _ := tableInfo["check_enforced"].(map[string]interface{})
	if enforcedByName == nil {
		enforcedByName = make(map[string]interface{})
	}
	enforcedByName[key] = enforced
	tableInfo["check_enforced"] = enforcedByName
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

func (e *XMySQLExecutor) alterColumnDefaultMetadata(dbName, tableName, columnName, defaultValue string, setDefault bool) error {
	if dbName == "" || tableName == "" {
		return fmt.Errorf("no database selected")
	}
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	columns, _ := tableInfo["columns"].([]interface{})
	found := false
	for _, raw := range columns {
		column, ok := raw.(map[string]interface{})
		if !ok || !strings.EqualFold(fmt.Sprint(column["name"]), columnName) {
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
		return fmt.Errorf("column '%s' does not exist", columnName)
	}
	tableInfo["columns"] = columns
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

func (e *XMySQLExecutor) renameAlterColumnMetadata(dbName, tableName, oldName, newName string) error {
	if dbName == "" || tableName == "" {
		return fmt.Errorf("no database selected")
	}
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	columns, _ := tableInfo["columns"].([]interface{})
	found := false
	for _, value := range columns {
		if column, ok := value.(map[string]interface{}); ok && strings.EqualFold(fmt.Sprint(column["name"]), oldName) {
			column["name"] = newName
			found = true
		}
	}
	if !found {
		return fmt.Errorf("column '%s' does not exist", oldName)
	}
	if err := renameColumnReferences(tableInfo, oldName, newName); err != nil {
		return err
	}
	if err := e.renameReferencedForeignKeyColumns(dbName, tableName, oldName, newName); err != nil {
		return err
	}
	tableInfo["columns"] = columns
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

func (e *XMySQLExecutor) replaceAlterColumnMetadata(dbName, tableName, oldName, newName, definition string) error {
	if dbName == "" || tableName == "" {
		return fmt.Errorf("no database selected")
	}
	frmPath := filepath.Join(e.getDataDir(), dbName, tableName+".frm")
	tableInfo, err := e.metadataRepo().ReadTableMetadata(frmPath)
	if err != nil {
		return err
	}
	cleanDefinition, first, afterColumn := parseColumnPosition(definition)
	parsed := parseCreateTableColumnsFallback("create table alter_target (" + newName + " " + cleanDefinition + ")")
	if len(parsed) != 1 {
		return fmt.Errorf("invalid column definition for '%s'", newName)
	}
	if typeName, ok := parsed[0]["type"].(string); ok {
		parsed[0]["type"] = strings.ToLower(typeName)
	}
	columns, _ := tableInfo["columns"].([]interface{})
	found := false
	alteredIndex := -1
	for i, value := range columns {
		column, ok := value.(map[string]interface{})
		if !ok || !strings.EqualFold(fmt.Sprint(column["name"]), oldName) {
			continue
		}
		updated := parsed[0]
		// MODIFY keeps the name; CHANGE supplies a new one.
		updated["name"] = newName
		for key, value := range column {
			if _, exists := updated[key]; !exists && (key == "primary" || key == "unique" || key == "auto_increment" || key == "generated" || key == "generated_expression") {
				updated[key] = value
			}
		}
		columns[i] = updated
		found = true
		alteredIndex = i
		break
	}
	if !found {
		return fmt.Errorf("column '%s' does not exist", oldName)
	}
	if first || afterColumn != "" {
		column := columns[alteredIndex]
		remaining := append([]interface{}(nil), columns[:alteredIndex]...)
		remaining = append(remaining, columns[alteredIndex+1:]...)
		if first {
			columns = append([]interface{}{column}, remaining...)
		} else {
			position := -1
			for i, value := range remaining {
				if candidate, ok := value.(map[string]interface{}); ok && strings.EqualFold(fmt.Sprint(candidate["name"]), afterColumn) {
					position = i
					break
				}
			}
			if position < 0 {
				return fmt.Errorf("column '%s' does not exist", afterColumn)
			}
			remaining = append(remaining, nil)
			copy(remaining[position+2:], remaining[position+1:])
			remaining[position+1] = column
			columns = remaining
		}
	}
	if !strings.EqualFold(oldName, newName) {
		if err := renameColumnReferences(tableInfo, oldName, newName); err != nil {
			return err
		}
		if err := e.renameReferencedForeignKeyColumns(dbName, tableName, oldName, newName); err != nil {
			return err
		}
	}
	tableInfo["columns"] = columns
	return e.metadataRepo().WriteTableMetadataAtomic(frmPath, tableInfo)
}

func renameColumnReferences(tableInfo map[string]interface{}, oldName, newName string) error {
	columns, _ := tableInfo["columns"].([]interface{})
	for _, value := range columns {
		column, ok := value.(map[string]interface{})
		if !ok {
			continue
		}
		if expression, ok := column["generated_expression"].(string); ok {
			column["generated_expression"] = renameSQLIdentifier(expression, oldName, newName)
		}
	}
	indexes, _ := tableInfo["indexes"].([]interface{})
	for _, value := range indexes {
		index, ok := value.(map[string]interface{})
		if !ok {
			continue
		}
		columns, _ := index["columns"].([]interface{})
		for i, column := range columns {
			if strings.EqualFold(fmt.Sprint(column), oldName) {
				columns[i] = newName
			}
		}
		index["columns"] = columns
	}
	foreignKeys, _ := tableInfo["foreign_keys"].([]interface{})
	for _, value := range foreignKeys {
		foreignKey, ok := value.(map[string]interface{})
		if !ok {
			continue
		}
		columns, _ := foreignKey["columns"].([]interface{})
		for index, column := range columns {
			if strings.EqualFold(fmt.Sprint(column), oldName) {
				columns[index] = newName
			}
		}
		foreignKey["columns"] = columns
		if rawDefinition, ok := foreignKey["raw_definition"].(string); ok {
			foreignKey["raw_definition"] = renameSQLIdentifier(rawDefinition, oldName, newName)
		}
	}
	checks, _ := tableInfo["checks"].([]interface{})
	for index, value := range checks {
		if expression, ok := value.(string); ok {
			checks[index] = renameSQLIdentifier(expression, oldName, newName)
		}
	}
	tableInfo["checks"] = checks
	checkNames, _ := tableInfo["check_names"].(map[string]interface{})
	for name, value := range checkNames {
		if expression, ok := value.(string); ok {
			checkNames[name] = renameSQLIdentifier(expression, oldName, newName)
		}
	}
	tableInfo["check_names"] = checkNames
	return nil
}

func renameSQLIdentifier(expression, oldName, newName string) string {
	oldName = strings.Trim(oldName, "`")
	if oldName == "" || strings.EqualFold(oldName, newName) {
		return expression
	}
	return replaceSQLIdent(expression, oldName, newName)
}

func foreignKeyReferencesParent(foreignKey map[string]interface{}, childDB, parentDB, parentTable string) bool {
	if !strings.EqualFold(strings.Trim(strings.TrimSpace(fmt.Sprint(foreignKey["ref_table"])), "`"), parentTable) {
		return false
	}
	refDB := strings.Trim(strings.TrimSpace(fmt.Sprint(foreignKey["ref_schema"])), "`")
	if refDB == "" {
		refDB = childDB
	}
	return strings.EqualFold(refDB, parentDB)
}

func (e *XMySQLExecutor) renameReferencedForeignKeyColumns(dbName, tableName, oldName, newName string) error {
	dataDir := e.getDataDir()
	schemas, err := e.metadataFileSystem().ReadDir(dataDir)
	if err != nil {
		return fmt.Errorf("read data directory metadata failed: %v", err)
	}
	for _, schemaEntry := range schemas {
		if !schemaEntry.IsDir() {
			continue
		}
		childDB := schemaEntry.Name()
		entries, readErr := e.metadataFileSystem().ReadDir(filepath.Join(dataDir, childDB))
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".frm") {
				continue
			}
			path := filepath.Join(dataDir, childDB, entry.Name())
			foreignTable, readErr := e.metadataRepo().ReadTableMetadata(path)
			if readErr != nil {
				return readErr
			}
			foreignKeys, _ := foreignTable["foreign_keys"].([]interface{})
			changed := false
			for _, value := range foreignKeys {
				foreignKey, ok := value.(map[string]interface{})
				if !ok || !foreignKeyReferencesParent(foreignKey, childDB, dbName, tableName) {
					continue
				}
				columns, _ := foreignKey["ref_columns"].([]interface{})
				for index, column := range columns {
					if strings.EqualFold(fmt.Sprint(column), oldName) {
						columns[index] = newName
						changed = true
					}
				}
				foreignKey["ref_columns"] = columns
			}
			if changed {
				foreignTable["foreign_keys"] = foreignKeys
				if writeErr := e.metadataRepo().WriteTableMetadataAtomic(path, foreignTable); writeErr != nil {
					return writeErr
				}
			}
		}
	}
	return nil
}

func (e *XMySQLExecutor) renameReferencedForeignKeyTable(oldDB, oldTable, newDB, newTable string) error {
	dataDir := e.getDataDir()
	schemas, err := e.metadataFileSystem().ReadDir(dataDir)
	if err != nil {
		return fmt.Errorf("read data directory metadata failed: %v", err)
	}
	for _, schemaEntry := range schemas {
		if !schemaEntry.IsDir() {
			continue
		}
		childDB := schemaEntry.Name()
		entries, readErr := e.metadataFileSystem().ReadDir(filepath.Join(dataDir, childDB))
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".frm") {
				continue
			}
			path := filepath.Join(dataDir, childDB, entry.Name())
			childTable, readErr := e.metadataRepo().ReadTableMetadata(path)
			if readErr != nil {
				return readErr
			}
			foreignKeys, _ := childTable["foreign_keys"].([]interface{})
			changed := false
			for _, value := range foreignKeys {
				foreignKey, ok := value.(map[string]interface{})
				if !ok || !foreignKeyReferencesParent(foreignKey, childDB, oldDB, oldTable) {
					continue
				}
				foreignKey["ref_schema"] = newDB
				foreignKey["ref_table"] = newTable
				if rawDefinition, ok := foreignKey["raw_definition"].(string); ok && strings.TrimSpace(rawDefinition) != "" {
					foreignKey["raw_definition"] = rewriteForeignKeyReferenceTable(rawDefinition, oldDB, oldTable, newDB, newTable)
				}
				changed = true
			}
			if changed {
				childTable["foreign_keys"] = foreignKeys
				if writeErr := e.metadataRepo().WriteTableMetadataAtomic(path, childTable); writeErr != nil {
					return writeErr
				}
			}
		}
	}
	return nil
}

func rewriteForeignKeyReferenceTable(definition, oldDB, oldTable, newDB, newTable string) string {
	qualifiedTarget := newDB + "." + newTable
	lower := strings.ToLower(definition)
	marker := "references"
	var builder strings.Builder
	start := 0
	for start < len(lower) {
		at := strings.Index(lower[start:], marker)
		if at < 0 {
			builder.WriteString(definition[start:])
			break
		}
		at += start
		if at > 0 && isSQLIdentByte(lower[at-1]) {
			builder.WriteString(definition[start : at+1])
			start = at + 1
			continue
		}
		cursor := at + len(marker)
		if cursor < len(lower) && isSQLIdentByte(lower[cursor]) {
			builder.WriteString(definition[start : at+1])
			start = at + 1
			continue
		}
		spaceEnd := cursor
		for spaceEnd < len(lower) && isSQLSpaceByte(lower[spaceEnd]) {
			spaceEnd++
		}
		if spaceEnd == cursor {
			builder.WriteString(definition[start : at+1])
			start = at + 1
			continue
		}
		refEnd, matched := consumeOptionalQualifiedTable(lower[spaceEnd:], strings.ToLower(oldDB), strings.ToLower(oldTable))
		if !matched {
			builder.WriteString(definition[start : at+1])
			start = at + 1
			continue
		}
		builder.WriteString(definition[start:spaceEnd])
		builder.WriteString(qualifiedTarget)
		start = spaceEnd + refEnd
	}
	return builder.String()
}

func consumeOptionalQualifiedTable(lower, oldDB, oldTable string) (int, bool) {
	cursor := 0
	if oldDB != "" && strings.HasPrefix(lower, oldDB) && (len(lower) == len(oldDB) || !isSQLIdentByte(lower[len(oldDB)])) {
		cursor = len(oldDB)
	} else if strings.HasPrefix(lower, "`") {
		end := strings.IndexByte(lower[1:], '`')
		if end >= 0 && strings.EqualFold(lower[1:1+end], oldDB) {
			cursor = 2 + end
		}
	}
	if cursor > 0 {
		for cursor < len(lower) && isSQLSpaceByte(lower[cursor]) {
			cursor++
		}
		if cursor >= len(lower) || lower[cursor] != '.' {
			return 0, false
		}
		cursor++
		for cursor < len(lower) && isSQLSpaceByte(lower[cursor]) {
			cursor++
		}
	}
	if strings.HasPrefix(lower[cursor:], "`") {
		end := strings.IndexByte(lower[cursor+1:], '`')
		if end < 0 || !strings.EqualFold(lower[cursor+1:cursor+1+end], oldTable) {
			return 0, false
		}
		return cursor + 2 + end, true
	}
	if len(lower[cursor:]) < len(oldTable) || !strings.HasPrefix(lower[cursor:], oldTable) {
		return 0, false
	}
	after := cursor + len(oldTable)
	if after < len(lower) && isSQLIdentByte(lower[after]) {
		return 0, false
	}
	return after, true
}

func (e *XMySQLExecutor) validateReferencedForeignKeysAfterColumnDrop(dbName, tableName, droppedColumn string) error {
	if e == nil {
		return nil
	}
	schemas, err := e.metadataFileSystem().ReadDir(e.getDataDir())
	if err != nil {
		return fmt.Errorf("read data directory metadata failed: %v", err)
	}
	for _, schemaEntry := range schemas {
		if !schemaEntry.IsDir() {
			continue
		}
		childDB := schemaEntry.Name()
		entries, readErr := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), childDB))
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".frm") {
				continue
			}
			foreignTableName := strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
			foreignTable, readErr := e.metadataRepo().ReadTableMetadata(filepath.Join(e.getDataDir(), childDB, entry.Name()))
			if readErr != nil {
				return readErr
			}
			foreignKeys, _ := foreignTable["foreign_keys"].([]interface{})
			for _, rawForeignKey := range foreignKeys {
				foreignKey, ok := rawForeignKey.(map[string]interface{})
				if !ok || !foreignKeyReferencesParent(foreignKey, childDB, dbName, tableName) {
					continue
				}
				refColumns, _ := foreignKey["ref_columns"].([]interface{})
				for _, rawColumn := range refColumns {
					if strings.EqualFold(strings.Trim(strings.TrimSpace(fmt.Sprint(rawColumn)), "`"), droppedColumn) {
						return fmt.Errorf("cannot drop column '%s': foreign key constraint '%s' in table '%s.%s' references it", droppedColumn, foreignKey["name"], childDB, foreignTableName)
					}
				}
			}
		}
	}
	return nil
}

func (e *XMySQLExecutor) validateForeignKeyDependenciesBeforeTableDrop(dbName, tableName string) error {
	if e == nil {
		return nil
	}
	schemas, err := e.metadataFileSystem().ReadDir(e.getDataDir())
	if err != nil {
		return fmt.Errorf("read data directory metadata failed: %v", err)
	}
	for _, schemaEntry := range schemas {
		if !schemaEntry.IsDir() {
			continue
		}
		childDB := schemaEntry.Name()
		entries, readErr := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), childDB))
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".frm") {
				continue
			}
			foreignTableName := strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
			if strings.EqualFold(childDB, dbName) && strings.EqualFold(foreignTableName, tableName) {
				continue
			}
			foreignTable, readErr := e.metadataRepo().ReadTableMetadata(filepath.Join(e.getDataDir(), childDB, entry.Name()))
			if readErr != nil {
				return readErr
			}
			foreignKeys, _ := foreignTable["foreign_keys"].([]interface{})
			for _, rawForeignKey := range foreignKeys {
				foreignKey, ok := rawForeignKey.(map[string]interface{})
				if ok && foreignKeyReferencesParent(foreignKey, childDB, dbName, tableName) {
					return fmt.Errorf("cannot drop table '%s': foreign key constraint '%s' in table '%s.%s' references it", tableName, foreignKey["name"], childDB, foreignTableName)
				}
			}
		}
	}
	return nil
}

func (e *XMySQLExecutor) validateForeignKeyDependenciesBeforeTableTruncate(dbName, tableName string) error {
	if e == nil {
		return nil
	}
	schemas, err := e.metadataFileSystem().ReadDir(e.getDataDir())
	if err != nil {
		return fmt.Errorf("read data directory metadata failed: %v", err)
	}
	for _, schemaEntry := range schemas {
		if !schemaEntry.IsDir() {
			continue
		}
		childDB := schemaEntry.Name()
		entries, readErr := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), childDB))
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".frm") {
				continue
			}
			foreignTableName := strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
			foreignTable, readErr := e.metadataRepo().ReadTableMetadata(filepath.Join(e.getDataDir(), childDB, entry.Name()))
			if readErr != nil {
				return readErr
			}
			foreignKeys, _ := foreignTable["foreign_keys"].([]interface{})
			for _, rawForeignKey := range foreignKeys {
				foreignKey, ok := rawForeignKey.(map[string]interface{})
				if ok && foreignKeyReferencesParent(foreignKey, childDB, dbName, tableName) {
					return fmt.Errorf("cannot truncate table '%s.%s': foreign key constraint '%s' in table '%s.%s' references it", dbName, tableName, foreignKey["name"], childDB, foreignTableName)
				}
			}
		}
	}
	return nil
}

func (e *XMySQLExecutor) validateReferencedForeignKeyIndexDrop(dbName, tableName, indexName string, parentTableInfo map[string]interface{}) error {
	if e == nil {
		return nil
	}
	indexes, _ := parentTableInfo["indexes"].([]interface{})
	var targetColumns []string
	for _, rawIndex := range indexes {
		index, ok := rawIndex.(map[string]interface{})
		if ok && strings.EqualFold(fmt.Sprint(index["name"]), indexName) {
			targetColumns = metadataIdentifierList(index["columns"])
			break
		}
	}
	if len(targetColumns) == 0 {
		return nil
	}
	schemas, err := e.metadataFileSystem().ReadDir(e.getDataDir())
	if err != nil {
		return fmt.Errorf("read data directory metadata failed: %v", err)
	}
	for _, schemaEntry := range schemas {
		if !schemaEntry.IsDir() {
			continue
		}
		childDB := schemaEntry.Name()
		entries, readErr := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), childDB))
		if readErr != nil {
			return readErr
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".frm") {
				continue
			}
			foreignTableName := strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
			foreignTable, readErr := e.metadataRepo().ReadTableMetadata(filepath.Join(e.getDataDir(), childDB, entry.Name()))
			if readErr != nil {
				return readErr
			}
			foreignKeys, _ := foreignTable["foreign_keys"].([]interface{})
			for _, rawForeignKey := range foreignKeys {
				foreignKey, ok := rawForeignKey.(map[string]interface{})
				if !ok || !foreignKeyReferencesParent(foreignKey, childDB, dbName, tableName) {
					continue
				}
				refColumns := metadataIdentifierList(foreignKey["ref_columns"])
				if !identifierPrefixMatches(targetColumns, refColumns) {
					continue
				}
				coveredByOtherIndex := false
				for _, rawIndex := range indexes {
					index, ok := rawIndex.(map[string]interface{})
					if !ok || strings.EqualFold(fmt.Sprint(index["name"]), indexName) {
						continue
					}
					if identifierPrefixMatches(metadataIdentifierList(index["columns"]), refColumns) {
						coveredByOtherIndex = true
						break
					}
				}
				if !coveredByOtherIndex {
					return fmt.Errorf("cannot drop index '%s': foreign key constraint '%s' in table '%s.%s' references it", indexName, foreignKey["name"], childDB, foreignTableName)
				}
			}
		}
	}
	return nil
}
