package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// executeShowStatement 执行 SHOW 语句
func (e *XMySQLExecutor) executeShowStatement(ctx *ExecutionContext, stmt *sqlparser.Show, session server.MySQLServerSession) {
	logger.Debugf(" [executeShowStatement] 处理SHOW语句: %s", stmt.Type)
	if isShowCharacterSetQuery(ctx.RawQuery) {
		e.executeShowCharacterSet(ctx, ctx.RawQuery)
		return
	}
	if isShowCollationQuery(ctx.RawQuery) {
		e.executeShowCollation(ctx, ctx.RawQuery)
		return
	}
	if isShowTableStatusQuery(ctx.RawQuery) {
		e.executeShowTableStatus(ctx, ctx.RawQuery, session)
		return
	}
	if isShowTriggersQuery(ctx.RawQuery) {
		e.executeShowTriggers(ctx, ctx.RawQuery, session)
		return
	}
	if isShowEventsQuery(ctx.RawQuery) {
		e.executeShowEvents(ctx, ctx.RawQuery, session)
		return
	}
	if routineType := showRoutineStatusType(ctx.RawQuery); routineType != "" {
		e.executeShowRoutineStatus(ctx, ctx.RawQuery, session, routineType)
		return
	}
	if isShowMasterStatusQuery(ctx.RawQuery) {
		e.executeShowMasterStatus(ctx)
		return
	}
	if isShowReplicaHostsQuery(ctx.RawQuery) {
		e.executeShowReplicaHosts(ctx)
		return
	}
	if isShowBinaryLogsQuery(ctx.RawQuery) {
		e.executeShowBinaryLogs(ctx)
		return
	}
	if isShowBinlogEventsQuery(ctx.RawQuery) {
		e.executeShowBinlogEvents(ctx)
		return
	}
	if isShowRelaylogEventsQuery(ctx.RawQuery) {
		e.executeShowRelaylogEvents(ctx)
		return
	}

	showType := normalizedShowExecutionType(stmt, ctx.RawQuery)
	rawShow := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(ctx.RawQuery, ";")))
	if rawShow == "show count(*) warnings" || rawShow == "show count(*) errors" {
		e.executeShowWarningCount(ctx, strings.HasSuffix(rawShow, "errors"))
		return
	}

	switch showType {
	case "databases":
		e.executeShowDatabases(ctx)
	case "tables":
		e.executeShowTables(ctx, stmt, session, "")
	case "columns", "fields":
		e.executeShowColumns(ctx, stmt, "")
	case "index", "indexes", "keys":
		e.executeShowIndex(ctx, ctx.RawQuery)
	case "variables":
		e.executeShowVariables(ctx, stmt)
	case "status":
		e.executeShowStatus(ctx, stmt)
	case "processlist":
		e.executeShowProcesslist(ctx, session)
	case "replica", "slave":
		e.executeShowReplicaStatus(ctx)
	case "create table":
		e.executeShowCreateTable(ctx, stmt)
	case "engines":
		e.executeShowEngines(ctx)
	case "storage":
		e.executeShowEngines(ctx)
	case "open":
		e.executeShowOpenTables(ctx, stmt, session, ctx.RawQuery)
	case "plugins":
		e.executeShowPlugins(ctx, ctx.RawQuery)
	case "engine":
		e.executeShowEngineInnoDBStatus(ctx)
	case "warnings":
		e.executeShowWarnings(ctx)
	case "errors":
		e.executeShowErrors(ctx)
	default:
		logger.Warnf(" [executeShowStatement] 不支持的SHOW类型: %s", showType)
		ctx.Results <- &Result{
			Err:        fmt.Errorf("unsupported SHOW type: %s", showType),
			ResultType: "ERROR",
		}
	}
}

func (e *XMySQLExecutor) executeShowWarningCount(ctx *ExecutionContext, errorsOnly bool) {
	count := int64(0)
	for _, warning := range sessionWarnings(ctx) {
		isError := strings.EqualFold(warning.Level, "error")
		if isError == errorsOnly {
			count++
		}
	}
	column := "@@session.warning_count"
	if errorsOnly {
		column = "@@session.error_count"
	}
	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data: map[string]interface{}{
			"columns": []string{column},
			"rows":    [][]interface{}{{count}},
		},
	}
}

func (e *XMySQLExecutor) executeShowPlugins(ctx *ExecutionContext, rawQuery string) {
	columns := []string{"Name", "Status", "Type", "Library", "License", "Load_option"}
	rows := [][]interface{}{
		{"InnoDB", "ACTIVE", "STORAGE ENGINE", nil, "GPL", "DEFAULT"},
		{"mysql_native_password", "ACTIVE", "AUTHENTICATION", nil, "GPL", "ON"},
		{"caching_sha2_password", "ACTIVE", "AUTHENTICATION", nil, "GPL", "ON"},
		{"sha256_password", "ACTIVE", "AUTHENTICATION", nil, "GPL", "ON"},
	}
	show := stagedShowStatement(ctx)
	if pattern := extractShowLikePatternFromStmt(show); strings.TrimSpace(pattern) != "" {
		filtered := make([][]interface{}, 0, len(rows))
		for _, row := range rows {
			if sqlLikeMatch(fmt.Sprint(row[0]), pattern) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_QUERY,
		Data:       newCompatibilityTypedResult("plugins", columns, []string{"varchar", "varchar", "varchar", "varchar", "varchar", "varchar"}, rows),
	}
}

// executeShowOpenTables implements the catalog-visible form of SHOW OPEN
// TABLES (and the parser's SHOW OPEN SCHEMAS alias). The coordinator's live
// owner/status/mode snapshots provide a real current-use projection for
// In_use and Name_locked while durable table/view metadata remains
// discoverable. This is intentionally a lock-backed compatibility view, not a
// claim of byte-for-byte parity with MySQL's private table-cache internals.
func (e *XMySQLExecutor) executeShowOpenTables(ctx *ExecutionContext, stmt *sqlparser.Show, session server.MySQLServerSession, rawQuery string) {
	databaseFilter := showDatabaseFromAST(ctx, session)
	if databaseFilter != "" {
		if err := e.validateDatabaseExists(databaseFilter); err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
			return
		}
	}

	type openTable struct {
		database string
		table    string
		isView   bool
	}
	objects := make([]openTable, 0)
	seen := make(map[string]struct{})
	for _, table := range e.scanFrmTables() {
		if databaseFilter != "" && !strings.EqualFold(databaseFilter, table.schemaName) {
			continue
		}
		if !e.tableMetadataVisibleToSession(&ExecutionContext{Session: session}, table.schemaName, table.tableName, false) {
			continue
		}
		key := strings.ToLower(table.schemaName + "\x00" + table.tableName)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		objects = append(objects, openTable{database: table.schemaName, table: table.tableName})
	}
	for _, view := range e.scanViewTables(session) {
		if databaseFilter != "" && !strings.EqualFold(databaseFilter, view.schemaName) {
			continue
		}
		if !e.tableMetadataVisibleToSession(&ExecutionContext{Session: session}, view.schemaName, view.tableName, true) {
			continue
		}
		key := strings.ToLower(view.schemaName + "\x00" + view.tableName)
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		objects = append(objects, openTable{database: view.schemaName, table: view.tableName, isView: true})
	}
	sort.Slice(objects, func(i, j int) bool {
		if !strings.EqualFold(objects[i].database, objects[j].database) {
			return strings.ToLower(objects[i].database) < strings.ToLower(objects[j].database)
		}
		return strings.ToLower(objects[i].table) < strings.ToLower(objects[j].table)
	})

	rows := make([][]interface{}, 0, len(objects))
	for _, object := range objects {
		inUse, nameLocked := e.showOpenTableCounters(object.database, object.table)
		rows = append(rows, []interface{}{object.database, object.table, inUse, nameLocked})
	}
	likePattern := ResolveShowLikePattern("open tables", stmt, rawQuery)
	if strings.TrimSpace(likePattern) != "" {
		filtered := make([][]interface{}, 0, len(rows))
		for _, row := range rows {
			if len(row) > 1 && sqlLikeMatch(fmt.Sprint(row[1]), likePattern) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_QUERY,
		Data:       map[string]interface{}{"columns": []string{"Database", "Table", "In_use", "Name_locked"}, "rows": rows},
		Message:    fmt.Sprintf("Found %d open tables", len(rows)),
	}
}

func (e *XMySQLExecutor) showOpenTableCounters(databaseName, tableName string) (int64, int64) {
	if e == nil {
		return 0, 0
	}
	inUse := int64(0)
	nameLocked := int64(0)
	for _, snapshot := range e.getDDLCoordinator().MetadataLocks() {
		schema, table := compatibilityQualifiedTable(snapshot.Table, "")
		if !strings.EqualFold(schema, databaseName) || !strings.EqualFold(table, tableName) {
			continue
		}
		if strings.EqualFold(snapshot.Status, "GRANTED") {
			inUse++
		}
		if snapshot.Mode == tableLockWrite || strings.EqualFold(snapshot.Status, "PENDING") {
			nameLocked = 1
		}
	}
	return inUse, nameLocked
}

func (e *XMySQLExecutor) executeShowIndex(ctx *ExecutionContext, rawQuery string) {
	tableName, databaseName := "", ctx.DatabaseName
	if ctx != nil && ctx.Parsed != nil {
		if parsedShow, ok := ctx.Parsed.AST.(*sqlparser.Show); ok && !parsedShow.OnTable.IsEmpty() {
			tableName = parsedShow.OnTable.Name.String()
			if parsedShow.OnTable.Qualifier.String() != "" {
				databaseName = parsedShow.OnTable.Qualifier.String()
			}
		}
	}
	if tableName == "" {
		ctx.Results <- &Result{Err: fmt.Errorf("SHOW INDEX requires a table name"), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	physicalTableName, temporary := temporaryPhysicalTableName(ctx.Session, databaseName, tableName)
	if !temporary && !e.tableMetadataVisibleToSession(ctx, databaseName, tableName, false) {
		ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{
			"columns": []string{"Table", "Non_unique", "Key_name", "Seq_in_index", "Column_name", "Collation", "Cardinality", "Sub_part", "Packed", "Null", "Index_type", "Comment", "Index_comment", "Visible", "Expression"},
			"rows":    [][]interface{}{},
		}}
		return
	}
	frmPath := filepath.Join(e.getDataDir(), databaseName, physicalTableName+".frm")
	raw, err := e.metadataRepo().ReadFile(frmPath)
	if err != nil {
		ctx.Results <- &Result{Err: fmt.Errorf("read table metadata failed: %v", err), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	var tableInfo struct {
		Indexes []map[string]interface{} `json:"indexes"`
	}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		ctx.Results <- &Result{Err: fmt.Errorf("parse table metadata failed: %v", err), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	columns := []string{"Table", "Non_unique", "Key_name", "Seq_in_index", "Column_name", "Collation", "Cardinality", "Sub_part", "Packed", "Null", "Index_type", "Comment", "Index_comment", "Visible", "Expression"}
	rows := make([][]interface{}, 0)
	cardinality, _ := e.tableIndexCardinalities(ctx, databaseName, physicalTableName)
	for _, index := range tableInfo.Indexes {
		name := fmt.Sprint(index["name"])
		unique, _ := index["unique"].(bool)
		nonUnique := 1
		if unique {
			nonUnique = 0
		}
		visible := true
		if persistedVisible, ok := index["visible"].(bool); ok {
			visible = persistedVisible
		}
		visibleValue := "NO"
		if visible {
			visibleValue = "YES"
		}
		indexColumns, _ := index["columns"].([]interface{})
		for position, column := range indexColumns {
			cardinalityValue := cardinality[name]
			rows = append(rows, []interface{}{tableName, nonUnique, name, position + 1, fmt.Sprint(column), "A", cardinalityValue, nil, nil, "", "BTREE", "", "", visibleValue, nil})
		}
	}
	if e.vectorIndexManager != nil {
		for _, meta := range e.vectorIndexManager.CatalogRows() {
			if !strings.EqualFold(meta.SchemaName, databaseName) || !strings.EqualFold(meta.TableName, physicalTableName) {
				continue
			}
			rows = append(rows, []interface{}{tableName, 1, meta.IndexName, 1, meta.ColumnName, "A", nil, nil, nil, "", "HNSW",
				fmt.Sprintf("metric=%s m=%d ef_construction=%d", meta.Metric, meta.M, meta.EfConstruction), "", "YES", nil})
		}
	}
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": rows}, Message: fmt.Sprintf("Found %d indexes", len(rows))}
}

func (e *XMySQLExecutor) tableIndexCardinalities(ctx *ExecutionContext, databaseName, tableName string) (map[string]int64, error) {
	result := make(map[string]int64)
	if info, err := e.readPersistedTableInfo(databaseName, tableName); err == nil && info.Stats != nil {
		for name, stat := range info.Stats.IndexStats {
			result[name] = int64(stat.DistinctCount)
		}
		if len(result) > 0 {
			return result, nil
		}
	}
	stmt, err := sqlparser.Parse("select * from " + tableName)
	if err != nil {
		return result, err
	}
	selectStmt, ok := stmt.(*sqlparser.Select)
	if !ok {
		return result, fmt.Errorf("table cardinality source is not SELECT")
	}
	rows, err := e.executeSelectStatement(ctx, selectStmt, databaseName)
	if err != nil {
		return result, err
	}
	frmPath := filepath.Join(e.getDataDir(), databaseName, tableName+".frm")
	raw, err := e.metadataRepo().ReadFile(frmPath)
	if err != nil {
		return result, err
	}
	var info struct {
		Indexes []map[string]interface{} `json:"indexes"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		return result, err
	}
	for _, index := range info.Indexes {
		name := fmt.Sprint(index["name"])
		columns, _ := index["columns"].([]interface{})
		seen := make(map[string]struct{})
		for _, record := range rows.Records {
			parts := make([]string, 0, len(columns))
			for _, column := range columns {
				columnIndex := findResultColumn(rows.Columns, fmt.Sprint(column))
				if columnIndex < 0 || columnIndex >= len(record.GetValues()) {
					continue
				}
				parts = append(parts, windowValueKey(record.GetValues()[columnIndex]))
			}
			seen[strings.Join(parts, "|")] = struct{}{}
		}
		result[name] = int64(len(seen))
	}
	return result, nil
}

// executeShowStatementWithQuery 执行SHOW语句（带原始SQL）
func (e *XMySQLExecutor) executeShowStatementWithQuery(ctx *ExecutionContext, stmt *sqlparser.Show, session server.MySQLServerSession, rawQuery string) {
	logger.Debugf(" [executeShowStatementWithQuery] 处理SHOW语句: %s, rawQuery=%s", stmt.Type, rawQuery)
	structuredShow := stagedShowStatement(ctx) != nil
	showType := normalizedShowExecutionType(stmt, rawQuery)
	if structuredShow && stmt != nil {
		showType = normalizedShowExecutionType(stmt, rawQuery)
	}
	if showType == "character set" || (!structuredShow && showType == "" && isShowCharacterSetQuery(rawQuery)) {
		e.executeShowCharacterSet(ctx, rawQuery)
		return
	}
	if showType == "collation" || (!structuredShow && showType == "" && isShowCollationQuery(rawQuery)) {
		e.executeShowCollation(ctx, rawQuery)
		return
	}
	if showType == "table status" || (!structuredShow && isShowTableStatusQuery(rawQuery)) {
		e.executeShowTableStatus(ctx, rawQuery, session)
		return
	}
	if showType == "triggers" || (!structuredShow && isShowTriggersQuery(rawQuery)) {
		e.executeShowTriggers(ctx, rawQuery, session)
		return
	}
	if showType == "events" || (!structuredShow && isShowEventsQuery(rawQuery)) {
		e.executeShowEvents(ctx, rawQuery, session)
		return
	}
	routineType := ""
	if showType == "procedure status" {
		routineType = "procedure"
	}
	if showType == "function status" {
		routineType = "function"
	}
	if routineType == "" {
		if !structuredShow {
			routineType = showRoutineStatusType(rawQuery)
		}
	}
	if routineType != "" {
		e.executeShowRoutineStatus(ctx, rawQuery, session, routineType)
		return
	}
	if showType == "master status" || (!structuredShow && isShowMasterStatusQuery(rawQuery)) {
		e.executeShowMasterStatus(ctx)
		return
	}
	if showType == "slave hosts" || showType == "replica hosts" || (!structuredShow && isShowReplicaHostsQuery(rawQuery)) {
		e.executeShowReplicaHosts(ctx)
		return
	}
	if showType == "binary logs" || (!structuredShow && isShowBinaryLogsQuery(rawQuery)) {
		e.executeShowBinaryLogs(ctx)
		return
	}
	if showType == "binlog events" || (!structuredShow && isShowBinlogEventsQuery(rawQuery)) {
		e.executeShowBinlogEvents(ctx)
		return
	}
	if showType == "relaylog events" || (!structuredShow && isShowRelaylogEventsQuery(rawQuery)) {
		e.executeShowRelaylogEvents(ctx)
		return
	}
	if showType == "replica" || showType == "slave" || (!structuredShow && isShowReplicaStatusQuery(rawQuery)) {
		e.executeShowReplicaStatus(ctx)
		return
	}
	if showType == "engine" || (!structuredShow && isShowEngineInnoDBStatus(rawQuery)) {
		e.executeShowEngineInnoDBStatus(ctx)
		return
	}
	rawShow := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(rawQuery, ";")))
	if rawShow == "show count(*) warnings" || rawShow == "show count(*) errors" {
		e.executeShowWarningCount(ctx, strings.HasSuffix(rawShow, "errors"))
		return
	}

	switch showType {
	case "databases":
		e.executeShowDatabasesWithQuery(ctx, stmt, rawQuery)
	case "tables":
		e.executeShowTables(ctx, stmt, session, rawQuery)
	case "columns", "fields":
		e.executeShowColumns(ctx, stmt, rawQuery)
	case "index", "indexes", "keys":
		e.executeShowIndex(ctx, rawQuery)
	case "variables":
		e.executeShowVariablesWithQuery(ctx, stmt, rawQuery)
	case "status":
		e.executeShowStatusWithQuery(ctx, stmt, rawQuery)
	case "processlist":
		e.executeShowProcesslist(ctx, session)
	case "replica", "slave":
		e.executeShowReplicaStatus(ctx)
	case "create table":
		e.executeShowCreateTable(ctx, stmt, rawQuery)
	case "engines":
		e.executeShowEngines(ctx)
	case "storage":
		e.executeShowEngines(ctx)
	case "open":
		e.executeShowOpenTables(ctx, stmt, session, rawQuery)
	case "plugins":
		e.executeShowPlugins(ctx, rawQuery)
	case "engine":
		e.executeShowEngineInnoDBStatus(ctx)
	case "warnings":
		e.executeShowWarnings(ctx)
	case "errors":
		e.executeShowErrors(ctx)
	default:
		logger.Warnf(" [executeShowStatementWithQuery] 不支持的SHOW类型: %s", showType)
		ctx.Results <- &Result{
			Err:        fmt.Errorf("unsupported SHOW type: %s", showType),
			ResultType: "ERROR",
		}
	}
}

// executeShowDatabases 执行 SHOW DATABASES
func (e *XMySQLExecutor) executeShowDatabases(ctx *ExecutionContext) {
	e.executeShowDatabasesWithQuery(ctx, nil, "")
}

// executeShowDatabasesWithQuery 执行 SHOW DATABASES，支持LIKE和WHERE
func (e *XMySQLExecutor) executeShowDatabasesWithQuery(ctx *ExecutionContext, stmt *sqlparser.Show, rawQuery string) {
	logger.Debugf(" [executeShowDatabases] 执行SHOW DATABASES")

	// 获取数据目录
	dataDir := e.getDataDir()

	// 读取数据目录下的所有子目录（每个子目录代表一个数据库）
	var databases []string

	// 添加系统数据库
	databases = append(databases, "information_schema", "mysql", "performance_schema", "sys")

	// 读取用户数据库
	if entries, err := e.metadataFileSystem().ReadDir(dataDir); err == nil {
		for _, entry := range entries {
			if entry.IsDir() {
				dbName := entry.Name()
				// 过滤掉隐藏目录和系统目录
				if !strings.HasPrefix(dbName, ".") && !strings.HasPrefix(dbName, "_") {
					databases = append(databases, dbName)
				}
			}
		}
	}
	visibleDatabases := databases[:0]
	for _, db := range databases {
		if e.schemaMetadataVisibleToSession(ctx.Session, db) {
			visibleDatabases = append(visibleDatabases, db)
		}
	}
	databases = visibleDatabases

	// 构造结果集
	rows := make([][]interface{}, len(databases))
	for i, db := range databases {
		rows[i] = []interface{}{db}
	}

	likePattern := ResolveShowLikePattern("databases", stmt, rawQuery)
	rows = filterShowRowsByLike(rows, likePattern)
	whereExpr := ResolveShowWhereExpr("databases", stmt, rawQuery)
	rows = filterShowRowsByWhere(rows, []string{"Database"}, whereExpr)

	// 使用 Data 字段存储结果，格式为 map
	resultData := map[string]interface{}{
		"columns": []string{"Database"},
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_QUERY,
		Data:       resultData,
		Message:    fmt.Sprintf("Found %d databases", len(rows)),
	}

	logger.Debugf(" [executeShowDatabases] 返回 %d 个数据库", len(rows))
}

func isShowTableStatusQuery(query string) bool {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(query, ";")))
	return strings.HasPrefix(normalized, "show table status") &&
		(normalized == "show table status" || strings.HasPrefix(normalized, "show table status "))
}

func isShowTriggersQuery(query string) bool {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(query, ";")))
	return strings.HasPrefix(normalized, "show triggers") &&
		(normalized == "show triggers" || strings.HasPrefix(normalized, "show triggers "))
}

func isShowEventsQuery(query string) bool {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(query, ";")))
	return strings.HasPrefix(normalized, "show events") &&
		(normalized == "show events" || strings.HasPrefix(normalized, "show events "))
}

func showRoutineStatusType(query string) string {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(query, ";")))
	switch {
	case strings.HasPrefix(normalized, "show procedure status") && (normalized == "show procedure status" || strings.HasPrefix(normalized, "show procedure status ")):
		return "procedure"
	case strings.HasPrefix(normalized, "show function status") && (normalized == "show function status" || strings.HasPrefix(normalized, "show function status ")):
		return "function"
	default:
		return ""
	}
}

func isShowCharacterSetQuery(query string) bool {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(query, ";")))
	return strings.HasPrefix(normalized, "show character set") || strings.HasPrefix(normalized, "show charset")
}

func isShowCollationQuery(query string) bool {
	normalized := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(query, ";")))
	return strings.HasPrefix(normalized, "show collation")
}

func (e *XMySQLExecutor) executeShowCharacterSet(ctx *ExecutionContext, rawQuery string) {
	columns := []string{"Charset", "Description", "Default collation", "Maxlen"}
	rows := make([][]interface{}, 0, 4)
	for _, charset := range common.ShowCharsets() {
		rows = append(rows, []interface{}{charset.Name, charset.Description, charset.MetadataCollationName(), charset.MaxLen})
	}
	rows = filterShowRowsByLike(rows, ResolveShowLikePattern("character set", stagedShowStatement(ctx), rawQuery))
	rows = filterShowRowsByWhere(rows, columns, ResolveShowWhereExpr("character set", stagedShowStatement(ctx), rawQuery))
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": rows}, Message: fmt.Sprintf("Found %d character sets", len(rows))}
}

func (e *XMySQLExecutor) executeShowCollation(ctx *ExecutionContext, rawQuery string) {
	columns := []string{"Collation", "Charset", "Id", "Default", "Compiled", "Sortlen", "Pad_attribute"}
	rows := make([][]interface{}, 0, 5)
	for _, collation := range common.ShowCollations() {
		isDefault := ""
		if collation.IsDefault {
			isDefault = "Yes"
		}
		rows = append(rows, []interface{}{collation.Name, collation.Charset, int64(collation.ID), isDefault, "Yes", collation.SortLen, collation.PadAttribute})
	}
	rows = filterShowRowsByLike(rows, ResolveShowLikePattern("collation", stagedShowStatement(ctx), rawQuery))
	rows = filterShowRowsByWhere(rows, columns, ResolveShowWhereExpr("collation", stagedShowStatement(ctx), rawQuery))
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": rows}, Message: fmt.Sprintf("Found %d collations", len(rows))}
}

func (e *XMySQLExecutor) executeShowTableStatus(ctx *ExecutionContext, rawQuery string, session server.MySQLServerSession) {
	databaseName := showDatabaseFromAST(ctx, session)
	if databaseName == "" {
		ctx.Results <- &Result{Err: fmt.Errorf("no database selected"), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	if err := e.validateDatabaseExists(databaseName); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	statusTables := make([]string, 0)
	for _, table := range e.scanFrmTables() {
		if !strings.EqualFold(table.schemaName, databaseName) {
			continue
		}
		_, visible := temporaryMetadataTableName(session, databaseName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, databaseName, table.tableName, false) {
			continue
		}
		statusTables = append(statusTables, databaseName+"."+table.tableName)
	}
	sort.Strings(statusTables)
	if len(statusTables) > 0 {
		lockQuery := "select * from " + strings.Join(statusTables, " join ")
		releaseTableLocks, lockErr := e.acquireStatementTableLocks(ctx, session, lockQuery, databaseName)
		if lockErr != nil {
			ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
			return
		}
		defer releaseTableLocks()
	}

	columns := []string{"Name", "Engine", "Version", "Row_format", "Rows", "Avg_row_length", "Data_length", "Max_data_length", "Index_length", "Data_free", "Auto_increment", "Create_time", "Update_time", "Check_time", "Collation", "Checksum", "Create_options", "Comment"}
	rows := make([][]interface{}, 0)
	for _, table := range e.scanFrmTables() {
		if !strings.EqualFold(table.schemaName, databaseName) {
			continue
		}
		visibleName, visible := temporaryMetadataTableName(session, databaseName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, databaseName, table.tableName, false) {
			continue
		}
		engineName, collation, createOptions := persistedTableDisplayOptions(e, databaseName, table.tableName)
		rowFormat := persistedTableRowFormat(e, databaseName, table.tableName)
		autoIncrement := persistedAutoIncrementValue(e.getDataDir(), databaseName, table.tableName, table.columns)
		rowCount, avgRowLength, dataLength, indexLength := e.informationSchemaTableSizes(databaseName, table.tableName)
		rows = append(rows, []interface{}{
			visibleName, engineName, int64(10), rowFormat,
			rowCount, avgRowLength, dataLength, nil, indexLength, int64(0),
			autoIncrement, nil, nil, nil, collation, nil, createOptions, persistedTableComment(e, databaseName, table.tableName),
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		return strings.ToLower(fmt.Sprint(rows[i][0])) < strings.ToLower(fmt.Sprint(rows[j][0]))
	})
	rows = filterShowRowsByLike(rows, ResolveShowLikePattern("table status", stagedShowStatement(ctx), rawQuery))
	rows = filterShowRowsByWhere(rows, columns, ResolveShowWhereExpr("table status", stagedShowStatement(ctx), rawQuery))
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": rows}, Message: fmt.Sprintf("Found %d tables", len(rows))}
}

func (e *XMySQLExecutor) executeShowTriggers(ctx *ExecutionContext, rawQuery string, session server.MySQLServerSession) {
	databaseName := showDatabaseFromAST(ctx, session)
	if databaseName == "" {
		ctx.Results <- &Result{Err: fmt.Errorf("no database selected"), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	if err := e.validateDatabaseExists(databaseName); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	schemaPrivilegeErr := e.checkStoredTriggerPrivilege(ctx, databaseName)

	objects := e.scanStoredObjects("trigger")
	releaseObjectLocks, lockErr := e.acquireStoredObjectReadLocks(ctx, session, objects, databaseName)
	if lockErr != nil {
		ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	defer releaseObjectLocks()

	columns := []string{"Trigger", "Event", "Table", "Statement", "Timing", "Created", "sql_mode", "Definer", "character_set_client", "collation_connection", "Database Collation"}
	rows := make([][]interface{}, 0)
	for _, object := range objects {
		if !strings.EqualFold(object.Schema, databaseName) {
			continue
		}
		timing, event, tableName, action := parseTriggerInformationSchemaMetadata(object.Definition)
		if schemaPrivilegeErr != nil {
			if err := e.checkStoredTriggerPrivilege(ctx, databaseName, tableName); err != nil {
				continue
			}
		}
		_, collation, _ := persistedTableDisplayOptions(e, databaseName, tableName)
		definer := object.Definer
		if strings.TrimSpace(definer) == "" {
			definer = "root@localhost"
		}
		sqlMode := object.SQLMode
		characterSetClient := object.CharacterSetClient
		if characterSetClient == "" {
			characterSetClient = "utf8mb4"
		}
		collationConnection := object.CollationConnection
		if collationConnection == "" {
			collationConnection = "utf8mb4_0900_ai_ci"
		}
		rows = append(rows, []interface{}{object.Name, event, tableName, action, timing, object.CreatedAt, sqlMode, definer, characterSetClient, collationConnection, collation})
	}
	if schemaPrivilegeErr != nil && len(rows) == 0 {
		ctx.Results <- &Result{Err: schemaPrivilegeErr, ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	sort.Slice(rows, func(i, j int) bool {
		return strings.ToLower(fmt.Sprint(rows[i][0])) < strings.ToLower(fmt.Sprint(rows[j][0]))
	})
	rows = filterShowRowsByLike(rows, ResolveShowLikePattern("triggers", stagedShowStatement(ctx), rawQuery))
	rows = filterShowRowsByWhere(rows, columns, ResolveShowWhereExpr("triggers", stagedShowStatement(ctx), rawQuery))
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": rows}, Message: fmt.Sprintf("Found %d triggers", len(rows))}
}

func (e *XMySQLExecutor) executeShowEvents(ctx *ExecutionContext, rawQuery string, session server.MySQLServerSession) {
	databaseName := showDatabaseFromAST(ctx, session)
	if databaseName == "" {
		ctx.Results <- &Result{Err: fmt.Errorf("no database selected"), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	if err := e.validateDatabaseExists(databaseName); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	if err := e.checkStoredEventPrivilege(ctx, databaseName); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}

	objects := e.scanStoredObjects("event")
	releaseObjectLocks, lockErr := e.acquireStoredObjectReadLocks(ctx, session, objects, databaseName)
	if lockErr != nil {
		ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	defer releaseObjectLocks()

	columns := []string{"Db", "Name", "Definer", "Time zone", "Event type", "Execute at", "Interval value", "Interval field", "Starts", "Ends", "Status", "Originator", "character_set_client", "collation_connection", "Database Collation"}
	rows := make([][]interface{}, 0)
	for _, object := range objects {
		if !strings.EqualFold(object.Schema, databaseName) {
			continue
		}
		eventType, executeAt, intervalValue, intervalField := parseEventInformationSchemaMetadata(object.Definition)
		starts := interface{}(nil)
		ends := interface{}(nil)
		if object.DefinitionAST != nil && strings.EqualFold(object.DefinitionAST.ObjectType, "event") {
			if value := strings.Trim(object.DefinitionAST.Starts, "'\""); value != "" && !strings.EqualFold(value, "current_timestamp") {
				starts = value
			}
			if value := strings.Trim(object.DefinitionAST.Ends, "'\""); value != "" {
				ends = value
			}
		}
		definer := object.Definer
		if strings.TrimSpace(definer) == "" {
			definer = "root@localhost"
		}
		status := "ENABLED"
		if object.Disabled {
			status = "DISABLED"
		}
		timeZone := object.TimeZone
		if timeZone == "" {
			timeZone = "SYSTEM"
		}
		characterSetClient := object.CharacterSetClient
		if characterSetClient == "" {
			characterSetClient = "utf8mb4"
		}
		collationConnection := object.CollationConnection
		if collationConnection == "" {
			collationConnection = "utf8mb4_0900_ai_ci"
		}
		rows = append(rows, []interface{}{databaseName, object.Name, definer, timeZone, eventType, executeAt, intervalValue, intervalField, starts, ends, status, int64(0), characterSetClient, collationConnection, "utf8mb4_0900_ai_ci"})
	}
	sort.Slice(rows, func(i, j int) bool {
		return strings.ToLower(fmt.Sprint(rows[i][1])) < strings.ToLower(fmt.Sprint(rows[j][1]))
	})
	if like := ResolveShowLikePattern("events", stagedShowStatement(ctx), rawQuery); strings.TrimSpace(like) != "" {
		filtered := make([][]interface{}, 0, len(rows))
		for _, row := range rows {
			if len(row) > 1 && sqlLikeMatch(fmt.Sprint(row[1]), like) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	rows = filterShowRowsByWhere(rows, columns, ResolveShowWhereExpr("events", stagedShowStatement(ctx), rawQuery))
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": rows}, Message: fmt.Sprintf("Found %d events", len(rows))}
}

func (e *XMySQLExecutor) executeShowRoutineStatus(ctx *ExecutionContext, rawQuery string, session server.MySQLServerSession, routineType string) {
	databaseName := showDatabaseFromAST(ctx, session)
	if databaseName == "" {
		ctx.Results <- &Result{Err: fmt.Errorf("no database selected"), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	if err := e.validateDatabaseExists(databaseName); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	if err := e.checkStoredRoutineShow(ctx); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}

	objects := e.scanStoredObjects(routineType)
	releaseObjectLocks, lockErr := e.acquireStoredObjectReadLocks(ctx, session, objects, databaseName)
	if lockErr != nil {
		ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	defer releaseObjectLocks()

	columns := []string{"Db", "Name", "Type", "Definer", "Modified", "Created", "Security_type", "Comment", "character_set_client", "collation_connection", "Database Collation"}
	rows := make([][]interface{}, 0)
	for _, object := range objects {
		if !strings.EqualFold(object.Schema, databaseName) {
			continue
		}
		definer := object.Definer
		if strings.TrimSpace(definer) == "" {
			definer = "root@localhost"
		}
		security := object.SQLSecurity
		if strings.TrimSpace(security) == "" {
			security = "DEFINER"
		}
		rows = append(rows, []interface{}{databaseName, object.Name, strings.ToUpper(routineType), definer, object.CreatedAt, object.CreatedAt, strings.ToUpper(security), object.RoutineComment, "utf8mb4", "utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci"})
	}
	sort.Slice(rows, func(i, j int) bool {
		return strings.ToLower(fmt.Sprint(rows[i][1])) < strings.ToLower(fmt.Sprint(rows[j][1]))
	})
	if like := ResolveShowLikePattern(routineType+" status", stagedShowStatement(ctx), rawQuery); strings.TrimSpace(like) != "" {
		filtered := make([][]interface{}, 0, len(rows))
		for _, row := range rows {
			if len(row) > 1 && sqlLikeMatch(fmt.Sprint(row[1]), like) {
				filtered = append(filtered, row)
			}
		}
		rows = filtered
	}
	rows = filterShowRowsByWhere(rows, columns, ResolveShowWhereExpr(routineType+" status", stagedShowStatement(ctx), rawQuery))
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": rows}, Message: fmt.Sprintf("Found %d %s(s)", len(rows), routineType)}
}

// executeShowTables 执行 SHOW TABLES
func (e *XMySQLExecutor) executeShowTables(ctx *ExecutionContext, stmt *sqlparser.Show, session server.MySQLServerSession, rawQuery string) {
	logger.Debugf(" [executeShowTables] 执行SHOW TABLES")

	if session == nil {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("session is required for SHOW TABLES"),
			ResultType: "ERROR",
		}
		return
	}

	// 获取当前数据库（优先使用 SHOW TABLES FROM db 显式指定）
	full := stmt != nil && stmt.ShowTablesOpt != nil && strings.TrimSpace(stmt.ShowTablesOpt.Full) != ""
	currentDB := ""
	if stmt != nil && stmt.ShowTablesOpt != nil {
		currentDB = strings.TrimSpace(stmt.ShowTablesOpt.DbName)
	}
	if currentDB == "" {
		if dbParam := session.GetParamByName("database"); dbParam != nil {
			if dbName, ok := dbParam.(string); ok {
				currentDB = dbName
			}
		}
	}
	if currentDB == "" {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("no database selected"),
			ResultType: "ERROR",
		}
		return
	}
	if !full && !e.hasTemporaryTableFilesInDirectory(currentDB) && !e.hasViewFilesInDirectory(currentDB) && e.tryExecuteShowExecutor(ctx, "TABLES", currentDB, "", stmt, rawQuery) {
		return
	}

	// 通过数据目录扫描实际表文件（.frm/.ibd），确保重启后可见
	dataDir := e.getDataDir()
	dbPath := filepath.Join(dataDir, currentDB)
	entries, err := e.metadataFileSystem().ReadDir(dbPath)
	if err != nil {
		if os.IsNotExist(err) {
			ctx.Results <- &Result{
				Err:        fmt.Errorf("database '%s' does not exist", currentDB),
				ResultType: "ERROR",
			}
			return
		}
		ctx.Results <- &Result{
			Err:        fmt.Errorf("failed to read database '%s': %v", currentDB, err),
			ResultType: "ERROR",
		}
		return
	}
	tableSet := make(map[string]struct{})
	tableViews := make(map[string]bool)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		switch {
		case strings.HasSuffix(name, ".frm"):
			tableSet[strings.TrimSuffix(name, ".frm")] = struct{}{}
		case strings.HasSuffix(name, ".ibd"):
			tableSet[strings.TrimSuffix(name, ".ibd")] = struct{}{}
		case strings.HasSuffix(strings.ToLower(name), ".view.json"):
			viewName := name[:len(name)-len(".view.json")]
			tableSet[viewName] = struct{}{}
			tableViews[viewName] = true
		}
	}
	tables := make([]string, 0, len(tableSet))
	for table := range tableSet {
		tables = append(tables, table)
	}
	tables = e.visibleTemporaryTableNames(session, currentDB, tables)
	visibleTables := tables[:0]
	for _, table := range tables {
		if e.tableMetadataVisibleToSession(&ExecutionContext{Session: session}, currentDB, table, tableViews[table]) {
			visibleTables = append(visibleTables, table)
		}
	}
	tables = visibleTables
	sort.Strings(tables)
	logger.Debugf(" [executeShowTables] 当前数据库: %s", currentDB)

	// 构造结果集
	rows := make([][]interface{}, len(tables))
	for i, table := range tables {
		if full {
			tableType := "BASE TABLE"
			if tableViews[table] {
				tableType = "VIEW"
			}
			rows[i] = []interface{}{table, tableType}
		} else {
			rows[i] = []interface{}{table}
		}
	}
	likePattern := ResolveShowLikePattern("tables", stmt, rawQuery)
	rows = filterShowRowsByLike(rows, likePattern)

	columnName := fmt.Sprintf("Tables_in_%s", currentDB)
	whereExpr := ResolveShowWhereExpr("tables", stmt, rawQuery)
	rows = filterShowRowsByWhere(rows, []string{columnName}, whereExpr)
	columns := []string{columnName}
	if full {
		columns = append(columns, "Table_type")
	}
	resultData := map[string]interface{}{
		"columns": columns,
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data:       resultData,
		Message:    fmt.Sprintf("Found %d tables", len(rows)),
	}

	logger.Debugf(" [executeShowTables] 返回 %d 个表", len(tables))
}

func (e *XMySQLExecutor) tableMetadataVisibleToSession(ctx *ExecutionContext, schema, table string, isView bool) bool {
	if ctx == nil || ctx.Session == nil {
		return true
	}
	user, _ := ctx.Session.GetParamByName("user").(string)
	user = strings.TrimSpace(user)
	if user == "" || strings.EqualFold(user, "root") {
		return true
	}
	file, err := e.accountFileForSession(ctx)
	if err != nil {
		return false
	}
	account := sessionAccount(file, ctx.Session)
	if account == nil {
		return false
	}
	grants := effectiveAccountGrants(file, *account, ctx.Session)
	requested := strings.TrimSpace(schema) + "." + strings.TrimSpace(table)
	for scope, privileges := range grants {
		if !scopeCovers(requested, scope) {
			continue
		}
		for _, privilege := range privileges {
			privilege = strings.TrimSpace(privilege)
			if privilege == "" || strings.EqualFold(privilege, "GRANT OPTION") || strings.EqualFold(privilege, "USAGE") {
				continue
			}
			if !grantsContain(grants, requested, privilege) {
				continue
			}
			if !isView || strings.EqualFold(privilege, "SHOW VIEW") || strings.EqualFold(privilege, "SELECT") || strings.EqualFold(privilege, "ALL") || strings.EqualFold(privilege, "ALL PRIVILEGES") {
				return true
			}
		}
	}
	// A column-level grant is also sufficient to reveal the table metadata.
	// Keep this separate from the table-scope loop because column grants are
	// persisted in mysql.columns_priv-equivalent state and may be inherited
	// through the session's active roles.
	for scope, privileges := range effectiveAccountColumnGrants(file, *account, ctx.Session) {
		parts := strings.Split(strings.ToLower(strings.TrimSpace(scope)), ".")
		if len(parts) != 3 ||
			(parts[0] != "*" && parts[0] != strings.ToLower(strings.TrimSpace(schema))) ||
			(parts[1] != "*" && parts[1] != strings.ToLower(strings.TrimSpace(table))) {
			continue
		}
		for _, privilege := range privileges {
			privilege = strings.TrimSpace(privilege)
			if privilege != "" && !strings.EqualFold(privilege, "GRANT OPTION") && !strings.EqualFold(privilege, "USAGE") {
				return true
			}
		}
	}
	return false
}

func (e *XMySQLExecutor) informationSchemaTableVisible(session server.MySQLServerSession, schema, table string, isView bool) bool {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(table)), "__xmysql_tmp_") {
		return true
	}
	return e.tableMetadataVisibleToSession(&ExecutionContext{Session: session}, schema, table, isView)
}

func (e *XMySQLExecutor) schemaMetadataVisibleToSession(session server.MySQLServerSession, schema string) bool {
	if session == nil {
		return true
	}
	user, _ := session.GetParamByName("user").(string)
	user = strings.TrimSpace(user)
	if user == "" || strings.EqualFold(user, "root") || strings.EqualFold(schema, "information_schema") {
		return true
	}
	for _, table := range e.scanFrmTables() {
		if strings.EqualFold(table.schemaName, schema) && e.informationSchemaTableVisible(session, table.schemaName, table.tableName, false) {
			return true
		}
	}
	entries, _ := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), schema))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(strings.ToLower(entry.Name()), ".view.json") {
			continue
		}
		viewName := strings.TrimSuffix(entry.Name(), ".view.json")
		if e.informationSchemaTableVisible(session, schema, viewName, true) {
			return true
		}
	}
	ctx := &ExecutionContext{Session: session}
	file, err := e.accountFileForSession(ctx)
	if err != nil {
		return false
	}
	account := sessionAccount(file, session)
	if account == nil {
		return false
	}
	grants := effectiveAccountGrants(file, *account, session)
	for scope, privileges := range grants {
		requested := strings.TrimSpace(schema) + ".*"
		if !scopeCovers(requested, scope) {
			continue
		}
		for _, privilege := range privileges {
			privilege = strings.TrimSpace(privilege)
			if privilege != "" && !strings.EqualFold(privilege, "USAGE") && !strings.EqualFold(privilege, "GRANT OPTION") && grantsContain(grants, requested, privilege) {
				return true
			}
		}
	}
	return false
}

func (e *XMySQLExecutor) isViewMetadataTable(table frmMetadataTable) bool {
	_, err := e.metadataFileSystem().Stat(filepath.Join(e.getDataDir(), table.schemaName, table.tableName+".view.json"))
	return err == nil
}

func isShowFullTablesQuery(query string) bool {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return false
	}
	show, ok := parsed.AST.(*sqlparser.Show)
	return ok && strings.EqualFold(strings.TrimSpace(show.Type), "full tables")
}

func (e *XMySQLExecutor) executeShowFullTablesRaw(ctx *ExecutionContext, session server.MySQLServerSession, rawQuery string, databaseName string) {
	parsed, err := sqlparser.ParseForExecution(rawQuery)
	show, ok := parsed.AST.(*sqlparser.Show)
	if err != nil || !ok {
		ctx.Results <- &Result{Err: fmt.Errorf("invalid SHOW FULL TABLES statement"), ResultType: "ERROR"}
		return
	}
	currentDB := ""
	if show.ShowTablesOpt != nil {
		currentDB = strings.TrimSpace(show.ShowTablesOpt.DbName)
	}
	likePattern := strings.TrimSpace(extractShowLikePatternFromStmt(show))
	if currentDB == "" {
		currentDB = databaseName
	}
	if currentDB == "" && session != nil {
		if dbParam := session.GetParamByName("database"); dbParam != nil {
			if dbName, ok := dbParam.(string); ok {
				currentDB = dbName
			}
		}
	}
	if currentDB == "" {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("no database selected"),
			ResultType: "ERROR",
		}
		return
	}

	tables, err := e.showTableNames(currentDB)
	if err != nil {
		ctx.Results <- &Result{Err: err, ResultType: "ERROR"}
		return
	}
	tables = e.visibleTemporaryTableNames(session, currentDB, tables)
	visibleTables := tables[:0]
	for _, table := range tables {
		isView := false
		if _, viewErr := e.metadataFileSystem().Stat(filepath.Join(e.getDataDir(), currentDB, table+".view.json")); viewErr == nil {
			isView = true
		}
		if e.tableMetadataVisibleToSession(&ExecutionContext{Session: session}, currentDB, table, isView) {
			visibleTables = append(visibleTables, table)
		}
	}
	tables = visibleTables

	rows := make([][]interface{}, 0, len(tables))
	for _, table := range tables {
		if !metadataPatternMatches(table, likePattern) {
			continue
		}
		tableType := "BASE TABLE"
		if _, viewErr := e.metadataFileSystem().Stat(filepath.Join(e.getDataDir(), currentDB, table+".view.json")); viewErr == nil {
			tableType = "VIEW"
		}
		rows = append(rows, []interface{}{table, tableType})
	}

	ctx.Results <- &Result{
		ResultType: common.RESULT_TYPE_QUERY,
		Data: map[string]interface{}{
			"columns": []string{fmt.Sprintf("Tables_in_%s", currentDB), "Table_type"},
			"rows":    rows,
		},
		Message: fmt.Sprintf("Found %d tables", len(rows)),
	}
}

func (e *XMySQLExecutor) showTableNames(currentDB string) ([]string, error) {
	dataDir := e.getDataDir()
	dbPath := filepath.Join(dataDir, currentDB)
	entries, err := e.metadataFileSystem().ReadDir(dbPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("database '%s' does not exist", currentDB)
		}
		return nil, fmt.Errorf("failed to read database '%s': %v", currentDB, err)
	}
	tableSet := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		switch {
		case strings.HasSuffix(name, ".frm"):
			tableSet[strings.TrimSuffix(name, ".frm")] = struct{}{}
		case strings.HasSuffix(name, ".ibd"):
			tableSet[strings.TrimSuffix(name, ".ibd")] = struct{}{}
		case strings.HasSuffix(strings.ToLower(name), ".view.json"):
			tableSet[name[:len(name)-len(".view.json")]] = struct{}{}
		}
	}
	tables := make([]string, 0, len(tableSet))
	for table := range tableSet {
		tables = append(tables, table)
	}
	sort.Strings(tables)
	return tables, nil
}

func (e *XMySQLExecutor) hasViewFilesInDirectory(databaseName string) bool {
	entries, err := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), databaseName))
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(strings.ToLower(entry.Name()), ".view.json") {
			return true
		}
	}
	return false
}

func (e *XMySQLExecutor) executeShowFullColumns(ctx *ExecutionContext, query, databaseName string) {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil || parsed == nil {
		ctx.Results <- &Result{Err: fmt.Errorf("SHOW FULL COLUMNS requires a table name"), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	show, ok := parsed.AST.(*sqlparser.Show)
	if !ok || show.OnTable.IsEmpty() {
		ctx.Results <- &Result{Err: fmt.Errorf("SHOW FULL COLUMNS requires a table name"), ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	schemaName, tableName := databaseName, show.OnTable.Name.String()
	if !show.OnTable.Qualifier.IsEmpty() {
		schemaName = show.OnTable.Qualifier.String()
	}
	_, temporary := temporaryPhysicalTableName(ctx.Session, schemaName, tableName)
	if !temporary {
		releaseTableLock, lockErr := e.acquireStatementTableLocks(ctx, ctx.Session, "select * from "+schemaName+"."+tableName, schemaName)
		if lockErr != nil {
			ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
			return
		}
		defer releaseTableLock()
	}
	if _, viewErr := e.metadataFileSystem().Stat(filepath.Join(e.getDataDir(), schemaName, tableName+".view.json")); viewErr == nil {
		columns, err := e.viewColumnMetadata(schemaName, tableName)
		if err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
			return
		}
		rows := make([][]interface{}, 0, len(columns))
		for _, column := range columns {
			if column == nil {
				continue
			}
			collation := interface{}(nil)
			if isCharacterColumnType(string(column.Type)) {
				collation = column.Collation
				if collation == "" {
					collation = "utf8mb4_general_ci"
				}
			}
			rows = append(rows, []interface{}{column.Name, strings.ToLower(e.formatShowColumnType(column.Type, column.Length)), collation, "YES", "", column.DefaultValue, "", "select,insert,update,references", column.Comment})
		}
		rows = filterShowFullColumnRows(rows, query)
		ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{
			"columns": []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"},
			"rows":    rows,
		}, Message: fmt.Sprintf("Found %d columns", len(rows))}
		return
	}
	info, err := e.readPersistedTableInfo(schemaName, tableName)
	if err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	rows := make([][]interface{}, 0, len(info.Columns))
	for _, column := range info.Columns {
		name, _ := column["name"].(string)
		if name == "" {
			continue
		}
		key := ""
		if primary, _ := column["primary"].(bool); primary {
			key = "PRI"
		} else if unique, _ := column["unique"].(bool); unique {
			key = "UNI"
		}
		nullText := "YES"
		if nullable, ok := column["nullable"].(bool); ok && !nullable {
			nullText = "NO"
		}
		extra := ""
		if autoIncrement, _ := column["auto_increment"].(bool); autoIncrement {
			extra = "auto_increment"
		}
		var collation interface{}
		if isCharacterColumnType(fmt.Sprint(column["type"])) {
			collation = column["collate"]
			if collation == "" {
				collation = "utf8mb4_general_ci"
			}
		}
		rows = append(rows, []interface{}{name, formatPersistedColumnType(column), collation, nullText, key, persistedDefault(column), extra, "select,insert,update,references", persistedString(column["comment"])})
	}
	rows = filterShowFullColumnRows(rows, query)
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{
		"columns": []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"},
		"rows":    rows,
	}, Message: fmt.Sprintf("Found %d columns", len(rows))}
}

func filterShowFullColumnRows(rows [][]interface{}, query string) [][]interface{} {
	rows = filterShowRowsByLike(rows, ResolveShowLikePattern("columns", nil, query))
	return filterShowRowsByWhere(rows,
		[]string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"},
		ResolveShowWhereExpr("columns", nil, query))
}

func isCharacterColumnType(typeName string) bool {
	switch strings.ToLower(strings.TrimSpace(typeName)) {
	case "char", "varchar", "text", "tinytext", "mediumtext", "longtext", "enum", "set":
		return true
	default:
		return false
	}
}

// executeShowColumns 执行 SHOW COLUMNS
func (e *XMySQLExecutor) executeShowColumns(ctx *ExecutionContext, stmt *sqlparser.Show, rawQuery string) {
	logger.Debugf(" [executeShowColumns] 执行SHOW COLUMNS")

	schemaName, tableName, err := e.resolveShowColumnsTarget(ctx, stmt, rawQuery)
	if err != nil {
		ctx.Results <- &Result{
			Err:        err,
			ResultType: "ERROR",
		}
		return
	}
	_, temporary := temporaryPhysicalTableName(ctx.Session, schemaName, tableName)
	if !temporary {
		releaseTableLock, lockErr := e.acquireStatementTableLocks(ctx, ctx.Session, "select * from "+schemaName+"."+tableName, schemaName)
		if lockErr != nil {
			ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
			return
		}
		defer releaseTableLock()
	}
	viewPath := filepath.Join(e.getDataDir(), schemaName, tableName+".view.json")
	if _, viewErr := e.metadataFileSystem().Stat(viewPath); viewErr == nil {
		if err := e.checkViewMetadataPrivilege(ctx, schemaName); err != nil {
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{
				"columns": []string{"Field", "Type", "Null", "Key", "Default", "Extra"}, "rows": [][]interface{}{},
			}}
			return
		}
	} else if os.IsNotExist(viewErr) {
		_, temporary := temporaryPhysicalTableName(ctx.Session, schemaName, tableName)
		if !temporary && !e.tableMetadataVisibleToSession(ctx, schemaName, tableName, false) {
			ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{
				"columns": []string{"Field", "Type", "Null", "Key", "Default", "Extra"}, "rows": [][]interface{}{},
			}}
			return
		}
	}
	if _, viewErr := e.metadataFileSystem().Stat(filepath.Join(e.getDataDir(), schemaName, tableName+".view.json")); viewErr != nil && !os.IsNotExist(viewErr) {
		ctx.Results <- &Result{Err: viewErr, ResultType: "ERROR"}
		return
	}

	tableMeta, err := e.getShowColumnsTableMetadata(schemaName, tableName)
	if err != nil {
		if e.tryExecuteShowExecutor(ctx, "COLUMNS", schemaName, tableName, stmt, rawQuery) {
			return
		}
		ctx.Results <- &Result{
			Err:        fmt.Errorf("failed to get table metadata for %s.%s: %v", schemaName, tableName, err),
			ResultType: "ERROR",
		}
		return
	}

	if len(tableMeta.Columns) == 0 {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("table '%s.%s' has no columns", schemaName, tableName),
			ResultType: "ERROR",
		}
		return
	}

	rows := make([][]interface{}, 0, len(tableMeta.Columns))
	for _, col := range tableMeta.Columns {
		if col == nil {
			continue
		}

		keyText := ""
		if col.IsPrimary {
			keyText = "PRI"
		} else if col.IsUnique {
			keyText = "UNI"
		}

		nullText := "YES"
		if !col.IsNullable {
			nullText = "NO"
		}

		extraText := ""
		if col.IsAutoIncrement {
			extraText = "auto_increment"
		}

		rows = append(rows, []interface{}{
			col.Name,
			e.formatShowColumnType(col.Type, col.Length),
			nullText,
			keyText,
			col.DefaultValue,
			extraText,
		})
	}
	likePattern := ResolveShowLikePattern("columns", stmt, rawQuery)
	rows = filterShowRowsByLike(rows, likePattern)
	whereExpr := ResolveShowWhereExpr("columns", stmt, rawQuery)
	rows = filterShowRowsByWhere(rows, []string{"Field", "Type", "Null", "Key", "Default", "Extra"}, whereExpr)

	resultData := map[string]interface{}{
		"columns": []string{"Field", "Type", "Null", "Key", "Default", "Extra"},
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data:       resultData,
		Message:    fmt.Sprintf("Found %d columns", len(rows)),
	}

	logger.Debugf(" [executeShowColumns] 返回 %d 列定义", len(rows))
}

func (e *XMySQLExecutor) tryExecuteShowExecutor(ctx *ExecutionContext, showType, schemaName, tableName string, stmt *sqlparser.Show, rawQuery string) bool {
	if e == nil || e.infosSchemaManager == nil {
		return false
	}

	executor := &ShowExecutor{
		showType:          showType,
		schemaName:        schemaName,
		tableName:         tableName,
		infoSchemaManager: e.infosSchemaManager,
		rows:              make([][]interface{}, 0),
		current:           -1,
	}
	if err := executor.Init(); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: "ERROR"}
		return true
	}
	defer executor.Close()

	rows := make([][]interface{}, 0)
	for {
		if err := executor.Next(); err != nil {
			break
		}
		row := executor.GetRow()
		if row != nil {
			rows = append(rows, row)
		}
	}

	columns := showExecutorColumnNames(executor.Schema())
	normalizedType := strings.ToLower(strings.TrimSpace(showType))
	likePattern := ResolveShowLikePattern(normalizedType, stmt, rawQuery)
	rows = filterShowRowsByLike(rows, likePattern)
	whereExpr := ResolveShowWhereExpr(normalizedType, stmt, rawQuery)
	rows = filterShowRowsByWhere(rows, columns, whereExpr)
	if normalizedType == "tables" && len(rows) == 0 {
		return false
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data: map[string]interface{}{
			"columns": columns,
			"rows":    rows,
		},
		Message: fmt.Sprintf("Found %d %s", len(rows), showExecutorResultNoun(normalizedType)),
	}
	return true
}

func showExecutorColumnNames(schema *metadata.Table) []string {
	if schema == nil {
		return []string{"Value"}
	}
	columns := make([]string, 0, len(schema.Columns))
	for _, col := range schema.Columns {
		if col == nil {
			continue
		}
		columns = append(columns, col.Name)
	}
	return columns
}

func showExecutorResultNoun(showType string) string {
	switch showType {
	case "databases":
		return "databases"
	case "tables":
		return "tables"
	case "columns", "fields":
		return "columns"
	default:
		return "rows"
	}
}

func (e *XMySQLExecutor) resolveShowColumnsTarget(ctx *ExecutionContext, stmt *sqlparser.Show, rawQuery string) (string, string, error) {
	if stmt == nil {
		return "", "", fmt.Errorf("invalid SHOW COLUMNS statement")
	}

	tableName := strings.TrimSpace(stmt.OnTable.Name.String())
	if tableName == "" && rawQuery != "" {
		tableName = extractShowColumnsTableNameFromQuery(rawQuery)
	}
	if tableName == "" {
		return "", "", fmt.Errorf("table name is required for SHOW COLUMNS/FIELDS")
	}

	schemaName := strings.TrimSpace(stmt.OnTable.Qualifier.String())
	if schemaName == "" && ctx != nil {
		schemaName = strings.TrimSpace(ctx.DatabaseName)
	}
	if schemaName == "" {
		return "", tableName, fmt.Errorf("database name is required for SHOW COLUMNS/FIELDS")
	}

	return schemaName, tableName, nil
}

func (e *XMySQLExecutor) getShowColumnsTableMetadata(schemaName, tableName string) (*metadata.TableMeta, error) {
	if _, viewErr := e.metadataFileSystem().Stat(filepath.Join(e.getDataDir(), schemaName, tableName+".view.json")); viewErr == nil {
		columns, err := e.viewColumnMetadata(schemaName, tableName)
		if err != nil {
			return nil, err
		}
		return &metadata.TableMeta{Name: tableName, Columns: columns}, nil
	}
	if info, infoErr := e.readPersistedTableInfo(schemaName, tableName); infoErr == nil && len(info.Columns) > 0 {
		return persistedTableMetaForShowColumns(info, tableName), nil
	}
	if e.tableManager != nil {
		if tableManager, ok := e.tableManager.(*manager.TableManager); ok {
			tableMeta, err := tableManager.GetTableMetadata(context.Background(), schemaName, tableName)
			if err == nil && tableMeta != nil {
				return tableMeta, nil
			}
		}
	}

	dataDir := e.getDataDir()
	if dataDir == "" {
		return nil, fmt.Errorf("no data directory configured")
	}

	se := &SelectExecutor{dataDir: dataDir}
	meta, err := se.loadTableMetaFromFrm(dataDir, schemaName, tableName)
	if err != nil {
		return nil, err
	}

	return meta, nil
}

func persistedTableMetaForShowColumns(info *persistedTableInfo, tableName string) *metadata.TableMeta {
	meta := &metadata.TableMeta{Name: tableName, Comment: info.TableComment, Columns: make([]*metadata.ColumnMeta, 0, len(info.Columns))}
	for _, column := range info.Columns {
		name, _ := column["name"].(string)
		if strings.TrimSpace(name) == "" {
			continue
		}
		typeName, _ := column["type"].(string)
		if strings.TrimSpace(typeName) == "" {
			typeName = string(metadata.TypeVarchar)
		}
		length := 0
		if value, ok := column["length"].(float64); ok {
			length = int(value)
		}
		scale := 0
		if value, ok := column["scale"].(float64); ok {
			scale = int(value)
		}
		nullable := true
		if value, ok := column["nullable"].(bool); ok {
			nullable = value
		}
		defaultValue := column["default"]
		if defaultValue == nil {
			defaultValue = column["default_value"]
		}
		meta.Columns = append(meta.Columns, &metadata.ColumnMeta{
			Name:            name,
			Type:            metadata.DataType(typeName),
			Length:          length,
			Scale:           scale,
			IsNullable:      nullable,
			IsPrimary:       boolValueFromMap(column, "primary"),
			IsUnique:        boolValueFromMap(column, "unique"),
			IsAutoIncrement: boolValueFromMap(column, "auto_increment"),
			IsUnsigned:      boolValueFromMap(column, "unsigned"),
			IsGenerated:     boolValueFromMap(column, "generated"),
			DefaultValue:    defaultValue,
		})
	}
	if len(meta.PrimaryKey) == 0 {
		for _, index := range info.Indexes {
			name, _ := index["name"].(string)
			primary, _ := index["primary"].(bool)
			if !primary && !strings.EqualFold(name, "PRIMARY") {
				continue
			}
			rawColumns, _ := index["columns"].([]interface{})
			for _, rawColumn := range rawColumns {
				columnName := fmt.Sprint(rawColumn)
				if strings.TrimSpace(columnName) == "" {
					continue
				}
				meta.PrimaryKey = append(meta.PrimaryKey, columnName)
				for _, column := range meta.Columns {
					if column != nil && strings.EqualFold(column.Name, columnName) {
						column.IsPrimary = true
					}
				}
			}
			break
		}
	}
	return meta
}

func boolValueFromMap(values map[string]interface{}, key string) bool {
	value, _ := values[key].(bool)
	return value
}

func (e *XMySQLExecutor) formatShowColumnType(columnType metadata.DataType, length int) string {
	typeName := strings.TrimSpace(string(columnType))
	if typeName == "" {
		typeName = string(metadata.TypeVarchar)
	}

	if length > 0 {
		switch metadata.DataType(strings.ToUpper(typeName)) {
		case metadata.TypeChar, metadata.TypeVarchar, metadata.TypeBinary, metadata.TypeVarBinary, metadata.TypeVector:
			return fmt.Sprintf("%s(%d)", strings.ToUpper(typeName), length)
		}
	}

	return typeName
}

// executeShowVariables 执行 SHOW VARIABLES
func (e *XMySQLExecutor) executeShowVariables(ctx *ExecutionContext, stmt *sqlparser.Show) {
	e.executeShowVariablesWithQuery(ctx, stmt, "")
}

// executeShowVariablesWithQuery 执行 SHOW VARIABLES，支持LIKE和WHERE
func (e *XMySQLExecutor) executeShowVariablesWithQuery(ctx *ExecutionContext, stmt *sqlparser.Show, rawQuery string) {
	logger.Debugf(" [executeShowVariables] 执行SHOW VARIABLES")

	// 简化实现，返回一些常见变量
	rows := [][]interface{}{
		{"character_set_client", "utf8mb4"},
		{"character_set_connection", "utf8mb4"},
		{"character_set_database", "utf8mb4"},
		{"character_set_results", "utf8mb4"},
		{"character_set_server", "utf8mb4"},
		{"collation_connection", "utf8mb4_general_ci"},
		{"collation_database", "utf8mb4_general_ci"},
		{"collation_server", "utf8mb4_general_ci"},
		{"version", "8.0.0-xmysql"},
		{"version_comment", "XMySQL Server"},
	}
	if e.storageManager != nil && e.storageManager.GetSystemVariablesManager() != nil {
		scope := manager.SessionScope
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(rawQuery)), "show global variables") {
			scope = manager.GlobalScope
		}
		if value, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "read_only", scope); err == nil {
			readOnlyValue := "OFF"
			if sessionBoolValue(value) {
				readOnlyValue = "ON"
			}
			rows = append(rows, []interface{}{"read_only", readOnlyValue})
		}
		if scope == manager.GlobalScope {
			if value, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "super_read_only", scope); err == nil {
				superReadOnlyValue := "OFF"
				if sessionBoolValue(value) {
					superReadOnlyValue = "ON"
				}
				rows = append(rows, []interface{}{"super_read_only", superReadOnlyValue})
			}
		}
	}

	likePattern := ResolveShowLikePattern("variables", stmt, rawQuery)
	rows = filterShowRowsByLike(rows, likePattern)
	whereExpr := ResolveShowWhereExpr("variables", stmt, rawQuery)
	rows = filterShowRowsByWhere(rows, []string{"Variable_name", "Value"}, whereExpr)

	resultData := map[string]interface{}{
		"columns": []string{"Variable_name", "Value"},
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data:       resultData,
		Message:    fmt.Sprintf("Found %d variables", len(rows)),
	}
}

// executeShowStatus 执行 SHOW STATUS
func (e *XMySQLExecutor) executeShowStatus(ctx *ExecutionContext, stmt *sqlparser.Show) {
	e.executeShowStatusWithQuery(ctx, stmt, "")
}

// executeShowStatusWithQuery 执行 SHOW STATUS，支持LIKE和WHERE
func (e *XMySQLExecutor) executeShowStatusWithQuery(ctx *ExecutionContext, stmt *sqlparser.Show, rawQuery string) {
	logger.Debugf(" [executeShowStatus] 执行SHOW STATUS")

	statusName := "performance_schema.session_status"
	if strings.Contains(strings.ToLower(rawQuery), "show global status") || (stmt != nil && strings.EqualFold(stmt.Scope, "global")) {
		statusName = "performance_schema.global_status"
	}
	var current server.MySQLServerSession
	if ctx != nil {
		current = ctx.Session
	}
	statusResult := e.executePerformanceSchemaStatusSelect(statusName, "", current)
	rows := make([][]interface{}, 0, len(statusResult.Records))
	for _, record := range statusResult.Records {
		values := record.GetValues()
		if len(values) < 2 {
			continue
		}
		// SHOW STATUS exposes textual variable names and values. The
		// information-schema result stores them as basic.Value instances whose
		// Raw form is a byte slice; preserve the public SHOW contract as strings
		// so LIKE/WHERE filtering and protocol encoding see the same shape as
		// the previous SHOW implementation.
		rows = append(rows, []interface{}{values[0].ToString(), values[1].ToString()})
	}

	likePattern := ResolveShowLikePattern("status", stmt, rawQuery)
	rows = filterShowRowsByLike(rows, likePattern)
	whereExpr := ResolveShowWhereExpr("status", stmt, rawQuery)
	rows = filterShowRowsByWhere(rows, []string{"Variable_name", "Value"}, whereExpr)

	resultData := map[string]interface{}{
		"columns": []string{"Variable_name", "Value"},
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data:       resultData,
		Message:    fmt.Sprintf("Found %d status rows", len(rows)),
	}
}

// executeShowCreateTable 执行 SHOW CREATE TABLE
func (e *XMySQLExecutor) executeShowCreateTable(ctx *ExecutionContext, stmt *sqlparser.Show, rawQuery ...string) {
	logger.Debugf(" [executeShowCreateTable] 执行SHOW CREATE TABLE")

	tableName := ""
	if stmt != nil {
		tableName = stmt.OnTable.Name.String()
		if tableName == "" && strings.TrimSpace(stmt.Type) != "" {
			tableName = extractShowCreateTableName(stmt.Type)
		}
	}
	if tableName == "" && len(rawQuery) > 0 {
		tableName = extractShowCreateTableNameFromQuery(rawQuery[0])
	}

	if tableName == "" {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("table name not found in SHOW CREATE TABLE statement"),
			ResultType: "ERROR",
		}
		return
	}

	databaseName := ctx.DatabaseName
	if stmt != nil && stmt.OnTable.Qualifier.String() != "" {
		databaseName = stmt.OnTable.Qualifier.String()
	}
	if (stmt == nil || stmt.OnTable.IsEmpty()) && len(rawQuery) > 0 {
		if schema, qualifiedTable := extractQualifiedTableFromShowCreate(rawQuery[0]); qualifiedTable != "" {
			tableName = qualifiedTable
			if schema != "" {
				databaseName = schema
			}
		}
	}
	physicalTableName, temporary := temporaryPhysicalTableName(ctx.Session, databaseName, tableName)
	if !temporary && databaseName != "" {
		releaseTableLock, lockErr := e.acquireStatementTableLocks(ctx, ctx.Session, "select * from "+databaseName+"."+tableName, databaseName)
		if lockErr != nil {
			ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
			return
		}
		defer releaseTableLock()
	}
	if !temporary && !e.tableMetadataVisibleToSession(ctx, databaseName, tableName, false) {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("access denied: current user lacks privilege on table '%s.%s'", databaseName, tableName),
			ResultType: common.RESULT_TYPE_QUERY,
		}
		return
	}
	createDDL, err := e.loadCreateTableDefinition(databaseName, physicalTableName)
	if err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	if temporary {
		createDDL = strings.Replace(createDDL,
			fmt.Sprintf("CREATE TABLE `%s`", physicalTableName),
			fmt.Sprintf("CREATE TABLE `%s`", tableName),
			1,
		)
	}
	rows := [][]interface{}{
		{tableName, createDDL},
	}

	resultData := map[string]interface{}{
		"columns": []string{"Table", "Create Table"},
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data:       resultData,
	}
}

// executeAdminReadQuery handles DESCRIBE/DESC and EXPLAIN before the legacy
// parser's OtherRead placeholder is dispatched. Both result sets are derived
// from the persisted .frm metadata rather than returning a fixed sample row.
func (e *XMySQLExecutor) executeAdminReadQuery(ctx *ExecutionContext, query, databaseName string) bool {
	lower := strings.ToLower(strings.TrimSpace(strings.TrimSuffix(query, ";")))
	switch {
	case strings.HasPrefix(lower, "explain "), strings.HasPrefix(lower, "desc select "), strings.HasPrefix(lower, "describe select "):
		e.executeExplainQuery(ctx, query, databaseName)
		return true
	case strings.HasPrefix(lower, "repair table "):
		target := strings.TrimSpace(strings.TrimPrefix(lower, "repair table "))
		ctx.Results <- &Result{Err: fmt.Errorf("The InnoDB storage engine for table '%s' doesn't support repair", target), ResultType: common.RESULT_TYPE_QUERY}
		return true
	case strings.HasPrefix(lower, "check table "):
		e.executeMaintenanceTableQuery(ctx, query, databaseName, "check")
		return true
	case strings.HasPrefix(lower, "analyze table "):
		e.executeMaintenanceTableQuery(ctx, query, databaseName, "analyze")
		return true
	case strings.HasPrefix(lower, "optimize table "):
		e.executeMaintenanceTableQuery(ctx, query, databaseName, "optimize")
		return true
	case strings.HasPrefix(lower, "show full columns"), strings.HasPrefix(lower, "show full fields"):
		e.executeShowFullColumns(ctx, query, databaseName)
		return true
	case strings.HasPrefix(lower, "describe "), strings.HasPrefix(lower, "desc "):
		schema, table := extractAdminTableTarget(query, databaseName)
		if table == "" {
			ctx.Results <- &Result{Err: fmt.Errorf("DESCRIBE requires a table name"), ResultType: common.RESULT_TYPE_QUERY}
			return true
		}
		_, temporary := temporaryPhysicalTableName(ctx.Session, schema, table)
		if !temporary && schema != "" {
			releaseTableLock, lockErr := e.acquireStatementTableLocks(ctx, ctx.Session, "select * from "+schema+"."+table, schema)
			if lockErr != nil {
				ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
				return true
			}
			defer releaseTableLock()
		}
		info, err := e.readPersistedTableInfo(schema, table)
		if err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
			return true
		}
		rows := make([][]interface{}, 0, len(info.Columns))
		for _, column := range info.Columns {
			name, _ := column["name"].(string)
			if name == "" {
				continue
			}
			key := ""
			if primary, _ := column["primary"].(bool); primary {
				key = "PRI"
			} else if unique, _ := column["unique"].(bool); unique {
				key = "UNI"
			}
			nullText := "YES"
			if nullable, ok := column["nullable"].(bool); ok && !nullable {
				nullText = "NO"
			}
			extra := ""
			if autoIncrement, _ := column["auto_increment"].(bool); autoIncrement {
				extra = "auto_increment"
			}
			rows = append(rows, []interface{}{name, formatPersistedColumnType(column), nullText, key, persistedDefault(column), extra})
		}
		ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{
			"columns": []string{"Field", "Type", "Null", "Key", "Default", "Extra"},
			"rows":    rows,
		}, Message: fmt.Sprintf("Found %d columns", len(rows))}
		return true
	default:
		return false
	}
}

func (e *XMySQLExecutor) executeShowCreateView(ctx *ExecutionContext, query, databaseName string) bool {
	schemaName, viewName := databaseName, ""
	if show := stagedShowStatement(ctx); show != nil && strings.EqualFold(show.Type, "create view") {
		viewName = show.OnTable.Name.String()
		if show.OnTable.Qualifier.String() != "" {
			schemaName = show.OnTable.Qualifier.String()
		}
	} else {
		parsed, err := sqlparser.ParseForExecution(query)
		if err != nil || parsed == nil {
			return false
		}
		show, ok := parsed.AST.(*sqlparser.Show)
		if !ok || !strings.EqualFold(show.Type, "create view") || show.OnTable.IsEmpty() {
			return false
		}
		viewName = show.OnTable.Name.String()
		if !show.OnTable.Qualifier.IsEmpty() {
			schemaName = show.OnTable.Qualifier.String()
		}
	}
	if schemaName != "" {
		releaseViewLock, lockErr := e.acquireStatementTableLocks(ctx, ctx.Session, "select * from "+schemaName+"."+viewName, schemaName)
		if lockErr != nil {
			ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_QUERY}
			return true
		}
		defer releaseViewLock()
	}
	if err := e.checkViewMetadataPrivilege(ctx, schemaName); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return true
	}
	raw, err := e.metadataRepo().ReadFile(filepath.Join(e.getDataDir(), schemaName, viewName+".view.json"))
	if err != nil {
		ctx.Results <- &Result{Err: fmt.Errorf("view '%s.%s' does not exist: %w", schemaName, viewName, err), ResultType: common.RESULT_TYPE_QUERY}
		return true
	}
	var info struct {
		Definition          string `json:"definition"`
		Algorithm           string `json:"algorithm"`
		Definer             string `json:"definer"`
		SQLSecurity         string `json:"sql_security"`
		CheckOption         string `json:"check_option"`
		CharacterSetClient  string `json:"character_set_client"`
		CollationConnection string `json:"collation_connection"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return true
	}
	algorithm := strings.ToUpper(strings.TrimSpace(info.Algorithm))
	if algorithm == "" {
		algorithm = "UNDEFINED"
	}
	createSQL := fmt.Sprintf("CREATE ALGORITHM=%s", algorithm)
	if strings.TrimSpace(info.Definer) != "" {
		createSQL += " DEFINER=" + strings.TrimSpace(info.Definer)
	}
	if security := strings.ToUpper(strings.TrimSpace(info.SQLSecurity)); security != "" {
		createSQL += " SQL SECURITY " + security
	}
	createSQL += fmt.Sprintf(" VIEW `%s` AS %s", viewName, info.Definition)
	if checkOption := strings.ToUpper(strings.TrimSpace(info.CheckOption)); checkOption != "" {
		createSQL += " WITH " + strings.ToLower(checkOption) + " CHECK OPTION"
	}
	characterSetClient := info.CharacterSetClient
	if characterSetClient == "" {
		characterSetClient = "utf8mb4"
	}
	collationConnection := info.CollationConnection
	if collationConnection == "" {
		collationConnection = "utf8mb4_general_ci"
	}
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{
		"columns": []string{"View", "Create View", "character_set_client", "collation_connection"},
		"rows":    [][]interface{}{{viewName, createSQL, characterSetClient, collationConnection}},
	}, Message: fmt.Sprintf("View '%s' definition returned", viewName)}
	return true
}

func (e *XMySQLExecutor) executeMaintenanceTableQuery(ctx *ExecutionContext, query, databaseName, operation string) {
	if ctx == nil {
		ctx = &ExecutionContext{Context: context.Background(), DatabaseName: databaseName}
	}
	if strings.TrimSpace(ctx.DatabaseName) == "" {
		ctx.DatabaseName = databaseName
	}
	result, err := e.executeTableMaintenance(ctx, query)
	if err != nil {
		if ctx.Results != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if ctx.Results != nil {
		ctx.Results <- result
	}
}

func (e *XMySQLExecutor) executeExplainQuery(ctx *ExecutionContext, query, databaseName string) {
	selectSQL := strings.TrimSpace(query)
	if len(selectSQL) >= len("explain") && strings.EqualFold(selectSQL[:len("explain")], "explain") {
		selectSQL = strings.TrimSpace(selectSQL[len("explain"):])
	}
	if strings.HasPrefix(strings.ToLower(selectSQL), "format=") {
		if idx := strings.Index(selectSQL, " "); idx >= 0 {
			selectSQL = strings.TrimSpace(selectSQL[idx:])
		}
	}

	tableName, schemaName := "", databaseName
	var explainSelect *sqlparser.Select
	if parsed, parseErr := sqlparser.ParseForExecution(query); parseErr == nil {
		if explain, ok := parsed.AST.(*sqlparser.ExplainStatement); ok {
			if !explain.Table.IsEmpty() {
				schemaName, tableName = explain.Table.Qualifier.String(), explain.Table.Name.String()
				if schemaName == "" {
					schemaName = databaseName
				}
			}
			if explain.Statement != nil {
				if selectStatement, ok := explain.Statement.(*sqlparser.Select); ok {
					explainSelect = selectStatement
				}
				if refs, refErr := sqlparser.CollectObjectReferences(explain.Statement, databaseName); refErr == nil && len(refs) > 0 {
					schemaName, tableName = refs[0].Schema, refs[0].Name
				}
			}
		}
	}
	columns := []string{"id", "select_type", "table", "partitions", "type", "possible_keys", "key", "key_len", "ref", "rows", "filtered", "Extra"}
	if tableName == "" {
		ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": [][]interface{}{}}, Message: "EXPLAIN returned no table plan"}
		return
	}
	info, err := e.readPersistedTableInfo(schemaName, tableName)
	if err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	}
	possibleKeys, accessType := "", "ALL"
	var selectedKey interface{}
	where := strings.ToLower(selectSQL)
	for _, index := range info.Indexes {
		name, _ := index["name"].(string)
		indexColumns, _ := index["columns"].([]interface{})
		if name == "" || len(indexColumns) == 0 {
			continue
		}
		columnName, _ := indexColumns[0].(string)
		if strings.Contains(where, strings.ToLower(columnName)+" =") {
			if possibleKeys != "" {
				possibleKeys += ","
			}
			possibleKeys += name
			if selectedKey == nil {
				selectedKey = name
				accessType = "ref"
				if primary, _ := index["primary"].(bool); primary {
					accessType = "const"
				}
			}
		}
	}
	rowCount := int64(0)
	if info.Stats != nil {
		rowCount = int64(info.Stats.RowCount)
	} else if tableRows, countErr := e.tableRowCount(ctx, schemaName, tableName); countErr == nil {
		rowCount = tableRows
	}
	if selectedKey != nil {
		if rowCount > 1 {
			rowCount = 1
		}
	}
	var partitions interface{}
	if partitionRows := e.partitionRowsForTable(schemaName, tableName); len(partitionRows) > 0 {
		names := make([]string, 0, len(partitionRows))
		for _, partition := range partitionRows {
			names = append(names, fmt.Sprint(partition["PARTITION_NAME"]))
		}
		partitions = strings.Join(names, ",")
	}
	keyLength := int64(0)
	if selectedKey != nil {
		keyLength = 8
	}
	extra := ""
	if selectedKey != nil {
		extra = "Using index condition"
	}
	if detail, ok := e.vectorIndexExplainDetail(explainSelect, schemaName, tableName); ok {
		accessType = "vector index scan"
		extra = detail
	}
	rows := [][]interface{}{{int64(1), "SIMPLE", tableName, partitions, accessType, nullIfEmpty(possibleKeys), selectedKey, keyLength, nil, rowCount, float64(100), extra}}
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: map[string]interface{}{"columns": columns, "rows": rows}, Message: "EXPLAIN completed"}
}

func (e *XMySQLExecutor) tableRowCount(ctx *ExecutionContext, schemaName, tableName string) (int64, error) {
	stmt, err := sqlparser.Parse("select * from " + tableName)
	if err != nil {
		return 0, err
	}
	selectStmt, ok := stmt.(*sqlparser.Select)
	if !ok {
		return 0, fmt.Errorf("row count source is not SELECT")
	}
	result, err := e.executeSelectStatement(ctx, selectStmt, schemaName)
	if err != nil {
		return 0, err
	}
	return int64(result.RowCount), nil
}

type persistedTableInfo struct {
	TableName       string                   `json:"table_name"`
	TableComment    string                   `json:"table_comment,omitempty"`
	StorageRootPage uint32                   `json:"storage_root_page,omitempty"`
	Columns         []map[string]interface{} `json:"columns"`
	Indexes         []map[string]interface{} `json:"indexes"`
	ForeignKeys     []map[string]interface{} `json:"foreign_keys"`
	Checks          []string                 `json:"checks"`
	CheckNames      map[string]string        `json:"check_names"`
	CheckEnforced   map[string]bool          `json:"check_enforced"`
	Options         map[string]interface{}   `json:"options"`
	Stats           *metadata.InfoTableStats `json:"stats,omitempty"`
}

func (e *XMySQLExecutor) readPersistedTableInfo(schemaName, tableName string) (*persistedTableInfo, error) {
	if strings.TrimSpace(schemaName) == "" {
		return nil, fmt.Errorf("no database selected")
	}
	path := filepath.Join(e.getDataDir(), schemaName, tableName+".frm")
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("table '%s.%s' does not exist: %w", schemaName, tableName, err)
	}
	var info persistedTableInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, fmt.Errorf("parse table metadata failed: %w", err)
	}
	return &info, nil
}

func (e *XMySQLExecutor) loadCreateTableDefinition(schemaName, tableName string) (string, error) {
	info, err := e.readPersistedTableInfo(schemaName, tableName)
	if err != nil {
		// Keep the legacy in-memory executor usable for parser/routing unit tests
		// that intentionally do not configure a data directory. Configured
		// engines still return the real missing-table error.
		if e.conf == nil {
			return fmt.Sprintf("CREATE TABLE `%s` (\n  `id` int NOT NULL\n)", tableName), nil
		}
		return "", err
	}
	lines := make([]string, 0, len(info.Columns)+len(info.Indexes)+len(info.ForeignKeys)+len(info.Checks))
	for _, column := range info.Columns {
		name, _ := column["name"].(string)
		if name == "" {
			continue
		}
		line := fmt.Sprintf("  `%s` %s", name, formatPersistedColumnType(column))
		if nullable, ok := column["nullable"].(bool); ok && !nullable {
			line += " NOT NULL"
		}
		if defaultValue := persistedDefault(column); defaultValue != nil {
			line += " DEFAULT " + fmt.Sprint(defaultValue)
		}
		if autoIncrement, _ := column["auto_increment"].(bool); autoIncrement {
			line += " AUTO_INCREMENT"
		}
		if comment := persistedString(column["comment"]); comment != "" {
			line += " COMMENT '" + strings.ReplaceAll(comment, "'", "''") + "'"
		}
		lines = append(lines, line)
	}
	for _, index := range info.Indexes {
		name, _ := index["name"].(string)
		columns, _ := index["columns"].([]interface{})
		if name == "" || len(columns) == 0 {
			continue
		}
		columnNames := make([]string, 0, len(columns))
		for _, column := range columns {
			columnNames = append(columnNames, fmt.Sprintf("`%s`", fmt.Sprint(column)))
		}
		joined := strings.Join(columnNames, ", ")
		if primary, _ := index["primary"].(bool); primary || strings.EqualFold(name, "PRIMARY") {
			lines = append(lines, "  PRIMARY KEY ("+joined+")")
			continue
		}
		unique, _ := index["unique"].(bool)
		prefix := "KEY"
		if unique {
			prefix = "UNIQUE KEY"
		}
		line := fmt.Sprintf("  %s `%s` (%s)", prefix, name, joined)
		if visible, ok := index["visible"].(bool); ok && !visible {
			line += " INVISIBLE"
		}
		lines = append(lines, line)
	}
	for _, foreignKey := range info.ForeignKeys {
		if rawDefinition, _ := foreignKey["raw_definition"].(string); strings.TrimSpace(rawDefinition) != "" {
			lines = append(lines, "  "+strings.TrimSpace(rawDefinition))
		}
	}
	for checkIndex, check := range info.Checks {
		check = strings.TrimSpace(check)
		if check == "" {
			continue
		}
		name := ""
		for candidate, expression := range info.CheckNames {
			if strings.EqualFold(strings.TrimSpace(expression), check) {
				name = strings.Trim(strings.TrimSpace(candidate), "`")
				break
			}
		}
		if name == "" {
			name = fmt.Sprintf("check_%d", checkIndex+1)
		}
		line := "CHECK (" + check + ")"
		if strings.HasPrefix(strings.ToLower(check), "check ") {
			line = check
		}
		if name != "" {
			line = "CONSTRAINT `" + name + "` " + line
		}
		if enforced, ok := info.CheckEnforced[strings.ToLower(name)]; ok && !enforced {
			line += " NOT ENFORCED"
		}
		lines = append(lines, "  "+line)
	}
	engineName := "InnoDB"
	if rawEngine, ok := info.Options["engine"].(string); ok && rawEngine != "" {
		engineName = rawEngine
		if strings.EqualFold(engineName, "innodb") {
			engineName = "InnoDB"
		}
	}
	definition := fmt.Sprintf("CREATE TABLE `%s` (\n%s\n) ENGINE=%s", tableName, strings.Join(lines, ",\n"), engineName)
	if rawOptions, ok := info.Options["raw_options"].(string); ok && strings.TrimSpace(rawOptions) != "" {
		if charset, found := parseTableOptionValue(rawOptions, `(?:default\s+)?(?:character\s+set|charset)`); found {
			definition += " DEFAULT CHARSET=" + charset
		}
		if collation, found := parseTableOptionValue(rawOptions, `collate`); found {
			definition += " COLLATE=" + collation
		}
		if rowFormat, found := parseTableOptionValue(rawOptions, `row_format`); found {
			definition += " ROW_FORMAT=" + strings.ToUpper(normalizeTableRowFormat(rowFormat))
		}
	}
	if info.TableComment != "" {
		definition += " COMMENT='" + strings.ReplaceAll(info.TableComment, "'", "''") + "'"
	}
	return definition, nil
}

func persistedTableComment(e *XMySQLExecutor, schemaName, tableName string) string {
	info, err := e.readPersistedTableInfo(schemaName, tableName)
	if err != nil || info == nil {
		return ""
	}
	if info.TableComment != "" {
		return info.TableComment
	}
	if value, ok := info.Options["comment"].(string); ok {
		return value
	}
	return ""
}

func persistedTableDisplayOptions(e *XMySQLExecutor, schemaName, tableName string) (string, string, string) {
	engineName := "InnoDB"
	tableCollation := "utf8mb4_0900_ai_ci"
	createOptions := ""
	info, err := e.readPersistedTableInfo(schemaName, tableName)
	if err != nil || info == nil {
		return engineName, tableCollation, createOptions
	}
	if value, ok := info.Options["engine"].(string); ok && strings.TrimSpace(value) != "" {
		engineName = value
	}
	if value, ok := info.Options["collation"].(string); ok && strings.TrimSpace(value) != "" {
		tableCollation = value
	}
	if value, ok := info.Options["raw_options"].(string); ok {
		createOptions = value
	}
	return engineName, tableCollation, createOptions
}

func persistedTableRowFormat(e *XMySQLExecutor, schemaName, tableName string) string {
	info, err := e.readPersistedTableInfo(schemaName, tableName)
	if err != nil || info == nil {
		return "Dynamic"
	}
	if value, ok := info.Options["row_format"].(string); ok && strings.TrimSpace(value) != "" {
		return normalizeTableRowFormat(value)
	}
	if rawOptions, ok := info.Options["raw_options"].(string); ok {
		if value, found := parseTableOptionValue(rawOptions, `row_format`); found {
			return normalizeTableRowFormat(value)
		}
	}
	return "Dynamic"
}

func persistedString(value interface{}) string {
	text := strings.TrimSpace(fmt.Sprint(value))
	if len(text) >= 2 && ((text[0] == '\'' && text[len(text)-1] == '\'') || (text[0] == '"' && text[len(text)-1] == '"')) {
		quote := text[0]
		text = text[1 : len(text)-1]
		if quote == '\'' {
			return strings.ReplaceAll(text, "''", "'")
		}
		return strings.ReplaceAll(text, `""`, `"`)
	}
	if text == "<nil>" {
		return ""
	}
	return text
}

func extractAdminTableTarget(query, databaseName string) (string, string) {
	fields := strings.Fields(strings.TrimSpace(strings.TrimSuffix(query, ";")))
	if len(fields) < 2 {
		return databaseName, ""
	}
	targetIndex := 1
	if strings.EqualFold(fields[1], "table") || strings.EqualFold(fields[1], "view") {
		targetIndex = 2
	}
	if len(fields) <= targetIndex {
		return databaseName, ""
	}
	target := strings.Trim(fields[targetIndex], "`")
	parts := strings.Split(target, ".")
	if len(parts) == 2 {
		return strings.Trim(parts[0], "`"), strings.Trim(parts[1], "`")
	}
	return databaseName, target
}

func extractQualifiedTableFromShowCreate(query string) (string, string) {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return "", ""
	}
	show, ok := parsed.AST.(*sqlparser.Show)
	if !ok || !strings.EqualFold(show.Type, "create table") || show.OnTable.IsEmpty() {
		return "", ""
	}
	if !show.OnTable.Qualifier.IsEmpty() {
		return show.OnTable.Qualifier.String(), show.OnTable.Name.String()
	}
	return "", show.OnTable.Name.String()
}

func formatPersistedColumnType(column map[string]interface{}) string {
	typeName, _ := column["type"].(string)
	typeName = strings.ToLower(typeName)
	length := persistedNumber(column["length"])
	scale := persistedNumber(column["scale"])
	if length > 0 && (typeName == "varchar" || typeName == "char" || typeName == "varbinary" || typeName == "binary" || typeName == "decimal" || typeName == "numeric") {
		if scale > 0 && (typeName == "decimal" || typeName == "numeric") {
			typeName = fmt.Sprintf("%s(%d,%d)", typeName, int(length), int(scale))
		} else {
			typeName = fmt.Sprintf("%s(%d)", typeName, int(length))
		}
	}
	if unsigned, _ := column["unsigned"].(bool); unsigned {
		typeName += " unsigned"
	}
	return typeName
}

func persistedNumber(value interface{}) float64 {
	switch n := value.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case json.Number:
		parsed, _ := n.Float64()
		return parsed
	default:
		return 0
	}
}

func persistedDefault(column map[string]interface{}) interface{} {
	value, exists := column["default"]
	if !exists {
		return nil
	}
	return value
}

func nullIfEmpty(value string) interface{} {
	if value == "" {
		return nil
	}
	return value
}

// executeShowEngines 执行 SHOW ENGINES
func (e *XMySQLExecutor) executeShowEngines(ctx *ExecutionContext) {
	logger.Debugf(" [executeShowEngines] 执行SHOW ENGINES")

	rows := [][]interface{}{
		{"InnoDB", "DEFAULT", "Supports transactions, row-level locking, and foreign keys", "YES", "YES", "YES"},
	}

	resultData := map[string]interface{}{
		"columns": []string{"Engine", "Support", "Comment", "Transactions", "XA", "Savepoints"},
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data:       resultData,
	}
}

// executeShowWarnings 执行 SHOW WARNINGS
func (e *XMySQLExecutor) executeShowWarnings(ctx *ExecutionContext) {
	logger.Debugf(" [executeShowWarnings] 执行SHOW WARNINGS")
	warnings := sessionWarnings(ctx)
	start, end := showWarningsBoundsFromStatement(ctx, len(warnings))
	if start == 0 && end == len(warnings) {
		start, end = showWarningsBounds(ctx.RawQuery, len(warnings))
	}
	rows := make([][]interface{}, 0, end-start)
	for _, warning := range warnings[start:end] {
		rows = append(rows, []interface{}{warning.Level, warning.Code, warning.Message})
	}
	resultData := map[string]interface{}{
		"columns": []string{"Level", "Code", "Message"},
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data:       resultData,
	}
}

// executeShowErrors 执行 SHOW ERRORS
func (e *XMySQLExecutor) executeShowErrors(ctx *ExecutionContext) {
	logger.Debugf(" [executeShowErrors] 执行SHOW ERRORS")
	errorWarnings := make([]Warning, 0)
	for _, warning := range sessionWarnings(ctx) {
		if strings.EqualFold(warning.Level, "error") {
			errorWarnings = append(errorWarnings, warning)
		}
	}
	start, end := showWarningsBoundsFromStatement(ctx, len(errorWarnings))
	if start == 0 && end == len(errorWarnings) {
		start, end = showWarningsBounds(ctx.RawQuery, len(errorWarnings))
	}
	rows := make([][]interface{}, 0, end-start)
	for _, warning := range errorWarnings[start:end] {
		rows = append(rows, []interface{}{warning.Level, warning.Code, warning.Message})
	}

	resultData := map[string]interface{}{
		"columns": []string{"Level", "Code", "Message"},
		"rows":    rows,
	}

	ctx.Results <- &Result{
		ResultType: "QUERY",
		Data:       resultData,
	}
}
