package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func foreignKeyReferencedSchema(foreignKey map[string]interface{}, fallback string) string {
	if schema := strings.Trim(strings.TrimSpace(fmt.Sprint(foreignKey["ref_schema"])), "`"); schema != "" && schema != "<nil>" {
		return schema
	}
	return fallback
}

func foreignKeyReferentialRule(foreignKey map[string]interface{}, key string) string {
	rule := strings.ToUpper(strings.TrimSpace(fmt.Sprint(foreignKey[key])))
	if rule == "" || rule == "<NIL>" {
		return "RESTRICT"
	}
	return rule
}

func (e *XMySQLExecutor) referencedUniqueConstraintName(foreignKey map[string]interface{}, fallbackSchema string) interface{} {
	if e == nil || foreignKey == nil {
		return nil
	}
	schema := foreignKeyReferencedSchema(foreignKey, fallbackSchema)
	table := strings.Trim(strings.TrimSpace(fmt.Sprint(foreignKey["ref_table"])), "`")
	referencedColumns := metadataIdentifierList(foreignKey["ref_columns"])
	if schema == "" || table == "" || table == "<nil>" || len(referencedColumns) == 0 {
		return nil
	}
	info, err := e.readPersistedTableInfo(schema, table)
	if err != nil {
		return nil
	}
	for _, index := range info.Indexes {
		name := strings.Trim(strings.TrimSpace(fmt.Sprint(index["name"])), "`")
		if name == "" || name == "<nil>" {
			continue
		}
		unique, _ := index["unique"].(bool)
		primary, _ := index["primary"].(bool)
		if !unique && !primary && !strings.EqualFold(name, "PRIMARY") {
			continue
		}
		columns := metadataIdentifierList(index["columns"])
		if len(columns) != len(referencedColumns) {
			continue
		}
		matches := true
		for i := range columns {
			if !strings.EqualFold(columns[i], referencedColumns[i]) {
				matches = false
				break
			}
		}
		if matches {
			if primary || strings.EqualFold(name, "PRIMARY") {
				return "PRIMARY"
			}
			return name
		}
	}
	return nil
}

func (e *XMySQLExecutor) executeInformationSchemaViewsSelect(query string, session server.MySQLServerSession) *SelectResult {
	defaults := []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "VIEW_DEFINITION", "CHECK_OPTION", "IS_UPDATABLE", "DEFINER", "SECURITY_TYPE", "CHARACTER_SET_CLIENT", "COLLATION_CONNECTION"}
	columns := requestedInformationSchemaColumns(query, defaults)
	filters := informationSchemaMetadataFilters(query)
	rows := make([][]interface{}, 0)
	entries, _ := e.metadataFileSystem().ReadDir(e.getDataDir())
	for _, schemaEntry := range entries {
		if !schemaEntry.IsDir() || !metadataPatternMatches(schemaEntry.Name(), filters["table_schema"]) {
			continue
		}
		viewEntries, _ := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), schemaEntry.Name()))
		for _, viewEntry := range viewEntries {
			if viewEntry.IsDir() || !strings.HasSuffix(viewEntry.Name(), ".view.json") {
				continue
			}
			tableName := strings.TrimSuffix(viewEntry.Name(), ".view.json")
			if !metadataPatternMatches(tableName, filters["table_name"]) {
				continue
			}
			if err := e.checkViewMetadataPrivilege(&ExecutionContext{Session: session}, schemaEntry.Name()); err != nil {
				// INFORMATION_SCHEMA hides view definitions without SHOW VIEW.
				continue
			}
			raw, err := e.metadataRepo().ReadFile(filepath.Join(e.getDataDir(), schemaEntry.Name(), viewEntry.Name()))
			if err != nil {
				continue
			}
			var info struct {
				Definition          string `json:"definition"`
				Definer             string `json:"definer"`
				SQLSecurity         string `json:"sql_security"`
				CheckOption         string `json:"check_option"`
				CharacterSetClient  string `json:"character_set_client"`
				CollationConnection string `json:"collation_connection"`
			}
			if json.Unmarshal(raw, &info) != nil {
				continue
			}
			checkOption := strings.ToUpper(strings.TrimSpace(info.CheckOption))
			if checkOption == "" {
				checkOption = "NONE"
			}
			definer := strings.TrimSpace(info.Definer)
			if definer == "" {
				definer = "root@localhost"
			} else if at := strings.Index(definer, "'@'"); strings.HasPrefix(definer, "'") && strings.HasSuffix(definer, "'") && at > 0 {
				user := strings.Trim(definer[:at], "'")
				host := strings.Trim(definer[at+2:], "'")
				definer = user + "@" + host
			}
			securityType := strings.ToUpper(strings.TrimSpace(info.SQLSecurity))
			if securityType == "" {
				securityType = "DEFINER"
			}
			characterSetClient := info.CharacterSetClient
			if characterSetClient == "" {
				characterSetClient = "utf8mb4"
			}
			collationConnection := info.CollationConnection
			if collationConnection == "" {
				collationConnection = "utf8mb4_general_ci"
			}
			row := map[string]interface{}{
				"TABLE_CATALOG": "def", "TABLE_SCHEMA": schemaEntry.Name(), "TABLE_NAME": tableName,
				"VIEW_DEFINITION": info.Definition, "CHECK_OPTION": checkOption, "IS_UPDATABLE": informationSchemaViewUpdatability(info.Definition),
				"DEFINER": definer, "SECURITY_TYPE": securityType, "CHARACTER_SET_CLIENT": characterSetClient, "COLLATION_CONNECTION": collationConnection,
			}
			if performanceSchemaLockValuesMatch(query, row) {
				rows = append(rows, projectInformationSchemaRow(columns, row))
			}
		}
	}
	return newInformationSchemaSelectResult("information_schema_views", columns, rows)
}

// informationSchemaViewUpdatability implements the conservative portion of
// MySQL's view updatability contract that can be established from the
// persisted SELECT definition. A single-table projection without set
// operations, grouping, aggregation, joins, or subqueries is updatable;
// complex definitions remain NO rather than being advertised as writable
// without an authoritative mapping to one base table.
func informationSchemaViewUpdatability(definition string) string {
	if parsed, err := sqlparser.ParseForExecution(definition); err == nil {
		var selectStmt *sqlparser.Select
		switch stmt := parsed.AST.(type) {
		case *sqlparser.Select:
			selectStmt = stmt
		case *sqlparser.With:
			if body, ok := stmt.Body.(*sqlparser.Select); ok {
				selectStmt = body
			}
		}
		if selectStmt != nil {
			if selectStmt.Distinct != "" || selectStmt.GroupBy != nil || selectStmt.Having != nil || selectStmt.Limit != nil || len(selectStmt.Windows) > 0 || len(selectStmt.From) != 1 {
				return "NO"
			}
			if _, ok := selectStmt.From[0].(*sqlparser.AliasedTableExpr); !ok {
				return "NO"
			}
			aggregate := false
			subquery := false
			_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
				switch value := node.(type) {
				case *sqlparser.Subquery:
					subquery = true
				case *sqlparser.FuncExpr:
					name := strings.ToLower(value.Name.String())
					if name == "count" || name == "sum" || name == "avg" || name == "min" || name == "max" || name == "json_arrayagg" || name == "json_objectagg" || name == "group_concat" {
						aggregate = true
					}
				}
				return true, nil
			}, selectStmt)
			if !aggregate && !subquery {
				return "YES"
			}
			return "NO"
		}
	}
	return "NO"
}

func (e *XMySQLExecutor) checkViewMetadataPrivilege(ctx *ExecutionContext, schema string) error {
	if ctx == nil || ctx.Session == nil {
		return nil
	}
	user, _ := ctx.Session.GetParamByName("user").(string)
	user = strings.TrimSpace(user)
	if user == "" || strings.EqualFold(user, "root") {
		return nil
	}
	host, _ := ctx.Session.GetParamByName("host").(string)
	if strings.TrimSpace(host) == "" {
		host = "localhost"
	}
	file, err := e.accountFileForSession(ctx)
	if err != nil {
		return err
	}
	account := sessionAccount(file, ctx.Session)
	if account == nil {
		return fmt.Errorf("access denied: user '%s'@'%s' does not exist", user, host)
	}
	if grantsContain(effectiveAccountGrants(file, *account, ctx.Session), strings.TrimSpace(schema)+".*", "SHOW VIEW") {
		return nil
	}
	return fmt.Errorf("access denied: user '%s'@'%s' lacks SHOW VIEW privilege on database '%s'", user, host, schema)
}

func (e *XMySQLExecutor) checkViewDefinerPrivilege(ctx *ExecutionContext, path string) error {
	if ctx == nil || ctx.Session == nil {
		return nil
	}
	user, _ := ctx.Session.GetParamByName("user").(string)
	user = strings.TrimSpace(user)
	if user == "" || strings.EqualFold(user, "root") {
		return nil
	}
	host, _ := ctx.Session.GetParamByName("host").(string)
	host = strings.TrimSpace(host)
	if host == "" {
		host = "localhost"
	}
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return err
	}
	var info struct {
		Definer string `json:"definer"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		return err
	}
	definer := strings.TrimSpace(info.Definer)
	if definer == "" {
		definer = "root@localhost"
	} else if parsed, parseErr := sqlparser.ParseForExecution("SHOW CREATE USER " + definer); parseErr == nil {
		if account, ok := parsed.AST.(*sqlparser.AccountStatement); ok && len(account.Accounts) == 1 {
			definer = account.Accounts[0].User + "@" + account.Accounts[0].Host
		}
	}
	if strings.EqualFold(definer, user+"@"+host) {
		return nil
	}
	file, err := e.accountFileForSession(ctx)
	if err != nil {
		return err
	}
	account := sessionAccount(file, ctx.Session)
	if account == nil {
		return fmt.Errorf("access denied: user '%s'@'%s' does not exist", user, host)
	}
	grants := effectiveAccountGrants(file, *account, ctx.Session)
	if grantsContain(grants, "*.*", "SET_ANY_DEFINER") || grantsContain(grants, "*.*", "ALLOW_NONEXISTENT_DEFINER") {
		return nil
	}
	return fmt.Errorf("access denied: user '%s'@'%s' is not the view definer '%s'", user, host, definer)
}

func (e *XMySQLExecutor) checkViewDefinerClausePrivilege(ctx *ExecutionContext, query string) error {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil || parsed == nil {
		return nil
	}
	view, ok := parsed.AST.(*sqlparser.ViewStatement)
	if !ok {
		return nil
	}
	definerUser, definerHost := strings.TrimSpace(view.Definer.User), strings.TrimSpace(view.Definer.Host)
	if definerUser == "" {
		return nil
	}
	if ctx == nil || ctx.Session == nil {
		return nil
	}
	user, _ := ctx.Session.GetParamByName("user").(string)
	user = strings.TrimSpace(user)
	host, _ := ctx.Session.GetParamByName("host").(string)
	host = strings.TrimSpace(host)
	if host == "" {
		host = "localhost"
	}
	if user == "" || strings.EqualFold(user, "root") || (strings.EqualFold(user, definerUser) && strings.EqualFold(host, definerHost)) {
		return nil
	}
	file, err := e.accountFileForSession(ctx)
	if err != nil {
		return err
	}
	account := sessionAccount(file, ctx.Session)
	if account == nil {
		return fmt.Errorf("access denied: user '%s'@'%s' does not exist", user, host)
	}
	grants := effectiveAccountGrants(file, *account, ctx.Session)
	if grantsContain(grants, "*.*", "SET_ANY_DEFINER") || grantsContain(grants, "*.*", "ALLOW_NONEXISTENT_DEFINER") {
		return nil
	}
	return fmt.Errorf("access denied: user '%s'@'%s' cannot use definer '%s'@'%s'", user, host, definerUser, definerHost)
}

func (e *XMySQLExecutor) executeInformationSchemaStatisticsSelect(query string, session server.MySQLServerSession) *SelectResult {
	filters := informationSchemaMetadataFilters(query)
	defaultColumns := []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "NON_UNIQUE", "INDEX_SCHEMA", "INDEX_NAME", "SEQ_IN_INDEX", "COLUMN_NAME", "COLLATION", "CARDINALITY", "SUB_PART", "PACKED", "NULLABLE", "INDEX_TYPE", "COMMENT", "INDEX_COMMENT", "IS_VISIBLE", "EXPRESSION"}
	columns := requestedInformationSchemaColumns(query, defaultColumns)
	lower := strings.ToLower(query)
	if jdbcTableCatIdentifierPresent(query) || strings.Contains(lower, "pk_name") || strings.Contains(lower, "index_qualifier") {
		columns = jdbcStatisticsMetadataColumns(query)
	}
	rows := make([][]interface{}, 0)
	indexNameFilter := strings.TrimSpace(informationSchemaASTEqualityFilters(query, map[string]bool{"index_name": true})["index_name"])
	for _, table := range e.scanFrmTables() {
		visibleTableName, visible := temporaryMetadataTableName(session, table.schemaName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, table.schemaName, table.tableName, false) || !metadataPatternMatches(table.schemaName, filters["table_schema"]) || !metadataPatternMatches(visibleTableName, filters["table_name"]) {
			continue
		}
		info, err := e.readPersistedTableInfo(table.schemaName, table.tableName)
		if err != nil {
			continue
		}
		indexCardinality := make(map[string]interface{})
		if info.Stats != nil {
			for name, stat := range info.Stats.IndexStats {
				indexCardinality[name] = int64(stat.DistinctCount)
			}
		}
		if len(indexCardinality) == 0 {
			cardinalityCtx := &ExecutionContext{Context: context.Background(), DatabaseName: table.schemaName}
			if current, cardinalityErr := e.tableIndexCardinalities(cardinalityCtx, table.schemaName, table.tableName); cardinalityErr == nil {
				for name, value := range current {
					indexCardinality[name] = value
				}
			}
		}
		for _, index := range info.Indexes {
			indexName, _ := index["name"].(string)
			if indexNameFilter != "" && !strings.EqualFold(indexName, indexNameFilter) {
				continue
			}
			if strings.EqualFold(indexNameFilter, "PRIMARY") && !strings.EqualFold(indexName, "PRIMARY") {
				continue
			}
			unique, _ := index["unique"].(bool)
			visible := true
			if persistedVisible, ok := index["visible"].(bool); ok {
				visible = persistedVisible
			}
			visibleValue := "NO"
			if visible {
				visibleValue = "YES"
			}
			indexColumns, _ := index["columns"].([]interface{})
			for ordinal, indexColumn := range indexColumns {
				row := map[string]interface{}{
					"TABLE_CATALOG": "def", "TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName,
					"NON_UNIQUE": int64(0), "INDEX_SCHEMA": table.schemaName, "INDEX_NAME": indexName,
					"SEQ_IN_INDEX": int64(ordinal + 1), "COLUMN_NAME": fmt.Sprint(indexColumn), "COLLATION": "A", "CARDINALITY": indexCardinality[indexName],
					"SUB_PART": nil, "PACKED": nil, "NULLABLE": "", "INDEX_TYPE": "BTREE", "COMMENT": "", "INDEX_COMMENT": "", "IS_VISIBLE": visibleValue, "EXPRESSION": nil,
					"TABLE_CAT": table.schemaName, "TABLE_SCHEM": nil, "INDEX_QUALIFIER": nil, "TYPE": int64(3), "ORDINAL_POSITION": int64(ordinal + 1), "ASC_OR_DESC": "A", "PAGES": e.informationSchemaIndexPages(context.Background(), table.schemaName, table.tableName, indexName), "FILTER_CONDITION": nil,
					"KEY_SEQ": int64(ordinal + 1), "PK_NAME": indexName,
				}
				if !unique {
					row["NON_UNIQUE"] = int64(1)
				}
				if jdbcTableCatIdentifierPresent(query) {
					row["TABLE_CAT"] = table.schemaName
					row["TABLE_SCHEM"] = nil
					row["INDEX_QUALIFIER"] = nil
					row["NON_UNIQUE"] = row["NON_UNIQUE"]
				}
				if performanceSchemaLockValuesMatch(query, row) {
					rows = append(rows, projectInformationSchemaRow(columns, row))
				}
			}
		}
	}
	return newInformationSchemaSelectResult("information_schema_statistics", columns, rows)
}

// informationSchemaIndexPages exposes the best durable page estimate already
// maintained by the storage/index managers.  The clustered index can be
// counted directly from its leaf chain; secondary indexes use their durable
// IndexManager page counter.  This is intentionally an estimate, not a claim
// of upstream InnoDB's full physical sampling semantics.
func (e *XMySQLExecutor) informationSchemaIndexPages(ctx context.Context, schemaName, tableName, indexName string) int64 {
	if e == nil {
		return 0
	}
	if e.indexManager != nil && !strings.EqualFold(indexName, "PRIMARY") {
		tableID := manager.SecondaryIndexTableID(schemaName, tableName)
		if index := e.indexManager.GetIndexByName(tableID, indexName); index != nil && index.PageCount > 0 {
			return int64(index.PageCount)
		}
	}
	if !strings.EqualFold(indexName, "PRIMARY") || e.tableStorageManager == nil {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	btree, err := e.tableStorageManager.CreateBTreeManagerForTable(ctx, schemaName, tableName)
	if err != nil || btree == nil {
		return 0
	}
	pages, err := btree.GetAllLeafPages(ctx)
	if err != nil {
		return 0
	}
	return int64(len(pages))
}

func requestedInformationSchemaColumns(query string, defaults []string) []string {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return defaults
	}
	selectStmt, ok := parsed.AST.(*sqlparser.Select)
	if !ok || len(selectStmt.SelectExprs) == 0 {
		return defaults
	}
	if len(selectStmt.SelectExprs) == 1 {
		if _, star := selectStmt.SelectExprs[0].(*sqlparser.StarExpr); star {
			return defaults
		}
	}
	columns := make([]string, 0, len(selectStmt.SelectExprs))
	for _, selectExpr := range selectStmt.SelectExprs {
		aliased, ok := selectExpr.(*sqlparser.AliasedExpr)
		if !ok {
			continue
		}
		name := ""
		if !aliased.As.IsEmpty() {
			name = aliased.As.String()
		} else if column, ok := aliased.Expr.(*sqlparser.ColName); ok {
			name = column.Name.String()
		} else {
			name = sqlparser.String(aliased.Expr)
		}
		name = strings.Trim(strings.TrimSpace(name), "`")
		if name != "" {
			columns = append(columns, strings.ToUpper(name))
		}
	}
	if len(columns) == 0 {
		return defaults
	}
	return columns
}

// normalizeInformationSchemaAggregate applies the aggregate projection that
// ordinary table execution normally performs after scanning rows. Dedicated
// INFORMATION_SCHEMA handlers intentionally return catalog rows directly, so
// without this step SELECT COUNT(*) would expose one NULL per source row (the
// synthetic COUNT(*) column is not a catalog field).
func normalizeInformationSchemaAggregate(query string, result *SelectResult) *SelectResult {
	if result == nil {
		return result
	}
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return result
	}
	selectStmt, ok := parsed.AST.(*sqlparser.Select)
	if !ok || len(selectStmt.SelectExprs) != 1 {
		return result
	}
	aliased, ok := selectStmt.SelectExprs[0].(*sqlparser.AliasedExpr)
	if !ok {
		return result
	}
	column := "COUNT(*)"
	if !aliased.As.IsEmpty() {
		column = aliased.As.String()
	}
	if function, ok := aliased.Expr.(*sqlparser.FuncExpr); ok && strings.EqualFold(function.Name.String(), "count") && len(function.Exprs) == 1 {
		if _, star := function.Exprs[0].(*sqlparser.StarExpr); star {
			return newInformationSchemaSelectResult("information_schema_aggregate", []string{column}, [][]interface{}{{int64(len(result.Records))}})
		}
	}
	if function, ok := aliased.Expr.(*sqlparser.FuncExpr); ok && strings.EqualFold(function.Name.String(), "if") && len(function.Exprs) == 3 {
		condition, conditionOK := function.Exprs[0].(*sqlparser.AliasedExpr)
		whenTrue, trueOK := function.Exprs[1].(*sqlparser.AliasedExpr)
		whenFalse, falseOK := function.Exprs[2].(*sqlparser.AliasedExpr)
		comparison, comparisonOK := condition.Expr.(*sqlparser.ComparisonExpr)
		if conditionOK && trueOK && falseOK && comparisonOK && comparison.Operator == sqlparser.GreaterThanStr {
			countExpr, countOK := comparison.Left.(*sqlparser.FuncExpr)
			threshold, thresholdOK := comparison.Right.(*sqlparser.SQLVal)
			if countOK && thresholdOK && strings.EqualFold(countExpr.Name.String(), "count") && len(countExpr.Exprs) == 1 {
				if _, star := countExpr.Exprs[0].(*sqlparser.StarExpr); star {
					thresholdValue, parseErr := strconv.ParseInt(string(threshold.Val), 10, 64)
					if parseErr == nil {
						valueExpr := whenFalse
						if int64(len(result.Records)) > thresholdValue {
							valueExpr = whenTrue
						}
						if value, valueOK := valueExpr.Expr.(*sqlparser.SQLVal); valueOK {
							text := strings.Trim(string(value.Val), "'\"")
							text = strings.ReplaceAll(text, "''", "'")
							text = strings.ReplaceAll(text, `""`, `"`)
							return newInformationSchemaSelectResult("information_schema_aggregate", []string{sqlparser.String(aliased.Expr)}, [][]interface{}{{text}})
						}
					}
				}
			}
		}
	}
	return result
}

func informationSchemaSelectsAllColumns(query string) bool {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return false
	}
	selectStmt, ok := parsed.AST.(*sqlparser.Select)
	if !ok || len(selectStmt.SelectExprs) != 1 {
		return false
	}
	_, ok = selectStmt.SelectExprs[0].(*sqlparser.StarExpr)
	return ok
}

func informationSchemaSelectListContains(query, column string) bool {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return false
	}
	selectStmt, ok := parsed.AST.(*sqlparser.Select)
	if !ok {
		return false
	}
	for _, selectExpr := range selectStmt.SelectExprs {
		aliased, ok := selectExpr.(*sqlparser.AliasedExpr)
		if !ok {
			continue
		}
		if selectColumn, ok := aliased.Expr.(*sqlparser.ColName); ok && strings.EqualFold(selectColumn.Name.String(), column) {
			return true
		}
	}
	return false
}

func informationSchemaSelectListContainsAny(query string, columns ...string) bool {
	for _, column := range columns {
		if informationSchemaSelectListContains(query, column) {
			return true
		}
	}
	return false
}

func projectInformationSchemaRow(columns []string, values map[string]interface{}) []interface{} {
	row := make([]interface{}, 0, len(columns))
	for _, column := range columns {
		row = append(row, values[strings.ToUpper(column)])
	}
	return row
}

type frmMetadataTable struct {
	schemaName       string
	tableName        string
	columns          []frmMetadataColumn
	indexes          []frmMetadataIndex
	charset          string
	collation        string
	createdAt        string
	rowFormat        string
	totalRowVersions int
}

type frmMetadataIndex struct {
	name    string
	unique  bool
	primary bool
	columns []string
}

type frmMetadataColumn struct {
	name                      string
	typeName                  string
	length                    int
	scale                     int
	unsigned                  bool
	charset                   string
	collation                 string
	characterMaximumLength    int
	characterMaximumLengthSet bool
	characterOctetLength      int
	characterOctetLengthSet   bool
	numericPrecision          interface{}
	numericPrecisionSet       bool
	numericScale              interface{}
	numericScaleSet           bool
	datetimePrecision         interface{}
	datetimePrecisionSet      bool
	columnKey                 string
	nullable                  bool
	comment                   string
	autoIncrement             bool
	defaultValue              interface{}
	generatedExpression       interface{}
	isPrimary                 bool
	isUnique                  bool
	instantAdded              bool
}

func (e *XMySQLExecutor) scanFrmTables() []frmMetadataTable {
	dataDir := e.getDataDir()
	entries, err := e.metadataFileSystem().ReadDir(dataDir)
	if err != nil {
		return nil
	}

	tables := make([]frmMetadataTable, 0)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		schemaName := entry.Name()
		tableEntries, err := e.metadataFileSystem().ReadDir(filepath.Join(dataDir, schemaName))
		if err != nil {
			continue
		}
		for _, tableEntry := range tableEntries {
			if tableEntry.IsDir() || filepath.Ext(tableEntry.Name()) != ".frm" {
				continue
			}
			tableName := strings.TrimSuffix(tableEntry.Name(), ".frm")
			frmPath := filepath.Join(dataDir, schemaName, tableEntry.Name())
			charset, collation := e.readFrmMetadataCharacterSet(frmPath)
			tables = append(tables, frmMetadataTable{
				schemaName:       schemaName,
				tableName:        tableName,
				columns:          e.readFrmMetadataColumns(frmPath),
				indexes:          e.readFrmMetadataIndexes(frmPath),
				charset:          charset,
				collation:        collation,
				createdAt:        e.readFrmMetadataCreatedAt(frmPath),
				rowFormat:        e.readFrmMetadataRowFormat(frmPath),
				totalRowVersions: e.readFrmMetadataTotalRowVersions(frmPath),
			})
		}
	}
	return tables
}

func (e *XMySQLExecutor) readFrmMetadataCharacterSet(path string) (string, string) {
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return "", ""
	}
	var tableInfo struct {
		Options map[string]interface{} `json:"options"`
	}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return "", ""
	}
	return persistedString(tableInfo.Options["charset"]), persistedString(tableInfo.Options["collation"])
}

func (e *XMySQLExecutor) readFrmMetadataRowFormat(path string) string {
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return ""
	}
	var tableInfo struct {
		Options map[string]interface{} `json:"options"`
	}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return ""
	}
	return persistedString(tableInfo.Options["row_format"])
}

func (e *XMySQLExecutor) readFrmMetadataCreatedAt(path string) string {
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return ""
	}
	var tableInfo struct {
		CreatedAt string `json:"created_at"`
	}
	if err := json.Unmarshal(raw, &tableInfo); err != nil || strings.TrimSpace(tableInfo.CreatedAt) == "" {
		return ""
	}
	createdAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(tableInfo.CreatedAt))
	if err != nil {
		createdAt, err = time.Parse(time.RFC3339, strings.TrimSpace(tableInfo.CreatedAt))
	}
	if err != nil {
		return ""
	}
	return createdAt.Format("2006-01-02 15:04:05")
}

func (e *XMySQLExecutor) readFrmMetadataTotalRowVersions(path string) int {
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return 0
	}
	var tableInfo struct {
		TotalRowVersions interface{} `json:"total_row_versions"`
	}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return 0
	}
	value := int(persistedNumber(tableInfo.TotalRowVersions))
	if value < 0 {
		return 0
	}
	return value
}

func (e *XMySQLExecutor) scanViewTables(session server.MySQLServerSession) []frmMetadataTable {
	dataDir := e.getDataDir()
	entries, err := e.metadataFileSystem().ReadDir(dataDir)
	if err != nil {
		return nil
	}

	tables := make([]frmMetadataTable, 0)
	for _, schemaEntry := range entries {
		if !schemaEntry.IsDir() {
			continue
		}
		viewEntries, err := e.metadataFileSystem().ReadDir(filepath.Join(dataDir, schemaEntry.Name()))
		if err != nil {
			continue
		}
		for _, viewEntry := range viewEntries {
			if viewEntry.IsDir() || !strings.HasSuffix(strings.ToLower(viewEntry.Name()), ".view.json") {
				continue
			}
			viewName := strings.TrimSuffix(viewEntry.Name(), ".view.json")
			if _, visible := temporaryMetadataTableName(session, schemaEntry.Name(), viewName); !visible {
				continue
			}
			columns, err := e.viewColumnMetadata(schemaEntry.Name(), viewName)
			if err != nil {
				continue
			}
			frmColumns := make([]frmMetadataColumn, 0, len(columns))
			for _, column := range columns {
				if column == nil || strings.TrimSpace(column.Name) == "" {
					continue
				}
				frmColumns = append(frmColumns, frmMetadataColumn{
					name: column.Name, typeName: string(column.Type), length: column.Length, scale: column.Scale,
					unsigned: column.IsUnsigned, charset: column.Charset, collation: column.Collation,
					nullable: column.IsNullable, comment: column.Comment,
				})
			}
			tables = append(tables, frmMetadataTable{schemaName: schemaEntry.Name(), tableName: viewName, columns: frmColumns})
		}
	}
	return tables
}

func (e *XMySQLExecutor) viewColumnMetadata(schemaName, viewName string) ([]*metadata.ColumnMeta, error) {
	raw, err := e.metadataRepo().ReadFile(filepath.Join(e.getDataDir(), schemaName, viewName+".view.json"))
	if err != nil {
		return nil, fmt.Errorf("view '%s.%s' does not exist: %w", schemaName, viewName, err)
	}
	var info struct {
		Definition string   `json:"definition"`
		Columns    []string `json:"columns"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, fmt.Errorf("parse view metadata failed: %w", err)
	}
	definition := strings.TrimSpace(strings.TrimSuffix(info.Definition, ";"))
	if rewritten, rewriteErr := e.rewriteNestedCTESubqueries(definition); rewriteErr != nil {
		return nil, fmt.Errorf("rewrite nested view CTE failed: %w", rewriteErr)
	} else if strings.TrimSpace(rewritten) != "" {
		definition = rewritten
	}
	statement, parseErr := sqlparser.Parse(definition)
	if parseErr != nil {
		return nil, fmt.Errorf("parse view '%s.%s' definition failed: %w", schemaName, viewName, parseErr)
	}
	if _, ok := statement.(*sqlparser.Select); !ok {
		if withStmt, withOK := statement.(*sqlparser.With); !withOK || withStmt.Body == nil {
			return nil, fmt.Errorf("view '%s.%s' definition is not a SELECT", schemaName, viewName)
		}
	}
	results := make(chan *Result, 1)
	executionContext := &ExecutionContext{Context: context.Background(), Results: results, RawQuery: definition, DatabaseName: schemaName}
	e.executeQuery(executionContext, nil, definition, schemaName, results)
	executionResult := <-results
	if executionResult == nil {
		return nil, fmt.Errorf("load column metadata for %s.%s: empty execution result", schemaName, viewName)
	}
	if executionResult.Err != nil {
		return nil, fmt.Errorf("load column metadata for %s.%s: %w", schemaName, viewName, executionResult.Err)
	}
	result, ok := executionResult.Data.(*SelectResult)
	if !ok || result == nil {
		return nil, fmt.Errorf("load column metadata for %s.%s: unexpected result type %T", schemaName, viewName, executionResult.Data)
	}
	if result == nil || len(result.Columns) == 0 {
		return nil, fmt.Errorf("view '%s.%s' has no projected columns", schemaName, viewName)
	}
	var selectStmt *sqlparser.Select
	if statement, parseErr := sqlparser.Parse(definition); parseErr == nil {
		selectStmt, _ = statement.(*sqlparser.Select)
	}
	sourceColumns := viewSourceColumns(e, schemaName, selectStmt)
	columns := make([]*metadata.ColumnMeta, 0, len(result.Columns))
	for index, name := range result.Columns {
		columnName := strings.Trim(strings.TrimSpace(name), "`")
		if index < len(info.Columns) && strings.TrimSpace(info.Columns[index]) != "" {
			columnName = strings.Trim(strings.TrimSpace(info.Columns[index]), "`")
		}
		if columnName == "" {
			columnName = fmt.Sprintf("column_%d", index+1)
		}
		typeName := string(metadata.TypeVarchar)
		if index < len(result.ColumnTypes) && strings.TrimSpace(result.ColumnTypes[index]) != "" {
			typeName = strings.ToUpper(strings.TrimSpace(result.ColumnTypes[index]))
		}
		var sourceColumn *metadata.ColumnMeta
		if index < len(sourceColumns) {
			sourceColumn = sourceColumns[index]
		}
		if sourceColumn != nil {
			typeName = string(sourceColumn.Type)
		}
		length := 0
		scale := 0
		nullable := true
		comment := ""
		unsigned := false
		charset := ""
		collation := ""
		var defaultValue interface{}
		var generatedExpression string
		var enumValues []string
		if sourceColumn != nil {
			length, scale, nullable, comment = sourceColumn.Length, sourceColumn.Scale, sourceColumn.IsNullable, sourceColumn.Comment
			unsigned = sourceColumn.IsUnsigned
			charset, collation = sourceColumn.Charset, sourceColumn.Collation
			defaultValue = sourceColumn.DefaultValue
			generatedExpression = sourceColumn.GeneratedExpression
			enumValues = append([]string(nil), sourceColumn.EnumValues...)
		}
		columns = append(columns, &metadata.ColumnMeta{
			Name: columnName, Type: metadata.DataType(typeName), EnumValues: enumValues,
			Length: length, Scale: scale, IsNullable: nullable, IsUnsigned: unsigned,
			DefaultValue: defaultValue, GeneratedExpression: generatedExpression,
			Charset: charset, Collation: collation, Comment: comment,
		})
	}
	return columns, nil
}

func viewSourceColumns(e *XMySQLExecutor, schemaName string, stmt *sqlparser.Select) []*metadata.ColumnMeta {
	if e == nil || stmt == nil || len(stmt.From) != 1 {
		return nil
	}
	tableExpr, ok := stmt.From[0].(*sqlparser.AliasedTableExpr)
	if !ok {
		return nil
	}
	tableName, ok := tableExpr.Expr.(sqlparser.TableName)
	if !ok {
		return nil
	}
	sourceSchema := tableName.Qualifier.String()
	if sourceSchema == "" {
		sourceSchema = schemaName
	}
	sourceName := tableName.Name.String()
	sourceMeta, err := e.getShowColumnsTableMetadata(sourceSchema, sourceName)
	if err != nil || sourceMeta == nil {
		return nil
	}
	sourceCharset, sourceCollation := sourceMeta.Charset, sourceMeta.Collation
	if persistedCharset, persistedCollation := e.readFrmMetadataCharacterSet(filepath.Join(e.getDataDir(), sourceSchema, sourceName+".frm")); persistedCharset != "" {
		sourceCharset = persistedCharset
		if persistedCollation != "" {
			sourceCollation = persistedCollation
		}
	}
	sourceByName := make(map[string]*metadata.ColumnMeta, len(sourceMeta.Columns))
	normalizedSourceColumns := make([]*metadata.ColumnMeta, 0, len(sourceMeta.Columns))
	for _, column := range sourceMeta.Columns {
		if column == nil {
			continue
		}
		normalized := *column
		if strings.TrimSpace(normalized.Charset) == "" && informationSchemaCharacterSet(string(normalized.Type)) != nil {
			normalized.Charset = sourceCharset
		}
		if strings.TrimSpace(normalized.Collation) == "" && informationSchemaCharacterSet(string(normalized.Type)) != nil {
			normalized.Collation = sourceCollation
		}
		normalizedSourceColumns = append(normalizedSourceColumns, &normalized)
		sourceByName[strings.ToLower(normalized.Name)] = &normalized
	}
	if len(stmt.SelectExprs) == 1 {
		if _, star := stmt.SelectExprs[0].(*sqlparser.StarExpr); star {
			return normalizedSourceColumns
		}
	}
	columns := make([]*metadata.ColumnMeta, len(stmt.SelectExprs))
	for index, expression := range stmt.SelectExprs {
		aliased, ok := expression.(*sqlparser.AliasedExpr)
		if !ok {
			continue
		}
		column, ok := aliased.Expr.(*sqlparser.ColName)
		if ok {
			columns[index] = sourceByName[strings.ToLower(column.Name.String())]
		}
	}
	return columns
}

func (e *XMySQLExecutor) validateViewDefinitionSources(ctx *ExecutionContext, schemaName, viewName, definition string) error {
	validatedDefinition := definition
	if rewritten, rewriteErr := e.rewriteNestedCTESubqueries(definition); rewriteErr != nil {
		return fmt.Errorf("rewrite nested view CTE failed: %w", rewriteErr)
	} else if strings.TrimSpace(rewritten) != "" {
		validatedDefinition = rewritten
	}
	statement, err := sqlparser.Parse(validatedDefinition)
	if err != nil {
		return fmt.Errorf("parse view definition failed: %w", err)
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(validatedDefinition)), "with") {
		if err := validateCTEQuerySyntax(validatedDefinition); err != nil {
			return fmt.Errorf("invalid view CTE definition: %w", err)
		}
	}
	return e.validateViewStatementSources(ctx, schemaName, viewName, statement, nil)
}

func (e *XMySQLExecutor) validateViewStatementSources(ctx *ExecutionContext, schemaName, viewName string, statement sqlparser.Statement, cteNames map[string]struct{}) error {
	switch stmt := statement.(type) {
	case *sqlparser.Select:
		if err := e.checkSelectColumnPrivilegesForView(ctx, stmt, schemaName); err != nil {
			return err
		}
		for _, expression := range stmt.From {
			if err := e.validateViewTableExpr(ctx, schemaName, viewName, expression, cteNames); err != nil {
				return err
			}
		}
		return nil
	case *sqlparser.With:
		localCTEs := make(map[string]struct{}, len(cteNames)+len(stmt.CTEs))
		for name := range cteNames {
			localCTEs[name] = struct{}{}
		}
		for _, cte := range stmt.CTEs {
			if cte == nil || cte.Query == nil {
				return fmt.Errorf("view '%s.%s' contains an empty CTE definition", schemaName, viewName)
			}
			localCTEs[strings.ToLower(cte.Name.String())] = struct{}{}
		}
		for _, cte := range stmt.CTEs {
			if err := e.validateViewStatementSources(ctx, schemaName, viewName, cte.Query, localCTEs); err != nil {
				return err
			}
		}
		return e.validateViewStatementSources(ctx, schemaName, viewName, stmt.Body, localCTEs)
	default:
		return fmt.Errorf("view '%s.%s' definition is not a SELECT", schemaName, viewName)
	}
}

func (e *XMySQLExecutor) validateViewTableExpr(ctx *ExecutionContext, schemaName, viewName string, expression sqlparser.TableExpr, cteNames map[string]struct{}) error {
	switch table := expression.(type) {
	case *sqlparser.AliasedTableExpr:
		switch source := table.Expr.(type) {
		case sqlparser.TableName:
			sourceSchema := source.Qualifier.String()
			if sourceSchema == "" {
				sourceSchema = schemaName
			}
			sourceName := source.Name.String()
			if source.Qualifier.String() == "" {
				if _, isCTE := cteNames[strings.ToLower(sourceName)]; isCTE {
					return nil
				}
			}
			if strings.EqualFold(sourceSchema, schemaName) && strings.EqualFold(sourceName, viewName) {
				return fmt.Errorf("view '%s.%s' cannot reference itself", schemaName, viewName)
			}
			if strings.EqualFold(sourceName, "dual") {
				return nil
			}
			exists, err := e.checkTableOrViewExists(sourceSchema, sourceName)
			if err != nil {
				return err
			}
			if !exists {
				return fmt.Errorf("table or view '%s.%s' does not exist", sourceSchema, sourceName)
			}
			if ctx != nil {
				if err := e.checkTablePrivilege(ctx, sourceSchema, sourceName, "SELECT"); err != nil && !e.hasColumnSelectGrantForTable(ctx, sourceSchema, sourceName) {
					return err
				}
			}
		case *sqlparser.Subquery:
			nestedSelect, ok := source.Select.(*sqlparser.Select)
			if !ok || nestedSelect == nil {
				return fmt.Errorf("view '%s.%s' contains an empty derived source", schemaName, viewName)
			}
			if err := e.validateViewStatementSources(ctx, schemaName, viewName, nestedSelect, cteNames); err != nil {
				return err
			}
		}
	case *sqlparser.JoinTableExpr:
		if err := e.validateViewTableExpr(ctx, schemaName, viewName, table.LeftExpr, cteNames); err != nil {
			return err
		}
		return e.validateViewTableExpr(ctx, schemaName, viewName, table.RightExpr, cteNames)
	case *sqlparser.ParenTableExpr:
		for _, nested := range table.Exprs {
			if err := e.validateViewTableExpr(ctx, schemaName, viewName, nested, cteNames); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *XMySQLExecutor) readFrmMetadataColumns(path string) []frmMetadataColumn {
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return nil
	}
	var tableInfo struct {
		Columns []map[string]interface{} `json:"columns"`
	}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return nil
	}
	columns := make([]frmMetadataColumn, 0, len(tableInfo.Columns))
	for _, column := range tableInfo.Columns {
		name, _ := column["name"].(string)
		if name == "" {
			continue
		}
		typeName, _ := column["type"].(string)
		if typeName == "" {
			typeName = "varchar"
		}
		length := 0
		switch value := column["length"].(type) {
		case float64:
			length = int(value)
		case int:
			length = value
		}
		scale := 0
		switch value := column["scale"].(type) {
		case float64:
			scale = int(value)
		case int:
			scale = value
		}
		nullable := true
		if value, ok := column["nullable"].(bool); ok {
			nullable = value
		}
		columns = append(columns, frmMetadataColumn{
			name:                name,
			typeName:            typeName,
			length:              length,
			scale:               scale,
			unsigned:            persistedBool(column["unsigned"]),
			charset:             persistedString(column["charset"]),
			collation:           persistedString(column["collate"]),
			nullable:            nullable,
			comment:             persistedString(column["comment"]),
			autoIncrement:       persistedBool(column["auto_increment"]),
			defaultValue:        informationSchemaPersistedDefault(column["default"]),
			generatedExpression: informationSchemaPersistedNullableString(column["generated_expression"]),
			isPrimary:           persistedBool(column["primary"]),
			isUnique:            persistedBool(column["unique"]),
			instantAdded:        persistedBool(column["instant_added"]),
		})
	}
	return columns
}

func (e *XMySQLExecutor) readFrmMetadataIndexes(path string) []frmMetadataIndex {
	raw, err := e.metadataRepo().ReadFile(path)
	if err != nil {
		return nil
	}
	var tableInfo struct {
		Indexes []map[string]interface{} `json:"indexes"`
	}
	if err := json.Unmarshal(raw, &tableInfo); err != nil {
		return nil
	}
	indexes := make([]frmMetadataIndex, 0, len(tableInfo.Indexes))
	for _, index := range tableInfo.Indexes {
		if index == nil {
			continue
		}
		name := strings.TrimSpace(fmt.Sprint(index["name"]))
		if name == "" || name == "<nil>" {
			continue
		}
		columns := make([]string, 0)
		if rawColumns, ok := index["columns"].([]interface{}); ok {
			for _, rawColumn := range rawColumns {
				column := strings.Trim(strings.TrimSpace(fmt.Sprint(rawColumn)), "`")
				if column != "" && column != "<nil>" {
					columns = append(columns, column)
				}
			}
		}
		indexes = append(indexes, frmMetadataIndex{
			name: name, unique: persistedBool(index["unique"]),
			primary: persistedBool(index["primary"]), columns: columns,
		})
	}
	return indexes
}

func informationSchemaPersistedDefault(value interface{}) interface{} {
	if value == nil {
		return nil
	}
	if text, ok := value.(string); ok && strings.EqualFold(strings.TrimSpace(text), "null") {
		return nil
	}
	return value
}

func informationSchemaPersistedNullableString(value interface{}) interface{} {
	text := strings.TrimSpace(fmt.Sprint(value))
	if value == nil || text == "" || text == "<nil>" {
		return nil
	}
	return text
}

func informationSchemaCharacterLength(column frmMetadataColumn) interface{} {
	if column.characterMaximumLengthSet {
		return int64(column.characterMaximumLength)
	}
	if informationSchemaColumnCharacterSet(column) == nil || column.length <= 0 {
		return nil
	}
	return int64(column.length)
}

func informationSchemaCharacterOctetLength(column frmMetadataColumn) interface{} {
	if column.characterOctetLengthSet {
		return int64(column.characterOctetLength)
	}
	length := informationSchemaCharacterLength(column)
	if length == nil {
		return nil
	}
	bytesPerCharacter := informationSchemaCharacterSetMaxBytes(fmt.Sprint(informationSchemaColumnCharacterSet(column)))
	return length.(int64) * bytesPerCharacter
}

func informationSchemaCharacterSetMaxBytes(charset string) int64 {
	switch strings.ToLower(strings.TrimSpace(charset)) {
	case "utf8mb4", "utf16", "utf16le", "utf32":
		return 4
	case "utf8", "utf8mb3":
		return 3
	case "ucs2", "gbk", "big5", "sjis", "cp932", "euckr":
		return 2
	default:
		return 1
	}
}

func informationSchemaNumericPrecision(column frmMetadataColumn) interface{} {
	if column.numericPrecisionSet {
		return column.numericPrecision
	}
	base := strings.ToUpper(strings.TrimSpace(strings.SplitN(column.typeName, "(", 2)[0]))
	if column.length > 0 {
		switch base {
		case "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE", "REAL":
			return int64(column.length)
		}
	}
	if base == "DECIMAL" || base == "NUMERIC" {
		// MySQL's omitted DECIMAL precision defaults to DECIMAL(10,0).
		return int64(10)
	}
	defaults := map[string]int64{
		"TINYINT": 3, "SMALLINT": 5, "MEDIUMINT": 7, "INT": 10, "INTEGER": 10,
		"BIGINT": 19,
	}
	if precision, ok := defaults[base]; ok {
		if column.unsigned {
			switch base {
			case "TINYINT":
				return int64(4)
			case "MEDIUMINT":
				return int64(8)
			case "BIGINT":
				return int64(20)
			}
		}
		return precision
	}
	if base == "BIT" && column.length > 0 {
		return int64(column.length)
	}
	return nil
}

func informationSchemaNumericScale(column frmMetadataColumn) interface{} {
	if column.numericScaleSet {
		return column.numericScale
	}
	base := strings.ToUpper(strings.TrimSpace(strings.SplitN(column.typeName, "(", 2)[0]))
	switch base {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "BIT":
		return int64(0)
	case "DECIMAL", "NUMERIC", "FLOAT", "DOUBLE", "REAL":
		return int64(column.scale)
	default:
		return nil
	}
}

func informationSchemaDateTimePrecision(column frmMetadataColumn) interface{} {
	if column.datetimePrecisionSet {
		return column.datetimePrecision
	}
	base := strings.ToUpper(strings.TrimSpace(strings.SplitN(column.typeName, "(", 2)[0]))
	switch base {
	case "TIME", "DATETIME", "TIMESTAMP":
		precision := column.scale
		if precision == 0 {
			precision = column.length
		}
		return int64(precision)
	default:
		return nil
	}
}

func informationSchemaColumnCharacterSet(column frmMetadataColumn) interface{} {
	if strings.TrimSpace(column.charset) != "" {
		return column.charset
	}
	return informationSchemaCharacterSet(column.typeName)
}

func informationSchemaColumnCollation(column frmMetadataColumn) interface{} {
	if strings.TrimSpace(column.collation) != "" {
		return column.collation
	}
	if informationSchemaColumnCharacterSet(column) == nil {
		return nil
	}
	return informationSchemaCollationForCharacterSet(fmt.Sprint(informationSchemaColumnCharacterSet(column)))
}

func informationSchemaCharacterSet(typeName string) interface{} {
	base := strings.ToUpper(strings.TrimSpace(strings.SplitN(typeName, "(", 2)[0]))
	switch base {
	case "CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT":
		return "utf8mb4"
	default:
		return nil
	}
}

func informationSchemaCollation(typeName string) interface{} {
	charset := informationSchemaCharacterSet(typeName)
	if charset == nil {
		return nil
	}
	return informationSchemaCollationForCharacterSet(fmt.Sprint(charset))
}

func informationSchemaCollationForCharacterSet(charset string) interface{} {
	switch strings.ToLower(strings.TrimSpace(charset)) {
	case "latin1":
		return "latin1_swedish_ci"
	case "utf8", "utf8mb3":
		return "utf8mb3_general_ci"
	case "binary":
		return "binary"
	default:
		return "utf8mb4_general_ci"
	}
}

func persistedAutoIncrementValue(dataDir, schemaName, tableName string, columns []frmMetadataColumn) interface{} {
	for _, column := range columns {
		if !column.autoIncrement {
			continue
		}
		state, err := loadAutoIncrementState(dataDir)
		if err != nil {
			return nil
		}
		next := state[autoIncrementKey(schemaName, tableName, column.name)]
		if next == 0 {
			next = 1
		}
		return int64(next)
	}
	return nil
}

func persistedBool(value interface{}) bool {
	result, _ := value.(bool)
	return result
}

func informationSchemaMetadataFilters(query string) map[string]string {
	if parsed, err := sqlparser.ParseForExecution(query); err == nil {
		filters := make(map[string]string)
		_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
			comparison, ok := node.(*sqlparser.ComparisonExpr)
			if !ok || (comparison.Operator != sqlparser.EqualStr && !strings.EqualFold(comparison.Operator, sqlparser.LikeStr)) {
				return true, nil
			}
			column, ok := comparison.Left.(*sqlparser.ColName)
			if !ok {
				return true, nil
			}
			name := strings.ToLower(strings.TrimSpace(column.Name.String()))
			switch name {
			case "table_schema", "table_name", "schema_name", "column_name", "constraint_name", "constraint_type":
			default:
				return true, nil
			}
			value, ok := comparison.Right.(*sqlparser.SQLVal)
			if !ok || value.Type != sqlparser.StrVal {
				return true, nil
			}
			filters[name] = string(value.Val)
			return true, nil
		}, parsed.AST)
		return filters
	}
	return make(map[string]string)
}

const informationSchemaExplicitEmptyPattern = "\x00"

func informationSchemaMetadataQueryMatches(query, column, value, equalityPattern string) bool {
	if expr, err := metadataPredicateFromQuery(query); err == nil && expr != nil {
		if keep, handled, evalErr := evaluateMetadataPredicateForColumn(expr, column, value); handled && evalErr == nil {
			return keep
		}
	}
	if strings.TrimSpace(equalityPattern) == "" {
		return true
	}
	return metadataPatternMatches(value, equalityPattern)
}

// evaluateMetadataPredicateForColumn evaluates only the branches that depend
// on one metadata column. This keeps the per-column caller correct for a
// compound WHERE such as `table_schema IN (...) AND table_name LIKE ...`;
// unrelated branches are evaluated by their own column pass.
func evaluateMetadataPredicateForColumn(expr sqlparser.Expr, column, value string) (bool, bool, error) {
	switch node := expr.(type) {
	case *sqlparser.ParenExpr:
		return evaluateMetadataPredicateForColumn(node.Expr, column, value)
	case *sqlparser.AndExpr:
		left, leftHandled, err := evaluateMetadataPredicateForColumn(node.Left, column, value)
		if err != nil {
			return false, leftHandled, err
		}
		right, rightHandled, err := evaluateMetadataPredicateForColumn(node.Right, column, value)
		if err != nil {
			return false, rightHandled, err
		}
		if !leftHandled && !rightHandled {
			return true, false, nil
		}
		if leftHandled && rightHandled {
			return left && right, true, nil
		}
		if leftHandled {
			return left, true, nil
		}
		return right, true, nil
	case *sqlparser.OrExpr:
		// An OR branch that does not mention this column may independently
		// make the whole predicate true, so do not prune this row.
		left, leftHandled, err := evaluateMetadataPredicateForColumn(node.Left, column, value)
		if err != nil {
			return false, leftHandled, err
		}
		right, rightHandled, err := evaluateMetadataPredicateForColumn(node.Right, column, value)
		if err != nil {
			return false, rightHandled, err
		}
		if !leftHandled || !rightHandled {
			return true, false, nil
		}
		return left || right, true, nil
	case *sqlparser.NotExpr:
		if !metadataPredicateUsesOnlyColumn(node.Expr, column) {
			return true, false, nil
		}
		keep, err := evaluateMetadataPredicateCaseInsensitive(node, map[string]interface{}{column: value})
		return keep, true, err
	default:
		if !metadataPredicateUsesOnlyColumn(expr, column) {
			return true, false, nil
		}
		keep, err := evaluateMetadataPredicateCaseInsensitive(expr, map[string]interface{}{column: value})
		return keep, true, err
	}
}

func evaluateMetadataPredicateCaseInsensitive(expr sqlparser.Expr, values map[string]interface{}) (bool, error) {
	if expr == nil {
		return true, nil
	}
	// Metadata identifiers and their string predicates follow the default
	// case-insensitive catalog collation. Normalize only this local parsed AST
	// and value map; ordinary SQL expression evaluation remains unchanged.
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		if value, ok := node.(*sqlparser.SQLVal); ok && value.Type == sqlparser.StrVal {
			value.Val = []byte(strings.ToLower(string(value.Val)))
		}
		return true, nil
	}, expr)
	normalized := make(map[string]interface{}, len(values))
	for key, value := range values {
		if bytes, ok := value.([]byte); ok {
			value = string(bytes)
		}
		if text, ok := value.(string); ok {
			normalized[key] = strings.ToLower(text)
		} else {
			normalized[key] = value
		}
	}
	return evaluateMetadataPredicate(expr, normalized)
}

func metadataPredicateUsesOnlyColumn(expr sqlparser.Expr, column string) bool {
	if expr == nil {
		return false
	}
	usesColumn := false
	valid := true
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		col, ok := node.(*sqlparser.ColName)
		if !ok {
			return true, nil
		}
		if !strings.EqualFold(strings.TrimSpace(col.Name.String()), strings.TrimSpace(column)) {
			valid = false
			return false, nil
		}
		usesColumn = true
		return true, nil
	}, expr)
	return valid && usesColumn
}

func metadataPatternMatches(value, pattern string) bool {
	if pattern == informationSchemaExplicitEmptyPattern {
		return value == ""
	}
	if strings.TrimSpace(pattern) == "" {
		return true
	}
	return metadataPatternMatchesAllowEmpty(value, pattern)
}

func metadataPatternMatchesAllowEmpty(value, pattern string) bool {
	return sqlLikePatternMatchFold(value, pattern)
}

// sqlLikePatternMatchFold implements the SQL LIKE wildcard semantics needed
// by metadata providers without translating the pattern into a regular
// expression. Metadata filters use case-insensitive matching, as MySQL's
// default metadata collation does.
func sqlLikePatternMatchFold(value, pattern string) bool {
	value = strings.ToLower(value)
	pattern = strings.ToLower(pattern)
	valueRunes, patternRunes := []rune(value), []rune(pattern)
	previous := make([]bool, len(valueRunes)+1)
	previous[0] = true
	for index := 0; index < len(patternRunes); index++ {
		current := make([]bool, len(valueRunes)+1)
		if patternRunes[index] == '%' {
			current[0] = previous[0]
			for valueIndex := 1; valueIndex <= len(valueRunes); valueIndex++ {
				current[valueIndex] = current[valueIndex-1] || previous[valueIndex]
			}
		} else {
			for valueIndex := 1; valueIndex <= len(valueRunes); valueIndex++ {
				if patternRunes[index] == '_' || patternRunes[index] == valueRunes[valueIndex-1] {
					current[valueIndex] = previous[valueIndex-1]
				}
			}
		}
		previous = current
	}
	return previous[len(valueRunes)]
}

func (e *XMySQLExecutor) executeInformationSchemaParametersSelect(query string, session server.MySQLServerSession) (*SelectResult, error) {
	lowerQuery := strings.ToLower(query)
	jdbcProjection := strings.Contains(lowerQuery, "procedure_cat") || strings.Contains(lowerQuery, "column_type") || strings.Contains(lowerQuery, "type_name") || strings.Contains(lowerQuery, "is_nullable")
	columns := requestedInformationSchemaColumns(query, []string{
		"SPECIFIC_CATALOG", "SPECIFIC_SCHEMA", "SPECIFIC_NAME", "ORDINAL_POSITION", "PARAMETER_MODE", "PARAMETER_NAME",
		"DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "CHARACTER_OCTET_LENGTH", "NUMERIC_PRECISION", "NUMERIC_SCALE",
		"DATETIME_PRECISION", "CHARACTER_SET_NAME", "COLLATION_NAME", "DTD_IDENTIFIER", "ROUTINE_TYPE",
	})
	filters := informationSchemaASTEqualityFilters(query, map[string]bool{
		"specific_schema": true, "specific_name": true, "routine_schema": true,
		"routine_name": true, "specific_catalog": true,
	})
	parameterFilters := informationSchemaASTEqualityFilters(query, map[string]bool{
		"ordinal_position": true, "parameter_name": true, "parameter_mode": true,
	})
	parameterNullFilters := informationSchemaASTNullFilters(query, map[string]bool{
		"ordinal_position": true, "parameter_name": true, "parameter_mode": true,
	})
	rows := make([][]interface{}, 0)
	objects := append(e.scanStoredObjects("procedure"), e.scanStoredObjects("function")...)
	lockCtx := &ExecutionContext{Context: context.Background(), Session: session}
	releaseObjectLocks, lockErr := e.acquireStoredObjectReadLocks(lockCtx, session, objects, "")
	if lockErr != nil {
		return nil, lockErr
	}
	defer releaseObjectLocks()
	for _, object := range objects {
		visible, _ := e.storedRoutineMetadataVisibility(lockCtx, object)
		if !visible {
			continue
		}
		if pattern, ok := filters["specific_schema"]; ok && !metadataPatternMatchesAllowEmpty(object.Schema, pattern) {
			continue
		}
		if pattern, ok := filters["routine_schema"]; ok && !metadataPatternMatchesAllowEmpty(object.Schema, pattern) {
			continue
		}
		if pattern, ok := filters["specific_name"]; ok && !metadataPatternMatchesAllowEmpty(object.Name, pattern) {
			continue
		}
		if pattern, ok := filters["routine_name"]; ok && !metadataPatternMatchesAllowEmpty(object.Name, pattern) {
			continue
		}
		for index, parameter := range object.Parameters {
			mode, name, typeName := parseStoredRoutineParameterMetadata(parameter)
			if parameterNullFilter, ok := parameterNullFilters["ordinal_position"]; ok {
				if parameterNullFilter {
					continue
				}
			}
			if parameterNullFilter, ok := parameterNullFilters["parameter_name"]; ok {
				if parameterNullFilter {
					continue
				}
			}
			if parameterNullFilter, ok := parameterNullFilters["parameter_mode"]; ok {
				if parameterNullFilter {
					continue
				}
			}
			if pattern, ok := parameterFilters["ordinal_position"]; ok && !metadataPatternMatchesAllowEmpty(strconv.Itoa(index+1), pattern) {
				continue
			}
			if pattern, ok := parameterFilters["parameter_name"]; ok && !metadataPatternMatchesAllowEmpty(name, pattern) {
				continue
			}
			if pattern, ok := parameterFilters["parameter_mode"]; ok && !metadataPatternMatchesAllowEmpty(mode, pattern) {
				continue
			}
			if !informationSchemaParameterInFilterMatches(query, "ordinal_position", strconv.Itoa(index+1), false) ||
				!informationSchemaParameterInFilterMatches(query, "parameter_name", name, false) ||
				!informationSchemaParameterInFilterMatches(query, "parameter_mode", mode, false) {
				continue
			}
			typeMetadata := informationSchemaRoutineTypeMetadata(typeName)
			dataType := interface{}(strings.ToLower(strings.SplitN(typeName, "(", 2)[0]))
			if jdbcProjection {
				dataType = fmt.Sprintf("%d", storedRoutineParameterDataType(typeName))
			}
			values := map[string]interface{}{
				"SPECIFIC_CATALOG": "def", "SPECIFIC_SCHEMA": object.Schema, "SPECIFIC_NAME": object.Name,
				"ORDINAL_POSITION": int64(index + 1), "PARAMETER_MODE": mode, "PARAMETER_NAME": name,
				"DATA_TYPE": dataType, "CHARACTER_MAXIMUM_LENGTH": informationSchemaCharacterLength(typeMetadata),
				"CHARACTER_OCTET_LENGTH": informationSchemaCharacterOctetLength(typeMetadata), "NUMERIC_PRECISION": informationSchemaNumericPrecision(typeMetadata), "NUMERIC_SCALE": informationSchemaNumericScale(typeMetadata),
				"DATETIME_PRECISION": informationSchemaDateTimePrecision(typeMetadata), "CHARACTER_SET_NAME": informationSchemaColumnCharacterSet(typeMetadata), "COLLATION_NAME": informationSchemaColumnCollation(typeMetadata),
				"DTD_IDENTIFIER": typeName, "ROUTINE_TYPE": strings.ToUpper(object.ObjectType),
				"PROCEDURE_CAT": nil, "PROCEDURE_SCHEM": object.Schema, "PROCEDURE_NAME": object.Name,
				"COLUMN_NAME": name, "COLUMN_TYPE": fmt.Sprintf("%d", storedRoutineParameterColumnType(mode)),
				"TYPE_NAME": typeName,
				"PRECISION": nil, "LENGTH": nil, "SCALE": nil, "RADIX": int64(10),
				"NULLABLE": int64(1), "REMARKS": "", "COLUMN_DEF": nil,
				"SQL_DATA_TYPE": nil, "SQL_DATETIME_SUB": nil, "CHAR_OCTET_LENGTH": nil,
				"IS_NULLABLE": "YES",
			}
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
		if strings.EqualFold(object.ObjectType, "function") {
			if parameterNullFilter, ok := parameterNullFilters["ordinal_position"]; ok && parameterNullFilter {
				continue
			}
			if parameterNullFilter, ok := parameterNullFilters["parameter_name"]; ok && !parameterNullFilter {
				continue
			}
			if parameterNullFilter, ok := parameterNullFilters["parameter_mode"]; ok && !parameterNullFilter {
				continue
			}
			if pattern, ok := parameterFilters["ordinal_position"]; ok && !metadataPatternMatchesAllowEmpty("0", pattern) {
				continue
			}
			if _, ok := parameterFilters["parameter_name"]; ok {
				continue
			}
			if _, ok := parameterFilters["parameter_mode"]; ok {
				continue
			}
			if !informationSchemaParameterInFilterMatches(query, "ordinal_position", "0", false) ||
				!informationSchemaParameterInFilterMatches(query, "parameter_name", nil, true) ||
				!informationSchemaParameterInFilterMatches(query, "parameter_mode", nil, true) {
				continue
			}
			typeMetadata := informationSchemaRoutineTypeMetadata(object.ReturnType)
			dataType := interface{}(strings.ToLower(strings.SplitN(object.ReturnType, "(", 2)[0]))
			if jdbcProjection {
				dataType = fmt.Sprintf("%d", storedRoutineParameterDataType(object.ReturnType))
			}
			values := map[string]interface{}{
				"SPECIFIC_CATALOG": "def", "SPECIFIC_SCHEMA": object.Schema, "SPECIFIC_NAME": object.Name,
				// INFORMATION_SCHEMA.PARAMETERS uses a native NULL name for a
				// function return row. The JDBC projection below still exposes
				// RETURN_VALUE through COLUMN_NAME for compatibility with
				// DatabaseMetaData.getProcedureColumns().
				"ORDINAL_POSITION": int64(0), "PARAMETER_MODE": nil, "PARAMETER_NAME": nil,
				"DATA_TYPE": dataType, "CHARACTER_MAXIMUM_LENGTH": informationSchemaCharacterLength(typeMetadata),
				"CHARACTER_OCTET_LENGTH": informationSchemaCharacterOctetLength(typeMetadata), "NUMERIC_PRECISION": informationSchemaNumericPrecision(typeMetadata), "NUMERIC_SCALE": informationSchemaNumericScale(typeMetadata),
				"DATETIME_PRECISION": informationSchemaDateTimePrecision(typeMetadata), "CHARACTER_SET_NAME": informationSchemaColumnCharacterSet(typeMetadata), "COLLATION_NAME": informationSchemaColumnCollation(typeMetadata),
				"DTD_IDENTIFIER": object.ReturnType, "ROUTINE_TYPE": "FUNCTION",
				"PROCEDURE_CAT": nil, "PROCEDURE_SCHEM": object.Schema, "PROCEDURE_NAME": object.Name,
				"COLUMN_NAME": "RETURN_VALUE", "COLUMN_TYPE": "5",
				"TYPE_NAME": strings.ToUpper(object.ReturnType),
				"PRECISION": nil, "LENGTH": nil, "SCALE": nil, "RADIX": int64(10),
				"NULLABLE": int64(1), "REMARKS": "", "COLUMN_DEF": nil,
				"SQL_DATA_TYPE": nil, "SQL_DATETIME_SUB": nil, "CHAR_OCTET_LENGTH": nil,
				"IS_NULLABLE": "YES",
			}
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	return newInformationSchemaSelectResult("information_schema_parameters", columns, rows), nil
}

func metadataFilterMatches(value string, patterns ...string) bool {
	for _, pattern := range patterns {
		if strings.TrimSpace(pattern) != "" {
			return metadataPatternMatches(value, pattern)
		}
	}
	return true
}

func informationSchemaParameterInFilterMatches(query, field string, value interface{}, isNull bool) bool {
	expr, err := metadataPredicateFromQuery(query)
	if err != nil || expr == nil {
		return true
	}
	if isNull {
		keep, handled, evalErr := evaluateMetadataPredicateForColumnValue(expr, field, nil)
		return !handled || evalErr != nil || keep
	}
	keep, handled, evalErr := evaluateMetadataPredicateForColumnValue(expr, field, value)
	return !handled || evalErr != nil || keep
}

func evaluateMetadataPredicateForColumnValue(expr sqlparser.Expr, column string, value interface{}) (bool, bool, error) {
	switch node := expr.(type) {
	case *sqlparser.ParenExpr:
		return evaluateMetadataPredicateForColumnValue(node.Expr, column, value)
	case *sqlparser.AndExpr:
		left, leftHandled, err := evaluateMetadataPredicateForColumnValue(node.Left, column, value)
		if err != nil {
			return false, leftHandled, err
		}
		right, rightHandled, err := evaluateMetadataPredicateForColumnValue(node.Right, column, value)
		if err != nil {
			return false, rightHandled, err
		}
		if !leftHandled && !rightHandled {
			return true, false, nil
		}
		if leftHandled && rightHandled {
			return left && right, true, nil
		}
		if leftHandled {
			return left, true, nil
		}
		return right, true, nil
	case *sqlparser.OrExpr:
		left, leftHandled, err := evaluateMetadataPredicateForColumnValue(node.Left, column, value)
		if err != nil {
			return false, leftHandled, err
		}
		right, rightHandled, err := evaluateMetadataPredicateForColumnValue(node.Right, column, value)
		if err != nil {
			return false, rightHandled, err
		}
		if !leftHandled || !rightHandled {
			return true, false, nil
		}
		return left || right, true, nil
	default:
		if !metadataPredicateUsesOnlyColumn(expr, column) {
			return true, false, nil
		}
		keep, err := evaluateMetadataPredicateCaseInsensitive(expr, map[string]interface{}{column: value})
		return keep, true, err
	}
}

func informationSchemaASTEqualityFilters(query string, allowed map[string]bool) map[string]string {
	filters := make(map[string]string)
	expr, err := metadataPredicateFromQuery(query)
	if err != nil || expr == nil {
		return filters
	}
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		comparison, ok := node.(*sqlparser.ComparisonExpr)
		if !ok || (comparison.Operator != sqlparser.EqualStr && !strings.EqualFold(comparison.Operator, sqlparser.LikeStr)) {
			return true, nil
		}
		column, ok := comparison.Left.(*sqlparser.ColName)
		value, valueOK := comparison.Right.(*sqlparser.SQLVal)
		if !ok || !valueOK || value.Type != sqlparser.StrVal {
			return true, nil
		}
		name := strings.ToLower(column.Name.String())
		if allowed[name] {
			filters[name] = string(value.Val)
		}
		return true, nil
	}, expr)
	return filters
}

func informationSchemaASTNullFilters(query string, allowed map[string]bool) map[string]bool {
	filters := make(map[string]bool)
	expr, err := metadataPredicateFromQuery(query)
	if err != nil || expr == nil {
		return filters
	}
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		isExpr, ok := node.(*sqlparser.IsExpr)
		if !ok {
			return true, nil
		}
		column, ok := isExpr.Expr.(*sqlparser.ColName)
		if !ok || !allowed[strings.ToLower(column.Name.String())] {
			return true, nil
		}
		switch strings.ToLower(strings.TrimSpace(isExpr.Operator)) {
		case sqlparser.IsNullStr:
			filters[strings.ToLower(column.Name.String())] = true
		case sqlparser.IsNotNullStr:
			filters[strings.ToLower(column.Name.String())] = false
		}
		return true, nil
	}, expr)
	return filters
}

func parseStoredRoutineParameterMetadata(raw string) (mode, name, typeName string) {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return "IN", "", ""
	}
	mode = "IN"
	start := 0
	if strings.EqualFold(fields[0], "IN") || strings.EqualFold(fields[0], "OUT") || strings.EqualFold(fields[0], "INOUT") {
		mode = strings.ToUpper(fields[0])
		start = 1
	}
	if start < len(fields) {
		name = strings.Trim(fields[start], "` ")
	}
	if start+1 < len(fields) {
		typeName = strings.ToUpper(strings.TrimSpace(strings.Join(fields[start+1:], " ")))
		typeName = strings.ReplaceAll(typeName, " (", "(")
		typeName = strings.ReplaceAll(typeName, "( ", "(")
		typeName = strings.ReplaceAll(typeName, " ,", ",")
		typeName = strings.ReplaceAll(typeName, ", ", ",")
		typeName = strings.ReplaceAll(typeName, " )", ")")
	}
	return mode, name, typeName
}

func informationSchemaRoutineTypeMetadata(typeName string) frmMetadataColumn {
	upper := strings.ToUpper(strings.TrimSpace(typeName))
	base := strings.TrimSpace(strings.SplitN(upper, "(", 2)[0])
	fields := strings.Fields(base)
	if len(fields) > 0 {
		base = fields[0]
	}
	column := frmMetadataColumn{typeName: base, unsigned: strings.Contains(upper, " UNSIGNED")}
	if open := strings.Index(upper, "("); open >= 0 {
		if closeOffset := strings.Index(upper[open+1:], ")"); closeOffset >= 0 {
			parts := strings.Split(upper[open+1:open+1+closeOffset], ",")
			if len(parts) > 0 {
				column.length, _ = strconv.Atoi(strings.TrimSpace(parts[0]))
			}
			if len(parts) > 1 {
				column.scale, _ = strconv.Atoi(strings.TrimSpace(parts[1]))
			}
		}
	}
	if informationSchemaCharacterSet(base) != nil {
		column.charset = fmt.Sprint(informationSchemaCharacterSet(base))
		column.collation = fmt.Sprint(informationSchemaCollation(base))
	}
	return column
}

func storedRoutineParameterColumnType(mode string) int64 {
	switch strings.ToUpper(mode) {
	case "OUT":
		return 4
	case "INOUT":
		return 2
	default:
		return 1
	}
}

func storedRoutineParameterDataType(typeName string) int64 {
	base := strings.ToUpper(strings.TrimSpace(strings.SplitN(typeName, "(", 2)[0]))
	switch base {
	case "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER":
		return 4
	case "BIGINT":
		return -5
	case "DECIMAL", "NUMERIC":
		return 3
	case "FLOAT", "REAL":
		return 7
	case "DOUBLE":
		return 8
	case "DATE":
		return 91
	case "DATETIME", "TIMESTAMP":
		return 93
	case "TIME":
		return 92
	case "BINARY", "VARBINARY", "BLOB":
		return -3
	default:
		return 12
	}
}

func executeInformationSchemaCollationsSelect(query string) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{
		"COLLATION_NAME", "CHARACTER_SET_NAME", "ID", "IS_DEFAULT", "IS_COMPILED", "SORTLEN", "PAD_ATTRIBUTE",
	})
	rows := make([][]interface{}, 0, 4)
	expr, _ := metadataPredicateFromQuery(query)
	for _, collation := range common.InformationSchemaCollations() {
		isDefault := "NO"
		if collation.IsDefault {
			isDefault = "YES"
		}
		values := map[string]interface{}{
			"COLLATION_NAME": collation.Name, "CHARACTER_SET_NAME": collation.Charset, "ID": int64(collation.ID),
			"IS_DEFAULT": isDefault, "IS_COMPILED": "YES", "SORTLEN": collation.SortLen,
			"PAD_ATTRIBUTE": collation.PadAttribute,
		}
		if expr != nil {
			keep, err := evaluateMetadataPredicateCaseInsensitive(expr, values)
			if err != nil || !keep {
				continue
			}
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("information_schema_collations", columns, rows)
}

func executeInformationSchemaCharacterSetsSelect(query string) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"CHARACTER_SET_NAME", "DEFAULT_COLLATE_NAME", "DESCRIPTION", "MAXLEN"})
	rows := make([][]interface{}, 0, 3)
	expr, _ := metadataPredicateFromQuery(query)
	for _, charset := range common.InformationSchemaCharsets() {
		values := map[string]interface{}{
			"CHARACTER_SET_NAME": charset.Name, "DEFAULT_COLLATE_NAME": charset.MetadataCollationName(), "DESCRIPTION": charset.Description, "MAXLEN": fmt.Sprintf("%d", charset.MaxLen),
		}
		if expr != nil {
			keep, err := evaluateMetadataPredicateCaseInsensitive(expr, values)
			if err != nil || !keep {
				continue
			}
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("information_schema_character_sets", columns, rows)
}

func executeInformationSchemaEnginesSelect(query string) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"ENGINE", "SUPPORT", "COMMENT", "TRANSACTIONS", "XA", "SAVEPOINTS"})
	values := map[string]interface{}{
		"ENGINE": "InnoDB", "SUPPORT": "DEFAULT", "COMMENT": "Supports transactions, row-level locking, and foreign keys",
		"TRANSACTIONS": "YES", "XA": "YES", "SAVEPOINTS": "YES",
	}
	if expr, err := metadataPredicateFromQuery(query); err == nil && expr != nil {
		keep, evalErr := evaluateMetadataPredicateCaseInsensitive(expr, values)
		if evalErr != nil || !keep {
			return newInformationSchemaSelectResult("information_schema_engines", columns, nil)
		}
	}
	rows := [][]interface{}{projectInformationSchemaRow(columns, values)}
	return newInformationSchemaSelectResult("information_schema_engines", columns, rows)
}

func executeInformationSchemaPluginsSelect(query string) *SelectResult {
	defaults := []string{"PLUGIN_NAME", "PLUGIN_VERSION", "PLUGIN_STATUS", "PLUGIN_TYPE", "PLUGIN_TYPE_VERSION", "PLUGIN_LIBRARY", "PLUGIN_LIBRARY_VERSION", "PLUGIN_AUTHOR", "PLUGIN_DESCRIPTION", "PLUGIN_LICENSE", "LOAD_OPTION"}
	columns := requestedInformationSchemaColumns(query, defaults)
	plugins := []map[string]interface{}{
		{
			"PLUGIN_NAME": "InnoDB", "PLUGIN_VERSION": "1.0", "PLUGIN_STATUS": "ACTIVE", "PLUGIN_TYPE": "STORAGE ENGINE", "PLUGIN_TYPE_VERSION": "8.4",
			"PLUGIN_LIBRARY": nil, "PLUGIN_LIBRARY_VERSION": nil, "PLUGIN_AUTHOR": "Oracle Corporation", "PLUGIN_DESCRIPTION": "Supports transactions, row-level locking, and foreign keys", "PLUGIN_LICENSE": "GPL", "LOAD_OPTION": "DEFAULT", "PLUGIN_INITIALIZATION": nil, "PLUGIN_DEINITIALIZATION": nil, "PLUGIN_MATURITY": "GA",
		},
		{
			"PLUGIN_NAME": "mysql_native_password", "PLUGIN_VERSION": "1.1", "PLUGIN_STATUS": "ACTIVE", "PLUGIN_TYPE": "AUTHENTICATION", "PLUGIN_TYPE_VERSION": "8.4",
			"PLUGIN_LIBRARY": nil, "PLUGIN_LIBRARY_VERSION": nil, "PLUGIN_AUTHOR": "Oracle Corporation", "PLUGIN_DESCRIPTION": "Native MySQL authentication", "PLUGIN_LICENSE": "GPL", "LOAD_OPTION": "ON", "PLUGIN_INITIALIZATION": nil, "PLUGIN_DEINITIALIZATION": nil, "PLUGIN_MATURITY": "GA",
		},
		{
			"PLUGIN_NAME": "caching_sha2_password", "PLUGIN_VERSION": "1.0", "PLUGIN_STATUS": "ACTIVE", "PLUGIN_TYPE": "AUTHENTICATION", "PLUGIN_TYPE_VERSION": "8.4",
			"PLUGIN_LIBRARY": nil, "PLUGIN_LIBRARY_VERSION": nil, "PLUGIN_AUTHOR": "Oracle Corporation", "PLUGIN_DESCRIPTION": "Caching SHA-2 authentication", "PLUGIN_LICENSE": "GPL", "LOAD_OPTION": "ON", "PLUGIN_INITIALIZATION": nil, "PLUGIN_DEINITIALIZATION": nil, "PLUGIN_MATURITY": "GA",
		},
		{
			"PLUGIN_NAME": "sha256_password", "PLUGIN_VERSION": "1.1", "PLUGIN_STATUS": "ACTIVE", "PLUGIN_TYPE": "AUTHENTICATION", "PLUGIN_TYPE_VERSION": "8.4",
			"PLUGIN_LIBRARY": nil, "PLUGIN_LIBRARY_VERSION": nil, "PLUGIN_AUTHOR": "Oracle Corporation", "PLUGIN_DESCRIPTION": "SHA-256 authentication", "PLUGIN_LICENSE": "GPL", "LOAD_OPTION": "ON", "PLUGIN_INITIALIZATION": nil, "PLUGIN_DEINITIALIZATION": nil, "PLUGIN_MATURITY": "GA",
		},
	}
	rows := make([][]interface{}, 0, len(plugins))
	for _, plugin := range plugins {
		if !performanceSchemaLockValuesMatch(query, plugin) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, plugin))
	}
	return newInformationSchemaSelectResult("information_schema.plugins", columns, rows)
}

func jdbcRoutinesMetadataColumns(query string) []string {
	lower := strings.ToLower(query)
	if strings.Contains(lower, " as function_type") || strings.Contains(lower, "function_name") {
		return []string{"FUNCTION_CAT", "FUNCTION_SCHEM", "FUNCTION_NAME", "REMARKS", "FUNCTION_TYPE", "SPECIFIC_NAME"}
	}
	return []string{"PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME", "RESERVED_1", "RESERVED_2", "RESERVED_3", "REMARKS", "PROCEDURE_TYPE", "SPECIFIC_NAME"}
}

func jdbcParametersMetadataColumns() []string {
	return []string{
		"PROCEDURE_CAT",
		"PROCEDURE_SCHEM",
		"PROCEDURE_NAME",
		"COLUMN_NAME",
		"COLUMN_TYPE",
		"DATA_TYPE",
		"TYPE_NAME",
		"PRECISION",
		"LENGTH",
		"SCALE",
		"RADIX",
		"NULLABLE",
		"REMARKS",
		"COLUMN_DEF",
		"SQL_DATA_TYPE",
		"SQL_DATETIME_SUB",
		"CHAR_OCTET_LENGTH",
		"ORDINAL_POSITION",
		"IS_NULLABLE",
		"SPECIFIC_NAME",
	}
}

func jdbcStatisticsMetadataColumns(query string) []string {
	lower := strings.ToLower(query)
	if strings.Contains(lower, " as pk_name") {
		return []string{"TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "KEY_SEQ", "PK_NAME"}
	}
	return []string{
		"TABLE_CAT",
		"TABLE_SCHEM",
		"TABLE_NAME",
		"NON_UNIQUE",
		"INDEX_QUALIFIER",
		"INDEX_NAME",
		"TYPE",
		"ORDINAL_POSITION",
		"COLUMN_NAME",
		"ASC_OR_DESC",
		"CARDINALITY",
		"PAGES",
		"FILTER_CONDITION",
	}
}

func jdbcKeyColumnUsageMetadataColumns() []string {
	return []string{
		"PKTABLE_CAT",
		"PKTABLE_SCHEM",
		"PKTABLE_NAME",
		"PKCOLUMN_NAME",
		"FKTABLE_CAT",
		"FKTABLE_SCHEM",
		"FKTABLE_NAME",
		"FKCOLUMN_NAME",
		"KEY_SEQ",
		"UPDATE_RULE",
		"DELETE_RULE",
		"FK_NAME",
		"PK_NAME",
		"DEFERRABILITY",
	}
}

func jdbcTableConstraintsMetadataColumns() []string {
	return []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "TABLE_SCHEMA", "TABLE_NAME", "CONSTRAINT_TYPE"}
}

func jdbcReferentialConstraintsMetadataColumns() []string {
	return []string{"CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "TABLE_NAME", "REFERENCED_TABLE_NAME", "UPDATE_RULE", "DELETE_RULE"}
}

func jdbcColumnPrivilegesMetadataColumns() []string {
	return []string{"TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "GRANTOR", "GRANTEE", "PRIVILEGE", "IS_GRANTABLE"}
}

func jdbcTablePrivilegesMetadataColumns() []string {
	return []string{"TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "GRANTOR", "GRANTEE", "PRIVILEGE", "IS_GRANTABLE"}
}

func jdbcViewsMetadataColumns() []string {
	return []string{"TABLE_NAME", "VIEW_DEFINITION", "DEFINER"}
}

func jdbcPartitionsMetadataColumns() []string {
	return []string{
		"TABLE_NAME",
		"PARTITION_NAME",
		"SUBPARTITION_NAME",
		"PARTITION_ORDINAL_POSITION",
		"SUBPARTITION_ORDINAL_POSITION",
		"PARTITION_METHOD",
		"SUBPARTITION_METHOD",
		"PARTITION_EXPRESSION",
		"SUBPARTITION_EXPRESSION",
		"PARTITION_DESCRIPTION",
		"TABLE_ROWS",
		"AVG_ROW_LENGTH",
		"DATA_LENGTH",
		"MAX_DATA_LENGTH",
		"INDEX_LENGTH",
		"DATA_FREE",
		"CREATE_TIME",
		"UPDATE_TIME",
		"CHECK_TIME",
		"CHECKSUM",
		"PARTITION_COMMENT",
		"NODEGROUP",
		"TABLESPACE_NAME",
	}
}

func jdbcTriggersMetadataColumns() []string {
	return []string{"TRIGGER_NAME", "EVENT_MANIPULATION", "EVENT_OBJECT_TABLE", "ACTION_STATEMENT", "ACTION_TIMING", "DEFINER"}
}

func jdbcEventsMetadataColumns() []string {
	return []string{"EVENT_NAME", "EVENT_DEFINITION", "EVENT_TYPE", "EXECUTE_AT", "INTERVAL_VALUE", "INTERVAL_FIELD", "STATUS", "DEFINER"}
}

func jdbcCollationsMetadataColumns() []string {
	return []string{"COLLATION_NAME", "CHARACTER_SET_NAME", "IS_DEFAULT"}
}

func jdbcUserPrivilegesMetadataColumns() []string {
	return []string{"GRANTEE", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
}

func jdbcSchemaPrivilegesMetadataColumns() []string {
	return []string{"GRANTEE", "TABLE_SCHEMA", "PRIVILEGE_TYPE", "IS_GRANTABLE"}
}

func jdbcMySQLProcsPrivMetadataColumns() []string {
	return []string{"HOST", "USER", "ROUTINE_NAME", "PROC_PRIV", "IS_PROC"}
}

func newInformationSchemaSelectResult(name string, columns []string, rows [][]interface{}) *SelectResult {
	tableMeta := &metadata.TableMeta{Name: name, Columns: make([]*metadata.ColumnMeta, 0, len(columns))}
	columnTypes := make([]string, 0, len(columns))
	for columnIndex, column := range columns {
		columnType := informationSchemaColumnType(rows, columnIndex)
		tableMeta.Columns = append(tableMeta.Columns, &metadata.ColumnMeta{Name: column, Type: columnType})
		columnTypes = append(columnTypes, string(columnType))
	}
	records := make([]Record, 0, len(rows))
	for _, row := range rows {
		records = append(records, NewExecutorRecordFromInterface(row, tableMeta))
	}
	return &SelectResult{
		Records:     records,
		RowCount:    len(records),
		Columns:     columns,
		ColumnTypes: columnTypes,
		ResultType:  common.RESULT_TYPE_QUERY,
		Message:     fmt.Sprintf("SELECT query executed successfully, %d rows returned", len(records)),
	}
}

func informationSchemaColumnType(rows [][]interface{}, columnIndex int) metadata.DataType {
	for _, row := range rows {
		if columnIndex < 0 || columnIndex >= len(row) || row[columnIndex] == nil {
			continue
		}
		switch row[columnIndex].(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			return metadata.TypeBigInt
		case float32, float64:
			return metadata.TypeDouble
		case time.Time:
			return metadata.TypeDateTime
		case bool:
			return metadata.TypeTinyInt
		default:
			return metadata.TypeVarchar
		}
	}
	return metadata.TypeVarchar
}
