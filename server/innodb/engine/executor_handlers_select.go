package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	innodbcommon "github.com/zhukovaskychina/xmysql-server/server/innodb/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// executeSelectStatement 执行 SELECT 查询
func (e *XMySQLExecutor) executeSelectStatement(ctx *ExecutionContext, stmt *sqlparser.Select, databaseName string) (*SelectResult, error) {
	sessionValues := newSessionExpressionValues(nil)
	if ctx != nil {
		sessionValues = newSessionExpressionValues(ctx.Session)
		ensureTransactionSnapshot(ctx.Session)
		if sessionValues["database"] == nil && strings.TrimSpace(databaseName) != "" {
			sessionValues["database"] = databaseName
		}
	}
	if ctx != nil {
		if result, handled, err := e.executeInformationSchemaMetadataSelect(ctx.RawQuery, ctx.Session); handled {
			return normalizeInformationSchemaAggregate(ctx.RawQuery, result), err
		}
	}
	if stmt != nil && selectHasNoFrom(stmt) {
		result, err := executeConstantSelectStatement(stmt, sessionValues)
		if err == nil && ctx != nil {
			sessionValues["row_count"] = int64(-1)
			syncSessionExpressionValues(ctx.Session, sessionValues)
		}
		return result, err
	}
	if err := e.checkSelectColumnPrivileges(ctx, stmt, databaseName); err != nil {
		return nil, err
	}

	// 类型断言获取具体的管理器类型
	var optimizerManager *manager.OptimizerManager
	var bufferPoolManager *manager.OptimizedBufferPoolManager
	var btreeManager basic.BPlusTreeManager // 使用接口类型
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
		// 尝试断言为 basic.BPlusTreeManager 接口
		if btm, ok := e.btreeManager.(basic.BPlusTreeManager); ok {
			btreeManager = btm
		}
	}
	if e.tableManager != nil {
		if tm, ok := e.tableManager.(*manager.TableManager); ok {
			tableManager = tm
		}
	}

	// 创建SELECT执行器（传入 dataDir：表未在表管理器注册时从 .frm 加载表定义）
	dataDir := ""
	if e.conf != nil {
		dataDir = e.conf.DataDir
		if dataDir == "" && e.conf.InnodbDataDir != "" {
			dataDir = e.conf.InnodbDataDir
		}
		if dataDir == "" {
			dataDir = "data"
		}
	}
	selectExecutor := NewSelectExecutor(
		optimizerManager,
		bufferPoolManager,
		btreeManager,
		e.storageManager,
		tableManager,
		dataDir,
	)
	selectExecutor.pointPlans = &e.pointPlans
	selectExecutor.sessionValues = sessionValues
	selectExecutor.vectorIndexes = e.vectorIndexManager
	if ctx != nil && ctx.Session != nil {
		selectExecutor.sessionParam = ctx.Session.GetParamByName
	}
	if ctx != nil && ctx.SpatialCandidateKeys != nil {
		selectExecutor.candidateStorageKeys = cloneStringSet(ctx.SpatialCandidateKeys)
	}
	selectExecutor.setStoredFunctionAuthorizer(func(object persistedStoredObject) error {
		if object.Definer != "" {
			if err := e.validateStoredObjectAccount(object.Definer); err != nil {
				return err
			}
		}
		return e.checkStoredRoutineExecute(ctx, object.Schema, object.Name)
	})
	selectExecutor.joinSubqueryEvaluator = func(subquery *sqlparser.Subquery, row joinedMapRow) (interface{}, error) {
		return e.evaluateJoinScalarSubquery(ctx, subquery, row, databaseName)
	}
	selectExecutor.joinSetSubqueryEvaluator = func(subquery *sqlparser.Subquery, row joinedMapRow) ([]interface{}, error) {
		values, _, err := e.evaluateJoinSubqueryValues(ctx, subquery, row, databaseName)
		return values, err
	}

	// 执行SELECT查询
	selectContext := ctx.Context
	if selectContext == nil {
		selectContext = context.Background()
	}
	if ctx.Session != nil {
		selectContext = context.WithValue(selectContext, storageTransactionSessionContextKey, ctx.Session)
	}
	selectContext = context.WithValue(selectContext, storageTransactionDataDirContextKey, e.getDataDir())
	var lease scanLease
	selectContext, guardErr := e.guardSelect(selectContext, ctx.Session, stmt, databaseName, &lease)
	defer lease.release()
	selectExecutor.lockRow = lease.lockRow
	if guardErr != nil {
		return nil, guardErr
	}
	selectContext, releaseView := e.withSQLReadView(selectContext, ctx.Session)
	defer releaseView()
	result, err := selectExecutor.ExecuteSelect(selectContext, stmt, databaseName)
	if ctx != nil {
		ctx.recordIndexAccessPath(selectExecutor.lastAccessPath)
		ctx.recordRowsExamined(selectExecutor.rowsExamined)
		selectScan := selectExecutor.selectScan
		if selectScan == 0 && selectExecutor.lastAccessPath == "table_scan" {
			selectScan = 1
		}
		ctx.recordSelectScan(selectScan)
		ctx.recordNoIndexUsed(selectExecutor.lastAccessPath == "table_scan" || selectExecutor.lastAccessPath == "partitioned_table_scan")
		ctx.recordNoGoodIndexUsed(selectExecutor.usesNoGoodIndex())
		ctx.recordSortRows(selectExecutor.sortRows)
		if selectExecutor.usesSecondaryIndexRangeAccess() {
			ctx.recordSelectRange(1)
		}
		ctx.recordSelectFullJoin(selectExecutor.selectFullJoin)
		ctx.recordSelectFullRangeJoin(selectExecutor.selectFullRangeJoin)
		ctx.recordSelectRangeCheck(selectExecutor.selectRangeCheck)
		if selectExecutor.sortRows > 0 && (selectExecutor.lastAccessPath == "table_scan" || selectExecutor.lastAccessPath == "partitioned_table_scan") {
			ctx.recordSortScan(1)
		}
		if selectExecutor.sortRows > 0 && selectExecutor.usesSecondaryIndexRangeAccess() {
			ctx.recordSortRange(1)
		}
	}
	e.recordOptimizerTrace(ctx, selectExecutor)
	if err != nil {
		return nil, newExecutorErrorf("execute-select", ExecutionErrorCodeUnknown, databaseName, "", "", err, "execute SELECT failed")
	}
	e.recordInnoDBDMLReadMetric(selectExecutor.rowsExamined)
	if ctx != nil {
		if selectExecutor.vectorScanWarning {
			warnings := append(sessionWarnings(ctx), Warning{
				Level:   "Warning",
				Code:    mysqlGenericExecutionErrorCode,
				Message: "ER_VECTOR_INDEX_SCAN_INSUFFICIENT: vector index scan returned fewer rows than requested",
			})
			setSessionWarnings(ctx, warnings)
		}
		sessionValues["row_count"] = int64(-1)
		syncSessionExpressionValues(ctx.Session, sessionValues)
	}

	return result, nil
}

// evaluateJoinScalarSubquery binds qualified columns from the current joined
// row into a scalar subquery before executing it through the normal SELECT
// path. This keeps correlated JOIN ... ON predicates on the same storage,
// aggregate and NULL semantics as correlated projections and WHERE clauses.
func (e *XMySQLExecutor) evaluateJoinScalarSubquery(ctx *ExecutionContext, subquery *sqlparser.Subquery, row joinedMapRow, databaseName string) (interface{}, error) {
	values, query, err := e.evaluateJoinSubqueryValues(ctx, subquery, row, databaseName)
	if err != nil {
		return nil, err
	}
	if len(values) == 0 {
		if strings.Contains(strings.ToLower(query), "count(") {
			return int64(0), nil
		}
		return nil, nil
	}
	if len(values) > 1 {
		return nil, fmt.Errorf("subquery returns more than 1 row")
	}
	return values[0], nil
}

func (e *XMySQLExecutor) evaluateJoinSubqueryValues(ctx *ExecutionContext, subquery *sqlparser.Subquery, row joinedMapRow, databaseName string) ([]interface{}, string, error) {
	if subquery == nil || subquery.Select == nil {
		return nil, "", fmt.Errorf("JOIN subquery is empty")
	}
	query := bindJoinOuterReferences(sqlparser.String(subquery.Select), row)
	statement, err := sqlparser.Parse(query)
	if err != nil {
		return nil, query, fmt.Errorf("parse JOIN subquery: %w", err)
	}
	selectStmt, ok := statement.(*sqlparser.Select)
	if !ok {
		return nil, query, fmt.Errorf("JOIN subquery must be SELECT, got %T", statement)
	}
	childCtx := ctx
	if childCtx == nil {
		childCtx = &ExecutionContext{Context: context.Background(), DatabaseName: databaseName}
	}
	result, err := e.executeSelectStatement(&ExecutionContext{
		Context:      childCtx.Context,
		Session:      childCtx.Session,
		DatabaseName: databaseName,
		RawQuery:     query,
	}, selectStmt, databaseName)
	if err != nil {
		return nil, query, err
	}
	values := make([]interface{}, 0, len(result.Records))
	if result == nil {
		return values, query, nil
	}
	for _, record := range result.Records {
		cells := record.GetValues()
		if len(cells) == 0 {
			values = append(values, nil)
			continue
		}
		cell := cells[0]
		if cell == nil || cell.IsNull() {
			values = append(values, nil)
			continue
		}
		values = append(values, basicValueToInterface(cell))
	}
	return values, query, nil
}

func bindJoinOuterReferences(query string, row joinedMapRow) string {
	type reference struct {
		key       string
		qualifier string
		column    string
		value     interface{}
	}
	references := make([]reference, 0, len(row))
	seen := make(map[string]struct{}, len(row))
	for key, value := range row {
		parts := strings.SplitN(key, ".", 2)
		if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
			continue
		}
		normalized := strings.ToLower(strings.TrimSpace(parts[0]) + "." + strings.TrimSpace(parts[1]))
		if _, exists := seen[normalized]; exists {
			continue
		}
		seen[normalized] = struct{}{}
		references = append(references, reference{key: normalized, qualifier: strings.Trim(parts[0], "` "), column: strings.Trim(parts[1], "` "), value: value})
	}
	sort.SliceStable(references, func(left, right int) bool { return len(references[left].key) > len(references[right].key) })
	for _, reference := range references {
		query = replaceQualifiedName(query, reference.qualifier, reference.column, correlatedInterfaceSQLLiteral(reference.value))
	}
	return query
}

func selectHasNoFrom(stmt *sqlparser.Select) bool {
	if stmt == nil || len(stmt.From) == 0 {
		return true
	}
	for _, from := range stmt.From {
		fromText := strings.TrimSpace(strings.ToLower(sqlparser.String(from)))
		if fromText != "" && fromText != "dual" {
			return false
		}
	}
	return true
}

func executeConstantSelectStatement(stmt *sqlparser.Select, sessionValues ...map[string]interface{}) (*SelectResult, error) {
	if stmt == nil || len(stmt.SelectExprs) == 0 {
		return nil, fmt.Errorf("SELECT requires at least one expression")
	}
	values := make([]basic.Value, 0, len(stmt.SelectExprs))
	columns := make([]string, 0, len(stmt.SelectExprs))
	types := make([]string, 0, len(stmt.SelectExprs))
	meta := &metadata.TableMeta{Name: "constant", Columns: make([]*metadata.ColumnMeta, 0, len(stmt.SelectExprs))}
	for _, expression := range stmt.SelectExprs {
		aliased, ok := expression.(*sqlparser.AliasedExpr)
		if !ok {
			return nil, fmt.Errorf("unsupported constant SELECT expression %T", expression)
		}
		row := make(map[string]interface{})
		if len(sessionValues) > 0 && sessionValues[0] != nil {
			row[sessionExpressionValuesKey] = sessionValues[0]
		}
		value, err := evaluateExpressionWithRow(aliased.Expr, row)
		if err != nil {
			return nil, err
		}
		if value == nil {
			values = append(values, basic.NewNull())
			types = append(types, "varchar")
		} else {
			values = append(values, basic.NewStringValue(projectionValueString(value)))
			types = append(types, string(projectionValueType(value)))
		}
		name := sqlparser.String(aliased.Expr)
		if !aliased.As.IsEmpty() {
			name = aliased.As.String()
		}
		columns = append(columns, name)
		meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: name, Type: metadata.TypeVarchar})
	}
	return &SelectResult{
		Records:     []Record{NewExecutorRecord(values, meta)},
		RowCount:    1,
		Columns:     columns,
		ColumnTypes: types,
		ResultType:  common.RESULT_TYPE_QUERY,
	}, nil
}

func (e *XMySQLExecutor) executeUnionQuery(ctx *ExecutionContext, branches []string, unionAll []bool, databaseName string) (*SelectResult, error) {
	orderSpec, limit, offset, hasLimit := splitSetOperationTail(branches)
	var combined *SelectResult
	for branchIndex, branch := range branches {
		result, err := e.executeSetOperationBranch(ctx, branch, databaseName)
		if err != nil {
			return nil, err
		}
		if combined == nil {
			combined = &SelectResult{Columns: append([]string(nil), result.Columns...), ColumnTypes: append([]string(nil), result.ColumnTypes...), ResultType: common.RESULT_TYPE_QUERY}
		}
		if len(result.Columns) != len(combined.Columns) {
			return nil, fmt.Errorf("UNION branches have different column counts")
		}
		all := branchIndex > 0 && branchIndex-1 < len(unionAll) && unionAll[branchIndex-1]
		if !all {
			// UNION DISTINCT applies to the accumulated left side and the
			// current branch. Rebuilding the key set here also handles mixed
			// UNION ALL / UNION chains instead of treating the whole query as
			// one global UNION ALL.
			seen := make(map[string]struct{}, len(combined.Records))
			unique := make([]Record, 0, len(combined.Records)+len(result.Records))
			for _, record := range combined.Records {
				key := unionRecordKey(record)
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				unique = append(unique, record)
			}
			for _, record := range result.Records {
				key := unionRecordKey(record)
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				unique = append(unique, record)
			}
			combined.Records = unique
		} else {
			combined.Records = append(combined.Records, result.Records...)
		}
	}
	if combined == nil {
		return nil, fmt.Errorf("UNION requires at least one SELECT")
	}
	if err := sortSetOperationRecords(combined, orderSpec, "UNION"); err != nil {
		return nil, err
	}
	if hasLimit || offset > 0 {
		start := offset
		if start > len(combined.Records) {
			start = len(combined.Records)
		}
		end := len(combined.Records)
		if hasLimit && start+limit < end {
			end = start + limit
		}
		combined.Records = combined.Records[start:end]
	}
	combined.RowCount = len(combined.Records)
	combined.Message = fmt.Sprintf("UNION query executed successfully, %d rows returned", combined.RowCount)
	return combined, nil
}

func unionRecordKey(record Record) string {
	keyParts := make([]string, 0, len(record.GetValues()))
	for _, value := range record.GetValues() {
		keyParts = append(keyParts, fmt.Sprintf("%T:%v", value.Raw(), value.Raw()))
	}
	return strings.Join(keyParts, "|")
}

type intersectExceptOperator struct {
	kind string
	all  bool
}

// executeIntersectExceptQuery implements the common MySQL 8 set operations
// without materializing a second SQL AST. Values are compared using the same
// typed row identity as UNION DISTINCT; result order remains stable according
// to the left input branch.
func (e *XMySQLExecutor) executeIntersectExceptQuery(ctx *ExecutionContext, branches []string, operators []intersectExceptOperator, databaseName string) (*SelectResult, error) {
	if len(branches) == 0 || len(operators) != len(branches)-1 {
		return nil, fmt.Errorf("set operation requires at least two SELECT branches")
	}
	results := make([]*SelectResult, 0, len(branches))
	for _, branch := range branches {
		result, err := e.executeSetOperationBranch(ctx, branch, databaseName)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	combined := &SelectResult{
		Columns:     append([]string(nil), results[0].Columns...),
		ColumnTypes: append([]string(nil), results[0].ColumnTypes...),
		ResultType:  common.RESULT_TYPE_QUERY,
		Records:     append([]Record(nil), results[0].Records...),
	}
	for branchIndex, operator := range operators {
		right := results[branchIndex+1]
		if len(right.Columns) != len(combined.Columns) {
			return nil, fmt.Errorf("set operation branches have different column counts")
		}
		rightCounts := make(map[string]int, len(right.Records))
		for _, record := range right.Records {
			rightCounts[unionRecordKey(record)]++
		}
		leftCounts := make(map[string]int, len(combined.Records))
		for _, record := range combined.Records {
			leftCounts[unionRecordKey(record)]++
		}
		out := make([]Record, 0, len(combined.Records))
		seen := make(map[string]struct{}, len(leftCounts))
		for _, record := range combined.Records {
			key := unionRecordKey(record)
			if operator.kind == "INTERSECT" {
				if rightCounts[key] == 0 {
					continue
				}
				if operator.all {
					if leftCounts[key] <= 0 || rightCounts[key] <= 0 {
						continue
					}
					leftCounts[key]--
					rightCounts[key]--
					out = append(out, record)
					continue
				}
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				out = append(out, record)
				continue
			}
			if operator.kind == "EXCEPT" {
				if operator.all {
					if rightCounts[key] > 0 {
						rightCounts[key]--
						continue
					}
					out = append(out, record)
					continue
				}
				if rightCounts[key] > 0 {
					continue
				}
				if _, exists := seen[key]; exists {
					continue
				}
				seen[key] = struct{}{}
				out = append(out, record)
			}
		}
		combined.Records = out
	}
	combined.RowCount = len(combined.Records)
	combined.Message = fmt.Sprintf("set operation executed successfully, %d rows returned", combined.RowCount)
	return combined, nil
}

// executeMixedSetOperationQuery evaluates INTERSECT before UNION/EXCEPT, which
// matches MySQL's set-operator precedence for the common unparenthesized form.
func (e *XMySQLExecutor) executeMixedSetOperationQuery(ctx *ExecutionContext, branches []string, operators []intersectExceptOperator, databaseName string) (*SelectResult, error) {
	if len(branches) == 0 || len(operators) != len(branches)-1 {
		return nil, fmt.Errorf("set operation requires at least two SELECT branches")
	}
	orderSpec, limit, offset, hasLimit := splitSetOperationTail(branches)
	results := make([]*SelectResult, 0, len(branches))
	for _, branch := range branches {
		result, err := e.executeSetOperationBranch(ctx, branch, databaseName)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}

	type setSegment struct {
		result *SelectResult
		next   int
	}
	segments := make([]setSegment, 0, len(branches))
	for index := 0; index < len(results); {
		current := results[index]
		next := index
		for next < len(operators) && operators[next].kind == "INTERSECT" {
			var err error
			current, err = combineSetOperationResults(current, results[next+1], operators[next])
			if err != nil {
				return nil, err
			}
			next++
		}
		segments = append(segments, setSegment{result: current, next: next})
		index = next + 1
	}
	if len(segments) == 0 {
		return nil, fmt.Errorf("set operation has no result segments")
	}
	combined := segments[0].result
	for segmentIndex := 1; segmentIndex < len(segments); segmentIndex++ {
		opIndex := segments[segmentIndex-1].next
		if opIndex < 0 || opIndex >= len(operators) {
			return nil, fmt.Errorf("set operation operator index out of range")
		}
		nextCombined, err := combineSetOperationResults(combined, segments[segmentIndex].result, operators[opIndex])
		if err != nil {
			return nil, err
		}
		combined = nextCombined
	}
	if err := sortSetOperationRecords(combined, orderSpec, "set operation"); err != nil {
		return nil, err
	}
	if hasLimit || offset > 0 {
		start := offset
		if start > len(combined.Records) {
			start = len(combined.Records)
		}
		end := len(combined.Records)
		if hasLimit && start+limit < end {
			end = start + limit
		}
		combined.Records = combined.Records[start:end]
	}
	combined.RowCount = len(combined.Records)
	combined.Message = fmt.Sprintf("set operation executed successfully, %d rows returned", combined.RowCount)
	return combined, nil
}

func parseSetSelectBranch(branch string) (*sqlparser.Select, error) {
	text := strings.TrimSpace(branch)
	for hasBalancedOuterParentheses(text) {
		text = strings.TrimSpace(text[1 : len(text)-1])
	}
	stmt, err := sqlparser.Parse(text)
	if err != nil {
		return nil, err
	}
	if paren, ok := stmt.(*sqlparser.ParenSelect); ok {
		if selectStmt, ok := paren.Select.(*sqlparser.Select); ok {
			return selectStmt, nil
		}
	}
	if selectStmt, ok := stmt.(*sqlparser.Select); ok {
		return selectStmt, nil
	}
	return nil, fmt.Errorf("set operation branch is not SELECT: %T", stmt)
}

// executeSetOperationBranch materializes a parenthesized set expression when
// it appears as one branch of a larger set operation. The top-level dispatcher
// already handles ordinary branches; this helper keeps nested UNION,
// INTERSECT and EXCEPT branches on the same execution path.
func (e *XMySQLExecutor) executeSetOperationBranch(ctx *ExecutionContext, branch, databaseName string) (*SelectResult, error) {
	text := strings.TrimSpace(branch)
	for hasBalancedOuterParentheses(text) {
		text = strings.TrimSpace(text[1 : len(text)-1])
	}
	if nestedBranches, nestedOperators, ok := splitSetOperationQuery(text); ok {
		if hasNonUnionSetOperator(nestedOperators) {
			return e.executeMixedSetOperationQuery(ctx, nestedBranches, nestedOperators, databaseName)
		}
		unionAll := make([]bool, 0, len(nestedOperators))
		for _, operator := range nestedOperators {
			unionAll = append(unionAll, operator.all)
		}
		return e.executeUnionQuery(ctx, nestedBranches, unionAll, databaseName)
	}
	selectStmt, err := parseSetSelectBranch(text)
	if err != nil {
		return nil, err
	}
	return e.executeSelectStatement(ctx, selectStmt, databaseName)
}

func hasBalancedOuterParentheses(text string) bool {
	text = strings.TrimSpace(text)
	if len(text) < 2 || text[0] != '(' || text[len(text)-1] != ')' {
		return false
	}
	depth := 0
	var quote byte
	for index := 0; index < len(text); index++ {
		ch := text[index]
		if quote != 0 {
			if ch == quote && (index == 0 || text[index-1] != '\\') {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' || ch == '`' {
			quote = ch
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && index != len(text)-1 {
				return false
			}
		}
	}
	return depth == 0
}

func splitSetOperationTail(branches []string) (string, int, int, bool) {
	if len(branches) == 0 {
		return "", 0, 0, false
	}
	last := strings.TrimSpace(branches[len(branches)-1])
	orderSpec := ""
	tail := last
	if parts := splitTopLevelKeyword(last, "order by"); len(parts) == 2 {
		last = strings.TrimSpace(parts[0])
		tail = strings.TrimSpace(parts[1])
		orderSpec = tail
	}
	if limitParts := splitTopLevelKeyword(tail, "limit"); len(limitParts) == 2 {
		if orderSpec != "" {
			orderSpec = strings.TrimSpace(limitParts[0])
		} else {
			last = strings.TrimSpace(limitParts[0])
		}
		limit, offset, ok := parseSetLimitSpec(limitParts[1])
		branches[len(branches)-1] = last
		return orderSpec, limit, offset, ok
	}
	branches[len(branches)-1] = strings.TrimSpace(last)
	return orderSpec, 0, 0, false
}

func parseSetLimitSpec(spec string) (int, int, bool) {
	spec = strings.TrimSpace(spec)
	if values := strings.Split(spec, ","); len(values) == 2 {
		offset, err1 := strconv.Atoi(strings.TrimSpace(values[0]))
		limit, err2 := strconv.Atoi(strings.TrimSpace(values[1]))
		return limit, offset, err1 == nil && err2 == nil && offset >= 0 && limit >= 0
	}
	if parts := splitTopLevelKeyword(spec, "offset"); len(parts) == 2 {
		limit, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
		offset, err2 := strconv.Atoi(strings.TrimSpace(parts[1]))
		return limit, offset, err1 == nil && err2 == nil && offset >= 0 && limit >= 0
	}
	limit, err := strconv.Atoi(spec)
	return limit, 0, err == nil && limit >= 0
}

type setOrderTerm struct {
	expr   sqlparser.Expr
	column string
	desc   bool
}

func sortSetOperationRecords(result *SelectResult, orderSpec, label string) error {
	if strings.TrimSpace(orderSpec) == "" {
		return nil
	}
	terms := make([]setOrderTerm, 0, 2)
	for _, rawTerm := range splitTopLevelSetOrderTerms(orderSpec) {
		rawTerm = strings.TrimSpace(rawTerm)
		if rawTerm == "" {
			continue
		}
		stmt, err := sqlparser.Parse("select 1 order by " + rawTerm)
		if err != nil {
			return fmt.Errorf("invalid %s ORDER BY expression %q: %v", label, rawTerm, err)
		}
		selectStmt, ok := stmt.(*sqlparser.Select)
		if !ok || len(selectStmt.OrderBy) != 1 || selectStmt.OrderBy[0] == nil {
			return fmt.Errorf("invalid %s ORDER BY expression %q", label, rawTerm)
		}
		order := selectStmt.OrderBy[0]
		term := setOrderTerm{expr: order.Expr, column: strings.Trim(sqlparser.String(order.Expr), "` ")}
		term.desc = order.Direction == sqlparser.DescScr
		terms = append(terms, term)
	}
	if len(terms) == 0 {
		return nil
	}
	indexes := make([]int, len(terms))
	for termIndex, term := range terms {
		columnIndex := -1
		if ordinal, err := strconv.Atoi(term.column); err == nil && ordinal > 0 && ordinal <= len(result.Columns) {
			columnIndex = ordinal - 1
		} else if _, ok := term.expr.(*sqlparser.ColName); ok {
			for index, column := range result.Columns {
				if strings.EqualFold(strings.Trim(column, "`"), term.column) {
					columnIndex = index
					break
				}
			}
		}
		if columnIndex < 0 {
			if _, isColumn := term.expr.(*sqlparser.ColName); !isColumn {
				indexes[termIndex] = -1
				continue
			}
			return fmt.Errorf("unknown %s ORDER BY column '%s'", label, term.column)
		}
		indexes[termIndex] = columnIndex
	}
	type orderedSetRecord struct {
		record Record
		order  []interface{}
	}
	ordered := make([]orderedSetRecord, len(result.Records))
	for rowIndex, record := range result.Records {
		values := record.GetValues()
		row := make(map[string]interface{}, len(result.Columns)*2)
		for columnIndex, column := range result.Columns {
			if columnIndex >= len(values) {
				continue
			}
			value := setOrderValue(values[columnIndex].Raw())
			row[column] = value
			row[strings.ToLower(strings.Trim(column, "`"))] = value
		}
		ordered[rowIndex] = orderedSetRecord{record: record, order: make([]interface{}, len(terms))}
		for termIndex, term := range terms {
			if indexes[termIndex] >= 0 {
				if indexes[termIndex] >= len(values) {
					return fmt.Errorf("%s ORDER BY column %q is not present in result", label, term.column)
				}
				ordered[rowIndex].order[termIndex] = setOrderValue(values[indexes[termIndex]].Raw())
				continue
			}
			value, err := evaluateExpressionWithRow(term.expr, row)
			if err != nil {
				return fmt.Errorf("evaluate %s ORDER BY expression %q: %v", label, term.column, err)
			}
			ordered[rowIndex].order[termIndex] = setOrderValue(value)
		}
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		for termIndex := range terms {
			cmp := compareScalarValues(ordered[i].order[termIndex], ordered[j].order[termIndex])
			if cmp == 0 {
				continue
			}
			if terms[termIndex].desc {
				return cmp > 0
			}
			return cmp < 0
		}
		return false
	})
	for index, item := range ordered {
		result.Records[index] = item.record
	}
	return nil
}

func setOrderValue(value interface{}) interface{} {
	if bytes, ok := value.([]byte); ok {
		return string(bytes)
	}
	return value
}

func splitTopLevelSetOrderTerms(spec string) []string {
	terms := make([]string, 0, 2)
	start, depth := 0, 0
	var quote byte
	for index := 0; index < len(spec); index++ {
		ch := spec[index]
		if quote != 0 {
			if ch == quote && (index == 0 || spec[index-1] != '\\') {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' || ch == '`' {
			quote = ch
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				terms = append(terms, strings.TrimSpace(spec[start:index]))
				start = index + 1
			}
		}
	}
	terms = append(terms, strings.TrimSpace(spec[start:]))
	return terms
}

func combineSetOperationResults(left, right *SelectResult, operator intersectExceptOperator) (*SelectResult, error) {
	if left == nil || right == nil || len(left.Columns) != len(right.Columns) {
		return nil, fmt.Errorf("set operation branches have different column counts")
	}
	combined := &SelectResult{
		Columns:     append([]string(nil), left.Columns...),
		ColumnTypes: append([]string(nil), left.ColumnTypes...),
		ResultType:  common.RESULT_TYPE_QUERY,
		Records:     make([]Record, 0),
	}
	rightCounts := make(map[string]int, len(right.Records))
	for _, record := range right.Records {
		rightCounts[unionRecordKey(record)]++
	}
	seen := make(map[string]struct{}, len(left.Records))
	for _, record := range left.Records {
		key := unionRecordKey(record)
		switch operator.kind {
		case "UNION":
			if operator.all {
				combined.Records = append(combined.Records, record)
				continue
			}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			combined.Records = append(combined.Records, record)
		case "INTERSECT":
			if rightCounts[key] == 0 {
				continue
			}
			if operator.all {
				if rightCounts[key] <= 0 {
					continue
				}
				rightCounts[key]--
				combined.Records = append(combined.Records, record)
				continue
			}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			combined.Records = append(combined.Records, record)
		case "EXCEPT":
			if rightCounts[key] > 0 {
				if operator.all {
					rightCounts[key]--
				}
				continue
			}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			combined.Records = append(combined.Records, record)
		default:
			return nil, fmt.Errorf("unsupported set operator %s", operator.kind)
		}
	}
	if operator.kind == "UNION" && operator.all {
		combined.Records = append(combined.Records, right.Records...)
	} else if operator.kind == "UNION" {
		for _, record := range right.Records {
			key := unionRecordKey(record)
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			combined.Records = append(combined.Records, record)
		}
	}
	combined.RowCount = len(combined.Records)
	return combined, nil
}

func (e *XMySQLExecutor) rewriteSimpleInSubquery(ctx *ExecutionContext, query, databaseName string) (string, error) {
	call, found := findPredicateCall(query, false)
	normalizedOperator := strings.ToLower(strings.Join(strings.Fields(call.operator), " "))
	if !found || (normalizedOperator != "in" && normalizedOperator != "not in") {
		return "", nil
	}
	open := strings.Index(query[call.start:call.end], "(")
	if open < 0 {
		return "", nil
	}
	open += call.start
	close := matchingParenIndex(query, open)
	if close < 0 {
		return "", nil
	}
	innerText := strings.TrimSpace(query[open+1 : close])
	if !strings.HasPrefix(strings.ToLower(innerText), "select") || strings.ContainsAny(innerText, "()") {
		return "", nil
	}
	matchedText := query[call.start : close+1]
	notIn := normalizedOperator == "not in"
	matchStart := call.start
	if matchStart >= 0 && scalarSubqueryAppearsInJoinOn(query, matchStart) {
		// JOIN ... ON subqueries need the current candidate row. Leave both
		// correlated and uncorrelated IN subqueries for the JOIN evaluator,
		// which can preserve NULL-aware set semantics per candidate row.
		return "", nil
	}
	innerStmt, err := sqlparser.Parse(innerText)
	if err != nil {
		return "", err
	}
	innerSelect, ok := innerStmt.(*sqlparser.Select)
	if !ok {
		return "", fmt.Errorf("IN subquery must be SELECT")
	}
	innerResult, err := e.executeSelectStatement(ctx, innerSelect, databaseName)
	if err != nil {
		return "", err
	}
	if len(innerResult.Columns) != 1 {
		return "", fmt.Errorf("subquery returns more than one column")
	}
	literals := make([]string, 0, len(innerResult.Records))
	hasNull := false
	for _, record := range innerResult.Records {
		values := record.GetValues()
		if len(values) == 0 || values[0].IsNull() {
			hasNull = true
			continue
		}
		literals = append(literals, basicValueSQLLiteral(values[0]))
	}
	if notIn && hasNull {
		return strings.Replace(query, matchedText, "1 = 0", 1), nil
	}
	if len(literals) == 0 {
		literals = append(literals, "NULL")
	}
	operator := "IN"
	if notIn {
		operator = "NOT IN"
	}
	replacement := fmt.Sprintf("%s %s (%s)", call.left, operator, strings.Join(literals, ", "))
	return strings.Replace(query, matchedText, replacement, 1), nil
}

// rewriteSimpleQuantifiedSubqueries evaluates uncorrelated ANY/SOME/ALL
// predicates at the statement boundary. The legacy SQL AST path does not
// expose quantified subqueries as executable expressions, so this keeps the
// complete predicate semantics (including empty sets and NULL UNKNOWN) while
// leaving the normal row executor unchanged.
func (e *XMySQLExecutor) rewriteSimpleQuantifiedSubqueries(ctx *ExecutionContext, query, databaseName string) (string, error) {
	result := query
	searchFrom := 0
	for {
		call, found := findPredicateCall(result[searchFrom:], false)
		if !found {
			return resultIfChanged(query, result), nil
		}
		call.start += searchFrom
		call.end += searchFrom
		op, quantifier, quantified := splitQuantifiedOperator(call.operator)
		if !quantified {
			searchFrom = call.end
			continue
		}
		leftText := call.left
		start, end := call.start, call.end
		openRelative := strings.LastIndex(result[start:end], "(")
		if openRelative < 0 {
			return "", fmt.Errorf("quantified subquery has no opening parenthesis")
		}
		open := start + openRelative
		close := matchingParenIndex(result, open)
		if close < 0 {
			return "", fmt.Errorf("quantified subquery has unbalanced parentheses")
		}
		innerSQL := strings.TrimSpace(result[open+1 : close])
		if !strings.HasPrefix(strings.ToLower(innerSQL), "select") {
			return "", fmt.Errorf("quantified predicate requires a SELECT subquery")
		}
		innerStmt, err := sqlparser.Parse(innerSQL)
		if err != nil {
			return "", err
		}
		innerSelect, ok := innerStmt.(*sqlparser.Select)
		if !ok {
			return "", fmt.Errorf("quantified subquery must be SELECT")
		}
		innerResult, err := e.executeSelectStatement(ctx, innerSelect, databaseName)
		if err != nil {
			return "", err
		}
		if len(innerResult.Columns) != 1 {
			return "", fmt.Errorf("subquery returns more than one column")
		}
		operands := make([]string, 0, len(innerResult.Records))
		for _, record := range innerResult.Records {
			if len(record.GetValues()) == 0 || record.GetValues()[0].IsNull() {
				operands = append(operands, "NULL")
				continue
			}
			operands = append(operands, basicValueSQLLiteral(record.GetValues()[0]))
		}
		if len(operands) == 0 {
			if quantifier == "ALL" {
				result = result[:start] + "1 = 1" + result[close+1:]
			} else {
				result = result[:start] + "1 = 0" + result[close+1:]
			}
			searchFrom = 0
			continue
		}
		joiner := " OR "
		if quantifier == "ALL" {
			joiner = " AND "
		}
		predicates := make([]string, 0, len(operands))
		for _, operand := range operands {
			predicates = append(predicates, fmt.Sprintf("(%s %s %s)", leftText, op, operand))
		}
		replacement := strings.Join(predicates, joiner)
		result = result[:start] + replacement + result[close+1:]
		searchFrom = 0
	}
}

func splitQuantifiedOperator(operator string) (op, quantifier string, ok bool) {
	fields := strings.Fields(operator)
	if len(fields) < 2 {
		return "", "", false
	}
	quantifier = strings.ToUpper(fields[len(fields)-1])
	switch quantifier {
	case "ANY", "SOME", "ALL":
		return strings.Join(fields[:len(fields)-1], " "), quantifier, true
	default:
		return "", "", false
	}
}

func evaluateQuantifiedPredicate(left interface{}, operator, quantifier string, values []interface{}) (truth bool, unknown bool) {
	if quantifier == "ANY" || quantifier == "SOME" {
		if len(values) == 0 {
			return false, false
		}
		for _, right := range values {
			matched, indeterminate := evaluateScalarComparison(left, operator, right)
			if matched {
				return true, false
			}
			if indeterminate {
				unknown = true
			}
		}
		return false, unknown
	}
	if len(values) == 0 {
		return true, false
	}
	for _, right := range values {
		matched, indeterminate := evaluateScalarComparison(left, operator, right)
		if !matched && !indeterminate {
			return false, false
		}
		if indeterminate {
			unknown = true
		}
	}
	return !unknown, unknown
}

func evaluateScalarComparison(left interface{}, operator string, right interface{}) (bool, bool) {
	if operator == "<=>" {
		if left == nil || right == nil {
			return left == nil && right == nil, false
		}
		return compareScalarValues(left, right) == 0, false
	}
	if left == nil || right == nil {
		return false, true
	}
	comparison := compareScalarValues(left, right)
	switch operator {
	case "=":
		return comparison == 0, false
	case "!=", "<>":
		return comparison != 0, false
	case "<":
		return comparison < 0, false
	case "<=":
		return comparison <= 0, false
	case ">":
		return comparison > 0, false
	case ">=":
		return comparison >= 0, false
	default:
		return false, true
	}
}

// rewriteSimpleScalarSubqueries materializes uncorrelated scalar subqueries
// before the normal expression executor runs.  This covers the common MySQL
// forms `(SELECT value FROM ...)` and `column = (SELECT value FROM ...)`, while
// preserving SQL NULL for an empty result and rejecting multi-row scalars.
// Correlated subqueries are handled by executeCorrelatedSubqueryCompatibility
// and are deliberately left untouched here.
func (e *XMySQLExecutor) rewriteSimpleScalarSubqueries(ctx *ExecutionContext, query, databaseName string) (string, error) {
	result := query
	searchFrom := 0
	for {
		lower := strings.ToLower(result)
		openRelative := strings.Index(lower[searchFrom:], "(")
		if openRelative < 0 {
			return resultIfChanged(query, result), nil
		}
		open := searchFrom + openRelative
		probe := open + 1
		for probe < len(lower) && (lower[probe] == ' ' || lower[probe] == '\t' || lower[probe] == '\r' || lower[probe] == '\n') {
			probe++
		}
		if !strings.HasPrefix(lower[probe:], "select") || (probe+len("select") < len(lower) && isSQLIdentifierPart(lower[probe+len("select")])) {
			searchFrom = open + 1
			continue
		}
		close := matchingParenIndex(result, open)
		if close < 0 {
			return "", fmt.Errorf("scalar subquery has unbalanced parentheses")
		}
		if scalarSubqueryAppearsInJoinOn(result, open) {
			// JOIN ... ON scalar subqueries need the current candidate row as
			// correlation context; leave them for the JOIN predicate evaluator
			// instead of materializing them once before the join starts.
			searchFrom = close + 1
			continue
		}
		if scalarSubqueryAppearsAsDerivedTable(result, open) {
			// FROM/JOIN (SELECT ...) is a derived table, not a scalar
			// expression. It must remain in the AST so the derived-table
			// executor can materialize all projected columns.
			searchFrom = close + 1
			continue
		}
		innerSQL := strings.TrimSpace(result[probe:close])
		innerStmt, err := sqlparser.Parse(innerSQL)
		if err != nil {
			return "", err
		}
		innerSelect, ok := innerStmt.(*sqlparser.Select)
		if !ok {
			return "", fmt.Errorf("scalar subquery must be SELECT")
		}
		innerResult, err := e.executeSelectStatement(ctx, innerSelect, databaseName)
		if err != nil {
			return "", err
		}
		if len(innerResult.Columns) != 1 {
			return "", fmt.Errorf("scalar subquery returns %d columns", len(innerResult.Columns))
		}
		if len(innerResult.Records) > 1 {
			return "", fmt.Errorf("subquery returns more than 1 row")
		}
		replacement := "NULL"
		if len(innerResult.Records) == 1 && len(innerResult.Records[0].GetValues()) > 0 && !innerResult.Records[0].GetValues()[0].IsNull() {
			replacement = basicValueSQLLiteral(innerResult.Records[0].GetValues()[0])
		}
		result = result[:open] + replacement + result[close+1:]
		searchFrom = open + len(replacement)
	}
}

func scalarSubqueryAppearsInJoinOn(query string, open int) bool {
	if open <= 0 || open > len(query) {
		return false
	}
	prefix := strings.ToLower(query[:open])
	lastOn := strings.LastIndex(prefix, " on ")
	lastJoin := strings.LastIndex(prefix, " join ")
	if lastOn <= lastJoin {
		return false
	}
	// A JOIN's ON clause ends before the outer WHERE/GROUP/HAVING/ORDER/LIMIT
	// tail. Without this check an EXISTS in `WHERE` after a JOIN would be
	// mistaken for a JOIN predicate merely because the earlier FROM clause
	// contains `JOIN ... ON`.
	for _, clause := range []string{" where ", " group by ", " having ", " order by ", " limit "} {
		if strings.LastIndex(prefix, clause) > lastOn {
			return false
		}
	}
	return true
}

func scalarSubqueryAppearsAsDerivedTable(query string, open int) bool {
	if open <= 0 || open > len(query) {
		return false
	}
	prefix := strings.ToLower(strings.TrimSpace(query[:open]))
	for _, marker := range []string{"from", "join", "left join", "right join", "inner join", "cross join"} {
		if strings.HasSuffix(prefix, marker) {
			return true
		}
	}
	return false
}

func isInsertOrReplaceQuery(query string) bool {
	lower := strings.ToLower(strings.TrimSpace(query))
	return strings.HasPrefix(lower, "insert ") || strings.HasPrefix(lower, "replace ")
}

func resultIfChanged(original, result string) string {
	if original == result {
		return ""
	}
	return result
}

func isSQLIdentifierPart(ch byte) bool {
	return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' || ch == '$'
}

func (e *XMySQLExecutor) rewriteSessionUserVariables(query string, session server.MySQLServerSession) string {
	if session == nil || !strings.Contains(query, "@") {
		return query
	}
	var builder strings.Builder
	var quote byte
	for index := 0; index < len(query); {
		ch := query[index]
		if quote != 0 {
			builder.WriteByte(ch)
			if ch == quote && (index == 0 || query[index-1] != '\\') {
				quote = 0
			}
			index++
			continue
		}
		if ch == '\'' || ch == '"' || ch == '`' {
			quote = ch
			builder.WriteByte(ch)
			index++
			continue
		}
		if ch != '@' || index+1 >= len(query) {
			builder.WriteByte(ch)
			index++
			continue
		}
		if query[index+1] == '@' {
			// Preserve both bytes of a system-variable reference. Advancing by
			// one would process the second '@' as a user variable marker.
			builder.WriteString("@@")
			index += 2
			continue
		}
		end := index + 1
		for end < len(query) && isSQLIdentifierPart(query[end]) {
			end++
		}
		if end == index+1 {
			builder.WriteByte(ch)
			index++
			continue
		}
		name := query[index:end]
		value := session.GetParamByName(name)
		if value == nil {
			value = session.GetParamByName(name[1:])
		}
		if value == nil {
			if variables, ok := session.GetParamByName("user_variables").(map[string]interface{}); ok {
				value = variables[strings.ToLower(name[1:])]
			}
		}
		builder.WriteString(sessionUserVariableSQLLiteral(value))
		index = end
	}
	return builder.String()
}

func (e *XMySQLExecutor) executeUserVariableAssignment(ctx *ExecutionContext, query string, session server.MySQLServerSession) bool {
	parsed, parseErr := sqlparser.Parse(query)
	setStmt, ok := parsed.(*sqlparser.Set)
	if parseErr != nil || !ok || len(setStmt.Exprs) == 0 {
		return false
	}
	for _, expression := range setStmt.Exprs {
		if expression == nil || !strings.HasPrefix(strings.ToLower(expression.Name.Lowered()), "@") || strings.HasPrefix(strings.ToLower(expression.Name.Lowered()), "@@") {
			return false
		}
	}
	if session == nil {
		ctx.Results <- &Result{Err: fmt.Errorf("SET user variable requires a session"), ResultType: innodbcommon.RESULT_TYPE_ERROR}
		return true
	}
	for _, assignment := range setStmt.Exprs {
		value := interface{}(nil)
		sessionValues := newSessionExpressionValues(session)
		expression := rewriteQualifiedSystemVariables(e.rewriteSessionUserVariables(sqlparser.String(assignment.Expr), session))
		var err error
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(expression)), "@@") && !strings.ContainsAny(strings.TrimSpace(expression), " +-*()/") {
			name := strings.ToLower(strings.Trim(strings.TrimSpace(expression[2:]), "`"))
			var found bool
			value, found = sessionValues[name]
			if !found {
				err = fmt.Errorf("unknown system variable %s", name)
			}
		} else {
			statement, parseExpressionErr := sqlparser.Parse("select " + expression)
			err = parseExpressionErr
			if err == nil {
				if selectStmt, ok := statement.(*sqlparser.Select); ok && len(selectStmt.SelectExprs) == 1 {
					if aliased, ok := selectStmt.SelectExprs[0].(*sqlparser.AliasedExpr); ok {
						value, err = evaluateExpressionWithRow(aliased.Expr, sessionValues)
					}
				}
			}
		}
		if err != nil {
			ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR}
			return true
		}
		variableName := strings.ToLower(strings.TrimPrefix(assignment.Name.Lowered(), "@"))
		variables, _ := session.GetParamByName("user_variables").(map[string]interface{})
		if variables == nil {
			variables = make(map[string]interface{})
		}
		variables[variableName] = value
		session.SetParamByName("user_variables", variables)
		// Keep the legacy direct parameter aliases used by replication handshake
		// probes and EXECUTE ... USING, while tracking them so COM_RESET_CONNECTION
		// can remove the dynamic keys without enumerating the session map.
		directName := "@" + variableName
		session.SetParamByName(directName, value)
		session.SetParamByName(variableName, value)
		names, _ := session.GetParamByName("user_variable_parameter_names").([]string)
		seen := false
		for _, name := range names {
			if name == directName || name == variableName {
				seen = true
				break
			}
		}
		if !seen {
			names = append(names, directName, variableName)
			session.SetParamByName("user_variable_parameter_names", names)
		}
	}
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_SET, Message: "user variable set"}
	return true
}

func sessionUserVariableSQLLiteral(value interface{}) string {
	if value == nil {
		return "NULL"
	}
	switch typed := value.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return fmt.Sprint(typed)
	case []byte:
		return "'" + strings.ReplaceAll(string(typed), "'", "''") + "'"
	case string:
		trimmed := strings.TrimSpace(typed)
		if _, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
			return trimmed
		}
		if _, err := strconv.ParseFloat(trimmed, 64); err == nil {
			return trimmed
		}
		return "'" + strings.ReplaceAll(typed, "'", "''") + "'"
	default:
		return "'" + strings.ReplaceAll(fmt.Sprint(value), "'", "''") + "'"
	}
}

func basicValueSQLLiteral(value basic.Value) string {
	text := value.ToString()
	if _, err := strconv.ParseInt(text, 10, 64); err == nil {
		return text
	}
	if _, err := strconv.ParseFloat(text, 64); err == nil {
		return text
	}
	return "'" + strings.ReplaceAll(text, "'", "''") + "'"
}

func splitUnionQuery(query string) ([]string, []bool, bool) {
	lower := strings.ToLower(query)
	depth := 0
	quote := byte(0)
	start := 0
	branches := make([]string, 0, 2)
	unionAll := make([]bool, 0, 1)
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if quote != 0 {
			if ch == quote && (i == 0 || query[i-1] != '\\') {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' || ch == '`' {
			quote = ch
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth != 0 || !strings.HasPrefix(lower[i:], " union") {
			continue
		}
		end := i + len(" union")
		if end < len(lower) && lower[end] != ' ' && lower[end] != '\t' && lower[end] != '\r' && lower[end] != '\n' {
			continue
		}
		j := end
		for j < len(lower) && (lower[j] == ' ' || lower[j] == '\t' || lower[j] == '\r' || lower[j] == '\n') {
			j++
		}
		isAll := strings.HasPrefix(lower[j:], "all") && (j+3 == len(lower) || lower[j+3] == ' ' || lower[j+3] == '\t' || lower[j+3] == '\r' || lower[j+3] == '\n')
		if isAll {
			j += 3
		} else if strings.HasPrefix(lower[j:], "distinct") && (j+8 == len(lower) || !isSQLIdentifierPart(lower[j+8])) {
			// UNION DISTINCT is the explicit spelling of the default UNION
			// duplicate-elimination mode. Consume the modifier while retaining
			// the existing unionAll=false representation.
			j += 8
		}
		branches = append(branches, strings.TrimSpace(query[start:i]))
		start = j
		unionAll = append(unionAll, isAll)
		i = j - 1
	}
	if len(branches) == 0 {
		return nil, nil, false
	}
	branches = append(branches, strings.TrimSpace(query[start:]))
	return branches, unionAll, true
}

// splitIntersectExceptQuery finds top-level INTERSECT/EXCEPT operators. UNION
// is intentionally handled by splitUnionQuery so existing mixed UNION ALL /
// DISTINCT semantics remain unchanged until a precedence-aware set planner is
// introduced.
func splitIntersectExceptQuery(query string) ([]string, []intersectExceptOperator, bool) {
	lower := strings.ToLower(query)
	depth, start := 0, 0
	var quote byte
	branches := make([]string, 0, 2)
	operators := make([]intersectExceptOperator, 0, 1)
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if quote != 0 {
			if ch == quote && (i == 0 || query[i-1] != '\\') {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' || ch == '`' {
			quote = ch
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth != 0 || i == 0 || (query[i-1] != ' ' && query[i-1] != '\t' && query[i-1] != '\r' && query[i-1] != '\n') {
			continue
		}
		kind := ""
		for _, candidate := range []string{"intersect", "except"} {
			if strings.HasPrefix(lower[i:], candidate) {
				end := i + len(candidate)
				if end == len(lower) || lower[end] == ' ' || lower[end] == '\t' || lower[end] == '\r' || lower[end] == '\n' {
					kind = strings.ToUpper(candidate)
				}
			}
			if kind != "" {
				break
			}
		}
		if kind == "" {
			continue
		}
		j := i + len(strings.ToLower(kind))
		for j < len(lower) && (lower[j] == ' ' || lower[j] == '\t' || lower[j] == '\r' || lower[j] == '\n' || lower[j] == '(' || lower[j] == ')') {
			j++
		}
		all := false
		if strings.HasPrefix(lower[j:], "all") && (j+3 == len(lower) || !isSQLIdentifierPart(lower[j+3])) {
			all = true
			j += 3
		} else if strings.HasPrefix(lower[j:], "distinct") && (j+8 == len(lower) || !isSQLIdentifierPart(lower[j+8])) {
			j += 8
		}
		branches = append(branches, strings.TrimSpace(query[start:i]))
		operators = append(operators, intersectExceptOperator{kind: kind, all: all})
		start = j
		i = j - 1
	}
	if len(operators) == 0 {
		return nil, nil, false
	}
	branches = append(branches, strings.TrimSpace(query[start:]))
	return branches, operators, true
}

// splitSetOperationQuery recognizes top-level UNION, INTERSECT and EXCEPT.
// It is used only when a non-UNION operator is present; pure UNION keeps the
// established outer ORDER BY/LIMIT implementation above.
func splitSetOperationQuery(query string) ([]string, []intersectExceptOperator, bool) {
	lower := strings.ToLower(query)
	depth, start := 0, 0
	var quote byte
	branches := make([]string, 0, 2)
	operators := make([]intersectExceptOperator, 0, 1)
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if quote != 0 {
			if ch == quote && (i == 0 || query[i-1] != '\\') {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' || ch == '`' {
			quote = ch
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		}
		if depth != 0 || i == 0 || !isSQLWhitespace(query[i-1]) {
			continue
		}
		kind := ""
		for _, candidate := range []string{"union", "intersect", "except"} {
			if !strings.HasPrefix(lower[i:], candidate) {
				continue
			}
			end := i + len(candidate)
			if end == len(lower) || isSQLWhitespace(lower[end]) {
				kind = strings.ToUpper(candidate)
				break
			}
		}
		if kind == "" {
			continue
		}
		j := i + len(kind)
		for j < len(lower) && isSQLWhitespace(lower[j]) {
			j++
		}
		all := false
		if strings.HasPrefix(lower[j:], "all") && (j+3 == len(lower) || !isSQLIdentifierPart(lower[j+3])) {
			all = true
			j += 3
		} else if strings.HasPrefix(lower[j:], "distinct") && (j+8 == len(lower) || !isSQLIdentifierPart(lower[j+8])) {
			j += 8
		}
		branches = append(branches, strings.TrimSpace(query[start:i]))
		operators = append(operators, intersectExceptOperator{kind: kind, all: all})
		start = j
		i = j - 1
	}
	if len(operators) == 0 {
		return nil, nil, false
	}
	branches = append(branches, strings.TrimSpace(query[start:]))
	return branches, operators, true
}

func hasNonUnionSetOperator(operators []intersectExceptOperator) bool {
	for _, operator := range operators {
		if operator.kind != "UNION" {
			return true
		}
	}
	return false
}

func isSQLWhitespace(ch byte) bool {
	return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n'
}

func matchingParenIndex(input string, open int) int {
	if open < 0 || open >= len(input) || input[open] != '(' {
		return -1
	}
	depth := 0
	var quote byte
	for i := open; i < len(input); i++ {
		ch := input[i]
		if quote != 0 {
			if ch == quote && (i == 0 || input[i-1] != '\\') {
				quote = 0
			}
			continue
		}
		if ch == '\'' || ch == '"' || ch == '`' {
			quote = ch
			continue
		}
		switch ch {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// convertToSelectResult 将Record数组转换为SelectResult
func (e *XMySQLExecutor) convertToSelectResult(records []Record, schema *metadata.Table) (*SelectResult, error) {
	if schema == nil {
		return nil, fmt.Errorf("schema is nil")
	}

	// 构建列名和类型
	columnNames := make([]string, 0, len(schema.Columns))
	columnTypes := make([]string, 0, len(schema.Columns))
	for _, col := range schema.Columns {
		columnNames = append(columnNames, col.Name)
		columnTypes = append(columnTypes, strings.ToLower(string(col.DataType)))
	}

	// 转换记录为行数据
	rows := make([][]interface{}, 0, len(records))
	for _, record := range records {
		values := record.GetValues()
		row := make([]interface{}, len(values))
		for i, v := range values {
			row[i] = e.convertValueToInterface(v)
		}
		rows = append(rows, row)
	}

	return &SelectResult{
		Records:     records,
		RowCount:    len(rows),
		Columns:     columnNames,
		ColumnTypes: columnTypes,
	}, nil
}

// convertValueToInterface 将basic.Value转换为interface{}
func (e *XMySQLExecutor) convertValueToInterface(value basic.Value) interface{} {
	if value.IsNull() {
		return nil
	}

	// 使用Value interface的方法
	switch value.Type() {
	case basic.ValueTypeBigInt, basic.ValueTypeInt, basic.ValueTypeMediumInt, basic.ValueTypeSmallInt, basic.ValueTypeTinyInt:
		return value.Int()
	case basic.ValueTypeFloat, basic.ValueTypeDouble:
		return value.Float64()
	case basic.ValueTypeChar, basic.ValueTypeVarchar, basic.ValueTypeText, basic.ValueTypeMediumText, basic.ValueTypeLongText:
		return value.String()
	case basic.ValueTypeBinary, basic.ValueTypeVarBinary, basic.ValueTypeBlob, basic.ValueTypeMediumBlob, basic.ValueTypeLongBlob:
		return value.Bytes()
	case basic.ValueTypeDate, basic.ValueTypeTime, basic.ValueTypeDateTime, basic.ValueTypeTimestamp:
		return value.Time()
	default:
		return value.Raw()
	}
}

func (e *XMySQLExecutor) collectViewSourceTables(schemaName, viewName, definition string) ([]string, error) {
	seen := make(map[string]struct{})
	visitingViews := make(map[string]struct{})
	rootKey := strings.ToLower(strings.TrimSpace(schemaName)) + "." + strings.ToLower(strings.TrimSpace(viewName))
	if strings.Trim(rootKey, ".") != "" {
		visitingViews[rootKey] = struct{}{}
	}
	var collect func(string, string) error
	collect = func(currentSchema, currentDefinition string) error {
		for _, table := range viewSourceTableAccesses(currentDefinition, currentSchema) {
			if _, exists := seen[table]; exists {
				continue
			}
			seen[table] = struct{}{}
			parts := strings.SplitN(table, ".", 2)
			if len(parts) != 2 {
				continue
			}
			sourceSchema, sourceTable := parts[0], parts[1]
			viewKey := strings.ToLower(sourceSchema) + "." + strings.ToLower(sourceTable)
			if _, active := visitingViews[viewKey]; active {
				return fmt.Errorf("view dependency cycle detected involving '%s.%s'", sourceSchema, sourceTable)
			}
			raw, err := e.metadataRepo().ReadFile(filepath.Join(e.getDataDir(), sourceSchema, sourceTable+".view.json"))
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return fmt.Errorf("read source view '%s.%s' failed: %w", sourceSchema, sourceTable, err)
			}
			var info struct {
				Definition string `json:"definition"`
			}
			if err := json.Unmarshal(raw, &info); err != nil {
				return fmt.Errorf("parse source view '%s.%s' failed: %w", sourceSchema, sourceTable, err)
			}
			if strings.TrimSpace(info.Definition) == "" {
				continue
			}
			visitingViews[viewKey] = struct{}{}
			if err := collect(sourceSchema, info.Definition); err != nil {
				return err
			}
			delete(visitingViews, viewKey)
		}
		return nil
	}
	if err := collect(schemaName, definition); err != nil {
		return nil, err
	}
	result := make([]string, 0, len(seen))
	for table := range seen {
		result = append(result, table)
	}
	sort.Strings(result)
	return result, nil
}

func (e *XMySQLExecutor) applyViewExecutionSecurity(session server.MySQLServerSession, query, databaseName string) (server.MySQLServerSession, bool, error) {
	if session == nil {
		return session, false, nil
	}
	schemaName, viewName, astTarget := viewQueryTargetFromAST(query, databaseName)
	if !astTarget {
		return session, false, nil
	}
	path := filepath.Join(e.getDataDir(), schemaName, viewName+".view.json")
	raw, err := e.metadataRepo().ReadFile(path)
	if os.IsNotExist(err) {
		return session, false, nil
	}
	if err != nil {
		return session, false, err
	}
	var info struct {
		Definer     string `json:"definer"`
		SQLSecurity string `json:"sql_security"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		return session, false, err
	}
	if strings.EqualFold(strings.TrimSpace(info.SQLSecurity), "INVOKER") {
		return session, true, nil
	}
	definer := strings.TrimSpace(info.Definer)
	if definer == "" {
		definer = "root@localhost"
	} else if parsed, parseErr := sqlparser.ParseForExecution("SHOW CREATE USER " + definer); parseErr == nil {
		if account, ok := parsed.AST.(*sqlparser.AccountStatement); ok && len(account.Accounts) == 1 {
			definer = account.Accounts[0].User + "@" + account.Accounts[0].Host
		}
	}
	parts := strings.SplitN(definer, "@", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return session, false, fmt.Errorf("invalid view definer %q", definer)
	}
	return &definerExecutionSession{MySQLServerSession: session, user: parts[0], host: parts[1]}, true, nil
}

func (e *XMySQLExecutor) rewriteViewQuery(query, databaseName string) (string, error) {
	if preserved, changed, err := e.rewriteViewQueryPreservingCTE(query, databaseName); err != nil {
		return "", err
	} else if changed {
		return preserved, nil
	}
	if rewritten, changed, err := e.rewriteViewQueryFromAST(query, databaseName); err != nil {
		return "", err
	} else if changed {
		return rewritten, nil
	}
	return "", nil
}

// bindViewDefinitionTables makes the database binding captured by MySQL when
// a view is created explicit in the rewritten derived query. The normal
// executor receives the caller's current database, but unqualified names in a
// view definition resolve against the view's owning database. CTE names and
// already-qualified names must remain untouched.
func bindViewDefinitionTables(statement sqlparser.Statement, definition, databaseName string) string {
	databaseName = strings.TrimSpace(databaseName)
	if statement == nil || databaseName == "" {
		return definition
	}
	cteNames := make(map[string]struct{})
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		if cte, ok := node.(*sqlparser.CTEDefinition); ok && cte != nil {
			cteNames[strings.ToLower(strings.TrimSpace(cte.Name.String()))] = struct{}{}
		}
		return true, nil
	}, statement)
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		aliased, ok := node.(*sqlparser.AliasedTableExpr)
		if !ok || aliased == nil {
			return true, nil
		}
		table, ok := aliased.Expr.(sqlparser.TableName)
		if !ok || !table.Qualifier.IsEmpty() {
			return true, nil
		}
		name := strings.TrimSpace(table.Name.String())
		if name == "" || strings.EqualFold(name, "dual") {
			return true, nil
		}
		if _, isCTE := cteNames[strings.ToLower(name)]; isCTE {
			return true, nil
		}
		table.Qualifier = sqlparser.NewTableIdent(databaseName)
		aliased.Expr = table
		return true, nil
	}, statement)
	return sqlparser.String(statement)
}

// rewriteNestedCTESubqueries expands WITH queries that occur inside derived
// table parentheses before Vitess parses the surrounding view definition.
// The parser accepts a top-level WITH, but not every nested WITH shape used by
// MySQL clients. Reusing the existing simple CTE rewriter keeps the expanded
// query on the normal derived-table execution path.
func (e *XMySQLExecutor) rewriteNestedCTESubqueries(query string) (string, error) {
	rewritten := query
	for index := 0; index < len(rewritten); index++ {
		if rewritten[index] != '(' {
			continue
		}
		close := matchingParenIndex(rewritten, index)
		if close < 0 {
			continue
		}
		inner := strings.TrimSpace(rewritten[index+1 : close])
		if !strings.HasPrefix(strings.ToLower(inner), "with") {
			nestedRewritten, err := e.rewriteNestedCTESubqueries(inner)
			if err != nil {
				return "", err
			}
			if !strings.EqualFold(strings.TrimSpace(nestedRewritten), inner) {
				rewritten = rewritten[:index+1] + nestedRewritten + rewritten[close:]
				index += len(nestedRewritten)
				continue
			}
			index = close
			continue
		}
		innerRewritten, err := e.rewriteSimpleCTEQuery(inner)
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(innerRewritten) == "" || strings.EqualFold(strings.TrimSpace(innerRewritten), inner) {
			index = close
			continue
		}
		nestedRewritten, err := e.rewriteNestedCTESubqueries(innerRewritten)
		if err != nil {
			return "", err
		}
		rewritten = rewritten[:index+1] + nestedRewritten + rewritten[close:]
		index += len(nestedRewritten)
	}
	return rewritten, nil
}

func (e *XMySQLExecutor) rewriteSimpleCTEQuery(query string) (string, error) {
	return rewriteSimpleCTEFromAST(query)
}

func applyCTEColumnAliases(definition string, columns []string) string {
	if len(columns) == 0 {
		return definition
	}
	parts := splitTopLevelKeyword(definition, "from")
	if len(parts) != 2 {
		return definition
	}
	projectionText := strings.TrimSpace(parts[0])
	if len(projectionText) < len("select") || !strings.EqualFold(projectionText[:len("select")], "select") {
		return definition
	}
	projection := splitTopLevelComma(strings.TrimSpace(projectionText[len("select"):]))
	if len(projection) != len(columns) {
		return definition
	}
	aliased := make([]string, 0, len(projection))
	for index, expression := range projection {
		column := strings.Trim(strings.TrimSpace(columns[index]), "`")
		if column == "" {
			return definition
		}
		aliased = append(aliased, strings.TrimSpace(expression)+" AS "+column)
	}
	return "select " + strings.Join(aliased, ", ") + " from " + strings.TrimSpace(parts[1])
}

func (e *XMySQLExecutor) executeSimpleWindowQuery(ctx *ExecutionContext, query, databaseName string) (bool, error) {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return false, nil
	}
	selectStmt, ok := parsed.AST.(*sqlparser.Select)
	if !ok || len(selectStmt.SelectExprs) != 2 || len(selectStmt.From) != 1 {
		return false, nil
	}
	first, ok := selectStmt.SelectExprs[0].(*sqlparser.AliasedExpr)
	if !ok {
		return false, nil
	}
	windowExpr, ok := selectStmt.SelectExprs[1].(*sqlparser.AliasedExpr)
	if !ok {
		return false, nil
	}
	fn, ok := windowExpr.Expr.(*sqlparser.FuncExpr)
	if !ok || !strings.EqualFold(fn.Name.String(), "row_number") || fn.Over == nil || len(fn.Over.OrderBy) != 1 {
		return false, nil
	}
	orderExpr, ok := fn.Over.OrderBy[0].Expr.(*sqlparser.ColName)
	if !ok {
		return false, nil
	}
	from, ok := selectStmt.From[0].(*sqlparser.AliasedTableExpr)
	if !ok {
		return false, nil
	}
	table, ok := from.Expr.(sqlparser.TableName)
	if !ok {
		return false, nil
	}
	columnName := strings.TrimSpace(sqlparser.String(first.Expr))
	orderColumn := orderExpr.Name.String()
	tableName := table.Name.String()
	if table.Qualifier.String() != "" {
		databaseName, tableName = table.Qualifier.String(), tableName
	}
	stmt, err := sqlparser.Parse(fmt.Sprintf("select %s from %s", columnName, tableName))
	if err != nil {
		return true, err
	}
	selectWindowStmt, selectWindowOK := stmt.(*sqlparser.Select)
	if !selectWindowOK {
		return true, fmt.Errorf("window source is not a SELECT")
	}
	result, err := e.executeSelectStatement(ctx, selectWindowStmt, databaseName)
	if err != nil {
		return true, err
	}
	orderIndex := 0
	for index, column := range result.Columns {
		if strings.EqualFold(strings.Trim(column, "`"), orderColumn) {
			orderIndex = index
			break
		}
	}
	type indexedRow struct {
		values []interface{}
		key    string
	}
	rows := make([]indexedRow, 0, len(result.Records))
	for _, record := range result.Records {
		values := make([]interface{}, 0, len(record.GetValues()))
		for _, value := range record.GetValues() {
			values = append(values, value.Raw())
		}
		key := ""
		if orderIndex < len(values) {
			key = fmt.Sprintf("%v", values[orderIndex])
		}
		rows = append(rows, indexedRow{values: values, key: key})
	}
	sort.SliceStable(rows, func(i, j int) bool {
		if len(fn.Over.OrderBy) > 0 && strings.EqualFold(fn.Over.OrderBy[0].Direction, "desc") {
			return rows[i].key > rows[j].key
		}
		return rows[i].key < rows[j].key
	})
	output := make([][]interface{}, 0, len(rows))
	for index, row := range rows {
		output = append(output, append(row.values, int64(index+1)))
	}
	windowAlias := windowExpr.As.String()
	if windowAlias == "" {
		windowAlias = "row_number"
	}
	columns := append([]string{columnName}, windowAlias)
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: newInformationSchemaSelectResult("window", columns, output), Message: fmt.Sprintf("SELECT query executed successfully, %d rows returned", len(output))}
	return true, nil
}
