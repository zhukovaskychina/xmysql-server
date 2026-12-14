package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

type vectorOrderSpec struct {
	Column string
	Vector []byte
	Metric vector.Metric
	Limit  int
	Offset int
}

// parseVectorOrderSpecFromSelect recognizes ORDER BY DISTANCE(col, vector
// [, metric]) LIMIT k on a single-table SELECT.
func parseVectorOrderSpecFromSelect(stmt *sqlparser.Select) (*vectorOrderSpec, bool, error) {
	if stmt == nil || len(stmt.OrderBy) != 1 {
		return nil, false, nil
	}
	order := stmt.OrderBy[0]
	if order.Direction == sqlparser.DescScr {
		return nil, false, nil
	}
	function, ok := order.Expr.(*sqlparser.FuncExpr)
	if !ok {
		return nil, false, nil
	}
	switch strings.ToUpper(function.Name.String()) {
	case "DISTANCE", "VECTOR_DISTANCE":
	default:
		return nil, false, nil
	}
	if len(function.Exprs) < 2 || len(function.Exprs) > 3 {
		return nil, false, nil
	}

	columnArg, ok := function.Exprs[0].(*sqlparser.AliasedExpr)
	if !ok {
		return nil, false, nil
	}
	column, ok := columnArg.Expr.(*sqlparser.ColName)
	if !ok {
		return nil, false, nil
	}
	spec := &vectorOrderSpec{Column: strings.Trim(column.Name.String(), "`"), Metric: vector.L2, Limit: -1}

	vectorArg, ok := function.Exprs[1].(*sqlparser.AliasedExpr)
	if !ok {
		return nil, false, nil
	}
	value, err := evaluateExpressionWithRow(vectorArg.Expr, map[string]interface{}{})
	if err != nil {
		return nil, true, fmt.Errorf("evaluate vector query argument: %w", err)
	}
	switch typed := value.(type) {
	case []byte:
		spec.Vector = typed
	case string:
		parsed, err := vector.ParseString(typed)
		if err != nil {
			return nil, true, err
		}
		spec.Vector = parsed
	default:
		return nil, false, nil
	}
	if len(spec.Vector) == 0 {
		return nil, false, nil
	}

	if len(function.Exprs) == 3 {
		metricArg, ok := function.Exprs[2].(*sqlparser.AliasedExpr)
		if !ok {
			return nil, false, nil
		}
		metricValue, err := evaluateExpressionWithRow(metricArg.Expr, map[string]interface{}{})
		if err != nil {
			return nil, true, fmt.Errorf("evaluate vector metric argument: %w", err)
		}
		metric, err := vector.ParseMetric(fmt.Sprint(metricValue))
		if err != nil {
			return nil, true, err
		}
		spec.Metric = metric
	}

	if stmt.Limit == nil {
		return nil, false, nil
	}
	if stmt.Limit.Rowcount != nil {
		value, ok := intLimitValue(stmt.Limit.Rowcount)
		if !ok || value <= 0 {
			return nil, false, nil
		}
		spec.Limit = value
	}
	if stmt.Limit.Offset != nil {
		value, ok := intLimitValue(stmt.Limit.Offset)
		if !ok || value < 0 {
			return nil, false, nil
		}
		spec.Offset = value
	}
	if spec.Limit <= 0 {
		return nil, false, nil
	}
	return spec, true, nil
}

func intLimitValue(expr sqlparser.Expr) (int, bool) {
	value, ok := expr.(*sqlparser.SQLVal)
	if !ok || value.Type != sqlparser.IntVal {
		return 0, false
	}
	parsed := 0
	for _, char := range string(value.Val) {
		if char < '0' || char > '9' {
			return 0, false
		}
		parsed = parsed*10 + int(char-'0')
	}
	return parsed, true
}

// tryVectorIndexScan turns a recognized distance ordering into ANN candidate
// keys, which scanStorageRows then materializes through the clustered index so
// transaction visibility and WHERE semantics still apply. With a filter, the
// candidate budget grows until limit+offset rows survive or it is exhausted.
func (se *SelectExecutor) tryVectorIndexScan(ctx context.Context, tableMeta *metadata.TableMeta) (bool, error) {
	if se == nil || se.selectStmt == nil || se.vectorIndexes == nil || tableMeta == nil {
		return false, nil
	}
	spec, matched, err := parseVectorOrderSpecFromSelect(se.selectStmt)
	if err != nil {
		return false, err
	}
	if !matched {
		return false, nil
	}
	columnMeta := findColumnMeta(tableMeta, spec.Column)
	if columnMeta == nil || columnMeta.Type != metadata.TypeVector {
		return false, nil
	}
	dim := columnMeta.Length
	if dim <= 0 {
		dim = vector.DefaultDimensions
	}
	if len(spec.Vector) != 4*dim {
		return false, fmt.Errorf("vector query dimension %d does not match column dimension %d", len(spec.Vector)/4, dim)
	}
	index, metric, state, ok := se.vectorIndexes.Lookup(se.schemaName, se.tableName, spec.Column)
	if !ok || state != VectorIndexReady || metric != spec.Metric {
		return false, nil
	}

	target := spec.Limit + spec.Offset
	maxTuples := se.vectorMaxScanTuples()
	relaxed := !strings.EqualFold(se.vectorSetting("vector_iterative_scan"), "off")
	candidateCount := target
	if candidateCount < 1 {
		candidateCount = 1
	}
	if candidateCount > maxTuples {
		candidateCount = maxTuples
	}
	if candidateCount < 1 {
		return false, nil
	}
	for {
		ef := se.vectorEfSearch()
		if ef < candidateCount {
			ef = candidateCount
		}
		hits := index.Search(spec.Vector, candidateCount, ef)
		if len(hits) == 0 {
			return false, nil
		}
		keys := make(map[string]struct{}, len(hits))
		for _, hit := range hits {
			if locator, ok := index.Locator(hit.ID); ok {
				keys[string(locator.Key)] = struct{}{}
			}
		}
		se.candidateStorageKeys = keys
		se.lastAccessPath = "vector_index_scan"
		if err := se.scanStorageRows(ctx, tableMeta); err != nil {
			return true, err
		}
		if len(se.resultSet) >= target {
			return true, nil
		}
		if !relaxed || candidateCount >= maxTuples || candidateCount >= index.Len() {
			break
		}
		next := candidateCount * 2
		if next > maxTuples {
			next = maxTuples
		}
		if next <= candidateCount {
			break
		}
		candidateCount = next
	}
	if index.Len() >= target {
		se.vectorScanWarning = true
	}
	return true, nil
}

func (se *SelectExecutor) vectorSetting(name string) string {
	if se == nil {
		return ""
	}
	if se.sessionParam != nil {
		if value := se.sessionParam(name); value != nil {
			return strings.TrimSpace(fmt.Sprint(value))
		}
	}
	if se.storageManager == nil {
		return ""
	}
	sysVars := se.storageManager.GetSystemVariablesManager()
	if sysVars == nil {
		return ""
	}
	value, err := sysVars.GetVariable("", name, manager.SessionScope)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(fmt.Sprint(value))
}

func (se *SelectExecutor) vectorMaxScanTuples() int {
	const defaultMaxScanTuples = 20000
	setting := se.vectorSetting("vector_max_scan_tuples")
	if setting == "" {
		return defaultMaxScanTuples
	}
	parsed := 0
	for _, char := range setting {
		if char < '0' || char > '9' {
			return defaultMaxScanTuples
		}
		parsed = parsed*10 + int(char-'0')
	}
	if parsed <= 0 {
		return 1
	}
	return parsed
}

func (se *SelectExecutor) vectorEfSearch() int {
	if se == nil || se.storageManager == nil {
		return defaultVectorEfSearch
	}
	return vectorEfSearchSetting(se.storageManager.GetSystemVariablesManager())
}

func (e *XMySQLExecutor) vectorEfSearch() int {
	if e == nil || e.storageManager == nil {
		return defaultVectorEfSearch
	}
	return vectorEfSearchSetting(e.storageManager.GetSystemVariablesManager())
}

const defaultVectorEfSearch = 40

func vectorEfSearchSetting(sysVars *manager.SystemVariablesManager) int {
	if sysVars == nil {
		return defaultVectorEfSearch
	}
	value, err := sysVars.GetVariable("", "vector_ef_search", manager.SessionScope)
	if err != nil {
		return defaultVectorEfSearch
	}
	switch typed := value.(type) {
	case int64:
		if typed > 0 {
			return int(typed)
		}
	case int:
		if typed > 0 {
			return typed
		}
	}
	return defaultVectorEfSearch
}

// vectorIndexExplainDetail reports the vector access path for EXPLAIN when a
// READY index's metric and dimension match the ORDER BY distance expression.
func (e *XMySQLExecutor) vectorIndexExplainDetail(stmt *sqlparser.Select, schemaName, tableName string) (string, bool) {
	if e == nil || e.vectorIndexManager == nil || stmt == nil {
		return "", false
	}
	spec, matched, err := parseVectorOrderSpecFromSelect(stmt)
	if err != nil || !matched {
		return "", false
	}
	meta, err := (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), schemaName, tableName)
	if err != nil || meta == nil {
		return "", false
	}
	columnMeta := findColumnMeta(meta, spec.Column)
	if columnMeta == nil || columnMeta.Type != metadata.TypeVector {
		return "", false
	}
	dim := columnMeta.Length
	if dim <= 0 {
		dim = vector.DefaultDimensions
	}
	if len(spec.Vector) != 4*dim {
		return "", false
	}
	_, metric, state, ok := e.vectorIndexManager.Lookup(schemaName, tableName, spec.Column)
	if !ok || state != VectorIndexReady || metric != spec.Metric {
		return "", false
	}
	return fmt.Sprintf("metric=%s ef_search=%d limit=%d", vectorMetricName(metric), e.vectorEfSearch(), spec.Limit), true
}

func vectorMetricName(metric vector.Metric) string {
	switch metric {
	case vector.Cosine:
		return "cosine"
	case vector.Dot:
		return "dot"
	case vector.L1:
		return "l1"
	default:
		return "l2"
	}
}
