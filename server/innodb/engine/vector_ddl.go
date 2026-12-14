package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	innodbmanager "github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vectorindex"
)

const defaultVectorIndexBuildMem = int64(4 * 1024 * 1024 * 1024)

// createVectorIndex builds and publishes a sidecar HNSW index.
func (e *XMySQLExecutor) createVectorIndex(ctx *ExecutionContext, stmt *sqlparser.CreateVectorIndex, databaseName string) error {
	if e == nil || stmt == nil {
		return fmt.Errorf("create vector index: executor or statement is nil")
	}
	if e.vectorIndexManager == nil {
		return fmt.Errorf("vector index manager is unavailable")
	}
	schemaName := trimIndexIdentifier(stmt.Table.Qualifier.String())
	if schemaName == "" {
		schemaName = strings.TrimSpace(databaseName)
	}
	tableName := trimIndexIdentifier(stmt.Table.Name.String())
	indexName := trimIndexIdentifier(stmt.Name)
	columnName := trimIndexIdentifier(stmt.Column)
	if schemaName == "" || tableName == "" || indexName == "" || columnName == "" {
		return fmt.Errorf("CREATE VECTOR INDEX requires database, table, index name, and column")
	}
	if using := strings.TrimSpace(stmt.Using); using != "" && !strings.EqualFold(using, "HNSW") {
		return fmt.Errorf("CREATE VECTOR INDEX supports only USING HNSW")
	}
	if e.vectorIndexManager.HasIndex(schemaName, tableName, indexName) {
		return fmt.Errorf("vector index %s already exists on %s.%s", indexName, schemaName, tableName)
	}
	if err := e.checkTablePrivilege(ctx, schemaName, tableName, "INDEX"); err != nil {
		return err
	}

	refreshCtx := context.Background()
	_ = e.infosSchemaManager.RefreshMetadata(refreshCtx, schemaName)
	tableMeta, err := e.infosSchemaManager.GetTableMetadata(refreshCtx, schemaName, tableName)
	if err != nil || tableMeta == nil {
		tableMeta, err = (&SelectExecutor{}).loadTableMetaFromFrm(e.getDataDir(), schemaName, tableName)
	}
	if err != nil || tableMeta == nil {
		return fmt.Errorf("table %s.%s does not exist", schemaName, tableName)
	}
	if len(tableMeta.PrimaryKey) == 0 {
		return fmt.Errorf("CREATE VECTOR INDEX requires a primary key on table %s.%s", schemaName, tableName)
	}
	pkColumn := findColumnMeta(tableMeta, tableMeta.PrimaryKey[0])
	if pkColumn == nil {
		return fmt.Errorf("primary key column %s does not exist", tableMeta.PrimaryKey[0])
	}
	switch pkColumn.Type {
	case metadata.TypeFloat, metadata.TypeDouble:
		return fmt.Errorf("CREATE VECTOR INDEX does not support a floating-point primary key")
	}
	columnMeta := findColumnMeta(tableMeta, columnName)
	if columnMeta == nil {
		return fmt.Errorf("column %s does not exist on table %s.%s", columnName, schemaName, tableName)
	}
	if columnMeta.Type != metadata.TypeVector {
		return fmt.Errorf("column %s is not a vector column", columnName)
	}
	dim := columnMeta.Length
	if dim <= 0 {
		dim = vector.DefaultDimensions
	}
	if dim > vector.MaxDimensions {
		return fmt.Errorf("vector column %s dimension %d exceeds %d", columnName, dim, vector.MaxDimensions)
	}
	metric := strings.ToLower(strings.TrimSpace(stmt.Metric))
	if metric == "" {
		metric = "l2"
	}
	if _, err := vector.ParseMetric(metric); err != nil {
		return fmt.Errorf("invalid vector index metric %q", stmt.Metric)
	}
	m := stmt.M
	if m <= 0 {
		m = 16
	}
	efConstruction := stmt.EfConstruction
	if efConstruction <= 0 {
		efConstruction = 64
	}

	meta := VectorIndexMeta{
		SchemaName:     schemaName,
		TableName:      tableName,
		IndexName:      indexName,
		ColumnName:     columnName,
		Dim:            dim,
		Metric:         metric,
		M:              m,
		EfConstruction: efConstruction,
		State:          VectorIndexPending,
		UUID:           newVectorIndexUUID(),
	}
	if err := e.vectorIndexManager.AddMeta(meta); err != nil {
		return err
	}
	fail := func(buildErr error) error {
		_ = e.vectorIndexManager.SetMetaState(schemaName, tableName, indexName, VectorIndexFailed, buildErr.Error())
		return buildErr
	}
	if e.vectorIndexBuildMemBytes() <= 0 {
		return fail(fmt.Errorf("vector_index_build_mem must be positive"))
	}
	if err := e.vectorIndexManager.SetMetaState(schemaName, tableName, indexName, VectorIndexBuilding, ""); err != nil {
		return err
	}

	btreeManager, err := e.tableStorageManager.CreateBTreeManagerForTable(context.Background(), schemaName, tableName)
	if err != nil {
		return fail(fmt.Errorf("open table for vector index build: %w", err))
	}
	scanner := NewClusteredIndexScanner(btreeManager, tableMeta)
	scanner.SetVectorLoader(newOffPageVectorLoader(e.storageManager))
	source := &clusteredVectorRowSource{
		scanner:      scanner,
		column:       columnName,
		schema:       schemaName,
		table:        tableName,
		dim:          dim,
		m:            m,
		memoryBudget: e.vectorIndexBuildMemBytes(),
	}

	finalPath := vectorIndexSidecarPath(e.getDataDir(), schemaName, tableName, columnName)
	tmpPath := finalPath + ".tmp"
	if err := os.MkdirAll(filepath.Dir(finalPath), 0o755); err != nil {
		return fail(fmt.Errorf("create vector index directory: %w", err))
	}
	if err := os.Remove(tmpPath); err != nil && !os.IsNotExist(err) {
		return fail(fmt.Errorf("remove stale vector sidecar temp file: %w", err))
	}
	store, err := vectorindex.CreateSidecar(tmpPath)
	if err != nil {
		return fail(err)
	}
	params := vectorindex.Params{
		M:              m,
		EfConstruction: efConstruction,
		MaxLevel:       16,
		Metric:         parseVectorIndexMetric(metric),
		Seed:           1,
	}
	graph, buildErr := vectorindex.Build(context.Background(), source, params, dim, store)
	closeErr := store.Close()
	if buildErr == nil && closeErr != nil {
		buildErr = closeErr
	}
	if buildErr != nil {
		_ = os.Remove(tmpPath)
		return fail(buildErr)
	}
	if err := vectorindex.PublishSidecar(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		return fail(err)
	}
	if err := e.vectorIndexManager.InstallIndex(meta, graph); err != nil {
		return fail(err)
	}
	if err := e.vectorIndexManager.SetMetaState(schemaName, tableName, indexName, VectorIndexReady, ""); err != nil {
		return err
	}
	return nil
}

type clusteredVectorRowSource struct {
	scanner      *ClusteredIndexScanner
	column       string
	schema       string
	table        string
	dim          int
	m            int
	memoryBudget int64
}

func (s *clusteredVectorRowSource) ForEach(ctx context.Context, fn func(key []byte, vec []byte) error) error {
	rows, err := s.scanner.ScanWithStorageKeys(ctx, nil)
	if err != nil {
		return err
	}
	if s.memoryBudget > 0 {
		estimate := int64(len(rows)) * (int64(4*s.dim) + int64(8*s.m) + 128)
		if estimate > s.memoryBudget {
			return fmt.Errorf("ER_VECTOR_INDEX_BUILD_MEMORY: estimated %d bytes for %d vectors exceeds vector_index_build_mem %d", estimate, len(rows), s.memoryBudget)
		}
	}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, ok := storageKeyToBytes(row.storageKey)
		if !ok || len(key) == 0 {
			return fmt.Errorf("vector index build: row in %s.%s has no clustered key", s.schema, s.table)
		}
		if row.data == nil {
			continue
		}
		value, exists := row.data.ColumnValues[s.column]
		if !exists || value == nil {
			continue
		}
		if _, offPage := value.(basic.OffPageRef); offPage {
			return fmt.Errorf("vector index build: off-page vector values are not supported yet")
		}
		vec, ok := vectorFromRow(row.data, s.column)
		if !ok {
			return fmt.Errorf("vector index build: column %s has an unsupported value of type %T", s.column, value)
		}
		if err := fn(key, vec); err != nil {
			return err
		}
	}
	return nil
}

func (e *XMySQLExecutor) vectorIndexBuildMemBytes() int64 {
	if e == nil || e.storageManager == nil {
		return defaultVectorIndexBuildMem
	}
	sysVars := e.storageManager.GetSystemVariablesManager()
	if sysVars == nil {
		return defaultVectorIndexBuildMem
	}
	value, err := sysVars.GetVariable("", "vector_index_build_mem", innodbmanager.GlobalScope)
	if err != nil {
		return defaultVectorIndexBuildMem
	}
	switch typed := value.(type) {
	case int64:
		return typed
	case int:
		return int64(typed)
	case uint64:
		return int64(typed)
	case float64:
		return int64(typed)
	case string:
		var parsed int64
		if _, err := fmt.Sscan(strings.TrimSpace(typed), &parsed); err == nil {
			return parsed
		}
	}
	return defaultVectorIndexBuildMem
}

var vectorIndexTableColumns = []string{
	"schema_name", "table_name", "index_name", "column_name",
	"dim", "metric", "m", "ef_construction", "state",
	"uuid", "build_lsn", "error_message",
}

func (e *XMySQLExecutor) vectorIndexCatalogValues() []map[string]interface{} {
	rows := make([]map[string]interface{}, 0)
	if e == nil || e.vectorIndexManager == nil {
		return rows
	}
	for _, meta := range e.vectorIndexManager.CatalogRows() {
		rows = append(rows, map[string]interface{}{
			"SCHEMA_NAME":     meta.SchemaName,
			"TABLE_NAME":      meta.TableName,
			"INDEX_NAME":      meta.IndexName,
			"COLUMN_NAME":     meta.ColumnName,
			"DIM":             int64(meta.Dim),
			"METRIC":          meta.Metric,
			"M":               int64(meta.M),
			"EF_CONSTRUCTION": int64(meta.EfConstruction),
			"STATE":           meta.State,
			"UUID":            meta.UUID,
			"BUILD_LSN":       int64(meta.BuildLSN),
			"ERROR_MESSAGE":   meta.ErrorMessage,
		})
	}
	return rows
}

func projectVectorIndexRows(query, tableName string, defaults []string, rows []map[string]interface{}) *SelectResult {
	columns := requestedInformationSchemaColumns(query, defaults)
	projected := make([][]interface{}, 0, len(rows))
	for _, values := range rows {
		if !mysqlSystemTableValuesMatch(query, values) {
			continue
		}
		projected = append(projected, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult(tableName, columns, projected)
}

// executeMySQLVectorIndexesSelect projects mysql.xmysql_vector_indexes.
func (e *XMySQLExecutor) executeMySQLVectorIndexesSelect(query string) *SelectResult {
	return projectVectorIndexRows(query, "mysql.xmysql_vector_indexes", vectorIndexTableColumns, e.vectorIndexCatalogValues())
}

func (e *XMySQLExecutor) executeInformationSchemaVectorIndexesSelect(query string) *SelectResult {
	return projectVectorIndexRows(query, "information_schema.xmysql_vector_indexes", vectorIndexTableColumns, e.vectorIndexCatalogValues())
}

func (e *XMySQLExecutor) executeInformationSchemaVectorIndexProgressSelect(query string) *SelectResult {
	defaults := []string{"schema_name", "table_name", "index_name", "state", "phase", "processed", "total"}
	rows := make([]map[string]interface{}, 0)
	if e != nil && e.vectorIndexManager != nil {
		for _, meta := range e.vectorIndexManager.CatalogRows() {
			processed := int64(0)
			if index, _, _, ok := e.vectorIndexManager.Lookup(meta.SchemaName, meta.TableName, meta.ColumnName); ok && index != nil {
				processed = int64(index.Len())
			}
			rows = append(rows, map[string]interface{}{
				"SCHEMA_NAME": meta.SchemaName,
				"TABLE_NAME":  meta.TableName,
				"INDEX_NAME":  meta.IndexName,
				"STATE":       meta.State,
				"PHASE":       meta.State,
				"PROCESSED":   processed,
				"TOTAL":       processed,
			})
		}
	}
	return projectVectorIndexRows(query, "information_schema.xmysql_vector_index_progress", defaults, rows)
}
