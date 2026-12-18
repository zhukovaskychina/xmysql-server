package engine

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vectorindex"
)

// VectorIndexMeta is one row of mysql.xmysql_vector_indexes.
type VectorIndexMeta struct {
	SchemaName     string `json:"schema_name"`
	TableName      string `json:"table_name"`
	IndexName      string `json:"index_name"`
	ColumnName     string `json:"column_name"`
	Dim            int    `json:"dim"`
	Metric         string `json:"metric"`
	M              int    `json:"m"`
	EfConstruction int    `json:"ef_construction"`
	State          string `json:"state"`
	UUID           string `json:"uuid"`
	BuildLSN       uint64 `json:"build_lsn"`
	DurableLSN     uint64 `json:"durable_lsn,omitempty"`
	ErrorMessage   string `json:"error_message"`
}

type vectorIndexCatalogFile struct {
	Indexes []VectorIndexMeta `json:"indexes"`
}

// Vector index states persisted in mysql.xmysql_vector_indexes.
const (
	VectorIndexPending  = "PENDING"
	VectorIndexBuilding = "BUILDING"
	VectorIndexReady    = "READY"
	VectorIndexFailed   = "FAILED"
	VectorIndexStale    = "STALE"
)

// VectorIndexManager owns the in-memory HNSW graphs and keeps them in sync
// with DML. Index failures mark the index STALE; they never fail the DML.
type VectorIndexManager struct {
	mu          sync.Mutex
	dataDir     string
	catalogPath string
	indexes     map[string]*managedVectorIndex
	catalog     map[string]VectorIndexMeta
}

type managedVectorIndex struct {
	schemaName   string
	tableName    string
	columnName   string
	dim          int
	metric       vector.Metric
	params       vectorindex.Params
	state        string
	errorMessage string

	idx    *vectorindex.Index
	wal    *vectorindex.WAL
	nextID uint64
	lsn    uint64
	byKey  map[string]uint64
}

func NewVectorIndexManager(dataDir string) *VectorIndexManager {
	dataDir = strings.TrimSpace(dataDir)
	manager := &VectorIndexManager{
		dataDir: dataDir,
		indexes: make(map[string]*managedVectorIndex),
		catalog: make(map[string]VectorIndexMeta),
	}
	if dataDir != "" {
		manager.catalogPath = filepath.Join(dataDir, "_xmysql_vector_indexes.json")
		manager.loadCatalog()
		manager.recoverIndexes()
	}
	return manager
}

func vectorIndexMetaKey(schemaName, tableName, indexName string) string {
	return schemaName + "\x00" + tableName + "\x00" + indexName
}

func (m *VectorIndexManager) loadCatalog() {
	raw, err := os.ReadFile(m.catalogPath)
	if err != nil {
		return
	}
	var file vectorIndexCatalogFile
	if err := json.Unmarshal(raw, &file); err != nil {
		logger.Warnf("parse vector index catalog failed: %v", err)
		return
	}
	for _, meta := range file.Indexes {
		m.catalog[vectorIndexMetaKey(meta.SchemaName, meta.TableName, meta.IndexName)] = meta
	}
}

func (m *VectorIndexManager) saveCatalogLocked() error {
	if m.catalogPath == "" {
		return nil
	}
	rows := make([]VectorIndexMeta, 0, len(m.catalog))
	for _, meta := range m.catalog {
		rows = append(rows, meta)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].SchemaName != rows[j].SchemaName {
			return rows[i].SchemaName < rows[j].SchemaName
		}
		if rows[i].TableName != rows[j].TableName {
			return rows[i].TableName < rows[j].TableName
		}
		return rows[i].IndexName < rows[j].IndexName
	})
	data, err := json.MarshalIndent(vectorIndexCatalogFile{Indexes: rows}, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal vector index catalog: %w", err)
	}
	tmpPath := m.catalogPath + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return fmt.Errorf("write vector index catalog: %w", err)
	}
	if err := os.Rename(tmpPath, m.catalogPath); err != nil {
		return fmt.Errorf("publish vector index catalog: %w", err)
	}
	return nil
}

// AddMeta inserts a PENDING catalog row and rejects duplicate index names.
func (m *VectorIndexManager) AddMeta(meta VectorIndexMeta) error {
	if m == nil {
		return fmt.Errorf("vector index manager is nil")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := vectorIndexMetaKey(meta.SchemaName, meta.TableName, meta.IndexName)
	if _, exists := m.catalog[key]; exists {
		return fmt.Errorf("vector index %s already exists on %s.%s", meta.IndexName, meta.SchemaName, meta.TableName)
	}
	if meta.UUID == "" {
		meta.UUID = newVectorIndexUUID()
	}
	m.catalog[key] = meta
	return m.saveCatalogLocked()
}

// SetMetaState updates the lifecycle state and last error of a catalog row.
func (m *VectorIndexManager) SetMetaState(schemaName, tableName, indexName, state, errorMessage string) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := vectorIndexMetaKey(schemaName, tableName, indexName)
	meta, exists := m.catalog[key]
	if !exists {
		return fmt.Errorf("vector index %s does not exist on %s.%s", indexName, schemaName, tableName)
	}
	meta.State = state
	meta.ErrorMessage = errorMessage
	m.catalog[key] = meta
	return m.saveCatalogLocked()
}

// HasIndex reports whether the catalog already has an index with this name.
func (m *VectorIndexManager) HasIndex(schemaName, tableName, indexName string) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, exists := m.catalog[vectorIndexMetaKey(schemaName, tableName, indexName)]
	return exists
}

// CatalogRows returns the catalog in stable schema/table/index order.
func (m *VectorIndexManager) CatalogRows() []VectorIndexMeta {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	rows := make([]VectorIndexMeta, 0, len(m.catalog))
	for _, meta := range m.catalog {
		rows = append(rows, meta)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].SchemaName != rows[j].SchemaName {
			return rows[i].SchemaName < rows[j].SchemaName
		}
		if rows[i].TableName != rows[j].TableName {
			return rows[i].TableName < rows[j].TableName
		}
		return rows[i].IndexName < rows[j].IndexName
	})
	return rows
}

// InstallIndex makes a freshly built graph serve DML and point lookups.
func (m *VectorIndexManager) InstallIndex(meta VectorIndexMeta, idx *vectorindex.Index) error {
	if m == nil || idx == nil {
		return fmt.Errorf("vector index manager and index are required")
	}
	wal, err := m.openIndexWAL(meta.SchemaName, meta.TableName, meta.ColumnName)
	if err != nil {
		return err
	}
	managed := &managedVectorIndex{
		schemaName: meta.SchemaName,
		tableName:  meta.TableName,
		columnName: meta.ColumnName,
		dim:        meta.Dim,
		metric:     parseVectorIndexMetric(meta.Metric),
		params:     vectorIndexParams(meta),
		state:      VectorIndexReady,
		idx:        idx,
		wal:        wal,
		nextID:     1,
		byKey:      make(map[string]uint64),
	}
	for id, locator := range idx.LocatorSnapshot() {
		managed.byKey[string(locator.Key)] = id
		if id >= managed.nextID {
			managed.nextID = id + 1
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	key := vectorIndexKey(meta.SchemaName, meta.TableName, meta.ColumnName)
	if existing := m.indexes[key]; existing != nil && existing.wal != nil {
		_ = existing.wal.Close()
	}
	m.indexes[key] = managed
	return nil
}

func vectorIndexParams(meta VectorIndexMeta) vectorindex.Params {
	params := vectorindex.Params{
		M:              meta.M,
		EfConstruction: meta.EfConstruction,
		MaxLevel:       16,
		Metric:         parseVectorIndexMetric(meta.Metric),
		Seed:           1,
	}
	if params.M <= 0 {
		params.M = 16
	}
	if params.EfConstruction <= 0 {
		params.EfConstruction = 64
	}
	return params
}

func parseVectorIndexMetric(metric string) vector.Metric {
	parsed, err := vector.ParseMetric(metric)
	if err != nil {
		return vector.L2
	}
	return parsed
}

func (m *VectorIndexManager) openIndexWAL(schemaName, tableName, columnName string) (*vectorindex.WAL, error) {
	if m.dataDir == "" {
		return nil, nil
	}
	walPath := m.walPath(schemaName, tableName, columnName)
	if err := os.MkdirAll(filepath.Dir(walPath), 0o755); err != nil {
		return nil, fmt.Errorf("create vector index WAL directory: %w", err)
	}
	return vectorindex.OpenWAL(walPath)
}

func newVectorIndexUUID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "00000000-0000-4000-8000-000000000000"
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	encoded := hex.EncodeToString(raw[:])
	return encoded[0:8] + "-" + encoded[8:12] + "-" + encoded[12:16] + "-" + encoded[16:20] + "-" + encoded[20:32]
}

func vectorIndexKey(schemaName, tableName, columnName string) string {
	return schemaName + "\x00" + tableName + "\x00" + columnName
}

// RegisterIndex installs an empty READY index for a vector column.
func (m *VectorIndexManager) RegisterIndex(schemaName, tableName, columnName string, dim int, metric vector.Metric, params vectorindex.Params) error {
	if m == nil {
		return fmt.Errorf("vector index manager is nil")
	}
	schemaName = strings.TrimSpace(schemaName)
	tableName = strings.TrimSpace(tableName)
	columnName = strings.TrimSpace(columnName)
	if tableName == "" || columnName == "" {
		return fmt.Errorf("vector index table and column are required")
	}
	index := &managedVectorIndex{
		schemaName: schemaName,
		tableName:  tableName,
		columnName: columnName,
		dim:        dim,
		metric:     metric,
		params:     params,
		state:      VectorIndexReady,
		idx:        vectorindex.New(params, dim),
		nextID:     1,
		byKey:      make(map[string]uint64),
	}
	wal, err := m.openIndexWAL(schemaName, tableName, columnName)
	if err != nil {
		return err
	}
	index.wal = wal

	m.mu.Lock()
	defer m.mu.Unlock()
	if existing := m.indexes[vectorIndexKey(schemaName, tableName, columnName)]; existing != nil && existing.wal != nil {
		_ = existing.wal.Close()
	}
	m.indexes[vectorIndexKey(schemaName, tableName, columnName)] = index
	return nil
}

// Index returns the live graph for a registered vector column.
func (m *VectorIndexManager) Index(schemaName, tableName, columnName string) (*vectorindex.Index, bool) {
	if m == nil {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	index := m.indexes[vectorIndexKey(schemaName, tableName, columnName)]
	if index == nil {
		return nil, false
	}
	return index.idx, true
}

// Lookup returns the live graph, metric, and state for a vector column.
func (m *VectorIndexManager) Lookup(schemaName, tableName, columnName string) (*vectorindex.Index, vector.Metric, string, bool) {
	if m == nil {
		return nil, 0, "", false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	index := m.indexes[vectorIndexKey(schemaName, tableName, columnName)]
	if index == nil {
		return nil, 0, "", false
	}
	return index.idx, index.metric, index.state, true
}

// MarkStaleByIndex marks the named index STALE, falling back to every managed
// index on the table when the catalog has no row for a programmatically
// registered test index.
func (m *VectorIndexManager) MarkStaleByIndex(schemaName, tableName, indexName, reason string) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	matched := false
	for key, meta := range m.catalog {
		if !strings.EqualFold(meta.SchemaName, schemaName) || !strings.EqualFold(meta.TableName, tableName) || !strings.EqualFold(meta.IndexName, indexName) {
			continue
		}
		matched = true
		meta.State = VectorIndexStale
		meta.ErrorMessage = reason
		m.catalog[key] = meta
		if index := m.indexes[vectorIndexKey(meta.SchemaName, meta.TableName, meta.ColumnName)]; index != nil {
			index.state = VectorIndexStale
			index.errorMessage = reason
		}
	}
	if !matched {
		for _, index := range m.indexes {
			if strings.EqualFold(index.schemaName, schemaName) && strings.EqualFold(index.tableName, tableName) {
				index.state = VectorIndexStale
				index.errorMessage = reason
				matched = true
			}
		}
	}
	if !matched {
		return fmt.Errorf("vector index %s does not exist on %s.%s", indexName, schemaName, tableName)
	}
	return m.saveCatalogLocked()
}

// State reports the lifecycle state and last error for a vector column.
func (m *VectorIndexManager) State(schemaName, tableName, columnName string) (string, string) {
	if m == nil {
		return "", ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	index := m.indexes[vectorIndexKey(schemaName, tableName, columnName)]
	if index == nil {
		return "", ""
	}
	return index.state, index.errorMessage
}

func (m *VectorIndexManager) MarkStale(schemaName, tableName, columnName, reason string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	index := m.indexes[vectorIndexKey(schemaName, tableName, columnName)]
	if index == nil {
		return
	}
	if err := m.staleLocked(index, reason); err != nil {
		logger.Warnf("persist stale vector index: %v", err)
	}
}

// Keep planner state and the restart catalog in agreement after a DML failure.
func (m *VectorIndexManager) staleLocked(index *managedVectorIndex, reason string) error {
	index.state = VectorIndexStale
	index.errorMessage = reason
	for key, meta := range m.catalog {
		if vectorIndexKey(meta.SchemaName, meta.TableName, meta.ColumnName) == vectorIndexKey(index.schemaName, index.tableName, index.columnName) {
			meta.State = VectorIndexStale
			meta.ErrorMessage = reason
			m.catalog[key] = meta
		}
	}
	return m.saveCatalogLocked()
}

// OnInsert adds one clustered row to every vector index on its table.
func (m *VectorIndexManager) OnInsert(table, key []byte, row *InsertRowData) error {
	return m.apply(table, func(index *managedVectorIndex) error {
		vec, ok := vectorFromRow(row, index.columnName)
		if !ok {
			return nil
		}
		return m.insertNodeLocked(index, key, vec)
	})
}

// OnUpdate replaces the indexed node when the clustered key or vector changed.
func (m *VectorIndexManager) OnUpdate(table string, oldKey, newKey []byte, oldRow, newRow *InsertRowData) error {
	return m.apply([]byte(table), func(index *managedVectorIndex) error {
		oldVec, oldHasVector := vectorFromRow(oldRow, index.columnName)
		newVec, newHasVector := vectorFromRow(newRow, index.columnName)
		if bytes.Equal(oldKey, newKey) && oldHasVector == newHasVector && bytes.Equal(oldVec, newVec) {
			return nil
		}
		if err := m.tombstoneLocked(index, oldKey); err != nil {
			return err
		}
		if !newHasVector {
			return nil
		}
		return m.insertNodeLocked(index, newKey, newVec)
	})
}

// OnDelete tombstones the node for a removed clustered row.
func (m *VectorIndexManager) OnDelete(table string, key []byte, row *InsertRowData) error {
	return m.apply([]byte(table), func(index *managedVectorIndex) error {
		return m.tombstoneLocked(index, key)
	})
}

func (m *VectorIndexManager) apply(table []byte, fn func(index *managedVectorIndex) error) error {
	if m == nil {
		return nil
	}
	schemaName, tableName := splitVectorIndexTable(string(table))
	if tableName == "" {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	var applyErr error
	for _, index := range m.indexes {
		if !strings.EqualFold(index.schemaName, schemaName) || !strings.EqualFold(index.tableName, tableName) {
			continue
		}
		if index.state != VectorIndexReady {
			logger.Warnf("skip vector index update for %s.%s.%s in state %s", index.schemaName, index.tableName, index.columnName, index.state)
			continue
		}
		if err := fn(index); err != nil {
			applyErr = errors.Join(applyErr, err, m.staleLocked(index, err.Error()))
			logger.Warnf("vector index %s.%s.%s marked STALE: %v", index.schemaName, index.tableName, index.columnName, err)
		}
	}
	return applyErr
}

func splitVectorIndexTable(table string) (string, string) {
	index := strings.LastIndex(table, ".")
	if index < 0 {
		return "", table
	}
	return table[:index], table[index+1:]
}

func (m *VectorIndexManager) insertNodeLocked(index *managedVectorIndex, key, vec []byte) error {
	if len(key) == 0 {
		return fmt.Errorf("vector index %s.%s.%s received an empty clustered key", index.schemaName, index.tableName, index.columnName)
	}
	if err := index.appendWAL(vectorindex.WALInsertNode, key, vec); err != nil {
		return err
	}
	id := index.nextID
	index.nextID++
	if err := index.idx.Insert(id, vec); err != nil {
		return fmt.Errorf("insert vector index node: %w", err)
	}
	index.idx.SetLocator(id, vectorindex.Locator{
		Key:  append([]byte(nil), key...),
		Hash: vectorindex.LocatorHash(key),
	})
	index.byKey[string(key)] = id
	return nil
}

func (m *VectorIndexManager) tombstoneLocked(index *managedVectorIndex, key []byte) error {
	id, ok := index.byKey[string(key)]
	if !ok {
		return nil
	}
	if err := index.appendWAL(vectorindex.WALTombstone, key, nil); err != nil {
		return err
	}
	index.idx.Delete(id)
	delete(index.byKey, string(key))
	return nil
}

func (index *managedVectorIndex) appendWAL(recordType uint8, key, vec []byte) error {
	if index.wal == nil {
		return nil
	}
	index.lsn++
	payload := make([]byte, 4+len(key)+len(vec))
	binary.LittleEndian.PutUint32(payload, uint32(len(key)))
	copy(payload[4:], key)
	copy(payload[4+len(key):], vec)
	if err := index.wal.Append(vectorindex.WALRecord{LSN: index.lsn, Type: recordType, Payload: payload}); err != nil {
		return err
	}
	return index.wal.Sync()
}

// Close releases every index WAL handle.
func (m *VectorIndexManager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var closeErr error
	for _, index := range m.indexes {
		if index.wal != nil {
			if err := index.wal.Close(); err != nil {
				closeErr = err
			}
			index.wal = nil
		}
	}
	// The WAL may be newer after a crash, but cannot be shorter than the
	// last clean close. Old catalogs omit this optional lower bound.
	changed := false
	for key, meta := range m.catalog {
		index := m.indexes[vectorIndexKey(meta.SchemaName, meta.TableName, meta.ColumnName)]
		if index != nil && index.state == VectorIndexReady && index.lsn > meta.DurableLSN {
			meta.DurableLSN = index.lsn
			m.catalog[key] = meta
			changed = true
		}
	}
	if changed {
		closeErr = errors.Join(closeErr, m.saveCatalogLocked())
	}
	return closeErr
}

func vectorFromRow(row *InsertRowData, columnName string) ([]byte, bool) {
	if row == nil {
		return nil, false
	}
	value, exists := row.ColumnValues[columnName]
	if !exists || value == nil {
		return nil, false
	}
	switch typed := value.(type) {
	case []byte:
		if len(typed) == 0 {
			return nil, false
		}
		return typed, true
	case string:
		vec, err := vector.ParseString(typed)
		if err != nil {
			return nil, false
		}
		return vec, true
	}
	return nil, false
}
