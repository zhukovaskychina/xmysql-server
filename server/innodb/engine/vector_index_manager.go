package engine

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vectorindex"
)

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
	mu      sync.Mutex
	dataDir string
	indexes map[string]*managedVectorIndex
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
	return &VectorIndexManager{
		dataDir: strings.TrimSpace(dataDir),
		indexes: make(map[string]*managedVectorIndex),
	}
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
	if m.dataDir != "" {
		walPath := filepath.Join(m.dataDir, "vectorindex", fmt.Sprintf("%s.%s.%s.wal", schemaName, tableName, columnName))
		if err := os.MkdirAll(filepath.Dir(walPath), 0o755); err != nil {
			return fmt.Errorf("create vector index WAL directory: %w", err)
		}
		wal, err := vectorindex.OpenWAL(walPath)
		if err != nil {
			return err
		}
		index.wal = wal
	}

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
	index.state = VectorIndexStale
	index.errorMessage = reason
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
	for _, index := range m.indexes {
		if !strings.EqualFold(index.schemaName, schemaName) || !strings.EqualFold(index.tableName, tableName) {
			continue
		}
		if index.state != VectorIndexReady {
			logger.Warnf("skip vector index update for %s.%s.%s in state %s", index.schemaName, index.tableName, index.columnName, index.state)
			continue
		}
		if err := fn(index); err != nil {
			index.state = VectorIndexStale
			index.errorMessage = err.Error()
			logger.Warnf("vector index %s.%s.%s marked STALE: %v", index.schemaName, index.tableName, index.columnName, err)
			return err
		}
	}
	return nil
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
