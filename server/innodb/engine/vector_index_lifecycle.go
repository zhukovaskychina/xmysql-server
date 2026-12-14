package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// DropIndex removes a vector index from the catalog, the in-memory manager,
// and the sidecar/WAL files so the name can be rebuilt with CREATE.
func (m *VectorIndexManager) DropIndex(schemaName, tableName, indexName string) error {
	if m == nil {
		return fmt.Errorf("vector index manager is nil")
	}
	m.mu.Lock()
	key := vectorIndexMetaKey(schemaName, tableName, indexName)
	meta, exists := m.catalog[key]
	if !exists {
		m.mu.Unlock()
		return fmt.Errorf("vector index %s does not exist on %s.%s", indexName, schemaName, tableName)
	}
	delete(m.catalog, key)
	if managed := m.indexes[vectorIndexKey(meta.SchemaName, meta.TableName, meta.ColumnName)]; managed != nil {
		if managed.wal != nil {
			_ = managed.wal.Close()
			managed.wal = nil
		}
		delete(m.indexes, vectorIndexKey(meta.SchemaName, meta.TableName, meta.ColumnName))
	}
	saveErr := m.saveCatalogLocked()
	m.mu.Unlock()
	if saveErr != nil {
		return saveErr
	}
	if m.dataDir != "" {
		_ = os.Remove(m.sidecarPath(meta.SchemaName, meta.TableName, meta.ColumnName))
		_ = os.Remove(m.walPath(meta.SchemaName, meta.TableName, meta.ColumnName))
	}
	return nil
}

// DropTable drops every vector index owned by a table.
func (m *VectorIndexManager) DropTable(schemaName, tableName string) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	names := make([]string, 0, 1)
	for _, meta := range m.catalog {
		if strings.EqualFold(meta.SchemaName, schemaName) && strings.EqualFold(meta.TableName, tableName) {
			names = append(names, meta.IndexName)
		}
	}
	m.mu.Unlock()
	for _, name := range names {
		if err := m.DropIndex(schemaName, tableName, name); err != nil {
			return err
		}
	}
	return nil
}

func (m *VectorIndexManager) walPath(schemaName, tableName, columnName string) string {
	return filepath.Join(m.dataDir, "vectorindex", fmt.Sprintf("%s.%s.%s.wal", schemaName, tableName, columnName))
}

// DropVectorIndexIfPresent is called by ALTER/DROP INDEX before the legacy
// index path, which only knows table-metadata indexes.
func (e *XMySQLExecutor) dropVectorIndexIfPresent(schemaName, tableName, indexName string) (bool, error) {
	if e == nil || e.vectorIndexManager == nil || !e.vectorIndexManager.HasIndex(schemaName, tableName, indexName) {
		return false, nil
	}
	return true, e.vectorIndexManager.DropIndex(schemaName, tableName, indexName)
}
