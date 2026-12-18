package engine

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vectorindex"
)

func vectorIndexSidecarPath(dataDir, schemaName, tableName, columnName string) string {
	return filepath.Join(dataDir, "vectorindex", fmt.Sprintf("%s.%s.%s.vec", schemaName, tableName, columnName))
}

// recoverIndexes reloads every READY sidecar and replays its WAL so a restart
// keeps serving the same graph. A sidecar that cannot be opened is marked
// STALE so SHOW INDEX does not claim an index that is not loaded.
func (m *VectorIndexManager) recoverIndexes() {
	if m == nil || m.dataDir == "" {
		return
	}
	changed := false
	for key, meta := range m.catalog {
		switch meta.State {
		case VectorIndexReady:
		case VectorIndexBuilding, VectorIndexPending:
			meta.State = VectorIndexFailed
			meta.ErrorMessage = "index build did not complete before restart"
			m.catalog[key] = meta
			changed = true
			continue
		default:
			continue
		}
		if err := m.recoverIndex(meta); err != nil {
			meta.State = VectorIndexStale
			meta.ErrorMessage = err.Error()
			m.catalog[key] = meta
			changed = true
			logger.Warnf("vector index %s.%s.%s could not be recovered: %v", meta.SchemaName, meta.TableName, meta.IndexName, err)
		}
	}
	if changed {
		_ = m.saveCatalogLocked()
	}
}

func (m *VectorIndexManager) recoverIndex(meta VectorIndexMeta) error {
	store, err := vectorindex.OpenSidecar(m.sidecarPath(meta.SchemaName, meta.TableName, meta.ColumnName))
	if err != nil {
		return err
	}
	defer store.Close()

	rawMeta, err := store.ReadPage(0)
	if err != nil {
		return fmt.Errorf("read vector meta page: %w", err)
	}
	pageMeta, err := vectorindex.DecodeMetaPage(rawMeta)
	if err != nil {
		return err
	}
	if int(pageMeta.Dim) != meta.Dim ||
		pageMeta.Metric != parseVectorIndexMetric(meta.Metric) ||
		int(pageMeta.M) != meta.M {
		return fmt.Errorf("sidecar metadata does not match catalog for %s.%s.%s", meta.SchemaName, meta.TableName, meta.IndexName)
	}
	graph, err := vectorindex.Open(store)
	if err != nil {
		return err
	}
	// InstallIndex creates a WAL for a new build. During recovery a missing
	// log must not silently turn into a new, empty one.
	if _, err := os.Stat(m.walPath(meta.SchemaName, meta.TableName, meta.ColumnName)); err != nil {
		return fmt.Errorf("check vector WAL: %w", err)
	}
	if err := m.InstallIndex(meta, graph); err != nil {
		return err
	}
	if err := m.replayWAL(meta); err != nil {
		// Never expose a partially replayed graph through Lookup.
		key := vectorIndexKey(meta.SchemaName, meta.TableName, meta.ColumnName)
		if managed := m.indexes[key]; managed != nil {
			if managed.wal != nil {
				_ = managed.wal.Close()
			}
			delete(m.indexes, key)
		}
		return err
	}
	return nil
}

func (m *VectorIndexManager) replayWAL(meta VectorIndexMeta) error {
	m.mu.Lock()
	managed := m.indexes[vectorIndexKey(meta.SchemaName, meta.TableName, meta.ColumnName)]
	m.mu.Unlock()
	if managed == nil || managed.wal == nil {
		return nil
	}
	err := managed.wal.ReplayStrict(func(record vectorindex.WALRecord) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if record.LSN != managed.lsn+1 {
			return fmt.Errorf("unexpected vector WAL LSN %d after %d", record.LSN, managed.lsn)
		}
		managed.lsn = record.LSN
		if record.Type == vectorindex.WALCheckpoint {
			return nil
		}
		if record.Type != vectorindex.WALInsertNode && record.Type != vectorindex.WALTombstone {
			return fmt.Errorf("unsupported vector WAL type %d", record.Type)
		}
		payload := record.Payload
		if len(payload) < 4 {
			return fmt.Errorf("vector index WAL record %d has a truncated payload", record.LSN)
		}
		keyLen := int(binary.LittleEndian.Uint32(payload[:4]))
		if keyLen <= 0 || 4+keyLen > len(payload) {
			return fmt.Errorf("vector index WAL record %d has invalid key length %d", record.LSN, keyLen)
		}
		key := payload[4 : 4+keyLen]
		switch record.Type {
		case vectorindex.WALInsertNode:
			vec := payload[4+keyLen:]
			if len(vec) == 0 {
				return fmt.Errorf("vector index WAL insert record %d has an empty vector", record.LSN)
			}
			if _, exists := managed.byKey[string(key)]; exists {
				return nil
			}
			id := managed.nextID
			managed.nextID++
			if err := managed.idx.Insert(id, vec); err != nil {
				return err
			}
			managed.idx.SetLocator(id, vectorindex.Locator{
				Key:  append([]byte(nil), key...),
				Hash: vectorindex.LocatorHash(key),
			})
			managed.byKey[string(key)] = id
		case vectorindex.WALTombstone:
			if id, exists := managed.byKey[string(key)]; exists {
				managed.idx.Delete(id)
				delete(managed.byKey, string(key))
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if managed.lsn < meta.DurableLSN {
		return fmt.Errorf("vector WAL ends at %d, expected at least %d", managed.lsn, meta.DurableLSN)
	}
	return nil
}

func (m *VectorIndexManager) sidecarPath(schemaName, tableName, columnName string) string {
	return vectorIndexSidecarPath(m.dataDir, schemaName, tableName, columnName)
}
