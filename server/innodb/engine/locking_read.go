package engine

import (
	"context"
	"errors"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
)

// Retain the actual clustered key until WHERE evaluation, including when
// the user did not project it. Never expose the wrapper to SQL evaluation.
type keyedRecord struct {
	Record
	key any
}

func (se *SelectExecutor) fetchIndexedRow(ctx context.Context, store *StorageAdapter, space uint32, key []byte, schema *metadata.Table) (Record, error) {
	row, err := store.GetRecordByPrimaryKey(ctx, space, key, schema)
	if err != nil || se.lockRow == nil {
		return row, err
	}
	// Secondary entries can length-prefix a single primary key. Lock the
	// same identity used by the clustered lookup and the write path.
	return keyedRecord{row, primaryKeyLookupValue(key, schema)}, nil
}

func (se *SelectExecutor) finishKeyedScan(rows []Record) error {
	if se.lockRow == nil {
		se.resultSet = se.applyWhereFilter(rows)
		return nil
	}
	matches := rows[:0]
	for _, row := range rows {
		keyed, ok := row.(keyedRecord)
		if !ok {
			return errors.New("missing locking read identity")
		}
		if len(se.applyWhereFilter([]Record{keyed.Record})) == 0 {
			continue
		}
		if err := se.lockRow(keyed.key); err != nil {
			return err
		}
		matches = append(matches, keyed.Record)
	}
	se.resultSet = matches
	return nil
}

// Reads needing clustered record locks hold a predicate lease throughout
// this scan. A competing write must acquire the matching mutation intent
// before it can change a row, even if it uses a different access path.
func (se *SelectExecutor) scanLockingRows(ctx context.Context, scanner *ClusteredIndexScanner, meta *metadata.TableMeta, projection []string) error {
	if se.candidateStorageKeys != nil {
		scanner.candidateKeys = se.candidateStorageKeys
	}
	scanned, err := scanner.scanWithProjection(ctx, nil, projection)
	if err != nil {
		return err
	}
	se.rowsExamined = scanner.RowsExamined()
	records := make([]Record, 0, len(scanned))
	for _, row := range scanned {
		if len(se.candidateStorageKeys) > 0 {
			key, ok := row.storageKey.(string)
			if !ok {
				return errors.New("missing candidate identity")
			}
			if _, ok = se.candidateStorageKeys[key]; !ok {
				continue
			}
		}
		records = append(records, keyedRecord{recordFromInsertRowData(row.data, meta), row.storageKey})
	}
	return se.finishKeyedScan(records)
}
