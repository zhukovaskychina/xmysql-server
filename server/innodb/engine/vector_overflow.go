package engine

import (
	"fmt"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/wrapper/blob"
)

// maxInlineRecordBytes is the row size above which vector columns move to the
// blob chain (half of a 16KB page, per the Track A inline threshold).
const maxInlineRecordBytes = 8126

type pageManagerBlobStore struct {
	storage     *manager.StorageManager
	pageManager basic.PageManager
}

func (s pageManagerBlobStore) ReadPage(spaceID, pageNo uint32) ([]byte, error) {
	return s.pageManager.GetPage(spaceID, pageNo)
}

func (s pageManagerBlobStore) WritePage(spaceID, pageNo uint32, data []byte) error {
	return s.pageManager.WritePage(spaceID, pageNo, data)
}

func (s pageManagerBlobStore) WritePageGroup(spaceID uint32, images map[uint32][]byte) error {
	return s.storage.WritePageGroup(spaceID, images)
}

// spacePageAllocator allocates blob pages from the tablespace itself, so the
// space's allocation bitmap stays in sync with pages BlobManager writes.
type spacePageAllocator struct {
	pageManager basic.PageManager
	spaceID     uint32
}

func (a spacePageAllocator) AllocatePage(uint32) (uint32, error) {
	return a.pageManager.AllocPage(a.spaceID)
}

func (a spacePageAllocator) FreePage(_ uint32, pageNo uint32) error {
	if pm, ok := a.pageManager.(interface{ FreeBlobPage(uint32, uint32) error }); ok {
		return pm.FreeBlobPage(a.spaceID, pageNo)
	}
	return a.pageManager.FreePage(a.spaceID, pageNo)
}

type offPageVectorLoader struct {
	manager *blob.BlobManager
}

func (l *offPageVectorLoader) Load(ref basic.OffPageRef) ([]byte, error) {
	return l.manager.ReadBlobByPointer(ref, 0, 0)
}

func newOffPageVectorLoader(storageManager *manager.StorageManager) vectorLoader {
	if storageManager == nil {
		return nil
	}
	pageManager := storageManager.GetPageManager()
	if pageManager == nil {
		return nil
	}
	return &offPageVectorLoader{manager: blob.NewBlobManager(nil, pageManagerBlobStore{pageManager: pageManager})}
}

func tableHasVectorColumns(tableMeta *metadata.TableMeta) bool {
	if tableMeta == nil {
		return false
	}
	for _, column := range tableMeta.Columns {
		if column != nil && column.Type == metadata.TypeVector {
			return true
		}
	}
	return false
}

func resolveOffPageVectorValues(row *InsertRowData, loader vectorLoader) error {
	if row == nil || loader == nil {
		return nil
	}
	for column, value := range row.ColumnValues {
		ref, ok := value.(basic.OffPageRef)
		if !ok {
			continue
		}
		raw, err := loader.Load(ref)
		if err != nil {
			return fmt.Errorf("load off-page vector column %s: %w", column, err)
		}
		row.ColumnValues[column] = raw
	}
	return nil
}

func largestInlineVector(row *InsertRowData, tableMeta *metadata.TableMeta) (string, []byte, bool) {
	if row == nil || tableMeta == nil {
		return "", nil, false
	}
	largest := ""
	var largestValue []byte
	for _, column := range tableMeta.Columns {
		if column == nil || column.Type != metadata.TypeVector {
			continue
		}
		value, ok := row.ColumnValues[column.Name].([]byte)
		if !ok || len(value) <= len(largestValue) {
			continue
		}
		largest = column.Name
		largestValue = value
	}
	return largest, largestValue, largest != ""
}

func (dml *StorageIntegratedDMLExecutor) serializeRowDataWithOverflow(row *InsertRowData, tableMeta *metadata.TableMeta, spaceID uint32) ([]byte, error) {
	encoded, err := dml.serializeRowData(row, tableMeta)
	if err != nil {
		return nil, err
	}
	if tableMeta == nil || len(encoded) <= maxInlineRecordBytes {
		return encoded, nil
	}

	overflowRow := cloneInsertRow(row)
	for len(encoded) > maxInlineRecordBytes {
		column, value, ok := largestInlineVector(overflowRow, tableMeta)
		if !ok {
			return encoded, nil
		}
		ref, err := dml.writeOverflowVector(spaceID, value)
		if err != nil {
			return nil, err
		}
		overflowRow.ColumnValues[column] = ref
		encoded, err = dml.serializeRowData(overflowRow, tableMeta)
		if err != nil {
			return nil, err
		}
	}
	return encoded, nil
}

func (dml *StorageIntegratedDMLExecutor) writeOverflowVector(spaceID uint32, data []byte) (basic.OffPageRef, error) {
	if err := dml.ensureBlobWriter(spaceID); err != nil {
		return basic.OffPageRef{}, err
	}
	return dml.blobManager.WriteBlob(spaceID, dml.blobSegmentID, data)
}

func (dml *StorageIntegratedDMLExecutor) ensureBlobWriter(spaceID uint32) error {
	if dml.blobManager != nil && dml.blobSpaceID == spaceID {
		return nil
	}
	if dml.storageManager == nil {
		return fmt.Errorf("vector overflow requires a storage manager")
	}
	pageManager := dml.storageManager.GetPageManager()
	if pageManager == nil {
		return fmt.Errorf("vector overflow requires a page manager")
	}
	dml.blobManager = blob.NewBlobManager(
		spacePageAllocator{pageManager: pageManager, spaceID: spaceID},
		pageManagerBlobStore{pageManager: pageManager, storage: dml.storageManager},
	)
	dml.blobSegmentID = 0
	dml.blobSpaceID = spaceID
	return nil
}

func cloneInsertRow(row *InsertRowData) *InsertRowData {
	if row == nil {
		return nil
	}
	clone := &InsertRowData{
		ColumnValues: make(map[string]interface{}, len(row.ColumnValues)),
		ColumnTypes:  row.ColumnTypes,
	}
	for column, value := range row.ColumnValues {
		clone.ColumnValues[column] = value
	}
	return clone
}
