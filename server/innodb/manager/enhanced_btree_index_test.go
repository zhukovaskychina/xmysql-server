package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
)

func TestEnhancedBTreeAdapterFullScanDoesNotReadSidecarWithoutIndex(t *testing.T) {
	dataDir := t.TempDir()
	storage := NewStorageManager(&conf.Cfg{
		DataDir:              dataDir,
		InnodbDataDir:        filepath.Join(dataDir, "innodb"),
		InnodbBufferPoolSize: 16 * 1024 * 1024,
		InnodbPageSize:       16384,
	})
	t.Cleanup(func() { _ = storage.Close() })
	adapter := NewEnhancedBTreeAdapter(storage, DefaultBTreeConfig)
	adapter.spaceID = 7

	sidecarDir := filepath.Join(dataDir, "innodb", "_xmysql_btree_records")
	if err := os.MkdirAll(sidecarDir, 0755); err != nil {
		t.Fatalf("mkdir sidecar dir: %v", err)
	}
	sidecar := `[{"Key":"azE=","Value":"djE=","PageNo":1,"SlotNo":0,"TxnID":0,"DeleteMark":false}]`
	if err := os.WriteFile(filepath.Join(sidecarDir, "space_7_page_1.json"), []byte(sidecar), 0644); err != nil {
		t.Fatalf("write sidecar: %v", err)
	}

	rows, err := adapter.FullScan(context.Background())
	if err == nil {
		t.Fatalf("expected missing index error instead of sidecar rows, got rows=%d", len(rows))
	}
	if !strings.Contains(err.Error(), "failed to get index") {
		t.Fatalf("expected missing index error, got %v", err)
	}
}

func TestEnhancedBTreeAdapterLeafChainPersistsAcrossReload(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	storage := NewStorageManager(&conf.Cfg{
		DataDir:              dataDir,
		InnodbDataDir:        filepath.Join(dataDir, "innodb"),
		InnodbBufferPoolSize: 16 * 1024 * 1024,
		InnodbPageSize:       16384,
	})
	t.Cleanup(func() {
		_ = storage.Close()
	})

	handle, err := storage.CreateTablespace("app/users")
	if err != nil {
		t.Fatalf("CreateTablespace() error = %v", err)
	}

	adapter := NewEnhancedBTreeAdapter(storage, DefaultBTreeConfig)
	if err := adapter.Init(ctx, handle.SpaceID, 3); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	for i := 0; i < 25; i++ {
		key := fmt.Sprintf("key_%03d", i)
		value := []byte(strings.Repeat(fmt.Sprintf("value_%03d", i), 120))
		if err := adapter.Insert(ctx, key, value); err != nil {
			t.Fatalf("Insert(%s) error = %v", key, err)
		}
	}

	reloaded := NewEnhancedBTreeAdapter(storage, DefaultBTreeConfig)
	if err := reloaded.Init(ctx, handle.SpaceID, adapter.rootPageNo); err != nil {
		t.Fatalf("reload Init() error = %v", err)
	}

	rows, err := reloaded.FullScan(ctx)
	if err != nil {
		t.Fatalf("FullScan() error = %v", err)
	}
	if len(rows) != 25 {
		t.Fatalf("FullScan() rows = %d, want 25", len(rows))
	}

	rangeRows, err := reloaded.RangeSearch(ctx, "key_005", "key_009")
	if err != nil {
		t.Fatalf("RangeSearch() error = %v", err)
	}
	if len(rangeRows) != 5 {
		t.Fatalf("RangeSearch() rows = %d, want 5", len(rangeRows))
	}
}

func TestEnhancedBTreeAdapterDeletesEmptyLeafAndReusesPage(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	storage := NewStorageManager(&conf.Cfg{
		DataDir:              dataDir,
		InnodbDataDir:        filepath.Join(dataDir, "innodb"),
		InnodbBufferPoolSize: 16 * 1024 * 1024,
		InnodbPageSize:       16384,
	})
	t.Cleanup(func() {
		_ = storage.Close()
	})

	handle, err := storage.CreateTablespace("app/reuse_users")
	if err != nil {
		t.Fatalf("CreateTablespace() error = %v", err)
	}

	adapter := NewEnhancedBTreeAdapter(storage, DefaultBTreeConfig)
	if err := adapter.Init(ctx, handle.SpaceID, 3); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	for i := 0; i < 25; i++ {
		key := fmt.Sprintf("key_%03d", i)
		value := []byte(strings.Repeat(fmt.Sprintf("value_%03d", i), 120))
		if err := adapter.Insert(ctx, key, value); err != nil {
			t.Fatalf("Insert(%s) error = %v", key, err)
		}
	}

	leafPages, err := adapter.GetAllLeafPages(ctx)
	if err != nil {
		t.Fatalf("GetAllLeafPages() error = %v", err)
	}
	if len(leafPages) < 2 {
		t.Fatalf("test needs split leaf chain, got pages=%v", leafPages)
	}

	// Unlike a linked heap, underflow may borrow records or merge either
	// sibling. Force root contraction, then force the next split after reopen.
	before := make(map[uint32]bool)
	for _, no := range leafPages {
		before[no] = true
	}
	for i := 0; i < 24; i++ {
		require.NoError(t, adapter.Delete(ctx, fmt.Sprintf("key_%03d", i)))
	}
	leaves, err := adapter.GetAllLeafPages(ctx)
	require.NoError(t, err)
	require.Equal(t, []uint32{adapter.rootPageNo}, leaves)
	reloaded := NewEnhancedBTreeAdapter(storage, DefaultBTreeConfig)
	defer reloaded.Close()
	require.NoError(t, reloaded.Init(ctx, handle.SpaceID, adapter.rootPageNo))
	rootBufferPage, err := storage.GetBufferPoolManager().GetPage(handle.SpaceID, adapter.rootPageNo)
	require.NoError(t, err)
	free := parsePersistentFreePageList(rootBufferPage.GetContent())
	require.NotEmpty(t, free)
	require.True(t, before[free[0]])
	for i := 25; i < 40; i++ {
		require.NoError(t, reloaded.Insert(ctx, fmt.Sprintf("key_%03d", i), bytes.Repeat([]byte("v"), 1080)))
	}
	reused, err := reloaded.GetAllLeafPages(ctx)
	require.NoError(t, err)
	require.Len(t, reused, 2)
	require.Contains(t, reused, free[0])
	for _, no := range reused {
		require.True(t, before[no], "split allocated a fresh leaf instead of reusing %v", before)
	}
	require.NoError(t, reloaded.CheckConsistency(ctx))
}

func TestEnhancedBTreeRejectsOversizedRecord(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	storage := NewStorageManager(&conf.Cfg{
		DataDir:              dataDir,
		InnodbDataDir:        filepath.Join(dataDir, "innodb"),
		InnodbBufferPoolSize: 16 * 1024 * 1024,
		InnodbPageSize:       16384,
	})
	t.Cleanup(func() { _ = storage.Close() })
	handle, err := storage.CreateTablespace("app/oversize")
	require.NoError(t, err)
	adapter := NewEnhancedBTreeAdapter(storage, DefaultBTreeConfig)
	require.NoError(t, adapter.Init(ctx, handle.SpaceID, 3))

	err = adapter.Insert(ctx, "k1", bytes.Repeat([]byte{0xAA}, 20000))
	require.ErrorIs(t, err, ErrRecordTooLarge)
}

func TestSimpleRow_SetTransactionId(t *testing.T) {
	row := &SimpleRow{data: []byte{1, 2, 3, 4, 5}}

	row.SetTransactionId(12345)

	assert.Len(t, row.data, 13)
	assert.Equal(t, byte(1), row.data[0])
	assert.Equal(t, byte(2), row.data[1])
	assert.Equal(t, byte(3), row.data[2])
	assert.Equal(t, byte(4), row.data[3])
	assert.Equal(t, byte(5), row.data[4])
	assert.Equal(t, uint64(12345), binary.LittleEndian.Uint64(row.data[5:13]))
}

func TestSimpleRowMaintainsRowHeaderAndValues(t *testing.T) {
	row := &SimpleRow{data: []byte("value"), pageNo: 41}
	row.SetNOwned(2)
	row.SetNextRowOffset(19)
	row.SetHeapNo(7)

	if row.GetNOwned() != 2 || row.GetNextRowOffset() != 19 || row.GetHeapNo() != 7 {
		t.Fatalf("row header = owned=%d next=%d heap=%d", row.GetNOwned(), row.GetNextRowOffset(), row.GetHeapNo())
	}
	if got := row.ReadValueByIndex(0).Bytes(); string(got) != string(row.data) {
		t.Fatalf("ReadValueByIndex(0) = %v, want row bytes", got)
	}
	if !row.ReadValueByIndex(1).IsNull() {
		t.Fatalf("ReadValueByIndex(1) should return NULL")
	}
	if got := row.GetPageNumber(); got != 41 {
		t.Fatalf("GetPageNumber() = %d, want 41", got)
	}
	if !row.Less(&SimpleRow{data: []byte("zz")}) {
		t.Fatal("Less should compare row bytes")
	}
}
