package manager

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

func routingFixture(t testing.TB, n int) (*EnhancedBTreeAdapter, *EnhancedBTreeIndex) {
	t.Helper()
	dir := t.TempDir()
	sm := NewStorageManager(&conf.Cfg{DataDir: dir, InnodbDataDir: filepath.Join(dir, "innodb"), InnodbBufferPoolSize: 16 << 20, InnodbPageSize: 16384})
	t.Cleanup(func() { _ = sm.Close() })
	space, err := sm.CreateTablespace("app/route")
	require.NoError(t, err)
	config := *DefaultBTreeConfig
	config.MaxCacheSize = 100000
	a := NewEnhancedBTreeAdapter(sm, &config)
	t.Cleanup(func() { _ = a.Close() })
	require.NoError(t, a.Init(context.Background(), space.SpaceID, 3))
	raw, err := a.enhancedManager.GetIndex(a.defaultIndexID)
	require.NoError(t, err)
	for i := 0; i < n; i++ {
		require.NoError(t, a.Insert(context.Background(), fmt.Sprintf("k%04d", i), bytes.Repeat([]byte{byte(i)}, 5000)))
	}
	return a, raw.(*EnhancedBTreeIndex)
}

func TestEnhancedRoutingSkipsUnrelatedLeaves(t *testing.T) {
	a, idx := routingFixture(t, 36)
	ctx := context.Background()
	_, _, err := a.Search(ctx, "k0035")
	require.NoError(t, err)
	firstNo, err := idx.GetFirstLeafPage(ctx)
	require.NoError(t, err)
	first, err := idx.GetPage(ctx, firstNo)
	require.NoError(t, err)
	before := first.PinCount
	_, _, err = a.Search(ctx, "k0034")
	require.NoError(t, err)
	_, _, err = a.Search(ctx, "missing")
	require.Error(t, err)
	rows, err := a.RangeSearch(ctx, "k0033", "k0034")
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, before, first.PinCount, "warm point, miss and bounded range must skip unrelated leaf")
}

func TestEnhancedInsertAvoidsIntermediatePageWrite(t *testing.T) {
	a, idx := routingFixture(t, 1)
	bpm := idx.storageManager.GetBufferPoolManager()
	before := atomic.LoadUint64(&bpm.stats.flushes)
	require.NoError(t, a.Insert(context.Background(), "second", []byte("second value")))
	require.Equal(t, before, atomic.LoadUint64(&bpm.stats.flushes), "only the completed XBTREC1 image should be written through the storage provider")
	fresh := NewEnhancedBTreeAdapter(idx.storageManager, idx.config)
	defer fresh.Close()
	require.NoError(t, fresh.Init(context.Background(), a.spaceID, a.rootPageNo))
	rows, err := fresh.FullScan(context.Background())
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "second value", string(rows[1].ToByte()))
}

func BenchmarkEnhancedLastKey(b *testing.B) {
	a, _ := routingFixture(b, 96)
	ctx := context.Background()
	_, _, err := a.Search(ctx, "k0095")
	require.NoError(b, err)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := a.Search(ctx, "k0095"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEnhancedInsertPage(b *testing.B) {
	a, _ := routingFixture(b, 0)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := a.Insert(ctx, i, []byte("sample payload")); err != nil {
			b.Fatal(err)
		}
	}
}

type rejectIndexPageWrite struct{ basic.StorageProvider }

func (rejectIndexPageWrite) WritePage(uint32, uint32, []byte) error {
	return fmt.Errorf("injected write failure")
}

func TestEnhancedFailedDeleteDoesNotDisappearFromDirectory(t *testing.T) {
	a, idx := routingFixture(t, 2)
	ctx := context.Background()
	bpm := idx.storageManager.GetBufferPoolManager()
	original := bpm.storage
	bpm.storage = rejectIndexPageWrite{original}
	err := a.Delete(ctx, "k0000")
	bpm.storage = original
	require.ErrorContains(t, err, "injected write failure")
	_, _, err = a.Search(ctx, "k0000")
	require.NoError(t, err)
}

func TestEnhancedBatchRoutingAcrossEvictionCompactionAndReuse(t *testing.T) {
	a, idx := routingFixture(t, 39)
	ctx := context.Background()
	for _, key := range []string{"k0000", "k0004", "k0036", "k0037", "k0038"} {
		require.NoError(t, a.Delete(ctx, key))
	}
	require.NoError(t, a.Insert(ctx, []byte{0, 0xff}, bytes.Repeat([]byte("x"), 8000)))
	// Rebuild from disk with a cache smaller than the chain.
	config := *idx.config
	config.MaxCacheSize = 4
	fresh := NewEnhancedBTreeAdapter(idx.storageManager, &config)
	defer fresh.Close()
	require.NoError(t, fresh.Init(ctx, a.spaceID, a.rootPageNo))
	keys := map[string]struct{}{"k0001": {}, "k0004": {}, "k0005": {}, "k0035": {}, "missing": {}, string([]byte{0, 0xff}): {}}
	for _, reader := range []*EnhancedBTreeAdapter{a, fresh} {
		rows, err := reader.FetchByStorageKeys(ctx, keys)
		require.NoError(t, err)
		require.Len(t, rows, 4)
		require.Equal(t, []byte{'x', 1, 5, 35}, []byte{rows[0].ToByte()[0], rows[1].ToByte()[0], rows[2].ToByte()[0], rows[3].ToByte()[0]})
	}
}

func TestEnhancedBatchSharesBranchesAndPreservesDuplicates(t *testing.T) {
	a, idx := routingFixture(t, 36)
	ctx := context.Background()
	for i := 0; i < 9; i++ {
		require.NoError(t, a.Insert(ctx, "k0010", make([]byte, 5000)))
	}
	root, err := idx.GetPage(ctx, a.rootPageNo)
	require.NoError(t, err)
	before := root.PinCount
	rows, err := a.FetchByStorageKeys(ctx, map[string]struct{}{"k0001": {}, "k0010": {}, "k0011": {}, "k0034": {}, "not-found": {}})
	require.NoError(t, err)
	require.Len(t, rows, 13)
	require.Equal(t, before+1, root.PinCount)
}
