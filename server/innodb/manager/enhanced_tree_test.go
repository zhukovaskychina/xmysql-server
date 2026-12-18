package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

func TestPersistentTreeRecursiveSplitAndCollapse(t *testing.T) {
	ctx := context.Background()
	a, idx := routingFixture(t, 0)
	// Large fixed prefixes force internal as well as leaf splits on real 16 KiB pages.
	key := func(i int) []byte { return []byte(fmt.Sprintf("%02048d", i)) }
	order := rand.New(rand.NewSource(81)).Perm(90)
	for _, i := range order {
		require.NoError(t, a.Insert(ctx, key(i), bytes.Repeat([]byte{byte(i)}, 3100)))
	}
	root, err := idx.GetPage(ctx, idx.GetRootPageNo())
	require.NoError(t, err)
	require.GreaterOrEqual(t, int(root.Level), 2)
	require.NoError(t, a.CheckConsistency(ctx))
	fresh := NewEnhancedBTreeAdapter(idx.storageManager, idx.config)
	defer fresh.Close()
	require.NoError(t, fresh.Init(ctx, a.spaceID, a.rootPageNo))
	raw, err := fresh.enhancedManager.GetIndex(fresh.defaultIndexID)
	require.NoError(t, err)
	reopened := raw.(*EnhancedBTreeIndex)
	r, err := reopened.Search(ctx, key(67))
	require.NoError(t, err)
	require.Equal(t, byte(67), r.Value[0])
	require.LessOrEqual(t, len(reopened.pageCache), int(root.Level)+1, "cold point lookup must only read the search path")
	rows, err := fresh.RangeSearch(ctx, key(17), key(61))
	require.NoError(t, err)
	require.Len(t, rows, 45)
	for i, r := range rows {
		require.Equal(t, byte(i+17), r.ToByte()[0])
	}
	for _, i := range order[:89] {
		require.NoError(t, fresh.Delete(ctx, key(i)))
		require.NoError(t, fresh.CheckConsistency(ctx))
	}
	root, err = reopened.GetPage(ctx, a.rootPageNo)
	require.NoError(t, err)
	require.Zero(t, root.Level)
	require.Len(t, root.Records, 1)
	require.Equal(t, key(order[89]), root.Records[0].Key)
}

func TestPersistentTreeRebuildBeyondCacheAndDuplicates(t *testing.T) {
	a, idx := routingFixture(t, 0)
	ctx := context.Background()
	idx.config.MaxCacheSize = 5
	for i := 0; i < 70; i++ {
		require.NoError(t, a.Insert(ctx, i%11, bytes.Repeat([]byte{byte(i)}, 5000)))
	}
	require.NoError(t, a.enhancedManager.RebuildIndex(ctx, a.defaultIndexID))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 70)
	keys := []string{}
	for _, r := range rows {
		keys = append(keys, string(r.GetPrimaryKey().Raw().([]byte)))
	}
	require.True(t, sort.StringsAreSorted(keys))
	for i := 0; i < 7; i++ {
		rs, err := a.RangeSearch(ctx, 0, 0)
		require.NoError(t, err)
		require.Len(t, rs, 7-i)
		require.NoError(t, a.Delete(ctx, 0))
	}
	require.NoError(t, a.CheckConsistency(ctx))
}

func TestPersistentTreeMigratesOverlappingLeaves(t *testing.T) {
	a, idx := routingFixture(t, 0)
	ctx := context.Background()
	second, err := idx.AllocatePage(ctx)
	require.NoError(t, err)
	bpm := idx.storageManager.GetBufferPoolManager()
	for i, no := range []uint32{a.rootPageNo, second} {
		data := idx.initializeEmptyPageForPage(no)
		if i == 0 {
			binary.LittleEndian.PutUint32(data[12:], second)
		} else {
			binary.LittleEndian.PutUint32(data[8:], a.rootPageNo)
		}
		b := append([]byte("XBTREC1"), 0, 2)
		for _, k := range [][]byte{{'z', 'b'}, {'c', 'a'}}[i] {
			b = append(b, 0, 0, 0, 0, 1, 0, 0, 0, 1, k, k)
		}
		copy(data[256:], b)
		require.NoError(t, bpm.storage.WritePage(a.spaceID, no, data))
		bpm.lruCache.Remove(a.spaceID, no)
	}
	fresh := NewEnhancedBTreeAdapter(idx.storageManager, idx.config)
	defer fresh.Close()
	require.NoError(t, fresh.Init(ctx, a.spaceID, a.rootPageNo))
	rows, err := fresh.FullScan(ctx)
	require.NoError(t, err)
	var got []byte
	for _, r := range rows {
		got = append(got, r.ToByte()[0])
	}
	require.Equal(t, "abcz", string(got))
	require.NoError(t, fresh.CheckConsistency(ctx))
}

type interruptTreeWrite struct {
	basic.StorageProvider
	armed bool
	root  uint32
}

func (s *interruptTreeWrite) WritePage(space, page uint32, data []byte) error {
	if s.armed {
		return fmt.Errorf("interrupted after publishing root")
	}
	err := s.StorageProvider.WritePage(space, page, data)
	if page == s.root && binary.LittleEndian.Uint32(data[80:]) != 0 {
		s.armed = true
	}
	return err
}

func TestPersistentTreeReplayAfterInterruptedSplit(t *testing.T) {
	a, idx := routingFixture(t, 3)
	ctx := context.Background()
	bpm := idx.storageManager.GetBufferPoolManager()
	storage := bpm.storage
	bpm.storage = &interruptTreeWrite{StorageProvider: storage, root: a.rootPageNo}
	err := a.Insert(ctx, "k0003", bytes.Repeat([]byte{3}, 5000))
	bpm.storage = storage
	require.ErrorContains(t, err, "interrupted")
	require.False(t, idx.IsLoaded())
	for i := 0; i < 2; i++ {
		fresh := NewEnhancedBTreeAdapter(idx.storageManager, idx.config)
		require.NoError(t, fresh.Init(ctx, a.spaceID, a.rootPageNo))
		rows, err := fresh.FullScan(ctx)
		require.NoError(t, err)
		require.Len(t, rows, 4)
		for j, r := range rows {
			require.Equal(t, byte(j), r.ToByte()[0])
		}
		require.NoError(t, fresh.CheckConsistency(ctx))
		require.NoError(t, fresh.Close())
	}
}

func TestPersistentTreeCorruptRootNeverCreatesReplacement(t *testing.T) {
	a, idx := routingFixture(t, 10)
	img, err := idx.readImage(a.rootPageNo)
	require.NoError(t, err)
	img[300] ^= 1
	require.NoError(t, idx.storageManager.GetBufferPoolManager().storage.WritePage(a.spaceID, a.rootPageNo, img))
	fresh := NewEnhancedBTreeAdapter(idx.storageManager, idx.config)
	defer fresh.Close()
	require.ErrorContains(t, fresh.Init(context.Background(), a.spaceID, a.rootPageNo), "checksum")
}

func TestPersistentTreeMixedOperations(t *testing.T) {
	m, _ := newTestEnhancedBTreeManagerForP0(t)
	ctx := context.Background()
	idx, err := m.CreateIndex(ctx, newTestIndexMetadataForP0())
	require.NoError(t, err)
	r := rand.New(rand.NewSource(507))
	want := map[string][]byte{}
	for n := 0; n < 1200; n++ {
		key := fmt.Sprintf("%04d", r.Intn(125))
		if _, ok := want[key]; ok {
			require.NoError(t, idx.Delete(ctx, []byte(key)))
			delete(want, key)
		} else {
			value := bytes.Repeat([]byte{byte(n)}, r.Intn(14000)+1)
			require.NoError(t, idx.Insert(ctx, []byte(key), value))
			want[key] = value
		}
		if n%40 == 0 {
			require.NoError(t, idx.CheckConsistency(ctx))
			got, err := idx.RangeSearch(ctx, nil, []byte("9999"))
			require.NoError(t, err)
			require.Len(t, got, len(want))
			for _, row := range got {
				require.Equal(t, want[string(row.Key)], row.Value)
			}
		}
	}
}

func TestPersistentTreeIteratorVisitsAllSlots(t *testing.T) {
	_, idx := routingFixture(t, 31)
	it, err := idx.Iterator(context.Background())
	require.NoError(t, err)
	defer it.Close()
	var got []int
	for it.HasNext() {
		r, err := it.Next()
		require.NoError(t, err)
		got = append(got, int(r.Value[0]))
	}
	require.Len(t, got, 31)
	for i, v := range got {
		require.Equal(t, i, v)
	}
	require.NoError(t, it.SeekLast())
	for i := 29; i >= 0; i-- {
		r, err := it.Prev()
		require.NoError(t, err)
		require.Equal(t, byte(i), r.Value[0])
	}
}

func TestPersistentTreeRealRestart(t *testing.T) {
	a, idx := routingFixture(t, 42)
	root, space := a.rootPageNo, a.spaceID
	cfg := *idx.storageManager.config
	require.NoError(t, a.Close())
	require.NoError(t, idx.storageManager.Close())
	sm := NewStorageManager(&cfg)
	defer sm.Close()
	fresh := NewEnhancedBTreeAdapter(sm, idx.config)
	defer fresh.Close()
	ctx := context.Background()
	require.NoError(t, fresh.Init(ctx, space, root))
	require.NoError(t, fresh.CheckConsistency(ctx))
	for i := 0; i < 42; i++ {
		_, _, err := fresh.Search(ctx, fmt.Sprintf("k%04d", i))
		require.NoError(t, err)
	}
	require.NoError(t, fresh.Insert(ctx, "k0042", bytes.Repeat([]byte{42}, 15000)))
	require.NoError(t, fresh.CheckConsistency(ctx))
	require.NoError(t, fresh.enhancedManager.DropIndex(ctx, fresh.defaultIndexID))
}

func TestPersistentTreeRejectsUnrepresentableBranchBeforePublishing(t *testing.T) {
	a, _ := routingFixture(t, 0)
	ctx := context.Background()
	for i := 0; i < 10; i++ {
		k := bytes.Repeat([]byte{byte(i)}, 9000)
		if err := a.Insert(ctx, k, []byte("v")); err != nil {
			require.ErrorIs(t, err, ErrRecordTooLarge)
			break
		}
		require.NoError(t, a.CheckConsistency(ctx))
	}
}

func TestPersistentTreeRefusesMissingSpaceSync(t *testing.T) {
	_, idx := routingFixture(t, 0)
	require.Error(t, idx.storageManager.GetBufferPoolManager().storage.Sync(91234567))
}

func TestPersistentTreePageAccounting(t *testing.T) {
	a, idx := routingFixture(t, 36)
	ctx := context.Background()
	check := func() {
		inv, err := idx.inspect(ctx, false)
		require.NoError(t, err)
		require.Equal(t, uint64(len(inv.pages)), idx.metadata.PageCount)
		for _, no := range inv.free {
			require.NotContains(t, idx.pageCache, no)
		}
	}
	check()
	require.NoError(t, idx.LoadFromStorage(ctx))
	check()
	for i := 0; i < 35; i++ {
		require.NoError(t, a.Delete(ctx, fmt.Sprintf("k%04d", i)))
	}
	check()
}

func TestPersistentTreeDeleteVariableFences(t *testing.T) {
	ctx := context.Background()
	_, idx := routingFixture(t, 0)
	rng := rand.New(rand.NewSource(28))
	keys := make([][]byte, 320)
	for _, i := range rng.Perm(len(keys)) {
		k := append(binary.BigEndian.AppendUint32(nil, uint32(i)), make([]byte, rng.Intn(5300))...)
		keys[i] = k
		require.NoError(t, idx.Insert(ctx, k, make([]byte, 1200+rng.Intn(4800))))
	}
	require.NoError(t, idx.CheckConsistency(ctx))
	for j, i := range rng.Perm(len(keys)) {
		require.NoError(t, idx.Delete(ctx, keys[i]), "delete %d", j)
		if j%8 == 0 {
			require.NoError(t, idx.CheckConsistency(ctx), "delete %d", j)
		}
	}
	require.NoError(t, idx.CheckConsistency(ctx))
}

func TestPersistentTreeSingleRecordIteratorPeek(t *testing.T) {
	_, idx := routingFixture(t, 1)
	it, err := idx.Iterator(context.Background())
	require.NoError(t, err)
	defer it.Close()
	require.True(t, it.HasNext())
	require.True(t, it.HasNext())
	r, err := it.Next()
	require.NoError(t, err)
	require.Equal(t, "k0000", string(r.Key))
	require.False(t, it.HasNext())
}

type failingSplitStore struct {
	rejectIndexPageWrite
	pages map[uint32]bool
}

func (s *failingSplitStore) AllocatePage(space uint32) (uint32, error) {
	no, err := s.StorageProvider.AllocatePage(space)
	if err == nil {
		s.pages[no] = true
	}
	return no, err
}

func (s *failingSplitStore) FreePage(space, no uint32) error {
	if err := s.StorageProvider.FreePage(space, no); err != nil {
		return err
	}
	delete(s.pages, no)
	return nil
}

func TestPersistentTreeAbortBeforeRootPublication(t *testing.T) {
	a, idx := routingFixture(t, 3)
	ctx := context.Background()
	bpm := idx.storageManager.GetBufferPoolManager()
	storage := bpm.storage
	fault := &failingSplitStore{rejectIndexPageWrite{storage}, make(map[uint32]bool)}
	bpm.storage = fault
	err := a.Insert(ctx, "k0003", make([]byte, 5000))
	bpm.storage = storage
	require.Error(t, err)
	require.NoError(t, idx.CheckConsistency(ctx))
	require.Empty(t, fault.pages)
	require.NoError(t, a.Insert(ctx, "k0003", make([]byte, 5000)))
	require.NoError(t, idx.CheckConsistency(ctx))
}
