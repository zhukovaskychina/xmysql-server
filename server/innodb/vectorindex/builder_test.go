package vectorindex

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

func TestBuildAndReopen(t *testing.T) {
	src := newFakeRowSource(1000, 16, 7)
	store := newMemoryStore()
	idx, err := Build(context.Background(), src, Params{M: 16, EfConstruction: 64, MaxLevel: 16, Metric: vector.L2, Seed: 1}, 16, store)
	require.NoError(t, err)
	hits := idx.Search(src.Vector(0), 5, 100)
	require.NotEmpty(t, hits)
	locator, ok := idx.Locator(hits[0].ID)
	require.True(t, ok)
	require.Equal(t, []byte("k0"), locator.Key)

	reopened, err := Open(store)
	require.NoError(t, err)
	require.Equal(t, idx.Len(), reopened.Len())
	reopenedLocator, ok := reopened.Locator(0)
	require.True(t, ok)
	require.Equal(t, []byte("k0"), reopenedLocator.Key)
}

type fakeRowSource struct {
	keys  [][]byte
	vecs  [][]byte
	count int
}

func newFakeRowSource(count, dim int, seed int64) *fakeRowSource {
	rng := rand.New(rand.NewSource(seed))
	src := &fakeRowSource{
		keys:  make([][]byte, 0, count),
		vecs:  make([][]byte, 0, count),
		count: count,
	}
	for i := 0; i < count; i++ {
		vec := make([]byte, 4*dim)
		for d := 0; d < dim; d++ {
			binary.LittleEndian.PutUint32(vec[d*4:], math.Float32bits(rng.Float32()))
		}
		src.keys = append(src.keys, []byte(fmt.Sprintf("k%d", i)))
		src.vecs = append(src.vecs, vec)
	}
	return src
}

func (s *fakeRowSource) ForEach(ctx context.Context, fn func(key []byte, vec []byte) error) error {
	for i := range s.keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(s.keys[i], s.vecs[i]); err != nil {
			return err
		}
	}
	return nil
}

func (s *fakeRowSource) Vector(index int) []byte {
	return s.vecs[index]
}

type memoryStore struct {
	pages map[uint32][]byte
	next  uint32
}

func newMemoryStore() *memoryStore {
	return &memoryStore{pages: make(map[uint32][]byte)}
}

func (s *memoryStore) ReadPage(pageNo uint32) ([]byte, error) {
	page, ok := s.pages[pageNo]
	if !ok {
		return nil, fmt.Errorf("page %d not found", pageNo)
	}
	return append([]byte(nil), page...), nil
}

func (s *memoryStore) WritePage(pageNo uint32, data []byte) error {
	if len(data) != VectorPageSize {
		return fmt.Errorf("page %d has %d bytes", pageNo, len(data))
	}
	s.pages[pageNo] = append([]byte(nil), data...)
	return nil
}

func (s *memoryStore) AllocatePage() (uint32, error) {
	pageNo := s.next
	s.next++
	return pageNo, nil
}

func (s *memoryStore) Sync() error  { return nil }
func (s *memoryStore) Close() error { return nil }
