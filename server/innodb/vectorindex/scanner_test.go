package vectorindex

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

type Row struct {
	ID int
}

type fakeFetcher struct {
	rows  map[string]*Row
	calls int
}

func (f *fakeFetcher) Fetch(key []byte) (interface{}, bool, error) {
	f.calls++
	row, ok := f.rows[string(key)]
	if !ok {
		return nil, false, nil
	}
	return row, true, nil
}

// orderedRowSource yields vectors whose L2 distance to the zero vector grows
// with the node index, so search order is deterministic.
type orderedRowSource struct {
	keys [][]byte
	vecs [][]byte
}

func newOrderedRowSource(count, dim int) *orderedRowSource {
	src := &orderedRowSource{}
	for i := 0; i < count; i++ {
		vec := make([]byte, 4*dim)
		binary.LittleEndian.PutUint32(vec, math.Float32bits(float32(i)))
		src.keys = append(src.keys, []byte(fmt.Sprintf("k%d", i)))
		src.vecs = append(src.vecs, vec)
	}
	return src
}

func (s *orderedRowSource) ForEach(ctx context.Context, fn func(key []byte, vec []byte) error) error {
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

func (s *orderedRowSource) Vector(index int) []byte {
	return s.vecs[index]
}

func buildScannerIndex(t *testing.T) (*Index, *orderedRowSource) {
	t.Helper()
	src := newOrderedRowSource(10, 16)
	idx, err := Build(context.Background(), src, Params{M: 16, EfConstruction: 64, MaxLevel: 16, Metric: vector.L2, Seed: 1}, 16, newMemoryStore())
	require.NoError(t, err)
	return idx, src
}

func TestSearchWithFetchUsesLocatorKey(t *testing.T) {
	idx, src := buildScannerIndex(t)
	f := &fakeFetcher{rows: map[string]*Row{
		"k0": {ID: 0},
		"k1": {ID: 1},
		"k2": {ID: 2},
	}}
	hits, err := idx.SearchWithFetch(src.Vector(0), 3, 50, f)
	require.NoError(t, err)
	require.Len(t, hits, 3)
	require.Equal(t, []byte("k0"), hits[0].Key)
	require.Equal(t, &Row{ID: 0}, hits[0].Payload)
	require.Equal(t, 3, f.calls)
}

func TestSearchWithFetchSkipsInvisibleRows(t *testing.T) {
	idx, src := buildScannerIndex(t)
	rows := make(map[string]*Row)
	for i := 1; i < 6; i++ {
		rows[fmt.Sprintf("k%d", i)] = &Row{ID: i}
	}
	f := &fakeFetcher{rows: rows}
	hits, err := idx.SearchWithFetch(src.Vector(0), 3, 50, f)
	require.NoError(t, err)
	require.Len(t, hits, 3)
	require.Equal(t, []byte("k1"), hits[0].Key)
	require.Equal(t, &Row{ID: 1}, hits[0].Payload)
	require.Equal(t, 4, f.calls)
}

func TestLocatorReturnsKeyCopy(t *testing.T) {
	idx, _ := buildScannerIndex(t)
	locator, ok := idx.Locator(0)
	require.True(t, ok)
	locator.Key[0] = 'x'

	reread, ok := idx.Locator(0)
	require.True(t, ok)
	require.Equal(t, []byte("k0"), reread.Key)
}
