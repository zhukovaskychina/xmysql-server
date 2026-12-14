package engine

import (
	"encoding/binary"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

func TestExactTopKMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	rows := randomRows(t, rng, 10000, 16)
	queryVec := randomVector(t, rng, 16)
	got := exactTopK(rows, queryVec, 10, vector.L2)
	want := bruteForceTopK(rows, queryVec, 10, vector.L2)
	require.Equal(t, want, got)
}

func TestExactTopKWithOffPageVector(t *testing.T) {
	ref := basic.OffPageRef{SpaceID: 1, PageNo: 2, Offset: 0, Length: 4 * 3072}
	row := &InsertRowData{ColumnValues: map[string]interface{}{"v": ref}}
	loader := &fakeVectorLoader{data: map[basic.OffPageRef][]byte{ref: vectorOfDim(t, 3072)}}
	got := exactTopKWithLoader([]*InsertRowData{row}, loader.data[ref], 1, vector.L2, loader)
	require.Len(t, got, 1)
	require.Equal(t, ref, got[0].ColumnValues["v"])
	require.Equal(t, 1, loader.calls)
}

func randomRows(t *testing.T, rng *rand.Rand, count, dim int) []*InsertRowData {
	t.Helper()
	rows := make([]*InsertRowData, 0, count)
	for i := 0; i < count; i++ {
		rows = append(rows, &InsertRowData{ColumnValues: map[string]interface{}{
			"id": int64(i),
			"v":  randomVector(t, rng, dim),
		}})
	}
	return rows
}

func randomVector(t *testing.T, rng *rand.Rand, dim int) []byte {
	t.Helper()
	out := make([]byte, 4*dim)
	for i := 0; i < dim; i++ {
		binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(rng.Float32()))
	}
	return out
}

func vectorOfDim(t *testing.T, dim int) []byte {
	t.Helper()
	out := make([]byte, 4*dim)
	for i := 0; i < dim; i++ {
		binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(float32(i%7)))
	}
	return out
}

func bruteForceTopK(rows []*InsertRowData, query []byte, k int, metric vector.Metric) []*InsertRowData {
	type candidate struct {
		row      *InsertRowData
		distance float64
	}
	candidates := make([]candidate, 0, len(rows))
	for _, row := range rows {
		raw, ok := row.ColumnValues["v"].([]byte)
		if !ok {
			continue
		}
		distance, err := vector.Distance(query, raw, metric)
		if err != nil {
			continue
		}
		candidates = append(candidates, candidate{row: row, distance: distance})
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].distance < candidates[j].distance
	})
	if k > len(candidates) {
		k = len(candidates)
	}
	out := make([]*InsertRowData, 0, k)
	for i := 0; i < k; i++ {
		out = append(out, candidates[i].row)
	}
	return out
}

type fakeVectorLoader struct {
	data  map[basic.OffPageRef][]byte
	calls int
}

func (l *fakeVectorLoader) Load(ref basic.OffPageRef) ([]byte, error) {
	l.calls++
	return l.data[ref], nil
}
