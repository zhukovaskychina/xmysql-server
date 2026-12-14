package vectorindex

import (
	"encoding/binary"
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

func TestHNSWRecall(t *testing.T) {
	idx := New(Params{M: 16, EfConstruction: 64, MaxLevel: 16, Metric: vector.L2, Seed: 1}, 32)
	rows := randomVectors(5000, 32, 1)
	for i, v := range rows {
		require.NoError(t, idx.Insert(uint64(i), v))
	}
	hits := idx.Search(rows[0], 10, 100)
	require.GreaterOrEqual(t, recallAtK(hits, bruteForce(rows, rows[0], 10)), 0.95)
}

func TestHNSWDeleteSkips(t *testing.T) {
	idx := New(Params{M: 8, EfConstruction: 32, MaxLevel: 8, Metric: vector.L2, Seed: 2}, 8)
	for i := 0; i < 100; i++ {
		_ = idx.Insert(uint64(i), randVec(8))
	}
	idx.Delete(0)
	query := randVec(8)
	for _, hit := range idx.Search(query, 100, 100) {
		require.NotEqual(t, uint64(0), hit.ID)
	}
}

var testRand = rand.New(rand.NewSource(99))

func randomVectors(count, dim int, seed int64) [][]byte {
	rng := rand.New(rand.NewSource(seed))
	rows := make([][]byte, 0, count)
	for i := 0; i < count; i++ {
		rows = append(rows, randomVectorWith(rng, dim))
	}
	return rows
}

func randVec(dim int) []byte {
	return randomVectorWith(testRand, dim)
}

func randomVectorWith(rng *rand.Rand, dim int) []byte {
	out := make([]byte, 4*dim)
	for i := 0; i < dim; i++ {
		binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(rng.Float32()))
	}
	return out
}

func bruteForce(rows [][]byte, query []byte, k int) []uint64 {
	type candidate struct {
		id       uint64
		distance float64
	}
	candidates := make([]candidate, 0, len(rows))
	for i, row := range rows {
		distance, err := vector.Distance(query, row, vector.L2)
		if err != nil {
			continue
		}
		candidates = append(candidates, candidate{id: uint64(i), distance: distance})
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].distance < candidates[j].distance
	})
	if k > len(candidates) {
		k = len(candidates)
	}
	out := make([]uint64, 0, k)
	for i := 0; i < k; i++ {
		out = append(out, candidates[i].id)
	}
	return out
}

func recallAtK(hits []Hit, want []uint64) float64 {
	if len(want) == 0 {
		return 1
	}
	expected := make(map[uint64]struct{}, len(want))
	for _, id := range want {
		expected[id] = struct{}{}
	}
	found := 0
	for _, hit := range hits {
		if _, ok := expected[hit.ID]; ok {
			found++
		}
	}
	return float64(found) / float64(len(want))
}
