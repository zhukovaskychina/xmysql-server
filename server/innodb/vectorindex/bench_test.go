package vectorindex

import (
	"container/heap"
	"encoding/binary"
	"errors"
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

const (
	acceptanceCount    = 100_000
	acceptanceDim      = 128
	acceptanceClusters = 1000
	acceptanceNoise    = 0.1
)

func syntheticVector(rng *rand.Rand, dim int) []byte {
	vec := make([]byte, 4*dim)
	for d := 0; d < dim; d++ {
		binary.LittleEndian.PutUint32(vec[d*4:], math.Float32bits(float32(rng.NormFloat64())))
	}
	return vec
}

func clusterCenters(dim int) [][]byte {
	rng := rand.New(rand.NewSource(7))
	centers := make([][]byte, acceptanceClusters)
	for i := range centers {
		centers[i] = syntheticVector(rng, dim)
	}
	return centers
}

// Clustered Gaussian mixtures approximate real embedding sets; i.i.d.
// high-dimensional vectors are distance-concentrated and not representative.
func clusteredVector(rng *rand.Rand, centers [][]byte, dim int) []byte {
	center := centers[rng.Intn(len(centers))]
	vec := make([]byte, 4*dim)
	for d := 0; d < dim; d++ {
		base := math.Float32frombits(binary.LittleEndian.Uint32(center[d*4:]))
		binary.LittleEndian.PutUint32(vec[d*4:], math.Float32bits(base+float32(acceptanceNoise*rng.NormFloat64())))
	}
	return vec
}

func buildSyntheticIndex(t testing.TB, count, dim int) *Index {
	t.Helper()
	idx := New(Params{M: 16, EfConstruction: 64, MaxLevel: 16, Metric: vector.L2, Seed: 1}, dim)
	rng := rand.New(rand.NewSource(1))
	centers := clusterCenters(dim)
	key := make([]byte, 8)
	for i := 0; i < count; i++ {
		vec := clusteredVector(rng, centers, dim)
		if err := idx.Insert(uint64(i), vec); err != nil {
			t.Fatalf("insert node %d: %v", i, err)
		}
		binary.BigEndian.PutUint64(key, uint64(i))
		idx.setLocator(uint64(i), Locator{Key: append([]byte(nil), key...), Hash: LocatorHash(key)})
	}
	return idx
}

type countingStore struct {
	pages uint32
}

func (s *countingStore) ReadPage(uint32) ([]byte, error) { return nil, errors.New("unused") }
func (s *countingStore) WritePage(uint32, []byte) error { return nil }
func (s *countingStore) AllocatePage() (uint32, error) {
	page := s.pages
	s.pages++
	return page, nil
}
func (s *countingStore) Sync() error  { return nil }
func (s *countingStore) Close() error { return nil }

func bruteForceIDs(idx *Index, query []byte, k int) map[uint64]struct{} {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	best := make([]candidate, 0, len(idx.nodes))
	for id, node := range idx.nodes {
		distance, err := idx.distance(query, node.vec)
		if err != nil {
			continue
		}
		best = append(best, candidate{id: id, distance: distance})
	}
	sort.Slice(best, func(i, j int) bool { return best[i].distance < best[j].distance })
	truth := make(map[uint64]struct{}, k)
	for i := 0; i < k && i < len(best); i++ {
		truth[best[i].id] = struct{}{}
	}
	return truth
}

func measureRecall(t testing.TB, idx *Index, queries, k, ef int) float64 {
	t.Helper()
	rng := rand.New(rand.NewSource(2))
	centers := clusterCenters(idx.dim)
	total, found := 0, 0
	for i := 0; i < queries; i++ {
		query := clusteredVector(rng, centers, idx.dim)
		hits := idx.Search(query, k, ef)
		truth := bruteForceIDs(idx, query, k)
		for _, hit := range hits {
			if _, ok := truth[hit.ID]; ok {
				found++
			}
		}
		total += len(hits)
	}
	if total == 0 {
		return 0
	}
	return float64(found) / float64(total)
}

func measureSearchLatency(idx *Index, queries [][]byte, k, ef int) (time.Duration, time.Duration) {
	durations := make([]time.Duration, 0, len(queries))
	for _, query := range queries {
		started := time.Now()
		idx.Search(query, k, ef)
		durations = append(durations, time.Since(started))
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p50 := durations[len(durations)*50/100]
	p99 := durations[len(durations)*99/100]
	return p50, p99
}

func estimatedGraphBytes(idx *Index) int64 {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	var total int64
	for _, node := range idx.nodes {
		total += int64(len(node.vec))
		for _, layer := range node.neighbors {
			total += int64(len(layer) * 8)
		}
	}
	return total
}

func TestRecallAt10Acceptance(t *testing.T) {
	if testing.Short() {
		t.Skip("short mode")
	}
	const count = acceptanceCount
	const dim = acceptanceDim
	started := time.Now()
	idx := buildSyntheticIndex(t, count, dim)
	buildElapsed := time.Since(started)

	recallStarted := time.Now()
	recall := measureRecall(t, idx, 200, 10, 100)
	recallElapsed := time.Since(recallStarted)

	queries := benchmarkQuerySet(rand.New(rand.NewSource(4)), clusterCenters(dim), dim, 200)
	p50, p99 := measureSearchLatency(idx, queries, 10, 100)

	store := &countingStore{}
	if err := persistIndex(idx, store); err != nil {
		t.Fatalf("persist synthetic index: %v", err)
	}

	t.Logf("recall@10=%.4f nodes=%d dim=%d build=%s recall-run=%s p50=%s p99=%s graph=%dMiB sidecar=%d pages (%dMiB)",
		recall, count, dim, buildElapsed, recallElapsed, p50, p99, estimatedGraphBytes(idx)/(1<<20),
		store.pages, int64(store.pages)*int64(VectorPageSize)/(1<<20))
	require.GreaterOrEqual(t, recall, 0.95)
}

func benchmarkQuerySet(rng *rand.Rand, centers [][]byte, dim, count int) [][]byte {
	queries := make([][]byte, count)
	for i := range queries {
		queries[i] = clusteredVector(rng, centers, dim)
	}
	return queries
}

func BenchmarkHNSWSearch(b *testing.B) {
	const count = 20_000
	const dim = 128
	idx := buildSyntheticIndex(b, count, dim)
	queries := benchmarkQuerySet(rand.New(rand.NewSource(3)), clusterCenters(dim), dim, 256)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx.Search(queries[i%len(queries)], 10, 100)
	}
}

func BenchmarkExactScan(b *testing.B) {
	const count = 20_000
	const dim = 128
	idx := buildSyntheticIndex(b, count, dim)
	queries := benchmarkQuerySet(rand.New(rand.NewSource(3)), clusterCenters(dim), dim, 256)
	idx.mu.RLock()
	nodes := make([][]byte, 0, len(idx.nodes))
	for _, node := range idx.nodes {
		nodes = append(nodes, node.vec)
	}
	idx.mu.RUnlock()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		query := queries[i%len(queries)]
		best := &maxHeap{}
		heap.Init(best)
		for _, vec := range nodes {
			distance, err := vector.Distance(query, vec, vector.L2)
			if err != nil {
				continue
			}
			if best.Len() < 10 {
				heap.Push(best, candidate{distance: distance})
				continue
			}
			if distance < (*best)[0].distance {
				heap.Pop(best)
				heap.Push(best, candidate{distance: distance})
			}
		}
	}
}
