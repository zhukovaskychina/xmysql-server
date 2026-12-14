package vectorindex

import (
	"container/heap"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

type hnswNode struct {
	id        uint64
	vec       []byte
	level     int
	neighbors [][]uint64
	deleted   bool
}

// Index is an in-memory HNSW graph. Deletions are tombstones that search
// skips; a rebuild reclaims them at the store layer.
type Index struct {
	mu sync.RWMutex

	params   Params
	dim      int
	rng      *rand.Rand
	nodes    map[uint64]*hnswNode
	locators map[uint64]Locator
	entry    uint64
	hasEntry bool
	maxLevel int
	live     int
}

func New(p Params, dim int) *Index {
	p = p.normalized()
	return &Index{
		params: p,
		dim:    dim,
		rng:      rand.New(rand.NewSource(p.Seed)),
		nodes:    make(map[uint64]*hnswNode),
		locators: make(map[uint64]Locator),
	}
}

func (idx *Index) Insert(id uint64, vec []byte) error {
	if err := vector.Validate(vec); err != nil {
		return err
	}
	if idx.dim > 0 && vector.Dimension(vec) != idx.dim {
		return fmt.Errorf("hnsw: vector dimension %d does not match index dimension %d", vector.Dimension(vec), idx.dim)
	}

	idx.mu.Lock()
	defer idx.mu.Unlock()

	if _, exists := idx.nodes[id]; exists {
		return fmt.Errorf("hnsw: id %d already exists", id)
	}

	level := idx.sampleLevelLocked()
	node := &hnswNode{
		id:        id,
		vec:       append([]byte(nil), vec...),
		level:     level,
		neighbors: make([][]uint64, level+1),
	}
	idx.nodes[id] = node
	idx.live++

	if !idx.hasEntry {
		idx.entry = id
		idx.hasEntry = true
		idx.maxLevel = level
		return nil
	}

	ep := idx.entry
	for layer := idx.maxLevel; layer > level; layer-- {
		ep = idx.greedyLocked(node.vec, ep, layer)
	}
	for layer := minInt(level, idx.maxLevel); layer >= 0; layer-- {
		candidates := idx.searchLayerLocked(node.vec, ep, idx.params.EfConstruction, layer)
		selected := idx.selectNeighborsLocked(node.vec, candidates, idx.params.M)
		node.neighbors[layer] = selected
		for _, neighborID := range selected {
			neighbor := idx.nodes[neighborID]
			if neighbor == nil || layer >= len(neighbor.neighbors) {
				continue
			}
			neighbor.neighbors[layer] = append(neighbor.neighbors[layer], id)
			idx.pruneNeighborsLocked(neighbor, layer, idx.maxNeighbors(layer))
		}
		if len(candidates) > 0 {
			ep = candidates[0].id
		}
	}
	if level > idx.maxLevel {
		idx.entry = id
		idx.maxLevel = level
	}
	return nil
}

func (idx *Index) Search(query []byte, k, ef int) []Hit {
	if k <= 0 {
		return nil
	}
	if err := vector.Validate(query); err != nil {
		return nil
	}
	if idx.dim > 0 && vector.Dimension(query) != idx.dim {
		return nil
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if !idx.hasEntry {
		return nil
	}
	if ef < k {
		ef = k
	}
	entry := idx.entry
	for layer := idx.maxLevel; layer > 0; layer-- {
		entry = idx.greedyLocked(query, entry, layer)
	}
	candidates := idx.searchLayerLocked(query, entry, ef, 0)
	hits := make([]Hit, 0, k)
	for _, candidate := range candidates {
		if len(hits) >= k {
			break
		}
		hits = append(hits, Hit{ID: candidate.id, Distance: candidate.distance})
	}
	return hits
}

func (idx *Index) Delete(id uint64) {
	idx.mu.Lock()
	defer idx.mu.Unlock()

	node := idx.nodes[id]
	if node == nil || node.deleted {
		return
	}
	node.deleted = true
	idx.live--
}

func (idx *Index) Len() int {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.live
}

func (idx *Index) Locator(nodeID uint64) (Locator, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	locator, ok := idx.locators[nodeID]
	return locator, ok
}

func (idx *Index) setLocator(nodeID uint64, locator Locator) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.locators[nodeID] = locator
}

func (idx *Index) sampleLevelLocked() int {
	u := idx.rng.Float64()
	if u <= 0 {
		u = math.SmallestNonzeroFloat64
	}
	factor := math.Log(float64(idx.params.M))
	level := 0
	if factor > 0 {
		level = int(math.Floor(-math.Log(u) / factor))
	}
	if level < 0 {
		level = 0
	}
	if level > idx.params.MaxLevel {
		level = idx.params.MaxLevel
	}
	return level
}

func (idx *Index) maxNeighbors(layer int) int {
	if layer == 0 {
		return 2 * idx.params.M
	}
	return idx.params.M
}

func (idx *Index) distance(a, b []byte) (float64, error) {
	return vector.Distance(a, b, idx.params.Metric)
}

func (idx *Index) greedyLocked(query []byte, entryID uint64, layer int) uint64 {
	entry := idx.nodes[entryID]
	if entry == nil {
		return entryID
	}
	currentID := entryID
	currentDistance, err := idx.distance(query, entry.vec)
	if err != nil {
		return entryID
	}
	for {
		current := idx.nodes[currentID]
		if current == nil || layer >= len(current.neighbors) {
			return currentID
		}
		improved := false
		for _, neighborID := range current.neighbors[layer] {
			neighbor := idx.nodes[neighborID]
			if neighbor == nil {
				continue
			}
			distance, err := idx.distance(query, neighbor.vec)
			if err != nil || distance >= currentDistance {
				continue
			}
			currentID = neighborID
			currentDistance = distance
			improved = true
		}
		if !improved {
			return currentID
		}
	}
}

func (idx *Index) searchLayerLocked(query []byte, entryID uint64, ef, layer int) []candidate {
	entry := idx.nodes[entryID]
	if entry == nil {
		return nil
	}
	entryDistance, err := idx.distance(query, entry.vec)
	if err != nil {
		return nil
	}

	visited := map[uint64]struct{}{entryID: {}}
	candidates := &minHeap{{id: entryID, distance: entryDistance}}
	results := &maxHeap{}
	if !entry.deleted {
		*results = append(*results, candidate{id: entryID, distance: entryDistance})
	}
	heap.Init(candidates)
	heap.Init(results)

	for candidates.Len() > 0 {
		closest := heap.Pop(candidates).(candidate)
		if results.Len() >= ef && closest.distance > (*results)[0].distance {
			break
		}
		current := idx.nodes[closest.id]
		if current == nil || layer >= len(current.neighbors) {
			continue
		}
		for _, neighborID := range current.neighbors[layer] {
			if _, seen := visited[neighborID]; seen {
				continue
			}
			visited[neighborID] = struct{}{}
			neighbor := idx.nodes[neighborID]
			if neighbor == nil {
				continue
			}
			distance, err := idx.distance(query, neighbor.vec)
			if err != nil {
				continue
			}
			if results.Len() < ef || distance < (*results)[0].distance {
				heap.Push(candidates, candidate{id: neighborID, distance: distance})
				if !neighbor.deleted {
					heap.Push(results, candidate{id: neighborID, distance: distance})
					if results.Len() > ef {
						heap.Pop(results)
					}
				}
			}
		}
	}

	out := append([]candidate(nil), (*results)...)
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].distance < out[j].distance
	})
	return out
}

func (idx *Index) selectNeighborsLocked(base []byte, candidates []candidate, max int) []uint64 {
	if max <= 0 {
		return nil
	}
	ordered := append([]candidate(nil), candidates...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].distance < ordered[j].distance
	})

	selected := make([]uint64, 0, max)
	for _, candidate := range ordered {
		if len(selected) >= max {
			break
		}
		other := idx.nodes[candidate.id]
		if other == nil {
			continue
		}
		diverse := true
		for _, chosenID := range selected {
			chosen := idx.nodes[chosenID]
			if chosen == nil {
				continue
			}
			distance, err := idx.distance(chosen.vec, other.vec)
			if err == nil && distance < candidate.distance {
				diverse = false
				break
			}
		}
		if diverse {
			selected = append(selected, candidate.id)
		}
	}
	return selected
}

func (idx *Index) pruneNeighborsLocked(node *hnswNode, layer, max int) {
	if node == nil || layer >= len(node.neighbors) || len(node.neighbors[layer]) <= max {
		return
	}
	candidates := make([]candidate, 0, len(node.neighbors[layer]))
	seen := make(map[uint64]struct{}, len(node.neighbors[layer]))
	for _, neighborID := range node.neighbors[layer] {
		if _, duplicate := seen[neighborID]; duplicate || neighborID == node.id {
			continue
		}
		seen[neighborID] = struct{}{}
		neighbor := idx.nodes[neighborID]
		if neighbor == nil {
			continue
		}
		distance, err := idx.distance(node.vec, neighbor.vec)
		if err != nil {
			continue
		}
		candidates = append(candidates, candidate{id: neighborID, distance: distance})
	}
	node.neighbors[layer] = idx.selectNeighborsLocked(node.vec, candidates, max)
}

func minInt(left, right int) int {
	if left < right {
		return left
	}
	return right
}

type candidate struct {
	id       uint64
	distance float64
}

type minHeap []candidate

func (h minHeap) Len() int                { return len(h) }
func (h minHeap) Less(i, j int) bool      { return h[i].distance < h[j].distance }
func (h minHeap) Swap(i, j int)           { h[i], h[j] = h[j], h[i] }
func (h *minHeap) Push(value interface{}) { *h = append(*h, value.(candidate)) }
func (h *minHeap) Pop() interface{} {
	old := *h
	last := len(old) - 1
	item := old[last]
	*h = old[:last]
	return item
}

type maxHeap []candidate

func (h maxHeap) Len() int                { return len(h) }
func (h maxHeap) Less(i, j int) bool      { return h[i].distance > h[j].distance }
func (h maxHeap) Swap(i, j int)           { h[i], h[j] = h[j], h[i] }
func (h *maxHeap) Push(value interface{}) { *h = append(*h, value.(candidate)) }
func (h *maxHeap) Pop() interface{} {
	old := *h
	last := len(old) - 1
	item := old[last]
	*h = old[:last]
	return item
}
