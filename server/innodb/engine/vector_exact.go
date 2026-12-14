package engine

import (
	"container/heap"
	"sort"
	"sync"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

type scoredRow struct {
	Row      *InsertRowData
	Distance float64
}

type vectorLoader interface {
	Load(basic.OffPageRef) ([]byte, error)
}

type vectorTopK struct {
	k      int
	metric vector.Metric
	items  scoredHeap
}

func newVectorTopK(k int, metric vector.Metric) *vectorTopK {
	return &vectorTopK{k: k, metric: metric}
}

func (t *vectorTopK) Offer(row *InsertRowData, distance float64) {
	if t.k <= 0 || row == nil {
		return
	}
	if len(t.items) < t.k {
		heap.Push(&t.items, scoredRow{Row: row, Distance: distance})
		return
	}
	if distance >= t.items[0].Distance {
		return
	}
	t.items[0] = scoredRow{Row: row, Distance: distance}
	heap.Fix(&t.items, 0)
}

func (t *vectorTopK) Rows() []*InsertRowData {
	ordered := append(scoredHeap(nil), t.items...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].Distance < ordered[j].Distance
	})
	rows := make([]*InsertRowData, 0, len(ordered))
	for _, item := range ordered {
		rows = append(rows, item.Row)
	}
	return rows
}

type scoredHeap []scoredRow

func (h scoredHeap) Len() int { return len(h) }

// Max-heap: the root is the farthest of the current k nearest neighbors.
func (h scoredHeap) Less(i, j int) bool { return h[i].Distance > h[j].Distance }

func (h scoredHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *scoredHeap) Push(value interface{}) {
	*h = append(*h, value.(scoredRow))
}

func (h *scoredHeap) Pop() interface{} {
	old := *h
	last := len(old) - 1
	item := old[last]
	*h = old[:last]
	return item
}

func exactTopK(rows []*InsertRowData, query []byte, k int, metric vector.Metric) []*InsertRowData {
	return exactTopKWithLoader(rows, query, k, metric, nil)
}

func exactTopKWithLoader(rows []*InsertRowData, query []byte, k int, metric vector.Metric, load vectorLoader) []*InsertRowData {
	if k <= 0 {
		return nil
	}
	top := newVectorTopK(k, metric)
	for _, row := range rows {
		raw, ok := vectorBytesFromRow(row, load)
		if !ok {
			continue
		}
		distance, err := vector.Distance(query, raw, metric)
		if err != nil {
			continue
		}
		top.Offer(row, distance)
	}
	return top.Rows()
}

func exactTopKParallel(rows []*InsertRowData, query []byte, k int, metric vector.Metric, workers int) []*InsertRowData {
	if k <= 0 {
		return nil
	}
	if workers <= 0 || len(rows) < 10000 {
		return exactTopK(rows, query, k, metric)
	}
	if workers > len(rows) {
		workers = len(rows)
	}

	chunk := (len(rows) + workers - 1) / workers
	parts := make([][]*InsertRowData, workers)
	var wait sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		start := worker * chunk
		if start >= len(rows) {
			break
		}
		end := start + chunk
		if end > len(rows) {
			end = len(rows)
		}
		wait.Add(1)
		go func(index int, part []*InsertRowData) {
			defer wait.Done()
			parts[index] = exactTopK(part, query, k, metric)
		}(worker, rows[start:end])
	}
	wait.Wait()

	merged := newVectorTopK(k, metric)
	for _, part := range parts {
		for _, row := range part {
			raw, ok := vectorBytesFromRow(row, nil)
			if !ok {
				continue
			}
			distance, err := vector.Distance(query, raw, metric)
			if err != nil {
				continue
			}
			merged.Offer(row, distance)
		}
	}
	return merged.Rows()
}

func vectorBytesFromRow(row *InsertRowData, load vectorLoader) ([]byte, bool) {
	if row == nil {
		return nil, false
	}
	if value, ok := row.ColumnValues["v"]; ok {
		return vectorBytesFromValue(value, load)
	}
	for _, value := range row.ColumnValues {
		if raw, ok := vectorBytesFromValue(value, load); ok {
			return raw, true
		}
	}
	return nil, false
}

func vectorBytesFromValue(value interface{}, load vectorLoader) ([]byte, bool) {
	switch typed := value.(type) {
	case []byte:
		if len(typed) == 0 || len(typed)%4 != 0 {
			return nil, false
		}
		return typed, true
	case basic.OffPageRef:
		if load == nil {
			return nil, false
		}
		raw, err := load.Load(typed)
		if err != nil || len(raw) == 0 || len(raw)%4 != 0 {
			return nil, false
		}
		return raw, true
	case string:
		raw := []byte(typed)
		if len(raw) == 0 || len(raw)%4 != 0 {
			return nil, false
		}
		return raw, true
	default:
		return nil, false
	}
}
