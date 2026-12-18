package metrics

// A full window overwrites one entry. Readers and resize operations
// materialize chronological order under the recorder lock.
func pushWindow[T any](items []T, next *int, limit int, item T) []T {
	if limit <= 0 {
		*next = 0
		return nil
	}
	if len(items) < limit {
		return append(items, item)
	}
	items[*next] = item
	*next = (*next + 1) % limit
	return items
}

func copyWindow[T any](items []T, next int) []T {
	if len(items) == 0 {
		return nil
	}
	out := make([]T, len(items))
	n := copy(out, items[next:])
	copy(out[n:], items[:next])
	return out
}

// Bucket counts are exact since the last TRUNCATE. Raw samples used
// for quantiles and stored program deltas have separate bounded windows.
type StatementBuckets [11]int64

func (b *StatementBuckets) add(timer int64) {
	bound := int64(1000)
	for i := 0; i < len(b)-1; i++ {
		if timer <= bound {
			b[i]++
			return
		}
		bound *= 10
	}
	b[len(b)-1]++
}

func (r *RuntimeRecorder) StatementHistogramCounts() StatementBuckets {
	r.statementMu.RLock()
	defer r.statementMu.RUnlock()
	return r.histogramCounts
}
