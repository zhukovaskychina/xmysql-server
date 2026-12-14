package vectorindex

import "fmt"

// Fetcher resolves a clustered-key locator to its row payload. ok=false means
// the row is invisible to the caller's snapshot or has been deleted.
type Fetcher interface {
	Fetch(key []byte) (payload interface{}, ok bool, err error)
}

// FetchedHit is a search hit resolved through its locator.
type FetchedHit struct {
	Key      []byte
	Distance float64
	Payload  interface{}
}

// SearchWithFetch searches the graph, then resolves candidates through their
// locators until k visible rows are collected or candidates run out.
func (idx *Index) SearchWithFetch(q []byte, k, ef int, f Fetcher) ([]FetchedHit, error) {
	if k <= 0 {
		return nil, nil
	}
	if f == nil {
		return nil, fmt.Errorf("vector index fetcher is nil")
	}
	pool := ef
	if pool < k {
		pool = k
	}
	hits := idx.Search(q, pool, ef)
	fetched := make([]FetchedHit, 0, k)
	for _, hit := range hits {
		if len(fetched) >= k {
			break
		}
		locator, ok := idx.Locator(hit.ID)
		if !ok {
			return nil, fmt.Errorf("vector index hit %d has no locator", hit.ID)
		}
		payload, visible, err := f.Fetch(locator.Key)
		if err != nil {
			return nil, fmt.Errorf("fetch vector index row %x: %w", locator.Key, err)
		}
		if !visible {
			continue
		}
		fetched = append(fetched, FetchedHit{Key: locator.Key, Distance: hit.Distance, Payload: payload})
	}
	return fetched, nil
}
