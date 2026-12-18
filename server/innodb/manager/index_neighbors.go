package manager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
)

// IndexNeighbors contains strict neighbors in SQL order. Empty strings
// represent the two ends of the index, never an encoded integer tuple.
type IndexNeighbors struct {
	Before, After string
	Exact         bool
}

// HasLiveKey is a point probe only. A caller choosing a lock mode from this
// hint must verify the result again after acquiring the lock.
func (a *EnhancedBTreeAdapter) HasLiveKey(ctx context.Context, probe []byte) (bool, error) {
	_, err := a.enhancedManager.Search(ctx, a.defaultIndexID, probe)
	if errors.Is(err, errMissingClusteredKey) {
		return false, nil
	}
	return err == nil, err
}

// Text and length-prefixed keys are not numerically ordered on disk.
// Reduce live leaf keys to two boundaries without materializing row values.
// decode must not take transaction locks. A publication can restart the walk.
func (a *EnhancedBTreeAdapter) IndexNeighbors(ctx context.Context, first, last, probe []byte, low, high string, decode func([]byte) (string, error)) (IndexNeighbors, error) {
	raw, err := a.enhancedManager.GetIndex(a.defaultIndexID)
	if err != nil {
		return IndexNeighbors{}, err
	}
	idx, ok := raw.(*EnhancedBTreeIndex)
	if !ok {
		return IndexNeighbors{}, fmt.Errorf("invalid neighbor index type")
	}
	// Unique equality hits need a record lock only. Probe the encoded
	// key before doing a numeric boundary search on a miss.
	if probe != nil {
		_, err := idx.Search(ctx, probe)
		if err == nil {
			return IndexNeighbors{Exact: true}, nil
		}
		if !errors.Is(err, errMissingClusteredKey) {
			return IndexNeighbors{}, err
		}
	}
	return readTreeScan(idx, func() (IndexNeighbors, error) {
		return idx.neighborsLocked(ctx, first, last, low, high, decode)
	})
}

func (idx *EnhancedBTreeIndex) neighborsLocked(ctx context.Context, first, last []byte, low, high string, decode func([]byte) (string, error)) (IndexNeighbors, error) {
	var n IndexNeighbors
	p, _, slot, err := idx.lowerBound(ctx, first)
	if err != nil {
		return n, err
	}
	seen := make(map[uint32]bool)
	for {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		if seen[p.PageNo] {
			return n, fmt.Errorf("neighbor leaf cycle at %d", p.PageNo)
		}
		seen[p.PageNo] = true
		for _, r := range p.Records[slot:] {
			if last != nil && bytes.Compare(r.Key, last) > 0 {
				return n, nil
			}
			if r.DeleteMark {
				continue
			}
			k, err := decode(r.Key)
			if err != nil {
				return n, err
			}
			if k == "" {
				continue
			}
			switch {
			case k < low && k > n.Before:
				n.Before = k
			case k > high && (n.After == "" || k < n.After):
				n.After = k
			case k == low && k == high:
				n.Exact = true
			}
		}
		if p.NextPage == 0 {
			return n, nil
		}
		prev := p.PageNo
		p, err = idx.GetPage(ctx, p.NextPage)
		if err != nil {
			return n, err
		}
		if p.PrevPage != prev || p.Level != 0 {
			return n, fmt.Errorf("invalid neighbor link from %d", prev)
		}
		slot = 0
	}
}

func (im *IndexManager) SecondaryNeighbors(ctx context.Context, id uint64, first, last, probe []byte, low, high string, decode func([]byte) (string, error)) (IndexNeighbors, error) {
	a, err := im.secondaryAdapter(id)
	if err != nil {
		return IndexNeighbors{}, err
	}
	return a.IndexNeighbors(ctx, first, last, probe, low, high, decode)
}
