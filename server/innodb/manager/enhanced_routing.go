package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

// Internal records are (inclusive upper fence, child page). The last record
// inherits the parent's fence (+infinity at the root) and has no key.
// A duplicate can span several leaves, so lower and upper descent differ.
type treeStep struct {
	node *BTreePage
	slot int
}

func childPage(r IndexRecord) uint32 { return binary.LittleEndian.Uint32(r.Value) }
func childRef(p *BTreePage, high []byte) IndexRecord {
	return IndexRecord{Key: high, Value: binary.LittleEndian.AppendUint32(nil, p.PageNo)}
}

func (idx *EnhancedBTreeIndex) descend(ctx context.Context, key []byte, upper bool) (*BTreePage, []treeStep, error) {
	if !idx.IsLoaded() {
		return nil, nil, fmt.Errorf("index %d is not loaded", idx.metadata.IndexID)
	}
	p, err := idx.GetPage(ctx, idx.GetRootPageNo())
	var path []treeStep
	for err == nil && p.Level > 0 {
		i := sort.Search(len(p.Records)-1, func(i int) bool {
			cmp := bytes.Compare(p.Records[i].Key, key)
			return cmp > 0 || (!upper && cmp == 0)
		})
		path = append(path, treeStep{p, i})
		level := p.Level
		p, err = idx.GetPage(ctx, childPage(p.Records[i]))
		if err == nil && p.Level != level-1 {
			return nil, nil, fmt.Errorf("invalid child level on page %d", p.PageNo)
		}
	}
	return p, path, err
}

func lowerSlot(p *BTreePage, key []byte) int {
	return sort.Search(len(p.Records), func(i int) bool { return bytes.Compare(p.Records[i].Key, key) >= 0 })
}

// After deletes a fence can exceed the last live key. Advance to the
// successor through the parent path so Delete has the correct ancestry.
func (idx *EnhancedBTreeIndex) lowerBound(ctx context.Context, key []byte) (*BTreePage, []treeStep, int, error) {
	p, path, err := idx.descend(ctx, key, false)
	if err != nil {
		return nil, nil, 0, err
	}
	pos := lowerSlot(p, key)
	if pos < len(p.Records) || p.NextPage == 0 {
		return p, path, pos, nil
	}
	next := p.NextPage
	for len(path) > 0 {
		last := len(path) - 1
		step := path[last]
		if step.slot+1 == len(step.node.Records) {
			path = path[:last]
			continue
		}
		path[last].slot++
		parent := step.node
		slot := step.slot + 1
		for {
			p, err = idx.GetPage(ctx, childPage(parent.Records[slot]))
			if err != nil {
				return nil, nil, 0, err
			}
			if p.Level != parent.Level-1 {
				return nil, nil, 0, fmt.Errorf("invalid level on page %d", p.PageNo)
			}
			if p.Level == 0 {
				break
			}
			path = append(path, treeStep{p, 0})
			parent, slot = p, 0
		}
		if p.PageNo == next {
			return p, path, lowerSlot(p, key), nil
		}
		break
	}
	return nil, nil, 0, fmt.Errorf("invalid successor leaf %d", next)
}

func (idx *EnhancedBTreeIndex) Search(ctx context.Context, key []byte) (*IndexRecord, error) {
	idx.treeMu.RLock()
	defer idx.treeMu.RUnlock()
	p, _, slot, err := idx.lowerBound(ctx, key)
	if err != nil {
		return nil, err
	}
	if slot == len(p.Records) || p.Records[slot].DeleteMark || !bytes.Equal(p.Records[slot].Key, key) {
		return nil, errMissingClusteredKey
	}
	r := p.Records[slot]
	return &r, nil
}

func (idx *EnhancedBTreeIndex) RangeSearch(ctx context.Context, lo, hi []byte) ([]IndexRecord, error) {
	return readTreeScan(idx, func() ([]IndexRecord, error) { return idx.rangeLocked(ctx, lo, hi) })
}
func (idx *EnhancedBTreeIndex) rangeLocked(ctx context.Context, lo, hi []byte) ([]IndexRecord, error) {
	p, _, slot, err := idx.lowerBound(ctx, lo)
	if err != nil {
		return nil, err
	}
	var out []IndexRecord
	seen := map[uint32]bool{}
	for {
		if seen[p.PageNo] {
			return nil, fmt.Errorf("leaf cycle at %d", p.PageNo)
		}
		seen[p.PageNo] = true
		for _, r := range p.Records[slot:] {
			if bytes.Compare(r.Key, hi) > 0 {
				return out, nil
			}
			if !r.DeleteMark {
				out = append(out, r)
			}
		}
		if p.NextPage == 0 {
			return out, nil
		}
		prev := p.PageNo
		p, err = idx.GetPage(ctx, p.NextPage)
		if err != nil {
			return nil, err
		}
		if p.PrevPage != prev || p.Level != 0 {
			return nil, fmt.Errorf("invalid leaf link from page %d", prev)
		}
		slot = 0
	}
}

// Sort the locators to keep lookups on the same branch close together.
// A missing key is a normal miss, whereas a corrupt page is an error.
func (a *EnhancedBTreeAdapter) FetchByStorageKeys(ctx context.Context, keys map[string]struct{}) ([]basic.Row, error) {
	if len(keys) == 1 {
		if rec := a.privatePoint(ctx, keys); rec != nil {
			return []basic.Row{&IndexRecordRowAdapter{record: rec}}, nil
		}
	}
	raw, err := a.enhancedManager.GetIndex(a.defaultIndexID)
	if err != nil {
		return nil, err
	}
	idx, ok := raw.(*EnhancedBTreeIndex)
	if !ok {
		return nil, fmt.Errorf("invalid clustered index type")
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	if len(ordered) == 1 {
		if rows, ok, err := idx.optimisticPoint(ctx, []byte(ordered[0])); ok || err != nil {
			return rows, err
		}
	}
	sort.Strings(ordered)
	return readTreeScan(idx, func() ([]basic.Row, error) {
		rows := make([]basic.Row, 0, len(ordered))
		if len(ordered) == 0 {
			return rows, nil
		}
		root, err := idx.GetPage(ctx, idx.GetRootPageNo())
		if err != nil {
			return nil, err
		}
		if err := idx.fetchSorted(ctx, root, ordered, &rows); err != nil {
			return nil, err
		}
		return rows, nil
	})
}

// Partition a sorted batch at each fence. Equal keys belong to both
// adjacent ranges because duplicate runs can cross page boundaries.
func (idx *EnhancedBTreeIndex) fetchSorted(ctx context.Context, p *BTreePage, keys []string, out *[]basic.Row) error {
	if p.Level == 0 {
		for _, key := range keys {
			for i := lowerSlot(p, []byte(key)); i < len(p.Records) && string(p.Records[i].Key) == key; i++ {
				r := p.Records[i]
				if r.DeleteMark {
					continue
				}
				*out = append(*out, &IndexRecordRowAdapter{record: &r})
			}
		}
		return nil
	}
	for start := 0; len(keys) > 0 && start < len(p.Records); {
		i := start + sort.Search(len(p.Records)-1-start, func(i int) bool {
			return string(p.Records[start+i].Key) >= keys[0]
		})
		r := p.Records[i]
		end := len(keys)
		if i+1 < len(p.Records) {
			end = sort.Search(len(keys), func(j int) bool { return keys[j] > string(r.Key) })
		}
		child, err := idx.GetPage(ctx, childPage(r))
		if err != nil {
			return err
		}
		if child.Level+1 != p.Level {
			return fmt.Errorf("invalid child level on page %d", child.PageNo)
		}
		if err := idx.fetchSorted(ctx, child, keys[:end], out); err != nil {
			return err
		}
		if end > 0 && keys[end-1] == string(r.Key) {
			end--
		}
		keys = keys[end:]
		start = i + 1
	}
	return nil
}

// GC pins each loaded version. Validate leaf identity for ordinary writes
// and the topology sequence for structural changes across the descent.
func (idx *EnhancedBTreeIndex) optimisticPoint(ctx context.Context, key []byte) ([]basic.Row, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	seq := idx.topologySeq.Load()
	if seq&1 != 0 || !idx.IsLoaded() {
		return nil, false, nil
	}
	no := idx.GetRootPageNo()
	var parentLevel uint32
	for {
		slot := idx.snapshotSlot(no)
		if slot == nil {
			return nil, false, nil
		}
		p := slot.Load()
		if p == nil || p.PageNo != no || parentLevel != 0 && uint32(p.Level)+1 != parentLevel {
			return nil, false, nil
		}
		parentLevel = uint32(p.Level)
		if p.Level == 0 {
			var rows []basic.Row
			for i := lowerSlot(p, key); i < len(p.Records) && bytes.Equal(p.Records[i].Key, key); i++ {
				r := p.Records[i]
				if !r.DeleteMark {
					rows = append(rows, &IndexRecordRowAdapter{record: &r})
				}
			}
			stable := slot.Load() == p && idx.IsLoaded() && idx.topologySeq.Load() == seq
			return rows, stable, ctx.Err()
		}
		if len(p.Records) == 0 {
			return nil, false, nil
		}
		i := sort.Search(len(p.Records)-1, func(i int) bool { return bytes.Compare(p.Records[i].Key, key) >= 0 })
		if i < len(p.Records)-1 && bytes.Equal(p.Records[i].Key, key) {
			return nil, false, nil
		}
		no = childPage(p.Records[i])
	}
}
