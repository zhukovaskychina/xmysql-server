package vectorindex

import (
	"context"
	"fmt"
	"sort"
)

const (
	maxLocatorKeyLen    = 1024
	vectorPageBodyLimit = vectorPageTrailerOffset - vectorPageBodyOffset
)

// RowSource streams clustered rows for index construction.
type RowSource interface {
	ForEach(ctx context.Context, fn func(key []byte, vec []byte) error) error
}

// Build fills an in-memory HNSW graph and then persists it page by page.
func Build(ctx context.Context, src RowSource, params Params, dim int, store Store) (*Index, error) {
	if src == nil {
		return nil, fmt.Errorf("row source is nil")
	}
	if store == nil {
		return nil, fmt.Errorf("vector index store is nil")
	}

	idx := New(params, dim)
	var nextID uint64
	err := src.ForEach(ctx, func(key, vec []byte) error {
		if len(key) == 0 {
			return fmt.Errorf("vector index row %d has an empty clustered key", nextID)
		}
		if len(key) > maxLocatorKeyLen {
			return fmt.Errorf("vector index clustered key length %d exceeds %d bytes", len(key), maxLocatorKeyLen)
		}
		if err := idx.Insert(nextID, vec); err != nil {
			return fmt.Errorf("build node %d: %w", nextID, err)
		}
		idx.setLocator(nextID, Locator{Key: append([]byte(nil), key...), Hash: LocatorHash(key)})
		nextID++
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := persistIndex(idx, store); err != nil {
		return nil, err
	}
	if err := store.Sync(); err != nil {
		return nil, err
	}
	return idx, nil
}

// Open reconstructs the in-memory graph from a persisted vector index.
func Open(store Store) (*Index, error) {
	if store == nil {
		return nil, fmt.Errorf("vector index store is nil")
	}
	metaPage, err := store.ReadPage(0)
	if err != nil {
		return nil, fmt.Errorf("read vector meta page: %w", err)
	}
	meta, err := DecodeMetaPage(metaPage)
	if err != nil {
		return nil, err
	}

	idx := New(Params{
		M:              int(meta.M),
		EfConstruction: int(meta.EfConstruction),
		MaxLevel:       int(meta.MaxLevel),
		Metric:         meta.Metric,
	}, int(meta.Dim))

	elements := make([]Element, 0, meta.NodeCount)
	locatorPages := make(map[uint32][]Locator)
	neighborPages := make([]Neighbor, 0)
	for pageNo := uint32(1); pageNo < meta.PageCount; pageNo++ {
		page, err := store.ReadPage(pageNo)
		if err != nil {
			return nil, fmt.Errorf("read vector page %d: %w", pageNo, err)
		}
		switch page[vectorPageHeaderOffset+8] {
		case pageKindElement:
			decoded, err := DecodeElementPage(page)
			if err != nil {
				return nil, fmt.Errorf("decode element page %d: %w", pageNo, err)
			}
			elements = append(elements, decoded...)
		case pageKindLocator:
			decoded, err := DecodeLocatorPage(page)
			if err != nil {
				return nil, fmt.Errorf("decode locator page %d: %w", pageNo, err)
			}
			locatorPages[pageNo] = decoded
		case pageKindNeighbor:
			decoded, err := DecodeNeighborPage(page)
			if err != nil {
				return nil, fmt.Errorf("decode neighbor page %d: %w", pageNo, err)
			}
			neighborPages = append(neighborPages, decoded...)
		case pageKindFree:
			continue
		default:
			return nil, fmt.Errorf("unexpected vector page kind %d on page %d", page[vectorPageHeaderOffset+8], pageNo)
		}
	}
	if uint64(len(elements)) != meta.NodeCount {
		return nil, fmt.Errorf("vector index node count mismatch: meta=%d elements=%d", meta.NodeCount, len(elements))
	}

	neighborsByID := make(map[uint64]Neighbor, len(neighborPages))
	for _, neighbor := range neighborPages {
		neighborsByID[neighbor.NodeID] = neighbor
	}
	for _, element := range elements {
		locators, ok := locatorPages[element.LocatorPage]
		if !ok {
			return nil, fmt.Errorf("element %d references missing locator page %d", element.NodeID, element.LocatorPage)
		}
		if int(element.LocatorSlot) >= len(locators) {
			return nil, fmt.Errorf("element %d locator slot %d out of range", element.NodeID, element.LocatorSlot)
		}
		node := &hnswNode{
			id:        element.NodeID,
			vec:       append([]byte(nil), element.Vector...),
			level:     int(element.Level),
			neighbors: make([][]uint64, int(element.Level)+1),
			deleted:   element.Flags&1 != 0,
		}
		node.neighbors[0] = toNodeIDs(element.Level0)
		if neighbor, ok := neighborsByID[element.NodeID]; ok {
			for index, ids := range neighbor.Levels {
				layer := index + 1
				if layer <= node.level {
					node.neighbors[layer] = toNodeIDs(ids)
				}
			}
		}
		idx.nodes[node.id] = node
		if !node.deleted {
			idx.live++
		}
		idx.locators[node.id] = locators[element.LocatorSlot]
	}
	idx.entry = meta.EntryNode
	idx.hasEntry = len(elements) > 0
	idx.maxLevel = int(meta.EntryLevel)
	return idx, nil
}

func persistIndex(idx *Index, store Store) error {
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	metaPageNo, err := store.AllocatePage()
	if err != nil {
		return fmt.Errorf("allocate vector meta page: %w", err)
	}
	if metaPageNo != 0 {
		return fmt.Errorf("vector index store is not empty (meta page %d)", metaPageNo)
	}
	allocated := uint32(1)
	allocate := func() (uint32, error) {
		pageNo, err := store.AllocatePage()
		if err != nil {
			return 0, err
		}
		allocated++
		return pageNo, nil
	}

	ids := make([]uint64, 0, len(idx.nodes))
	for id := range idx.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	type locatorRef struct {
		page uint32
		slot uint16
	}
	locatorRefs := make(map[uint64]locatorRef, len(ids))
	var locatorBatch []Locator
	var locatorIDs []uint64
	locatorBytes := 0
	flushLocators := func() error {
		if len(locatorBatch) == 0 {
			return nil
		}
		pageNo, err := allocate()
		if err != nil {
			return err
		}
		page := EncodeLocatorPage(locatorBatch)
		if page == nil {
			return fmt.Errorf("locator page overflow")
		}
		if err := store.WritePage(pageNo, page); err != nil {
			return err
		}
		for index, id := range locatorIDs {
			locatorRefs[id] = locatorRef{page: pageNo, slot: uint16(index)}
		}
		locatorBatch = nil
		locatorIDs = nil
		locatorBytes = 0
		return nil
	}
	for _, id := range ids {
		locator, ok := idx.locators[id]
		if !ok {
			return fmt.Errorf("node %d is missing a locator", id)
		}
		tupleSize := 12 + len(locator.Key)
		if tupleSize+2 > vectorPageBodyLimit {
			return fmt.Errorf("locator for node %d exceeds page capacity", id)
		}
		if locatorBytes+tupleSize+2*(len(locatorBatch)+1) > vectorPageBodyLimit {
			if err := flushLocators(); err != nil {
				return err
			}
		}
		locatorBatch = append(locatorBatch, locator)
		locatorIDs = append(locatorIDs, id)
		locatorBytes += tupleSize
	}
	if err := flushLocators(); err != nil {
		return err
	}

	neighborPageByID := make(map[uint64]uint32, len(ids))
	var neighborBatch []Neighbor
	var neighborBytes int
	flushNeighbors := func() error {
		if len(neighborBatch) == 0 {
			return nil
		}
		pageNo, err := allocate()
		if err != nil {
			return err
		}
		page := EncodeNeighborPage(neighborBatch)
		if page == nil {
			return fmt.Errorf("neighbor page overflow")
		}
		if err := store.WritePage(pageNo, page); err != nil {
			return err
		}
		for _, neighbor := range neighborBatch {
			neighborPageByID[neighbor.NodeID] = pageNo
		}
		neighborBatch = nil
		neighborBytes = 0
		return nil
	}
	for _, id := range ids {
		node := idx.nodes[id]
		if node.level < 1 {
			continue
		}
		tupleSize := 9 + 2*node.level
		for layer := 1; layer <= node.level; layer++ {
			tupleSize += 4 * len(node.neighbors[layer])
		}
		if tupleSize+2 > vectorPageBodyLimit {
			return fmt.Errorf("neighbor list for node %d exceeds page capacity", id)
		}
		if neighborBytes+tupleSize+2*(len(neighborBatch)+1) > vectorPageBodyLimit {
			if err := flushNeighbors(); err != nil {
				return err
			}
		}
		neighbor := Neighbor{NodeID: id, Levels: make([][]uint32, node.level)}
		for layer := 1; layer <= node.level; layer++ {
			neighbor.Levels[layer-1] = toPageIDs(node.neighbors[layer])
		}
		neighborBatch = append(neighborBatch, neighbor)
		neighborBytes += tupleSize
	}
	if err := flushNeighbors(); err != nil {
		return err
	}

	var elementBatch []Element
	elementBytes := 0
	flushElements := func() error {
		if len(elementBatch) == 0 {
			return nil
		}
		pageNo, err := allocate()
		if err != nil {
			return err
		}
		page := EncodeElementPage(elementBatch)
		if page == nil {
			return fmt.Errorf("element page overflow")
		}
		if err := store.WritePage(pageNo, page); err != nil {
			return err
		}
		elementBatch = nil
		elementBytes = 0
		return nil
	}
	for _, id := range ids {
		node := idx.nodes[id]
		ref := locatorRefs[id]
		locator := idx.locators[id]
		flags := uint8(0)
		if node.deleted {
			flags |= 1
		}
		element := Element{
			NodeID:            id,
			LocatorPage:       ref.page,
			LocatorSlot:       ref.slot,
			KeyLen:            uint16(len(locator.Key)),
			Level:             uint8(node.level),
			Flags:             flags,
			Vector:            node.vec,
			Level0:            toPageIDs(node.neighbors[0]),
			UpperNeighborPage: neighborPageByID[id],
		}
		tupleSize := 28 + 4*len(element.Level0) + len(element.Vector)
		if tupleSize+2 > vectorPageBodyLimit {
			return fmt.Errorf("element for node %d exceeds page capacity", id)
		}
		if elementBytes+tupleSize+2*(len(elementBatch)+1) > vectorPageBodyLimit {
			if err := flushElements(); err != nil {
				return err
			}
		}
		elementBatch = append(elementBatch, element)
		elementBytes += tupleSize
	}
	if err := flushElements(); err != nil {
		return err
	}

	meta := Meta{
		Dim:            uint16(idx.dim),
		Metric:         idx.params.Metric,
		M:              uint16(idx.params.M),
		M0:             uint16(2 * idx.params.M),
		EfConstruction: uint16(idx.params.EfConstruction),
		MaxLevel:       uint8(idx.params.MaxLevel),
		EntryNode:      idx.entry,
		EntryLevel:     uint8(idx.maxLevel),
		NodeCount:      uint64(len(idx.nodes)),
		TombstoneCount: uint64(len(idx.nodes) - idx.live),
		PageCount:      allocated,
	}
	return store.WritePage(metaPageNo, EncodeMetaPage(meta))
}

func toPageIDs(ids []uint64) []uint32 {
	converted := make([]uint32, len(ids))
	for index, id := range ids {
		converted[index] = uint32(id)
	}
	return converted
}

func toNodeIDs(ids []uint32) []uint64 {
	converted := make([]uint64, len(ids))
	for index, id := range ids {
		converted[index] = uint64(id)
	}
	return converted
}
