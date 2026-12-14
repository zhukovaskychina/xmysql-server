package vectorindex

// LocatorSnapshot returns a copy of every node locator.
func (idx *Index) LocatorSnapshot() map[uint64]Locator {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	snapshot := make(map[uint64]Locator, len(idx.locators))
	for id, locator := range idx.locators {
		locator.Key = append([]byte(nil), locator.Key...)
		snapshot[id] = locator
	}
	return snapshot
}

// SetLocator records the clustered-key locator for nodeID.
func (idx *Index) SetLocator(nodeID uint64, locator Locator) {
	idx.setLocator(nodeID, locator)
}

// Locator returns a copy of the clustered-key locator stored for nodeID.
func (idx *Index) Locator(nodeID uint64) (Locator, bool) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	locator, ok := idx.locators[nodeID]
	if !ok {
		return Locator{}, false
	}
	locator.Key = append([]byte(nil), locator.Key...)
	return locator, true
}
