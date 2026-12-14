package vectorindex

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
