package manager

import "time"

// A soft target for resident undo directory entries, excluding OS cache,
// disk slots and B+tree pages. All accounting runs under the undo mutex.
type historyBudget struct {
	used, limit int64
	lastWake    time.Time
}
type HistoryMemoryStats struct {
	Estimated, Budget int64
	Pressure          bool
}

func (u *UndoLogManager) entryBytes(e UndoLogEntry) int64 {
	// Entry, slice and directory overhead plus the retained payload and key.
	n := int64(192 + len(e.Data))
	if e.Type == LOG_TYPE_CLUSTERED {
		if link := u.links[e.LSN]; link != nil {
			n += int64(96 + len(link.addr) + len(link.table))
		}
	}
	return n
}
func (h *historyBudget) pressure() bool { return h.limit > 0 && h.used >= h.limit }
func (u *UndoLogManager) HistoryMemory() HistoryMemoryStats {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return HistoryMemoryStats{u.history.used, u.history.limit, u.history.pressure()}
}

// SetHistoryBudget controls background reclaim only. Zero disables pressure.
// Active versions, retention deadlines and snapshot pins remain mandatory.
func (u *UndoLogManager) SetHistoryBudget(bytes int64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.history.limit = max(0, bytes)
	if u.history.pressure() {
		u.wakePurge(0)
	}
}
func (u *UndoLogManager) checkHistoryLocked() {
	h := &u.history
	if h.pressure() && time.Since(h.lastWake) >= 5*time.Second {
		h.lastWake = time.Now()
		u.wakePurge(0)
	}
}

// After a large expiry wave rebuild sparse bucket arrays. Bound the
// amount of work in the publication critical section.
func (u *UndoLogManager) shrinkHistoryLocked(before int) {
	if before < 4096 || u.totalLogs > before/4 || u.totalLogs > 16384 {
		return
	}
	u.logs = shrinkDirectory(u.logs)
	u.committed = shrinkDirectory(u.committed)
	u.links = shrinkDirectory(u.links)
	for table, dir := range u.rows {
		u.rows[table] = shrinkDirectory(dir)
	}
}
func shrinkDirectory[K comparable, V any](old map[K]V) map[K]V {
	next := make(map[K]V, len(old))
	for k, v := range old {
		next[k] = v
	}
	return next
}
