package manager

import (
	"encoding/binary"
	"os"
)

// After restart no read view from the previous process can survive.
// Keep the roll pointer allocation fence even when all MVCC links were
// purged and the physical segment containing the decisions is retired.
const logUnifiedWatermark byte = 0x81

// Fold validated UPD1 decisions into startup reconciliation. A crash
// during projection may already have left a complete redo.log prefix.
func (w *pageWAL) recoverUnified(committed map[int64]bool, highTx int64, highUndo uint64) (int64, uint64) {
	for i := range w.pending {
		s := &w.pending[i]
		highUndo = max(highUndo, s.highUndo)
		missing := s.commits[:0]
		for _, e := range s.commits {
			highTx = max(highTx, e.id)
			if !committed[e.id] {
				committed[e.id] = true
				missing = append(missing, e)
			}
		}
		clear(s.commits[len(missing):])
		s.commits = missing
	}
	return highTx, highUndo
}

func (w *pageWAL) committedUnified(id int64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, s := range w.pending {
		if s.lsn > w.durable {
			break
		}
		for _, e := range s.commits {
			if e.id == id {
				return true
			}
		}
	}
	return false
}

// Caller holds gate exclusively and mu. The old manifest and all UPD1
// frames remain authoritative until the entire projection has synced.
// Drop mu while crossing streams. The gate also excludes pipeline shutdown.
func (w *pageWAL) projectUnifiedLocked(high uint64) error {
	n := 0
	var watermark uint64
	for _, s := range w.pending {
		if s.lsn > high {
			break
		}
		n++
		watermark = max(watermark, s.highUndo)
	}
	if n == 0 {
		return nil
	}
	r := w.storage.pageRedo
	pending := w.pending[:n]
	w.mu.Unlock()
	err := r.projectUnified(pending, watermark)
	w.mu.Lock()
	if err != nil {
		return err
	}
	clear(pending)
	w.pending = w.pending[n:]
	if len(w.pending) == 0 {
		w.pending = nil
	}
	return nil
}

func (r *RedoLogManager) projectUnified(prefix []unifiedSummary, watermark uint64) error {
	r.mu.Lock()
	if r.closed.Load() {
		r.mu.Unlock()
		return os.ErrClosed
	}
	if err := r.writeFailure; err != nil {
		r.mu.Unlock()
		return err
	}
	for _, s := range prefix {
		for _, e := range s.commits {
			r.appendLocked(&RedoLogEntry{TrxID: e.id, Type: LOG_TYPE_TXN_COMMIT, Data: e.metadata})
		}
	}
	data := binary.LittleEndian.AppendUint64(nil, watermark)
	data = binary.LittleEndian.AppendUint32(data, walSum(data))
	last := r.appendLocked(&RedoLogEntry{Type: logUnifiedWatermark, Data: data})
	r.mu.Unlock()
	return r.submitRedo(last)
}
