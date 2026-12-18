package manager

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	formatmvcc "github.com/zhukovaskychina/xmysql-server/server/innodb/storage/format/mvcc"
)

// A transaction's authoritative commit record is in redo.log. Until purge,
// undo.log contains every before-image and any completed compensation steps.
const (
	undoMagic      = "XUN2"
	undoHeader     = 50
	maxUndoPayload = 64 << 20
)

const (
	undoImage byte = iota + 4
	undoCompensated
	undoFinished
	undoHistory
	undoWatermark
)

func undoFrame(kind byte, e UndoLogEntry) []byte {
	b := make([]byte, undoHeader+len(e.Data)+4)
	b[0], b[1] = kind, e.Type
	putField(b, 2, uint32(len(e.Data)))
	for i, v := range []uint64{e.LSN, uint64(e.TrxID), e.TableID, e.RecordID, uint64(e.Timestamp.UnixNano())} {
		binary.LittleEndian.PutUint64(b[6+8*i:], v)
	}
	putField(b, 46, walSum(b[:46]))
	copy(b[undoHeader:], e.Data)
	putField(b, len(b)-4, walSum(b[:len(b)-4]))
	return b
}

func (u *UndoLogManager) persistLocked(kind byte, e UndoLogEntry) error {
	if u.closed || u.undoFile == nil {
		return os.ErrClosed
	}
	if u.failure != nil {
		return u.failure
	}
	if len(e.Data) > maxUndoPayload {
		return errors.New("undo image exceeds size limit")
	}
	_, err := u.undoFile.Write(undoFrame(kind, e))
	if err == nil {
		err = syncLogData(u.undoFile)
	}
	if err != nil {
		u.failure = fmt.Errorf("undo log requires restart: %w", err)
	}
	return u.failure
}

func (u *UndoLogManager) loadFile() error {
	f := u.undoFile
	u.pages.journal = f
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size() == 0 {
		return u.rewriteLocked(nil)
	}
	var prefix [4]byte
	if _, err = io.ReadFull(f, prefix[:]); err != nil {
		return fmt.Errorf("invalid undo header: %w", err)
	}
	if string(prefix[:]) != undoMagic {
		if prefix[0] != 0 {
			return errors.New("invalid undo header")
		}
		if _, err = f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if err = u.loadLegacy(); err != nil {
			return err
		}
		return u.rewriteLocked(nil)
	}
	defer u.updateOldestLocked()
	offset := int64(len(prefix))
	for {
		var h [undoHeader]byte
		_, err = io.ReadFull(f, h[:])
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			return u.trimTail(offset)
		}
		if err != nil {
			return err
		}
		if h[0] == padByte {
			if err := checkReservedTail(f, offset); err != nil {
				return err
			}
			return u.trimTail(offset)
		}
		n := pageField(h[:], 2)
		if pageField(h[:], 46) != walSum(h[:46]) || n > maxUndoPayload {
			return fmt.Errorf("invalid undo header at %d", offset)
		}
		b := make([]byte, undoHeader+int(n)+4)
		copy(b, h[:])
		_, err = io.ReadFull(f, b[undoHeader:])
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return u.trimTail(offset)
		}
		if err != nil {
			return err
		}
		if pageField(b, len(b)-4) != walSum(b[:len(b)-4]) {
			return fmt.Errorf("undo checksum mismatch at %d", offset)
		}
		get := func(pos int) uint64 { return binary.LittleEndian.Uint64(b[pos:]) }
		e := UndoLogEntry{Type: b[1], LSN: get(6), TrxID: int64(get(14)), TableID: get(22), RecordID: get(30), Timestamp: time.Unix(0, int64(get(38))), Data: b[undoHeader : len(b)-4]}
		u.highLSN = max(u.highLSN, e.LSN)
		u.highTx = max(u.highTx, e.TrxID)
		switch b[0] {
		case undoWatermark:
		case undoPaged:
			if err := u.readDescriptor(&e); err != nil {
				return fmt.Errorf("undo descriptor at %d: %w", offset, err)
			}
			fallthrough
		case undoImage:
			if b[0] == undoImage && len(e.Data) > 0 && len(e.Data) <= inlineUndoLimit {
				e.slot = journalSlot(offset, e.Data)
			}
			if e.Type == LOG_TYPE_CLUSTERED {
				if _, err := decodeRowUndo(e); err != nil {
					return err
				}
			}
			u.addLocked(e)
		case undoBlobPending:
			if len(e.Data) == 0 {
				return errors.New("empty blob reclaim plan")
			}
			if err := u.retired.decode(e.Data); err != nil {
				return err
			}
		case undoBlobDone:
			if len(e.Data) == 0 || len(e.Data)%32 != 0 {
				return errors.New("malformed blob reclaim acknowledgement")
			}
			u.ackLocked(e.Data)
			u.reclaimable++
		case undoCompensated:
			if err := u.retired.decode(e.Data); err != nil {
				return err
			}
			if !u.popLocked(e.TrxID, e.LSN) {
				return fmt.Errorf("invalid compensation at %d", offset)
			}
		case undoFinished:
			u.cleanupLocked(e.TrxID)
		case undoHistory:
			u.retainLocked(e.TrxID, e.Timestamp)
		default:
			return fmt.Errorf("unknown undo record at %d", offset)
		}
		offset += int64(len(b))
	}
	return nil
}

func (u *UndoLogManager) trimTail(pos int64) error {
	if err := u.undoFile.Truncate(pos); err != nil {
		return err
	}
	if _, err := u.undoFile.Seek(pos, io.SeekStart); err != nil {
		return err
	}
	return u.undoFile.Sync()
}

// Legacy entries have no RecordID or timestamp. Never guess a primary key.
func (u *UndoLogManager) loadLegacy() error {
	for {
		var h [27]byte
		if _, err := io.ReadFull(u.undoFile, h[:]); err != nil {
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("legacy undo header: %w", err)
		}
		e := UndoLogEntry{LSN: binary.BigEndian.Uint64(h[:]), TrxID: int64(binary.BigEndian.Uint64(h[8:])), TableID: binary.BigEndian.Uint64(h[16:]), Type: h[24], Timestamp: time.Now(), Data: make([]byte, binary.BigEndian.Uint16(h[25:]))}
		if _, err := io.ReadFull(u.undoFile, e.Data); err != nil {
			return err
		}
		if e.LSN == 0 {
			e.LSN = u.highLSN + 1
		}
		u.addLocked(e)
	}
}

func (u *UndoLogManager) addLocked(e UndoLogEntry) {
	u.highLSN = max(u.highLSN, e.LSN)
	u.highTx = max(u.highTx, e.TrxID)
	u.indexRowLocked(e, true)
	if e.slot.size != 0 {
		e.Data = nil
	}
	u.history.used += u.entryBytes(e)
	u.logs[e.TrxID] = append(u.logs[e.TrxID], e)
	u.totalLogs++
	u.activeTxns[e.TrxID] = true
	if u.oldestTxnTime.IsZero() || e.Timestamp.Before(u.oldestTxnTime) {
		u.oldestTxnTime = e.Timestamp
	}
}

func (u *UndoLogManager) popLocked(tx int64, lsn uint64) bool {
	es := u.logs[tx]
	n := len(es) - 1
	if n < 0 || es[n].LSN != lsn {
		return false
	}
	u.history.used -= u.entryBytes(es[n])
	u.indexRowLocked(es[n], false)
	es[n] = UndoLogEntry{}
	u.totalLogs--
	if n == 0 {
		delete(u.logs, tx)
		delete(u.activeTxns, tx)
	} else {
		u.logs[tx] = es[:n]
	}
	u.recordCLR(tx, 0, lsn)
	u.reclaimable++
	return true
}

func (u *UndoLogManager) retainLocked(id int64, at time.Time) {
	if len(u.logs[id]) > 0 {
		u.committed[id] = at
		u.checkHistoryLocked()
	}
	delete(u.activeTxns, id)
}

func (u *UndoLogManager) markCommitted(id int64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.waitUndoLocked(id)
	u.markCommittedLocked(id)
}
func (u *UndoLogManager) markCommittedLocked(id int64) {
	if !u.activeTxns[id] {
		return
	}
	u.retainLocked(id, time.Now())
	u.updateOldestLocked()
	u.wakePurge(u.purgeThreshold)
}

// Reconcile once, before accepting transactions. A crash can occur after
// redo fsync and before the in-memory active-to-history transition.
func (u *UndoLogManager) reconcile(committed map[int64]bool) int64 {
	u.mu.Lock()
	defer u.mu.Unlock()
	for id := range u.activeTxns {
		if committed[id] {
			u.retainLocked(id, time.Now())
		}
	}
	u.updateOldestLocked()
	return u.highTx
}

func (u *UndoLogManager) pin(view *formatmvcc.ReadView) {
	if view == nil {
		return
	}
	u.viewsMu.Lock()
	u.views[view] = true
	u.viewsMu.Unlock()
}
func (u *UndoLogManager) ReleaseView(view *formatmvcc.ReadView) {
	if view == nil {
		return
	}
	u.viewsMu.Lock()
	if last := u.control.last.Load(); u.views[view] && last != nil && last.Pinned > 0 && !view.CreateTS.After(last.started) {
		u.wakePurge(0)
	}
	delete(u.views, view)
	u.viewsMu.Unlock()
}

// OpenReadView registers the view before the transaction lock is released.
// A writer cannot finish and purge its previous version in the intervening gap.
func (tm *TransactionManager) OpenReadView(owner int64) *formatmvcc.ReadView {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	v := tm.createReadView(owner)
	tm.undoManager.pin(v)
	return v
}

func (u *UndoLogManager) neededLocked(id int64) bool {
	u.viewsMu.RLock()
	defer u.viewsMu.RUnlock()
	for v := range u.views {
		if !v.IsVisible(uint64(id)) {
			return true
		}
	}
	return false
}

func (u *UndoLogManager) purgeStatus() error {
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed || u.purgeStopped {
		return os.ErrClosed
	}
	return u.failure
}

// A generation stays open until purgeMu is released. Stage immutable page
// payloads outside mu. Appends and rollbacks may change the directory during
// this phase, so the final pass publishes only entries that are still live.
type undoStage struct {
	next   undoPages
	copied map[undoSlot]undoSlot
	reused int
}

func (u *UndoLogManager) Purge() error {
	u.purgeMu.Lock()
	defer u.purgeMu.Unlock()
	if err := u.purgeStatus(); err != nil {
		return err
	}
	if err := u.compactHistory(); err != nil {
		return err
	}
	return u.drainRetired()
}

func (u *UndoLogManager) compactHistory() error {
	u.mu.RLock()
	drop := map[int64]bool{}
	now := time.Now()
	cutoff := now.Add(-u.purgeThreshold)
	nextDue := time.Minute
	pinned, eligible := 0, 0
	for id, at := range u.committed {
		if at.After(cutoff) {
			nextDue = min(nextDue, at.Sub(cutoff))
			continue
		}
		if u.neededLocked(id) {
			pinned++
			continue
		}
		drop[id] = true
		eligible += len(u.logs[id])
	}
	u.wakePurge(nextDue)
	u.group.mu.Lock()
	queued := len(u.group.queue)
	u.group.mu.Unlock()
	plan := purgePolicy(u.purgeWorkers, u.purgeWorkers, eligible, u.syncLatencyLocked(now), queued)
	plan.started, plan.Pinned = now, pinned
	if len(drop) == 0 && u.reclaimable == 0 {
		plan.Workers = 0
		u.control.last.Store(&plan)
		u.mu.RUnlock()
		return nil
	}
	old := u.pages
	r := u.reclaimer
	// The page file is append-only. Copy active entry metadata because the
	// rollback path clears compensated entries in place.
	entries := make([]UndoLogEntry, 0, u.totalLogs-eligible)
	groups := make(map[string][]UndoLogEntry)
	for id, logs := range u.logs {
		if !drop[id] {
			entries = append(entries, logs...)
			continue
		}
		if r.retire == nil {
			continue
		}
		for _, entry := range logs {
			if entry.Type != LOG_TYPE_CLUSTERED {
				continue
			}
			name := ""
			if link := u.links[entry.LSN]; link != nil {
				name = link.table
			}
			groups[name] = append(groups[name], entry)
		}
	}
	plan.Workers = min(plan.Workers, len(groups))
	u.control.last.Store(&plan)
	u.mu.RUnlock()
	stage := undoStage{next: undoPages{generation: 1 - old.generation}, copied: make(map[undoSlot]undoSlot)}
	defer func() { _ = stage.next.close() }()
	batch := u.retireTables(old, r, groups, plan)
	if errors.Is(batch.err, errGapPurgeBusy) {
		// Keep the undo generation live. Retirement retries are owner checked.
		u.wakePurge(time.Second)
		return nil
	}
	if batch.err != nil {
		return batch.err
	}
	copiedPages := 0
	for _, entry := range entries {
		if entry.slot.size == 0 {
			continue
		}
		data, err := old.read(entry.TrxID, entry.slot)
		if err != nil {
			return err
		}
		slot, err := stage.next.write(u.undoDir, entry.TrxID, data)
		if err != nil {
			return err
		}
		stage.copied[entry.slot] = slot
		copiedPages += (len(data) + undoPageSize - 1) / undoPageSize
		if copiedPages >= plan.Batch {
			u.purgePause(plan)
			copiedPages = 0
		}
	}
	if err := stage.next.sync(); err != nil {
		return err
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.waitUndoLocked(0)
	if u.failure != nil {
		return u.failure
	}
	// No newly registered read view can predate a committed transaction.
	// Recheck before switching files, including for explicitly pinned views.
	for id := range drop {
		if u.neededLocked(id) {
			return nil
		}
	}
	for id, job := range batch.tasks {
		u.retired[id] = job
	}
	if err := u.publishHistory(drop, &stage); err != nil {
		return err
	}
	before := u.totalLogs
	for id := range drop {
		for _, e := range u.logs[id] {
			_ = u.updateVersionChain(&e)
		}
		u.cleanupLocked(id)
	}
	u.shrinkHistoryLocked(before)
	u.reclaimer.rows += batch.rows
	u.reclaimer.indexes += batch.indexes
	u.purged += uint64(len(drop))
	u.compactions++
	u.lastCompaction = time.Now()
	u.clrMu.Lock()
	u.clrLogs = make(map[int64][]uint64)
	u.clrMu.Unlock()
	return nil
}

func (u *UndoLogManager) writeSnapshot(f *os.File, drop map[int64]bool, stage *undoStage, slots map[*UndoLogEntry]undoSlot) error {
	next := &stage.next
	buf := bufio.NewWriterSize(f, 128<<10)
	buf.WriteString(undoMagic)
	buf.Write(undoFrame(undoWatermark, UndoLogEntry{LSN: u.highLSN, TrxID: u.highTx}))
	for _, job := range u.retired {
		b, err := packReclaims([]basic.BlobReclaim{job})
		if err != nil {
			return err
		}
		if _, err = buf.Write(undoFrame(undoBlobPending, UndoLogEntry{Data: b})); err != nil {
			return err
		}
	}
	ids := make([]int64, 0, len(u.logs))
	for id := range u.logs {
		if !drop[id] && u.points[id] == nil {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		for i := range u.logs[id] {
			entry := &u.logs[id][i]
			if slot, ok := stage.copied[entry.slot]; ok {
				stage.reused++
				e := *entry
				e.slot = slot
				slots[entry] = slot
				if _, err := buf.Write(next.descriptor(e)); err != nil {
					return err
				}
				continue
			}
			e, err := u.materialize(*entry)
			if err != nil {
				return err
			}
			frame, err := next.frame(u.undoDir, &e)
			if err != nil {
				return err
			}
			slots[entry] = e.slot
			if _, err = buf.Write(frame); err != nil {
				return err
			}
		}
		if at, ok := u.committed[id]; ok {
			buf.Write(undoFrame(undoHistory, UndoLogEntry{TrxID: id, Timestamp: at}))
		}
	}
	if err := next.sync(); err != nil {
		return err
	}
	return buf.Flush()
}

func (u *UndoLogManager) rewriteLocked(drop map[int64]bool) error {
	return u.publishHistory(drop, &undoStage{next: undoPages{generation: 1 - u.pages.generation}})
}
func (u *UndoLogManager) publishHistory(drop map[int64]bool, stage *undoStage) error {
	path := filepath.Join(u.undoDir, "undo.log")
	next := &stage.next
	slots := make(map[*UndoLogEntry]undoSlot)
	if err := replaceSyncedWith(path, func(f *os.File) error {
		// Entries published during staging may still reference the old
		// journal. Finish reading them before closing it for the rename.
		if err := u.writeSnapshot(f, drop, stage, slots); err != nil {
			return err
		}
		err := u.undoFile.Close()
		u.undoFile = nil
		return err
	}); err != nil {
		_ = next.close()
		u.failure = err
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	if err == nil {
		_, err = f.Seek(0, io.SeekEnd)
	}
	u.undoFile = f
	u.group.reserve.end = 0
	if err != nil {
		u.failure = err
		return err
	}
	old := u.pages
	u.pages = *next
	u.pages.journal = f
	next.file = nil
	for entry, slot := range slots {
		entry.slot = slot
		u.history.used -= int64(len(entry.Data))
		entry.Data = nil
	}
	if old.file != nil {
		name := old.file.Name()
		if old.close() == nil && os.Remove(name) == nil && old.count > u.pages.count {
			u.releasedPages += uint64(old.count - u.pages.count)
		}
	}
	// Foreground rollback can remove an entry while its old image is
	// being copied. Only descriptors in the published directory are live.
	u.reclaimable = uint64(len(stage.copied) - stage.reused)
	if u.reclaimable != 0 {
		u.wakePurge(250 * time.Millisecond)
	}
	return nil
}
