package manager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"time"
)

// UPD1 uses the physical WAL's framing, segment lifetime and sync queue.
// Its one LSN commits the entire chain, including the final leaf image.
// No separate transaction decision is required during recovery.
const (
	maxUnifiedBody      = 1 << 20
	maxUnifiedMembers   = 4096
	unifiedMemberHeader = 40
	unifiedImageBudget  = 4 + 8 + PAGE_SIZE // length, page address and worst-case full image
)

// Retain only the fields needed by HasCommittedTransaction and checkpoint.
// In particular, never pin the frame containing the undo payloads.
type unifiedDecision struct {
	id       int64
	metadata []byte
}

type unifiedSummary struct {
	lsn, highUndo uint64
	commits       []unifiedDecision
}

type unifiedKey struct{}
type unifiedBatch struct {
	taken bool            // under tm.mu, a predecessor has frozen this collector
	parts []*unifiedBatch // original collectors for a combined frame only
	unifiedSummary
	tm      *TransactionManager
	tickets []*commitTicket
	group   []*undoRequest
	payload []byte
}

// This sentinel is only legal before installing undo links or writing WAL.
var errSeparatePoint = errors.New("requires separate point fences")

// SetUnifiedPointWAL controls subsequent point commits. Both formats can
// coexist in a segment and the reader always accepts both.
func (r *RedoLogManager) SetUnifiedPointWAL(enabled bool) { r.disableUnified.Store(!enabled) }

// Called after append and before sync. Neither the WAL writer nor the
// leaf latch may wait on the transaction lifecycle lock. A missed opportunity
// leaves the ordinary FIFO grant and publication path intact.
func (b *unifiedBatch) openNextBatch() {
	tail := b.tickets[len(b.tickets)-1]
	tm := b.tm
	if len(b.parts) > 1 {
		// Admit the next writer before waking collectors that reacquire tm.mu.
		defer b.signalCombinedAppends()
	}
	if p := tail.offer; p != nil {
		// A private successor already has the grant. Wake the deepest
		// collector without taking the lifecycle lock under the leaf latch.
		if p.nextBatch {
			close(p.prefix.fences[p.prefix.depth-1].appended)
		}
		return
	}
	if tm.redoManager.groupCommit.GetMaxBatchSize() < 2 || !tm.mu.TryLock() {
		return
	}
	defer tm.mu.Unlock()
	if tm.draining || tm.PointCommitError() != nil {
		return
	}
	tail.tx.sealed = tail
	if len(tm.ranges.waiting) > 0 {
		tm.reservePointLocked(tail, nil, &pointPrefix{})
	}
}

func (tm *TransactionManager) prepareUnified(root *commitTicket, group []*undoRequest) (*unifiedBatch, error) {
	r := tm.redoManager
	if r.pages == nil || r.disableUnified.Load() || len(group) > maxUnifiedMembers ||
		root.write.tree.enhancedManager.storageManager.pageRedo != r {
		return nil, nil
	}
	r.mu.RLock()
	archived, failure := r.logArchiver != nil, r.writeFailure
	r.mu.RUnlock()
	if archived || failure != nil {
		return nil, failure
	}
	if r.closed.Load() {
		return nil, os.ErrClosed
	}
	size := 4
	for t, i := root, 0; t != nil; t, i = t.child, i+1 {
		size += unifiedMemberHeader + len(group[i].entry.Data) + len(t.tx.CommitMetadata)
		if len(t.tx.RedoLogs) > 0 || size+unifiedImageBudget > maxUnifiedBody {
			return nil, nil
		}
		if !r.dependencyDurable(t.tx.prior) {
			return nil, fmt.Errorf("undurable predecessor %d", t.tx.prior.tx)
		}
	}
	b := &unifiedBatch{tm: tm, group: group, tickets: make([]*commitTicket, 0, len(group))}
	b.commits = make([]unifiedDecision, 0, len(group))
	p := binary.LittleEndian.AppendUint32(make([]byte, 0, size), uint32(len(group)))
	for t := root; t != nil; t = t.child {
		e := group[len(b.tickets)].entry
		b.tickets = append(b.tickets, t)
		b.highUndo = e.LSN
		meta := t.tx.CommitMetadata
		b.commits = append(b.commits, unifiedDecision{id: e.TrxID, metadata: bytes.Clone(meta)})
		for _, v := range []uint64{uint64(e.TrxID), e.LSN, e.TableID, e.RecordID} {
			p = binary.LittleEndian.AppendUint64(p, v)
		}
		p = binary.LittleEndian.AppendUint32(p, uint32(len(e.Data)))
		p = binary.LittleEndian.AppendUint32(p, uint32(len(meta)))
		p = append(p, e.Data...)
		p = append(p, meta...)
	}
	b.payload = p
	return b, nil
}

// The leaf is latched. Never wait on a purge/rollback holding the undo
// mutex here. Active links must precede visibility of the new page, and
// must stay out of undo snapshots until the decision becomes durable.
func (b *unifiedBatch) installLinks() error {
	u := b.tm.undoManager
	if !u.mu.TryLock() {
		return errSeparatePoint
	}
	defer u.mu.Unlock()
	if u.closed {
		return os.ErrClosed
	}
	if u.failure != nil {
		return u.failure
	}
	for _, t := range b.tickets {
		if u.points[t.tx.ID] != t.write || len(u.logs[t.tx.ID]) != 0 {
			return ErrInvalidTrxState
		}
	}
	now := time.Now()
	for i, t := range b.tickets {
		e := *b.group[i].entry
		e.Timestamp = now
		u.addLocked(e)
		t.submitted = now
		b.tm.joint.queue.record(t.queued)
	}
	return nil
}

// Keep the MTR1/DLT1 payload (full size denotes a full image), with
// a length prefix, followed by the member count and ordered decisions.
func (b *unifiedBatch) frame(page []byte, name string) []byte {
	off := frameHeader + len(name)
	image := page[off : len(page)-frameFooter]
	size := 4 + len(image) + b.payloadSize()
	out := make([]byte, off, off+size+frameFooter)
	copy(out, page[:off])
	copy(out, "UPD1")
	putField(out, 4, uint32(size))
	putField(out, 28, walSum(out[:28]))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(image)))
	out = append(out, image...)
	out = b.appendPayload(out)
	out = binary.LittleEndian.AppendUint32(out, walSum(out))
	return append(out, "END1"...)
}

func decodeUnified(body []byte, last uint64) (unifiedSummary, []byte, error) {
	var s unifiedSummary
	bad := errors.New("invalid unified WAL chain")
	if len(body) < 8 || len(body) > maxUnifiedBody {
		return s, nil, bad
	}
	n := int(pageField(body, 0))
	if n < deltaHeader || n > PAGE_SIZE+8 || n > len(body)-8 {
		return s, nil, bad
	}
	image := body[4 : 4+n]
	count := int(pageField(body, 4+n))
	p := body[8+n:]
	if count < 1 || count > maxUnifiedMembers || count > len(p)/unifiedMemberHeader {
		return s, nil, bad
	}
	s.lsn = last
	s.commits = make([]unifiedDecision, 0, count)
	seen := make(map[int64]bool, count)
	var prev ClusteredUndo
	for i := 0; i < count; i++ {
		if len(p) < unifiedMemberHeader {
			return s, nil, bad
		}
		le := binary.LittleEndian
		e := UndoLogEntry{Type: LOG_TYPE_CLUSTERED, TrxID: int64(le.Uint64(p)), LSN: le.Uint64(p[8:]), TableID: le.Uint64(p[16:]), RecordID: le.Uint64(p[24:])}
		u, m := int(pageField(p, 32)), int(pageField(p, 36))
		p = p[unifiedMemberHeader:]
		if e.TrxID <= 0 || seen[e.TrxID] || e.LSN <= s.highUndo || u < 0 || u > len(p) || m < 0 || m > 65535 || m > len(p)-u {
			return s, nil, bad
		}
		seen[e.TrxID] = true
		e.Data = p[:u]
		row, err := decodeRowUndo(e)
		if err != nil || row.Space != pageField(image, 4) || len(row.Before) == 0 || len(row.After) == 0 ||
			(i > 0 && (prev.Table != row.Table || prev.address() != row.address() || !bytes.Equal(prev.After, row.Before))) {
			return s, nil, bad
		}
		s.highUndo = e.LSN
		s.commits = append(s.commits, unifiedDecision{id: e.TrxID, metadata: bytes.Clone(p[u : u+m])})
		prev, p = row, p[u+m:]
	}
	if len(p) != 0 {
		return s, nil, bad
	}
	return s, image, nil
}
