package manager

import (
	"bytes"
	"encoding/binary"
)

// Each collector has independently validated its members. Validate the
// boundary too: neither adjacent transaction IDs nor equal keys alone
// establish that these are successive versions of the same physical row.
func followsPointBatch(tail *commitTicket, next *unifiedBatch) bool {
	p := tail.offer
	if p == nil || !p.nextBatch || next == nil || next.taken || len(next.tickets) == 0 {
		return false
	}
	first := next.tickets[0]
	if first.tx.parent != p || p.owner != tail.tx.ID || p.write != tail.write || first.tx.point != tail.tx.point {
		return false
	}
	a, b := tail.write.row, first.write.row
	return a.Table == b.Table && a.Space == b.Space && a.Root == b.Root && a.Epoch == b.Epoch &&
		a.LSN < b.LSN && bytes.Equal(a.Key, b.Key) && bytes.Equal(a.After, b.Before)
}

// Only a writer whose predecessor has published can take ownership.
// Snapshot a contiguous ready prefix under the lifecycle lock. Never
// wait for another vote, and never skip an unready or oversized batch.
// The original payloads stay intact in case the leaf needs a split.
func (b *unifiedBatch) coalesceReady() *unifiedBatch {
	tail := b.tickets[len(b.tickets)-1]
	if tail.offer == nil || !tail.offer.nextBatch {
		return b
	}
	tm := b.tm
	var parts [maxPointDepth]*unifiedBatch
	parts[0] = b
	count, members, size := 1, len(b.tickets), len(b.payload)
	tm.mu.Lock()
	for count < len(parts) && tail.offer != nil && tail.offer.nextBatch {
		next := tail.offer.ready
		if !followsPointBatch(tail, next) || next.tm != tm ||
			members+len(next.tickets) > maxUnifiedMembers ||
			size+len(next.payload)-4+unifiedImageBudget > maxUnifiedBody {
			break
		}
		parts[count] = next
		count++
		members += len(next.tickets)
		size += len(next.payload) - 4
		// Stop this collector from passing the grant independently. Its
		// original goroutine stays parked until the predecessor signals done.
		next.taken = true
		tail.offer.ready = nil
		tail = next.tickets[len(next.tickets)-1]
		tail.tx.sealed = nil
		tail.pending = nil
	}
	tm.mu.Unlock()
	if count == 1 {
		return b
	}

	// Keep each encoded payload in place until the final frame is built.
	merged := &unifiedBatch{tm: tm, parts: parts[:count],
		tickets: make([]*commitTicket, 0, members),
		group:   make([]*undoRequest, 0, members),
	}
	merged.commits = make([]unifiedDecision, 0, members)
	for _, part := range merged.parts {
		merged.tickets = append(merged.tickets, part.tickets...)
		merged.group = append(merged.group, part.group...)
		merged.commits = append(merged.commits, part.commits...)
		merged.highUndo = part.highUndo
	}
	return merged
}

func (b *unifiedBatch) payloadSize() int {
	if len(b.parts) == 0 {
		return len(b.payload)
	}
	size := 4
	for _, part := range b.parts {
		size += len(part.payload) - 4
	}
	return size
}

// UPD1 has a single member count. Copy only the tuples from each
// prepared batch directly into the preallocated WAL frame.
func (b *unifiedBatch) appendPayload(dst []byte) []byte {
	if len(b.parts) == 0 {
		return append(dst, b.payload...)
	}
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b.tickets)))
	for _, part := range b.parts {
		dst = append(dst, part.payload[4:]...)
	}
	return dst
}

// Each internal handoff predates this append. Notify collectors blocked
// on these fences without closing the final tail's separate fence twice.
func (b *unifiedBatch) signalCombinedAppends() {
	for _, part := range b.parts[:len(b.parts)-1] {
		tail := part.tickets[len(part.tickets)-1]
		prefix := tail.offer.prefix
		close(prefix.fences[prefix.depth-1].appended)
	}
}

// The leader owns completion only after the pre-append fallback is ruled
// out. Publishing p.done makes this decision visible to each collector.
// A single finishJoint then owns all acknowledgments, including on error.
func (b *unifiedBatch) ownCompletion() {
	if len(b.parts) < 2 {
		return
	}
	b.tickets[0].combined = b.tickets
	for _, part := range b.parts[1:] {
		part.tickets[0].delegated = true
	}
}
