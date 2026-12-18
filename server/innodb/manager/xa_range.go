package manager

import (
	"fmt"
	"strconv"
	"strings"
)

// Binary primary keys must not be normalized as UTF-8 in the XA manifest.
type XAKeyRange struct {
	Table     string
	Low, High int64
	Opaque    []byte
	Exclusive bool
	Index     string   `json:",omitempty"`
	Start     []byte   `json:",omitempty"`
	End       []byte   `json:",omitempty"`
	Mutation  bool     `json:",omitempty"`
	Mode      LockMode `json:",omitempty"`
}

func (tm *TransactionManager) XARanges(id int64) []XAKeyRange {
	if tm == nil || id == 0 {
		return nil
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	var out []XAKeyRange
	for i := range tm.ranges.shards {
		for k, grant := range tm.ranges.shards[i].held[id] {
			if k.span.StatementID != 0 {
				continue
			}
			grant.eachRecord(func(s KeyRange, x bool) {
				out = append(out, XAKeyRange{Table: k.table, Low: s.Low, High: s.High, Opaque: []byte(s.Opaque), Exclusive: x, Index: s.Index, Start: []byte(s.Start), End: []byte(s.End), Mutation: s.Mutation, Mode: s.Mode})
			})
		}
	}
	return out
}

// Only an explicit lock-only manifest may recover without row undo.
func (tm *TransactionManager) RecoverXAWithRanges(id int64, list []XAKeyRange, lockOnly bool) error {
	if lockOnly && len(list) == 0 {
		return ErrInvalidTrxState
	}
	return tm.installXARanges(id, list, true, lockOnly)
}

func (tm *TransactionManager) RestoreXARanges(id int64, list []XAKeyRange) error {
	return tm.installXARanges(id, list, false, false)
}

// Restore a branch atomically. A conflicting prepared branch cannot be
// resolved by sleeping during startup. Return an error without publishing
// any part of the incoming ownership or its locks.
func (tm *TransactionManager) installXARanges(id int64, list []XAKeyRange, register, lockOnly bool) error {
	if len(list) == 0 {
		// A legacy manifest contains no predicates. Recover at least the
		// written keys directly from the clustered version directory.
		u := tm.undoManager
		u.mu.RLock()
		for _, entry := range u.logs[id] {
			n := u.links[entry.LSN]
			if n == nil || len(n.addr) < 16 {
				continue
			}
			raw := n.addr[16:]
			point := XAKeyRange{Table: n.table, Exclusive: true}
			if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
				point.Low = v
				point.High = v
			} else {
				point.Opaque = []byte("=" + raw)
			}
			list = append(list, point)
		}
		u.mu.RUnlock()
	}
	incoming := make(map[keyGuard]bool, len(list))
	for _, lock := range list {
		switch lock.Mode {
		case LOCK_MODE_RECORD:
		case LOCK_MODE_GAP, LOCK_MODE_NEXT_KEY:
			if lock.Mutation {
				return fmt.Errorf("invalid XA scan mode for transaction %d", id)
			}
		case LOCK_MODE_INSERT_INTENTION:
			if !lock.Mutation || !lock.Exclusive {
				return fmt.Errorf("invalid XA insert intention for transaction %d", id)
			}
		default:
			return fmt.Errorf("unsupported XA range mode for transaction %d", id)
		}
		if lock.Table == "" || lock.Low > lock.High || string(lock.Start) > string(lock.End) ||
			(lock.Index != "" && (len(lock.Start) == 0 || len(lock.Start)%8 != 0 || len(lock.Start) != len(lock.End))) || (lock.Index == "" && (len(lock.Start) != 0 || (len(lock.End) != 0 && (len(lock.Opaque) == 0 || string(lock.Opaque) > string(lock.End))))) {
			return fmt.Errorf("invalid XA range for transaction %d", id)
		}
		span := KeyRange{Low: lock.Low, High: lock.High, Opaque: string(lock.Opaque), Index: lock.Index, Start: string(lock.Start), End: string(lock.End), Mutation: lock.Mutation, Mode: lock.Mode}
		g := keyGuard{strings.ToLower(lock.Table), span}
		incoming[g] = incoming[g] || lock.Exclusive
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	d := &tm.ranges
	if tm.draining || d.waiting[id] != nil {
		return ErrInvalidTrxState
	}
	for key, exclusive := range incoming {
		b := d.shard(key.table).buckets[key.scope()]
		if b == nil {
			continue
		}
		request := rangeWait{tx: id, guard: key, x: exclusive}
		if edges := d.blockers(b, &request, b.queue); len(edges) > 0 {
			return fmt.Errorf("XA transaction %d conflicts with %d on %s", id, edges[0].BlockingTxID, key.table)
		}
	}
	if register {
		if err := tm.recoverXALocked(id, lockOnly); err != nil {
			return err
		}
	} else if tm.activeTransactions[id] == nil || tm.finishing[id] {
		return ErrInvalidTrxState
	}
	for g, x := range incoming {
		d.grant(d.bucket(g), id, g, x)
	}
	return nil
}
