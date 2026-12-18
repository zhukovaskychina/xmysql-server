package manager

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"
)

// Only the SQL path that fences subsequent statements may defer a write.
type pointWriterKey struct{}
type pointWriter struct {
	tm *TransactionManager
	tx *Transaction
}
type pointWrite struct {
	row  ClusteredUndo
	tree *EnhancedBTreeAdapter
}

// Undo can survive with no page MTR at all. Walk only contiguous active
// singleton replacements. A committed predecessor ends the walk; a torn
// transaction WAL must still restore every uncommitted suffix in reverse.
func (u *UndoLogManager) pointChainBase(v ClusteredUndo) ([]byte, error) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	link := u.links[v.LSN]
	if link == nil || link.tx != v.Tx || len(u.logs[v.Tx]) != 1 || len(v.After) == 0 || len(v.Before) == 0 {
		return nil, nil
	}
	var base []byte
	before := v.Before
	for prev := link.prev; prev != nil && u.activeTxns[prev.tx]; prev = prev.prev {
		logs := u.logs[prev.tx]
		if len(logs) != 1 || logs[0].LSN != prev.lsn || logs[0].Type != LOG_TYPE_CLUSTERED {
			return nil, nil
		}
		e, err := u.materialize(logs[0])
		if err != nil {
			return nil, err
		}
		row, err := decodeRowUndo(e)
		if err != nil {
			return nil, err
		}
		if len(row.Before) == 0 || !bytes.Equal(row.After, before) {
			return nil, nil
		}
		base = row.Before
		before = base
	}
	return base, nil
}

func (tm *TransactionManager) WithPointWriter(ctx context.Context, tx *Transaction) context.Context {
	return context.WithValue(ctx, pointWriterKey{}, pointWriter{tm, tx})
}

func newPointHandoff(owner int64, table, address string, write *pointWrite) *pointHandoff {
	return &pointHandoff{owner: owner, table: table, address: address, write: write, vote: make(chan *commitTicket), stop: make(chan struct{}, 1), done: make(chan struct{})}
}

// No reader except the designated next X owner can use this image.
// Once publication finishes, ordinary reads see the same bytes in the tree.
func (a *EnhancedBTreeAdapter) privatePoint(ctx context.Context, keys map[string]struct{}) *IndexRecord {
	writer, ok := ctx.Value(pointWriterKey{}).(pointWriter)
	if !ok || writer.tx == nil {
		return nil
	}
	tm, tx := writer.tm, writer.tx
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	p := tx.parent
	if p == nil || p.write == nil || tm.activeTransactions[tx.ID] != tx || tm.finishing[tx.ID] {
		return nil
	}
	select {
	case <-p.done:
		return nil
	default:
	}
	v := p.write.row
	if _, ok := keys[string(v.Key)]; !ok || a.spaceID != v.Space || a.rootPageNo != v.Root {
		return nil
	}
	return &IndexRecord{Key: bytes.Clone(v.Key), Value: bytes.Clone(v.After)}
}

func (u *UndoLogManager) pointWrite(tx int64) *pointWrite {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.points[tx]
}

// Keep the first local singleton UPDATE private. Reserve a stable undo LSN
// now so savepoints, the SQL journal and the next writer agree on identity.
// Neither a public version link nor a dirty page exists at this point.
func (tm *TransactionManager) stagePoint(ctx context.Context, tx *Transaction, table string, a *EnhancedBTreeAdapter, key any, after []byte, stamp func([]byte, int64, uint64) []byte, parent *pointHandoff) (bool, error) {
	// The transaction can outlive the original statement (savepoint,
	// subsequent DML). A completed handoff cannot authorize another key.
	if parent != nil {
		select {
		case <-parent.done:
			if parent.err != nil {
				return false, parent.err
			}
			parent = nil
		default:
		}
	}
	intent, ok := ctx.Value(pointCommitKey{}).(pointIntent)
	if !ok || len(after) == 0 || intent.eligible == nil || (parent == nil && !intent.eligible()) || a.enhancedManager.storageManager.pageRedo != tm.redoManager {
		return false, nil
	}
	k, err := a.convertKeyToBytes(key)
	if err != nil {
		return false, err
	}
	if string(k) != intent.target.key || !strings.EqualFold(table, intent.target.guard.table) {
		return false, nil
	}
	// Reject oversized input at UPDATE, before accepting a commit vote.
	raw, err := a.enhancedManager.GetIndex(a.defaultIndexID)
	if err != nil {
		return false, err
	}
	idx, ok := raw.(*EnhancedBTreeIndex)
	if !ok {
		return false, nil
	}
	capacity := idx.capacity()
	epoch, err := a.enhancedManager.storageManager.SpaceEpoch(a.spaceID)
	if err != nil {
		return false, err
	}
	row := ClusteredUndo{Tx: tx.ID, Table: intent.target.guard.table, Space: a.spaceID, Root: a.rootPageNo, Epoch: epoch, Key: bytes.Clone(k)}
	if parent != nil && parent.write != nil {
		if parent.table != row.Table || parent.address != row.address() {
			return false, ErrInvalidTrxState
		}
		row.Before = parent.write.row.After
	} else {
		row.Before, err = a.currentImage(ctx, k)
		if err != nil {
			return false, err
		}
		if len(row.Before) == 0 {
			return false, errMissingClusteredKey
		}
		row.Before = bytes.Clone(row.Before)
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.activeTransactions[tx.ID] != tx || tm.finishing[tx.ID] || tx.rollbackOnly || tx.IsReadOnly || tx.coordinatorOwned {
		return false, ErrInvalidTrxState
	}
	guard := intent.target.guard
	held, bit := recordKey(guard)
	grant := tm.ranges.shard(guard.table).held[tx.ID][held]
	if bit == 0 || grant == nil || grant.writers&bit == 0 || len(tx.RedoLogs) != 0 {
		return false, nil
	}
	u := tm.undoManager
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.failure != nil {
		return false, u.failure
	}
	if u.closed || u.reverting[tx.ID] || u.points[tx.ID] != nil {
		return false, ErrInvalidTrxState
	}
	if len(u.logs[tx.ID]) != 0 {
		return false, nil
	}
	if head := u.rows[row.Table][row.address()]; head != nil && u.activeTxns[head.tx] && !parent.permits(row, head) {
		// Only a sealed predecessor of this version can own the active head.
		return false, ErrInvalidTrxState
	}
	row.LSN = u.highLSN + 1
	if stamp != nil {
		after = stamp(after, tx.ID, row.LSN)
	}
	if len(k)+len(after)+recordOverhead > capacity {
		return false, ErrRecordTooLarge
	}
	u.highLSN = row.LSN
	row.After = bytes.Clone(after)
	if u.points == nil {
		u.points = make(map[int64]*pointWrite)
	}
	u.points[tx.ID] = &pointWrite{row: row, tree: a}
	c := u.changes[row.Table]
	c.Writes++
	u.changes[row.Table] = c
	tx.point = intent.target
	return true, nil
}

// Materialize before any following statement (read, savepoint, further
// DML). Use the same lifecycle exclusion and drain accounting as COMMIT.
func (tm *TransactionManager) materializePoint(tx *Transaction) error {
	if tm.undoManager.pointWrite(tx.ID) == nil {
		return nil
	}
	tm.mu.Lock()
	if tm.draining || tm.activeTransactions[tx.ID] != tx || tm.finishing[tx.ID] {
		tm.mu.Unlock()
		return ErrInvalidTrxState
	}
	write := tm.undoManager.pointWrite(tx.ID)
	if write == nil {
		tm.mu.Unlock()
		return nil
	}
	tm.finishing[tx.ID] = true
	tm.outcomes.Add(1)
	tm.mu.Unlock()
	defer tm.outcomes.Done()
	err := tm.persistPointChain(&commitTicket{tx: tx, write: write}, false)
	if err == nil {
		tm.mu.Lock()
		delete(tm.finishing, tx.ID)
		tm.mu.Unlock()
	}
	return err
}

// This part reads immutable private versions only. It can run before
// the previous frame publishes, including encoding the undo payloads.
func (tm *TransactionManager) encodePointChain(root *commitTicket) ([]*undoRequest, []byte, error) {
	u := tm.undoManager
	v := root.write.row
	before := v.Before
	var prior uint64
	var group []*undoRequest
	for t := root; t != nil; t = t.child {
		if t.write == nil || u.pointWrite(t.tx.ID) != t.write {
			return nil, nil, ErrInvalidTrxState
		}
		row := t.write.row
		if row.Tx != t.tx.ID || row.Table != v.Table || row.address() != v.address() || !bytes.Equal(before, row.Before) || row.LSN <= prior {
			return nil, nil, fmt.Errorf("broken point version chain")
		}
		e := row.entry()
		e.LSN = row.LSN
		group = append(group, &undoRequest{entry: &e})
		before, prior = row.After, row.LSN
	}
	return group, before, nil
}

// Only a chain with completed commit votes can carry decisions in its
// physical WAL frame. Statement materialization and structural edits
// still require the undo-first protocol.
func (tm *TransactionManager) persistPointChain(root *commitTicket, committing bool) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("point write requires restart: %w", err)
			tm.joint.failure.CompareAndSwap(nil, &err)
		}
	}()
	u := tm.undoManager
	a, v := root.write.tree, root.write.row
	ctx := context.Background()
	group, before, prepErr := tm.encodePointChain(root)
	var b *unifiedBatch
	if committing && prepErr == nil {
		b, prepErr = tm.prepareUnified(root, group)
	}
	// The predecessor either takes this batch into its own frame or
	// publishes independently before we can start any physical work.
	if p := root.tx.parent; p != nil && p.nextBatch {
		select {
		case <-p.done:
		default:
			if b != nil {
				b.prepareAhead(p)
			}
			<-p.done
		}
		p.ready = nil // the predecessor can no longer inspect this handoff
		if root.delegated {
			return nil
		}
		if p.err != nil {
			return p.err
		}
	}
	if prepErr != nil {
		return prepErr
	}
	if err = tm.PointCommitError(); err != nil {
		return err
	}
	epoch, err := a.enhancedManager.storageManager.SpaceEpoch(v.Space)
	if err != nil {
		return err
	}
	if epoch != v.Epoch {
		return fmt.Errorf("point write epoch changed")
	}
	if b != nil {
		start := time.Now()
		frame := b.coalesceReady()
		final := frame.tickets[len(frame.tickets)-1].write.row.After
		writeErr := a.replaceImage(context.WithValue(ctx, unifiedKey{}, frame), v.Key, v.Before, final)
		if writeErr == errSeparatePoint && frame != b {
			// No links or bytes were installed. Retry the leader alone;
			// each successor still owns its original votes and payload.
			frame = b
			writeErr = a.replaceImage(context.WithValue(ctx, unifiedKey{}, b), v.Key, v.Before, before)
		}
		if writeErr != errSeparatePoint {
			frame.ownCompletion()
			u.group.pageTime.record(start)
			if writeErr != nil {
				return writeErr
			}
			for _, t := range frame.tickets {
				t.unified, t.lsn = true, frame.lsn
			}
			if len(frame.parts) > 1 {
				tm.joint.coalescedFrames.Add(1)
				tm.joint.coalescedBatches.Add(uint64(len(frame.parts)))
				tm.joint.coalescedTransactions.Add(uint64(len(frame.tickets)))
			}
			tm.joint.groups.Add(1)
			if root.followers > 0 {
				tm.joint.hotGroups.Add(1)
			}
			if len(frame.tickets) > 1 {
				tm.joint.sharedUndoGroups.Add(1)
				tm.joint.sharedPageGroups.Add(1)
				tm.joint.sharedPageUpdates.Add(uint64(len(frame.tickets)))
			}
			return nil
		}
	}
	start := time.Now()
	if len(group) == 1 {
		// Independent singletons keep sharing the normal undo writer.
		err = u.submit(group[0])
	} else {
		err = u.submit(&undoRequest{chain: group})
	}
	u.group.undoTime.record(start)
	if err != nil {
		return err
	}
	if len(group) > 1 {
		tm.joint.sharedUndoGroups.Add(1)
	}
	start = time.Now()
	err = a.replaceImage(ctx, v.Key, v.Before, before)
	u.group.pageTime.record(start)
	if err == nil && len(group) > 1 {
		tm.joint.sharedPageGroups.Add(1)
		tm.joint.sharedPageUpdates.Add(uint64(len(group)))
	}
	return err
}
