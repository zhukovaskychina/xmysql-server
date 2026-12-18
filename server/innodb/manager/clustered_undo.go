package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strings"
	"time"

	formatmvcc "github.com/zhukovaskychina/xmysql-server/server/innodb/storage/format/mvcc"
)

// ClusteredUndo carries the exact adapter key and XIR1 bytes. A key change
// is a delete and an insert, each protected before its own physical MTR.
type ClusteredUndo struct {
	// Recovery only. Derived from the verified active chain, never serialized.
	unpublishedBase    []byte
	Table              string
	Space, Root        uint32
	Epoch              uint64
	Key, Before, After []byte
	Tx                 int64
	LSN                uint64
}

type rowVersions map[string]map[string]*rowLink

// Only these links and the transaction directory stay resident. All long
// values live on rollback segment pages, including the head of a chain.
type rowLink struct {
	table, addr string
	tx          int64
	lsn         uint64
	ordinal     int
	prev, next  *rowLink
}

// ClusteredChanges detects writes or compensation spanning an index scan.
// Purging committed history cannot invalidate a pinned view.
type ClusteredChanges struct {
	Writes, Published, Rollbacks uint64
}

func (u *UndoLogManager) ChangesForTable(table string) ClusteredChanges {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.changes[strings.ToLower(table)]
}

func (v ClusteredUndo) address() string {
	b := binary.LittleEndian.AppendUint32(nil, v.Space)
	b = binary.LittleEndian.AppendUint32(b, v.Root)
	b = binary.LittleEndian.AppendUint64(b, v.Epoch)
	return string(append(b, v.Key...))
}

func (v ClusteredUndo) entry() UndoLogEntry {
	b := binary.LittleEndian.AppendUint32(nil, uint32(len(v.Table)))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(v.Key)))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(v.Before)))
	if v.Epoch != 0 {
		// The high bit cannot occur in a legacy length (64 MiB frame cap).
		putField(b, 0, uint32(len(v.Table))|1<<31)
		b = binary.LittleEndian.AppendUint64(b, v.Epoch)
	}
	b = append(b, v.Table...)
	b = append(b, v.Key...)
	b = append(b, v.Before...)
	b = append(b, v.After...)
	h := fnv.New64a()
	_, _ = h.Write(v.Key)
	return UndoLogEntry{TrxID: v.Tx, Type: LOG_TYPE_CLUSTERED, TableID: uint64(v.Space)<<32 | uint64(v.Root), RecordID: h.Sum64(), Data: b}
}

func decodeRowUndo(e UndoLogEntry) (ClusteredUndo, error) {
	b := e.Data
	if len(b) < 12 {
		return ClusteredUndo{}, errors.New("short clustered undo")
	}
	n := pageField(b, 0)
	start := 12
	var epoch uint64
	if n&(1<<31) != 0 {
		if len(b) < 20 {
			return ClusteredUndo{}, errors.New("short undo identity")
		}
		epoch = binary.LittleEndian.Uint64(b[12:])
		if epoch == 0 {
			return ClusteredUndo{}, errors.New("invalid undo identity")
		}
		start = 20
		n &^= 1 << 31
	}
	i := start + int(n)
	j := i + int(pageField(b, 4))
	k := j + int(pageField(b, 8))
	if i <= start || j < i || k < j || k > len(b) || j >= len(b) {
		return ClusteredUndo{}, errors.New("invalid clustered undo lengths")
	}
	return ClusteredUndo{Epoch: epoch, Table: string(b[start:i]), Space: uint32(e.TableID >> 32), Root: uint32(e.TableID), Key: b[i:j], Before: b[j:k], After: b[k:], Tx: e.TrxID, LSN: e.LSN}, nil
}

func (u *UndoLogManager) indexRowLocked(e UndoLogEntry, add bool) {
	if e.Type != LOG_TYPE_CLUSTERED {
		return
	}
	if add {
		v, err := decodeRowUndo(e)
		if err != nil {
			return
		}
		table, addr := strings.ToLower(v.Table), v.address()
		c := u.changes[table]
		// Private updates already counted their logical write. A scan
		// must still detect the later publication of their undo links.
		if p := u.points[e.TrxID]; p == nil || p.row.LSN != e.LSN {
			c.Writes++
		}
		c.Published++
		u.changes[table] = c
		if u.rows[table] == nil {
			u.rows[table] = make(map[string]*rowLink)
		}
		node := &rowLink{table: table, addr: addr, tx: e.TrxID, lsn: e.LSN, ordinal: len(u.logs[e.TrxID])}
		u.links[e.LSN] = node
		// Compaction orders entries by transaction, not by their original LSN.
		cursor := u.rows[table][addr]
		for cursor != nil && cursor.lsn > e.LSN {
			node.next = cursor
			cursor = cursor.prev
		}
		node.prev = cursor
		if cursor != nil {
			cursor.next = node
		}
		if node.next != nil {
			node.next.prev = node
		} else {
			u.rows[table][addr] = node
		}
		return
	}
	n := u.links[e.LSN]
	if n == nil {
		return
	}
	if u.activeTxns[n.tx] {
		c := u.changes[n.table]
		c.Rollbacks++
		u.changes[n.table] = c
	}
	if n.prev != nil {
		n.prev.next = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else if n.prev != nil {
		u.rows[n.table][n.addr] = n.prev
	} else {
		delete(u.rows[n.table], n.addr)
		if len(u.rows[n.table]) == 0 {
			delete(u.rows, n.table)
		}
	}
	delete(u.links, e.LSN)
}

// VisibleBefore follows DB_ROLL_PTR (the stable undo LSN, independent of file
// generation) and reads only the oldest invisible write's before-image.
func (u *UndoLogManager) VisibleBefore(ptr uint64, view *formatmvcc.ReadView, owner int64) (ClusteredUndo, bool, error) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.beforeLocked(u.links[ptr], view, owner)
}
func (u *UndoLogManager) beforeLocked(n *rowLink, view *formatmvcc.ReadView, owner int64) (ClusteredUndo, bool, error) {
	var first *rowLink
	for n != nil && n.tx != owner && !view.IsVisible(uint64(n.tx)) {
		first = n
		n = n.prev
	}
	if first == nil {
		return ClusteredUndo{}, false, nil
	}
	e, err := u.materialize(u.logs[first.tx][first.ordinal])
	if err != nil {
		return ClusteredUndo{}, false, err
	}
	row, err := decodeRowUndo(e)
	return row, true, err
}
func (u *UndoLogManager) HasInvisible(table string, view *formatmvcc.ReadView, owner int64) bool {
	u.mu.RLock()
	defer u.mu.RUnlock()
	if view == nil || (len(view.ActiveTxIDs) == 0 && uint64(u.highTx) < view.HighWaterMark) {
		return false
	}
	for _, h := range u.rows[strings.ToLower(table)] {
		if h.tx != owner && !view.IsVisible(uint64(h.tx)) {
			return true
		}
	}
	return false
}

// InvisiblePoint also finds a deleted row, whose live slot no longer
// carries a rollback pointer. Never walk unrelated chains for a point read.
func (u *UndoLogManager) InvisiblePoint(table string, view *formatmvcc.ReadView, owner int64, a *EnhancedBTreeAdapter, key string) ([]ClusteredUndo, error) {
	if view == nil {
		return nil, nil
	}
	epoch, err := a.enhancedManager.storageManager.SpaceEpoch(a.spaceID)
	if err != nil {
		return nil, err
	}
	addr := ClusteredUndo{Space: a.spaceID, Root: a.rootPageNo, Epoch: epoch, Key: []byte(key)}
	u.mu.RLock()
	defer u.mu.RUnlock()
	head := u.rows[strings.ToLower(table)][addr.address()]
	v, ok, err := u.beforeLocked(head, view, owner)
	if !ok || err != nil {
		return nil, err
	}
	return []ClusteredUndo{v}, nil
}

func (u *UndoLogManager) InvisibleRows(table string, view *formatmvcc.ReadView, owner int64, ptrs []uint64) ([]ClusteredUndo, error) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	if view == nil || (len(view.ActiveTxIDs) == 0 && uint64(u.highTx) < view.HighWaterMark) {
		return nil, nil
	}
	var out []ClusteredUndo
	table = strings.ToLower(table)
	seen := make(map[uint64]bool, len(ptrs))
	for _, ptr := range ptrs {
		head := u.links[ptr]
		if head == nil || head.table != table || head.next != nil {
			continue
		}
		seen[ptr] = true
		v, ok, err := u.beforeLocked(head, view, owner)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, v)
		}
	}
	// Rows absent from this scan (including a delete or a key move) have
	// no live DB_ROLL_PTR. Their last undo record is the starting point.
	for _, head := range u.rows[table] {
		if seen[head.lsn] {
			continue
		}
		v, ok, err := u.beforeLocked(head, view, owner)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, v)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LSN < out[j].LSN })
	return out, nil
}

func (u *UndoLogManager) SetClusteredRollback(fn func(ClusteredUndo) error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.rowRollback = func(e UndoLogEntry) error {
		v, err := decodeRowUndo(e)
		if err != nil {
			return err
		}
		v.unpublishedBase, err = u.pointChainBase(v)
		if err != nil {
			return err
		}
		return fn(v)
	}
}

func (u *UndoLogManager) HasClusteredUndo(id int64) bool {
	u.mu.RLock()
	defer u.mu.RUnlock()
	for _, e := range u.logs[id] {
		if e.Type == LOG_TYPE_CLUSTERED {
			return true
		}
	}
	return false
}

func (a *EnhancedBTreeAdapter) currentImage(ctx context.Context, key []byte) ([]byte, error) {
	rec, err := a.enhancedManager.Search(ctx, a.defaultIndexID, key)
	if errors.Is(err, errMissingClusteredKey) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return rec.Value, nil
}

var errMissingClusteredKey = errors.New("record not found")

func (u *UndoLogManager) LogClustered(ctx context.Context, tx int64, table string, a *EnhancedBTreeAdapter, key any, after []byte, stamp func([]byte, int64, uint64) []byte) ([]byte, error) {
	v, err := u.logImage(ctx, tx, table, a, key, after, stamp, false)
	return v.After, err
}

// ReplaceClustered logs the two versions in one undo record. The caller
// holds the row X lock through commit and owns any required rollback.
func (u *UndoLogManager) ReplaceClustered(ctx context.Context, tx int64, table string, a *EnhancedBTreeAdapter, key any, after []byte, stamp func([]byte, int64, uint64) []byte) error {
	if len(after) == 0 {
		return errors.New("empty clustered replacement")
	}
	start := time.Now()
	v, err := u.logImage(ctx, tx, table, a, key, after, stamp, true)
	u.group.undoTime.record(start)
	if err != nil {
		return err
	}
	defer u.group.pageTime.record(time.Now())
	return a.replaceImage(ctx, v.Key, v.Before, v.After)
}
func (u *UndoLogManager) logImage(ctx context.Context, tx int64, table string, a *EnhancedBTreeAdapter, key any, after []byte, stamp func([]byte, int64, uint64) []byte, replace bool) (ClusteredUndo, error) {
	k, err := a.convertKeyToBytes(key)
	if err != nil {
		return ClusteredUndo{}, err
	}
	epoch, err := a.enhancedManager.storageManager.SpaceEpoch(a.spaceID)
	if err != nil {
		return ClusteredUndo{}, err
	}
	v := ClusteredUndo{Table: table, Epoch: epoch, Space: a.spaceID, Root: a.rootPageNo, Key: k, After: after, Tx: tx}
	request := &undoRequest{prepare: func(lsn uint64) (*UndoLogEntry, error) {
		head := u.rows[strings.ToLower(table)][v.address()]
		if head != nil && head.tx != tx && u.activeTxns[head.tx] {
			stage, _ := ctx.Value(hotStageKey{}).(*hotStage)
			if !replace || stage == nil || !stage.parent.permits(v, head) || len(u.logs[tx]) > 0 {
				return nil, fmt.Errorf("clustered key held by transaction %d", head.tx)
			}
		}
		before, err := a.currentImage(ctx, k)
		if err != nil {
			return nil, err
		}
		v.Before = before
		if len(before) == 0 && len(after) == 0 {
			return nil, nil
		}
		if replace && len(before) == 0 {
			return nil, errMissingClusteredKey
		}
		if !replace && len(before) > 0 && len(after) > 0 {
			return nil, fmt.Errorf("duplicate clustered key %x", k)
		}
		if len(after) > 0 && stamp != nil {
			v.After = stamp(after, tx, lsn)
		}
		e := v.entry()
		return &e, nil
	}}
	if stage, _ := ctx.Value(hotStageKey{}).(*hotStage); replace && stage != nil {
		request.duringSync = func() { stage.prepare(ctx, a, v) }
	}
	err = u.submit(request)
	return v, err
}

func (a *EnhancedBTreeAdapter) RestoreClustered(ctx context.Context, v ClusteredUndo) error {
	if v.Space != a.spaceID || v.Root != a.rootPageNo {
		return fmt.Errorf("undo target changed for %s", v.Table)
	}
	epoch, err := a.enhancedManager.storageManager.SpaceEpoch(a.spaceID)
	if err != nil {
		return err
	}
	if epoch != v.Epoch {
		return fmt.Errorf("undo target epoch changed for %s", v.Table)
	}
	current, err := a.currentImage(ctx, v.Key)
	if err != nil {
		return err
	}
	if bytes.Equal(current, v.Before) || len(v.unpublishedBase) > 0 && bytes.Equal(current, v.unpublishedBase) {
		return nil
	}
	if !bytes.Equal(current, v.After) {
		return fmt.Errorf("conflicting clustered undo target %s LSN %d", v.Table, v.LSN)
	}
	if len(v.Before) == 0 {
		return a.Delete(ctx, v.Key)
	}
	if len(v.After) > 0 {
		return a.replaceImage(ctx, v.Key, v.After, v.Before)
	}
	return a.Insert(ctx, v.Key, v.Before)
}
