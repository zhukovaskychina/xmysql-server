package engine

import (
	"context"
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
)

// Keep the original predicate until commit so writes cannot cross it
// while the tree is being read. Record S/X locks are taken by the scan.
// Only inserts (including changed index keys) conflict with the outer gaps.
func (d *StorageIntegratedDMLExecutor) guardNextKey(ctx context.Context, txn any, meta *metadata.TableMeta, l scanLease, write bool) (scanLease, error) {
	s := l.span
	fallback := func() (scanLease, error) { return l, d.guard(ctx, txn, l.table, s, write) }
	if s.Low > s.High || s.Start > s.End {
		return fallback()
	}
	info, err := d.tableStorageManager.GetTableStorageInfo(d.schemaName, d.tableName)
	if err != nil {
		return l, err
	}
	if len(info.Partitioning) > 0 || len(info.Partitions) > 0 {
		return fallback()
	}
	pk := effectivePrimaryKeyColumns(meta)
	low, high := s.Start, s.End
	primary := s.Index == "" || s.Index == "PRIMARY"
	if s.Index == "" {
		if len(pk) != 1 || !integralKey(meta, pk[0]) {
			return fallback()
		}
		low, high = string(appendPart(nil, s.Low)), string(appendPart(nil, s.High))
	}
	if primary && len(pk)*8 != len(low) {
		return fallback()
	}
	l.span.Mode = manager.LOCK_MODE_NEXT_KEY
	var bounds manager.IndexNeighbors
	unique := primary
	if primary {
		tree, err := d.tableStorageManager.CreateBTreeManagerForTable(ctx, d.schemaName, d.tableName)
		if err != nil {
			return l, err
		}
		a, ok := tree.(*manager.EnhancedBTreeAdapter)
		if !ok {
			return fallback()
		}
		var probe []byte
		if low == high {
			if len(pk) == 1 {
				probe = strconv.AppendInt(nil, s.Low, 10)
			} else {
				probe, err = buildCompositeKey(tupleValues(pk, low), pk)
				if err != nil {
					return l, err
				}
			}
		}
		// Recheck after waiting. A concurrent delete may have opened a gap.
		if err := d.guardPrimaryProbe(ctx, txn, &l, write, a, probe); err != nil {
			return l, err
		}
		bounds, err = a.IndexNeighbors(ctx, nil, nil, probe, low, high, func(key []byte) (string, error) {
			return orderedPrimary(key, len(pk))
		})
		if err != nil {
			return l, err
		}
	} else {
		if err := d.guard(ctx, txn, l.table, l.span, write); err != nil {
			return l, err
		}
		im := d.storageManager.GetIndexManager()
		if im == nil {
			return fallback()
		}
		if err := im.EnsureSecondaryIndexesWithRebuild(info, meta); err != nil {
			return l, err
		}
		tableID := manager.SecondaryIndexTableID(d.schemaName, d.tableName)
		var selected *manager.Index
		for _, idx := range im.ListIndexes(tableID) {
			if strings.EqualFold(idx.Name, s.Index) && idx.State == manager.IndexStateActive {
				selected = idx
				break
			}
		}
		if selected == nil || len(selected.Columns)*8 != len(low) {
			return fallback()
		}
		if err := im.InitializeSecondaryIndex(selected.IndexID); err != nil {
			return l, err
		}
		unique = selected.IsUnique
		def := metadata.IndexMeta{Name: selected.Name, Columns: indexColumnNames(selected), Unique: unique}
		first, last, err := manager.SecondaryIndexFullRange(tableID, def)
		if err != nil {
			return l, err
		}
		var probe []byte
		if unique && low == high {
			probe, err = manager.EncodeSecondaryIndexKeyPrefix(tableID, def, tupleValues(def.Columns, low))
			if err != nil {
				return l, err
			}
		}
		bounds, err = im.SecondaryNeighbors(ctx, selected.IndexID, first, last, probe, low, high, orderedSecondary(def))
		if err != nil {
			return l, err
		}
	}
	if unique && bounds.Exact {
		return l, nil
	}
	gap := neighborGap(s.Index, len(low), bounds)
	return l, d.guard(ctx, txn, l.table, gap, write)
}

// For a primary equality hit, queue for the record directly. Compatible
// NEXT_KEY predicates would deadlock when both upgrade to record X.
// UPDATE can temporarily remove a key before reinserting it. Stabilize
// an apparent miss with a statement lease and probe again before choosing
// the persistent lock. Never wait for a record while retaining this lease.
func (d *StorageIntegratedDMLExecutor) guardPrimaryProbe(ctx context.Context, txn any, l *scanLease, write bool, a *manager.EnhancedBTreeAdapter, probe []byte) error {
	if probe == nil {
		return d.guard(ctx, txn, l.table, l.span, write)
	}
	hit, err := a.HasLiveKey(ctx, probe)
	if err != nil {
		return err
	}
	if !hit {
		lease := *l
		lease.tx = int64(extractTransactionIDFromStorageCtx(txn))
		lease.span.StatementID = nextScanLease.Add(1)
		if err = d.guard(ctx, txn, l.table, lease.span, write); err != nil {
			return err
		}
		hit, err = a.HasLiveKey(ctx, probe)
		if err == nil && !hit {
			err = d.guard(ctx, txn, l.table, l.span, write)
		}
		if lease.tm != nil {
			lease.release()
		}
		if err != nil || !hit {
			return err
		}
	}
	l.span.Mode = manager.LOCK_MODE_RECORD
	return d.guard(ctx, txn, l.table, l.span, write)
}

func orderedSecondary(def metadata.IndexMeta) func([]byte) (string, error) {
	return func(key []byte) (string, error) {
		_, _, _, _, values, err := manager.DecodeSecondaryIndexKey(key)
		if err != nil {
			return "", err
		}
		if len(values) != len(def.Columns) {
			return "", fmt.Errorf("invalid key width for index %s", def.Name)
		}
		var tuple []byte
		for _, v := range values {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return "", nil
			}
			tuple = appendPart(tuple, n)
		}
		return string(tuple), nil
	}
}

func tupleValues(columns []string, key string) map[string]any {
	row := make(map[string]any, len(columns))
	for i, col := range columns {
		row[col] = int64(binary.BigEndian.Uint64([]byte(key[i*8:i*8+8])) ^ (uint64(1) << 63))
	}
	return row
}

func orderedPrimary(raw []byte, parts int) (string, error) {
	var tuple []byte
	for i := 0; i < parts; i++ {
		part := raw
		if parts > 1 {
			if len(raw) < 4 || uint64(binary.BigEndian.Uint32(raw)) > uint64(len(raw)-4) {
				return "", fmt.Errorf("invalid clustered tuple")
			}
			end := 4 + int(binary.BigEndian.Uint32(raw))
			part, raw = raw[4:end], raw[end:]
		}
		v, err := strconv.ParseInt(string(part), 10, 64)
		if err != nil {
			return "", nil
		}
		tuple = appendPart(tuple, v)
	}
	return string(tuple), nil
}

// Turn the open interval between strict neighbors into an inclusive
// integer interval. Carry across columns at MinInt64/MaxInt64. A strict
// predecessor cannot be the largest tuple, nor a successor the smallest.
func neighborGap(index string, width int, n manager.IndexNeighbors) manager.KeyRange {
	lo, hi := make([]byte, width), make([]byte, width)
	for i := range hi {
		hi[i] = 0xff
	}
	if n.Before != "" {
		copy(lo, n.Before)
		for i := width - 1; i >= 0; i-- {
			lo[i]++
			if lo[i] != 0 {
				break
			}
		}
	}
	if n.After != "" {
		copy(hi, n.After)
		for i := width - 1; i >= 0; i-- {
			hi[i]--
			if hi[i] != 0xff {
				break
			}
		}
	}
	gap := manager.KeyRange{Index: index, Mode: manager.LOCK_MODE_GAP}
	if index == "" {
		gap.Low = int64(binary.BigEndian.Uint64(lo) ^ (uint64(1) << 63))
		gap.High = int64(binary.BigEndian.Uint64(hi) ^ (uint64(1) << 63))
	} else {
		gap.Start, gap.End = string(lo), string(hi)
	}
	return gap
}
