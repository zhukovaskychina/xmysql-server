package manager

import (
	"bytes"
	"context"
	"fmt"
)

// AppendSortedBase builds an offline clustered index from already committed
// rows. Use only with an isolated build target: it does not maintain SQL
// secondary indexes, transaction undo or the binlog. One batch is one edit.
func (a *EnhancedBTreeAdapter) AppendSortedBase(ctx context.Context, rows []IndexRecord) error {
	if len(rows) == 0 {
		return nil
	}
	raw, err := a.enhancedManager.GetIndex(a.defaultIndexID)
	if err != nil {
		return err
	}
	idx, ok := raw.(*EnhancedBTreeIndex)
	if !ok {
		return fmt.Errorf("invalid clustered index type")
	}
	idx.AddRef()
	defer idx.Release()
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	e := idx.edit(ctx)
	defer e.abort()
	p, err := e.read(idx.GetRootPageNo())
	if err != nil {
		return err
	}
	for p.Level > 0 {
		if len(p.Records) == 0 {
			return fmt.Errorf("empty internal page %d", p.PageNo)
		}
		child, err := e.read(childPage(p.Records[len(p.Records)-1]))
		if err != nil {
			return err
		}
		if child.Level+1 != p.Level {
			return fmt.Errorf("invalid child level")
		}
		p = child
	}
	var last []byte
	if n := len(p.Records); n != 0 {
		last = p.Records[n-1].Key
	}
	for i, r := range rows {
		if len(r.Key) == 0 || bytes.Compare(last, r.Key) >= 0 || r.DeleteMark || r.TxnID != 0 {
			return fmt.Errorf("invalid sorted base row %d", i)
		}
		if len(r.Key)+len(r.Value)+recordOverhead > idx.capacity() {
			return ErrRecordTooLarge
		}
		last = r.Key
	}
	for _, r := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := e.insert(IndexRecord{Key: bytes.Clone(r.Key), Value: bytes.Clone(r.Value)}); err != nil {
			return err
		}
	}
	if err := e.commit(); err != nil {
		return err
	}
	idx.metadata.RecordCount += uint64(len(rows))
	return nil
}
