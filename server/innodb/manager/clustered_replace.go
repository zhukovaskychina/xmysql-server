package manager

import (
	"bytes"
	"context"
	"fmt"
)

func checkReplace(p *BTreePage, i int, key, expected []byte) error {
	if i >= len(p.Records) || !bytes.Equal(p.Records[i].Key, key) || p.Records[i].DeleteMark {
		return errMissingClusteredKey
	}
	if !bytes.Equal(p.Records[i].Value, expected) {
		return fmt.Errorf("clustered record changed during replacement")
	}
	return nil
}
func (a *EnhancedBTreeAdapter) replaceImage(ctx context.Context, key, before, after []byte) error {
	raw, err := a.enhancedManager.GetIndex(a.defaultIndexID)
	if err != nil {
		return err
	}
	idx, ok := raw.(*EnhancedBTreeIndex)
	if !ok || len(before) == 0 || len(after) == 0 {
		return fmt.Errorf("invalid clustered replacement")
	}
	idx.AddRef()
	defer idx.Release()
	if len(key)+len(after)+recordOverhead > idx.capacity() {
		return ErrRecordTooLarge
	}
	rec := IndexRecord{Key: key, Value: bytes.Clone(after)}
	done, err := idx.editLeaf(ctx, key, &rec, before)
	if err != nil {
		return err
	}
	if !done {
		if ctx.Value(unifiedKey{}) != nil {
			return errSeparatePoint
		}
		if err := idx.replaceAndSplit(ctx, rec, before); err != nil {
			return err
		}
	}
	if b := a.online.Load(); b != nil {
		b.changed(key)
	}
	return nil
}
func (idx *EnhancedBTreeIndex) replaceAndSplit(ctx context.Context, rec IndexRecord, expected []byte) error {
	idx.treeMu.Lock()
	defer idx.treeMu.Unlock()
	leaf, path, i, err := idx.lowerBound(ctx, rec.Key)
	if err != nil {
		return err
	}
	if err = checkReplace(leaf, i, rec.Key, expected); err != nil {
		return err
	}
	edit := idx.edit(ctx)
	defer edit.abort()
	p := edit.copy(leaf)
	p.Records[i].Value = rec.Value
	if err = edit.splitUp(p, path); err != nil {
		return err
	}
	return edit.commit()
}
