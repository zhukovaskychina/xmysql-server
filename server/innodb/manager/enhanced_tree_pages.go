package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/buffer_pool"
)

// XBP2 keeps the original file header, level at 58, and XBTREC1 record block.
// The spare bytes before infimum hold the version, checksum and recovery links.
const (
	treeMarker      = 68
	treeCRC         = 72
	scratchHead     = 76
	pendingImages   = 80
	scratchNext     = 84
	scratchTarget   = 88
	freeFlag        = 92
	activePageCount = 144 // root only, excludes free and shadow pages
	recordOverhead  = 9
)

var treeChecksum = crc32.MakeTable(crc32.Castagnoli)

func pageField(b []byte, pos int) uint32   { return binary.LittleEndian.Uint32(b[pos:]) }
func putField(b []byte, pos int, n uint32) { binary.LittleEndian.PutUint32(b[pos:], n) }
func pageSum(b []byte) uint32 {
	return crc32.Update(crc32.Checksum(b[:treeCRC], treeChecksum), treeChecksum, b[treeCRC+4:])
}
func treeFormat(b []byte) bool { return len(b) >= 94 && string(b[treeMarker:treeCRC]) == "XBP2" }
func verifyImage(b []byte, no uint32) error {
	if len(b) != PAGE_SIZE || !treeFormat(b) || pageField(b, 4) != no || pageField(b, treeCRC) != pageSum(b) {
		return fmt.Errorf("invalid B+Tree page %d (format, identity or checksum)", no)
	}
	return nil
}

func recordSize(r IndexRecord) int { return recordOverhead + len(r.Key) + len(r.Value) }
func usedBytes(rs []IndexRecord) int {
	n := 0
	for _, r := range rs {
		n += recordSize(r)
	}
	return n
}

func (idx *EnhancedBTreeIndex) capacity() int {
	return idx.indexRecordBlockCapacity() - len(enhancedBTreeRecordBlockMagic) - 2
}
func normalizePage(p *BTreePage) {
	p.PageType = BTreePageTypeLeaf
	if p.Level != 0 {
		p.PageType = BTreePageTypeInternal
	}
	p.RecordCount = uint16(len(p.Records))
	p.IsLoaded = true
	p.IsDirty = false
	for i := range p.Records {
		p.Records[i].PageNo = p.PageNo
		p.Records[i].SlotNo = uint16(i)
	}
}

func (idx *EnhancedBTreeIndex) pageImage(p *BTreePage, freeHead uint32, active uint64) ([]byte, error) {
	if usedBytes(p.Records) > idx.capacity() {
		return nil, ErrRecordTooLarge
	}
	normalizePage(p)
	b := idx.initializeEmptyPageForPage(p.PageNo)
	putField(b, 8, p.PrevPage)
	putField(b, 12, p.NextPage)
	binary.LittleEndian.PutUint16(b[40:], p.RecordCount)
	binary.LittleEndian.PutUint16(b[58:], uint16(p.Level))
	copy(b[treeMarker:], "XBP2")
	if p.PageNo == idx.GetRootPageNo() {
		binary.LittleEndian.PutUint64(b[activePageCount:], active)
		if idx.shadow != 0 {
			putField(b, scratchHead, idx.shadow)
		}
		if freeHead != 0 {
			off := enhancedBTreeFreeListOffset
			off += copy(b[off:], enhancedBTreeFreeListMagic)
			binary.BigEndian.PutUint16(b[off:], 1)
			binary.BigEndian.PutUint32(b[off+2:], freeHead)
		}
	} else if len(p.Records) == 0 {
		b[freeFlag] = 1
	}
	out := b[enhancedBTreeRecordBlockOffset:enhancedBTreeRecordBlockOffset]
	out = append(out, enhancedBTreeRecordBlockMagic...)
	out = binary.BigEndian.AppendUint16(out, p.RecordCount)
	for _, r := range p.Records {
		if r.DeleteMark {
			out = append(out, 1)
		} else {
			out = append(out, 0)
		}
		out = binary.BigEndian.AppendUint32(out, uint32(len(r.Key)))
		out = binary.BigEndian.AppendUint32(out, uint32(len(r.Value)))
		out = append(out, r.Key...)
		out = append(out, r.Value...)
	}
	putField(b, treeCRC, pageSum(b))
	return b, nil
}

func decodeNode(data []byte, no uint32) (*BTreePage, error) {
	if err := verifyImage(data, no); err != nil {
		return nil, err
	}
	if pageField(data, scratchTarget) != 0 || pageField(data, pendingImages) != 0 || data[freeFlag] != 0 {
		return nil, fmt.Errorf("page %d is not an active B+Tree node", no)
	}
	level := binary.LittleEndian.Uint16(data[58:])
	if level > 64 {
		return nil, fmt.Errorf("invalid tree height %d", level)
	}
	rs, err := parsePersistentIndexRecords(data, no)
	if err != nil {
		return nil, err
	}
	if int(binary.LittleEndian.Uint16(data[40:])) != len(rs) || level > 0 && len(rs) < 2 {
		return nil, fmt.Errorf("invalid record count on page %d", no)
	}
	for i, r := range rs {
		if r.DeleteMark && (level != 0 || len(r.Value) != 8) {
			return nil, fmt.Errorf("unexpected tombstone on page %d", no)
		}
		if level > 0 {
			if len(r.Value) != 4 || childPage(r) == 0 || childPage(r) == no {
				return nil, fmt.Errorf("invalid child on page %d", no)
			}
			if i == len(rs)-1 {
				if len(r.Key) != 0 {
					return nil, fmt.Errorf("missing high fence on page %d", no)
				}
				continue
			}
		}
		if i > 0 && bytes.Compare(rs[i-1].Key, r.Key) > 0 {
			return nil, fmt.Errorf("unordered page %d", no)
		}
	}
	p := &BTreePage{PageNo: no, Level: uint8(level), Records: rs, PrevPage: pageField(data, 8), NextPage: pageField(data, 12)}
	normalizePage(p)
	return p, nil
}

// Write through the configured provider (including compression/encryption).
// Replace the cache entry only after successful I/O.
func (idx *EnhancedBTreeIndex) writeImage(no uint32, b []byte) error {
	bpm := idx.storageManager.GetBufferPoolManager()
	space := idx.metadata.SpaceID
	if err := bpm.storage.WritePage(space, no, b); err != nil {
		return fmt.Errorf("write index page %d: %w", no, err)
	}
	return idx.cacheImage(no, b)
}

func (idx *EnhancedBTreeIndex) cacheImage(no uint32, b []byte) error {
	bpm := idx.storageManager.GetBufferPoolManager()
	space := idx.metadata.SpaceID
	// A prefetch started before publication cannot replace this committed image.
	lock := bpm.loadLock(space, no)
	lock.Lock()
	defer lock.Unlock()
	bpm.prefetched.Delete(makePageID(space, no))
	p := buffer_pool.NewBufferPageWithContent(space, no, b)
	if treeFormat(b) {
		p.SetLSN(imageLSN(b))
	}
	if err := bpm.lruCache.Set(space, no, buffer_pool.NewBufferBlock(p)); err != nil {
		bpm.lruCache.Remove(space, no)
		if err == buffer_pool.ErrAllFramesPinned {
			return nil
		} // already written through
		return fmt.Errorf("cache index page %d: %w", no, err)
	}
	return nil
}

func (idx *EnhancedBTreeIndex) readImage(no uint32) ([]byte, error) {
	return idx.storageManager.GetBufferPoolManager().readTreeImage(idx.metadata.SpaceID, no)
}

func (idx *EnhancedBTreeIndex) syncPages() error {
	if r := idx.storageManager.pageRedo; r != nil && !r.closed.Load() {
		return r.syncTreeSpace(idx.metadata.SpaceID)
	}
	return idx.storageManager.GetBufferPoolManager().storage.Sync(idx.metadata.SpaceID)
}

// The pool is a stable singly linked list, extended only at the head. A
// crash during preparation cannot change links reachable from the old root.
func (idx *EnhancedBTreeIndex) shadowPages(ctx context.Context, n int) ([]uint32, error) {
	var pages []uint32
	seen := map[uint32]bool{}
	for no := idx.shadow; no != 0; {
		if seen[no] {
			return nil, fmt.Errorf("shadow cycle at page %d", no)
		}
		seen[no] = true
		b, err := idx.readImage(no)
		if err != nil {
			return nil, err
		}
		if err := verifyImage(b, no); err != nil {
			return nil, err
		}
		if pageField(b, scratchTarget) == 0 {
			return nil, fmt.Errorf("invalid shadow page %d", no)
		}
		pages = append(pages, no)
		no = pageField(b, scratchNext)
		if n > 0 && len(pages) >= n {
			if no != 0 {
				pages = append(pages, no)
			}
			return pages, nil
		}
	}
	return pages, nil
}

// A structural operation stages complete non-root after-images, then publishes
// their count in the fixed root. Replaying them is idempotent even after a
// second interruption. Ordinary single-leaf writes bypass this protocol.
func (e *treeEdit) publish(images map[uint32][]byte) error {
	idx, ctx := e.idx, e.ctx
	if r := idx.storageManager.pageRedo; r != nil {
		err := idx.publishLogged(images)
		if err != nil && r.pages.status() != nil {
			// An ambiguous fsync or post-commit error may have durable references.
			e.allocated = nil
			idx.invalidate()
		}
		return err
	}
	rootNo := idx.GetRootPageNo()
	if len(images) == 1 {
		for no, b := range images {
			return idx.writeImage(no, b)
		}
	}
	root := images[rootNo]
	if root == nil {
		return fmt.Errorf("structural write without root")
	}
	delete(images, rootNo)
	pool, err := idx.shadowPages(ctx, len(images))
	if err != nil {
		return err
	}
	if need := len(images) - len(pool); need > 0 {
		extra := make([]uint32, need)
		for i := range extra {
			if err := ctx.Err(); err != nil {
				return err
			}
			no, err := idx.AllocatePage(ctx)
			if err != nil {
				return err
			}
			e.allocated = append(e.allocated, no)
			extra[i] = no
		}
		pool = append(extra, pool...)
	}
	i := 0
	for target, b := range images {
		if err := ctx.Err(); err != nil {
			return err
		}
		no := pool[i]
		i++
		putField(b, 4, no)
		putField(b, scratchTarget, target)
		if i < len(pool) {
			putField(b, scratchNext, pool[i])
		}
		putField(b, treeCRC, pageSum(b))
		if err := idx.writeImage(no, b); err != nil {
			return err
		}
	}
	if err := idx.syncPages(); err != nil {
		return err
	}
	putField(root, scratchHead, pool[0])
	putField(root, pendingImages, uint32(i))
	putField(root, treeCRC, pageSum(root))
	// Once the root write starts the new pages may be reachable on disk.
	// Do not free them on an ambiguous write error. Require recovery instead.
	e.allocated = nil
	if err := idx.writeImage(rootNo, root); err != nil {
		idx.invalidate()
		return err
	}
	if err := idx.syncPages(); err != nil {
		idx.invalidate()
		return err
	}
	if err := idx.finishPending(root); err != nil {
		idx.invalidate()
		return err
	}
	idx.shadow = pool[0]
	return nil
}

func (idx *EnhancedBTreeIndex) finishPending(root []byte) error {
	count := pageField(root, pendingImages)
	no := pageField(root, scratchHead)
	seen := map[uint32]bool{idx.GetRootPageNo(): true}
	for ; count > 0; count-- {
		if no == 0 || seen[no] {
			return fmt.Errorf("invalid pending page chain at %d", no)
		}
		seen[no] = true
		raw, err := idx.readImage(no)
		if err != nil {
			return err
		}
		if err := verifyImage(raw, no); err != nil {
			return err
		}
		b := bytes.Clone(raw)
		target := pageField(b, scratchTarget)
		if target == 0 || seen[target] {
			return fmt.Errorf("invalid shadow target %d", target)
		}
		seen[target] = true
		no = pageField(b, scratchNext)
		putField(b, 4, target)
		putField(b, scratchTarget, 0)
		putField(b, scratchNext, 0)
		putField(b, treeCRC, pageSum(b))
		if err := idx.writeImage(target, b); err != nil {
			return err
		}
	}
	if err := idx.syncPages(); err != nil {
		return err
	}
	final := bytes.Clone(root)
	putField(final, pendingImages, 0)
	putField(final, treeCRC, pageSum(final))
	if err := idx.writeImage(idx.GetRootPageNo(), final); err != nil {
		return err
	}
	return idx.syncPages()
}
