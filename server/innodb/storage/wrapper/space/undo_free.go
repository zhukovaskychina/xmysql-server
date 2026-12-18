package space

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"io"
	"os"
)

// A hint can be stale or lost. Only an exact, full-page free marker in the
// tablespace authorizes reuse. The marker is erased and synced before the
// page can be referenced by another MTR.
func (s *IBDSpace) blobFreeMarker(no uint32) []byte {
	b := make([]byte, common.PageSize)
	copy(b, "XMYSQL-BLOB-FREE-1")
	binary.LittleEndian.PutUint32(b[24:], s.id)
	binary.LittleEndian.PutUint32(b[28:], no)
	copy(b[len(b)-32:], b[:32])
	return b
}
func (s *IBDSpace) PersistBlobFree(no uint32) error {
	s.Lock()
	defer s.Unlock()
	if !s.active || !s.pageAllocs[no] || no < 3 {
		return fmt.Errorf("invalid blob free page %d", no)
	}
	return s.persistBlobFreeLocked(no)
}

// BlobReclaimImage lets wrappers distinguish an already freed page (nil)
// from one marked on disk but still awaiting eviction from the buffer pool.
func (s *IBDSpace) BlobReclaimImage(no uint32) ([]byte, bool, error) {
	s.RLock()
	defer s.RUnlock()
	if !s.active || no < 3 {
		return nil, false, fmt.Errorf("invalid blob free page %d", no)
	}
	if !s.pageAllocs[no] {
		return nil, false, nil
	}
	raw, err := s.ibdFile.ReadPage(no)
	if err != nil {
		return nil, false, err
	}
	return raw, bytes.Equal(raw, s.blobFreeMarker(no)), nil
}

// MarkBlobIfUnchanged compares the allocation identity and marks it under
// the same lock. A stale retirement can never overwrite a later allocation.
func (s *IBDSpace) MarkBlobIfUnchanged(no uint32, expected [32]byte) (bool, error) {
	s.Lock()
	defer s.Unlock()
	if !s.active || no < 3 {
		return false, fmt.Errorf("invalid blob free page %d", no)
	}
	if !s.pageAllocs[no] {
		return false, nil
	}
	raw, err := s.ibdFile.ReadPage(no)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(raw, s.blobFreeMarker(no)) && sha256.Sum256(raw) != expected {
		return false, nil
	}
	if err = s.persistBlobFreeLocked(no); err != nil {
		return false, err
	}
	return true, nil
}
func (s *IBDSpace) persistBlobFreeLocked(no uint32) error {
	f, err := os.OpenFile(s.ibdFile.GetFilePath()+".freehint", os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.WriteAt([]byte{1}, int64(no)); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = s.ibdFile.WritePage(no, s.blobFreeMarker(no)); err != nil {
		return err
	}
	if err = s.ibdFile.Sync(); err != nil {
		return err
	}
	if s.blobFree == nil {
		s.blobFree = make(map[uint32]bool)
	}
	s.blobFree[no] = true
	return nil
}
func (s *IBDSpace) reuseBlobLocked(no uint32) error {
	if !s.blobFree[no] {
		return nil
	}
	if err := s.ibdFile.WritePage(no, make([]byte, common.PageSize)); err != nil {
		return err
	}
	if err := s.ibdFile.Sync(); err != nil {
		return err
	}
	delete(s.blobFree, no)
	return nil
}
func (s *IBDSpace) recoverBlobFreesLocked(limit uint32) error {
	s.blobFree = make(map[uint32]bool)
	f, err := os.Open(s.ibdFile.GetFilePath() + ".freehint")
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	var hints [8192]byte
	for base := uint32(0); base < limit; {
		n, err := f.Read(hints[:min(uint32(len(hints)), limit-base)])
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		for i, v := range hints[:n] {
			no := base + uint32(i)
			if v != 1 || no < 3 {
				continue
			}
			b, err := s.ibdFile.ReadPage(no)
			if err != nil {
				return err
			}
			if !bytes.Equal(b, s.blobFreeMarker(no)) {
				continue
			}
			s.blobFree[no] = true
			s.recoveredFree = append(s.recoveredFree, no)
			delete(s.pageAllocs, no)
			s.pageCount--
		}
		base += uint32(n)
	}
	return nil
}
