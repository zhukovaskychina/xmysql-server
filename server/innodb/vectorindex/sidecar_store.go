package vectorindex

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const vectorPageSize = int64(VectorPageSize)

// SidecarStore keeps a vector index in its own file, addressed by page number.
type SidecarStore struct {
	mu    sync.RWMutex
	file  *os.File
	path  string
	pages uint32
}

func CreateSidecar(path string) (*SidecarStore, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return nil, fmt.Errorf("create vector sidecar %s: %w", path, err)
	}
	return &SidecarStore{file: file, path: path}, nil
}

func OpenSidecar(path string) (*SidecarStore, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("open vector sidecar %s: %w", path, err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("stat vector sidecar %s: %w", path, err)
	}
	if info.Size()%vectorPageSize != 0 {
		_ = file.Close()
		return nil, fmt.Errorf("vector sidecar %s size %d is not a multiple of %d", path, info.Size(), VectorPageSize)
	}
	return &SidecarStore{file: file, path: path, pages: uint32(info.Size() / vectorPageSize)}, nil
}

func (s *SidecarStore) ReadPage(pageNo uint32) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.file == nil {
		return nil, fmt.Errorf("vector sidecar is closed")
	}
	if pageNo >= s.pages {
		return nil, fmt.Errorf("vector sidecar page %d out of range (pages=%d)", pageNo, s.pages)
	}
	page := make([]byte, VectorPageSize)
	if _, err := s.file.ReadAt(page, int64(pageNo)*vectorPageSize); err != nil {
		if err == io.EOF {
			return nil, fmt.Errorf("vector sidecar page %d is truncated", pageNo)
		}
		return nil, fmt.Errorf("read vector sidecar page %d: %w", pageNo, err)
	}
	return page, nil
}

func (s *SidecarStore) WritePage(pageNo uint32, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file == nil {
		return fmt.Errorf("vector sidecar is closed")
	}
	if len(data) != VectorPageSize {
		return fmt.Errorf("vector sidecar page must be %d bytes, got %d", VectorPageSize, len(data))
	}
	if pageNo >= s.pages {
		return fmt.Errorf("vector sidecar page %d was not allocated", pageNo)
	}
	if _, err := s.file.WriteAt(data, int64(pageNo)*vectorPageSize); err != nil {
		return fmt.Errorf("write vector sidecar page %d: %w", pageNo, err)
	}
	return nil
}

func (s *SidecarStore) AllocatePage() (uint32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file == nil {
		return 0, fmt.Errorf("vector sidecar is closed")
	}
	pageNo := s.pages
	s.pages++
	return pageNo, nil
}

func (s *SidecarStore) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file == nil {
		return fmt.Errorf("vector sidecar is closed")
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("sync vector sidecar %s: %w", s.path, err)
	}
	return nil
}

func (s *SidecarStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	if err != nil {
		return fmt.Errorf("close vector sidecar %s: %w", s.path, err)
	}
	return nil
}

// PublishSidecar fsyncs the built file and renames it into place. It refuses
// to replace an existing published index.
func PublishSidecar(tmpPath, finalPath string) error {
	tmp, err := os.OpenFile(tmpPath, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open temporary vector sidecar %s: %w", tmpPath, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temporary vector sidecar %s: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary vector sidecar %s: %w", tmpPath, err)
	}

	if _, err := os.Stat(finalPath); err == nil {
		return fmt.Errorf("vector sidecar %s already exists", finalPath)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat vector sidecar %s: %w", finalPath, err)
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return fmt.Errorf("publish vector sidecar %s: %w", finalPath, err)
	}
	if dir, err := os.Open(filepath.Dir(finalPath)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}
