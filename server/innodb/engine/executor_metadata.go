package engine

import (
	"os"

	"github.com/zhukovaskychina/xmysql-server/server/conf"
)

// MetadataRepository is the metadata content boundary: it reads and writes the
// bytes of table metadata files and owns the durable atomic-write algorithm.
// The default implementation delegates to the existing package helpers so the
// rename/Sync semantics on Windows stay unchanged.
type MetadataRepository interface {
	DataDir() string
	ReadFile(path string) ([]byte, error)
	WriteFile(path string, data []byte) error
	WriteFileAtomic(path string, data []byte) error
	ReadTableMetadata(path string) (map[string]interface{}, error)
	WriteTableMetadataAtomic(path string, metadata map[string]interface{}) error
}

// MetadataFS is the metadata directory/file lifecycle boundary. It is kept
// separate from MetadataRepository so the repository interface does not grow
// into a second os package.
type MetadataFS interface {
	ReadDir(path string) ([]os.DirEntry, error)
	Stat(path string) (os.FileInfo, error)
	MkdirAll(path string, perm os.FileMode) error
	Remove(path string) error
	RemoveAll(path string) error
	Rename(oldPath, newPath string) error
	Create(path string) (*os.File, error)
}

type fileMetadataRepository struct {
	dataDir string
}

// NewFileMetadataRepository returns the default repository backed by the
// package metadata helpers and os.
func NewFileMetadataRepository(dataDir string) MetadataRepository {
	return &fileMetadataRepository{dataDir: dataDir}
}

func (r *fileMetadataRepository) DataDir() string {
	return r.dataDir
}

func (r *fileMetadataRepository) ReadFile(path string) ([]byte, error) {
	return os.ReadFile(path)
}

func (r *fileMetadataRepository) WriteFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0644)
}

func (r *fileMetadataRepository) WriteFileAtomic(path string, data []byte) error {
	return writeMetadataFileAtomic(path, data)
}

func (r *fileMetadataRepository) ReadTableMetadata(path string) (map[string]interface{}, error) {
	return readTableMetadataMap(path)
}

func (r *fileMetadataRepository) WriteTableMetadataAtomic(path string, metadata map[string]interface{}) error {
	return writeTableMetadataMapAtomic(path, metadata)
}

type osMetadataFS struct{}

// NewFileMetadataFS returns the default MetadataFS implementation backed by os.
func NewFileMetadataFS() MetadataFS {
	return osMetadataFS{}
}

func (osMetadataFS) ReadDir(path string) ([]os.DirEntry, error) {
	return os.ReadDir(path)
}

func (osMetadataFS) Stat(path string) (os.FileInfo, error) {
	return os.Stat(path)
}

func (osMetadataFS) MkdirAll(path string, perm os.FileMode) error {
	return os.MkdirAll(path, perm)
}

func (osMetadataFS) Remove(path string) error {
	return os.Remove(path)
}

func (osMetadataFS) RemoveAll(path string) error {
	return os.RemoveAll(path)
}

func (osMetadataFS) Rename(oldPath, newPath string) error {
	return os.Rename(oldPath, newPath)
}

func (osMetadataFS) Create(path string) (*os.File, error) {
	return os.Create(path)
}

var defaultMetadataFS MetadataFS = NewFileMetadataFS()

// metadataRepo returns the executor's repository, falling back to a
// file-backed default. Tests and non-constructor call paths construct
// &XMySQLExecutor{} directly, so this must never assume the field was set.
func (e *XMySQLExecutor) metadataRepo() MetadataRepository {
	if e != nil && e.metadata != nil {
		return e.metadata
	}
	var cfg *conf.Cfg
	if e != nil {
		cfg = e.conf
	}
	return NewFileMetadataRepository(executorDataDir(cfg))
}

// metadataFileSystem returns the executor's filesystem boundary, falling back
// to the shared os-backed implementation when the field was not initialized.
func (e *XMySQLExecutor) metadataFileSystem() MetadataFS {
	if e != nil && e.metadataFS != nil {
		return e.metadataFS
	}
	return defaultMetadataFS
}

// executorDataDir mirrors the historical getDataDir fallback chain.
func executorDataDir(cfg *conf.Cfg) string {
	if cfg != nil {
		if cfg.DataDir != "" {
			return cfg.DataDir
		}
		if cfg.InnodbDataDir != "" {
			return cfg.InnodbDataDir
		}
	}
	return "data"
}
