package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
)

func TestFileMetadataRepositoryWritesAtomically(t *testing.T) {
	dir := t.TempDir()
	repo := NewFileMetadataRepository(dir)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "db"), 0o755))
	path := filepath.Join(dir, "db", "t.frm")

	require.NoError(t, repo.WriteFileAtomic(path, []byte("first")))
	require.NoError(t, repo.WriteFileAtomic(path, []byte("second")))

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("second"), raw)
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Len(t, entries, 1, "atomic write must not leave temp files")
}

func TestFileMetadataRepositoryReadMissingFile(t *testing.T) {
	repo := NewFileMetadataRepository(t.TempDir())
	_, err := repo.ReadFile(filepath.Join("missing", "x"))
	require.Error(t, err)
}

func TestFileMetadataRepositoryWriteFilePreservesNonAtomicBehavior(t *testing.T) {
	dir := t.TempDir()
	repo := NewFileMetadataRepository(dir)
	path := filepath.Join(dir, "meta.json")

	require.NoError(t, repo.WriteFile(path, []byte("first")))
	require.NoError(t, repo.WriteFile(path, []byte("second")))

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("second"), raw)
	require.Error(t, repo.WriteFile(filepath.Join(dir, "absent", "meta.json"), []byte("x")))
}

func TestFileMetadataRepositoryTableMetadata(t *testing.T) {
	dir := t.TempDir()
	repo := NewFileMetadataRepository(dir)
	path := filepath.Join(dir, "users.frm")

	require.NoError(t, repo.WriteTableMetadataAtomic(path, map[string]interface{}{"table_name": "users"}))
	info, err := repo.ReadTableMetadata(path)
	require.NoError(t, err)
	require.Equal(t, "users", info["table_name"])
	require.Equal(t, dir, repo.DataDir())
}

func TestFileMetadataFSDelegatesToOS(t *testing.T) {
	dir := t.TempDir()
	fs := NewFileMetadataFS()
	nested := filepath.Join(dir, "a", "b")

	require.NoError(t, fs.MkdirAll(nested, 0o755))
	file, err := fs.Create(filepath.Join(nested, "x"))
	require.NoError(t, err)
	require.NoError(t, file.Close())

	info, err := fs.Stat(filepath.Join(nested, "x"))
	require.NoError(t, err)
	require.Equal(t, "x", info.Name())

	entries, err := fs.ReadDir(nested)
	require.NoError(t, err)
	require.Len(t, entries, 1)

	require.NoError(t, fs.Rename(filepath.Join(nested, "x"), filepath.Join(nested, "y")))
	require.NoError(t, fs.Remove(filepath.Join(nested, "y")))
	require.NoError(t, fs.RemoveAll(filepath.Join(dir, "a")))
	_, err = fs.Stat(filepath.Join(dir, "a"))
	require.Error(t, err)
}

func TestExecutorMetadataHelpersAreNilSafe(t *testing.T) {
	executor := &XMySQLExecutor{}
	require.NotNil(t, executor.metadataRepo())
	require.NotNil(t, executor.metadataFileSystem())
	require.Equal(t, "data", executor.metadataRepo().DataDir())

	dir := t.TempDir()
	configured := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: dir})
	require.Equal(t, dir, configured.metadataRepo().DataDir())

	fallback := NewXMySQLExecutor(nil, &conf.Cfg{InnodbDataDir: dir})
	require.Equal(t, dir, fallback.metadataRepo().DataDir())
}

func TestExecutorMetadataHelpersTolerateNilReceiver(t *testing.T) {
	var executor *XMySQLExecutor
	require.NotNil(t, executor.metadataRepo())
	require.NotNil(t, executor.metadataFileSystem())
	require.Equal(t, "data", executor.metadataRepo().DataDir())
}
