package vectorindex

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

func TestSidecarWriteReadReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "idx.vecidx")
	s, err := CreateSidecar(path)
	require.NoError(t, err)
	pageNo, err := s.AllocatePage()
	require.NoError(t, err)
	page := bytes.Repeat([]byte{0x5A}, VectorPageSize)
	require.NoError(t, s.WritePage(pageNo, page))
	require.NoError(t, s.Sync())
	require.NoError(t, s.Close())

	reopened, err := OpenSidecar(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := reopened.ReadPage(pageNo)
	require.NoError(t, err)
	require.Equal(t, page, got)
}

func TestSidecarPublishAtomic(t *testing.T) {
	dir := t.TempDir()
	tmp := filepath.Join(dir, "idx.tmp")
	final := filepath.Join(dir, "idx.vecidx")
	s, err := CreateSidecar(tmp)
	require.NoError(t, err)
	pageNo, err := s.AllocatePage()
	require.NoError(t, err)
	require.NoError(t, s.WritePage(pageNo, EncodeMetaPage(Meta{Dim: 3, Metric: vector.L2, M: 16, M0: 32})))
	require.NoError(t, s.Sync())
	require.NoError(t, s.Close())
	require.NoFileExists(t, final)

	require.NoError(t, PublishSidecar(tmp, final))
	require.FileExists(t, final)
	require.NoFileExists(t, tmp)
}
