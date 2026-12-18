package ibd

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDoublewriteScatterRecovery(t *testing.T) {
	dir := t.TempDir()
	d, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, d)
	f := NewIBDFile(dir, "scatter", 7)
	require.NoError(t, f.Create())
	defer f.Close()
	pages := []uint32{6, 2, 4}
	data := make([]byte, 0, 3*PageSize)
	for _, no := range pages {
		data = append(data, bytes.Repeat([]byte{byte(no)}, PageSize)...)
	}
	require.Error(t, f.WritePageBatch([]uint32{6, 2, 6}, data))
	require.Error(t, f.WritePageBatch(pages, data[1:]))
	require.NoError(t, f.WritePageBatch(pages, data))
	for i, no := range pages {
		got, err := f.ReadPage(no)
		require.NoError(t, err)
		require.Equal(t, data[i*PageSize:(i+1)*PageSize], got)
	}
	require.NoError(t, f.Close())
	path := filepath.Join(dir, "scatter.ibd")
	out, err := os.OpenFile(path, os.O_WRONLY, 0)
	require.NoError(t, err)
	for _, no := range pages {
		_, err = out.WriteAt(make([]byte, PageSize), int64(no)*PageSize)
		require.NoError(t, err)
	}
	require.NoError(t, out.Close())
	require.NoError(t, Restore(dir))
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	for i, no := range pages {
		require.Equal(t, data[i*PageSize:(i+1)*PageSize], got[int(no)*PageSize:int(no+1)*PageSize])
	}
}
