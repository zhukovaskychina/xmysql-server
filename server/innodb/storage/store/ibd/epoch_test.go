package ibd

import (
	"bytes"
	"github.com/stretchr/testify/require"
	"os"
	"testing"
)

func TestDoublewriteIgnoresRecreatedTablespace(t *testing.T) {
	dir := t.TempDir()
	dw, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, dw)
	f := NewIBDFile(dir, "test", 7)
	require.NoError(t, f.Create())
	require.NoError(t, f.WritePage(3, bytes.Repeat([]byte{9}, PageSize)))
	require.NoError(t, f.Close())
	// Simulate a stale ring surviving replacement of the file.
	require.NoError(t, os.Remove(f.GetFilePath()))
	require.NoError(t, f.Create())
	defer f.Close()
	require.NoError(t, Restore(dir))
	size, err := f.Size()
	require.NoError(t, err)
	require.EqualValues(t, 2*PageSize, size)
}
