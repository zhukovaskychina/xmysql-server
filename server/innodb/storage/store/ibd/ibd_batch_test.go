package ibd

import (
	"bytes"
	"github.com/stretchr/testify/require"
	"os"
	"testing"
)

func TestIBDBatchDoublewriteWrapAndRestore(t *testing.T) {
	dir := t.TempDir()
	dw, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, dw)
	f := NewIBDFile(dir, "run", 42)
	require.NoError(t, f.Create())
	defer f.Close()
	dw.next = doublewriteSlots - 1
	data := make([]byte, 0, 4*PageSize)
	for i := 0; i < 4; i++ {
		data = append(data, bytes.Repeat([]byte{byte(i + 1)}, PageSize)...)
	}
	require.Error(t, f.WritePageRun(4, data[1:]))
	require.Error(t, f.WritePageRun(^uint32(0), data))
	require.NoError(t, f.WritePageRun(63, data))
	require.EqualValues(t, 3, dw.next)
	require.NoError(t, f.Close())
	raw, err := os.OpenFile(f.filePath, os.O_RDWR, 0)
	require.NoError(t, err)
	for i := 0; i < 4; i++ {
		_, err = raw.WriteAt(make([]byte, 64), int64((63+i)*PageSize))
		require.NoError(t, err)
	}
	require.NoError(t, raw.Close())
	require.NoError(t, Restore(dir))
	require.NoError(t, f.Open())
	for i := 0; i < 4; i++ {
		page, err := f.ReadPage(uint32(63 + i))
		require.NoError(t, err)
		require.True(t, bytes.Equal(data[i*PageSize:(i+1)*PageSize], page))
	}
}
