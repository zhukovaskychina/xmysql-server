package space

import (
	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/store/ibd"
	"testing"
)

func TestUndoBlobPageReuseAcrossRestart(t *testing.T) {
	f := ibd.NewIBDFile(t.TempDir(), "reusable", 73)
	require.NoError(t, f.Create())
	defer f.Close()
	s := NewIBDSpace(f, false)
	var no uint32
	for i := 0; i < 6; i++ {
		var err error
		no, err = s.AllocatePage()
		require.NoError(t, err)
	}
	require.GreaterOrEqual(t, no, uint32(3))
	require.NoError(t, s.PersistBlobFree(no))
	raw, marked, err := s.BlobReclaimImage(no)
	require.NoError(t, err)
	require.NotNil(t, raw)
	require.True(t, marked)
	require.NoError(t, s.FreePage(no))
	raw, marked, err = s.BlobReclaimImage(no)
	require.NoError(t, err)
	require.Nil(t, raw)
	require.False(t, marked)
	reopened := NewIBDSpace(f, false)
	require.NoError(t, reopened.RecoverAllocationsFromFileSize())
	reused, err := reopened.AllocatePage()
	require.NoError(t, err)
	require.Equal(t, no, reused)
	// Even if the old allocation hint remains, the cleared marker cannot
	// authorize handing out the same page after another restart.
	again := NewIBDSpace(f, false)
	require.NoError(t, again.RecoverAllocationsFromFileSize())
	next, err := again.AllocatePage()
	require.NoError(t, err)
	require.NotEqual(t, no, next)
}
