package space

import (
	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/store/ibd"
	"testing"
	"time"
)

func TestIBDSpaceFlushDuringSharedAllocationAccess(t *testing.T) {
	f := ibd.NewIBDFile(t.TempDir(), "parallel", 17)
	require.NoError(t, f.Create())
	defer f.Close()
	s := NewIBDSpace(f, false)
	no, err := s.AllocatePage()
	require.NoError(t, err)
	s.RLock()
	done := make(chan error, 1)
	go func() { done <- s.FlushToDisk(no, make([]byte, ibd.PageSize)) }()
	select {
	case err := <-done:
		s.RUnlock()
		require.NoError(t, err)
	case <-time.After(time.Second):
		s.RUnlock()
		<-done
		t.Fatal("flush required exclusive access to the allocation map")
	}
}
