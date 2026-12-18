package manager

import (
	"bytes"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUndoFailedGroupDoesNotPublish(t *testing.T) {
	u, err := NewUndoLogManager(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, u.undoFile.Close())
	err = u.Append(&UndoLogEntry{TrxID: 1, Data: []byte("unpublished")})
	require.Error(t, err)
	require.Zero(t, u.GetStats().TotalLogs)
	require.Empty(t, u.GetActiveTxns())
	require.Error(t, u.Append(&UndoLogEntry{TrxID: 2, Data: []byte("blocked")}))
	require.Error(t, u.Close())
}

func TestUndoPagesGroupRestart(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	const n = 48
	var wg sync.WaitGroup
	errs := make(chan error, n)
	appendEntry := func(id int64) {
		defer wg.Done()
		errs <- u.Append(&UndoLogEntry{TrxID: id, Type: LOG_TYPE_UPDATE, Data: bytes.Repeat([]byte{byte(id)}, 38000)})
	}
	// Hold the first batch at the write barrier until the remaining requests
	// are queued. Simultaneous goroutine starts alone can serialize on tmpfs.
	func() {
		u.mu.Lock()
		defer u.mu.Unlock()
		queueAt := func(size int) bool {
			u.group.mu.Lock()
			defer u.group.mu.Unlock()
			return u.group.running && len(u.group.queue) == size
		}
		wg.Add(1)
		go appendEntry(1)
		require.Eventually(t, func() bool { return queueAt(0) }, 5*time.Second, time.Millisecond)
		for i := 2; i <= n; i++ {
			wg.Add(1)
			go appendEntry(int64(i))
		}
		require.Eventually(t, func() bool { return queueAt(n - 1) }, 5*time.Second, time.Millisecond)
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, uint64(2), u.GetStats().WriteGroups)
	resident := 0
	for _, entries := range u.logs {
		for _, entry := range entries {
			resident += cap(entry.Data)
		}
	}
	require.Zero(t, resident)
	t.Logf("records=%d payload_bytes=%d resident_payload_bytes=%d groups=%d", n, n*38000, resident, u.GetStats().WriteGroups)
	require.NotEmpty(t, u.pages.tails[1])
	path := u.pages.file.Name()
	require.NoError(t, u.Close())
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	for id := int64(1); id <= n; id++ {
		require.Equal(t, bytes.Repeat([]byte{byte(id)}, 38000), u.GetLogs(id)[0].Data)
	}
	u.markCommitted(1)
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	require.NoFileExists(t, path)
	path = u.pages.file.Name()
	require.NoError(t, u.Close())
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	require.Empty(t, u.GetLogs(1))
	require.Len(t, u.GetLogs(2)[0].Data, 38000)
	require.NoError(t, u.Close())
	f, err := os.OpenFile(path, os.O_RDWR, 0600)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{0x99}, 100)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	_, err = NewUndoLogManager(dir)
	require.Error(t, err)
}
