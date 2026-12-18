package manager

import (
	"bytes"
	"github.com/stretchr/testify/require"
	"os"
	"testing"
	"time"
)

func TestUndoDiscardUnpublishedPages(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	require.NoError(t, u.Append(&UndoLogEntry{TrxID: 2, Data: []byte("live")}))
	path := u.pages.file.Name()
	require.NoError(t, u.Close())
	require.NoError(t, os.Truncate(path, undoPageSize*12))
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	defer u.Close()
	st, err := os.Stat(path)
	require.NoError(t, err)
	require.EqualValues(t, undoPageSize, st.Size())
	require.Equal(t, "live", string(u.GetLogs(2)[0].Data))
}
func TestUndoPurgeParallelTables(t *testing.T) {
	u, err := NewUndoLogManager(t.TempDir())
	require.NoError(t, err)
	defer u.Close()
	for i, name := range []string{"db.a", "db.b"} {
		id := int64(i + 1)
		v := ClusteredUndo{Table: name, Space: uint32(id), Root: 3, Tx: id, Key: []byte("k"), Before: bytes.Repeat([]byte{1}, 39000)}.entry()
		require.NoError(t, u.Append(&v))
		u.markCommitted(id)
	}
	start := make(chan string, 2)
	resume := make(chan struct{})
	defer close(resume)
	u.SetReclaimer(func(v ClusteredUndo) (RetiredRecord, error) {
		start <- v.Table
		<-resume
		return RetiredRecord{Removed: true}, nil
	}, nil)
	u.SetPurgeThreshold(0)
	done := make(chan error, 1)
	go func() { done <- u.Purge() }()
	for i := 0; i < 2; i++ {
		select {
		case <-start:
		case <-time.After(2 * time.Second):
			t.Fatal("independent tables serialized")
		}
	}
	resume <- struct{}{}
	resume <- struct{}{}
	require.NoError(t, <-done)
	require.EqualValues(t, 2, u.GetStats().PurgedRows)
}
