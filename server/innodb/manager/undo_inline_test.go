package manager

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestUndoPagesSmallUpdateJournalAndCompaction(t *testing.T) {
	dir := t.TempDir()
	open := func() *UndoLogManager {
		u, err := NewUndoLogManager(dir)
		require.NoError(t, err)
		return u
	}
	u := open()
	row := ClusteredUndo{Table: "app.t", Space: 1, Root: 3, Key: []byte("k"), Before: []byte("before"), After: []byte("after"), Tx: 7}
	small := row.entry()
	require.NoError(t, u.Append(&small))
	require.Zero(t, u.GetStats().Pages)
	check := func() {
		require.Nil(t, u.logs[7][0].Data)
		require.Equal(t, small.Data, u.GetLogs(7)[0].Data)
	}
	check()
	row.Key, row.Tx, row.After = []byte("other"), 8, bytes.Repeat([]byte{1}, 16000)
	large := row.entry()
	require.NoError(t, u.Append(&large))
	require.Positive(t, u.GetStats().Pages)
	require.NoError(t, u.Close())
	path := filepath.Join(dir, "undo.log")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	require.NoError(t, err)
	_, err = f.Write(undoFrame(undoImage, small)[:undoHeader+1])
	require.NoError(t, err)
	require.NoError(t, f.Close())
	u = open()
	check()
	require.Equal(t, large.Data, u.GetLogs(8)[0].Data)
	u.markCommitted(8)
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	check()
	require.Positive(t, u.logs[7][0].slot.offset)
	require.Empty(t, u.GetLogs(8))
	require.NoError(t, u.Close())
	u = open()
	check()
	require.NoError(t, u.Close())
}

func TestUndoPagesMixedGroupAndChecksum(t *testing.T) {
	u, err := NewUndoLogManager(t.TempDir())
	require.NoError(t, err)
	defer u.Close()
	var requests []*undoRequest
	for i, length := range []int{10, 3000, 10} {
		row := ClusteredUndo{Table: "t", Key: []byte{byte(i)}, Tx: int64(i + 1), Before: []byte("b"), After: bytes.Repeat([]byte("a"), length)}
		e := row.entry()
		requests = append(requests, &undoRequest{entry: &e, done: make(chan error, 1)})
	}
	u.writeGroup(requests)
	for _, r := range requests {
		require.NoError(t, <-r.done)
		require.Equal(t, r.entry.Data, u.GetLogs(r.entry.TrxID)[0].Data)
	}
	entry := u.logs[3][0]
	require.Negative(t, entry.slot.offset)
	_, err = u.undoFile.WriteAt([]byte{0xff}, -entry.slot.offset)
	require.NoError(t, err)
	_, err = u.materialize(entry)
	require.Error(t, err)
}

func TestUndoPagesInlineDuringCompaction(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	first := ClusteredUndo{Table: "app.t", Key: []byte("a"), Tx: 7, Before: []byte("old"), After: []byte("new")}.entry()
	late := ClusteredUndo{Table: "app.t", Key: []byte("b"), Tx: 8, Before: []byte("other"), After: []byte("updated")}.entry()
	require.NoError(t, u.Append(&first))
	u.markCommitted(7)
	u.SetReclaimer(func(v ClusteredUndo) (RetiredRecord, error) {
		// This record was absent when the worker enumerated live slots.
		return RetiredRecord{}, u.Append(&late)
	}, nil)
	u.mu.Lock()
	u.purgeThreshold = 0
	u.mu.Unlock()
	require.NoError(t, u.Purge())
	require.NoError(t, u.Close())
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	defer u.Close()
	require.Empty(t, u.GetLogs(7))
	logs := u.GetLogs(8)
	require.Len(t, logs, 1)
	require.Equal(t, late.Data, logs[0].Data)
}

func TestUndoAdaptiveCoalesceGeneration(t *testing.T) {
	u, err := NewUndoLogManager(t.TempDir())
	require.NoError(t, err)
	defer u.Close()
	u.mu.Lock()
	defer u.mu.Unlock()
	u.totalLogs = 20000
	u.lastCompaction = time.Now()
	require.Positive(t, u.backgroundPurgeDelayLocked(time.Now()))
	require.Zero(t, u.backgroundPurgeDelayLocked(time.Now().Add(time.Minute)))
	u.purgeThreshold = 0
	require.Zero(t, u.backgroundPurgeDelayLocked(time.Now()))
	u.purgeThreshold, u.totalLogs = 5*time.Minute, 1
	require.Zero(t, u.backgroundPurgeDelayLocked(time.Now()))
}
