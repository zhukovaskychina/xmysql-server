package manager

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/common"
)

func TestDurableUndoCompensationRestart(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	for _, k := range []string{"one", "two", "three"} {
		e := ClusteredUndo{Table: "app.t", Space: 20, Root: 3, Tx: 42, Key: []byte(k), After: []byte(k)}.entry()
		require.NoError(t, u.Append(&e))
	}
	var applied []string
	u.SetClusteredRollback(func(v ClusteredUndo) error {
		if string(v.Key) == "two" {
			return os.ErrPermission
		}
		applied = append(applied, string(v.Key))
		return nil
	})
	require.ErrorIs(t, u.Rollback(42), os.ErrPermission)
	require.NoError(t, u.Close())
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	defer u.Close()
	u.SetClusteredRollback(func(v ClusteredUndo) error { applied = append(applied, string(v.Key)); return nil })
	require.NoError(t, u.Rollback(42))
	require.Equal(t, []string{"three", "two", "one"}, applied)
	require.Empty(t, u.GetActiveTxns())
}

func TestDurableUndoLegacyMigration(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "undo.log")
	raw := make([]byte, 27)
	binary.BigEndian.PutUint64(raw, 32)
	binary.BigEndian.PutUint64(raw[8:], 14)
	binary.BigEndian.PutUint64(raw[16:], 27)
	raw[24] = LOG_TYPE_DELETE
	binary.BigEndian.PutUint16(raw[25:], 3)
	require.NoError(t, os.WriteFile(path, append(raw, []byte("old")...), 0600))
	for i := 0; i < 2; i++ {
		u, err := NewUndoLogManager(dir)
		require.NoError(t, err)
		logs := u.GetLogs(14)
		require.Len(t, logs, 1)
		require.Equal(t, uint64(32), logs[0].LSN)
		require.Equal(t, uint64(27), logs[0].TableID)
		require.Zero(t, logs[0].RecordID)
		require.Equal(t, "old", string(logs[0].Data))
		require.NoError(t, u.Close())
	}
	onDisk, err := os.ReadFile(path)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(onDisk, []byte(undoMagic)))
}

func TestDurableUndoRestartAndTail(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	data := bytes.Repeat([]byte{7}, 70000)
	entry := UndoLogEntry{TrxID: 91, TableID: 17, RecordID: 19, Type: LOG_TYPE_DELETE, Data: data}
	require.NoError(t, u.Append(&entry))
	require.Positive(t, entry.LSN)
	data[0] = 1
	require.Equal(t, byte(7), u.GetLogs(91)[0].Data[0])
	require.NoError(t, u.Close())
	name := filepath.Join(dir, "undo.log")
	raw, err := os.ReadFile(name)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(name, append(raw, 1, 2, 3), 0600))
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	require.NoError(t, u.Recover())
	require.Len(t, u.GetLogs(91), 1)
	got := u.GetLogs(91)[0]
	require.Equal(t, entry.RecordID, got.RecordID)
	require.Equal(t, entry.Timestamp.UnixNano(), got.Timestamp.UnixNano())
	require.Len(t, got.Data, 70000)
	require.NoError(t, u.Close())
	raw[len(raw)-6] ^= 1
	require.NoError(t, os.WriteFile(name, raw, 0600))
	_, err = NewUndoLogManager(dir)
	require.Error(t, err)
}

func TestMVCCPurgeSnapshotAndRestart(t *testing.T) {
	redo, undo := t.TempDir(), t.TempDir()
	tm, err := NewTransactionManager(redo, undo)
	require.NoError(t, err)
	defer tm.Close()
	w, err := tm.Begin(false, common.TRX_ISO_REPEATABLE_READ)
	require.NoError(t, err)
	u := tm.GetUndoLogManager()
	u.SetPurgeThreshold(0)
	e := UndoLogEntry{TrxID: w.ID, RecordID: 82, TableID: 2, Type: LOG_TYPE_DELETE, Data: []byte("before")}
	require.NoError(t, u.Append(&e))
	reader, err := tm.Begin(true, common.TRX_ISO_REPEATABLE_READ)
	require.NoError(t, err)
	require.NoError(t, tm.Commit(w))
	require.False(t, tm.IsVisible(reader, w.ID))
	require.NoError(t, u.Purge())
	require.Len(t, u.GetLogs(w.ID), 1)
	fresh, err := tm.Begin(true, common.TRX_ISO_READ_COMMITTED)
	require.NoError(t, err)
	require.True(t, tm.IsVisible(fresh, w.ID))
	require.NoError(t, tm.Rollback(reader))
	require.NoError(t, u.Purge())
	require.Empty(t, u.GetLogs(w.ID))
	require.NoError(t, tm.Close())
	tm2, err := NewTransactionManager(redo, undo)
	require.NoError(t, err)
	defer tm2.Close()
	next, err := tm2.Begin(false, common.TRX_ISO_REPEATABLE_READ)
	require.NoError(t, err)
	require.Greater(t, next.ID, w.ID)
	require.Empty(t, tm2.GetUndoLogManager().GetLogs(w.ID))
}

func TestDurableUndoCompactionPreservesActiveAndWatermarks(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	active := UndoLogEntry{TrxID: 7, RecordID: 42, Type: LOG_TYPE_DELETE, Data: []byte("keep")}
	require.NoError(t, u.Append(&active))
	history := UndoLogEntry{TrxID: 100, RecordID: 43, Type: LOG_TYPE_DELETE, Data: bytes.Repeat([]byte{3}, 200000)}
	require.NoError(t, u.Append(&history))
	u.markCommitted(history.TrxID)
	u.SetPurgeThreshold(0)
	require.NoError(t, u.Purge())
	require.NoError(t, u.Close())
	st, err := os.Stat(filepath.Join(dir, "undo.log"))
	require.NoError(t, err)
	require.Less(t, st.Size(), int64(1024))
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	defer u.Close()
	require.Equal(t, history.TrxID, u.highTx)
	require.Equal(t, history.LSN, u.highLSN)
	require.Equal(t, []int64{7}, u.GetActiveTxns())
	require.Equal(t, active.Data, u.GetLogs(7)[0].Data)
}

func TestDurableUndoCommittedHistoryOnReopen(t *testing.T) {
	redo, undo := t.TempDir(), t.TempDir()
	tm, err := NewTransactionManager(redo, undo)
	require.NoError(t, err)
	w, err := tm.Begin(false, common.TRX_ISO_REPEATABLE_READ)
	require.NoError(t, err)
	u := tm.GetUndoLogManager()
	u.SetPurgeThreshold(time.Hour)
	require.NoError(t, u.Append(&UndoLogEntry{TrxID: w.ID, RecordID: 11, TableID: 41, Type: LOG_TYPE_DELETE, Data: []byte("old")}))
	require.NoError(t, tm.Commit(w))
	require.NoError(t, tm.Close())
	tm, err = NewTransactionManager(redo, undo)
	require.NoError(t, err)
	defer tm.Close()
	u = tm.GetUndoLogManager()
	require.Empty(t, u.GetActiveTxns())
	require.Len(t, u.GetLogs(w.ID), 1)
	require.Error(t, u.Rollback(w.ID))
}
