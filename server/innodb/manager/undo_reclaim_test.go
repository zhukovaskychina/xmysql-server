package manager

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

func TestUndoTimeoutKeepsPrepared(t *testing.T) {
	tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
	require.NoError(t, err)
	defer tm.Close()
	trx, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
	require.NoError(t, err)
	tm.ProtectXA(trx.ID, true)
	tm.mu.Lock()
	trx.LastActiveTime = time.Now().Add(-tm.defaultTimeout - time.Minute)
	tm.mu.Unlock()
	tm.Cleanup()
	require.NotNil(t, tm.GetTransaction(trx.ID))
	view := tm.OpenReadView(0)
	defer tm.GetUndoLogManager().ReleaseView(view)
	require.False(t, view.IsVisible(uint64(trx.ID)))
	require.NoError(t, tm.Rollback(trx))
}

func sampleRetirement() basic.BlobReclaim {
	return basic.BlobReclaim{SpaceID: 12, Pages: []basic.RetiredPage{{No: 17, Hash: [32]byte{4}}, {No: 18, Hash: [32]byte{5}}}}
}
func TestUndoPendingReclaimRestart(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(map[bool]string{false: "commit", true: "rollback"}[rollback], func(t *testing.T) {
			dir := t.TempDir()
			u, err := NewUndoLogManager(dir)
			require.NoError(t, err)
			v := ClusteredUndo{Table: "app.t", Tx: 10, Key: []byte("key"), Space: 12, Root: 3}
			if rollback {
				v.After = []byte{1}
			} else {
				v.Before = []byte{1}
			}
			e := v.entry()
			require.NoError(t, u.Append(&e))
			u.SetClusteredRollback(func(ClusteredUndo) error { return nil })
			u.SetReclaimer(func(ClusteredUndo) (RetiredRecord, error) {
				return RetiredRecord{Blobs: []basic.BlobReclaim{sampleRetirement()}}, nil
			}, func(basic.BlobReclaim) error { return os.ErrPermission })
			if rollback {
				require.NoError(t, u.Rollback(10))
			} else {
				u.markCommitted(10)
				u.SetPurgeThreshold(0)
				require.ErrorIs(t, u.Purge(), os.ErrPermission)
			}
			require.NoError(t, u.Close())
			u, err = NewUndoLogManager(dir)
			require.NoError(t, err)
			require.Empty(t, u.GetLogs(10))
			require.Equal(t, 1, u.GetStats().PendingBlobs)
			calls := 0
			u.SetReclaimer(nil, func(job basic.BlobReclaim) error {
				calls++
				require.Equal(t, sampleRetirement(), job)
				if calls == 1 {
					return os.ErrPermission
				}
				return nil
			})
			require.ErrorIs(t, u.Purge(), os.ErrPermission)
			require.NoError(t, u.Purge())
			require.Equal(t, 2, calls)
			require.NoError(t, u.Close())
			u, err = NewUndoLogManager(dir)
			require.NoError(t, err)
			require.Zero(t, u.GetStats().PendingBlobs)
			require.NoError(t, u.Close())
		})
	}
}

func TestUndoPurgeAllowsConcurrentWriteAndRollback(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	e := ClusteredUndo{Table: "app.t", Tx: 7, Space: 12, Root: 3, Key: []byte("a"), Before: []byte("old")}.entry()
	require.NoError(t, u.Append(&e))
	u.markCommitted(7)
	u.SetPurgeThreshold(0)
	active := ClusteredUndo{Table: "app.t", Tx: 8, Space: 12, Root: 3, Key: []byte("b"), After: []byte("active")}.entry()
	require.NoError(t, u.Append(&active))
	started := make(chan struct{})
	proceed := make(chan struct{})
	u.SetClusteredRollback(func(ClusteredUndo) error { return nil })
	u.SetReclaimer(func(v ClusteredUndo) (RetiredRecord, error) {
		if v.Tx == 7 {
			close(started)
			<-proceed
		}
		return RetiredRecord{}, nil
	}, nil)
	done := make(chan error, 1)
	go func() { done <- u.Purge() }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("purge did not start")
	}
	writer := make(chan error, 1)
	go func() {
		if err := u.Append(&UndoLogEntry{TrxID: 9, Data: []byte("during purge")}); err != nil {
			writer <- err
			return
		}
		writer <- u.Rollback(8)
	}()
	select {
	case err := <-writer:
		close(proceed)
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		close(proceed)
		t.Fatal("foreground blocked by physical purge")
	}
	require.NoError(t, <-done)
	require.NoError(t, u.Close())
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	defer u.Close()
	require.Empty(t, u.GetLogs(7))
	require.Empty(t, u.GetLogs(8))
	require.Equal(t, "during purge", string(u.GetLogs(9)[0].Data))
}
