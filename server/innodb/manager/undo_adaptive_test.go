package manager

import (
	"bytes"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/format/mvcc"
)

func TestUndoAdaptivePolicy(t *testing.T) {
	small := purgePolicy(16, 16, 8, 0, 0)
	large := purgePolicy(16, 16, 4096, 0, 0)
	require.Equal(t, 2, small.Workers)
	require.Equal(t, 16, large.Workers)
	require.Greater(t, large.Batch, small.Batch)
	require.Less(t, large.Pause, small.Pause)
	require.Equal(t, 3, purgePolicy(3, 16, 4096, 0, 0).Workers)
	require.Equal(t, 1, purgePolicy(16, 1, 4096, 0, 0).Workers)
	require.Zero(t, purgePolicy(16, 0, 4096, 0, 0).Workers)
	slow := purgePolicy(16, 16, 4096, 25*time.Millisecond, 0)
	require.Equal(t, 1, slow.Workers)
	require.Less(t, slow.Batch, small.Batch)
	require.Greater(t, slow.Pause, small.Pause)
	require.Equal(t, slow.Pressure, purgePolicy(16, 16, 4096, 0, 50).Pressure)
	require.Equal(t, 2, purgePolicy(16, 16, 4096, 7*time.Millisecond, 0).Workers)
}

func TestUndoAdaptivePhysicalThrottle(t *testing.T) {
	u, err := NewUndoLogManager(t.TempDir())
	require.NoError(t, err)
	defer u.Close()
	require.NoError(t, u.SetPurgeWorkers(8))
	for i := int64(1); i <= 40; i++ {
		v := ClusteredUndo{Table: []string{"app.a", "app.b"}[i%2], Tx: i, Key: []byte("k"), Before: []byte("before")}.entry()
		require.NoError(t, u.Append(&v))
		u.markCommitted(i)
	}
	u.SetReclaimer(func(v ClusteredUndo) (RetiredRecord, error) { return RetiredRecord{Removed: true}, nil }, nil)
	u.mu.Lock()
	u.purgeThreshold = 0
	now := time.Now()
	for i := 0; i < 20; i++ {
		u.observeUndoSyncLocked(now, 30*time.Millisecond)
	}
	u.mu.Unlock()
	require.NoError(t, u.Purge())
	s := u.GetStats()
	require.Equal(t, 1, s.PurgePlan.Workers)
	require.Equal(t, 40, s.PurgePlan.Eligible)
	require.EqualValues(t, 40, s.PurgedRows)
	require.Positive(t, s.PurgePauses)
	require.Zero(t, s.Pages)
	require.Positive(t, s.ReleasedPages)
	require.Zero(t, u.syncLatencyLocked(now.Add(time.Minute)))
}

func TestUndoAdaptiveReleaseAndShrink(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	defer u.Close()
	u.SetPurgeThreshold(100 * time.Millisecond)
	first := mvcc.NewReadView(nil, 0, 1)
	second := mvcc.NewReadView(nil, 0, 1)
	u.pin(first)
	u.pin(second)
	require.NoError(t, u.Append(&UndoLogEntry{TrxID: 2, Data: bytes.Repeat([]byte{1}, 90000)}))
	u.markCommitted(2)
	path := u.pages.file.Name()
	require.NoError(t, u.Purge())
	require.Zero(t, u.GetStats().PurgePlan.Eligible)
	require.Eventually(t, func() bool { return u.GetStats().PurgePlan.Pinned == 1 }, 3*time.Second, 10*time.Millisecond)
	u.ReleaseView(first)
	require.NoError(t, u.Purge())
	require.Len(t, u.GetLogs(2), 1)
	u.ReleaseView(second)
	require.Eventually(t, func() bool { return u.GetStats().Pages == 0 }, 3*time.Second, 10*time.Millisecond)
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Zero(t, u.GetStats().PendingPurge)
	require.Positive(t, u.GetStats().ReleasedPages)
}

func TestUndoAdaptiveCompactionConcurrentRollback(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	defer u.Close()
	for i := int64(1); i <= 2; i++ {
		v := ClusteredUndo{Table: "app.t", Tx: i, Key: []byte("k"), Before: bytes.Repeat([]byte{1}, 40000)}.entry()
		require.NoError(t, u.Append(&v))
	}
	require.NoError(t, u.Append(&UndoLogEntry{TrxID: 3, Data: []byte("keep active")}))
	u.markCommitted(1)
	u.SetClusteredRollback(func(ClusteredUndo) error { return nil })
	u.SetReclaimer(func(v ClusteredUndo) (RetiredRecord, error) {
		return RetiredRecord{}, u.Rollback(2)
	}, nil)
	u.mu.Lock()
	u.purgeThreshold = 0
	u.mu.Unlock()
	require.NoError(t, u.Purge())
	require.Equal(t, 1, u.GetStats().TotalLogs)
	require.Eventually(t, func() bool { return u.GetStats().Pages == 1 }, 3*time.Second, 10*time.Millisecond, "unreferenced staged pages must be reclaimed automatically")
	require.NoError(t, u.Close())
	reopened, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	defer reopened.Close()
	require.Empty(t, reopened.GetLogs(1))
	require.Empty(t, reopened.GetLogs(2))
	logs := reopened.GetLogs(3)
	require.Len(t, logs, 1)
	require.Equal(t, "keep active", string(logs[0].Data))
}

func TestUndoAdaptiveWorkerRamp(t *testing.T) {
	u, err := NewUndoLogManager(t.TempDir())
	require.NoError(t, err)
	defer u.Close()
	require.NoError(t, u.SetPurgeWorkers(3))
	require.Error(t, u.SetPurgeWorkers(17))
	// Eight independent tables, each with 32 versions. Use two actual
	// group flushes so machine-specific sync times do not set the policy.
	for g := 0; g < 2; g++ {
		var batch []*undoRequest
		for i := 0; i < 128; i++ {
			id := int64(i%8 + 1)
			entry := ClusteredUndo{Table: fmt.Sprintf("app.t%d", id), Tx: id, Key: []byte("k"), Before: []byte("previous")}.entry()
			batch = append(batch, &undoRequest{entry: &entry, done: make(chan error, 1)})
		}
		u.writeGroup(batch)
		for _, request := range batch {
			require.NoError(t, <-request.done)
		}
	}
	for id := int64(1); id <= 8; id++ {
		u.markCommitted(id)
	}
	started := make(chan string, 8)
	unblock := make(chan struct{})
	resume := sync.OnceFunc(func() { close(unblock) })
	defer resume()
	var seen sync.Map
	u.SetReclaimer(func(v ClusteredUndo) (RetiredRecord, error) {
		if _, ok := seen.LoadOrStore(v.Table, true); !ok {
			started <- v.Table
			<-unblock
		}
		return RetiredRecord{Removed: true}, nil
	}, nil)
	u.mu.Lock()
	u.purgeThreshold = 0
	u.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- u.Purge() }()
	for i := 0; i < 3; i++ {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatal("backlog did not increase worker count")
		}
	}
	s := u.GetStats()
	require.Equal(t, 3, s.PurgePlan.Workers)
	require.Equal(t, 256, s.PurgePlan.Eligible)
	require.Equal(t, 512, s.PurgePlan.Batch)
	require.Empty(t, started)
	resume()
	require.NoError(t, <-done)
	require.EqualValues(t, 256, u.GetStats().PurgedRows)
	require.Zero(t, u.GetStats().Pages)
}
