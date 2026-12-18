package manager

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/buffer_pool"
)

func TestTransactionCommitIndependentPageSync(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	tx := begin()
	w := tm.redoManager.pages
	require.NotNil(t, w)
	// Model a different MTR between append and sync. This transaction's own
	// pages have already crossed their publication fence.
	w.syncMu.Lock()
	w.mu.Lock()
	original := w.written
	w.written = w.durable + 1
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.written = original
		w.mu.Unlock()
		w.syncMu.Unlock()
	}()
	done := make(chan error, 1)
	go func() { done <- tm.CommitWithJournal(tx, func() error { return nil }) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("commit waited on an unrelated page sync")
	}
}

func TestTransactionCommitHotPriorityAndFairness(t *testing.T) {
	a, b, c, d := &commitTicket{}, &commitTicket{followers: 5}, &commitTicket{followers: 42}, &commitTicket{}
	g := jointCommit{pending: []*commitTicket{a, b, c, d}}
	require.Same(t, c, g.take(1)[0])
	require.Same(t, a, g.take(1)[0])
	require.Equal(t, []*commitTicket{b, d}, g.take(2))
	require.EqualValues(t, 2, g.hotGroups.Load())
}

func TestTransactionCommitHotFence(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	a, b, c := begin(), begin(), begin()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	k := KeyRange{Index: "PRIMARY", Start: "x\x00y", End: "x\x00y"}
	require.NoError(t, tm.LockKeyRange(ctx, a.ID, "app.t", k, true))
	first := enqueueRange(ctx, tm, b, k, true)
	awaitRangeEdge(t, tm, b, a)
	second := enqueueRange(ctx, tm, c, k, true)
	awaitRangeEdge(t, tm, c, b)
	syncing, release := make(chan struct{}), make(chan struct{})
	var block, unblock sync.Once
	defer unblock.Do(func() { close(release) })
	tm.redoManager.pipeline.syncFile = func() error { block.Do(func() { close(syncing); <-release }); return tm.redoManager.logFile.Sync() }
	done := make(chan error, 1)
	go func() { done <- tm.Commit(a) }()
	select {
	case <-syncing:
	case <-ctx.Done():
		t.Fatal("redo not started")
	}
	require.EqualValues(t, 1, tm.joint.hotGroups.Load())
	select {
	case <-first:
		t.Fatal("early release")
	default:
	}
	unblock.Do(func() { close(release) })
	require.NoError(t, <-done)
	require.NoError(t, <-first)
	require.NoError(t, tm.Commit(b))
	require.NoError(t, <-second)
	require.NoError(t, tm.Rollback(c))
}

func TestUndoAsyncPublication(t *testing.T) {
	for _, fail := range []bool{false, true} {
		u, err := NewUndoLogManager(t.TempDir())
		require.NoError(t, err)
		require.NoError(t, u.Append(&UndoLogEntry{TrxID: 1, Data: []byte("published")}))
		started, release := make(chan struct{}), make(chan struct{})
		injected := errors.New("simulated sync failure")
		u.group.syncFile = func(f *os.File) error {
			close(started)
			<-release
			if fail {
				return injected
			}
			return f.Sync()
		}
		done := make(chan error, 1)
		go func() { done <- u.Append(&UndoLogEntry{TrxID: 2, Data: []byte("pending")}) }()
		<-started
		observed := make(chan bool, 1)
		go func() { observed <- len(u.GetLogs(1)) == 1 && len(u.GetLogs(2)) == 0 }()
		select {
		case ok := <-observed:
			close(release)
			require.True(t, ok)
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("unrelated undo reader blocked")
		}
		if fail {
			require.ErrorIs(t, <-done, injected)
			require.Empty(t, u.GetLogs(2))
			require.ErrorIs(t, u.Close(), injected)
		} else {
			require.NoError(t, <-done)
			require.Len(t, u.GetLogs(2), 1)
			require.NoError(t, u.Close())
		}
	}
}

func TestDirtyShardIndependentPublication(t *testing.T) {
	b, err := NewOptimizedBufferPoolManager(&BufferPoolConfig{PoolSize: 128, Instances: 4, FlushInterval: time.Hour, StorageProvider: newMockOptimizedStorageProvider()})
	require.NoError(t, err)
	defer b.Close()
	p := buffer_pool.NewBufferPageWithContent(1, 1, make([]byte, PAGE_SIZE))
	other := b.shardFor(makePageID(1, 2))
	require.NotSame(t, other, b.shardFor(makePageID(1, 1)))
	other.dirtyMutex.Lock()
	done := make(chan bool, 1)
	go func() { done <- b.registerDirtyPage(p) }()
	select {
	case ok := <-done:
		other.dirtyMutex.Unlock()
		require.True(t, ok)
	case <-time.After(2 * time.Second):
		other.dirtyMutex.Unlock()
		t.Fatal("other shard stalls publication")
	}
	require.Len(t, b.GetDirtyPages(), 1)
	b.ClearCache()
	require.Empty(t, b.GetDirtyPages())
}

func TestUndoAsyncRollbackFence(t *testing.T) {
	for _, fail := range []bool{false, true} {
		dir := t.TempDir()
		u, err := NewUndoLogManager(dir)
		require.NoError(t, err)
		u.SetRollbackExecutor(&mockRollbackExecutor{})
		require.NoError(t, u.Append(&UndoLogEntry{TrxID: 12, Type: LOG_TYPE_INSERT, Data: []byte("before")}))
		started, release := make(chan struct{}), make(chan struct{})
		injected := errors.New("compensation sync failed")
		syncs := 0
		u.group.syncFile = func(f *os.File) error {
			syncs++
			if syncs == 1 {
				close(started)
				<-release
			}
			if fail {
				return injected
			}
			return f.Sync()
		}
		done := make(chan error, 1)
		go func() { done <- u.Rollback(12) }()
		select {
		case <-started:
		case err := <-done:
			_ = u.Close()
			t.Fatalf("rollback bypassed writer: %v", err)
		case <-time.After(3 * time.Second):
			close(release)
			t.Fatal("no compensation sync")
		}
		visible := make(chan int, 1)
		go func() { visible <- len(u.GetLogs(12)) }()
		select {
		case n := <-visible:
			close(release)
			require.Equal(t, 1, n)
		case <-time.After(3 * time.Second):
			close(release)
			t.Fatal("rollback held undo mutex while syncing")
		}
		err = <-done
		require.Equal(t, 1, syncs)
		if fail {
			require.ErrorIs(t, err, injected)
			require.Len(t, u.GetLogs(12), 1)
			require.ErrorIs(t, u.Close(), injected)
			continue
		}
		require.NoError(t, err)
		require.Empty(t, u.GetLogs(12))
		require.NoError(t, u.Close())
		u, err = NewUndoLogManager(dir)
		require.NoError(t, err)
		require.Empty(t, u.GetLogs(12))
		require.NoError(t, u.Close())
	}
}
