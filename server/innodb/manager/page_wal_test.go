package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

func TestMTRStateOwnershipAndBounds(t *testing.T) {
	mm := NewMTRManager(&MTRConfig{MaxLogEntries: 1, MaxMTRSize: 30})
	m := mm.BeginMTR(42)
	data := []byte("abc")
	require.Error(t, m.AddLogEntry(RedoLogEntry{Data: []byte("1234")}))
	require.NoError(t, m.AddLogEntry(RedoLogEntry{Data: data}))
	data[0] = 'x'
	require.Equal(t, "abc", string(m.logEntries[0].Data))
	require.Error(t, m.AddLogEntry(RedoLogEntry{}))
	other := NewMTRManager(nil)
	other.AbortMTR(m)
	require.Error(t, other.CommitMTR(m, 1, 1))
	require.Error(t, mm.CommitMTR(m, 3, 2))
	require.NoError(t, mm.CommitMTR(m, 3, 3))
	mm.AbortMTR(m)
	m.Abort()
	require.Equal(t, MTR_STATE_COMMITTED, m.state)
	require.Zero(t, mm.GetStats().ActiveMTRs)
	require.Zero(t, other.GetStats().ActiveMTRs)
	require.Zero(t, mm.GetStats().AbortedMTRs)
}

func openPageRedo(t *testing.T, dir string) *RedoLogManager {
	t.Helper()
	r, err := NewRedoLogManager(dir, 8)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

type stopAtRoot struct {
	basic.StorageProvider
	root   uint32
	writes int
}

func (s *stopAtRoot) WritePage(space, no uint32, b []byte) error {
	if no == s.root {
		return errors.New("stop at root")
	}
	s.writes++
	return s.StorageProvider.WritePage(space, no, b)
}

func TestPageWALInterruptedSplitReplay(t *testing.T) {
	a, idx := routingFixture(t, 3)
	sm := idx.storageManager
	dir := t.TempDir()
	r := openPageRedo(t, dir)
	require.NoError(t, sm.BindPageRedo(r))
	bpm := sm.GetBufferPoolManager()
	bpm.flushTicker.Stop()
	store := &stopAtRoot{StorageProvider: bpm.storage, root: idx.GetRootPageNo()}
	bpm.storage = store
	ctx := context.Background()
	require.NoError(t, a.Insert(ctx, "k0003", bytes.Repeat([]byte{3}, 5000)))
	require.Zero(t, store.writes)
	err := r.CheckpointPages()
	require.ErrorContains(t, err, "stop at root")
	require.Positive(t, store.writes)
	require.ErrorContains(t, r.Checkpoint(), "stop at root")
	bpm.storage = store.StorageProvider
	require.NoError(t, idx.LoadFromStorage(ctx), "failed writeback retains the durable in-memory image")
	end := r.GetLSNManager().GetCurrentLSN()
	require.NoError(t, r.Close())
	next := openPageRedo(t, dir)
	require.Equal(t, end, next.GetLSNManager().GetCurrentLSN())
	require.NoError(t, sm.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.RangeSearch(ctx, "k0000", "k0003")
	require.NoError(t, err)
	require.Len(t, rows, 4)
	root, err := idx.readImage(idx.GetRootPageNo())
	require.NoError(t, err)
	require.Equal(t, uint64(end), binary.LittleEndian.Uint64(root[16:]))
	require.EqualValues(t, 1, next.GetStats().PagesReplayed)
	require.EqualValues(t, store.writes, next.GetStats().PagesSkipped)
	require.NoError(t, next.Checkpoint())
	require.NoError(t, next.Close())
	again := openPageRedo(t, dir)
	require.Greater(t, again.GetLSNManager().AllocateLSN(), end)
}

func TestPageWALTruncationAndChecksum(t *testing.T) {
	a, idx := routingFixture(t, 0)
	dir := t.TempDir()
	r := openPageRedo(t, dir)
	require.NoError(t, idx.storageManager.BindPageRedo(r))
	require.NoError(t, a.Insert(context.Background(), "a", []byte("first")))
	end := r.GetLSNManager().GetCurrentLSN()
	name := r.pages.file.Name()
	first, err := os.ReadFile(name)
	require.NoError(t, err)
	require.NoError(t, a.Insert(context.Background(), "b", []byte("second")))
	require.NoError(t, r.Close())
	both, err := os.ReadFile(name)
	require.NoError(t, err)
	for _, cut := range []int{len(first) + 1, len(first) + 48, len(both) - 1} {
		require.NoError(t, os.WriteFile(name, both[:cut], 0600))
		next := openPageRedo(t, dir)
		require.Equal(t, end, next.GetLSNManager().GetCurrentLSN())
		require.NoError(t, next.Close())
		got, err := os.ReadFile(name)
		require.NoError(t, err)
		require.Equal(t, first, got)
	}
	for _, pos := range []int{0, len(first) + 4, len(first) + 100, len(both) - 1} {
		bad := bytes.Clone(both)
		bad[pos] ^= 1
		require.NoError(t, os.WriteFile(name, bad, 0600))
		_, err := NewRedoLogManager(dir, 8)
		require.Error(t, err)
	}
}

func TestPageWALBufferAndExternalRecovery(t *testing.T) {
	a, idx := routingFixture(t, 0)
	sm := idx.storageManager
	dir := t.TempDir()
	r := openPageRedo(t, dir)
	require.NoError(t, sm.BindPageRedo(r))
	pm := sm.GetPageManager()
	no, err := pm.AllocPage(a.spaceID)
	require.NoError(t, err)
	data := bytes.Repeat([]byte{0xAC}, PAGE_SIZE)
	require.NoError(t, pm.WritePage(a.spaceID, no, data))
	bpm := sm.GetBufferPoolManager()
	p, err := bpm.AllocatePage(a.spaceID)
	require.NoError(t, err)
	buf := bytes.Repeat([]byte{0xCD}, PAGE_SIZE)
	p.SetContent(buf)
	bpm.MarkDirty(a.spaceID, p.GetPageNo())
	require.NoError(t, bpm.FlushPage(a.spaceID, p.GetPageNo()))
	require.NoError(t, r.Close())
	for _, n := range []uint32{no, p.GetPageNo()} {
		require.NoError(t, bpm.storage.WritePage(a.spaceID, n, make([]byte, PAGE_SIZE)))
	}
	next := openPageRedo(t, dir)
	require.NoError(t, sm.BindPageRedo(next))
	for n, want := range map[uint32][]byte{no: data, p.GetPageNo(): buf} {
		got, err := pm.GetPage(a.spaceID, n)
		require.NoError(t, err)
		require.True(t, bytes.Equal(got, want), "missing page %d", n)
	}
}

func TestPageWALWritebackKeepsConcurrentDirty(t *testing.T) {
	a, idx := routingFixture(t, 0)
	sm := idx.storageManager
	r := openPageRedo(t, t.TempDir())
	require.NoError(t, sm.BindPageRedo(r))
	bpm := sm.GetBufferPoolManager()
	p, err := bpm.AllocatePage(a.spaceID)
	require.NoError(t, err)
	no := p.GetPageNo()
	pause := &pausedLeafStore{StorageProvider: bpm.storage, page: no, entered: make(chan struct{}), resume: make(chan struct{})}
	bpm.storage = pause
	p.SetContent(bytes.Repeat([]byte{1}, PAGE_SIZE))
	require.NoError(t, bpm.MarkDirty(a.spaceID, no))
	done := make(chan error, 1)
	go func() { done <- bpm.FlushPage(a.spaceID, no) }()
	select {
	case <-pause.entered:
	case <-time.After(4 * time.Second):
		close(pause.resume)
		t.Fatal("write did not start")
	}
	p.SetContent(bytes.Repeat([]byte{2}, PAGE_SIZE))
	require.NoError(t, bpm.MarkDirty(a.spaceID, no))
	close(pause.resume)
	require.NoError(t, <-done)
	require.True(t, p.IsDirty(), "second update was lost during flush")
	require.NoError(t, bpm.FlushAllPages())
	raw, err := bpm.storage.ReadPage(a.spaceID, no)
	require.NoError(t, err)
	require.Equal(t, byte(2), raw[0])
	require.False(t, p.IsDirty())
}

type rejectSpaceSync struct{ basic.StorageProvider }

func (rejectSpaceSync) Sync(uint32) error { return errors.New("injected sync failure") }

func TestPageWALCheckpointBarrier(t *testing.T) {
	a, idx := routingFixture(t, 0)
	sm := idx.storageManager
	dir := t.TempDir()
	r := openPageRedo(t, dir)
	require.NoError(t, sm.BindPageRedo(r))
	bpm := sm.GetBufferPoolManager()
	bpm.flushTicker.Stop()
	pause := &pausedLeafStore{StorageProvider: bpm.storage, page: idx.GetRootPageNo(), entered: make(chan struct{}), resume: make(chan struct{})}
	bpm.storage = pause
	done := make(chan error, 1)
	require.NoError(t, a.Insert(context.Background(), "key", []byte("row")))
	go func() { done <- bpm.FlushAllPages() }()
	select {
	case <-pause.entered:
	case <-time.After(4 * time.Second):
		close(pause.resume)
		t.Fatal("write did not start")
	}
	before, err := os.ReadFile(r.pages.file.Name())
	require.NoError(t, err)
	require.Greater(t, len(before), PAGE_SIZE)
	check := make(chan error, 1)
	go func() { check <- r.CheckpointPages() }()
	select {
	case err := <-check:
		close(pause.resume)
		t.Fatalf("checkpoint passed a pending data write: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(pause.resume)
	require.NoError(t, <-done)
	require.NoError(t, <-check)
	bpm.storage = rejectSpaceSync{pause.StorageProvider}
	require.NoError(t, a.Insert(context.Background(), "next", []byte("row")))
	require.ErrorContains(t, r.CheckpointPages(), "injected sync failure")
	st, err := os.Stat(r.pages.file.Name())
	require.NoError(t, err)
	require.Greater(t, st.Size(), int64(PAGE_SIZE))
	bpm.storage = pause.StorageProvider
	require.NoError(t, r.CheckpointPages())
}

func TestPageWALConcurrentGroups(t *testing.T) {
	a, idx := routingFixture(t, 24)
	sm := idx.storageManager
	dir := t.TempDir()
	r := openPageRedo(t, dir)
	r.pages.segmentTarget = 2 * PAGE_SIZE
	require.NoError(t, sm.BindPageRedo(r))
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- a.Insert(context.Background(), fmt.Sprintf("k%04dx", i), []byte("a"))
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.EqualValues(t, 24, r.pages.mtrs.GetStats().CommittedMTRs)
	require.NoError(t, r.Close())
	next := openPageRedo(t, dir)
	require.NoError(t, sm.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(context.Background()))
	rows, err := a.RangeSearch(context.Background(), "k", "z")
	require.NoError(t, err)
	require.Len(t, rows, 48)
}

func TestPageWALFailedAppendNeverWritesData(t *testing.T) {
	a, idx := routingFixture(t, 0)
	sm := idx.storageManager
	r := openPageRedo(t, t.TempDir())
	require.NoError(t, sm.BindPageRedo(r))
	require.NoError(t, a.Insert(context.Background(), "ok", []byte("before")))
	root := idx.GetRootPageNo()
	before, err := idx.readImage(root)
	require.NoError(t, err)
	cached, err := sm.GetBufferPoolManager().GetPage(a.spaceID, root)
	require.NoError(t, err)
	require.Equal(t, imageLSN(before), cached.GetLSN())
	require.NoError(t, r.pages.file.Close())
	require.Error(t, a.Insert(context.Background(), "broken", []byte("after")))
	after, err := idx.readImage(root)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.Error(t, r.CheckpointPages())
	require.Error(t, r.PageRedoError())
	require.EqualValues(t, 1, r.GetStats().PageGroups)
	require.Equal(t, imageLSN(before), r.GetStats().PageDurableLSN)
	require.Error(t, r.Flush(0))
}

func TestRedoLegacyTailAndPayload(t *testing.T) {
	dir := t.TempDir()
	r := openPageRedo(t, dir)
	data := []byte("abc")
	_, err := r.Append(&RedoLogEntry{Data: make([]byte, 65536)})
	require.Error(t, err)
	lsn, err := r.Append(&RedoLogEntry{Data: data})
	require.NoError(t, err)
	data[0] = 'x'
	require.NoError(t, r.Close())
	_, err = r.Append(&RedoLogEntry{})
	require.Error(t, err)
	name := filepath.Join(dir, "redo.log")
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND, 0600)
	require.NoError(t, err)
	_, err = f.Write([]byte{1, 2, 3})
	require.NoError(t, err)
	require.NoError(t, f.Close())
	next := openPageRedo(t, dir)
	require.Equal(t, lsn, uint64(next.GetLSNManager().GetCurrentLSN()))
	raw, err := os.ReadFile(name)
	require.NoError(t, err)
	require.Equal(t, "abc", string(raw[27:]))
}
