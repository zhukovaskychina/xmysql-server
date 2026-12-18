package ibd

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDoublewriteGroupedWriters(t *testing.T) {
	dir := t.TempDir()
	d, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, d)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	calls := 0
	d.syncSlots = func() error {
		calls++
		if calls == 1 {
			close(entered)
			<-release
		}
		return d.file.Sync()
	}
	done := make(chan error, 3)
	protect := func(no uint32) { done <- d.Protect(1, no, "group.ibd", make([]byte, PageSize)) }
	go protect(1)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first fence missing")
	}
	go protect(2)
	go protect(3)
	require.Eventually(t, func() bool {
		d.group.mu.Lock()
		defer d.group.mu.Unlock()
		return len(d.group.pending) == 2
	}, 3*time.Second, time.Millisecond)
	select {
	case <-done:
		t.Fatal("writer passed before doublewrite sync")
	default:
	}
	unblock()
	for range 3 {
		require.NoError(t, <-done)
	}
	require.Equal(t, 2, calls)
}

func TestDoublewriteGroupFence(t *testing.T) {
	for _, fail := range []bool{false, true} {
		dir := t.TempDir()
		d, err := EnableDoublewrite(dir)
		require.NoError(t, err)
		defer ReleaseDoublewrite(dir, d)
		calls := 0
		boom := errors.New("sync fault")
		d.syncSlots = func() error {
			calls++
			if fail {
				return boom
			}
			return d.file.Sync()
		}
		first := &slotRequest{data: make([]byte, 2*doublewriteSlotSize()), done: make(chan slotResult, 1)}
		second := &slotRequest{data: make([]byte, 3*doublewriteSlotSize()), done: make(chan slotResult, 1)}
		d.next = doublewriteSlots - 1
		d.writeSlotGroup([]*slotRequest{first, second})
		require.Equal(t, 1, calls)
		for _, r := range []*slotRequest{first, second} {
			out := <-r.done
			if fail {
				require.ErrorIs(t, out.err, boom)
				require.Nil(t, out.release)
			} else {
				require.NoError(t, out.err)
				out.release()
			}
		}
		if fail {
			require.EqualValues(t, doublewriteSlots-1, d.next)
		} else {
			require.EqualValues(t, 4, d.next)
		}
		for i := range d.pins {
			if !d.pins[i].TryLock() {
				t.Fatal("leaked pin")
			}
			d.pins[i].Unlock()
		}
	}
}
