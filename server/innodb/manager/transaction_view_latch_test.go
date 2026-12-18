package manager

import (
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestTransactionManagerViewDuringUndoIO(t *testing.T) {
	tm, begin := rangeQueueFixture(t)
	writer := begin()
	// Simulate an unrelated undo group waiting on its disk barrier.
	u := tm.undoManager
	u.mu.Lock()
	done := make(chan bool, 1)
	go func() {
		view := tm.OpenReadView(0)
		visible := view.IsVisible(uint64(writer.ID))
		u.ReleaseView(view)
		done <- visible
	}()
	select {
	case visible := <-done:
		u.mu.Unlock()
		require.False(t, visible)
	case <-time.After(time.Second):
		u.mu.Unlock()
		<-done
		t.Fatal("snapshot waited on unrelated undo write")
	}
	require.NoError(t, tm.Commit(writer))
}
