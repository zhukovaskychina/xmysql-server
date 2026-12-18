package manager

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPageWALDurablePrefixDoesNotWaitForLaterGroup(t *testing.T) {
	w := &pageWAL{written: 20, durable: 10}
	w.syncMu.Lock()
	defer w.syncMu.Unlock()
	done := make(chan error, 1)
	go func() { done <- w.syncUntil(10) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("durable prefix queued behind unrelated sync")
	}
	w.failure = errors.New("sync failed")
	require.ErrorIs(t, w.syncUntil(10), w.failure)
	require.Zero(t, w.syncs)
}
