package manager

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDefragmentationStatsSnapshot(t *testing.T) {
	d := &TablespaceDefragmenter{}
	require.Nil(t, d.GetCurrentStats())
	s := &DefragmentationStats{Status: "running", LastError: "old", Errors: 4}
	d.currentStats = s
	s.RLock()
	snapshot := d.GetCurrentStats()
	s.RUnlock()
	require.True(t, snapshot.TryLock(), "snapshot inherited a reader from the live mutex")
	snapshot.Status = "changed"
	snapshot.Unlock()
	require.Equal(t, "running", s.Status)
	require.Equal(t, "old", snapshot.LastError)
	require.EqualValues(t, 4, snapshot.Errors)
}

func TestDefragmentationStatsConcurrentSnapshot(t *testing.T) {
	s := &DefragmentationStats{}
	d := &TablespaceDefragmenter{currentStats: s}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 1000; i++ {
			s.Lock()
			s.ExtentsProcessed = uint32(i)
			s.PagesProcessed = uint32(64 * i)
			s.Unlock()
		}
	}()
	for i := 0; i < 1000; i++ {
		got := d.GetCurrentStats()
		require.Equal(t, 64*got.ExtentsProcessed, got.PagesProcessed)
	}
	<-done
	require.EqualValues(t, 64000, d.GetCurrentStats().PagesProcessed)
}
