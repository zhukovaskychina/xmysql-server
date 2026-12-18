package manager

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// Keep one dirty leaf while walking the ring twice. A checkpoint must not
// modify the retained segment, even when its predecessor's slot is reused.
func TestPageWALSegmentWrapAndRestart(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 12)
	w := r.pages
	w.segmentTarget = 1
	ctx := context.Background()
	seen := make(map[string]bool)
	var previous string
	for i := 0; i < 2*pageSegmentSlots+3; i++ {
		key := fmt.Sprintf("k%04d_%03d", 6*(i%2), i)
		require.NoError(t, a.Insert(ctx, key, []byte("data")))
		current := w.file.Name()
		require.NotEqual(t, previous, current)
		seen[current] = true
		previous = current
		if i == 0 {
			continue
		}
		before, err := os.Stat(current)
		require.NoError(t, err)
		n, err := pool.FlushCheckpointBatch(1)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.NoError(t, r.AdvancePageCheckpoint())
		after, err := os.Stat(current)
		require.NoError(t, err)
		require.True(t, os.SameFile(before, after))
		require.Equal(t, before.Size(), after.Size())
		require.EqualValues(t, 1, r.GetStats().PageWALSegments)
	}
	require.Len(t, seen, pageSegmentSlots)
	end := r.GetStats().PageDurableLSN
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.Equal(t, end, next.GetStats().PageDurableLSN)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.EqualValues(t, 1, next.GetStats().PagesReplayed)
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 12+2*pageSegmentSlots+3)
	require.NoError(t, a.CheckConsistency(ctx))
}

// Simulate an admitted burst that filled every slot before pressure relief.
// The writer must extend the tail until a checkpoint frees the first slot.
func TestPageWALSegmentSaturation(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 12)
	w := r.pages
	w.segmentTarget = 1
	ctx := context.Background()
	require.NoError(t, a.Insert(ctx, "k0000a", []byte("head")))
	head := w.file.Name()
	original, err := os.ReadFile(head)
	require.NoError(t, err)
	for i := 0; i < pageSegmentSlots+2; i++ {
		require.NoError(t, a.Insert(ctx, fmt.Sprintf("k0006_%03d", i), []byte("tail")))
	}
	require.Equal(t, pageSegmentSlots, r.GetStats().PageWALSegments)
	retained, err := os.ReadFile(head)
	require.NoError(t, err)
	require.True(t, bytes.Equal(original, retained))
	_, err = pool.FlushCheckpointBatch(1)
	require.NoError(t, err)
	require.NoError(t, r.AdvancePageCheckpoint())
	require.Equal(t, pageSegmentSlots-1, r.GetStats().PageWALSegments)
	require.NoError(t, a.Insert(ctx, "k0000b", []byte("wrap")))
	require.Equal(t, head, w.file.Name())
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 12+pageSegmentSlots+4)
	require.NoError(t, a.CheckConsistency(ctx))
}

func TestPageWALSegmentTornRotation(t *testing.T) {
	for _, sealed := range []bool{false, true} {
		t.Run(fmt.Sprintf("sealed=%t", sealed), func(t *testing.T) {
			a, idx, _, r := deferredTree(t, 0)
			ctx := context.Background()
			r.pages.segmentTarget = 1
			if sealed {
				require.NoError(t, a.Insert(ctx, "a", []byte("one")))
			}
			high := r.GetStats().PageDurableLSN
			require.NoError(t, a.Insert(ctx, "b", []byte("incomplete")))
			path := r.pages.file.Name()
			require.NoError(t, r.Close())
			// Simulate a process exit just after publishing the new tail identity.
			require.NoError(t, os.Truncate(path, walPreamble+7))
			next := openPageRedo(t, r.logDir)
			require.Equal(t, high, next.GetStats().PageDurableLSN)
			require.NoError(t, idx.storageManager.BindPageRedo(next))
			require.Zero(t, next.GetStats().PageWALSegments)
			require.NoError(t, idx.LoadFromStorage(ctx))
			require.NoError(t, a.Insert(ctx, "c", []byte("three")))
			rows, err := a.FullScan(ctx)
			require.NoError(t, err)
			if sealed {
				require.Len(t, rows, 2)
			} else {
				require.Len(t, rows, 1)
			}
		})
	}
}

func TestPageWALSegmentPartialHeadAndLiveTail(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 24)
	r.pages.segmentTarget = 2 * PAGE_SIZE
	ctx := context.Background()
	for _, key := range []string{"k0000a", "k0006a", "k0012a", "k0018a"} {
		require.NoError(t, a.Insert(ctx, key, []byte("value")))
	}
	require.Equal(t, 2, r.GetStats().PageWALSegments)
	n, err := pool.FlushCheckpointBatch(1)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.NoError(t, r.AdvancePageCheckpoint())
	require.Positive(t, r.pages.headSkip)
	checkpoint := r.GetStats().PageCheckpointLSN
	// A cleanly retired prefix is no longer used for recovery.
	head := r.pages.segmentPath(r.pages.segments[0].slot)
	f, err := os.OpenFile(head, os.O_WRONLY, 0600)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("gone"), walPreamble)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.NoError(t, a.Insert(ctx, "k0019b", []byte("after checkpoint")))
	end := r.GetStats()
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.Equal(t, checkpoint, next.GetStats().PageCheckpointLSN)
	require.Equal(t, end.PageDurableLSN, next.GetStats().PageDurableLSN)
	require.Equal(t, end.PageWALBytes, next.GetStats().PageWALBytes)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 29)
	require.NoError(t, a.CheckConsistency(ctx))
}

func TestPageWALSegmentRejectDamage(t *testing.T) {
	for _, fault := range []string{"missing", "short", "stale", "manifest", "lost-manifest", "checksum"} {
		t.Run(fault, func(t *testing.T) {
			a, _, _, r := deferredTree(t, 0)
			w := r.pages
			w.segmentTarget = 1
			require.NoError(t, a.Insert(context.Background(), "a", []byte("a")))
			sealed := w.file.Name()
			require.NoError(t, a.Insert(context.Background(), "b", []byte("b")))
			tail := w.file.Name()
			require.NoError(t, r.Close())
			switch fault {
			case "missing":
				require.NoError(t, os.Remove(sealed))
			case "short":
				require.NoError(t, os.Truncate(sealed, walPreamble))
			case "stale":
				b, err := os.ReadFile(sealed)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(tail, b, 0600))
			case "manifest", "checksum":
				p := w.path
				if fault == "checksum" {
					p = sealed
				}
				b, err := os.ReadFile(p)
				require.NoError(t, err)
				b[len(b)-1] ^= 1
				require.NoError(t, os.WriteFile(p, b, 0600))
			case "lost-manifest":
				require.NoError(t, os.Remove(w.path))
			}
			_, err := NewRedoLogManager(r.logDir, 8)
			require.Error(t, err)
		})
	}
}

func TestPageWALSegmentLegacyUpgrade(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 0)
	ctx := context.Background()
	require.NoError(t, a.Insert(ctx, "a", []byte("one")))
	segment := r.pages.file.Name()
	require.NoError(t, r.Close())
	raw, err := os.ReadFile(segment)
	require.NoError(t, err)
	require.NoError(t, resetPageLog(r.pages.path, 0))
	f, err := os.OpenFile(r.pages.path, os.O_APPEND|os.O_WRONLY, 0600)
	require.NoError(t, err)
	_, err = f.Write(raw[walPreamble:])
	require.NoError(t, err)
	require.NoError(t, f.Close())
	// A leftover segment outside the manifest must never be replayed.
	require.NoError(t, os.WriteFile(segment, bytes.Repeat([]byte{0x55}, 64), 0600))
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.EqualValues(t, 1, next.GetStats().PagesReplayed)
	require.Empty(t, pool.GetDirtyPages())
	require.NoError(t, idx.LoadFromStorage(ctx))
	require.NoError(t, a.Insert(ctx, "b", []byte("two")))
	require.EqualValues(t, 1, next.GetStats().PageWALSegments)
	require.NoError(t, next.Close())
	again := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(again))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 2)
}
