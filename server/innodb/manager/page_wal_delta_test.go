package manager

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPageWALDeltaLargeChangeAndSegmentRestart(t *testing.T) {
	a, idx, _, r := deferredTree(t, 0)
	ctx := context.Background()
	require.NoError(t, a.Insert(ctx, "a", []byte("a")))
	require.NoError(t, a.Insert(ctx, "b", bytes.Repeat([]byte{0xab}, 13000)))
	require.EqualValues(t, 2, r.GetStats().PageGroups)
	require.Zero(t, r.GetStats().PageDeltaGroups)
	require.NoError(t, a.Insert(ctx, "c", []byte("c")))
	require.EqualValues(t, 1, r.GetStats().PageDeltaGroups)
	r.pages.segmentTarget = 1
	require.NoError(t, a.Insert(ctx, "d", []byte("d")))
	require.EqualValues(t, 2, r.GetStats().PageWALSegments)
	require.EqualValues(t, 1, r.GetStats().PageDeltaGroups)
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 4)
}

func TestPageWALDeltaHotPageRecovery(t *testing.T) {
	for _, window := range []int{1, 64} {
		t.Run(fmt.Sprintf("window=%d", window), func(t *testing.T) {
			a, idx, pool, r := deferredTree(t, 0)
			r.pages.deltaWindow = window
			ctx := context.Background()
			var fullBytes int64
			for i := 0; i < 100; i++ {
				require.NoError(t, a.Insert(ctx, fmt.Sprintf("%03d", i), []byte("value")))
				if i == 0 {
					fullBytes = 100 * (r.GetStats().PageWALBytes - walPreamble)
				}
			}
			stats := r.GetStats()
			size := stats.PageWALBytes - walPreamble
			stat, err := os.Stat(r.pages.file.Name())
			require.NoError(t, err)
			require.Equal(t, stat.Size()-walPreamble, size)
			t.Logf("groups=%d deltas=%d frame_bytes=%d saved=%d", stats.PageGroups, stats.PageDeltaGroups, size, stats.PageDeltaBytesSaved)
			if window == 1 {
				require.Equal(t, fullBytes, size)
				require.Zero(t, stats.PageDeltaGroups)
			} else {
				require.EqualValues(t, 98, stats.PageDeltaGroups)
				require.Less(t, size, fullBytes/10)
				require.EqualValues(t, fullBytes-size, stats.PageDeltaBytesSaved)
			}
			expected, err := idx.readImage(a.rootPageNo)
			require.NoError(t, err)
			require.NoError(t, r.Close())
			// Simulate a torn data file, even when the bogus pageLSN is higher.
			require.NoError(t, pool.storage.WritePage(a.spaceID, a.rootPageNo, bytes.Repeat([]byte{0xff}, PAGE_SIZE)))
			counter := &treeWriteCounter{StorageProvider: pool.storage}
			pool.storage = counter
			next := openPageRedo(t, r.logDir)
			require.NoError(t, idx.storageManager.BindPageRedo(next))
			require.EqualValues(t, 1, counter.writes.Load(), "recovery wrote intermediate versions of one page")
			got, err := pool.storage.ReadPage(a.spaceID, a.rootPageNo)
			require.NoError(t, err)
			require.True(t, bytes.Equal(expected, got))
			require.NoError(t, idx.LoadFromStorage(ctx))
			rows, err := a.FullScan(ctx)
			require.NoError(t, err)
			require.Len(t, rows, 100)
		})
	}
}

// With interleaved leaves A B A, flushing A alone must not leave a delta
// for the second A without its base in the retained log.
func TestPageWALDeltaCheckpointDependencies(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 24)
	ctx := context.Background()
	for _, k := range []string{"k0000a", "k0006a", "k0000b", "k0012a"} {
		require.NoError(t, a.Insert(ctx, k, []byte("value")))
	}
	stats := r.GetStats()
	require.EqualValues(t, 1, stats.PageDeltaGroups)
	require.NoError(t, pool.cleanerPass(1))
	require.Len(t, pool.GetDirtyPages(), 2)
	require.Equal(t, stats.PageWALBytes, r.GetStats().PageWALBytes)
	require.NoError(t, pool.cleanerPass(1))
	require.Len(t, pool.GetDirtyPages(), 1)
	require.Less(t, r.GetStats().PageWALBytes, stats.PageWALBytes)
	require.NoError(t, a.Insert(ctx, "k0000c", []byte("after checkpoint")))
	require.EqualValues(t, 1, r.GetStats().PageDeltaGroups, "reused a retired base")
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 29)
}

// Flush D, A and B. Interleaved A and B dependencies cross the proposed
// boundary, but an independent retired prefix D can still be discarded.
func TestPageWALDeltaPartialHeadRestart(t *testing.T) {
	a, idx, pool, r := deferredTree(t, 24)
	ctx := context.Background()
	// D, A, B, A, C, B. The second B needs the first B. Retaining the
	// first B also retains the second A, which needs the first A.
	keys := []string{"k0000d", "k0006a", "k0012a", "k0006b", "k0018c", "k0012b"}
	var prefix uint64
	for i, k := range keys {
		require.NoError(t, a.Insert(ctx, k, []byte("value")))
		if i == 0 {
			prefix = r.GetStats().PageDurableLSN
		}
	}
	require.EqualValues(t, 2, r.GetStats().PageDeltaGroups)
	n, err := pool.FlushCheckpointBatch(3)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.NoError(t, r.AdvancePageCheckpoint())
	require.Equal(t, prefix, r.GetStats().PageCheckpointLSN)
	require.Positive(t, r.pages.headSkip)
	require.NoError(t, r.Close())
	next := openPageRedo(t, r.logDir)
	require.NoError(t, idx.storageManager.BindPageRedo(next))
	require.NoError(t, idx.LoadFromStorage(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 24+len(keys))
	require.NoError(t, a.CheckConsistency(ctx))
}

// Recompute both outer checksums to exercise the page-level validation.
func TestPageWALDeltaMalformed(t *testing.T) {
	a, _, _, r := deferredTree(t, 0)
	ctx := context.Background()
	require.NoError(t, a.Insert(ctx, "a", []byte("first")))
	start := int(r.GetStats().PageWALBytes)
	require.NoError(t, a.Insert(ctx, "b", []byte("second")))
	path := r.pages.file.Name()
	require.NoError(t, r.Close())
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "DLT1", string(raw[start:start+4]))
	for _, fault := range []string{"page", "base-lsn", "base-crc", "result-crc", "offset", "length", "empty", "oversize", "identity"} {
		t.Run(fault, func(t *testing.T) {
			bad := bytes.Clone(raw)
			h := bad[start:]
			data := h[frameHeader+int(pageField(h, 24)):]
			switch fault {
			case "page":
				data[0] ^= 1
			case "base-lsn":
				data[8] ^= 1
			case "base-crc":
				data[16] ^= 1
			case "result-crc":
				data[20] ^= 1
			case "offset":
				binary.LittleEndian.PutUint16(data[24:], PAGE_SIZE)
			case "length":
				binary.LittleEndian.PutUint16(data[26:], 0xffff)
			case "empty":
				binary.LittleEndian.PutUint16(data[26:], 0)
			case "oversize":
				putField(h, 4, 0xffffffff)
			case "identity":
				h[frameHeader] ^= 1
			}
			putField(h, 28, walSum(h[:28]))
			putField(h, len(h)-frameFooter, walSum(h[:len(h)-frameFooter]))
			require.NoError(t, os.WriteFile(path, bad, 0600))
			_, err := NewRedoLogManager(r.logDir, 8)
			require.Error(t, err)
		})
	}
}
