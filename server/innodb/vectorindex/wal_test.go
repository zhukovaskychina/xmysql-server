package vectorindex

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWALReplayAfterTruncatedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "idx.wal")
	w, err := OpenWAL(path)
	require.NoError(t, err)
	require.NoError(t, w.Append(WALRecord{LSN: 1, Type: WALInsertNode, Payload: []byte("a")}))
	require.NoError(t, w.Append(WALRecord{LSN: 2, Type: WALInsertNode, Payload: []byte("b")}))
	require.NoError(t, w.Sync())
	require.NoError(t, w.Close())

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data[:len(data)-3], 0o644))

	w2, err := OpenWAL(path)
	require.NoError(t, err)
	defer w2.Close()
	var got []uint64
	require.NoError(t, w2.Replay(func(r WALRecord) error { got = append(got, r.LSN); return nil }))
	require.Equal(t, []uint64{1}, got)
}

func TestWALReplayStopsAtCorruptPayload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "idx.wal")
	w, err := OpenWAL(path)
	require.NoError(t, err)
	require.NoError(t, w.Append(WALRecord{LSN: 1, Type: WALInsertNode, Payload: []byte("a")}))
	require.NoError(t, w.Append(WALRecord{LSN: 2, Type: WALInsertNode, Payload: []byte("b")}))
	require.NoError(t, w.Close())

	data, err := os.ReadFile(path)
	require.NoError(t, err)
	data[len(data)-1] ^= 0xFF
	require.NoError(t, os.WriteFile(path, data, 0o644))

	w2, err := OpenWAL(path)
	require.NoError(t, err)
	defer w2.Close()
	var got []uint64
	require.NoError(t, w2.Replay(func(r WALRecord) error { got = append(got, r.LSN); return nil }))
	require.Equal(t, []uint64{1}, got)
}

func TestWALCheckpointIsAppended(t *testing.T) {
	path := filepath.Join(t.TempDir(), "idx.wal")
	w, err := OpenWAL(path)
	require.NoError(t, err)
	require.NoError(t, w.Append(WALRecord{LSN: 7, Type: WALInsertNode, Payload: []byte("x")}))
	require.NoError(t, w.Checkpoint(7))
	require.NoError(t, w.Close())

	w2, err := OpenWAL(path)
	require.NoError(t, err)
	defer w2.Close()
	var types []uint8
	var lsns []uint64
	require.NoError(t, w2.Replay(func(r WALRecord) error {
		types = append(types, r.Type)
		lsns = append(lsns, r.LSN)
		return nil
	}))
	require.Equal(t, []uint8{WALInsertNode, WALCheckpoint}, types)
	require.Equal(t, []uint64{7, 7}, lsns)
}
