package vectorindex

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

const (
	WALInsertNode      uint8 = 1
	WALUpdateNeighbors uint8 = 2
	WALTombstone       uint8 = 3
	WALMeta            uint8 = 4
	WALCheckpoint      uint8 = 5

	walHeaderSize    = 17
	walMaxPayloadLen = 64 << 20
)

var walCRC = crc32.MakeTable(crc32.Castagnoli)

// WALRecord is one index mutation. LSN is assigned by the caller so recovery
// can order records across a restart.
type WALRecord struct {
	LSN     uint64
	Type    uint8
	Payload []byte
}

// WAL is an append-only redo log for index mutations. An incomplete tail is
// ignored on replay; v1 checkpoint records mark a prefix but do not truncate.
type WAL struct {
	mu   sync.Mutex
	file *os.File
	path string
}

func OpenWAL(path string) (*WAL, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open vector index WAL: %w", err)
	}
	return &WAL{file: file, path: path}, nil
}

func (w *WAL) Append(rec WALRecord) error {
	if rec.Type == 0 {
		return fmt.Errorf("vector index WAL record type is zero")
	}
	if len(rec.Payload) > walMaxPayloadLen {
		return fmt.Errorf("vector index WAL payload length %d exceeds %d", len(rec.Payload), walMaxPayloadLen)
	}
	encoded := encodeWALRecord(rec)

	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.file.Write(encoded); err != nil {
		return fmt.Errorf("append vector index WAL record: %w", err)
	}
	return nil
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Sync()
}

// Checkpoint appends a checkpoint marker for lsn. It never truncates the file.
func (w *WAL) Checkpoint(lsn uint64) error {
	return w.Append(WALRecord{LSN: lsn, Type: WALCheckpoint})
}

// Replay retains the historical valid-prefix contract for diagnostic callers.
func (w *WAL) Replay(fn func(WALRecord) error) error {
	return w.replay(fn, false)
}

// ReplayStrict rejects a damaged suffix. A derived index cannot prove that
// missing records were uncommitted, so serving just the prefix is unsafe.
func (w *WAL) ReplayStrict(fn func(WALRecord) error) error {
	return w.replay(fn, true)
}

func (w *WAL) replay(fn func(WALRecord) error, strict bool) error {
	f, err := os.Open(w.path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	// Bound the replay to this snapshot and allocate at most one record at a time.
	end := info.Size()
	var header [walHeaderSize]byte
	for offset := int64(0); offset < end; {
		damaged := func() error {
			if strict {
				return fmt.Errorf("invalid vector WAL record at byte %d", offset)
			}
			return nil
		}
		if end-offset < walHeaderSize {
			return damaged()
		}
		if _, err = io.ReadFull(f, header[:]); err != nil {
			return err
		}
		length := binary.LittleEndian.Uint32(header[9:13])
		if length > walMaxPayloadLen || int64(length) > end-offset-walHeaderSize {
			return damaged()
		}
		payload := make([]byte, length)
		if _, err = io.ReadFull(f, payload); err != nil {
			return err
		}
		if checksumPayload(payload, header[:13]) != binary.LittleEndian.Uint32(header[13:]) {
			return damaged()
		}
		if err := fn(WALRecord{LSN: binary.LittleEndian.Uint64(header[:8]), Type: header[8], Payload: payload}); err != nil {
			return err
		}
		offset += walHeaderSize + int64(length)
	}
	return nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func encodeWALRecord(rec WALRecord) []byte {
	encoded := make([]byte, walHeaderSize+len(rec.Payload))
	binary.LittleEndian.PutUint64(encoded[0:8], rec.LSN)
	encoded[8] = rec.Type
	binary.LittleEndian.PutUint32(encoded[9:13], uint32(len(rec.Payload)))
	copy(encoded[walHeaderSize:], rec.Payload)
	checksum := checksumPayload(rec.Payload, encoded[0:13])
	binary.LittleEndian.PutUint32(encoded[13:17], checksum)
	return encoded
}

func checksumPayload(payload, header []byte) uint32 {
	return crc32.Update(crc32.Checksum(header, walCRC), walCRC, payload)
}
