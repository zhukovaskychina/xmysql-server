package vectorindex

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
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

func (w *WAL) Replay(fn func(WALRecord) error) error {
	data, err := os.ReadFile(w.path)
	if err != nil {
		return fmt.Errorf("read vector index WAL: %w", err)
	}
	offset := 0
	for {
		if len(data)-offset < walHeaderSize {
			return nil
		}
		header := data[offset : offset+walHeaderSize]
		lsn := binary.LittleEndian.Uint64(header[0:8])
		recordType := header[8]
		length := binary.LittleEndian.Uint32(header[9:13])
		checksum := binary.LittleEndian.Uint32(header[13:17])
		if length > walMaxPayloadLen {
			return nil
		}
		end := offset + walHeaderSize + int(length)
		if end > len(data) {
			return nil
		}
		payload := data[offset+walHeaderSize : end]
		if checksumPayload(payload, header[0:13]) != checksum {
			return nil
		}
		if err := fn(WALRecord{LSN: lsn, Type: recordType, Payload: append([]byte(nil), payload...)}); err != nil {
			return err
		}
		offset = end
	}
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
