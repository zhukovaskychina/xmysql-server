package manager

import (
	"encoding/binary"
	"fmt"
	"io"
	"time"
)

// A request is a fence in the transaction stream only. Physical page WAL
// shares the LSN allocator but has its own durability gate and segment sync.
type redoFence struct {
	batchable bool
	target    uint64
	done      chan error
}

type redoWrittenBatch struct {
	requests []redoFence
	data     []byte
	last     uint64
	archive  *LogArchiver
}

type redoPipeline struct {
	control  logReserve
	writeQ   chan redoFence
	syncQ    chan redoWrittenBatch
	stopped  chan struct{}
	syncFile func() error

	// Protected by RedoLogManager.mu. Never publish a file offset based on
	// Stat after Sync: a concurrent Write could already have extended the file.
	written, durable        uint64
	durableBytes            int64
	writes, syncs, requests uint64
}

func (r *RedoLogManager) startPipeline(last uint64, size int64) {
	r.pipeline = redoPipeline{
		writeQ: make(chan redoFence, 256), syncQ: make(chan redoWrittenBatch, 2), stopped: make(chan struct{}),
		syncFile: func() error { return syncLogData(r.logFile) }, written: last, durable: last, durableBytes: size,
	}
	go r.logWriter()
	go r.logFlusher()
}

// submitRedo is called while admitted, by an accepted async worker, or
// during the final drain. Do not hold r.mu while waiting on either queue.
func (r *RedoLogManager) submitRedo(target uint64) error {
	r.mu.RLock()
	err := r.writeFailure
	idle := len(r.logBuffer) == 0 && r.pipeline.written == r.pipeline.durable && !r.writing
	covered := target != 0 && target <= r.pipeline.durable
	r.mu.RUnlock()
	if err != nil || idle || covered {
		return err
	}
	req := redoFence{target: target, done: make(chan error, 1)}
	r.pipeline.writeQ <- req
	return <-req.done
}

// Merge requests already waiting without adding a timer to isolated commits.
// Flush(0) means all entries present at the writer's snapshot.
func (r *RedoLogManager) logWriter() {
	p := &r.pipeline
	defer close(p.syncQ)
	for first := range p.writeQ {
		requests := []redoFence{first}
		target := first.target
		capacity := max(1, r.groupCommit.GetMaxBatchSize())
		if delay, wake := p.control.beginWindow(!first.batchable || capacity <= 1 || len(p.writeQ) > 0); delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case next, ok := <-p.writeQ:
				timer.Stop()
				if ok {
					requests = append(requests, next)
					if target != 0 && (next.target == 0 || next.target > target) {
						target = next.target
					}
					p.control.coalesced.Add(1)
				}
			case <-wake:
				timer.Stop()
			case <-timer.C:
			}
			p.control.endWindow(wake)
		}
		limit := min(len(p.writeQ), capacity-len(requests))
		for range limit {
			req := <-p.writeQ
			requests = append(requests, req)
			if target != 0 && (req.target == 0 || req.target > target) {
				target = req.target
			}
		}
		b := redoWrittenBatch{requests: requests}
		r.mu.Lock()
		p.requests += uint64(len(requests))
		n := 0
		if r.writeFailure == nil {
			for n < len(r.logBuffer) && (target == 0 || r.logBuffer[n].LSN <= target) {
				n++
			}
		}
		if n > 0 {
			// Detach the prefix. Appends use the remaining capacity beyond it.
			entries := r.logBuffer[:n:n]
			r.logBuffer = r.logBuffer[n:]
			if len(r.logBuffer) == 0 {
				r.logBuffer = nil
			}
			r.writing = true
			b.archive = r.logArchiver
			r.mu.Unlock()
			b.last = entries[n-1].LSN
			b.data = encodeRedoEntries(entries)
			clear(entries)
			written, err := r.logFile.Write(b.data)
			if err == nil && written != len(b.data) {
				err = io.ErrShortWrite
			}
			r.mu.Lock()
			r.writing = false
			if err != nil {
				if r.writeFailure == nil {
					r.writeFailure = fmt.Errorf("write redo: %w", err)
				}
			} else {
				p.written = b.last
				p.writes++
			}
		}
		r.mu.Unlock()
		// Even a zero-record fence must wait behind earlier unflushed writes.
		p.syncQ <- b
	}
}

// Keep the original 27-byte big-endian header and payload layout.
func encodeRedoEntries(entries []RedoLogEntry) []byte {
	size := 27 * len(entries)
	for i := range entries {
		size += len(entries[i].Data)
	}
	data := make([]byte, 0, size)
	for _, entry := range entries {
		data = binary.BigEndian.AppendUint64(data, entry.LSN)
		data = binary.BigEndian.AppendUint64(data, uint64(entry.TrxID))
		data = binary.BigEndian.AppendUint64(data, entry.PageID)
		data = append(data, entry.Type)
		data = binary.BigEndian.AppendUint16(data, uint16(len(entry.Data)))
		data = append(data, entry.Data...)
	}
	return data
}

func (r *RedoLogManager) logFlusher() {
	p := &r.pipeline
	defer close(p.stopped)
	for first := range p.syncQ {
		group := []redoWrittenBatch{first}
		for range len(p.syncQ) {
			group = append(group, <-p.syncQ)
		}
		var last uint64
		var size int64
		for _, b := range group {
			size += int64(len(b.data))
			last = max(last, b.last)
		}
		r.mu.RLock()
		err := r.writeFailure
		r.mu.RUnlock()
		if err == nil && size > 0 {
			started := time.Now()
			if syncErr := p.syncFile(); syncErr != nil {
				err = fmt.Errorf("sync redo: %w", syncErr)
			}
			p.control.observe(time.Since(started))
			if err == nil {
				for _, b := range group {
					if b.archive != nil && len(b.data) > 0 {
						if _, archiveErr := b.archive.Write(b.data); archiveErr != nil {
							err = fmt.Errorf("archive redo log: %w", archiveErr)
							break
						}
					}
				}
			}
		}
		r.mu.Lock()
		if err != nil && r.writeFailure == nil {
			r.writeFailure = err
		}
		err = r.writeFailure
		if err == nil && size > 0 {
			p.durable = last
			p.durableBytes += size
			p.syncs++
		}
		r.mu.Unlock()
		for _, b := range group {
			for _, req := range b.requests {
				req.done <- err
			}
		}
	}
}
