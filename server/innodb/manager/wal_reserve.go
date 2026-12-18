package manager

import (
	"bytes"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Reserve only checksummed streams. 0xa5 cannot start an Undo or MTR frame.
// Keep a bounded physical suffix; logical positions and CRCs are unchanged.
const padByte = 0xa5

var logPad = bytes.Repeat([]byte{padByte}, 1<<20)

// One optional batching delay per transaction manager. If both files
// have work, start both writers immediately and let the filesystem group
// their barriers. Each stream still checks its own fsync and watermark.
type flushWindow struct {
	mu      sync.Mutex
	waiting chan struct{}
	paired  atomic.Uint64
}

func (p *logReserve) beginWindow(urgent bool) (time.Duration, <-chan struct{}) {
	delay := p.window(urgent)
	c := p.shared
	if c == nil {
		return delay, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.waiting != nil {
		close(c.waiting)
		c.waiting = nil
		c.paired.Add(1)
		return 0, nil
	}
	if delay > 0 {
		c.waiting = make(chan struct{})
	}
	return delay, c.waiting
}
func (p *logReserve) endWindow(wake <-chan struct{}) {
	if c := p.shared; c != nil && wake != nil {
		c.mu.Lock()
		if c.waiting == wake {
			c.waiting = nil
		}
		c.mu.Unlock()
	}
}

type logReserve struct {
	shared    *flushWindow
	until     atomic.Int64
	avgNS     atomic.Int64 // one writer per stream, read by the batcher
	coalesced atomic.Uint64
	end       int64 // protected by the stream's append lock
}

func (p *logReserve) pressure(depth int) {
	if depth >= 4 {
		p.until.Store(time.Now().Add(2 * time.Second).UnixNano())
	}
}

// Give a lone ordinary writer a bounded chance to share an expensive
// sync. The next arrival cuts the window short. Never delay a hot owner,
// explicit durability request, already batched group or an idle system.
func (p *logReserve) window(urgent bool) time.Duration {
	if urgent || p.until.Load() <= time.Now().UnixNano() {
		return 0
	}
	avg := time.Duration(p.avgNS.Load())
	if avg < time.Millisecond {
		return 0
	}
	return min(2*time.Millisecond, avg/2)
}
func (p *logReserve) observe(d time.Duration) {
	avg := time.Duration(p.avgNS.Load())
	if avg == 0 {
		avg = d
	} else {
		avg += (d - avg) / 8
	}
	p.avgNS.Store(int64(avg))
}

// Materialize the suffix only while a hot queue is active.
func (p *logReserve) extend(f *os.File, pos int64, size int) error {
	if size <= 0 || pos < p.end || time.Now().UnixNano() >= p.until.Load() {
		return nil
	}
	if _, err := f.WriteAt(logPad[:size], pos); err != nil {
		return err
	}
	p.end = pos + int64(size)
	return nil
}

func (p *logReserve) trim(f *os.File) error {
	if p.end == 0 || f == nil {
		return nil
	}
	pos, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	if pos < p.end {
		if err = f.Truncate(pos); err != nil {
			return err
		}
		if err = f.Sync(); err != nil {
			return err
		}
	}
	p.end = 0
	return nil
}

// Only repair a uniform suffix at a verified frame boundary. A bogus frame
// length, a damaged CRC or a gap in the middle must still stop recovery.
func checkReservedTail(f *os.File, offset int64) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	n := info.Size() - offset
	if n <= 0 || n > int64(len(logPad)) {
		return errors.New("invalid reserved WAL length")
	}
	buf := make([]byte, n)
	if _, err = f.ReadAt(buf, offset); err != nil {
		return err
	}
	if !bytes.Equal(buf, logPad[:n]) {
		return errors.New("corrupt reserved WAL tail")
	}
	return nil
}
