package ibd

import "sync"

type slotRequest struct {
	data []byte
	done chan slotResult
}
type slotResult struct {
	release func()
	err     error
}
type slotQueue struct {
	mu      sync.Mutex
	pending []*slotRequest
	running bool
}

// There is one on-demand writer per doublewrite file. Never wait on a
// timer to fill the ring. Requests arriving during I/O form the next group.
func (d *Doublewrite) enqueueSlots(data []byte) (func(), error) {
	r := &slotRequest{data: data, done: make(chan slotResult, 1)}
	q := &d.group
	q.mu.Lock()
	q.pending = append(q.pending, r)
	if !q.running {
		q.running = true
		go d.drainSlots()
	}
	q.mu.Unlock()
	out := <-r.done
	return out.release, out.err
}
func (d *Doublewrite) drainSlots() {
	q := &d.group
	for {
		q.mu.Lock()
		if len(q.pending) == 0 {
			q.running = false
			q.pending = nil
			q.mu.Unlock()
			return
		}
		remaining := doublewriteSlots * doublewriteSlotSize()
		n := 0
		for _, r := range q.pending {
			if len(r.data) > remaining {
				break
			}
			remaining -= len(r.data)
			n++
		}
		batch := q.pending[:n:n]
		q.pending = q.pending[n:]
		q.mu.Unlock()
		d.writeSlotGroup(batch)
		clear(batch)
	}
}

// All slots are pinned before writing. Each caller owns just its subrange
// through the data-file sync, even across a ring wrap. A failed fence is
// sticky: no later write can reuse an uncertain reservation.
func (d *Doublewrite) writeSlotGroup(batch []*slotRequest) {
	data := batch[0].data
	if len(batch) > 1 {
		size := 0
		for _, r := range batch {
			size += len(r.data)
		}
		data = make([]byte, 0, size)
		for _, r := range batch {
			data = append(data, r.data...)
		}
	}
	d.mu.Lock()
	offset, err := d.persistSlots(data)
	if err != nil {
		d.failure = err
	}
	d.mu.Unlock()
	for _, r := range batch {
		if err != nil {
			r.done <- slotResult{err: err}
			continue
		}
		start, n := offset, len(r.data)/doublewriteSlotSize()
		offset += n
		r.done <- slotResult{release: func() {
			for i := range n {
				d.pins[(start+i)%doublewriteSlots].Unlock()
			}
		}}
	}
}
