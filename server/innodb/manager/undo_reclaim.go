package manager

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

const (
	undoBlobPending byte = 10
	undoBlobDone    byte = 11
	retiredPageSize      = 36
)

type RetiredRecord struct {
	Removed bool
	Indexes int
	Blobs   []basic.BlobReclaim
}
type undoReclaimer struct {
	retire               func(ClusteredUndo) (RetiredRecord, error)
	free                 func(basic.BlobReclaim) error
	rows, indexes, blobs uint64
}
type retiredBlobs map[[32]byte]basic.BlobReclaim

// The first page hash covers its physical address, content and allocation
// generation. The entire list is durable before any chain link is erased.
func (jobs retiredBlobs) add(list []basic.BlobReclaim) {
	for _, job := range list {
		jobs[job.Pages[0].Hash] = job
	}
}
func packReclaims(jobs []basic.BlobReclaim) ([]byte, error) {
	var b []byte
	for _, job := range jobs {
		if len(job.Pages) == 0 || len(job.Pages) > (maxUndoPayload-len(b)-8)/retiredPageSize {
			return nil, errors.New("invalid blob reclaim size")
		}
		b = binary.LittleEndian.AppendUint32(b, job.SpaceID)
		b = binary.LittleEndian.AppendUint32(b, uint32(len(job.Pages)))
		for _, page := range job.Pages {
			b = binary.LittleEndian.AppendUint32(b, page.No)
			b = append(b, page.Hash[:]...)
		}
	}
	return b, nil
}
func (jobs retiredBlobs) decode(b []byte) error {
	for len(b) != 0 {
		if len(b) < 8 {
			return errors.New("short blob reclaim header")
		}
		n := pageField(b, 4)
		if n == 0 || uint64(n)*retiredPageSize > uint64(len(b)-8) {
			return errors.New("invalid blob reclaim list")
		}
		job := basic.BlobReclaim{SpaceID: pageField(b, 0), Pages: make([]basic.RetiredPage, n)}
		b = b[8:]
		for i := range job.Pages {
			job.Pages[i].No = pageField(b, 0)
			copy(job.Pages[i].Hash[:], b[4:retiredPageSize])
			b = b[retiredPageSize:]
		}
		jobs[job.Pages[0].Hash] = job
	}
	return nil
}

func (u *UndoLogManager) SetReclaimer(retire func(ClusteredUndo) (RetiredRecord, error), free func(basic.BlobReclaim) error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.reclaimer.retire = retire
	u.reclaimer.free = free
}

func (r undoReclaimer) collect(e UndoLogEntry, rollback bool) (RetiredRecord, error) {
	if e.Type != LOG_TYPE_CLUSTERED || r.retire == nil {
		return RetiredRecord{}, nil
	}
	v, err := decodeRowUndo(e)
	if err != nil {
		return RetiredRecord{}, err
	}
	if rollback != (len(v.Before) == 0) {
		return RetiredRecord{}, nil
	}
	return r.retire(v)
}

// Caller holds purgeMu. Physical IO never holds the undo directory mutex.
// Each acknowledged group is bounded and replaying a torn ack is harmless.
func (u *UndoLogManager) drainRetired() error {
	u.mu.RLock()
	free := u.reclaimer.free
	jobs := make([]basic.BlobReclaim, 0, len(u.retired))
	for _, job := range u.retired {
		jobs = append(jobs, job)
	}
	u.mu.RUnlock()
	if len(jobs) > 0 && free == nil {
		return errors.New("missing blob reclaimer")
	}
	var first error
	batch := 128
	plan := u.control.last.Load()
	if plan != nil {
		batch = min(batch, plan.Batch)
	}
	for len(jobs) > 0 {
		n := min(batch, len(jobs))
		var ack []byte
		for _, job := range jobs[:n] {
			if err := free(job); err != nil {
				if first == nil {
					first = fmt.Errorf("reclaim blob %d/%d: %w", job.SpaceID, job.Pages[0].No, err)
				}
				continue
			}
			ack = append(ack, job.Pages[0].Hash[:]...)
		}
		jobs = jobs[n:]
		if len(jobs) > 0 && plan != nil {
			u.purgePause(*plan)
		}
		if len(ack) == 0 {
			continue
		}
		u.mu.Lock()
		err := u.persistLocked(undoBlobDone, UndoLogEntry{Data: ack})
		if err == nil {
			u.reclaimable++
			u.reclaimer.blobs += uint64(len(ack) / 32)
			u.ackLocked(ack)
		}
		u.mu.Unlock()
		if err != nil {
			return errors.Join(first, err)
		}
	}
	return first
}
func (u *UndoLogManager) ackLocked(b []byte) {
	for len(b) > 0 {
		delete(u.retired, [32]byte(b[:32]))
		b = b[32:]
	}
}

func (u *UndoLogManager) RetryBlobReclaims() error {
	u.purgeMu.Lock()
	defer u.purgeMu.Unlock()
	if err := u.purgeStatus(); err != nil {
		return err
	}
	return u.drainRetired()
}
