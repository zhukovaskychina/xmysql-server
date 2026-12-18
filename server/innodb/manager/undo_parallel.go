package manager

import (
	"errors"
	"sort"
	"sync"
)

// Change the limit for subsequent passes. Each worker materializes at most
// one old image at a time. Physical changes for one table remain ordered.
func (u *UndoLogManager) SetPurgeWorkers(n int) error {
	if n < 1 || n > 16 {
		return errors.New("purge workers must be between 1 and 16")
	}
	u.mu.Lock()
	u.purgeWorkers = n
	u.mu.Unlock()
	return nil
}

type retiredBatch struct {
	rows, indexes uint64
	tasks         retiredBlobs
	err           error
}

func (u *UndoLogManager) retireTables(pages undoPages, r undoReclaimer, groups map[string][]UndoLogEntry, plan PurgePlan) retiredBatch {
	out := retiredBatch{tasks: make(retiredBlobs)}
	if len(groups) == 0 {
		return out
	}
	queue := make(chan []UndoLogEntry, len(groups))
	for _, group := range groups {
		queue <- group
	}
	close(queue)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < plan.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			processed := 0
			for group := range queue {
				sort.Slice(group, func(i, j int) bool { return group[i].LSN < group[j].LSN })
				for _, e := range group {
					var err error
					if e.slot.size != 0 {
						e.Data, err = pages.read(e.TrxID, e.slot)
					}
					var rec RetiredRecord
					if err == nil {
						rec, err = r.collect(e, false)
					}
					if err == nil {
						_, err = packReclaims(rec.Blobs)
					}
					mu.Lock()
					if out.err == nil {
						out.err = err
					}
					stop := out.err != nil
					if !stop {
						if rec.Removed {
							out.rows++
						}
						out.indexes += uint64(rec.Indexes)
						out.tasks.add(rec.Blobs)
					}
					mu.Unlock()
					if stop {
						return
					}
					processed++
					// Bound consecutive physical work per worker without holding any
					// directory, tree or WAL latch during the pause.
					if processed%plan.Batch == 0 {
						u.purgePause(plan)
					}
				}
			}
		}()
	}
	wg.Wait()
	return out
}
