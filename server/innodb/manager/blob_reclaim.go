package manager

import (
	"crypto/sha256"
	"fmt"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

// Compare the logical image for encrypted/compressed spaces, then bind the
// operation to the exact physical image checked by IBDSpace. The WAL gate
// excludes concurrent publication and removes stale redo before any reuse.
func (sm *StorageManager) ReclaimBlob(job basic.BlobReclaim) error {
	if sm == nil || sm.spaceMgr == nil || sm.bufferPoolMgr == nil {
		return fmt.Errorf("missing BLOB storage")
	}
	pages := make([]uint32, len(job.Pages))
	for i, p := range job.Pages {
		pages[i] = p.No
	}
	unlock, err := sm.bufferPoolMgr.lockPageRelease(pages...)
	if err != nil {
		return err
	}
	defer unlock()
	logical, err := sm.spaceMgr.GetSpace(job.SpaceID)
	if err != nil {
		return err
	}
	physical := logical
	for {
		switch s := physical.(type) {
		case *compressedSpace:
			physical = s.inner
		case *encryptedSpace:
			physical = s.inner
		default:
			goto resolved
		}
	}
resolved:
	guard, ok := physical.(interface {
		BlobReclaimImage(uint32) ([]byte, bool, error)
		MarkBlobIfUnchanged(uint32, [32]byte) (bool, error)
	})
	if !ok {
		return fmt.Errorf("space %d does not support guarded BLOB reuse", job.SpaceID)
	}
	for _, p := range job.Pages {
		hash := p.Hash
		if logical != physical {
			// Read the physical bytes first. Any concurrent rewrite after this
			// read will be rejected by MarkBlobIfUnchanged.
			raw, marked, err := guard.BlobReclaimImage(p.No)
			if err != nil {
				return err
			}
			if raw == nil {
				continue
			}
			if !marked {
				b, err := logical.LoadPageByPageNumber(p.No)
				if err != nil {
					return err
				}
				if sha256.Sum256(b) != hash {
					continue
				}
			}
			hash = sha256.Sum256(raw)
		}
		release, err := guard.MarkBlobIfUnchanged(p.No, hash)
		if err != nil {
			return err
		}
		if release {
			if err = sm.bufferPoolMgr.freeCheckpointedPage(job.SpaceID, p.No); err != nil {
				return err
			}
		}
	}
	return nil
}
