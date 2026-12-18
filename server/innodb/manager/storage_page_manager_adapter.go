package manager

import (
	"fmt"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

// storagePageManagerAdapter exposes the durable StorageManager page path to
// older consumers such as the insert buffer. It deliberately keeps the
// legacy PageManager contract small: page bytes are read/written through the
// same StorageProviderAdapter used by the optimized buffer pool.
type storagePageManagerAdapter struct {
	storageManager *StorageManager
}

func (a *storagePageManagerAdapter) provider() (*StorageProviderAdapter, error) {
	if a == nil || a.storageManager == nil || a.storageManager.spaceMgr == nil {
		return nil, fmt.Errorf("storage manager is not initialized")
	}
	return &StorageProviderAdapter{
		spaceManager: a.storageManager.spaceMgr,
		sm:           a.storageManager,
	}, nil
}

func (a *storagePageManagerAdapter) AllocPage(spaceID uint32) (uint32, error) {
	provider, err := a.provider()
	if err != nil {
		return 0, err
	}
	return provider.AllocatePage(spaceID)
}

func (a *storagePageManagerAdapter) FreePage(spaceID, pageNo uint32) error {
	return a.releasePage(spaceID, pageNo, false)
}
func (a *storagePageManagerAdapter) FreeBlobPage(spaceID, pageNo uint32) error {
	return a.releasePage(spaceID, pageNo, true)
}
func (a *storagePageManagerAdapter) releasePage(spaceID, pageNo uint32, blob bool) error {
	if a == nil || a.storageManager == nil {
		return fmt.Errorf("storage manager is not initialized")
	}
	if a.storageManager.bufferPoolMgr == nil {
		return fmt.Errorf("buffer pool manager is not initialized")
	}
	unlock, err := a.storageManager.bufferPoolMgr.lockPageRelease(pageNo)
	if err != nil {
		return err
	}
	defer unlock()
	if blob {
		sp, err := a.storageManager.spaceMgr.GetSpace(spaceID)
		if err != nil {
			return err
		}
		if persistent, ok := sp.(interface{ PersistBlobFree(uint32) error }); ok {
			if err = persistent.PersistBlobFree(pageNo); err != nil {
				return err
			}
		}
	}
	return a.storageManager.bufferPoolMgr.freeCheckpointedPage(spaceID, pageNo)
}

func (a *storagePageManagerAdapter) GetPage(spaceID, pageNo uint32) ([]byte, error) {
	provider, err := a.provider()
	if err != nil {
		return nil, err
	}
	if bpm := a.storageManager.GetBufferPoolManager(); bpm != nil {
		return bpm.readTreeImage(spaceID, pageNo)
	}
	return provider.ReadPage(spaceID, pageNo)
}

func (a *storagePageManagerAdapter) WritePage(spaceID, pageNo uint32, content []byte) error {
	provider, err := a.provider()
	if err != nil {
		return err
	}
	if a.storageManager.pageRedo != nil {
		return a.storageManager.WritePageGroup(spaceID, map[uint32][]byte{pageNo: content})
	}
	return provider.WritePage(spaceID, pageNo, content)
}

func (a *storagePageManagerAdapter) FlushPage(spaceID, pageNo uint32) error {
	if a == nil || a.storageManager == nil {
		return fmt.Errorf("storage manager is not initialized")
	}
	if a.storageManager.bufferPoolMgr == nil {
		return fmt.Errorf("buffer pool manager is not initialized")
	}
	return a.storageManager.bufferPoolMgr.FlushPage(spaceID, pageNo)
}

func (a *storagePageManagerAdapter) ScanLeaves(uint32) (interface{}, interface{}) {
	return nil, fmt.Errorf("page-manager leaf scan is not available through the legacy adapter")
}

func (a *storagePageManagerAdapter) InsertKey(uint32, []byte, basic.Record) interface{} {
	return fmt.Errorf("page-manager key insertion is not available through the legacy adapter")
}

func (a *storagePageManagerAdapter) AllocatePage(interface{}) (interface{}, interface{}) {
	return nil, fmt.Errorf("page-manager typed allocation requires a tablespace ID")
}

var _ basic.PageManager = (*storagePageManagerAdapter)(nil)
