package manager

import (
	"encoding/binary"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
)

func spaceEpoch(sp basic.Space) uint64 {
	for {
		switch s := sp.(type) {
		case *encryptedSpace:
			sp = s.inner
		case *compressedSpace:
			sp = s.inner
		case interface{ Epoch() uint64 }:
			return s.Epoch()
		default:
			return 0
		}
	}
}
func (sm *StorageManager) SpaceEpoch(space uint32) (uint64, error) {
	sp, err := sm.spaceMgr.GetSpace(space)
	if err != nil {
		return 0, err
	}
	return spaceEpoch(sp), nil
}

// A NUL cannot occur in a file name. Older groups have no suffix.
func walSpaceKey(sp basic.Space) string {
	id := spaceEpoch(sp)
	if id == 0 {
		return sp.Name()
	}
	return sp.Name() + "\x00" + string(binary.LittleEndian.AppendUint64(nil, id))
}
func replacedWALSpace(key string, sp basic.Space) bool {
	name, tag, ok := strings.Cut(key, "\x00")
	return name == sp.Name() && spaceEpoch(sp) != 0 && (!ok || len(tag) == 8 && binary.LittleEndian.Uint64([]byte(tag)) != spaceEpoch(sp))
}
