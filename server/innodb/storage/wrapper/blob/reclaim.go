package blob

import (
	"crypto/sha256"
	"fmt"

	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/storage/store/pages"
)

// PlanReclaim validates the whole chain before any page can be released.
// A plan from an older file (zero generation) is also valid.
func (bm *BlobManager) PlanReclaim(ref basic.OffPageRef) (basic.BlobReclaim, error) {
	var job basic.BlobReclaim
	if bm.store == nil || ref.Offset != 0 || ref.Length == 0 || ref.Length > uint64(^uint32(0)) {
		return job, fmt.Errorf("invalid blob reference")
	}
	job.SpaceID = ref.SpaceID
	no := ref.PageNo
	var generation [8]byte
	for off := uint64(0); off < ref.Length; off += BlobPageDataSize {
		if no == 0 {
			return basic.BlobReclaim{}, fmt.Errorf("truncated blob chain")
		}
		image, err := bm.store.ReadPage(ref.SpaceID, no)
		if err != nil {
			return basic.BlobReclaim{}, err
		}
		page := pages.NewBlobPage(ref.SpaceID, no, 0)
		if err = page.Deserialize(image); err != nil {
			return basic.BlobReclaim{}, err
		}
		h := page.FileHeader
		if off == 0 {
			generation = h.FilePageFileFlushLSN
		}
		if h.GetCurrentPageOffset() != no || h.GetFilePageArch() != ref.SpaceID || h.GetPageType() != int16(common.FIL_PAGE_TYPE_BLOB) ||
			h.FilePageFileFlushLSN != generation || uint64(page.GetTotalLength()) != ref.Length || uint64(page.GetCurrentOffset()) != off {
			return basic.BlobReclaim{}, fmt.Errorf("inconsistent blob page %d/%d at offset %d", ref.SpaceID, no, off)
		}
		job.Pages = append(job.Pages, basic.RetiredPage{No: no, Hash: sha256.Sum256(image)})
		no = page.GetNextPageNo()
	}
	if no != 0 {
		return basic.BlobReclaim{}, fmt.Errorf("blob chain exceeds declared length")
	}
	return job, nil
}
