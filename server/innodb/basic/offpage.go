package basic

import (
	"encoding/binary"
	"fmt"
)

const offPageRefSize = 20

// OffPageRef points at a vector payload stored outside the clustered row.
// Layout: [spaceID u32][pageNo u32][offset u32][length u64], little-endian.
type OffPageRef struct {
	SpaceID uint32
	PageNo  uint32
	Offset  uint32
	Length  uint64
}

func (r OffPageRef) Bytes() []byte {
	out := make([]byte, offPageRefSize)
	binary.LittleEndian.PutUint32(out[0:], r.SpaceID)
	binary.LittleEndian.PutUint32(out[4:], r.PageNo)
	binary.LittleEndian.PutUint32(out[8:], r.Offset)
	binary.LittleEndian.PutUint64(out[12:], r.Length)
	return out
}

func OffPageRefFromBytes(data []byte) (OffPageRef, error) {
	if len(data) != offPageRefSize {
		return OffPageRef{}, fmt.Errorf("off-page ref must be %d bytes, got %d", offPageRefSize, len(data))
	}
	return OffPageRef{
		SpaceID: binary.LittleEndian.Uint32(data[0:]),
		PageNo:  binary.LittleEndian.Uint32(data[4:]),
		Offset:  binary.LittleEndian.Uint32(data[8:]),
		Length:  binary.LittleEndian.Uint64(data[12:]),
	}, nil
}
