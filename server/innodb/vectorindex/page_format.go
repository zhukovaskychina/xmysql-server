package vectorindex

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

const (
	VectorPageSize = 16384

	vectorIndexPageType = 0x0010

	vectorPageFileHeaderSize  = 38
	vectorPageHeaderOffset    = vectorPageFileHeaderSize
	vectorPageHeaderSize      = 16
	vectorPageFileTrailerSize = 8
	vectorPageBodyOffset      = vectorPageFileHeaderSize + vectorPageHeaderSize
	vectorPageTrailerOffset   = VectorPageSize - vectorPageFileTrailerSize

	pageKindMeta     = 1
	pageKindElement  = 2
	pageKindNeighbor = 3
	pageKindLocator  = 4
	pageKindFree     = 5

	metaBodyMagic   = 0x58484E53
	metaBodyVersion = 1

	metaBodySize     = 73
	metaChecksumSize = 4
	metaChecksumPos  = metaBodySize - metaChecksumSize
)

var vectorPageChecksumTable = crc32.MakeTable(crc32.Castagnoli)

// Meta is the page-0 header of a vector index.
type Meta struct {
	Dim            uint16
	Metric         vector.Metric
	M              uint16
	M0             uint16
	EfConstruction uint16
	MaxLevel       uint8
	EntryNode      uint64
	EntryLevel     uint8
	NodeCount      uint64
	TombstoneCount uint64
	PageCount      uint32
	BuildLSN       uint64
	UUID           [16]byte
}

type Element struct {
	NodeID            uint64
	LocatorPage       uint32
	LocatorSlot       uint16
	KeyLen            uint16
	Level             uint8
	Flags             uint8
	Vector            []byte
	Level0            []uint32
	UpperNeighborPage uint32
}

type Locator struct {
	Key  []byte
	Hash uint64
}

type Neighbor struct {
	NodeID uint64
	Levels [][]uint32
}

func EncodeMetaPage(m Meta) []byte {
	page := newVectorPage(pageKindMeta)
	body := make([]byte, metaBodySize)
	binary.BigEndian.PutUint32(body[0:], metaBodyMagic)
	binary.LittleEndian.PutUint16(body[4:], metaBodyVersion)
	binary.LittleEndian.PutUint16(body[6:], m.Dim)
	body[8] = byte(m.Metric)
	binary.LittleEndian.PutUint16(body[9:], m.M)
	binary.LittleEndian.PutUint16(body[11:], m.M0)
	binary.LittleEndian.PutUint16(body[13:], m.EfConstruction)
	body[15] = m.MaxLevel
	binary.LittleEndian.PutUint64(body[16:], m.EntryNode)
	body[24] = m.EntryLevel
	binary.LittleEndian.PutUint64(body[25:], m.NodeCount)
	binary.LittleEndian.PutUint64(body[33:], m.TombstoneCount)
	binary.LittleEndian.PutUint32(body[41:], m.PageCount)
	binary.LittleEndian.PutUint64(body[45:], m.BuildLSN)
	copy(body[53:69], m.UUID[:])
	binary.LittleEndian.PutUint32(body[69:], crc32.Checksum(body[:metaChecksumPos], vectorPageChecksumTable))

	copy(page[vectorPageBodyOffset:], body)
	writeVectorPageHeader(page, pageKindMeta, 1, uint16(vectorPageBodyOffset+metaBodySize))
	return finalizeVectorPage(page)
}

func DecodeMetaPage(page []byte) (Meta, error) {
	if err := validateVectorPage(page, pageKindMeta); err != nil {
		return Meta{}, err
	}
	body := page[vectorPageBodyOffset : vectorPageBodyOffset+metaBodySize]
	if binary.BigEndian.Uint32(body[0:]) != metaBodyMagic {
		return Meta{}, fmt.Errorf("invalid vector meta magic")
	}
	if binary.LittleEndian.Uint16(body[4:]) != metaBodyVersion {
		return Meta{}, fmt.Errorf("unsupported vector meta version %d", binary.LittleEndian.Uint16(body[4:]))
	}
	want := crc32.Checksum(body[:metaChecksumPos], vectorPageChecksumTable)
	if got := binary.LittleEndian.Uint32(body[metaChecksumPos:]); got != want {
		return Meta{}, fmt.Errorf("vector meta checksum mismatch: got %08x want %08x", got, want)
	}

	var m Meta
	m.Dim = binary.LittleEndian.Uint16(body[6:])
	m.Metric = vector.Metric(body[8])
	m.M = binary.LittleEndian.Uint16(body[9:])
	m.M0 = binary.LittleEndian.Uint16(body[11:])
	m.EfConstruction = binary.LittleEndian.Uint16(body[13:])
	m.MaxLevel = body[15]
	m.EntryNode = binary.LittleEndian.Uint64(body[16:])
	m.EntryLevel = body[24]
	m.NodeCount = binary.LittleEndian.Uint64(body[25:])
	m.TombstoneCount = binary.LittleEndian.Uint64(body[33:])
	m.PageCount = binary.LittleEndian.Uint32(body[41:])
	m.BuildLSN = binary.LittleEndian.Uint64(body[45:])
	copy(m.UUID[:], body[53:69])
	return m, nil
}

func EncodeElementPage(elements []Element) []byte {
	page := newVectorPage(pageKindElement)
	body := make([]byte, 0)
	offsets := make([]uint16, 0, len(elements))
	for _, element := range elements {
		tuple := encodeElementTuple(element)
		start := vectorPageBodyOffset + len(body)
		if start+len(tuple)+2*(len(offsets)+1) > vectorPageTrailerOffset || start > 0xFFFF {
			return nil
		}
		offsets = append(offsets, uint16(start))
		body = append(body, tuple...)
	}
	copy(page[vectorPageBodyOffset:], body)
	for index, offset := range offsets {
		position := vectorPageTrailerOffset - 2*(index+1)
		binary.LittleEndian.PutUint16(page[position:], offset)
	}
	writeVectorPageHeader(page, pageKindElement, uint16(len(offsets)), uint16(vectorPageBodyOffset+len(body)))
	return finalizeVectorPage(page)
}

func DecodeElementPage(page []byte) ([]Element, error) {
	if err := validateVectorPage(page, pageKindElement); err != nil {
		return nil, err
	}
	count := int(binary.LittleEndian.Uint16(page[vectorPageHeaderOffset+10:]))
	elements := make([]Element, 0, count)
	for index := 0; index < count; index++ {
		offset := binary.LittleEndian.Uint16(page[vectorPageTrailerOffset-2*(index+1):])
		element, err := decodeElementTuple(page, int(offset))
		if err != nil {
			return nil, fmt.Errorf("decode element slot %d: %w", index, err)
		}
		elements = append(elements, element)
	}
	return elements, nil
}

func EncodeLocatorPage(locators []Locator) []byte {
	page := newVectorPage(pageKindLocator)
	body := make([]byte, 0)
	offsets := make([]uint16, 0, len(locators))
	for _, locator := range locators {
		tuple := make([]byte, 12+len(locator.Key))
		binary.LittleEndian.PutUint32(tuple[0:], uint32(len(locator.Key)))
		binary.LittleEndian.PutUint64(tuple[4:], locator.Hash)
		copy(tuple[12:], locator.Key)
		start := vectorPageBodyOffset + len(body)
		if start+len(tuple)+2*(len(offsets)+1) > vectorPageTrailerOffset || start > 0xFFFF {
			return nil
		}
		offsets = append(offsets, uint16(start))
		body = append(body, tuple...)
	}
	copy(page[vectorPageBodyOffset:], body)
	for index, offset := range offsets {
		binary.LittleEndian.PutUint16(page[vectorPageTrailerOffset-2*(index+1):], offset)
	}
	writeVectorPageHeader(page, pageKindLocator, uint16(len(offsets)), uint16(vectorPageBodyOffset+len(body)))
	return finalizeVectorPage(page)
}

func DecodeLocatorPage(page []byte) ([]Locator, error) {
	if err := validateVectorPage(page, pageKindLocator); err != nil {
		return nil, err
	}
	count := int(binary.LittleEndian.Uint16(page[vectorPageHeaderOffset+10:]))
	locators := make([]Locator, 0, count)
	for index := 0; index < count; index++ {
		offset := int(binary.LittleEndian.Uint16(page[vectorPageTrailerOffset-2*(index+1):]))
		if offset < vectorPageBodyOffset || offset+12 > vectorPageTrailerOffset {
			return nil, fmt.Errorf("locator slot %d offset out of range", index)
		}
		keyLen := int(binary.LittleEndian.Uint32(page[offset:]))
		if keyLen < 0 || offset+12+keyLen > vectorPageTrailerOffset {
			return nil, fmt.Errorf("locator slot %d key length out of range", index)
		}
		key := append([]byte(nil), page[offset+12:offset+12+keyLen]...)
		hash := binary.LittleEndian.Uint64(page[offset+4:])
		if hash != 0 && hash != LocatorHash(key) {
			return nil, fmt.Errorf("locator slot %d key hash mismatch", index)
		}
		locators = append(locators, Locator{Key: key, Hash: hash})
	}
	return locators, nil
}

func EncodeNeighborPage(neighbors []Neighbor) []byte {
	page := newVectorPage(pageKindNeighbor)
	body := make([]byte, 0)
	offsets := make([]uint16, 0, len(neighbors))
	for _, neighbor := range neighbors {
		tuple := make([]byte, 9)
		binary.LittleEndian.PutUint64(tuple[0:], neighbor.NodeID)
		if len(neighbor.Levels) > 0xFF {
			return nil
		}
		tuple[8] = byte(len(neighbor.Levels))
		for _, ids := range neighbor.Levels {
			if len(ids) > 0xFFFF {
				return nil
			}
			level := make([]byte, 2+4*len(ids))
			binary.LittleEndian.PutUint16(level[0:], uint16(len(ids)))
			for index, id := range ids {
				binary.LittleEndian.PutUint32(level[2+4*index:], id)
			}
			tuple = append(tuple, level...)
		}
		start := vectorPageBodyOffset + len(body)
		if start+len(tuple)+2*(len(offsets)+1) > vectorPageTrailerOffset || start > 0xFFFF {
			return nil
		}
		offsets = append(offsets, uint16(start))
		body = append(body, tuple...)
	}
	copy(page[vectorPageBodyOffset:], body)
	for index, offset := range offsets {
		binary.LittleEndian.PutUint16(page[vectorPageTrailerOffset-2*(index+1):], offset)
	}
	writeVectorPageHeader(page, pageKindNeighbor, uint16(len(offsets)), uint16(vectorPageBodyOffset+len(body)))
	return finalizeVectorPage(page)
}

func DecodeNeighborPage(page []byte) ([]Neighbor, error) {
	if err := validateVectorPage(page, pageKindNeighbor); err != nil {
		return nil, err
	}
	count := int(binary.LittleEndian.Uint16(page[vectorPageHeaderOffset+10:]))
	neighbors := make([]Neighbor, 0, count)
	for index := 0; index < count; index++ {
		offset := int(binary.LittleEndian.Uint16(page[vectorPageTrailerOffset-2*(index+1):]))
		if offset < vectorPageBodyOffset || offset+9 > vectorPageTrailerOffset {
			return nil, fmt.Errorf("neighbor slot %d offset out of range", index)
		}
		neighbor := Neighbor{NodeID: binary.LittleEndian.Uint64(page[offset:])}
		levelCount := int(page[offset+8])
		cursor := offset + 9
		if levelCount > 0 {
			neighbor.Levels = make([][]uint32, 0, levelCount)
		}
		for level := 0; level < levelCount; level++ {
			if cursor+2 > vectorPageTrailerOffset {
				return nil, fmt.Errorf("neighbor slot %d level %d truncated", index, level)
			}
			idsCount := int(binary.LittleEndian.Uint16(page[cursor:]))
			cursor += 2
			if cursor+4*idsCount > vectorPageTrailerOffset {
				return nil, fmt.Errorf("neighbor slot %d level %d ids truncated", index, level)
			}
			ids := make([]uint32, 0, idsCount)
			for position := 0; position < idsCount; position++ {
				ids = append(ids, binary.LittleEndian.Uint32(page[cursor+4*position:]))
			}
			neighbor.Levels = append(neighbor.Levels, ids)
			cursor += 4 * idsCount
		}
		neighbors = append(neighbors, neighbor)
	}
	return neighbors, nil
}

func LocatorHash(key []byte) uint64 {
	return uint64(crc32.Checksum(key, vectorPageChecksumTable))
}

func encodeElementTuple(element Element) []byte {
	vectorLen := len(element.Vector)
	tuple := make([]byte, 24+4*len(element.Level0)+4+vectorLen)
	binary.LittleEndian.PutUint64(tuple[0:], element.NodeID)
	binary.LittleEndian.PutUint32(tuple[8:], element.LocatorPage)
	binary.LittleEndian.PutUint16(tuple[12:], element.LocatorSlot)
	binary.LittleEndian.PutUint16(tuple[14:], element.KeyLen)
	tuple[16] = element.Level
	tuple[17] = element.Flags
	binary.LittleEndian.PutUint32(tuple[18:], uint32(vectorLen))
	binary.LittleEndian.PutUint16(tuple[22:], uint16(len(element.Level0)))
	cursor := 24
	for _, id := range element.Level0 {
		binary.LittleEndian.PutUint32(tuple[cursor:], id)
		cursor += 4
	}
	binary.LittleEndian.PutUint32(tuple[cursor:], element.UpperNeighborPage)
	cursor += 4
	copy(tuple[cursor:], element.Vector)
	return tuple
}

func decodeElementTuple(page []byte, offset int) (Element, error) {
	if offset < vectorPageBodyOffset || offset+24 > vectorPageTrailerOffset {
		return Element{}, fmt.Errorf("element tuple offset out of range")
	}
	var element Element
	element.NodeID = binary.LittleEndian.Uint64(page[offset:])
	element.LocatorPage = binary.LittleEndian.Uint32(page[offset+8:])
	element.LocatorSlot = binary.LittleEndian.Uint16(page[offset+12:])
	element.KeyLen = binary.LittleEndian.Uint16(page[offset+14:])
	element.Level = page[offset+16]
	element.Flags = page[offset+17]
	vectorLen := int(binary.LittleEndian.Uint32(page[offset+18:]))
	level0Count := int(binary.LittleEndian.Uint16(page[offset+22:]))
	cursor := offset + 24
	if cursor+4*level0Count+4+vectorLen > vectorPageTrailerOffset {
		return Element{}, fmt.Errorf("element tuple payload truncated")
	}
	if level0Count > 0 {
		element.Level0 = make([]uint32, 0, level0Count)
		for index := 0; index < level0Count; index++ {
			element.Level0 = append(element.Level0, binary.LittleEndian.Uint32(page[cursor+4*index:]))
		}
	}
	cursor += 4 * level0Count
	element.UpperNeighborPage = binary.LittleEndian.Uint32(page[cursor:])
	cursor += 4
	if vectorLen > 0 {
		element.Vector = append([]byte(nil), page[cursor:cursor+vectorLen]...)
	}
	return element, nil
}

func newVectorPage(kind byte) []byte {
	page := make([]byte, VectorPageSize)
	binary.LittleEndian.PutUint16(page[24:], vectorIndexPageType)
	copy(page[vectorPageHeaderOffset:vectorPageHeaderOffset+4], []byte("XVIP"))
	binary.LittleEndian.PutUint16(page[vectorPageHeaderOffset+4:], 1)
	binary.LittleEndian.PutUint16(page[vectorPageHeaderOffset+6:], vectorPageHeaderSize)
	page[vectorPageHeaderOffset+8] = kind
	return page
}

func writeVectorPageHeader(page []byte, kind byte, entryCount, freeOffset uint16) {
	page[vectorPageHeaderOffset+8] = kind
	binary.LittleEndian.PutUint16(page[vectorPageHeaderOffset+10:], entryCount)
	binary.LittleEndian.PutUint16(page[vectorPageHeaderOffset+12:], freeOffset)
}

func finalizeVectorPage(page []byte) []byte {
	binary.LittleEndian.PutUint32(page[0:], 0)
	binary.LittleEndian.PutUint32(page[vectorPageTrailerOffset:], 0)
	binary.LittleEndian.PutUint32(page[vectorPageTrailerOffset+4:], 0)
	checksum := crc32.Checksum(page, vectorPageChecksumTable)
	binary.LittleEndian.PutUint32(page[0:], checksum)
	binary.LittleEndian.PutUint32(page[vectorPageTrailerOffset:], checksum)
	return page
}

func validateVectorPage(page []byte, kind byte) error {
	if len(page) != VectorPageSize {
		return fmt.Errorf("vector page must be %d bytes, got %d", VectorPageSize, len(page))
	}
	fileChecksum := binary.LittleEndian.Uint32(page[0:])
	trailerChecksum := binary.LittleEndian.Uint32(page[vectorPageTrailerOffset:])
	scratch := append([]byte(nil), page...)
	binary.LittleEndian.PutUint32(scratch[0:], 0)
	binary.LittleEndian.PutUint32(scratch[vectorPageTrailerOffset:], 0)
	binary.LittleEndian.PutUint32(scratch[vectorPageTrailerOffset+4:], 0)
	want := crc32.Checksum(scratch, vectorPageChecksumTable)
	if fileChecksum != want || trailerChecksum != want {
		return fmt.Errorf("vector page checksum mismatch")
	}
	if string(page[vectorPageHeaderOffset:vectorPageHeaderOffset+4]) != "XVIP" {
		return fmt.Errorf("invalid vector page magic")
	}
	if binary.LittleEndian.Uint16(page[vectorPageHeaderOffset+4:]) != 1 {
		return fmt.Errorf("unsupported vector page version")
	}
	if binary.LittleEndian.Uint16(page[vectorPageHeaderOffset+6:]) != vectorPageHeaderSize {
		return fmt.Errorf("invalid vector page header size")
	}
	if page[vectorPageHeaderOffset+8] != kind {
		return fmt.Errorf("unexpected vector page kind %d", page[vectorPageHeaderOffset+8])
	}
	return nil
}
