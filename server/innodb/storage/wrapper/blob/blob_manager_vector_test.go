package blob

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

type fakeAllocator struct {
	next uint32
}

func (a *fakeAllocator) AllocatePage(segmentID uint32) (uint32, error) {
	a.next++
	return a.next, nil
}

func (a *fakeAllocator) FreePage(segmentID uint32, pageNo uint32) error {
	return nil
}

type fakeBlobStore struct {
	pages map[uint32][]byte
}

func (s *fakeBlobStore) ReadPage(spaceID, pageNo uint32) ([]byte, error) {
	data, ok := s.pages[pageNo]
	if !ok {
		return nil, fmt.Errorf("page %d not found", pageNo)
	}
	return append([]byte(nil), data...), nil
}

func (s *fakeBlobStore) WritePage(spaceID, pageNo uint32, data []byte) error {
	s.pages[pageNo] = append([]byte(nil), data...)
	return nil
}

func TestBlobRoundTripVectorRef(t *testing.T) {
	alloc := &fakeAllocator{}
	store := &fakeBlobStore{pages: map[uint32][]byte{}}
	bm := NewBlobManager(alloc, store)
	data := bytes.Repeat([]byte{0xAB}, 20000)
	ref, err := bm.WriteBlob(7, 1, data)
	require.NoError(t, err)
	require.Equal(t, uint64(len(data)), ref.Length)
	got, err := bm.ReadBlobByPointer(ref, 0, 0)
	require.NoError(t, err)
	require.Equal(t, data, got)
	part, err := bm.ReadBlobByPointer(ref, 100, 50)
	require.NoError(t, err)
	require.Equal(t, data[100:150], part)
	require.NoError(t, bm.FreeBlob(ref))
}
