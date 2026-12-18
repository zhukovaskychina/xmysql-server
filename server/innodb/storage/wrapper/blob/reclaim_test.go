package blob

import (
	"bytes"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestUndoBlobGenerationAndChainValidation(t *testing.T) {
	alloc := &fakeAllocator{next: 9}
	store := &fakeBlobStore{pages: map[uint32][]byte{}}
	bm := NewBlobManager(alloc, store)
	payload := bytes.Repeat([]byte{3}, 20000)
	ref, err := bm.WriteBlob(77, 4, payload)
	require.NoError(t, err)
	old, err := bm.PlanReclaim(ref)
	require.NoError(t, err)
	require.Len(t, old.Pages, 2)
	oldTail := store.pages[11]
	alloc.next = 9
	ref, err = bm.WriteBlob(77, 4, payload)
	require.NoError(t, err)
	next, err := bm.PlanReclaim(ref)
	require.NoError(t, err)
	for i, p := range old.Pages {
		require.Equal(t, p.No, next.Pages[i].No)
		require.NotEqual(t, p.Hash, next.Pages[i].Hash)
	}
	store.pages[11] = oldTail
	_, err = bm.PlanReclaim(ref)
	require.Error(t, err)
}
