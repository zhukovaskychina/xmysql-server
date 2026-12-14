package vectorindex

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

func TestMetaPageRoundTrip(t *testing.T) {
	m := Meta{Dim: 3, Metric: vector.Cosine, M: 16, M0: 32, EfConstruction: 64, MaxLevel: 16, EntryNode: 7, EntryLevel: 3, NodeCount: 100}
	got, err := DecodeMetaPage(EncodeMetaPage(m))
	require.NoError(t, err)
	require.Equal(t, m, got)
}

func TestElementPageRoundTrip(t *testing.T) {
	e := Element{NodeID: 1, LocatorPage: 2, LocatorSlot: 3, KeyLen: 8, Level: 2, Vector: bytes.Repeat([]byte{1}, 12), Level0: []uint32{4, 5}}
	got, err := DecodeElementPage(EncodeElementPage([]Element{e}))
	require.NoError(t, err)
	require.Equal(t, []Element{e}, got)
}

func TestCorruptPageChecksum(t *testing.T) {
	page := EncodeMetaPage(Meta{Dim: 3, Metric: vector.L2, M: 16, M0: 32})
	page[100] ^= 0xFF
	_, err := DecodeMetaPage(page)
	require.Error(t, err)
}

func TestLocatorPageRoundTrip(t *testing.T) {
	locators := []Locator{{Key: []byte("pk-1")}, {Key: []byte("pk-2")}}
	got, err := DecodeLocatorPage(EncodeLocatorPage(locators))
	require.NoError(t, err)
	require.Equal(t, locators, got)
}

func TestNeighborPageRoundTrip(t *testing.T) {
	neighbors := []Neighbor{
		{NodeID: 1, Levels: [][]uint32{{2, 3}, {4}}},
		{NodeID: 2, Levels: nil},
	}
	got, err := DecodeNeighborPage(EncodeNeighborPage(neighbors))
	require.NoError(t, err)
	require.Equal(t, neighbors, got)
}
