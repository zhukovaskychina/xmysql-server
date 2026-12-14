package basic

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOffPageRefRoundTrip(t *testing.T) {
	ref := OffPageRef{SpaceID: 7, PageNo: 42, Offset: 128, Length: 6144}
	got, err := OffPageRefFromBytes(ref.Bytes())
	require.NoError(t, err)
	require.Equal(t, ref, got)
}
