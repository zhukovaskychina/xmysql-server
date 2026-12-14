package vector

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVectorStringRoundTrip(t *testing.T) {
	v, err := ParseString("[1.5, -2, 0]")
	require.NoError(t, err)
	require.Equal(t, 12, len(v))
	s, err := FormatString(v)
	require.NoError(t, err)
	require.Equal(t, "[1.5,-2,0]", s)
}

func TestVectorStringRejectsInvalid(t *testing.T) {
	for _, s := range []string{"", "1,2", "[1,]", "[NaN]", "[1e999]"} {
		_, err := ParseString(s)
		require.ErrorIs(t, err, ErrInvalidFormat, s)
	}
}
