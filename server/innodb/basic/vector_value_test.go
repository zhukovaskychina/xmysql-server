package basic

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVectorBasicValue(t *testing.T) {
	v := NewVector([]byte{0, 0, 0x80, 0x3f})
	require.Equal(t, ValueTypeVector, v.Type())
	require.True(t, v.Type().IsBinary())
	require.Equal(t, []byte{0, 0, 0x80, 0x3f}, v.Bytes())
}
