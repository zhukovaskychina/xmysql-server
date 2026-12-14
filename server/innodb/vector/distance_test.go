package vector

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDistanceMetrics(t *testing.T) {
	a, _ := ParseString("[1,0,0]")
	b, _ := ParseString("[0,1,0]")
	l2, _ := Distance(a, b, L2)
	require.InDelta(t, math.Sqrt2, l2, 1e-6)
	dot, _ := Distance(a, b, Dot)
	require.InDelta(t, 0, dot, 1e-6)
	cos, _ := Distance(a, b, Cosine)
	require.InDelta(t, 1, cos, 1e-6)
}

func TestCosineZeroNorm(t *testing.T) {
	z, _ := ParseString("[0,0,0]")
	_, err := Distance(z, z, Cosine)
	require.ErrorIs(t, err, ErrZeroNorm)
}

func TestDistanceDimMismatch(t *testing.T) {
	a, _ := ParseString("[1,2]")
	b, _ := ParseString("[1,2,3]")
	_, err := Distance(a, b, L2)
	require.ErrorIs(t, err, ErrDimMismatch)
}
