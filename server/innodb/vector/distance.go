package vector

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

var (
	ErrDimMismatch = errors.New("vector dimension mismatch")
	ErrZeroNorm    = errors.New("cosine distance undefined for zero vector")
)

// Distance returns the ordering distance between a and b: smaller means
// more similar. Dot distance is negated so it follows the same rule.
func Distance(a, b []byte, m Metric) (float64, error) {
	if err := Validate(a); err != nil {
		return 0, err
	}
	if err := Validate(b); err != nil {
		return 0, err
	}
	if len(a) != len(b) {
		return 0, fmt.Errorf("%w: %d vs %d", ErrDimMismatch, Dimension(a), Dimension(b))
	}

	dim := len(a) / 4
	switch m {
	case L2:
		var sum float64
		for i := 0; i < dim; i++ {
			d := float64(readFloat32(a, i) - readFloat32(b, i))
			sum += d * d
		}
		return math.Sqrt(sum), nil
	case Cosine:
		var dot, normA, normB float64
		for i := 0; i < dim; i++ {
			x, y := float64(readFloat32(a, i)), float64(readFloat32(b, i))
			dot += x * y
			normA += x * x
			normB += y * y
		}
		if normA == 0 || normB == 0 {
			return 0, ErrZeroNorm
		}
		return 1 - dot/(math.Sqrt(normA)*math.Sqrt(normB)), nil
	case Dot:
		var dot float64
		for i := 0; i < dim; i++ {
			dot += float64(readFloat32(a, i)) * float64(readFloat32(b, i))
		}
		return -dot, nil
	case L1:
		var sum float64
		for i := 0; i < dim; i++ {
			sum += math.Abs(float64(readFloat32(a, i) - readFloat32(b, i)))
		}
		return sum, nil
	default:
		return 0, fmt.Errorf("%w: unknown metric %d", ErrInvalidFormat, m)
	}
}

func readFloat32(v []byte, i int) float32 {
	return math.Float32frombits(binary.LittleEndian.Uint32(v[i*4:]))
}
