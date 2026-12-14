package vector

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	// MaxDimensions is the MySQL 9 upper bound for VECTOR(N).
	MaxDimensions = 16383
	// DefaultDimensions applies when VECTOR is declared without a length.
	DefaultDimensions = 2048
)

var (
	ErrInvalidFormat = errors.New("invalid vector format")
	ErrDimOutOfRange = errors.New("vector dimension out of range")
)

// ParseString decodes a JSON array such as "[1.5, -2, 0]" into the
// little-endian float32 representation stored on disk.
func ParseString(s string) ([]byte, error) {
	var values []float64
	if err := json.Unmarshal([]byte(strings.TrimSpace(s)), &values); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidFormat, err)
	}
	if len(values) == 0 || len(values) > MaxDimensions {
		return nil, fmt.Errorf("%w: dimension %d", ErrDimOutOfRange, len(values))
	}
	out := make([]byte, 4*len(values))
	for i, value := range values {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, fmt.Errorf("%w: non-finite element at %d", ErrInvalidFormat, i)
		}
		encoded := float32(value)
		if math.IsInf(float64(encoded), 0) {
			return nil, fmt.Errorf("%w: element %d overflows float32", ErrInvalidFormat, i)
		}
		binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(encoded))
	}
	return out, nil
}

// FormatString renders a vector using the shortest representation that
// reads back to the same float32 values.
func FormatString(v []byte) (string, error) {
	if err := Validate(v); err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteByte('[')
	for i := 0; i < len(v); i += 4 {
		if i > 0 {
			b.WriteByte(',')
		}
		f := math.Float32frombits(binary.LittleEndian.Uint32(v[i:]))
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			return "", fmt.Errorf("%w: non-finite element at %d", ErrInvalidFormat, i/4)
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String(), nil
}

// Dimension returns the number of elements in a valid vector. Invalid
// byte lengths are truncated; call Validate to reject them.
func Dimension(v []byte) int {
	return len(v) / 4
}

func Validate(v []byte) error {
	if len(v)%4 != 0 {
		return fmt.Errorf("%w: %d bytes is not a multiple of 4", ErrInvalidFormat, len(v))
	}
	dim := len(v) / 4
	if dim == 0 || dim > MaxDimensions {
		return fmt.Errorf("%w: dimension %d", ErrDimOutOfRange, dim)
	}
	return nil
}
