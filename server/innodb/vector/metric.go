package vector

import (
	"fmt"
	"strings"
)

type Metric uint8

const (
	L2 Metric = iota + 1
	Cosine
	Dot
	L1
)

// ParseMetric maps SQL metric names to the distance kernel to use.
func ParseMetric(s string) (Metric, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "EUCLIDEAN", "L2":
		return L2, nil
	case "COSINE":
		return Cosine, nil
	case "DOT", "INNER_PRODUCT":
		return Dot, nil
	case "L1", "MANHATTAN":
		return L1, nil
	default:
		return 0, fmt.Errorf("%w: unknown metric %q", ErrInvalidFormat, s)
	}
}
