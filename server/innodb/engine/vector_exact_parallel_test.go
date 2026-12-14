package engine

import (
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/vector"
)

func TestExactTopKParallelMatchesSerial(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	rows := randomRows(t, rng, 20000, 32)
	query := randomVector(t, rng, 32)
	serial := exactTopK(rows, query, 10, vector.L2)
	parallel := exactTopKParallel(rows, query, 10, vector.L2, 4)
	require.Equal(t, serial, parallel)
}
