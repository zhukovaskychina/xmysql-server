package manager

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPersistentTreeSortedBatch(t *testing.T) {
	a, idx := routingFixture(t, 5)
	ctx := context.Background()
	rs := make([]IndexRecord, 1000)
	for i := range rs {
		rs[i] = IndexRecord{Key: []byte(fmt.Sprintf("k%04d", i+5)), Value: make([]byte, 120)}
	}
	require.Error(t, a.AppendSortedBase(ctx, append(rs, rs[0])))
	require.Error(t, a.AppendSortedBase(ctx, []IndexRecord{{Key: []byte("k0004")}}))
	require.EqualValues(t, 5, idx.metadata.RecordCount)
	require.NoError(t, a.AppendSortedBase(ctx, rs))
	require.Error(t, a.AppendSortedBase(ctx, rs))
	rs[0].Key[0] = 'z'
	require.NoError(t, a.CheckConsistency(ctx))
	rows, err := a.FullScan(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1005)
	require.Equal(t, "k0005", string(rows[5].GetPrimaryKey().Bytes()))
}
