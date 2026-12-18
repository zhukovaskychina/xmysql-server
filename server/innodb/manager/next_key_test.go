package manager

import (
	"bytes"
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestUndoRangeNextCompatibility(t *testing.T) {
	gap := KeyRange{Low: 3, High: 29, Mode: LOCK_MODE_GAP}
	insert := KeyRange{Low: 9, High: 9, Mode: LOCK_MODE_INSERT_INTENTION, Mutation: true}
	record := KeyRange{Low: 9, High: 9}
	next := KeyRange{Low: 9, High: 9, Mode: LOCK_MODE_NEXT_KEY}
	for _, tt := range []struct {
		a, b  KeyRange
		block bool
	}{
		{gap, gap, false}, {gap, record, false}, {gap, insert, true}, {next, next, false},
		{next, record, true}, {next, insert, true}, {record, insert, true}, {gap, next, false},
		{gap, KeyRange{Low: 30, High: 30, Mode: LOCK_MODE_INSERT_INTENTION, Mutation: true}, false},
		{insert, KeyRange{Low: 10, High: 10, Mode: LOCK_MODE_INSERT_INTENTION, Mutation: true}, false},
	} {
		require.Equal(t, tt.block, tt.a.overlaps(tt.b), "%+v", tt)
		require.Equal(t, tt.block, tt.b.overlaps(tt.a), "%+v", tt)
	}
}

func TestUndoRangeNextInvalidRecovery(t *testing.T) {
	tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
	require.NoError(t, err)
	defer tm.Close()
	locks := []XAKeyRange{{Table: "app.t", Mode: LOCK_MODE_GAP, Low: 1, High: 5, Exclusive: true}, {Table: "app.t", Mode: LockMode(999)}}
	require.Error(t, tm.RecoverXAWithRanges(77, locks, true))
	require.Nil(t, tm.GetTransaction(77))
	require.Empty(t, tm.XARanges(77))
	locks[1] = XAKeyRange{Table: "app.t", Mode: LOCK_MODE_INSERT_INTENTION, Mutation: true, Exclusive: true, Low: 10, High: 10}
	require.NoError(t, tm.RecoverXAWithRanges(77, locks, true))
	conflicting := []XAKeyRange{{Table: "app.t", Mode: LOCK_MODE_GAP, Low: 20, High: 30}, {Table: "app.t", Mode: LOCK_MODE_GAP, Low: 9, High: 19}}
	require.Error(t, tm.RecoverXAWithRanges(78, conflicting, true))
	require.Nil(t, tm.GetTransaction(78))
	require.Empty(t, tm.XARanges(78))
	restored := tm.XARanges(77)
	require.Len(t, restored, 2)
	require.ElementsMatch(t, []LockMode{LOCK_MODE_GAP, LOCK_MODE_INSERT_INTENTION}, []LockMode{restored[0].Mode, restored[1].Mode})
}

func TestUndoRangeNextNeighborScan(t *testing.T) {
	ctx := context.Background()
	a, _ := routingFixture(t, 0)
	for i := 0; i < 80; i++ {
		require.NoError(t, a.Insert(ctx, []byte(fmt.Sprintf("%03d", i*2)), bytes.Repeat([]byte{1}, 2000)))
	}
	calls := 0
	decode := func(b []byte) (string, error) { calls++; return string(b), nil }
	b, err := a.IndexNeighbors(ctx, nil, nil, []byte("100"), "100", "100", decode)
	require.NoError(t, err)
	require.True(t, b.Exact)
	require.Zero(t, calls)
	b, err = a.IndexNeighbors(ctx, nil, nil, nil, "043", "111", decode)
	require.NoError(t, err)
	require.Equal(t, IndexNeighbors{Before: "042", After: "112"}, b)
	require.Equal(t, 80, calls)
}
