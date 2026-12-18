package manager

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Each private collector owns one logical vote here. The WAL encoding and
// actual durability fences are exercised by TestPointChainSlidingDepth.
func readyPointBatches(n int) []*unifiedBatch {
	tm := &TransactionManager{}
	batches := make([]*unifiedBatch, n)
	for i := range batches {
		id := int64(i + 1)
		row := ClusteredUndo{Tx: id, LSN: uint64(id), Table: "app.t", Key: []byte("k"), Before: []byte{byte(i)}, After: []byte{byte(i + 1)}}
		ticket := &commitTicket{tx: &Transaction{ID: id}, write: &pointWrite{row: row}}
		b := &unifiedBatch{tm: tm, tickets: []*commitTicket{ticket}, payload: []byte{1, 0, 0, 0, byte(i)}}
		b.highUndo = row.LSN
		batches[i] = b
		if i > 0 {
			prev := batches[i-1].tickets[0]
			p := newPointHandoff(prev.tx.ID, row.Table, row.address(), prev.write)
			p.nextBatch, p.ready = true, b
			prev.offer, ticket.tx.parent = p, p
		}
	}
	return batches
}

func TestPointChainCoalesceStopsAtBoundary(t *testing.T) {
	for name, breakChain := range map[string]func(*commitTicket){
		"late":            func(c *commitTicket) { c.tx.parent.ready = nil },
		"wrong key":       func(c *commitTicket) { c.write.row.Key = []byte("other") },
		"wrong epoch":     func(c *commitTicket) { c.write.row.Epoch++ },
		"wrong version":   func(c *commitTicket) { c.write.row.Before = []byte{42} },
		"old undo":        func(c *commitTicket) { c.write.row.LSN-- },
		"different owner": func(c *commitTicket) { c.tx.parent.owner++ },
		"not a batch":     func(c *commitTicket) { c.tx.parent.nextBatch = false },
		"too many members": func(c *commitTicket) {
			b := c.tx.parent.ready
			b.tickets = make([]*commitTicket, maxUnifiedMembers-1)
			b.tickets[0] = c
		},
		"too many bytes": func(c *commitTicket) {
			c.tx.parent.ready.payload = make([]byte, maxUnifiedBody-unifiedImageBudget-1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := readyPointBatches(4)
			breakChain(a[2].tickets[0])
			frame := a[0].coalesceReady()
			require.Len(t, frame.parts, 2)
			require.Nil(t, frame.payload, "avoid a second copy of the joined payload")
			require.Equal(t, []byte{2, 0, 0, 0, 0, 1}, frame.appendPayload(nil))
			require.EqualValues(t, 2, frame.highUndo)
			require.True(t, a[1].taken)
			require.False(t, a[2].taken)
			require.False(t, a[3].taken)
			// Before a physical append, the leader can still fall back to its
			// original chain and each successor can submit its own payload.
			require.Nil(t, a[0].tickets[0].combined)
			require.False(t, a[1].tickets[0].delegated)
			require.Same(t, a[0], a[0].coalesceReady())
			require.Equal(t, []byte{1, 0, 0, 0, 1}, a[1].payload)
			frame.ownCompletion()
			require.True(t, a[1].tickets[0].delegated)
			require.False(t, a[2].tickets[0].delegated)
		})
	}
}

func TestPointChainCoalesceBounded(t *testing.T) {
	a := readyPointBatches(maxPointDepth + 1)
	require.Len(t, a[0].coalesceReady().parts, maxPointDepth)
	require.False(t, a[maxPointDepth].taken)
	a = readyPointBatches(2)
	a[1].payload = make([]byte, maxUnifiedBody-unifiedImageBudget-1)
	frame := a[0].coalesceReady()
	require.Equal(t, maxUnifiedBody-unifiedImageBudget, frame.payloadSize())
	require.Len(t, frame.appendPayload(nil), frame.payloadSize())
}

func TestPointChainCoalesceSplitFallback(t *testing.T) {
	tm, idx, a, dir := unifiedFixture(t)
	r := tm.redoManager
	require.NoError(t, r.ConfigureGroupCommit(time.Second, 2))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Both values fit individually, but the merged final image cannot
	// share the original leaf with this second record.
	final := bytes.Repeat([]byte{'x'}, idx.capacity()/2)
	require.NoError(t, a.Insert(ctx, "k0001", final))
	r.pages.reserve.avgNS.Store(int64(time.Second))
	k := KeyRange{Opaque: "=k0000"}
	ctx = WithPointCommit(ctx, "app.t", k, "k0000", func() bool { return true })
	started, release := make(chan struct{}), make(chan struct{})
	r.pages.syncFile = func(f *os.File) error {
		select {
		case <-started:
		default:
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return f.Sync()
	}
	var tx [6]*Transaction
	var wait [6]<-chan error
	for i := range tx {
		tr, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
		require.NoError(t, err)
		tx[i] = tr
		writer := tm.WithPointWriter(ctx, tr)
		if i == 0 {
			require.NoError(t, tm.LockKeyRange(writer, tr.ID, "app.t", k, true))
		} else {
			wait[i] = enqueueRange(WithPointPreparation(writer, func() {}), tm, tr, k, true)
			awaitRangeEdge(t, tm, tr, tx[i-1])
		}
	}
	ack := make(chan error, len(tx))
	for i, tr := range tx {
		if i == 2 {
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("missing initial sync")
			}
		}
		if i != 0 {
			select {
			case err := <-wait[i]:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatalf("missing grant %d", i)
			}
		}
		value := []byte{byte(i + 1)}
		if i == len(tx)-1 {
			value = final
		}
		require.NoError(t, tm.ReplaceClustered(tm.WithPointWriter(ctx, tr), tr, "app.t", a, "k0000", value, nil))
		go func() { ack <- tm.Commit(tr) }()
	}
	require.Eventually(t, func() bool { return tm.HotPipelineStats().OverlapPrepared == 4 }, time.Second, time.Millisecond)
	require.Empty(t, ack)
	close(release)
	for range tx {
		select {
		case err := <-ack:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("missing independent completion")
		}
	}
	require.Zero(t, tm.HotPipelineStats().CoalescedFrames)
	require.EqualValues(t, 4, r.GetStats().UnifiedTransactions)
	require.EqualValues(t, 3, tm.HotPipelineStats().SharedPointFences)
	require.NoError(t, tm.Close())
	recovered := openPageRedo(t, dir)
	for _, tr := range tx {
		require.True(t, recovered.recoveredCommits[tr.ID])
	}
	require.NoError(t, idx.storageManager.BindPageRedo(recovered))
	require.NoError(t, idx.LoadFromStorage(ctx))
	got, err := a.currentImage(ctx, []byte("k0000"))
	require.NoError(t, err)
	require.Equal(t, final, got)
}
