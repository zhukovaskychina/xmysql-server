package manager

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPointAdaptiveDepth(t *testing.T) {
	ms := time.Millisecond
	require.Equal(t, 1, pointDepthLimit(1, 10, 2, ms, 2*ms, 0, false))
	require.Equal(t, 2, pointDepthLimit(1, 10, 2, 3*ms, 2*ms, 0, false))
	require.Equal(t, 4, pointDepthLimit(1, 10, 2, 9*ms, 2*ms, 0, false))
	require.Equal(t, 1, pointDepthLimit(1, 1, 2, 9*ms, 2*ms, 0, false))
	require.Equal(t, 2, pointDepthLimit(1, 1, 2, 9*ms, 2*ms, ms, false))
	require.Equal(t, 1, pointDepthLimit(2, 10, 2, 9*ms, 2*ms, 0, true))
	require.Equal(t, 3, pointDepthLimit(2, 10, 2, ms, 2*ms, ms, false))
	require.Equal(t, 4, pointDepthLimit(4, 10, 2, time.Second, ms, ms, false))
}

func TestPointChainDepthIdentity(t *testing.T) {
	done := make(chan struct{})
	p := &pointPrefix{depth: 2}
	p.fences[0] = pointFence{tx: 12, lsn: 100, done: done}
	p.fences[1] = pointFence{tx: 7, lsn: 102, done: make(chan struct{})}
	require.True(t, p.permits(&rowLink{tx: 12, lsn: 100}))
	require.False(t, p.permits(&rowLink{tx: 12, lsn: 102}))
	close(done)
	next := p.live()
	require.Equal(t, 1, next.depth)
	require.False(t, next.permits(&rowLink{tx: 12, lsn: 100}))
	require.True(t, next.permits(&rowLink{tx: 7, lsn: 102}))
	require.Equal(t, 2, p.depth)
}

// Two gated syncs exercise the depth bound, sliding refill and a middle
// failure. The gates control ordering; elapsed time is not a test result.
func TestPointChainSlidingDepth(t *testing.T) {
	for _, scenario := range []string{"success", "failedTorn", "failedIntact"} {
		t.Run(scenario, func(t *testing.T) {
			fail := scenario != "success"
			tm, idx, a, dir := unifiedFixture(t)
			r := tm.redoManager
			require.NoError(t, r.ConfigureGroupCommit(time.Second, 2))
			r.pages.reserve.avgNS.Store(int64(time.Second))
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			key := KeyRange{Opaque: "=k0000"}
			ctx = WithPointCommit(ctx, "app.t", key, "k0000", func() bool { return true })
			started := make(chan int, 8)
			release := make(chan struct{})
			fault := errors.New("second sync failed")
			syncs := 0
			r.pages.syncFile = func(f *os.File) error {
				syncs++
				started <- syncs
				if syncs <= 2 {
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if fail && syncs == 2 {
					return fault
				}
				return f.Sync()
			}
			const n = 12
			var tx [n]*Transaction
			var writers [n]context.Context
			var wait [n]<-chan error
			var ack [n]chan error
			enqueue := func(i int) {
				tr, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
				require.NoError(t, err)
				tx[i] = tr
				tr.CommitMetadata = []byte(fmt.Sprintf("decision-%02d", i))
				writers[i] = tm.WithPointWriter(ctx, tr)
				if i == 0 {
					require.NoError(t, tm.LockKeyRange(writers[i], tr.ID, "app.t", key, true))
				} else {
					wait[i] = enqueueRange(WithPointPreparation(writers[i], func() {}), tm, tr, key, true)
					awaitRangeEdge(t, tm, tr, tx[i-1])
				}
			}
			initial := n
			if !fail {
				initial = 5
			}
			for i := 0; i < initial; i++ {
				enqueue(i)
			}
			update := func(i int) {
				t.Helper()
				if i > 0 {
					select {
					case err := <-wait[i]:
						require.NoError(t, err)
					case <-time.After(2 * time.Second):
						t.Fatalf("writer %d waiting for earlier batch", i+1)
					}
					rec := a.privatePoint(writers[i], map[string]struct{}{"k0000": {}})
					require.NotNil(t, rec)
					require.Equal(t, fmt.Sprint(i), string(rec.Value))
				}
				require.NoError(t, tm.ReplaceClustered(writers[i], tx[i], "app.t", a, "k0000", []byte(fmt.Sprint(i+1)), nil))
				ack[i] = make(chan error, 1)
				go func() { ack[i] <- tm.Commit(tx[i]) }()
			}
			syncStarted := func(want int) {
				t.Helper()
				select {
				case got := <-started:
					require.Equal(t, want, got)
				case <-ctx.Done():
					t.Fatal("missing sync")
				}
			}
			result := func(i int) {
				t.Helper()
				select {
				case err := <-ack[i]:
					if fail && i >= 2 {
						require.ErrorIs(t, err, fault)
					} else {
						require.NoError(t, err)
					}
				case <-ctx.Done():
					t.Fatalf("missing result %d", i)
				}
			}
			update(0)
			update(1)
			syncStarted(1)
			for i := 2; i < 10; i++ {
				if !fail && i == 4 {
					require.Eventually(t, func() bool { return tm.HotPipelineStats().OverlapPrepared == 2 }, time.Second, time.Millisecond)
					// New arrivals fill a batch while its parent is already
					// encoded. Undo pressure prevents deeper speculation.
					tm.undoManager.SetHistoryBudget(1)
					enqueue(5)
					enqueue(6)
					require.Empty(t, wait[4])
					require.EqualValues(t, 1, tm.HotPipelineStats().OverlapHandoffs)
					require.EqualValues(t, 1, tm.HotPipelineStats().PointDepthLimit)
					tm.undoManager.SetHistoryBudget(0)
					for j := 7; j < n; j++ {
						enqueue(j)
					}
				}
				update(i)
			}
			require.Eventually(t, func() bool { return tm.HotPipelineStats().OverlapPrepared == 8 }, time.Second, time.Millisecond)
			require.EqualValues(t, 4, tm.HotPipelineStats().PointDepthPeak)
			require.Empty(t, wait[10])
			require.Empty(t, started)
			for i := 0; i < 10; i++ {
				require.Empty(t, ack[i])
			}
			for i := 2; i < 10; i++ {
				require.Empty(t, tm.undoManager.GetLogs(tx[i].ID))
			}
			r.pages.mu.Lock()
			firstEnd := r.pages.size
			r.pages.mu.Unlock()
			release <- struct{}{}
			syncStarted(2)
			// Four consecutive private batches were ready at the first
			// fence. Check the actual UPD1 decisions before its sync returns.
			r.pages.mu.Lock()
			decisions := r.pages.pending[len(r.pages.pending)-1].commits
			r.pages.mu.Unlock()
			require.Len(t, decisions, 8)
			for i, d := range decisions {
				require.Equal(t, tx[i+2].ID, d.id)
				require.Equal(t, tx[i+2].CommitMetadata, d.metadata)
			}
			result(0)
			result(1)
			// A read view opened during the combined sync must see only
			// the first frame, even after both subsequent frames publish.
			view := tm.OpenReadView(0)
			checkView := func() {
				t.Helper()
				rows, err := tm.undoManager.InvisiblePoint("app.t", view, 0, a, "k0000")
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.Equal(t, "2", string(rows[0].Before))
			}
			checkView()
			update(10)
			update(11)
			require.Eventually(t, func() bool { return tm.HotPipelineStats().OverlapPrepared == 10 }, time.Second, time.Millisecond)
			for i := 2; i < n; i++ {
				require.Empty(t, ack[i])
			}
			require.EqualValues(t, 2, r.GetStats().UnifiedTransactions)
			require.Empty(t, started)
			restartDir := dir
			want := n
			if scenario == "failedIntact" {
				// A failed sync is ambiguous: the complete frame may have
				// survived. All eight decisions and the final image must replay.
				want = 10
			}
			if scenario == "failedTorn" {
				want = 2
				// Simulate a crash which preserved the complete first frame
				// and one complete logical batch within the second frame.
				restartDir = t.TempDir()
				for _, name := range []string{"mtr.wal", "mtr.wal.00", "redo.log"} {
					data, err := os.ReadFile(filepath.Join(dir, name))
					require.NoError(t, err)
					if name == "mtr.wal.00" {
						require.Equal(t, "UPD1", string(data[firstEnd:firstEnd+4]))
						body := int(firstEnd) + frameHeader + int(pageField(data[int(firstEnd):], 24))
						cut := body + 8 + int(pageField(data, body))
						for range 2 {
							cut += unifiedMemberHeader + int(pageField(data, cut+32)) + int(pageField(data, cut+36))
						}
						data = data[:cut]
					}
					require.NoError(t, os.WriteFile(filepath.Join(restartDir, name), data, 0600))
				}
			}
			release <- struct{}{}
			for i := 2; i < n; i++ {
				result(i)
			}
			if !fail {
				checkView()
			}
			tm.undoManager.ReleaseView(view)
			require.Zero(t, tm.RangeLockStats().Timeouts)
			stats := tm.HotPipelineStats()
			if fail {
				require.Zero(t, stats.CoalescedFrames)
				require.Zero(t, stats.CoalescedBatches)
				require.Zero(t, stats.CoalescedTransactions)
				require.Equal(t, 2, syncs)
				require.ErrorIs(t, tm.PointCommitError(), fault)
				_ = tm.Close()
			} else {
				require.EqualValues(t, 1, stats.CoalescedFrames)
				require.EqualValues(t, 4, stats.CoalescedBatches)
				require.EqualValues(t, 8, stats.CoalescedTransactions)
				require.EqualValues(t, 3, r.GetStats().UnifiedGroups)
				require.EqualValues(t, 3, r.GetStats().PageSyncs)
				require.EqualValues(t, 0, r.GetStats().TransactionSyncs)
				require.EqualValues(t, 6, tm.HotPipelineStats().SharedPointFences)
				require.EqualValues(t, 2, tm.HotPipelineStats().MaxPointChain)
				require.EqualValues(t, n, r.GetStats().UnifiedTransactions)
				require.Empty(t, tm.GetActiveTransactionIDs())
				require.NoError(t, tm.Close())
			}
			recovered := openPageRedo(t, restartDir)
			for i, tr := range tx {
				require.Equal(t, i < want, recovered.recoveredCommits[tr.ID])
			}
			require.NoError(t, idx.storageManager.BindPageRedo(recovered))
			require.NoError(t, idx.LoadFromStorage(ctx))
			got, err := a.currentImage(ctx, []byte("k0000"))
			require.NoError(t, err)
			require.Equal(t, fmt.Sprint(want), string(got))
		})
	}
}
