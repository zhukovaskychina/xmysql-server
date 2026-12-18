package manager

import (
	"errors"
	"sync"
	"time"

	"github.com/stretchr/testify/require"
	"testing"
)

func TestRedoPipelineDurableBoundary(t *testing.T) {
	r, err := NewRedoLogManager(t.TempDir(), 16)
	require.NoError(t, err)
	defer r.Close()
	marker := func(id int64) uint64 {
		lsn, err := r.Append(&RedoLogEntry{TrxID: id, Type: LOG_TYPE_TXN_COMMIT, Data: []byte("replica")})
		require.NoError(t, err)
		return lsn
	}
	first := marker(21)
	second := marker(22)
	check := func(id int64, want bool) {
		got, err := r.HasCommittedTransaction(id)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	check(21, false)
	require.NoError(t, r.Flush(first))
	check(21, true)
	check(22, false)
	require.NoError(t, r.Flush(second))
	check(22, true)
}

func TestRedoPipelineOverlapAndDurablePrefix(t *testing.T) {
	tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
	require.NoError(t, err)
	defer tm.Close()
	r := tm.redoManager
	entered := make(chan struct{}, 4)
	resume := make(chan struct{})
	defer close(resume)
	r.pipeline.syncFile = func() error {
		entered <- struct{}{}
		<-resume
		return r.logFile.Sync()
	}
	waitSync := func() {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("no fsync")
		}
	}
	begin := func() *Transaction {
		tx, err := tm.Begin(false, TRX_ISO_REPEATABLE_READ)
		require.NoError(t, err)
		return tx
	}
	a := begin()
	first := make(chan error, 1)
	go func() { first <- tm.Commit(a) }()
	waitSync()
	require.ErrorIs(t, tm.Rollback(a), ErrInvalidTrxState)
	require.ErrorIs(t, tm.Commit(a), ErrInvalidTrxState)
	require.ErrorIs(t, tm.Savepoint(a, "busy"), ErrInvalidTrxState)
	b := begin()
	require.False(t, b.ReadView.IsVisible(uint64(a.ID)))
	initial := r.GetStats().TransactionWrittenLSN
	second := make(chan error, 1)
	go func() { second <- tm.Commit(b) }()
	require.Eventually(t, func() bool { return r.GetStats().TransactionWrittenLSN > initial }, 3*time.Second, time.Millisecond)
	require.Zero(t, r.GetStats().TransactionDurableLSN)
	resume <- struct{}{}
	require.NoError(t, <-first)
	waitSync()
	require.Equal(t, initial, r.GetStats().TransactionDurableLSN)
	for _, trx := range []*Transaction{a, b} {
		seen, err := r.HasCommittedTransaction(trx.ID)
		require.NoError(t, err)
		require.Equal(t, trx == a, seen)
	}
	require.Contains(t, tm.GetActiveTransactionIDs(), uint64(b.ID))
	resume <- struct{}{}
	require.NoError(t, <-second)
	require.Empty(t, tm.GetActiveTransactionIDs())
	require.Equal(t, r.GetStats().TransactionWrittenLSN, r.GetStats().TransactionDurableLSN)
}

func TestRedoPipelineConcurrentCommitAndDrain(t *testing.T) {
	dir := t.TempDir()
	tm, err := NewTransactionManager(dir, t.TempDir())
	require.NoError(t, err)
	defer tm.Close()
	r := tm.redoManager
	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var once sync.Once
	r.pipeline.syncFile = func() error {
		once.Do(func() { close(entered); <-release })
		return r.logFile.Sync()
	}
	const n = 48
	commits := make(chan error, n)
	ids := make([]int64, 0, n)
	for i := range n {
		tx, err := tm.Begin(false, TRX_ISO_READ_COMMITTED)
		require.NoError(t, err)
		tx.RedoLogs = []RedoLogEntry{{TrxID: tx.ID, Type: LOG_TYPE_INSERT, Data: []byte{byte(i)}}}
		ids = append(ids, tx.ID)
		go func() { commits <- tm.Commit(tx) }()
		if i == 0 {
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatal("missing sync")
			}
		}
	}
	require.Eventually(t, func() bool { return r.GetStats().CurrentLSN >= 1+2*n }, 3*time.Second, time.Millisecond)
	drained := make(chan struct{})
	go func() { tm.DrainTransactions(); close(drained) }()
	require.Eventually(t, func() bool { tm.mu.RLock(); defer tm.mu.RUnlock(); return tm.draining }, time.Second, time.Millisecond)
	select {
	case <-drained:
		t.Fatal("drained before sync")
	default:
	}
	unblock()
	for range n {
		require.NoError(t, <-commits)
	}
	<-drained
	stats := r.GetStats()
	require.Less(t, stats.TransactionSyncs, uint64(n))
	require.Equal(t, stats.CurrentLSN, stats.TransactionDurableLSN)
	require.NoError(t, tm.Close())
	reopened, err := NewRedoLogManager(dir, 16)
	require.NoError(t, err)
	defer reopened.Close()
	require.Equal(t, stats.TransactionDurableLSN, reopened.GetStats().TransactionDurableLSN)
	for _, id := range ids {
		ok, err := reopened.HasCommittedTransaction(id)
		require.NoError(t, err)
		require.True(t, ok)
	}
}

func TestRedoPipelineSyncFailureStopsAcknowledgements(t *testing.T) {
	r, err := NewRedoLogManager(t.TempDir(), 100)
	require.NoError(t, err)
	failure := errors.New("sync injection")
	r.pipeline.syncFile = func() error { return failure }
	lsn, err := r.Append(&RedoLogEntry{TrxID: 77, Type: LOG_TYPE_TXN_COMMIT})
	require.NoError(t, err)
	require.ErrorIs(t, r.Flush(lsn), failure)
	require.Zero(t, r.GetStats().TransactionDurableLSN)
	committed, err := r.HasCommittedTransaction(77)
	require.NoError(t, err)
	require.False(t, committed)
	_, err = r.Append(&RedoLogEntry{TrxID: 78, Type: LOG_TYPE_TXN_COMMIT})
	require.ErrorIs(t, err, failure)
	require.ErrorIs(t, r.Checkpoint(), failure)
	require.ErrorIs(t, r.Close(), failure)
}

func TestLongTransactionMonitorRearm(t *testing.T) {
	tm, err := NewTransactionManager(t.TempDir(), t.TempDir())
	require.NoError(t, err)
	defer tm.Close()
	tx, err := tm.Begin(false, TRX_ISO_READ_COMMITTED)
	require.NoError(t, err)
	tm.SetLongTransactionConfig(&LongTransactionConfig{WarningThreshold: time.Millisecond, CheckInterval: 5 * time.Millisecond})
	select {
	case alert := <-tm.GetAlertChannel():
		require.Equal(t, tx.ID, alert.TrxID)
	case <-time.After(2 * time.Second):
		t.Fatal("updated monitor period not applied")
	}
	require.NoError(t, tm.Commit(tx))
}

func BenchmarkRedoPipelineCommit(b *testing.B) {
	for _, mode := range []string{"serial", "parallel"} {
		b.Run(mode, func(b *testing.B) {
			tm, err := NewTransactionManager(b.TempDir(), b.TempDir())
			require.NoError(b, err)
			defer tm.Close()
			commit := func() {
				tx, err := tm.Begin(false, TRX_ISO_READ_COMMITTED)
				if err == nil {
					err = tm.Commit(tx)
				}
				if err != nil {
					b.Error(err)
				}
			}
			b.ResetTimer()
			if mode == "serial" {
				for range b.N {
					commit()
				}
			} else {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						commit()
					}
				})
			}
			b.StopTimer()
			stats := tm.redoManager.GetStats()
			b.ReportMetric(float64(stats.TransactionWrites)/float64(b.N), "writes/txn")
			b.ReportMetric(float64(stats.TransactionSyncs)/float64(b.N), "syncs/txn")
		})
	}
}
