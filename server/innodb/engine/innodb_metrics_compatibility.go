package engine

import (
	"sort"
	"strings"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

const (
	compressionMetricPagesCompressed   = "compress_pages_compressed"
	compressionMetricPagesDecompressed = "compress_pages_decompressed"
)

func (e *XMySQLExecutor) recordTableHandleOpen(count int) {
	if e == nil || e.metricsRecorder == nil {
		return
	}
	e.metricsRecorder.RecordTableHandleOpen(count)
}

func (e *XMySQLExecutor) recordTableHandleClose(count int) {
	if e == nil || e.metricsRecorder == nil {
		return
	}
	e.metricsRecorder.RecordTableHandleClose(count)
}

func (e *XMySQLExecutor) innoDBRedoLogBytesWritten() int64 {
	if e == nil || e.txManager == nil {
		return 0
	}
	redo := e.txManager.GetRedoLogManager()
	if redo == nil {
		return 0
	}
	snapshot, err := redo.GetFileSnapshot()
	if err != nil || snapshot == nil || snapshot.SizeInBytes < 0 {
		return 0
	}
	return snapshot.SizeInBytes
}

func (e *XMySQLExecutor) innoDBUndoSlotsUsed() int64 {
	if e == nil || e.txManager == nil || e.txManager.GetUndoLogManager() == nil {
		return 0
	}
	stats := e.txManager.GetUndoLogManager().GetStats()
	if stats == nil || stats.ActiveTxns < 0 {
		return 0
	}
	return int64(stats.ActiveTxns)
}

// executeInformationSchemaInnoDBMetricsSelect exposes only metrics backed by
// live engine state. MySQL has a much larger metric registry; returning rows
// with invented zero counters would be less compatible than omitting metrics
// for which this engine has no authoritative source.
func (e *XMySQLExecutor) executeInformationSchemaInnoDBMetricsSelect(query string) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{
		"NAME", "SUBSYSTEM", "COUNT", "MAX_COUNT", "MIN_COUNT", "AVG_COUNT",
		"COUNT_RESET", "MAX_COUNT_RESET", "MIN_COUNT_RESET", "AVG_COUNT_RESET",
		"TIME_ENABLED", "TIME_DISABLED", "TIME_ELAPSED", "TIME_RESET", "STATUS", "TYPE", "COMMENT",
	})
	rows := make([][]interface{}, 0, 3)
	activeTransactions := 0
	if e != nil && e.txManager != nil {
		activeTransactions = len(e.txManager.GetActiveTransactionSnapshots())
	}
	waitEdges := make([]managerWaitEdgeSnapshot, 0)
	if e != nil {
		for _, edge := range e.performanceSchemaWaitEdges() {
			waitEdges = append(waitEdges, managerWaitEdgeSnapshot{durationMilliseconds: edge.WaitDuration.Milliseconds()})
		}
	}
	waitDurationMs := int64(0)
	for _, edge := range waitEdges {
		if edge.durationMilliseconds > 0 {
			waitDurationMs += edge.durationMilliseconds
		}
	}
	allCompletedWaits := []manager.WaitEdge(nil)
	if e != nil && e.lockManager != nil {
		allCompletedWaits = e.lockManager.WaitSummarySnapshot()
	}
	lockMetricBaseline := 0
	lockMetricResetBaseline := 0
	tableLockWaitBaseline := 0
	tableLockWaitResetBaseline := 0
	lockTimeoutBaseline := int64(0)
	lockTimeoutResetBaseline := int64(0)
	rwCommitBaseline := int64(0)
	rwCommitResetBaseline := int64(0)
	roCommitBaseline := int64(0)
	roCommitResetBaseline := int64(0)
	nlRoCommitBaseline := int64(0)
	nlRoCommitResetBaseline := int64(0)
	transactionAllocationBaseline := int64(0)
	transactionAllocationResetBaseline := int64(0)
	dmlCommitBaseline := int64(0)
	dmlCommitResetBaseline := int64(0)
	rollbackSavepointBaseline := int64(0)
	rollbackSavepointResetBaseline := int64(0)
	undoSlotsUsedBaseline := int64(0)
	undoSlotsUsedResetBaseline := int64(0)
	osLogBytesWrittenBaseline := int64(0)
	osLogBytesWrittenResetBaseline := int64(0)
	if e != nil {
		e.innodbMetricMu.RLock()
		lockMetricBaseline = e.innodbLockMetricBaseline
		lockMetricResetBaseline = e.innodbLockMetricResetBaseline
		tableLockWaitBaseline = e.innodbTableLockWaitBaseline
		tableLockWaitResetBaseline = e.innodbTableLockWaitResetBaseline
		lockTimeoutBaseline = e.innodbLockTimeoutBaseline
		lockTimeoutResetBaseline = e.innodbLockTimeoutResetBaseline
		rwCommitBaseline = e.innodbRWCommitBaseline
		rwCommitResetBaseline = e.innodbRWCommitResetBaseline
		roCommitBaseline = e.innodbROCommitBaseline
		roCommitResetBaseline = e.innodbROCommitResetBaseline
		nlRoCommitBaseline = e.innodbNLROCommitBaseline
		nlRoCommitResetBaseline = e.innodbNLROCommitResetBaseline
		transactionAllocationBaseline = e.innodbTransactionAllocationBaseline
		transactionAllocationResetBaseline = e.innodbTransactionAllocationResetBaseline
		dmlCommitBaseline = e.innodbDMLCommitBaseline
		dmlCommitResetBaseline = e.innodbDMLCommitResetBaseline
		rollbackSavepointBaseline = e.innodbRollbackSavepointBaseline
		rollbackSavepointResetBaseline = e.innodbRollbackSavepointResetBaseline
		undoSlotsUsedBaseline = e.innodbUndoSlotsUsedBaseline
		undoSlotsUsedResetBaseline = e.innodbUndoSlotsUsedResetBaseline
		osLogBytesWrittenBaseline = e.innodbOSLogBytesWrittenBaseline
		osLogBytesWrittenResetBaseline = e.innodbOSLogBytesWrittenResetBaseline
		e.innodbMetricMu.RUnlock()
	}
	completedWaits := waitEdgesAfterBaseline(allCompletedWaits, lockMetricBaseline)
	resetWaits := waitEdgesAfterBaseline(allCompletedWaits, lockMetricResetBaseline)
	completedLockWaits := int64(len(completedWaits))
	completedLockWaitTimeMs := int64(0)
	completedLockWaitMaxMs := int64(0)
	for _, edge := range completedWaits {
		waitMs := edge.WaitDuration.Milliseconds()
		completedLockWaitTimeMs += waitMs
		if waitMs > completedLockWaitMaxMs {
			completedLockWaitMaxMs = waitMs
		}
	}
	completedLockWaitAvgMs := int64(0)
	if completedLockWaits > 0 {
		completedLockWaitAvgMs = completedLockWaitTimeMs / completedLockWaits
	}
	tableLockWaits := 0
	if e != nil {
		tableLockWaits = len(e.getDDLCoordinator().MetadataLockWaitSummary())
	}
	lockTimeouts := int64(0)
	if e != nil && e.metricsRecorder != nil {
		lockTimeouts = e.metricsRecorder.LockTimeouts()
	}
	rwCommits := int64(0)
	roCommits := int64(0)
	nlRoCommits := int64(0)
	transactionAllocations := int64(0)
	dmlCommits := int64(0)
	rollbackSavepointCommits := int64(0)
	undoSlotsUsed := e.innoDBUndoSlotsUsed()
	if e != nil && e.metricsRecorder != nil {
		rwCommits, roCommits = e.metricsRecorder.TransactionCommitModeTotals()
		nlRoCommits = e.metricsRecorder.TransactionNonLockingReadOnlyCommitTotal()
		dmlCommits = e.metricsRecorder.TransactionDMLCommitTotal()
		rollbackSavepointCommits = e.metricsRecorder.TransactionRollbackSavepointTotal()
	}
	if e != nil && e.txManager != nil {
		transactionAllocations = e.txManager.GetTransactionAllocations()
	}
	activeRollbackMetricEnabled := e.isInnoDBMetricEnabled("trx_rollback_active")
	activeRollbackMetricCount := int64(0)
	activeRollbackMetricStatus := "disabled"
	if activeRollbackMetricEnabled && e.txManager != nil {
		activeRollbackMetricCount = e.txManager.GetActiveRollbacks()
		activeRollbackMetricStatus = "enabled"
	}
	transactionMetricEnabled := e.isInnoDBMetricEnabled("trx_active_transactions")
	transactionMetricCount := int64(0)
	transactionMetricStatus := "disabled"
	if transactionMetricEnabled {
		transactionMetricCount = int64(activeTransactions)
		transactionMetricStatus = "enabled"
	}
	lockWaitMetricEnabled := e.isInnoDBMetricEnabled("lock_row_lock_current_waits")
	lockWaitMetricCount := int64(0)
	lockWaitMetricStatus := "disabled"
	if lockWaitMetricEnabled {
		lockWaitMetricCount = int64(len(waitEdges))
		lockWaitMetricStatus = "enabled"
	}
	lockThreadsMetricEnabled := e.isInnoDBMetricEnabled("lock_threads_waiting")
	lockThreadsMetricCount := int64(0)
	lockThreadsMetricStatus := "disabled"
	if lockThreadsMetricEnabled {
		lockThreadsMetricCount = int64(len(waitEdges))
		lockThreadsMetricStatus = "enabled"
	}
	metrics := []innodbMetricRow{
		{name: "trx_active_transactions", subsystem: "transaction", count: transactionMetricCount, metricType: "counter", status: transactionMetricStatus, comment: "Number of active transactions"},
		{name: "trx_rollback_active", subsystem: "transaction", count: activeRollbackMetricCount, metricType: "counter", status: activeRollbackMetricStatus, comment: "Number of active rollback operations"},
		{name: "lock_waits_current", subsystem: "lock", count: int64(len(waitEdges)), metricType: "gauge", comment: "Current row-lock wait edges maintained by LockManager"},
		{name: "lock_wait_time_ms_current", subsystem: "lock", count: waitDurationMs, metricType: "gauge", comment: "Sum of current row-lock wait durations in milliseconds"},
		{name: "lock_row_lock_current_waits", subsystem: "lock", count: lockWaitMetricCount, metricType: "status_counter", status: lockWaitMetricStatus, comment: "Number of row locks currently being waited for"},
		{name: "lock_threads_waiting", subsystem: "lock", count: lockThreadsMetricCount, metricType: "status_counter", status: lockThreadsMetricStatus, comment: "Number of threads currently waiting for row locks"},
	}
	if e != nil && e.txManager != nil {
		s := e.txManager.RangeLockStats()
		if e.txManager.GetUndoLogManager() != nil && e.txManager.GetRedoLogManager() != nil {
			hot := e.txManager.HotPipelineStats()
			add := func(name string, value int64, kind, description string) {
				metrics = append(metrics, innodbMetricRow{name: "xmysql_hot_" + name, subsystem: "transaction", count: value, metricType: kind, status: "enabled", comment: description})
			}
			mem := e.txManager.GetUndoLogManager().HistoryMemory()
			add("undo_history_bytes", mem.Estimated, "gauge", "Estimated undo directory memory")
			add("undo_budget_bytes", mem.Budget, "gauge", "Soft undo directory memory budget")
			add("paired_flushes", int64(hot.PairedFlushes), "counter", "Batch windows shortened by the other WAL stream")
			wal := e.txManager.GetRedoLogManager().GetStats()
			add("unified_wal_groups", int64(wal.UnifiedGroups), "counter", "Durable point WAL frames including singleton commits")
			add("unified_wal_transactions", int64(wal.UnifiedTransactions), "counter", "Transaction decisions in durable point WAL frames")
			add("overlap_handoffs", int64(hot.OverlapHandoffs), "counter", "Point grants transferred while the previous unified frame awaited publication")
			add("overlap_prepared", int64(hot.OverlapPrepared), "counter", "Private updates encoded before the previous unified frame was published")
			add("coalesced_frames", int64(hot.CoalescedFrames), "counter", "Durable unified WAL frames containing multiple prepared batches of one row")
			add("coalesced_batches", int64(hot.CoalescedBatches), "counter", "Logical batches in durable multi-batch point frames")
			add("coalesced_transactions", int64(hot.CoalescedTransactions), "counter", "Transactions in durable multi-batch point frames")
			add("point_depth_limit", int64(hot.PointDepthLimit), "gauge", "Last adaptive target for same-row batches preparing ahead")
			add("point_depth_peak", int64(hot.PointDepthPeak), "gauge", "Largest number of outstanding predecessor batches at a handoff")
			add("shared_point_fences", int64(hot.SharedPointFences), "counter", "Same-row chains committed with a shared durability fence")
			add("shared_point_transactions", int64(hot.SharedPointTransactions), "counter", "Transactions in committed same-row chains")
			add("shared_undo_groups", int64(hot.SharedUndoGroups), "counter", "Same-row chains with durable grouped undo")
			add("shared_page_groups", int64(hot.SharedPageGroups), "counter", "Same-row chains published by one physical replacement")
			add("shared_page_updates", int64(hot.SharedPageUpdates), "counter", "Logical updates covered by shared page groups")
			add("max_point_chain", int64(hot.MaxPointChain), "gauge", "Largest committed same-row chain since startup")
			add("point_window_expirations", int64(hot.PointWindowExpirations), "counter", "Same-row collection windows expired waiting for a vote")
			add("point_window_us", hot.PointWindow.Microseconds(), "gauge", "Last same-row collection budget in microseconds")
			add("point_batch_limit", int64(hot.PointBatchLimit), "gauge", "Last adaptive same-row batch size limit including its leader")
			add("point_deadline_trims", int64(hot.PointDeadlineTrims), "counter", "Same-row budgets shortened for a queued lock deadline")
			add("point_backoffs", int64(hot.PointBackoffs), "counter", "Same-row backoffs after missing a commit vote")
			add("early_handoffs", int64(hot.EarlyHandoffs), "counter", "Point lock transfers before the commit fence")
			for _, stage := range []struct {
				name string
				stat manager.StageLatency
			}{
				{"lock_wait", hot.LockWait}, {"lock_hold", hot.LockHold}, {"undo", hot.Undo}, {"page", hot.Page}, {"journal", hot.Journal}, {"point_collect", hot.PointCollect}, {"queue", hot.Queue}, {"redo", hot.Redo}, {"publish", hot.Publication}, {"commit", hot.Commit},
			} {
				add(stage.name+"_count", int64(stage.stat.Count), "counter", "Stage samples since startup")
				add(stage.name+"_total_us", stage.stat.Total.Microseconds(), "counter", "Accumulated stage latency in microseconds")
				add(stage.name+"_p99_us", (stage.stat.P99Upper + time.Microsecond - 1).Microseconds(), "gauge", "Upper bound of approximate stage P99 since startup")
				add(stage.name+"_max_us", stage.stat.Max.Microseconds(), "gauge", "Maximum stage latency in microseconds")
			}
		}
		metrics = append(metrics,
			innodbMetricRow{name: "xmysql_range_lock_pending", subsystem: "lock", count: int64(s.Pending), metricType: "gauge", status: "enabled", comment: "Transactions currently queued for a range lock"},
			innodbMetricRow{name: "xmysql_range_lock_waits", subsystem: "lock", count: int64(s.Waits), metricType: "counter", status: "enabled", comment: "Range lock requests queued since startup"},
			innodbMetricRow{name: "xmysql_range_lock_deadlocks", subsystem: "lock", count: int64(s.Deadlocks), metricType: "counter", status: "enabled", comment: "Range lock deadlocks detected since startup"},
			innodbMetricRow{name: "xmysql_range_lock_timeouts", subsystem: "lock", count: int64(s.Timeouts), metricType: "counter", status: "enabled", comment: "Queued range locks that timed out since startup"},
			innodbMetricRow{name: "xmysql_range_lock_canceled", subsystem: "lock", count: int64(s.Canceled), metricType: "counter", status: "enabled", comment: "Queued range locks canceled or rolled back since startup"},
		)
	}
	if e != nil && e.txManager != nil && e.txManager.GetUndoLogManager() != nil {
		stats := e.txManager.GetUndoLogManager().GetStats()
		metrics = append(metrics,
			innodbMetricRow{name: "trx_rseg_history_len", subsystem: "transaction", count: int64(stats.PendingPurge), metricType: "counter", status: "enabled", comment: "Committed transactions retained in undo history"},
			innodbMetricRow{name: "trx_undo_pages", subsystem: "transaction", count: stats.Pages, metricType: "gauge", status: "enabled", comment: "Page count of the active undo generation"},
			innodbMetricRow{name: "purge_snapshot_pinned", subsystem: "purge", count: int64(stats.PurgePlan.Pinned), metricType: "gauge", status: "enabled", comment: "Expired transactions held by read views at the last purge selection"},
			innodbMetricRow{name: "purge_eligible_records", subsystem: "purge", count: int64(stats.PurgePlan.Eligible), metricType: "gauge", status: "enabled", comment: "Undo records eligible at the last purge selection"},
			innodbMetricRow{name: "purge_worker_limit", subsystem: "purge", count: int64(stats.PurgeWorkers), metricType: "gauge", status: "enabled", comment: "Configured upper bound on table purge workers"},
			innodbMetricRow{name: "purge_worker_count", subsystem: "purge", count: int64(stats.PurgePlan.Workers), metricType: "gauge", status: "enabled", comment: "Table workers selected for the last purge pass"},
			innodbMetricRow{name: "purge_batch_size", subsystem: "purge", count: int64(stats.PurgePlan.Batch), metricType: "gauge", status: "enabled", comment: "Records per worker before a voluntary pause"},
			innodbMetricRow{name: "purge_pause_us", subsystem: "purge", count: int64(stats.PurgePlan.Pause.Microseconds()), metricType: "gauge", status: "enabled", comment: "Requested voluntary pause in microseconds"},
			innodbMetricRow{name: "purge_io_pressure", subsystem: "purge", count: int64(stats.PurgePlan.Pressure), metricType: "gauge", status: "enabled", comment: "Last purge pressure class: 0 normal, 1 busy, 2 saturated"},
			innodbMetricRow{name: "purge_sync_latency_us", subsystem: "purge", count: int64(stats.PurgePlan.SyncLatency.Microseconds()), metricType: "gauge", status: "enabled", comment: "Smoothed group durability barrier latency used by the last purge pass"},
			innodbMetricRow{name: "purge_group_queue", subsystem: "purge", count: int64(stats.PurgePlan.Queued), metricType: "gauge", status: "enabled", comment: "Queued foreground undo requests at the last selection"},
			innodbMetricRow{name: "purge_throttle_count", subsystem: "purge", count: int64(stats.PurgePauses), metricType: "counter", status: "enabled", comment: "Voluntary purge pauses since startup"},
			innodbMetricRow{name: "purge_undo_pages_released", subsystem: "purge", count: int64(stats.ReleasedPages), metricType: "counter", status: "enabled", comment: "Undo pages released on recovery and compaction since startup"},
			innodbMetricRow{name: "purge_blob_pending", subsystem: "purge", count: int64(stats.PendingBlobs), metricType: "gauge", status: "enabled", comment: "Durable BLOB chains awaiting reclaim acknowledgement"},
			innodbMetricRow{name: "purge_blob_completed", subsystem: "purge", count: int64(stats.FreedBlobs), metricType: "counter", status: "enabled", comment: "BLOB reclaim jobs acknowledged since startup"},
			innodbMetricRow{name: "purge_undo_compactions", subsystem: "purge", count: int64(stats.Compactions), metricType: "counter", status: "enabled", comment: "Successful undo history file compactions since startup"},
		)
	}
	if e != nil && e.metricsRecorder != nil {
		_, rolledBack := e.metricsRecorder.TransactionTotals()
		metrics = append(metrics, innodbMetricRow{
			name: "trx_rollbacks", subsystem: "transaction", count: rolledBack,
			metricType: "counter", status: "enabled",
			comment: "Number of transactions rolled back at the transaction completion boundary",
		})
		for _, definition := range []struct {
			name          string
			count         int64
			baseline      int64
			resetBaseline int64
			comment       string
		}{
			{name: "trx_rw_commits", count: rwCommits, baseline: rwCommitBaseline, resetBaseline: rwCommitResetBaseline, comment: "Number of read-write transaction commits"},
			{name: "trx_ro_commits", count: roCommits, baseline: roCommitBaseline, resetBaseline: roCommitResetBaseline, comment: "Number of read-only transaction commits"},
			{name: "trx_nl_ro_commits", count: nlRoCommits, baseline: nlRoCommitBaseline, resetBaseline: nlRoCommitResetBaseline, comment: "Number of non-locking auto-commit read-only transactions committed"},
			{name: "trx_allocations", count: transactionAllocations, baseline: transactionAllocationBaseline, resetBaseline: transactionAllocationResetBaseline, comment: "Number of transaction objects allocated"},
			{name: "trx_commits_insert_update", count: dmlCommits, baseline: dmlCommitBaseline, resetBaseline: dmlCommitResetBaseline, comment: "Number of transactions committed with inserts and updates"},
			{name: "trx_rollbacks_savepoint", count: rollbackSavepointCommits, baseline: rollbackSavepointBaseline, resetBaseline: rollbackSavepointResetBaseline, comment: "Number of transactions rolled back to a savepoint"},
			{name: "trx_undo_slots_used", count: undoSlotsUsed, baseline: undoSlotsUsedBaseline, resetBaseline: undoSlotsUsedResetBaseline, comment: "Number of undo slots currently used"},
		} {
			runtime := e.innoDBTransactionCommitMetricRuntimeSnapshot(definition.name, definition.count, definition.baseline, definition.resetBaseline)
			status := "disabled"
			if runtime != nil && runtime.Enabled {
				status = "enabled"
			}
			metrics = append(metrics, innodbMetricRow{
				name: definition.name, subsystem: "transaction", count: definition.count,
				metricType: "status_counter", status: status, comment: definition.comment, runtime: runtime,
			})
		}
	}
	for _, definition := range []struct {
		name    string
		count   int64
		comment string
	}{
		{name: "lock_rec_lock_waits", count: completedLockWaits, comment: "Number of completed record lock waits"},
		{name: "lock_row_lock_waits", count: completedLockWaits, comment: "Number of row lock waits"},
		{name: "lock_row_lock_time", count: completedLockWaitTimeMs, comment: "Total time to acquire row locks, in milliseconds"},
		{name: "lock_row_lock_time_avg", count: completedLockWaitAvgMs, comment: "Average time to acquire a row lock, in milliseconds"},
		{name: "lock_row_lock_time_max", count: completedLockWaitMaxMs, comment: "Maximum time to acquire a row lock, in milliseconds"},
	} {
		runtime := e.innoDBLockMetricRuntimeSnapshot(definition.name, completedWaits, resetWaits)
		status := "disabled"
		if runtime != nil && runtime.Enabled {
			status = "enabled"
		}
		metrics = append(metrics, innodbMetricRow{name: definition.name, subsystem: "lock", count: definition.count, metricType: "status_counter", status: status, comment: definition.comment, runtime: runtime})
	}
	tableLockWaitRuntime := e.innoDBTableLockWaitMetricRuntimeSnapshot(tableLockWaits, tableLockWaitBaseline, tableLockWaitResetBaseline)
	tableLockWaitStatus := "disabled"
	if tableLockWaitRuntime != nil && tableLockWaitRuntime.Enabled {
		tableLockWaitStatus = "enabled"
	}
	metrics = append(metrics, innodbMetricRow{
		name: "lock_table_lock_waits", subsystem: "lock", count: int64(tableLockWaits),
		metricType: "status_counter", status: tableLockWaitStatus,
		comment: "Number of completed table-lock waits", runtime: tableLockWaitRuntime,
	})
	lockTimeoutRuntime := e.innoDBLockTimeoutMetricRuntimeSnapshot(lockTimeouts, lockTimeoutBaseline, lockTimeoutResetBaseline)
	lockTimeoutStatus := "disabled"
	if lockTimeoutRuntime != nil && lockTimeoutRuntime.Enabled {
		lockTimeoutStatus = "enabled"
	}
	metrics = append(metrics, innodbMetricRow{
		name: "lock_timeouts", subsystem: "lock", count: lockTimeouts,
		metricType: "status_counter", status: lockTimeoutStatus,
		comment: "Number of lock waits that reached a deadline", runtime: lockTimeoutRuntime,
	})
	if e != nil && e.lockManager != nil {
		lockRuntimeStats := e.lockManager.LockRuntimeStatsSnapshot()
		for _, definition := range []struct {
			name    string
			count   uint64
			comment string
		}{
			{name: "lock_rec_lock_requests", count: lockRuntimeStats.RecordLockRequests, comment: "Number of record lock requests"},
			{name: "lock_rec_grant_attempts", count: lockRuntimeStats.RecordLockGrantAttempts, comment: "Number of record lock grant attempts"},
			{name: "lock_rec_release_attempts", count: lockRuntimeStats.RecordLockReleaseAttempts, comment: "Number of record lock release attempts"},
			{name: "lock_rec_lock_created", count: lockRuntimeStats.RecordLockCreated, comment: "Number of record locks created"},
			{name: "lock_rec_lock_removed", count: lockRuntimeStats.RecordLockRemoved, comment: "Number of record locks removed"},
			{name: "lock_rec_locks", count: lockRuntimeStats.RecordLocks, comment: "Current granted record locks"},
			{name: "lock_deadlocks", count: lockRuntimeStats.Deadlocks, comment: "Number of deadlocks detected"},
		} {
			runtime := e.innoDBLockLifecycleMetricRuntimeSnapshot(definition.name, lockRuntimeStats)
			status := "disabled"
			if runtime != nil && runtime.Enabled {
				status = "enabled"
			}
			metrics = append(metrics, innodbMetricRow{
				name: definition.name, subsystem: "lock", count: int64(definition.count),
				metricType: "status_counter", status: status, comment: definition.comment, runtime: runtime,
			})
		}
	}
	for _, dmlMetric := range []struct {
		name    string
		comment string
	}{
		{name: "dml_inserts", comment: "Number of rows inserted"},
		{name: "dml_updates", comment: "Number of rows updated"},
		{name: "dml_deletes", comment: "Number of rows deleted"},
		{name: "dml_reads", comment: "Number of rows read by scans"},
	} {
		runtime := e.innoDBMetricRuntimeSnapshot(dmlMetric.name)
		if runtime == nil {
			continue
		}
		status := "disabled"
		if runtime.Enabled {
			status = "enabled"
		}
		metrics = append(metrics, innodbMetricRow{
			name: dmlMetric.name, subsystem: "dml", count: int64(runtime.Count),
			metricType: "status_counter", status: status, comment: dmlMetric.comment,
			runtime: runtime,
		})
	}
	if e != nil && e.txManager != nil && e.txManager.GetRedoLogManager() != nil {
		redoManager := e.txManager.GetRedoLogManager()
		redoStats := redoManager.GetStats()
		metrics = append(metrics,
			innodbMetricRow{name: "xmysql_redo_written_lsn", subsystem: "log", count: int64(redoStats.TransactionWrittenLSN), metricType: "value", status: "enabled", comment: "Highest transaction redo LSN written to the file"},
			innodbMetricRow{name: "xmysql_redo_durable_lsn", subsystem: "log", count: int64(redoStats.TransactionDurableLSN), metricType: "value", status: "enabled", comment: "Highest transaction redo LSN confirmed durable"},
			innodbMetricRow{name: "xmysql_redo_writes", subsystem: "log", count: int64(redoStats.TransactionWrites), metricType: "status_counter", status: "enabled", comment: "Transaction redo file writes"},
			innodbMetricRow{name: "xmysql_redo_syncs", subsystem: "log", count: int64(redoStats.TransactionSyncs), metricType: "status_counter", status: "enabled", comment: "Successful transaction redo sync batches"},
			innodbMetricRow{name: "xmysql_redo_flush_requests", subsystem: "log", count: int64(redoStats.TransactionFlushRequests), metricType: "status_counter", status: "enabled", comment: "Transaction durability fences accepted by the writer"},
			innodbMetricRow{name: "xmysql_page_checkpoint_lsn", subsystem: "log", count: int64(redoStats.PageCheckpointLSN), metricType: "value", status: "enabled", comment: "Last complete physical redo group retired after tablespace sync"},
			innodbMetricRow{name: "xmysql_page_durable_lsn", subsystem: "log", count: int64(redoStats.PageDurableLSN), metricType: "value", status: "enabled", comment: "Last synced physical redo LSN"},
			innodbMetricRow{name: "xmysql_page_delta_groups", subsystem: "log", count: int64(redoStats.PageDeltaGroups), metricType: "status_counter", status: "enabled", comment: "Single-page delta groups appended to physical redo"},
			innodbMetricRow{name: "xmysql_page_delta_bytes_saved", subsystem: "log", count: int64(redoStats.PageDeltaBytesSaved), metricType: "status_counter", status: "enabled", comment: "Frame bytes saved versus full B+Tree images"},
			innodbMetricRow{name: "xmysql_page_wal_segments", subsystem: "log", count: int64(redoStats.PageWALSegments), metricType: "value", status: "enabled", comment: "Live physical redo segments in checkpoint order"},
			innodbMetricRow{name: "xmysql_page_wal_bytes", subsystem: "log", count: redoStats.PageWALBytes, metricType: "value", status: "enabled", comment: "Live physical redo bytes including one logical preamble"},
		)
		osLogBytesWritten := e.innoDBRedoLogBytesWritten()
		for _, definition := range []struct {
			name    string
			count   uint64
			comment string
		}{
			{name: "log_lsn_current", count: redoStats.CurrentLSN, comment: "Current redo log sequence number"},
			{name: "log_lsn_last_checkpoint", count: redoStats.LastCheckpoint, comment: "Redo log sequence number of the last checkpoint"},
			{name: "log_lsn_checkpoint_age", count: redoLSNCheckpointAge(redoStats.CurrentLSN, redoStats.LastCheckpoint), comment: "Distance between the current LSN and the last checkpoint LSN"},
		} {
			enabled := e.isInnoDBMetricEnabled(definition.name)
			count := int64(0)
			status := "disabled"
			if enabled {
				count = int64(definition.count)
				status = "enabled"
			}
			metrics = append(metrics, innodbMetricRow{
				name: definition.name, subsystem: "log", count: count,
				metricType: "value", status: status, comment: definition.comment,
			})
		}
		if groupCommitStats := redoManager.GetGroupCommitStats(); groupCommitStats != nil {
			metrics = append(metrics, innodbMetricRow{
				name: "os_log_fsyncs", subsystem: "os", count: int64(groupCommitStats.TotalFsyncs),
				metricType: "status_counter", status: "enabled",
				comment: "Number of redo-log group-commit fsync operations",
			})
		}
		pendingWritesEnabled := e.isInnoDBMetricEnabled("os_log_pending_writes")
		pendingWritesCount := int64(0)
		pendingWritesStatus := "disabled"
		if pendingWritesEnabled {
			pendingWritesCount = int64(redoStats.BufferedLogs)
			pendingWritesStatus = "enabled"
		}
		metrics = append(metrics, innodbMetricRow{
			name: "os_log_pending_writes", subsystem: "os", count: pendingWritesCount,
			metricType: "status_counter", status: pendingWritesStatus,
			comment: "Number of redo-log records waiting to be written",
		})
		pendingFsyncsEnabled := e.isInnoDBMetricEnabled("os_log_pending_fsyncs")
		pendingFsyncsCount := int64(0)
		pendingFsyncsStatus := "disabled"
		if pendingFsyncsEnabled {
			pendingFsyncsCount = int64(redoStats.PendingFsyncs)
			pendingFsyncsStatus = "enabled"
		}
		metrics = append(metrics, innodbMetricRow{
			name: "os_log_pending_fsyncs", subsystem: "os", count: pendingFsyncsCount,
			metricType: "status_counter", status: pendingFsyncsStatus,
			comment: "Number of redo-log fsync requests currently pending",
		})
		osLogBytesWrittenRuntime := e.innoDBCounterMetricRuntimeSnapshot(
			"os_log_bytes_written", osLogBytesWritten,
			osLogBytesWrittenBaseline, osLogBytesWrittenResetBaseline)
		osLogBytesWrittenStatus := "disabled"
		if osLogBytesWrittenRuntime != nil && osLogBytesWrittenRuntime.Enabled {
			osLogBytesWrittenStatus = "enabled"
		}
		metrics = append(metrics, innodbMetricRow{
			name: "os_log_bytes_written", subsystem: "os", count: osLogBytesWritten,
			metricType: "status_counter", status: osLogBytesWrittenStatus,
			comment: "Number of bytes written to the redo log", runtime: osLogBytesWrittenRuntime,
		})
	}
	if e != nil && e.bufferPoolManager != nil {
		if provider, ok := e.bufferPoolManager.(interface{ GetStats() map[string]interface{} }); ok && provider != nil {
			stats := provider.GetStats()
			totalPages := informationSchemaBufferPoolStatInt64(stats, "total_pages")
			dataPages := informationSchemaBufferPoolStatInt64(stats, "cache_size")
			dirtyPages := informationSchemaBufferPoolStatInt64(stats, "dirty_pages")
			freePages := totalPages - dataPages
			if freePages < 0 {
				freePages = 0
			}
			miscPages := totalPages - freePages - dataPages
			if miscPages < 0 {
				miscPages = 0
			}
			hits := informationSchemaBufferPoolStatInt64(stats, "hits")
			misses := informationSchemaBufferPoolStatInt64(stats, "misses")
			pageReads := informationSchemaBufferPoolStatInt64(stats, "page_reads")
			pageWrites := informationSchemaBufferPoolStatInt64(stats, "page_writes")
			pageCreates := informationSchemaBufferPoolStatInt64(stats, "page_creates")
			readAhead := informationSchemaBufferPoolStatInt64(stats, "read_ahead")
			readAheadEvicted := informationSchemaBufferPoolStatInt64(stats, "read_ahead_evicted")
			pageSize := informationSchemaBufferPageSize(e, 0)
			for _, item := range []struct{ key, comment string }{
				{"cleaner_workers", "Configured page cleaner concurrency"},
				{"cleaner_queued", "Queued page cleaner batches"},
				{"cleaner_inflight", "Active cleaner write requests"},
				{"cleaner_adaptive", "Adaptive flushing active on the last pass"},
				{"cleaner_age_bytes", "Live page WAL frame bytes at the start of the pass"},
				{"cleaner_redo_rate", "Smoothed page WAL generation in bytes per second"},
				{"cleaner_dirty_rate", "Smoothed dirty page admissions per second"},
				{"cleaner_io_rate", "Estimated page writes per second during cleaner I/O"},
				{"cleaner_target_rate", "Target background page writes per second"},
			} {
				metrics = append(metrics, innodbMetricRow{name: "xmysql_buffer_" + item.key, subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, item.key), metricType: "value", comment: item.comment})
			}
			metrics = append(metrics,
				innodbMetricRow{name: "xmysql_btree_dirty_pages", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "tree_dirty_pages"), metricType: "value", comment: "WAL-backed B+Tree pages awaiting writeback"},
				innodbMetricRow{name: "xmysql_btree_frames_published", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "tree_frames_published"), metricType: "status_counter", comment: "B+Tree after-images published after WAL sync"},
				innodbMetricRow{name: "xmysql_btree_pages_written", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "tree_pages_written"), metricType: "status_counter", comment: "Successful deferred B+Tree page writes"},
				innodbMetricRow{name: "xmysql_buffer_pool_instances", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "instances"), metricType: "value", comment: "Independent LRU instances"},
				innodbMetricRow{name: "xmysql_buffer_cleaner_budget", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "cleaner_budget"), metricType: "value", comment: "Page budget of the latest cleaner pass"},
				innodbMetricRow{name: "xmysql_buffer_cleaner_batches", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "cleaner_batches"), metricType: "status_counter", comment: "Completed page cleaner batches including partial failures"},
				innodbMetricRow{name: "xmysql_buffer_cleaner_runs", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "cleaner_runs"), metricType: "status_counter", comment: "Successful contiguous multi-page tree writes"},
				innodbMetricRow{name: "xmysql_buffer_cleaner_run_pages", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "cleaner_run_pages"), metricType: "status_counter", comment: "Tree pages written in contiguous runs"},
				innodbMetricRow{name: "xmysql_buffer_cleaner_queue_full", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "cleaner_queue_full"), metricType: "status_counter", comment: "Asynchronous submissions rejected by the queue limit"},
				innodbMetricRow{name: "xmysql_buffer_cleaner_errors", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "cleaner_errors"), metricType: "status_counter", comment: "Failed page cleaner passes or LRU writes"},
				innodbMetricRow{name: "xmysql_buffer_cleaner_checkpoints", subsystem: "buffer", count: informationSchemaBufferPoolStatInt64(stats, "cleaner_checkpoints"), metricType: "status_counter", comment: "Completed background page WAL checkpoints"},
				innodbMetricRow{name: "buffer_pool_pages_total", subsystem: "buffer", count: totalPages, metricType: "value", comment: "Total buffer pool size in pages"},
				innodbMetricRow{name: "buffer_pool_pages_data", subsystem: "buffer", count: dataPages, metricType: "value", comment: "Buffer pages containing data"},
				innodbMetricRow{name: "buffer_pool_pages_free", subsystem: "buffer", count: freePages, metricType: "value", comment: "Buffer pages currently free"},
				innodbMetricRow{name: "buffer_pool_pages_misc", subsystem: "buffer", count: miscPages, metricType: "value", comment: "Buffer pages used for administrative overhead"},
				innodbMetricRow{name: "buffer_pool_pages_dirty", subsystem: "buffer", count: dirtyPages, metricType: "value", comment: "Buffer pages currently dirty"},
				innodbMetricRow{name: "buffer_pool_bytes_data", subsystem: "buffer", count: dataPages * pageSize, metricType: "value", comment: "Buffer bytes containing data"},
				innodbMetricRow{name: "buffer_pool_bytes_dirty", subsystem: "buffer", count: dirtyPages * pageSize, metricType: "value", comment: "Buffer bytes currently dirty"},
				innodbMetricRow{name: "buffer_pool_size", subsystem: "server", count: totalPages * pageSize, metricType: "value", comment: "Server buffer pool size in bytes"},
				innodbMetricRow{name: "buffer_pool_read_requests", subsystem: "buffer", count: hits + misses, metricType: "status_counter", comment: "Number of logical read requests"},
				innodbMetricRow{name: "buffer_pool_reads", subsystem: "buffer", count: misses, metricType: "status_counter", comment: "Number of reads directly from disk"},
				innodbMetricRow{name: "buffer_pool_write_requests", subsystem: "buffer", count: pageWrites, metricType: "status_counter", comment: "Number of write requests"},
				// MySQL exposes buffer_data_reads and buffer_data_written as byte
				// counters (innodb_data_read/innodb_data_written), while the local
				// manager records the authoritative I/O event count in pages.
				innodbMetricRow{name: "buffer_data_reads", subsystem: "buffer", count: pageReads * pageSize, metricType: "status_counter", comment: "Amount of data read in bytes"},
				innodbMetricRow{name: "buffer_data_written", subsystem: "buffer", count: pageWrites * pageSize, metricType: "status_counter", comment: "Amount of data written in bytes"},
				innodbMetricRow{name: "buffer_pages_read", subsystem: "buffer", count: pageReads, metricType: "status_counter", comment: "Number of buffer pages read"},
				innodbMetricRow{name: "buffer_pages_created", subsystem: "buffer", count: pageCreates, metricType: "status_counter", comment: "Number of buffer pages created"},
				innodbMetricRow{name: "buffer_pages_written", subsystem: "buffer", count: pageWrites, metricType: "status_counter", comment: "Number of buffer pages written"},
				// The storage manager's page I/O counters are the authoritative
				// completed physical read/write operations available to xmysql.
				innodbMetricRow{name: "os_data_reads", subsystem: "os", count: pageReads, metricType: "status_counter", comment: "Number of reads initiated"},
				innodbMetricRow{name: "os_data_writes", subsystem: "os", count: pageWrites, metricType: "status_counter", comment: "Number of writes initiated"},
				innodbMetricRow{name: "buffer_pool_read_ahead", subsystem: "buffer", count: readAhead, metricType: "status_counter", comment: "Number of pages read into the buffer pool by read-ahead"},
				innodbMetricRow{name: "buffer_pool_read_ahead_evicted", subsystem: "buffer", count: readAheadEvicted, metricType: "status_counter", comment: "Number of read-ahead pages evicted without being accessed"},
				innodbMetricRow{name: "innodb_page_size", subsystem: "server", count: pageSize, metricType: "value", comment: "InnoDB page size in bytes"},
			)
		}
	}
	if e != nil && e.storageManager != nil {
		if compression := e.storageManager.GetCompressionManager(); compression != nil {
			stats := compression.GetCompressionMetricStats()
			compressionMetrics := []struct {
				name    string
				count   uint64
				enabled bool
				comment string
			}{
				{name: compressionMetricPagesCompressed, count: stats.CompressedPages, enabled: compression.IsCompressionMetricEnabled(compressionMetricPagesCompressed), comment: "Number of pages compressed"},
				{name: compressionMetricPagesDecompressed, count: stats.UncompressedPages, enabled: compression.IsCompressionMetricEnabled(compressionMetricPagesDecompressed), comment: "Number of pages decompressed"},
			}
			for _, compressionMetric := range compressionMetrics {
				compressionRuntime := compression.GetCompressionMetricRuntime(compressionMetric.name)
				status := "disabled"
				count := int64(0)
				if compressionMetric.enabled {
					status = "enabled"
					count = int64(compressionMetric.count)
				}
				metrics = append(metrics, innodbMetricRow{
					name: compressionMetric.name, subsystem: "compression", count: count,
					metricType: "status_counter", status: status, comment: compressionMetric.comment,
					runtime: innoDBMetricRuntimeSnapshotFromCompression(compressionRuntime),
				})
			}
		}
	}
	if e != nil && e.metricsRecorder != nil {
		openFiles := int64(0)
		for _, file := range e.metricsRecorder.FileSummary() {
			if file.OpenCount > 0 {
				openFiles += file.OpenCount
			}
		}
		metrics = append(metrics, innodbMetricRow{
			name: "file_num_open_files", subsystem: "file_system", count: openFiles,
			metricType: "status_counter", comment: "Number of open files",
		})
		opened, closed, references := e.metricsRecorder.TableHandleTotals()
		for _, definition := range []struct {
			name    string
			count   int64
			comment string
		}{
			{name: "metadata_table_handles_opened", count: opened, comment: "Number of table-handle lease acquisitions"},
			{name: "metadata_table_handles_closed", count: closed, comment: "Number of table-handle lease releases"},
			{name: "metadata_table_reference_count", count: references, comment: "Current table-handle lease references"},
			{name: "lock_table_lock_created", count: opened, comment: "Number of table-lock lease acquisitions"},
			{name: "lock_table_lock_removed", count: closed, comment: "Number of table-lock lease releases"},
			{name: "lock_table_locks", count: references, comment: "Current table-lock lease references"},
		} {
			subsystem := "metadata"
			if strings.HasPrefix(definition.name, "lock_") {
				subsystem = "lock"
			}
			metrics = append(metrics, innodbMetricRow{
				name: definition.name, subsystem: subsystem, count: definition.count,
				metricType: "status_counter", status: "enabled", comment: definition.comment,
			})
		}
	}
	// Keep the complete static MySQL monitor catalog visible. Dynamic rows
	// above always win; catalog-only rows deliberately remain disabled because
	// xmysql has no authoritative source for their internal InnoDB counters yet.
	knownMetrics := make(map[string]struct{}, len(metrics))
	for _, metric := range metrics {
		knownMetrics[metric.name] = struct{}{}
	}
	for _, definition := range mysql84InnoDBMetricCatalog {
		if _, exists := knownMetrics[definition.name]; exists {
			continue
		}
		metrics = append(metrics, innodbMetricRow{
			name: definition.name, subsystem: definition.subsystem, count: 0,
			metricType: definition.metricType, status: "disabled",
			comment: "MySQL 8.4 InnoDB monitor catalog entry; runtime source unavailable",
		})
	}
	nameFilter, filterOperator, hasNameFilter := informationSchemaMetricNameFilter(query)
	if hasNameFilter {
		filtered := metrics[:0]
		for _, metric := range metrics {
			if metricNameMatches(metric.name, filterOperator, nameFilter) {
				filtered = append(filtered, metric)
			}
		}
		metrics = filtered
	}
	filtered := metrics[:0]
	for _, metric := range metrics {
		status := metric.status
		if status == "" {
			status = "enabled"
		}
		if !performanceSchemaSummaryFilterMatches(query, "subsystem", metric.subsystem) ||
			!performanceSchemaSummaryFilterMatches(query, "status", status) ||
			!performanceSchemaSummaryFilterMatches(query, "type", metric.metricType) {
			continue
		}
		filtered = append(filtered, metric)
	}
	metrics = filtered
	sort.Slice(metrics, func(i, j int) bool { return metrics[i].name < metrics[j].name })
	for _, metric := range metrics {
		status := metric.status
		if status == "" {
			status = "enabled"
		}
		values := map[string]interface{}{
			"NAME": metric.name, "SUBSYSTEM": metric.subsystem, "COUNT": metric.count,
			"MAX_COUNT": metric.count, "MIN_COUNT": metric.count, "AVG_COUNT": metric.count,
			"COUNT_RESET": nil, "MAX_COUNT_RESET": nil, "MIN_COUNT_RESET": nil, "AVG_COUNT_RESET": nil,
			"TIME_ENABLED": nil, "TIME_DISABLED": nil, "TIME_ELAPSED": nil, "TIME_RESET": nil,
			"STATUS": status, "TYPE": metric.metricType, "COMMENT": metric.comment,
		}
		if metric.runtime != nil {
			runtime := metric.runtime
			values["COUNT"] = int64(runtime.Count)
			if runtime.HasCount {
				values["MAX_COUNT"] = int64(runtime.MaxCount)
				values["MIN_COUNT"] = int64(runtime.MinCount)
				values["AVG_COUNT"] = runtime.AvgCount
			} else {
				values["MAX_COUNT"] = nil
				values["MIN_COUNT"] = nil
				values["AVG_COUNT"] = nil
			}
			values["COUNT_RESET"] = int64(runtime.CountReset)
			if runtime.HasCountReset {
				values["MAX_COUNT_RESET"] = int64(runtime.MaxCountReset)
				values["MIN_COUNT_RESET"] = int64(runtime.MinCountReset)
				values["AVG_COUNT_RESET"] = runtime.AvgCountReset
			} else {
				values["MAX_COUNT_RESET"] = nil
				values["MIN_COUNT_RESET"] = nil
				values["AVG_COUNT_RESET"] = nil
			}
			if !runtime.TimeEnabled.IsZero() {
				values["TIME_ENABLED"] = runtime.TimeEnabled
			}
			if !runtime.TimeDisabled.IsZero() {
				values["TIME_DISABLED"] = runtime.TimeDisabled
			}
			values["TIME_ELAPSED"] = runtime.TimeElapsed
			if !runtime.TimeReset.IsZero() {
				values["TIME_RESET"] = runtime.TimeReset
			}
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("information_schema.innodb_metrics", columns, rows)
}

type innodbMetricRow struct {
	name       string
	subsystem  string
	count      int64
	metricType string
	status     string
	comment    string
	runtime    *innodbMetricRuntimeSnapshot
}

func redoLSNCheckpointAge(current, checkpoint uint64) uint64 {
	if current < checkpoint {
		return 0
	}
	return current - checkpoint
}

type innodbMetricRuntimeSnapshot struct {
	Count         uint64
	MaxCount      uint64
	MinCount      uint64
	AvgCount      float64
	CountReset    uint64
	MaxCountReset uint64
	MinCountReset uint64
	AvgCountReset float64
	HasCount      bool
	HasCountReset bool
	Enabled       bool
	TimeEnabled   time.Time
	TimeDisabled  time.Time
	TimeElapsed   int64
	TimeReset     time.Time
}

func innoDBMetricRuntimeSnapshotFromCompression(runtime manager.CompressionMetricRuntime) *innodbMetricRuntimeSnapshot {
	return &innodbMetricRuntimeSnapshot{
		Count: runtime.Count, MaxCount: runtime.MaxCount, MinCount: runtime.MinCount, AvgCount: runtime.AvgCount,
		CountReset: runtime.CountReset, MaxCountReset: runtime.MaxCountReset, MinCountReset: runtime.MinCountReset, AvgCountReset: runtime.AvgCountReset,
		HasCount: runtime.HasCount, HasCountReset: runtime.HasCountReset, Enabled: runtime.Enabled,
		TimeEnabled: runtime.TimeEnabled, TimeDisabled: runtime.TimeDisabled, TimeElapsed: runtime.TimeElapsed, TimeReset: runtime.TimeReset,
	}
}

type managerWaitEdgeSnapshot struct {
	durationMilliseconds int64
}

func waitEdgesAfterBaseline(edges []manager.WaitEdge, baseline int) []manager.WaitEdge {
	if baseline < 0 {
		baseline = 0
	}
	if baseline > len(edges) {
		baseline = len(edges)
	}
	return edges[baseline:]
}

func (e *XMySQLExecutor) innoDBLockMetricRuntimeSnapshot(name string, cumulative, reset []manager.WaitEdge) *innodbMetricRuntimeSnapshot {
	runtime := e.innoDBMetricRuntimeSnapshot(name)
	if runtime == nil {
		return nil
	}
	if !runtime.Enabled {
		runtime.Count = 0
		runtime.CountReset = 0
		runtime.HasCount = false
		runtime.HasCountReset = false
		return runtime
	}
	cumulativeCount, cumulativeSum, cumulativeMax := lockWaitMetricStats(cumulative)
	resetCount, resetSum, resetMax := lockWaitMetricStats(reset)
	value, resetValue := int64(cumulativeCount), int64(resetCount)
	switch name {
	case "lock_row_lock_time":
		value, resetValue = cumulativeSum, resetSum
	case "lock_row_lock_time_avg":
		value, resetValue = averageLockWaitMetric(cumulativeCount, cumulativeSum), averageLockWaitMetric(resetCount, resetSum)
	case "lock_row_lock_time_max":
		value, resetValue = cumulativeMax, resetMax
	}
	runtime.Count = uint64(nonNegativeMetricValue(value))
	runtime.CountReset = uint64(nonNegativeMetricValue(resetValue))
	runtime.HasCount = cumulativeCount > 0
	runtime.HasCountReset = resetCount > 0
	runtime.MaxCount = runtime.Count
	runtime.MinCount = runtime.Count
	runtime.AvgCount = float64(runtime.Count)
	runtime.MaxCountReset = runtime.CountReset
	runtime.MinCountReset = runtime.CountReset
	runtime.AvgCountReset = float64(runtime.CountReset)
	return runtime
}

func (e *XMySQLExecutor) innoDBTableLockWaitMetricRuntimeSnapshot(current, baseline, resetBaseline int) *innodbMetricRuntimeSnapshot {
	runtime := e.innoDBMetricRuntimeSnapshot("lock_table_lock_waits")
	if runtime == nil {
		return nil
	}
	if !runtime.Enabled {
		runtime.Count = 0
		runtime.CountReset = 0
		runtime.HasCount = false
		runtime.HasCountReset = false
		return runtime
	}
	value := current - baseline
	resetValue := current - resetBaseline
	if value < 0 {
		value = 0
	}
	if resetValue < 0 {
		resetValue = 0
	}
	runtime.Count = uint64(value)
	runtime.CountReset = uint64(resetValue)
	runtime.HasCount = value > 0
	runtime.HasCountReset = resetValue > 0
	runtime.MaxCount = runtime.Count
	runtime.MinCount = runtime.Count
	runtime.AvgCount = float64(runtime.Count)
	runtime.MaxCountReset = runtime.CountReset
	runtime.MinCountReset = runtime.CountReset
	runtime.AvgCountReset = float64(runtime.CountReset)
	return runtime
}

func (e *XMySQLExecutor) innoDBLockTimeoutMetricRuntimeSnapshot(current, baseline, resetBaseline int64) *innodbMetricRuntimeSnapshot {
	runtime := e.innoDBMetricRuntimeSnapshot("lock_timeouts")
	if runtime == nil {
		return nil
	}
	if !runtime.Enabled {
		runtime.Count = 0
		runtime.CountReset = 0
		runtime.HasCount = false
		runtime.HasCountReset = false
		return runtime
	}
	value := current - baseline
	resetValue := current - resetBaseline
	if value < 0 {
		value = 0
	}
	if resetValue < 0 {
		resetValue = 0
	}
	runtime.Count = uint64(value)
	runtime.CountReset = uint64(resetValue)
	runtime.HasCount = value > 0
	runtime.HasCountReset = resetValue > 0
	runtime.MaxCount = runtime.Count
	runtime.MinCount = runtime.Count
	runtime.AvgCount = float64(runtime.Count)
	runtime.MaxCountReset = runtime.CountReset
	runtime.MinCountReset = runtime.CountReset
	runtime.AvgCountReset = float64(runtime.CountReset)
	return runtime
}

func (e *XMySQLExecutor) innoDBCounterMetricRuntimeSnapshot(name string, current, baseline, resetBaseline int64) *innodbMetricRuntimeSnapshot {
	runtime := e.innoDBMetricRuntimeSnapshot(name)
	if runtime == nil {
		return nil
	}
	if !runtime.Enabled {
		runtime.Count = 0
		runtime.CountReset = 0
		runtime.HasCount = false
		runtime.HasCountReset = false
		return runtime
	}
	value := current - baseline
	resetValue := current - resetBaseline
	if value < 0 {
		value = 0
	}
	if resetValue < 0 {
		resetValue = 0
	}
	runtime.Count = uint64(value)
	runtime.CountReset = uint64(resetValue)
	runtime.HasCount = value > 0
	runtime.HasCountReset = resetValue > 0
	runtime.MaxCount = runtime.Count
	runtime.MinCount = runtime.Count
	runtime.AvgCount = float64(runtime.Count)
	runtime.MaxCountReset = runtime.CountReset
	runtime.MinCountReset = runtime.CountReset
	runtime.AvgCountReset = float64(runtime.CountReset)
	return runtime
}

func (e *XMySQLExecutor) innoDBTransactionCommitMetricRuntimeSnapshot(name string, current, baseline, resetBaseline int64) *innodbMetricRuntimeSnapshot {
	return e.innoDBCounterMetricRuntimeSnapshot(name, current, baseline, resetBaseline)
}

func (e *XMySQLExecutor) innoDBLockLifecycleMetricRuntimeSnapshot(name string, current manager.LockRuntimeStats) *innodbMetricRuntimeSnapshot {
	runtime := e.innoDBMetricRuntimeSnapshot(name)
	if runtime == nil {
		return nil
	}
	if !runtime.Enabled {
		runtime.Count = 0
		runtime.CountReset = 0
		runtime.HasCount = false
		runtime.HasCountReset = false
		return runtime
	}
	e.innodbMetricMu.RLock()
	baseline := e.innodbLockLifecycleBaseline
	resetBaseline := e.innodbLockLifecycleResetBaseline
	e.innodbMetricMu.RUnlock()
	value := lockLifecycleMetricValue(name, current) - lockLifecycleMetricValue(name, baseline)
	resetValue := lockLifecycleMetricValue(name, current) - lockLifecycleMetricValue(name, resetBaseline)
	runtime.Count = value
	runtime.CountReset = resetValue
	runtime.HasCount = value > 0
	runtime.HasCountReset = resetValue > 0
	runtime.MaxCount = runtime.Count
	runtime.MinCount = runtime.Count
	runtime.AvgCount = float64(runtime.Count)
	runtime.MaxCountReset = runtime.CountReset
	runtime.MinCountReset = runtime.CountReset
	runtime.AvgCountReset = float64(runtime.CountReset)
	return runtime
}

func lockLifecycleMetricValue(name string, stats manager.LockRuntimeStats) uint64 {
	switch name {
	case "lock_rec_lock_requests":
		return stats.RecordLockRequests
	case "lock_rec_grant_attempts":
		return stats.RecordLockGrantAttempts
	case "lock_rec_release_attempts":
		return stats.RecordLockReleaseAttempts
	case "lock_rec_lock_created":
		return stats.RecordLockCreated
	case "lock_rec_lock_removed":
		return stats.RecordLockRemoved
	case "lock_deadlocks":
		return stats.Deadlocks
	default:
		return 0
	}
}

func lockWaitMetricStats(edges []manager.WaitEdge) (count int, totalMs int64, maxMs int64) {
	for _, edge := range edges {
		count++
		waitMs := edge.WaitDuration.Milliseconds()
		totalMs += waitMs
		if waitMs > maxMs {
			maxMs = waitMs
		}
	}
	return count, totalMs, maxMs
}

func averageLockWaitMetric(count int, totalMs int64) int64 {
	if count == 0 {
		return 0
	}
	return totalMs / int64(count)
}

func nonNegativeMetricValue(value int64) int64 {
	if value < 0 {
		return 0
	}
	return value
}

func informationSchemaMetricNameFilter(query string) (string, string, bool) {
	expr, err := metadataPredicateFromQuery(query)
	if err != nil || expr == nil {
		return "", "", false
	}
	var value, operator string
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		if value != "" {
			return false, nil
		}
		comparison, ok := node.(*sqlparser.ComparisonExpr)
		if !ok || (comparison.Operator != sqlparser.EqualStr && !strings.EqualFold(comparison.Operator, sqlparser.LikeStr)) {
			return true, nil
		}
		column, columnOK := comparison.Left.(*sqlparser.ColName)
		literal, literalOK := comparison.Right.(*sqlparser.SQLVal)
		if !columnOK || !literalOK || !strings.EqualFold(column.Name.String(), "name") || literal.Type != sqlparser.StrVal {
			return true, nil
		}
		value, operator = string(literal.Val), strings.ToLower(comparison.Operator)
		return false, nil
	}, expr)
	return value, operator, value != ""
}

func metricNameMatches(name, operator, pattern string) bool {
	if operator == "=" {
		return strings.EqualFold(name, pattern)
	}
	return sqlLikePatternMatchFold(name, pattern)
}
