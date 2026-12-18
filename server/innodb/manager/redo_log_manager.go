package manager

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// RedoLogManager 重做日志管理器
type RedoLogManager struct {
	disableUnified    atomic.Bool
	recoveredUndoHigh uint64
	recoveredTxHigh   int64
	recoveredCommits  map[int64]bool
	enqueue           sync.RWMutex
	pipeline          redoPipeline
	writing           bool
	closeErr          error
	pages             *pageWAL
	writeFailure      error
	mu                sync.RWMutex
	logFile           *os.File       // 日志文件
	lsnManager        *LSNManager    // LSN管理器
	logBufferSize     int            // 日志缓冲区大小
	logBuffer         []RedoLogEntry // 日志缓冲区
	logDir            string         // 日志目录
	flushInterval     time.Duration  // 刷新间隔
	logArchiver       *LogArchiver   // optional archival mirror of flushed redo

	// 检查点相关
	lastCheckpoint uint64    // 最后一次检查点LSN
	checkpointTime time.Time // 最后一次检查点时间

	// 组提交相关
	groupCommit       *GroupCommit        // 组提交管理器
	groupCommitWindow time.Duration       // 组提交窗口期
	pendingCommits    chan *CommitRequest // 待提交请求队列
	pendingFsyncs     atomic.Int64        // asynchronous fsync requests not completed yet
	shutdown          chan struct{}       // 关闭信号
	closeOnce         sync.Once           // 幂等关闭标记
	workerWg          sync.WaitGroup      // 后台 flush/group-commit worker
	closed            atomic.Bool
}

// NewRedoLogManager 创建新的重做日志管理器
func NewRedoLogManager(logDir string, bufferSize int) (*RedoLogManager, error) {
	if err := os.MkdirAll(logDir, 0755); err != nil {
		return nil, err
	}

	logFile, err := os.OpenFile(
		filepath.Join(logDir, "redo.log"),
		os.O_CREATE|os.O_RDWR,
		0644,
	)
	if err != nil {
		return nil, err
	}
	commits := map[int64]bool{}
	var highTx int64
	var highUndo uint64
	lastPersistedLSN, err := readLastPersistedRedoLSN(logFile, &highUndo, func(id int64, kind byte) {
		highTx = max(highTx, id)
		if kind == LOG_TYPE_TXN_COMMIT {
			commits[id] = true
		}
	})
	if err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("read existing redo LSN: %w", err)
	}
	end, err := logFile.Seek(0, io.SeekCurrent)
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}
	pages, err := openPageWAL(logDir)
	if err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("open physical redo: %w", err)
	}
	initialLSN := max(uint64(1), pages.durable)
	if lastPersistedLSN > initialLSN {
		initialLSN = lastPersistedLSN
	}

	highTx, highUndo = pages.recoverUnified(commits, highTx, highUndo)
	manager := &RedoLogManager{
		recoveredUndoHigh: highUndo,
		recoveredTxHigh:   highTx, recoveredCommits: commits,
		pages:             pages,
		logFile:           logFile,
		lsnManager:        NewLSNManager(initialLSN),
		logBufferSize:     bufferSize,
		logBuffer:         make([]RedoLogEntry, 0, bufferSize),
		logDir:            logDir,
		flushInterval:     1 * time.Second,
		groupCommitWindow: 10 * time.Millisecond, // 10ms组提交窗口
		pendingCommits:    make(chan *CommitRequest, 1000),
		shutdown:          make(chan struct{}),
	}

	// 创建组提交管理器
	manager.groupCommit = NewGroupCommit(manager.groupCommitWindow, 100)
	manager.startPipeline(lastPersistedLSN, end)

	// 启动异步刷新协程
	manager.workerWg.Add(2)
	go func() {
		defer manager.workerWg.Done()
		manager.backgroundFlush()
	}()

	// 启动组提交协程
	go func() {
		defer manager.workerWg.Done()
		manager.groupCommitWorker()
	}()

	return manager, nil
}

// readLastPersistedRedoLSN returns the highest complete LSN already present
// in redo.log. NewRedoLogManager must continue from that value after a process
// restart; otherwise a fresh LSN manager would reuse low numbers and recovery
// could not distinguish old records from the new process's records.
func readLastPersistedRedoLSN(file *os.File, highUndo *uint64, visit func(int64, byte)) (uint64, error) {
	if file == nil {
		return 0, nil
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	var lastLSN uint64
	var header [27]byte
	var offset int64
	for {
		_, err := io.ReadFull(file, header[:])
		if err == io.EOF {
			break
		}
		n := int64(binary.BigEndian.Uint16(header[25:]))
		if err == nil && header[24] == logUnifiedWatermark {
			var data [12]byte
			if n != int64(len(data)) {
				return 0, errors.New("invalid unified undo watermark length")
			}
			if _, err = io.ReadFull(file, data[:]); err == nil {
				if pageField(data[:], 8) != walSum(data[:8]) {
					return 0, errors.New("invalid unified undo watermark checksum")
				}
				*highUndo = max(*highUndo, binary.LittleEndian.Uint64(data[:]))
			}
		} else if err == nil {
			_, err = io.CopyN(io.Discard, file, n)
		}
		if err == io.ErrUnexpectedEOF || err == io.EOF {
			if err = file.Truncate(offset); err != nil {
				return 0, err
			}
			if err = file.Sync(); err != nil {
				return 0, err
			}
			break
		}
		if err != nil {
			return 0, err
		}
		visit(int64(binary.BigEndian.Uint64(header[8:])), header[24])
		lastLSN = max(lastLSN, binary.BigEndian.Uint64(header[:]))
		offset += 27 + n
	}
	_, err := file.Seek(0, io.SeekEnd)
	return lastLSN, err
}

// Append 追加一条重做日志
func (r *RedoLogManager) Append(entry *RedoLogEntry) (uint64, error) {
	r.enqueue.RLock()
	defer r.enqueue.RUnlock()
	if r.closed.Load() {
		return 0, os.ErrClosed
	}
	if err := r.PageRedoError(); err != nil {
		return 0, err
	}
	if entry == nil || len(entry.Data) > 65535 {
		return 0, fmt.Errorf("invalid redo entry or payload too large")
	}
	r.mu.Lock()
	if err := r.writeFailure; err != nil {
		r.mu.Unlock()
		return 0, err
	}
	lsn := r.appendLocked(entry)
	full := len(r.logBuffer) >= r.logBufferSize
	r.mu.Unlock()
	if full {
		if err := r.submitRedo(lsn); err != nil {
			return 0, err
		}
	}
	return lsn, nil
}

// Caller holds mu and has validated the payload and WAL status.
func (r *RedoLogManager) appendLocked(entry *RedoLogEntry) uint64 {
	entry.LSN = uint64(r.lsnManager.AllocateLSN())
	entry.Timestamp = time.Now()
	owned := *entry
	owned.Data = bytes.Clone(entry.Data)
	r.logBuffer = append(r.logBuffer, owned)
	return owned.LSN
}

func (r *RedoLogManager) Flush(untilLSN uint64) error {
	r.enqueue.RLock()
	defer r.enqueue.RUnlock()
	if r.closed.Load() {
		return os.ErrClosed
	}
	return r.flushAccepted(untilLSN)
}

func (r *RedoLogManager) flushAccepted(untilLSN uint64) error {
	if err := r.syncPageFence(); err != nil {
		return err
	}
	return r.submitRedo(untilLSN)
}
func (r *RedoLogManager) syncPageFence() error {
	if w := r.pages; w != nil {
		w.gate.RLock()
		w.mu.Lock()
		target := w.written
		w.mu.Unlock()
		err := w.syncUntil(target)
		w.gate.RUnlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// FlushAsync 异步刷新日志（使用组提交）
func (r *RedoLogManager) FlushAsync(untilLSN uint64, callback func(error)) {
	r.enqueue.RLock()
	if r.closed.Load() {
		r.enqueue.RUnlock()
		if callback != nil {
			callback(fmt.Errorf("redo log manager is closed"))
		}
		return
	}
	req := &CommitRequest{
		LSN:      untilLSN,
		Callback: callback,
		Done:     make(chan error, 1),
	}
	r.pendingFsyncs.Add(1)

	select {
	case r.pendingCommits <- req:
		r.enqueue.RUnlock()
	default:
		// Hold admission until the synchronous flush completes, not over callbacks.
		err := r.flushAccepted(untilLSN)
		r.enqueue.RUnlock()
		r.pendingFsyncs.Add(-1)
		if callback != nil {
			callback(err)
		}
	}
}

// ConfigureGroupCommit updates the runtime batching policy used by the
// asynchronous commit worker.  Both values are required to be positive so a
// misconfiguration cannot silently disable batching or create a busy loop.
func (r *RedoLogManager) ConfigureGroupCommit(window time.Duration, maxBatchSize int) error {
	if r == nil || r.groupCommit == nil {
		return fmt.Errorf("group commit is not initialized")
	}
	if window <= 0 {
		return fmt.Errorf("group commit window must be positive")
	}
	if maxBatchSize <= 0 {
		return fmt.Errorf("group commit batch size must be positive")
	}
	gc := r.groupCommit
	gc.mu.Lock()
	gc.windowDuration, gc.maxBatchSize = window, maxBatchSize
	gc.mu.Unlock()
	return nil
}

// GetGroupCommitStats returns a snapshot of asynchronous commit batching
// metrics.  The returned value is detached from the manager and safe for the
// caller to retain.
func (r *RedoLogManager) GetGroupCommitStats() *GroupCommitStats {
	if r == nil || r.groupCommit == nil {
		return nil
	}
	return r.groupCommit.GetStats()
}

// EnableLogArchival mirrors flushed redo entries to a rotating archival
// stream while retaining redo.log as the authoritative recovery source.
// Archival is opt-in so existing deployments keep their current recovery
// layout and can introduce retention independently.
func (r *RedoLogManager) EnableLogArchival(archiveDir string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed.Load() {
		return os.ErrClosed
	}
	if r.logArchiver != nil {
		return fmt.Errorf("redo log archival is already enabled")
	}
	archiver, err := NewLogArchiver(r.logDir, archiveDir)
	if err != nil {
		return fmt.Errorf("create redo log archiver: %w", err)
	}
	r.logArchiver = archiver
	archiver.Start()
	return nil
}

// backgroundFlush 后台定期刷新
func (r *RedoLogManager) backgroundFlush() {
	ticker := time.NewTicker(r.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			r.Flush(uint64(r.lsnManager.GetCurrentLSN()))
		case <-r.shutdown:
			return
		}
	}
}

// groupCommitWorker 组提交工作协程
func (r *RedoLogManager) groupCommitWorker() {
	for {
		select {
		case req := <-r.pendingCommits:
			// 收集一批请求
			batch := []*CommitRequest{req}
			timer := time.NewTimer(r.groupCommit.GetWindowDuration())
			maxBatchSize := r.groupCommit.GetMaxBatchSize()
			if maxBatchSize <= 0 {
				maxBatchSize = 1
			}

			// 收集更多请求或超时
			collecting := maxBatchSize > 1
			for collecting {
				select {
				case req := <-r.pendingCommits:
					batch = append(batch, req)
					if len(batch) >= maxBatchSize {
						collecting = false
					}
				case <-timer.C:
					collecting = false
				case <-r.shutdown:
					collecting = false
				}
			}

			timer.Stop()
			// 执行组提交
			r.executeGroupCommit(batch)

		case <-r.shutdown:
			// Close must not strand callbacks already accepted into the queue.
			for {
				select {
				case req := <-r.pendingCommits:
					if req != nil {
						r.executeGroupCommit([]*CommitRequest{req})
					}
				default:
					return
				}
			}
		}
	}
}

// executeGroupCommit 执行组提交
func (r *RedoLogManager) executeGroupCommit(batch []*CommitRequest) {
	if len(batch) == 0 {
		return
	}

	// 找到最大LSN
	var maxLSN uint64
	for _, req := range batch {
		if req.LSN == 0 {
			maxLSN = 0
			break
		}
		if req.LSN > maxLSN {
			maxLSN = req.LSN
		}
	}

	start := time.Now()
	// 一次性刷新到最大LSN
	err := r.flushAccepted(maxLSN)
	r.pendingFsyncs.Add(-int64(len(batch)))
	if r.groupCommit != nil {
		r.groupCommit.RecordCommit(len(batch), time.Since(start))
	}

	// 通知所有请求
	for _, req := range batch {
		if req.Callback != nil {
			req.Callback(err)
		}
		select {
		case req.Done <- err:
		default:
		}
	}
}

// Recover 从日志文件恢复
// 【修复TXN-001】此方法已废弃，应使用CrashRecovery进行完整的三阶段恢复
// 保留此方法仅用于向后兼容，实际恢复应使用RecoverWithCrashRecovery
func (r *RedoLogManager) Recover() error {
	// 读取最后的检查点LSN
	checkpointLSN, err := r.readCheckpointLSN()
	if err != nil {
		// 如果没有检查点，从LSN 0开始
		checkpointLSN = 0
	}

	// 创建CrashRecovery实例（不带缓冲池和存储管理器）
	// 这是简化版本，仅用于基本恢复
	crashRecovery := NewCrashRecovery(r, nil, checkpointLSN)

	// 执行完整的三阶段恢复
	return crashRecovery.Recover()
}

// RecoverWithCrashRecovery 使用CrashRecovery进行完整恢复
// 【修复TXN-001】推荐使用此方法进行崩溃恢复
func (r *RedoLogManager) RecoverWithCrashRecovery(
	undoLogManager *UndoLogManager,
	bufferPoolManager BufferPoolInterface,
	storageManager StorageInterface,
) error {
	// 读取最后的检查点LSN
	checkpointLSN, err := r.readCheckpointLSN()
	if err != nil {
		// 如果没有检查点，从LSN 0开始
		checkpointLSN = 0
	}

	// 创建CrashRecovery实例
	crashRecovery := NewCrashRecovery(r, undoLogManager, checkpointLSN)
	crashRecovery.SetBufferPoolManager(bufferPoolManager)
	crashRecovery.SetStorageManager(storageManager)

	// 执行完整的三阶段恢复
	if err := crashRecovery.Recover(); err != nil {
		return fmt.Errorf("崩溃恢复失败: %v", err)
	}

	// 验证恢复结果
	if err := crashRecovery.ValidateRecovery(); err != nil {
		return fmt.Errorf("恢复验证失败: %v", err)
	}

	return nil
}

// readCheckpointLSN 读取检查点LSN
func (r *RedoLogManager) readCheckpointLSN() (uint64, error) {
	checkpointFile := filepath.Join(r.logDir, "redo_checkpoint")
	file, err := os.Open(checkpointFile)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	var checkpointLSN uint64
	if err := binary.Read(file, binary.BigEndian, &checkpointLSN); err != nil {
		return 0, err
	}

	return checkpointLSN, nil
}

// replayLogEntry 重放单条日志
// 【已废弃】此方法已废弃，实际重放逻辑在CrashRecovery中实现
// 保留此方法仅用于向后兼容
func (r *RedoLogManager) replayLogEntry(entry *RedoLogEntry) error {
	// 根据日志类型执行不同的重放操作
	switch entry.Type {
	case LOG_TYPE_INSERT, LOG_TYPE_UPDATE, LOG_TYPE_DELETE:
		// 数据修改操作：需要应用到页面
		return r.replayDataModification(entry)

	case LOG_TYPE_PAGE_CREATE, LOG_TYPE_PAGE_DELETE, LOG_TYPE_PAGE_MODIFY:
		// 页面操作：需要应用到页面管理器
		return r.replayPageOperation(entry)

	case LOG_TYPE_TXN_BEGIN, LOG_TYPE_TXN_COMMIT, LOG_TYPE_TXN_ROLLBACK:
		// 事务操作：记录事务状态
		return r.replayTransactionOperation(entry)

	case LOG_TYPE_CHECKPOINT:
		// 检查点：更新检查点信息
		r.lastCheckpoint = entry.LSN
		r.checkpointTime = entry.Timestamp
		return nil

	default:
		// 未知类型：记录警告但继续
		return nil
	}
}

// replayDataModification 重放数据修改操作
// 【已废弃】实际重放逻辑在CrashRecovery.redoInsert/redoUpdate/redoDelete中实现
func (r *RedoLogManager) replayDataModification(entry *RedoLogEntry) error {
	// 注意：这里需要缓冲池管理器的支持
	// 由于当前架构中RedoLogManager不直接持有BufferPoolManager引用
	// 实际的重放逻辑应该在CrashRecovery中完成
	// 这里只是记录需要重放的日志
	return nil
}

// replayPageOperation 重放页面操作
// 【已废弃】实际重放逻辑在CrashRecovery.redoPageCreate/redoPageDelete/redoPageModify中实现
func (r *RedoLogManager) replayPageOperation(entry *RedoLogEntry) error {
	// 页面操作的重放逻辑
	// 实际实现需要页面管理器的支持
	return nil
}

// replayTransactionOperation 重放事务操作
// 【已废弃】实际事务状态跟踪在CrashRecovery.analysisPhase中实现
func (r *RedoLogManager) replayTransactionOperation(entry *RedoLogEntry) error {
	// 事务操作的重放逻辑
	// 主要用于跟踪事务状态
	return nil
}

// Checkpoint 创建检查点
func (r *RedoLogManager) Checkpoint() error {
	r.enqueue.RLock()
	defer r.enqueue.RUnlock()
	if r.closed.Load() {
		return os.ErrClosed
	}
	if w := r.pages; w != nil {
		w.gate.Lock()
		defer w.gate.Unlock()
		if r.closed.Load() {
			return os.ErrClosed
		}
		if err := w.checkpointLocked(); err != nil {
			return err
		}
	}
	// Capture the transaction boundary before waiting. Later appends cannot
	// move the checkpoint beyond the durable prefix.
	r.mu.RLock()
	lsn := uint64(r.lsnManager.GetCurrentLSN())
	r.mu.RUnlock()
	if err := r.submitRedo(lsn); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := replaceSynced(filepath.Join(r.logDir, "redo_checkpoint"), binary.BigEndian.AppendUint64(nil, lsn)); err != nil {
		return err
	}
	r.lastCheckpoint = lsn
	r.checkpointTime = time.Now()
	return nil
}

// Close 关闭日志管理器
func (r *RedoLogManager) Close() error {
	// 幂等关闭，避免重复 close 导致 panic
	r.closeOnce.Do(func() { r.closeErr = r.closeRedo() })
	return r.closeErr
}

func (r *RedoLogManager) closeRedo() error {
	r.enqueue.Lock()
	r.closed.Store(true)
	close(r.shutdown)
	r.enqueue.Unlock()
	// Drain checkpoint projections admitted before the close flag.
	if w := r.pages; w != nil {
		w.gate.Lock()
		w.gate.Unlock()
	}
	r.workerWg.Wait()
	flushErr := r.submitRedo(0)
	close(r.pipeline.writeQ)
	<-r.pipeline.stopped
	var pageErr error
	if w := r.pages; w != nil {
		w.gate.Lock()
		pageErr = w.closeFile()
		w.gate.Unlock()
	}
	r.mu.Lock()
	logFile, archiver := r.logFile, r.logArchiver
	r.logFile = nil
	r.logArchiver = nil
	r.mu.Unlock()
	if archiver != nil {
		archiver.Stop()
	}
	return errors.Join(logFile.Close(), pageErr, flushErr)
}

// GetLSNManager 获取LSN管理器
func (r *RedoLogManager) GetLSNManager() *LSNManager {
	return r.lsnManager
}

// HasCommittedTransaction reports whether the flushed redo stream contains a
// durable transaction commit marker. The engine's higher-level transaction
// journal can therefore recover a storage commit even when the process died
// before its replication/GTID publication record was appended.
func (r *RedoLogManager) HasCommittedTransaction(trxID int64) (bool, error) {
	if r == nil {
		return false, nil
	}
	if r.pages != nil && r.pages.committedUnified(trxID) {
		return true, nil
	}
	r.mu.RLock()
	size := r.pipeline.durableBytes
	r.mu.RUnlock()
	if size == 0 {
		return false, nil
	}
	file, err := os.Open(filepath.Join(r.logDir, "redo.log"))
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	stream := io.LimitReader(file, size)
	var header [27]byte
	for {
		if _, err := io.ReadFull(stream, header[:]); err != nil {
			if err == io.EOF {
				return false, nil
			}
			return false, err
		}
		if int64(binary.BigEndian.Uint64(header[8:])) == trxID && header[24] == LOG_TYPE_TXN_COMMIT {
			return true, nil
		}
		if _, err := io.CopyN(io.Discard, stream, int64(binary.BigEndian.Uint16(header[25:]))); err != nil {
			return false, err
		}
	}
}

// GetStats 获取Redo Log统计信息
func (r *RedoLogManager) GetStats() *RedoLogStats {
	r.mu.RLock()
	defer r.mu.RUnlock()

	stats := &RedoLogStats{
		TransactionWrittenLSN:    r.pipeline.written,
		TransactionDurableLSN:    r.pipeline.durable,
		TransactionWrites:        r.pipeline.writes,
		TransactionSyncs:         r.pipeline.syncs,
		TransactionFlushRequests: r.pipeline.requests,
		CurrentLSN:               uint64(r.lsnManager.GetCurrentLSN()),
		LastCheckpoint:           r.lastCheckpoint,
		BufferSize:               r.logBufferSize,
		BufferedLogs:             len(r.logBuffer),
		PendingCommits:           len(r.pendingCommits),
		PendingFsyncs:            int(r.pendingFsyncs.Load()),
	}
	if w := r.pages; w != nil {
		w.mu.Lock()
		stats.PageDurableLSN = w.durable
		stats.PageCheckpointLSN = w.checkpoint
		stats.PageWALBytes = w.size
		stats.PageWALSegments = len(w.segments)
		stats.PageDeltaGroups = w.deltaGroups
		stats.PageDeltaBytesSaved = w.deltaBytesSaved
		stats.PageSyncs = w.syncs
		stats.UnifiedGroups, stats.UnifiedTransactions = w.unifiedGroups, w.unifiedTransactions
		stats.PagesReplayed = w.replayed
		stats.PagesSkipped = w.skipped
		w.mu.Unlock()
		stats.PageGroups = w.mtrs.GetStats().CommittedMTRs
	}
	return stats
}

// GetFileSnapshot returns the live metadata for the redo log file owned by
// this manager. xmysql currently uses one append-only redo.log rather than
// MySQL's circular multi-file redo log; callers should therefore treat this
// as the single-file compatibility projection, not as a complete active-file
// inventory.
func (r *RedoLogManager) GetFileSnapshot() (*RedoLogFileSnapshot, error) {
	if r == nil {
		return nil, fmt.Errorf("redo log manager is nil")
	}
	r.mu.RLock()
	defer r.mu.RUnlock()

	fileName := filepath.Join(r.logDir, "redo.log")
	var fileInfo os.FileInfo
	var err error
	if r.logFile != nil {
		fileName = r.logFile.Name()
		fileInfo, err = r.logFile.Stat()
	} else {
		fileInfo, err = os.Stat(fileName)
	}
	if err != nil {
		return nil, err
	}

	return &RedoLogFileSnapshot{
		FileID:        0,
		FileName:      fileName,
		StartLSN:      r.lastCheckpoint,
		EndLSN:        uint64(r.lsnManager.GetCurrentLSN()),
		SizeInBytes:   fileInfo.Size(),
		IsFull:        false,
		ConsumerLevel: 0,
	}, nil
}

// RedoLogFileSnapshot is the source-backed subset used by
// performance_schema.innodb_redo_log_files.
type RedoLogFileSnapshot struct {
	FileID        uint64 `json:"file_id"`
	FileName      string `json:"file_name"`
	StartLSN      uint64 `json:"start_lsn"`
	EndLSN        uint64 `json:"end_lsn"`
	SizeInBytes   int64  `json:"size_in_bytes"`
	IsFull        bool   `json:"is_full"`
	ConsumerLevel int64  `json:"consumer_level"`
}

// RedoLogStats Redo日志统计信息
type RedoLogStats struct {
	TransactionWrittenLSN    uint64 `json:"transaction_written_lsn"`
	TransactionDurableLSN    uint64 `json:"transaction_durable_lsn"`
	TransactionWrites        uint64 `json:"transaction_writes"`
	TransactionSyncs         uint64 `json:"transaction_syncs"`
	TransactionFlushRequests uint64 `json:"transaction_flush_requests"`
	PageCheckpointLSN        uint64 `json:"page_checkpoint_lsn"`
	PageDurableLSN           uint64 `json:"page_durable_lsn"`
	PageDeltaGroups          uint64 `json:"page_delta_groups"`
	PageDeltaBytesSaved      uint64 `json:"page_delta_bytes_saved"`
	PageWALSegments          int    `json:"page_wal_segments"`
	PageWALBytes             int64  `json:"page_wal_bytes"`
	PageGroups               uint64 `json:"page_groups"`
	PageSyncs                uint64 `json:"page_syncs"`
	UnifiedGroups            uint64 `json:"unified_groups"`
	UnifiedTransactions      uint64 `json:"unified_transactions"`
	PagesReplayed            uint64 `json:"pages_replayed"`
	PagesSkipped             uint64 `json:"pages_skipped"`
	CurrentLSN               uint64 `json:"current_lsn"`
	LastCheckpoint           uint64 `json:"last_checkpoint"`
	BufferSize               int    `json:"buffer_size"`
	BufferedLogs             int    `json:"buffered_logs"`
	PendingCommits           int    `json:"pending_commits"`
	PendingFsyncs            int    `json:"pending_fsyncs"`
}

// CommitRequest 提交请求
type CommitRequest struct {
	LSN      uint64      // 需要提交到的LSN
	Callback func(error) // 完成回调
	Done     chan error  // 完成通知
}
