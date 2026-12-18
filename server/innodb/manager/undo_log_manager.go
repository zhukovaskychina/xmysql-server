package manager

import (
	"bytes"
	"errors"
	"fmt"
	formatmvcc "github.com/zhukovaskychina/xmysql-server/server/innodb/storage/format/mvcc"

	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zhukovaskychina/xmysql-server/logger"
)

// UndoLogManager 撤销日志管理器
type UndoLogManager struct {
	points        map[int64]*pointWrite // private, not part of durable history
	history       historyBudget
	reclaimer     undoReclaimer
	retired       retiredBlobs
	purgeMu       sync.Mutex
	purgeStopped  bool
	purgeWorkers  int
	control       purgeControl
	releasedPages uint64
	mu            sync.RWMutex
	logs          map[int64][]UndoLogEntry // 事务ID -> Undo日志列表
	undoDir       string                   // Undo日志目录
	group         undoGroup
	pages         undoPages
	writeGroups   uint64
	undoFile      *os.File // Undo日志文件

	// 事务状态跟踪
	activeTxns    map[int64]bool // 活跃事务集合
	oldestTxnTime time.Time      // 最老事务开始时间

	// Purge相关
	purgeThreshold time.Duration // Purge阈值（事务提交后多久可清理）
	lastCompaction time.Time
	purgeChan      chan struct{} // Purge通知通道
	shutdown       chan struct{} // 关闭信号
	closed         bool

	// 回滚执行器
	rollbackExecutor RollbackExecutor // 回滚操作执行器

	// 格式化器
	formatter *UndoLogFormatter // Undo日志格式化器

	// 版本链管理
	versionChains map[uint64]*VersionChain // 记录ID -> 版本链
	versionMu     sync.RWMutex             // 版本链锁

	// CLR（补偿日志记录）管理
	clrLogs map[int64][]uint64 // 事务ID -> CLR LSN列表
	clrMu   sync.RWMutex       // CLR锁

	highLSN   uint64
	highTx    int64
	failure   error
	committed map[int64]time.Time
	// viewsMu protects pins independently of page IO. When both locks are
	// needed, acquire mu before viewsMu.
	viewsMu                          sync.RWMutex
	views                            map[*formatmvcc.ReadView]bool
	reverting                        map[int64]bool
	reclaimable, purged, compactions uint64
	totalLogs                        int
	worker                           sync.WaitGroup
	links                            map[uint64]*rowLink
	rows                             rowVersions
	changes                          map[string]ClusteredChanges
	rowRollback                      func(UndoLogEntry) error
}

// NewUndoLogManager 创建新的撤销日志管理器
func NewUndoLogManager(undoDir string) (*UndoLogManager, error) {
	if err := os.MkdirAll(undoDir, 0755); err != nil {
		return nil, err
	}

	undoFile, err := os.OpenFile(
		filepath.Join(undoDir, "undo.log"),
		os.O_CREATE|os.O_RDWR,
		0600,
	)
	if err != nil {
		return nil, err
	}

	manager := &UndoLogManager{
		history:      historyBudget{limit: 64 << 20},
		retired:      make(retiredBlobs),
		purgeWorkers: 4,
		logs:         make(map[int64][]UndoLogEntry),
		activeTxns:   make(map[int64]bool),
		undoDir:      undoDir,
		undoFile:     undoFile,

		purgeThreshold: 5 * time.Minute, // 默认5分钟后清理
		purgeChan:      make(chan struct{}, 1),
		shutdown:       make(chan struct{}),
		formatter:      NewUndoLogFormatter(),
		versionChains:  make(map[uint64]*VersionChain),
		clrLogs:        make(map[int64][]uint64),
		links:          make(map[uint64]*rowLink),
		rows:           rowVersions{},
		changes:        make(map[string]ClusteredChanges),
		committed:      map[int64]time.Time{}, views: map[*formatmvcc.ReadView]bool{}, reverting: map[int64]bool{},
	}

	err = manager.loadFile()
	if err == nil {
		err = manager.trimUnpublishedPages()
	}
	if err != nil {
		_ = manager.pages.close()
		if manager.undoFile != nil {
			_ = manager.undoFile.Close()
		}
		return nil, err
	}
	manager.worker.Add(1)
	go manager.purgeWorker()

	return manager, nil
}

// SetRollbackExecutor 设置回滚执行器
func (u *UndoLogManager) SetRollbackExecutor(executor RollbackExecutor) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.rollbackExecutor = executor
}

// Append 追加一条撤销日志
func (u *UndoLogManager) Append(entry *UndoLogEntry) error {
	return u.submit(&undoRequest{entry: entry})
}

// GetCurrentLSN 获取事务当前的LSN（最后一条Undo日志的LSN）
func (u *UndoLogManager) GetCurrentLSN(txID int64) uint64 {
	u.mu.RLock()
	defer u.mu.RUnlock()
	if p := u.points[txID]; p != nil {
		return p.row.LSN
	}

	logs, exists := u.logs[txID]
	if !exists || len(logs) == 0 {
		return 0
	}

	// 返回最后一条Undo日志的LSN
	return logs[len(logs)-1].LSN
}

// Rollback 回滚指定事务
// 完整实现：
// 1. 按LSN倒序回滚所有Undo日志
// 2. 写入CLR（补偿日志记录）确保回滚操作可恢复
// 3. 正确更新MVCC版本链
// 4. 支持部分回滚（Savepoint）
func (u *UndoLogManager) Rollback(txID int64) error { return u.rollbackAfter(txID, 0, true) }
func (u *UndoLogManager) PartialRollback(txID int64, lsn uint64) error {
	return u.rollbackAfter(txID, lsn, false)
}

func (u *UndoLogManager) rollbackAfter(id int64, lsn uint64, finish bool) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.waitUndoLocked(id)
	if p := u.points[id]; p != nil && p.row.LSN > lsn {
		delete(u.points, id)
	}
	if !u.committed[id].IsZero() || u.reverting[id] {
		return errors.New("transaction already committed or rolling back")
	}
	if !u.activeTxns[id] {
		if !finish && lsn != 0 {
			return errors.New("transaction not found")
		}
		return nil
	}
	entries := u.logs[id]
	keep := 0
	if lsn != 0 {
		for i := range entries {
			if entries[i].LSN == lsn {
				keep = i + 1
				break
			}
		}
		if keep == 0 {
			return fmt.Errorf("savepoint LSN %d not found", lsn)
		}
	}
	u.reverting[id] = true
	defer delete(u.reverting, id)
	for i := len(entries) - 1; i >= keep; i-- {
		e, readErr := u.materialize(entries[i])
		if readErr != nil {
			return readErr
		}
		e.Data = bytes.Clone(e.Data)
		executor, handler, reclaimer := u.rollbackExecutor, u.rowRollback, u.reclaimer
		u.mu.Unlock()
		var err error
		if e.Type == LOG_TYPE_CLUSTERED && handler != nil {
			err = handler(e)
		} else {
			err = u.executeUndoLogRollback(executor, &e)
		}
		var record RetiredRecord
		var tasks []byte
		if err == nil {
			record, err = reclaimer.collect(e, true)
		}
		if err == nil {
			tasks, err = packReclaims(record.Blobs)
		}
		if err == nil {
			// The rollback owner holds the row locks and u.reverting[id].
			// Share the writer and fsync with unrelated before-images. The
			// last compensation and finish marker have one durability fence.
			err = u.submit(&undoRequest{entry: &e, compensate: &undoCompensation{
				record: record, tasks: tasks, finish: finish && i == 0,
			}})
		}
		u.mu.Lock()
		if err != nil {
			return fmt.Errorf("failed to execute undo log LSN=%d: %w", e.LSN, err)
		}
	}
	if finish {
		if len(entries) == 0 {
			if err := u.persistLocked(undoFinished, UndoLogEntry{TrxID: id}); err != nil {
				return err
			}
		}
		delete(u.logs, id)
		delete(u.activeTxns, id)
		u.updateOldestLocked()
	}
	if u.reclaimable > 0 && (len(u.logs) == 0 || u.reclaimable >= 128) {
		u.wakePurge(500 * time.Millisecond)
	}
	return nil
}

// executeUndoLogRollback 执行单条Undo日志的回滚
// 根据不同的操作类型（INSERT/UPDATE/DELETE）调用对应的回滚方法
func (u *UndoLogManager) executeUndoLogRollback(executor RollbackExecutor, entry *UndoLogEntry) error {
	if executor == nil {
		return fmt.Errorf("rollback executor not set")
	}

	var err error
	switch entry.Type {
	case LOG_TYPE_INSERT:
		// INSERT的回滚：删除记录
		logger.Debugf("    ↩️  Rollback INSERT: Delete record (tableID=%d, recordID=%d)",
			entry.TableID, entry.RecordID)
		err = executor.DeleteRecord(entry.TableID, entry.RecordID, entry.Data)

	case LOG_TYPE_UPDATE:
		// UPDATE的回滚：恢复旧值
		bitmap, oldData, parseErr := u.formatter.ParseUpdateUndo(entry.Data)
		if parseErr != nil {
			return fmt.Errorf("failed to parse UPDATE undo data: %v", parseErr)
		}
		logger.Debugf("    ↩️  Rollback UPDATE: Restore old values (tableID=%d, recordID=%d)",
			entry.TableID, entry.RecordID)
		err = executor.UpdateRecord(entry.TableID, entry.RecordID, oldData, bitmap)

	case LOG_TYPE_DELETE:
		// DELETE的回滚：重新插入
		logger.Debugf("    ↩️  Rollback DELETE: Re-insert record (tableID=%d, recordID=%d)",
			entry.TableID, entry.RecordID)
		err = executor.InsertRecord(entry.TableID, entry.RecordID, entry.Data)

	default:
		return fmt.Errorf("unknown undo log type: %d", entry.Type)
	}

	if err != nil {
		return fmt.Errorf("rollback execution failed: %v", err)
	}

	return nil
}

// updateVersionChain 更新版本链
// 回滚时需要从版本链中移除对应的版本
func (u *UndoLogManager) updateVersionChain(log *UndoLogEntry) error {
	u.versionMu.Lock()
	defer u.versionMu.Unlock()

	chain, exists := u.versionChains[log.RecordID]
	if !exists {
		// 版本链不存在，可能已被清理，不算错误
		logger.Debugf("    ℹ️  Version chain not found for recordID=%d (may be purged)", log.RecordID)
		return nil
	}

	// 从版本链中移除此Undo日志对应的版本
	removed := chain.RemoveVersion(log.LSN)
	if removed {
		logger.Debugf("    🗑️  Removed version LSN=%d from version chain (recordID=%d)",
			log.LSN, log.RecordID)
	} else {
		logger.Debugf("    ℹ️  Version LSN=%d not found in chain (recordID=%d)",
			log.LSN, log.RecordID)
	}

	return nil
}

// Cleanup 清理事务的Undo日志
func (u *UndoLogManager) Cleanup(txID int64) {
	u.purgeMu.Lock()
	defer u.purgeMu.Unlock()
	u.mu.Lock()
	defer u.mu.Unlock()
	u.waitUndoLocked(txID)
	if u.reverting[txID] || u.neededLocked(txID) {
		return
	}
	if _, ok := u.logs[txID]; ok {
		if err := u.persistLocked(undoFinished, UndoLogEntry{TrxID: txID}); err != nil {
			return
		}
		u.reclaimable++
	}
	u.cleanupLocked(txID)
}

// cleanupLocked 清理事务（已加锁）
func (u *UndoLogManager) cleanupLocked(txID int64) {
	for _, e := range u.logs[txID] {
		u.history.used -= u.entryBytes(e)
		u.indexRowLocked(e, false)
	}
	u.totalLogs -= len(u.logs[txID])
	delete(u.logs, txID)
	delete(u.activeTxns, txID)

	wasCommitted := !u.committed[txID].IsZero()
	delete(u.committed, txID)
	// Purge removes committed entries only. Recomputing the active
	// minimum for each retired transaction makes the entire batch O(N*A).
	u.ClearCLRLogs(txID)
	if wasCommitted {
		return
	}
	u.updateOldestLocked()
}
func (u *UndoLogManager) updateOldestLocked() {
	if len(u.activeTxns) == 0 {
		u.oldestTxnTime = time.Time{}
	} else {
		oldestTime := time.Now()
		for txID := range u.activeTxns {
			if entries := u.logs[txID]; len(entries) > 0 {
				if entries[0].Timestamp.Before(oldestTime) {
					oldestTime = entries[0].Timestamp
				}
			}
		}
		u.oldestTxnTime = oldestTime
	}
}

// SetPurgeThreshold 设置Purge阈值
func (u *UndoLogManager) SetPurgeThreshold(threshold time.Duration) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if threshold < u.purgeThreshold && len(u.committed) > 0 {
		u.wakePurge(0)
	}
	u.purgeThreshold = threshold
}

// GetPurgeThreshold 获取Purge阈值
func (u *UndoLogManager) GetPurgeThreshold() time.Duration {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.purgeThreshold
}

// GetActiveTxns 获取活跃事务列表
func (u *UndoLogManager) GetActiveTxns() []int64 {
	u.mu.RLock()
	defer u.mu.RUnlock()

	txns := make([]int64, 0, len(u.activeTxns))
	for txID := range u.activeTxns {
		txns = append(txns, txID)
	}
	return txns
}

// GetOldestTxnTime 获取最老事务的开始时间
func (u *UndoLogManager) GetOldestTxnTime() time.Time {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.oldestTxnTime
}

// Recover 从Undo日志文件恢复
func (u *UndoLogManager) Recover() error {
	// Opening the file already replays the stream before the worker starts.
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.closed {
		return os.ErrClosed
	}
	return u.failure
}

// StopPurge fences the background and explicit workers before storage closes.
func (u *UndoLogManager) StopPurge() {
	u.mu.Lock()
	if !u.purgeStopped {
		u.purgeStopped = true
		close(u.shutdown)
	}
	u.mu.Unlock()
	// Signal sleepers first, then fence any pass already past purgeStatus.
	u.purgeMu.Lock()
	u.purgeMu.Unlock()
	u.worker.Wait()
}
func (u *UndoLogManager) Close() error {
	u.StopPurge()
	u.mu.Lock()
	u.waitUndoLocked(0)
	if !u.closed {
		u.closed = true
	}
	defer u.mu.Unlock()
	if err := u.pages.close(); err != nil {
		u.failure = errors.Join(u.failure, err)
	}
	if u.undoFile == nil {
		return u.failure
	}
	err := errors.Join(u.group.reserve.trim(u.undoFile), u.undoFile.Close())
	u.undoFile = nil
	return errors.Join(err, u.failure)
}

// GetLogs 获取指定事务的Undo日志列表
func (u *UndoLogManager) GetLogs(txID int64) []UndoLogEntry {
	u.mu.RLock()
	defer u.mu.RUnlock()

	logs, exists := u.logs[txID]
	if !exists {
		return []UndoLogEntry{}
	}

	// 返回副本，避免外部修改
	result := make([]UndoLogEntry, len(logs))
	copy(result, logs)
	for i := range result {
		e, err := u.materialize(result[i])
		if err != nil {
			logger.Errorf("undo lookup failed: %v", err)
			return nil
		}
		result[i].Data = bytes.Clone(e.Data)
		result[i].slot = undoSlot{}
	}
	return result
}

// GetStats 获取Undo Log统计信息
func (u *UndoLogManager) GetStats() *UndoLogStats {
	u.mu.RLock()
	defer u.mu.RUnlock()

	u.viewsMu.RLock()
	activeViews := len(u.views)
	u.viewsMu.RUnlock()
	var plan PurgePlan
	if last := u.control.last.Load(); last != nil {
		plan = *last
	}
	return &UndoLogStats{
		PurgePlan: plan, PurgePauses: u.control.pauses.Load(),
		PendingBlobs: len(u.retired),
		Pages:        u.pages.count, ReleasedPages: u.releasedPages, PurgeWorkers: u.purgeWorkers,
		PurgedRows: u.reclaimer.rows, PurgedIndexes: u.reclaimer.indexes, FreedBlobs: u.reclaimer.blobs,
		WriteGroups:    u.writeGroups,
		ActiveTxns:     len(u.activeTxns),
		TotalLogs:      u.totalLogs,
		PendingPurge:   len(u.committed),
		ActiveViews:    activeViews,
		Purged:         u.purged,
		Compactions:    u.compactions,
		PurgeThreshold: u.purgeThreshold,
		OldestTxnTime:  u.oldestTxnTime,
	}
}

// UndoLogStats Undo日志统计信息
type UndoLogStats struct {
	PurgePlan                             PurgePlan
	PurgePauses                           uint64
	Pages                                 int64
	ReleasedPages                         uint64
	PurgeWorkers                          int
	PendingBlobs                          int `json:"pending_blobs"`
	PurgedRows, PurgedIndexes, FreedBlobs uint64
	WriteGroups                           uint64        `json:"write_groups"`
	Compactions                           uint64        `json:"compactions"`
	ActiveViews                           int           `json:"active_views"`
	Purged                                uint64        `json:"purged"`
	ActiveTxns                            int           `json:"active_txns"`
	TotalLogs                             int           `json:"total_logs"`
	PendingPurge                          int           `json:"pending_purge"`
	PurgeThreshold                        time.Duration `json:"purge_threshold"`
	OldestTxnTime                         time.Time     `json:"oldest_txn_time"`
}

// VersionChain MVCC版本链
type VersionChain struct {
	recordID uint64              // 记录ID
	versions []*VersionChainNode // 版本列表（从新到旧）
	mu       sync.RWMutex        // 版本链锁
}

// VersionChainNode 版本链节点
type VersionChainNode struct {
	txID      int64     // 创建此版本的事务ID
	lsn       uint64    // 日志序列号
	undoPtr   uint64    // 指向Undo日志的指针
	timestamp time.Time // 版本创建时间
	data      []byte    // 版本数据（可选，用于快速访问）
}

// NewVersionChain 创建新的版本链
func NewVersionChain(recordID uint64) *VersionChain {
	return &VersionChain{
		recordID: recordID,
		versions: make([]*VersionChainNode, 0),
	}
}

// AddVersion 添加新版本到版本链
func (vc *VersionChain) AddVersion(txID int64, lsn uint64, undoPtr uint64, data []byte) {
	vc.mu.Lock()
	defer vc.mu.Unlock()

	node := &VersionChainNode{
		txID:      txID,
		lsn:       lsn,
		undoPtr:   undoPtr,
		timestamp: time.Now(),
		data:      data,
	}

	// 插入到版本链头部（最新版本）
	vc.versions = append([]*VersionChainNode{node}, vc.versions...)
}

// RemoveVersion 从版本链中移除指定LSN的版本（用于回滚）
func (vc *VersionChain) RemoveVersion(lsn uint64) bool {
	vc.mu.Lock()
	defer vc.mu.Unlock()

	// 查找并移除指定LSN的版本
	for i, version := range vc.versions {
		if version.lsn == lsn {
			// 从版本链中移除此版本
			vc.versions = append(vc.versions[:i], vc.versions[i+1:]...)
			return true
		}
	}

	return false // 未找到指定LSN的版本
}

// GetVersion 获取指定事务可见的版本
func (vc *VersionChain) GetVersion(readView *ReadView) *VersionChainNode {
	vc.mu.RLock()
	defer vc.mu.RUnlock()

	// 从最新版本开始查找
	for _, version := range vc.versions {
		// 检查版本是否对当前ReadView可见
		if readView == nil || readView.IsVisible(version.txID) {
			return version
		}
	}

	return nil
}

// GetLatestVersion 获取最新版本
func (vc *VersionChain) GetLatestVersion() *VersionChainNode {
	vc.mu.RLock()
	defer vc.mu.RUnlock()

	if len(vc.versions) > 0 {
		return vc.versions[0]
	}
	return nil
}

// PurgeOldVersions 清理旧版本（在所有活跃事务之前的版本）
func (vc *VersionChain) PurgeOldVersions(oldestActiveTxID int64) int {
	vc.mu.Lock()
	defer vc.mu.Unlock()

	purgedCount := 0
	newVersions := make([]*VersionChainNode, 0)

	for _, version := range vc.versions {
		// 保留比最老活跃事务更新的版本
		if version.txID >= oldestActiveTxID {
			newVersions = append(newVersions, version)
		} else {
			purgedCount++
		}
	}

	// 至少保留一个版本
	if len(newVersions) == 0 && len(vc.versions) > 0 {
		newVersions = append(newVersions, vc.versions[len(vc.versions)-1])
		purgedCount--
	}

	vc.versions = newVersions
	return purgedCount
}

// ReadView MVCC读视图（简化版本，完整版本在mvcc包中）
type ReadView struct {
	creatorTxID int64   // 创建此ReadView的事务ID
	minTxID     int64   // 最小活跃事务ID
	maxTxID     int64   // 最大事务ID
	activeTxIDs []int64 // 活跃事务ID列表
}

// IsVisible 检查版本是否对当前ReadView可见
func (rv *ReadView) IsVisible(txID int64) bool {
	// 自己的修改总是可见
	if txID == rv.creatorTxID {
		return true
	}

	// 在ReadView创建之前提交的事务可见
	if txID < rv.minTxID {
		return true
	}

	// 在ReadView创建之后开始的事务不可见
	if txID >= rv.maxTxID {
		return false
	}

	// 检查是否在活跃事务列表中
	for _, activeTxID := range rv.activeTxIDs {
		if txID == activeTxID {
			return false // 活跃事务不可见
		}
	}

	return true // 已提交事务可见
}

// isAlreadyRolledBack 检查是否已经回滚过（通过CLR检查）
func (u *UndoLogManager) isAlreadyRolledBack(txID int64, lsn uint64) bool {
	u.clrMu.RLock()
	defer u.clrMu.RUnlock()

	clrList, exists := u.clrLogs[txID]
	if !exists {
		return false
	}

	// 检查LSN是否在CLR列表中
	for _, clrLSN := range clrList {
		if clrLSN == lsn {
			return true
		}
	}

	return false
}

// recordCLR 记录补偿日志（CLR）
// 用于标记某个Undo日志已被回滚，防止重复回滚
func (u *UndoLogManager) recordCLR(txID int64, clrLSN uint64, undoLSN uint64) {
	u.clrMu.Lock()
	defer u.clrMu.Unlock()

	if u.clrLogs[txID] == nil {
		u.clrLogs[txID] = make([]uint64, 0)
	}
	u.clrLogs[txID] = append(u.clrLogs[txID], undoLSN)

	logger.Debugf("📝 Recorded CLR: txn=%d, CLR_LSN=%d, Undo_LSN=%d",
		txID, clrLSN, undoLSN)
}

// updateVersionChainOnRollback 回滚时更新版本链
func (u *UndoLogManager) updateVersionChainOnRollback(entry *UndoLogEntry) {
	// 对于回滚操作，我们需要从版本链中移除对应的版本
	// 这里简化处理：标记版本为已回滚
	// 实际实现中可能需要更复杂的版本链管理

	// 注意：这是一个简化实现
	// 完整的实现需要与MVCC管理器协调
}

// BuildVersionChain 为记录构建版本链
func (u *UndoLogManager) BuildVersionChain(recordID uint64, txID int64) (*VersionChain, error) {
	u.mu.RLock()
	defer u.mu.RUnlock()
	u.versionMu.Lock()
	defer u.versionMu.Unlock()
	chain := NewVersionChain(recordID)
	for _, e := range u.logs[txID] {
		if e.RecordID == recordID {
			value, err := u.materialize(e)
			if err != nil {
				return nil, err
			}
			chain.AddVersion(e.TrxID, e.LSN, e.LSN, bytes.Clone(value.Data))
		}
	}
	u.versionChains[recordID] = chain
	return chain, nil
}

// TraverseVersionChain 遍历版本链，找到对 ReadView 可见的版本
// 这是 MVCC 的核心方法，用于实现快照隔离
//
// 参数:
//   - recordID: 记录ID
//   - readView: MVCC 读视图（来自 format/mvcc 包）
//
// 返回:
//   - *VersionChainNode: 可见的版本节点
//   - error: 错误信息
//
// 算法:
//  1. 获取记录的版本链
//  2. 从最新版本开始遍历
//  3. 对每个版本，使用 ReadView.IsVisible() 判断可见性
//  4. 返回第一个可见的版本
//
// 注意:
//   - 如果没有可见版本，返回错误
//   - 版本链按时间倒序排列（最新版本在前）
func (u *UndoLogManager) TraverseVersionChain(recordID uint64, readView interface{}) (*VersionChainNode, error) {
	u.versionMu.RLock()
	chain, exists := u.versionChains[recordID]
	u.versionMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("版本链不存在: recordID=%d", recordID)
	}

	// 从最新版本开始遍历
	chain.mu.RLock()
	defer chain.mu.RUnlock()

	if len(chain.versions) == 0 {
		return nil, fmt.Errorf("版本链为空: recordID=%d", recordID)
	}

	// 尝试类型断言 ReadView（支持两种 ReadView 类型）
	// 1. format/mvcc.ReadView (新版本，推荐)
	// 2. store/mvcc.ReadView (旧版本，已废弃)

	// 尝试新版本 ReadView
	type ReadViewInterface interface {
		IsVisible(txID uint64) bool
	}

	rv, ok := readView.(ReadViewInterface)
	if !ok {
		return nil, fmt.Errorf("无效的 ReadView 类型")
	}

	// 遍历版本链，找到第一个可见的版本
	for _, version := range chain.versions {
		if rv.IsVisible(uint64(version.txID)) {
			logger.Debugf("🔍 Found visible version: recordID=%d, txID=%d, LSN=%d",
				recordID, version.txID, version.lsn)
			return version, nil
		}
	}

	// 没有找到可见版本
	return nil, fmt.Errorf("没有可见版本: recordID=%d, 版本数=%d", recordID, len(chain.versions))
}

// GetVisibleVersion 获取对指定 ReadView 可见的记录版本数据
// 这是 TraverseVersionChain 的便捷包装方法
//
// 参数:
//   - recordID: 记录ID
//   - readView: MVCC 读视图
//
// 返回:
//   - []byte: 可见版本的数据
//   - uint64: 可见版本的 LSN
//   - error: 错误信息
func (u *UndoLogManager) GetVisibleVersion(recordID uint64, readView interface{}) ([]byte, uint64, error) {
	version, err := u.TraverseVersionChain(recordID, readView)
	if err != nil {
		return nil, 0, err
	}

	return bytes.Clone(version.data), version.lsn, nil
}

// GetVersionChainLength 获取版本链长度（用于监控和调试）
func (u *UndoLogManager) GetVersionChainLength(recordID uint64) int {
	u.versionMu.RLock()
	defer u.versionMu.RUnlock()

	chain, exists := u.versionChains[recordID]
	if !exists {
		return 0
	}

	chain.mu.RLock()
	defer chain.mu.RUnlock()

	return len(chain.versions)
}

// GetVersionChainInfo 获取版本链详细信息（用于调试）
func (u *UndoLogManager) GetVersionChainInfo(recordID uint64) map[string]interface{} {
	u.versionMu.RLock()
	defer u.versionMu.RUnlock()

	chain, exists := u.versionChains[recordID]
	if !exists {
		return map[string]interface{}{
			"exists": false,
		}
	}

	chain.mu.RLock()
	defer chain.mu.RUnlock()

	versions := make([]map[string]interface{}, 0, len(chain.versions))
	for _, v := range chain.versions {
		versions = append(versions, map[string]interface{}{
			"txID":      v.txID,
			"lsn":       v.lsn,
			"undoPtr":   v.undoPtr,
			"timestamp": v.timestamp,
			"dataSize":  len(v.data),
		})
	}

	return map[string]interface{}{
		"exists":       true,
		"recordID":     recordID,
		"versionCount": len(chain.versions),
		"versions":     versions,
	}
}

// GetVersionChain 获取记录的版本链
func (u *UndoLogManager) GetVersionChain(recordID uint64) *VersionChain {
	u.versionMu.RLock()
	defer u.versionMu.RUnlock()

	return u.versionChains[recordID]
}

// PurgeVersionChains 清理旧版本链
func (u *UndoLogManager) PurgeVersionChains() int {
	u.versionMu.Lock()
	defer u.versionMu.Unlock()

	// 获取最老的活跃事务ID
	u.mu.RLock()
	var oldestTxID int64 = 0
	for txID := range u.activeTxns {
		if oldestTxID == 0 || txID < oldestTxID {
			oldestTxID = txID
		}
	}
	u.mu.RUnlock()

	if oldestTxID == 0 {
		return 0 // 没有活跃事务
	}

	// 清理每个版本链中的旧版本
	totalPurged := 0
	for _, chain := range u.versionChains {
		purged := chain.PurgeOldVersions(oldestTxID)
		totalPurged += purged
	}

	return totalPurged
}

// ClearCLRLogs 清理事务的CLR日志
func (u *UndoLogManager) ClearCLRLogs(txID int64) {
	u.clrMu.Lock()
	defer u.clrMu.Unlock()

	delete(u.clrLogs, txID)
}

// IsRolledBack 检查指定LSN是否已回滚（公共方法用于测试）
func (u *UndoLogManager) IsRolledBack(txID int64, lsn uint64) bool {
	return u.isAlreadyRolledBack(txID, lsn)
}
