package manager

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	formatmvcc "github.com/zhukovaskychina/xmysql-server/server/innodb/storage/format/mvcc"
)

var (
	ErrInvalidTrxState = errors.New("invalid transaction state")
)

// 以下事务常量保留原名称以兼容现有调用方，数值统一由common定义。
// 全部调用方迁移并确认工程外兼容要求后，再移除这些转发名称。
// 长事务告警级别
const (
	LONG_TXN_LEVEL_WARNING  = common.LONG_TXN_LEVEL_WARNING  // 警告级别
	LONG_TXN_LEVEL_CRITICAL = common.LONG_TXN_LEVEL_CRITICAL // 严重级别
)

// 事务状态
const (
	TRX_STATE_NOT_STARTED = common.TRX_STATE_NOT_STARTED
	TRX_STATE_ACTIVE      = common.TRX_STATE_ACTIVE
	TRX_STATE_PREPARED    = common.TRX_STATE_PREPARED
	TRX_STATE_COMMITTED   = common.TRX_STATE_COMMITTED
	TRX_STATE_ROLLED_BACK = common.TRX_STATE_ROLLED_BACK
)

// 事务隔离级别
const (
	TRX_ISO_READ_UNCOMMITTED = common.TRX_ISO_READ_UNCOMMITTED
	TRX_ISO_READ_COMMITTED   = common.TRX_ISO_READ_COMMITTED
	TRX_ISO_REPEATABLE_READ  = common.TRX_ISO_REPEATABLE_READ
	TRX_ISO_SERIALIZABLE     = common.TRX_ISO_SERIALIZABLE
)

// Transaction 表示一个事务
type Transaction struct {
	point              pointTarget
	parent             *pointHandoff
	sealed             *commitTicket // under tm.mu, only the tail of a sealed unified batch
	prior              commitDependency
	coordinatorOwned   bool
	rollbackOnly       bool                 // selected deadlock victim, never commit partial work
	ID                 int64                // 事务ID
	State              uint8                // 事务状态
	IsolationLevel     uint8                // 隔离级别
	StartTime          time.Time            // 开始时间
	LastActiveTime     time.Time            // 最后活跃时间
	ReadView           *formatmvcc.ReadView // MVCC读视图
	purgeReadViewToken uint64               // UndoPurger registration token
	UndoLogs           []UndoLogEntry       // Undo日志
	RedoLogs           []RedoLogEntry       // Redo日志
	// CommitMetadata is an optional stable identity owned by the caller. It is
	// copied into the physical commit record so higher-level recovery state can
	// be correlated with the same WAL commit boundary.
	CommitMetadata []byte
	IsReadOnly     bool                  // 是否只读事务
	LockCount      int                   // 持有的锁数量
	UndoLogSize    uint64                // Undo日志大小
	Savepoints     map[string]*Savepoint // 保存点（新增）
}

// Savepoint 保存点
type Savepoint struct {
	Name         string    // 保存点名称
	LSN          uint64    // 保存点对应的LSN
	UndoLogCount int       // 保存点时的Undo日志数量
	RedoLogCount int       // 保存点时的Redo日志数量
	CreatedAt    time.Time // 创建时间
}

// LongTransactionAlert 长事务告警
type LongTransactionAlert struct {
	TrxID          int64         // 事务ID
	Level          string        // 告警级别
	Duration       time.Duration // 运行时长
	LockCount      int           // 持有的锁数量
	UndoLogSize    uint64        // Undo日志大小
	IsolationLevel uint8         // 隔离级别
	IsReadOnly     bool          // 是否只读
	Timestamp      time.Time     // 告警时间
	Message        string        // 告警消息
}

// LongTransactionConfig 长事务检测配置
type LongTransactionConfig struct {
	WarningThreshold  time.Duration // 警告阈值（默认30秒）
	CriticalThreshold time.Duration // 严重阈值（默认5分钟）
	CheckInterval     time.Duration // 检查间隔（默认10秒）
	AutoRollback      bool          // 是否自动回滚超时事务
	MaxLockCount      int           // 最大锁数量阈值
	MaxUndoLogSize    uint64        // 最大Undo日志大小阈值（字节）
}

// LongTransactionStats 长事务统计
type LongTransactionStats struct {
	sync.RWMutex
	TotalWarnings      uint64 // 总警告次数
	TotalCritical      uint64 // 总严重告警次数
	TotalAutoRollbacks uint64 // 总自动回滚次数
	CurrentLongTxns    int    // 当前长事务数量
	MaxDuration        time.Duration
	LastCheckTime      time.Time
}

// LongTransactionSnapshot is an immutable diagnostic view. Returning this
// shape keeps SHOW/monitoring callers from mutating live transaction state or
// racing with lock/undo counters updated by the transaction manager.
type LongTransactionSnapshot struct {
	ID             int64         `json:"id"`
	State          uint8         `json:"state"`
	IsolationLevel uint8         `json:"isolation_level"`
	StartTime      time.Time     `json:"start_time"`
	LastActiveTime time.Time     `json:"last_active_time"`
	Duration       time.Duration `json:"duration"`
	IsReadOnly     bool          `json:"is_read_only"`
	LockCount      int           `json:"lock_count"`
	UndoLogSize    uint64        `json:"undo_log_size"`
}

// TransactionSnapshot is a read-only view of an active transaction for
// information_schema and operational diagnostics. It deliberately contains
// only values owned by TransactionManager; session-specific SQL text and
// lock-table details are not inferred here.
type TransactionSnapshot struct {
	ID             int64
	State          uint8
	IsolationLevel uint8
	StartTime      time.Time
	LastActiveTime time.Time
	IsReadOnly     bool
	LockCount      int
	UndoLogSize    uint64
}

// TransactionManager 事务管理器
type TransactionManager struct {
	joint                  jointCommit
	ranges                 rangeDirectory
	mu                     sync.RWMutex
	nextTrxID              int64                  // 下一个事务ID
	transactionAllocations uint64                 // total logical transaction objects allocated
	activeRollbacks        atomic.Int64           // number of rollback operations currently executing
	activeTransactions     map[int64]*Transaction // 活跃事务
	finishing              map[int64]bool         // Commit or rollback owns the outcome while I/O runs outside mu.
	draining               bool
	outcomes               sync.WaitGroup

	// 日志管理器
	redoManager *RedoLogManager
	undoManager *UndoLogManager
	undoPurger  *UndoPurger

	// 默认配置
	defaultIsolationLevel uint8
	defaultTimeout        time.Duration

	// 长事务检测
	longTxnConfig  *LongTransactionConfig
	longTxnStats   *LongTransactionStats
	alertChan      chan *LongTransactionAlert
	monitorMu      sync.Mutex // serialize start and stop through the worker's exit
	monitorChanged chan struct{}
	stopMonitor    chan struct{}
	monitorRunning bool
	monitorWg      sync.WaitGroup
}

// NewTransactionManager 创建事务管理器
func NewTransactionManager(redoDir, undoDir string) (*TransactionManager, error) {
	redoManager, err := NewRedoLogManager(redoDir, 1000)
	if err != nil {
		return nil, fmt.Errorf("initialize redo log: %w", err)
	}

	undoManager, err := NewUndoLogManager(undoDir)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize undo log: %w", err), redoManager.Close())
	}

	undoManager.mu.Lock()
	undoManager.highLSN = max(undoManager.highLSN, redoManager.recoveredUndoHigh)
	undoManager.mu.Unlock()
	// 默认长事务检测配置
	longTxnConfig := &LongTransactionConfig{
		WarningThreshold:  30 * time.Second,  // 30秒警告
		CriticalThreshold: 5 * time.Minute,   // 5分钟严重告警
		CheckInterval:     10 * time.Second,  // 10秒检查一次
		AutoRollback:      false,             // 默认不自动回滚
		MaxLockCount:      1000,              // 最大1000个锁
		MaxUndoLogSize:    100 * 1024 * 1024, // 100MB Undo日志
	}

	tm := &TransactionManager{
		nextTrxID:             max(int64(1), redoManager.recoveredTxHigh, undoManager.reconcile(redoManager.recoveredCommits)),
		activeTransactions:    make(map[int64]*Transaction),
		finishing:             make(map[int64]bool),
		redoManager:           redoManager,
		undoManager:           undoManager,
		defaultIsolationLevel: common.TRX_ISO_REPEATABLE_READ,
		defaultTimeout:        time.Hour,
		longTxnConfig:         longTxnConfig,
		longTxnStats: &LongTransactionStats{
			LastCheckTime: time.Now(),
		},
		alertChan:      make(chan *LongTransactionAlert, 100),
		monitorChanged: make(chan struct{}, 1),
	}

	coord := &flushWindow{}
	undoManager.group.reserve.shared = coord
	redoManager.pipeline.control.shared = coord
	redoManager.recoveredCommits = nil
	tm.StartLongTransactionMonitor()

	return tm, nil
}

// GetRedoLogManager 获取Redo日志管理器
func (tm *TransactionManager) GetRedoLogManager() *RedoLogManager {
	return tm.redoManager
}

// GetUndoLogManager 获取Undo日志管理器
func (tm *TransactionManager) GetUndoLogManager() *UndoLogManager {
	return tm.undoManager
}

// Begin 开始新事务
func (tm *TransactionManager) Begin(isReadOnly bool, isolationLevel uint8) (*Transaction, error) {
	if err := tm.PointCommitError(); err != nil {
		return nil, err
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if tm.draining {
		return nil, ErrInvalidTrxState
	}

	// 分配事务ID
	trxID := atomic.AddInt64(&tm.nextTrxID, 1)

	// 创建事务对象
	trx := &Transaction{
		ID:             trxID,
		State:          common.TRX_STATE_ACTIVE,
		IsolationLevel: isolationLevel,
		StartTime:      time.Now(),
		LastActiveTime: time.Now(),
		IsReadOnly:     isReadOnly,
		Savepoints:     make(map[string]*Savepoint), // 初始化保存点map
	}
	tm.transactionAllocations++

	// 创建ReadView（对于RR和RC隔离级别）
	if isolationLevel >= common.TRX_ISO_READ_COMMITTED {
		trx.ReadView = tm.createReadView(trxID)
		tm.undoManager.pin(trx.ReadView)
		if tm.undoPurger != nil && trx.ReadView != nil {
			trx.purgeReadViewToken = tm.undoPurger.RegisterActiveReadView(trx.ReadView)
		}
	}

	// 记录活跃事务
	tm.activeTransactions[trxID] = trx

	return trx, nil
}

// GetTransactionAllocations returns the cumulative number of logical
// transaction objects allocated by this manager. The value is used by
// compatibility observability without exposing the active transaction map.
func (tm *TransactionManager) GetTransactionAllocations() int64 {
	if tm == nil {
		return 0
	}
	tm.mu.RLock()
	count := tm.transactionAllocations
	tm.mu.RUnlock()
	return int64(count)
}

// GetActiveRollbacks returns the number of rollback operations currently
// executing undo work. The counter covers full transaction rollback and
// rollback-to-savepoint operations, including rollback work invoked by the
// long-transaction monitor.
func (tm *TransactionManager) GetActiveRollbacks() int64 {
	if tm == nil {
		return 0
	}
	return tm.activeRollbacks.Load()
}

// Commit 提交事务
func (tm *TransactionManager) Commit(trx *Transaction) error {
	return tm.CommitWithJournal(trx, nil)
}

// CommitWithJournal keeps the transaction active and fences successors through
// journal and the group's final durability fence (unified or staged).
// The optional callback syncs an already staged journal. It must not
// mutate transaction state or publish any further page changes.
func (tm *TransactionManager) CommitWithJournal(trx *Transaction, journal func() error) error {
	if err := tm.PointCommitError(); err != nil {
		return err
	}
	tm.mu.Lock()
	if tm.draining || trx == nil || tm.activeTransactions[trx.ID] != trx || tm.ranges.waiting[trx.ID] != nil || trx.rollbackOnly || trx.State != common.TRX_STATE_ACTIVE || tm.finishing[trx.ID] {
		tm.mu.Unlock()
		return ErrInvalidTrxState
	}
	// Keep the transaction active for read views and purge until
	// its own commit marker has crossed the durability fence. A local
	// point chain may stage multiple versions, but publishes only a durable prefix.
	tm.finishing[trx.ID] = true
	followers := tm.ranges.pointFollowers(trx.ID)
	tm.outcomes.Add(1)
	tm.mu.Unlock()
	defer tm.outcomes.Done()
	start := time.Now()
	defer tm.joint.commit.record(start)
	if err := tm.flushJoint(trx, journal, followers); err != nil {
		// A rejected journal vote must wake its predecessor, even if
		// there is no subsequent client ROLLBACK.
		if parentErr := trx.parent.wait(); parentErr != nil {
			return parentErr
		}
		if failure := tm.PointCommitError(); failure != nil {
			return failure
		}
		tm.mu.Lock()
		delete(tm.finishing, trx.ID)
		tm.mu.Unlock()
		return err
	}
	return nil
}

// Publish a durable group in a single lifecycle critical section. Client
// goroutines stay asleep through both the redo fence and lock release.
func (tm *TransactionManager) publishCommitted(batch []*commitTicket) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	{
		// Keep finishing and all row locks fenced while awaiting an unrelated
		// Undo fsync. Never invert the lifecycle -> undo lock order. Fall back
		// to ordinary lock acquisition if new groups repeatedly get ahead.
		u := tm.undoManager
		for retries := 0; !u.mu.TryLock(); retries++ {
			if retries >= 2 {
				u.mu.Lock()
				break
			}
			tm.mu.Unlock()
			u.mu.Lock()
			// Never block in reverse lock order. If the lifecycle lock is
			// immediately available, retain our place between undo groups.
			if tm.mu.TryLock() {
				break
			}
			u.mu.Unlock()
			tm.mu.Lock()
		}
	}
	now := time.Now()
	changed := false
	for _, t := range batch {
		trx := t.tx
		trx.State = common.TRX_STATE_COMMITTED
		trx.LastActiveTime = now
		if t.unified {
			delete(tm.undoManager.points, trx.ID)
		}
		if tm.undoManager.activeTxns[trx.ID] {
			tm.undoManager.retainLocked(trx.ID, now)
			changed = true
		}
	}
	if changed {
		tm.undoManager.updateOldestLocked()
		tm.undoManager.wakePurge(tm.undoManager.purgeThreshold)
	}
	tm.undoManager.mu.Unlock()
	for _, t := range batch {
		trx := t.tx
		tm.finishPoint(t, nil)
		delete(tm.finishing, trx.ID)
		tm.ranges.releasing = commitDependency{tx: trx.ID, lsn: t.lsn, physical: t.unified}
		tm.ranges.release(trx.ID)
		tm.ranges.releasing = commitDependency{}
		delete(tm.activeTransactions, trx.ID)
		tm.unregisterPurgeReadViewLocked(trx)
	}
}

// Rollback 回滚事务
func (tm *TransactionManager) Rollback(trx *Transaction) error {
	tm.mu.Lock()
	if trx == nil {
		tm.mu.Unlock()
		return ErrInvalidTrxState
	}
	// Capture the dependency under the same mutex as the handoff. A
	// disconnect racing a grant cannot release the row before its parent.
	if p := trx.parent; p != nil {
		tm.mu.Unlock()
		if err := p.wait(); err != nil {
			return err
		}
		tm.mu.Lock()
	}
	if tm.draining || trx.State != common.TRX_STATE_ACTIVE || tm.finishing[trx.ID] {
		tm.mu.Unlock()
		return ErrInvalidTrxState
	}
	tm.finishing[trx.ID] = true
	tm.ranges.cancel(trx.ID, ErrInvalidTrxState)
	tm.activeRollbacks.Add(1)
	tm.outcomes.Add(1)
	defer tm.outcomes.Done()
	tm.mu.Unlock()

	err := tm.undoManager.Rollback(trx.ID)

	tm.mu.Lock()
	defer tm.mu.Unlock()
	delete(tm.finishing, trx.ID)
	tm.activeRollbacks.Add(-1)
	if err != nil {
		return err
	}

	trx.State = common.TRX_STATE_ROLLED_BACK
	trx.LastActiveTime = time.Now()
	tm.ranges.release(trx.ID)
	delete(tm.activeTransactions, trx.ID)
	tm.unregisterPurgeReadViewLocked(trx)
	return nil
}

// rollbackLocked 回滚事务（调用者必须持有锁）
func (tm *TransactionManager) rollbackLocked(trx *Transaction) error {
	if p := trx.parent; p != nil {
		select {
		case <-p.done:
			if p.err != nil {
				return p.err
			}
		default:
			return ErrInvalidTrxState
		}
	}
	if trx.coordinatorOwned {
		return ErrInvalidTrxState
	}
	// 检查事务状态
	if trx.State != common.TRX_STATE_ACTIVE || tm.finishing[trx.ID] {
		return ErrInvalidTrxState
	}
	tm.finishing[trx.ID] = true

	tm.activeRollbacks.Add(1)
	defer func() {
		delete(tm.finishing, trx.ID)
		tm.activeRollbacks.Add(-1)
	}()

	// 执行回滚操作
	if err := tm.undoManager.Rollback(trx.ID); err != nil {
		return err
	}

	// 更新事务状态
	trx.State = common.TRX_STATE_ROLLED_BACK
	trx.LastActiveTime = time.Now()

	// 清理事务记录
	tm.ranges.release(trx.ID)
	delete(tm.activeTransactions, trx.ID)
	tm.unregisterPurgeReadViewLocked(trx)

	return nil
}

// SetUndoPurger connects transaction read-view lifetime to the purge worker.
// Existing active transactions are registered as well, so attaching the
// purger after startup cannot leave a protection gap.
func (tm *TransactionManager) SetUndoPurger(purger *UndoPurger) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.undoPurger == purger {
		return
	}
	if tm.undoPurger != nil {
		for _, trx := range tm.activeTransactions {
			if trx != nil && trx.purgeReadViewToken != 0 {
				tm.undoPurger.UnregisterActiveReadView(trx.purgeReadViewToken)
				trx.purgeReadViewToken = 0
			}
		}
	}
	tm.undoPurger = purger
	if purger == nil {
		return
	}
	for _, trx := range tm.activeTransactions {
		if trx != nil && trx.ReadView != nil && trx.purgeReadViewToken == 0 {
			trx.purgeReadViewToken = purger.RegisterActiveReadView(trx.ReadView)
		}
	}
}

func (tm *TransactionManager) unregisterPurgeReadViewLocked(trx *Transaction) {
	if trx != nil && tm.undoManager != nil {
		tm.undoManager.ReleaseView(trx.ReadView)
	}
	if tm.undoPurger == nil || trx == nil || trx.purgeReadViewToken == 0 {
		return
	}
	tm.undoPurger.UnregisterActiveReadView(trx.purgeReadViewToken)
	trx.purgeReadViewToken = 0
}

// Savepoint 创建保存点
func (tm *TransactionManager) Savepoint(trx *Transaction, name string) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	// 检查事务状态
	if trx.State != common.TRX_STATE_ACTIVE || tm.finishing[trx.ID] {
		return ErrInvalidTrxState
	}

	// 获取当前LSN
	currentLSN := tm.undoManager.GetCurrentLSN(trx.ID)

	// 创建保存点
	savepoint := &Savepoint{
		Name:         name,
		LSN:          currentLSN,
		UndoLogCount: len(trx.UndoLogs),
		RedoLogCount: len(trx.RedoLogs),
		CreatedAt:    time.Now(),
	}

	// 保存到事务的保存点map中
	trx.Savepoints[name] = savepoint
	trx.LastActiveTime = time.Now()

	logger.Debugf("✅ Created savepoint '%s' for transaction %d at LSN %d", name, trx.ID, currentLSN)
	return nil
}

// RollbackToSavepoint 回滚到指定保存点
func (tm *TransactionManager) RollbackToSavepoint(trx *Transaction, name string) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	// 检查事务状态
	if trx.State != common.TRX_STATE_ACTIVE || tm.finishing[trx.ID] {
		return ErrInvalidTrxState
	}
	// 查找保存点
	savepoint, exists := trx.Savepoints[name]
	if !exists {
		return fmt.Errorf("savepoint '%s' not found", name)
	}

	logger.Debugf("🔄 Rolling back transaction %d to savepoint '%s' (LSN %d)", trx.ID, name, savepoint.LSN)

	tm.finishing[trx.ID] = true
	tm.activeRollbacks.Add(1)
	defer func() {
		delete(tm.finishing, trx.ID)
		tm.activeRollbacks.Add(-1)
	}()

	// 执行部分回滚
	if err := tm.undoManager.PartialRollback(trx.ID, savepoint.LSN); err != nil {
		return fmt.Errorf("failed to rollback to savepoint: %v", err)
	}

	// 删除该保存点之后创建的所有保存点
	for spName, sp := range trx.Savepoints {
		if sp.CreatedAt.After(savepoint.CreatedAt) {
			delete(trx.Savepoints, spName)
			logger.Debugf("  🗑️  Removed savepoint '%s' (created after '%s')", spName, name)
		}
	}

	// 截断Undo和Redo日志
	if savepoint.UndoLogCount < len(trx.UndoLogs) {
		trx.UndoLogs = trx.UndoLogs[:savepoint.UndoLogCount]
	}
	if savepoint.RedoLogCount < len(trx.RedoLogs) {
		trx.RedoLogs = trx.RedoLogs[:savepoint.RedoLogCount]
	}

	trx.LastActiveTime = time.Now()

	logger.Debugf("✅ Successfully rolled back to savepoint '%s'", name)
	return nil
}

// ReleaseSavepoint 释放保存点
func (tm *TransactionManager) ReleaseSavepoint(trx *Transaction, name string) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	// 检查事务状态
	if trx.State != common.TRX_STATE_ACTIVE || tm.finishing[trx.ID] {
		return ErrInvalidTrxState
	}

	// 查找保存点
	if _, exists := trx.Savepoints[name]; !exists {
		return fmt.Errorf("savepoint '%s' not found", name)
	}

	// 删除保存点
	delete(trx.Savepoints, name)
	trx.LastActiveTime = time.Now()

	logger.Debugf("✅ Released savepoint '%s' for transaction %d", name, trx.ID)
	return nil
}

// createReadView 创建MVCC读视图
// 修复MVCC-001: 确保ReadView创建时正确捕获所有活跃事务ID
func (tm *TransactionManager) createReadView(trxID int64) *formatmvcc.ReadView {
	// 获取当前活跃事务列表（排除当前事务）
	capacity := len(tm.activeTransactions)
	if capacity > 0 {
		capacity = capacity - 1
	}
	if capacity < 0 {
		capacity = 0
	}
	activeIDs := make([]uint64, 0, capacity)

	for id, trx := range tm.activeTransactions {
		if trx.State == common.TRX_STATE_ACTIVE && id != trxID {
			activeIDs = append(activeIDs, uint64(id))
		}
	}

	// format/mvcc的NewReadView会自动计算lowWaterMark和highWaterMark
	return formatmvcc.NewReadView(activeIDs, uint64(trxID), uint64(tm.nextTrxID)+1)
}

// ProtectXA excludes a durable PREPARE or SUSPEND from automatic rollback.
// Its ID remains active in every new read view until the coordinator resolves it.
func (tm *TransactionManager) ProtectXA(id int64, protect bool) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if t := tm.activeTransactions[id]; t != nil {
		t.coordinatorOwned = protect
	}
}

func (tm *TransactionManager) RecoverXA(id int64) error {
	return tm.recoverXA(id, false)
}

func (tm *TransactionManager) recoverXA(id int64, lockOnly bool) error {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	return tm.recoverXALocked(id, lockOnly)
}

func (tm *TransactionManager) recoverXALocked(id int64, lockOnly bool) error {
	if id <= 0 {
		return ErrInvalidTrxState
	}
	if current := tm.activeTransactions[id]; current != nil {
		if !current.coordinatorOwned {
			return ErrInvalidTrxState
		}
		return nil
	}
	hasUndo := tm.undoManager.HasClusteredUndo(id)
	if lockOnly && hasUndo {
		return fmt.Errorf("lock-only XA transaction %d has undo", id)
	}
	if !lockOnly && !hasUndo {
		return fmt.Errorf("missing prepared undo for transaction %d", id)
	}
	now := time.Now()
	tm.nextTrxID = max(tm.nextTrxID, id)
	tm.activeTransactions[id] = &Transaction{ID: id, State: TRX_STATE_ACTIVE, IsolationLevel: TRX_ISO_REPEATABLE_READ, StartTime: now, LastActiveTime: now, Savepoints: make(map[string]*Savepoint), coordinatorOwned: true}
	return nil
}

// GetTransaction 获取事务对象
func (tm *TransactionManager) GetTransaction(trxID int64) *Transaction {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	return tm.activeTransactions[trxID]
}

// GetActiveTransactionIDs returns a stable, sorted snapshot for checkpoint
// and observability consumers. The returned slice is detached from manager
// state and safe for the caller to retain.
func (tm *TransactionManager) GetActiveTransactionIDs() []uint64 {
	if tm == nil {
		return []uint64{}
	}
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	ids := make([]uint64, 0, len(tm.activeTransactions))
	for id := range tm.activeTransactions {
		if id > 0 {
			ids = append(ids, uint64(id))
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// GetActiveTransactionSnapshots returns a stable copy of the current active
// transaction set. Sorting by transaction ID keeps metadata queries and
// diagnostics deterministic without exposing the manager's live map.
func (tm *TransactionManager) GetActiveTransactionSnapshots() []TransactionSnapshot {
	if tm == nil {
		return nil
	}
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	snapshots := make([]TransactionSnapshot, 0, len(tm.activeTransactions))
	for _, trx := range tm.activeTransactions {
		if trx == nil {
			continue
		}
		snapshots = append(snapshots, TransactionSnapshot{
			ID:             trx.ID,
			State:          trx.State,
			IsolationLevel: trx.IsolationLevel,
			StartTime:      trx.StartTime,
			LastActiveTime: trx.LastActiveTime,
			IsReadOnly:     trx.IsReadOnly,
			LockCount:      trx.LockCount,
			UndoLogSize:    trx.UndoLogSize,
		})
	}
	sort.Slice(snapshots, func(i, j int) bool { return snapshots[i].ID < snapshots[j].ID })
	return snapshots
}

// IsVisible 判断数据版本是否对事务可见
func (tm *TransactionManager) IsVisible(trx *Transaction, version int64) bool {
	// 读未提交：总是可见
	if trx.IsolationLevel == common.TRX_ISO_READ_UNCOMMITTED {
		return true
	}

	// 读已提交：每次可见性判断时创建新的ReadView（语句级快照）
	if trx.IsolationLevel == common.TRX_ISO_READ_COMMITTED {
		// 使用读锁快照当前活跃事务，避免与Begin时的写锁冲突
		tm.mu.RLock()
		activeIDs := make([]uint64, 0, len(tm.activeTransactions))
		for id, t := range tm.activeTransactions {
			if t.State == common.TRX_STATE_ACTIVE && id != trx.ID {
				activeIDs = append(activeIDs, uint64(id))
			}
		}
		nextTrxID := tm.nextTrxID
		tm.mu.RUnlock()

		// 临时ReadView用于本次判断
		rv := formatmvcc.NewReadView(activeIDs, uint64(trx.ID), uint64(nextTrxID)+1)
		return rv.IsVisible(uint64(version))
	}

	// 可重复读/串行化：使用事务开始时创建的ReadView
	if trx.ReadView == nil {
		return true
	}
	return trx.ReadView.IsVisible(uint64(version))
}

// Cleanup 清理超时事务
func (tm *TransactionManager) Cleanup() {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	timeout := tm.defaultTimeout
	now := time.Now()

	for _, trx := range tm.activeTransactions {
		if !trx.coordinatorOwned && now.Sub(trx.LastActiveTime) > timeout {
			// Only a successful rollback may remove the owner from new read views.
			tm.rollbackLocked(trx)
		}
	}
}

// Close 关闭事务管理器
func (tm *TransactionManager) Close() error {
	tm.DrainTransactions()
	return errors.Join(tm.redoManager.Close(), tm.undoManager.Close())
}

// DrainTransactions runs undo while storage is still available. Keep the WAL
// open until the buffer pool and its eviction workers have been drained.
func (tm *TransactionManager) DrainTransactions() {
	tm.mu.Lock()
	tm.draining = true
	tm.ranges.stopWaiting()
	tm.mu.Unlock()
	tm.StopLongTransactionMonitor()
	tm.outcomes.Wait()
	tm.mu.Lock()
	defer tm.mu.Unlock()

	// 回滚所有未完成事务
	for _, trx := range tm.activeTransactions {
		if trx.State == common.TRX_STATE_ACTIVE {
			tm.rollbackLocked(trx)
		}
	}

}

// StartLongTransactionMonitor 启动长事务监控
func (tm *TransactionManager) StartLongTransactionMonitor() {
	tm.monitorMu.Lock()
	defer tm.monitorMu.Unlock()
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if tm.monitorRunning || tm.draining {
		return
	}
	// StopLongTransactionMonitor closes the previous signal so a subsequent
	// start must get a fresh channel.
	tm.stopMonitor = make(chan struct{})

	tm.monitorRunning = true
	tm.monitorWg.Add(1)

	go tm.longTransactionMonitor(tm.longTxnConfig.CheckInterval)
}

// StopLongTransactionMonitor 停止长事务监控
func (tm *TransactionManager) StopLongTransactionMonitor() {
	tm.monitorMu.Lock()
	defer tm.monitorMu.Unlock()
	tm.mu.Lock()
	if !tm.monitorRunning {
		tm.mu.Unlock()
		return
	}
	tm.monitorRunning = false
	tm.mu.Unlock()

	close(tm.stopMonitor)
	tm.monitorWg.Wait()
}

// longTransactionMonitor 长事务监控协程
func (tm *TransactionManager) longTransactionMonitor(interval time.Duration) {
	defer tm.monitorWg.Done()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			tm.checkLongTransactions()

		case <-tm.monitorChanged:
			ticker.Reset(tm.GetLongTransactionConfig().CheckInterval)
		case <-tm.stopMonitor:
			return
		}
	}
}

// checkLongTransactions 检查长事务
func (tm *TransactionManager) checkLongTransactions() {
	tm.mu.RLock()
	now := time.Now()
	longTxns := make([]*Transaction, 0)

	for _, trx := range tm.activeTransactions {
		if trx.State == common.TRX_STATE_ACTIVE {
			duration := now.Sub(trx.StartTime)

			// 检查是否超过阈值
			if duration >= tm.longTxnConfig.WarningThreshold {
				longTxns = append(longTxns, trx)
			}
		}
	}
	tm.mu.RUnlock()

	// 处理长事务
	for _, trx := range longTxns {
		tm.handleLongTransaction(trx, now)
	}

	// 更新统计
	tm.longTxnStats.Lock()
	tm.longTxnStats.CurrentLongTxns = len(longTxns)
	tm.longTxnStats.LastCheckTime = now
	tm.longTxnStats.Unlock()
}

// handleLongTransaction 处理长事务
func (tm *TransactionManager) handleLongTransaction(active *Transaction, now time.Time) {
	tm.mu.RLock()
	if active.State != common.TRX_STATE_ACTIVE {
		tm.mu.RUnlock()
		return
	}
	trx := transactionSnapshot(active, now)
	duration := trx.Duration
	criticalThreshold := tm.longTxnConfig.CriticalThreshold
	maxLockCount := tm.longTxnConfig.MaxLockCount
	maxUndoLogSize := tm.longTxnConfig.MaxUndoLogSize
	autoRollback := tm.longTxnConfig.AutoRollback
	tm.mu.RUnlock()

	// 确定告警级别
	level := common.LONG_TXN_LEVEL_WARNING
	if duration >= criticalThreshold {
		level = common.LONG_TXN_LEVEL_CRITICAL
	}

	// 检查是否超过锁数量阈值
	lockExceeded := trx.LockCount > maxLockCount

	// 检查是否超过Undo日志大小阈值
	undoExceeded := trx.UndoLogSize > maxUndoLogSize

	// 构建告警消息
	message := fmt.Sprintf("Long transaction detected: ID=%d, Duration=%v, Locks=%d, UndoLogSize=%d bytes",
		trx.ID, duration, trx.LockCount, trx.UndoLogSize)

	if lockExceeded {
		message += fmt.Sprintf(", Lock count exceeds threshold (%d > %d)",
			trx.LockCount, maxLockCount)
	}

	if undoExceeded {
		message += fmt.Sprintf(", Undo log size exceeds threshold (%d > %d)",
			trx.UndoLogSize, maxUndoLogSize)
	}

	// 创建告警
	alert := &LongTransactionAlert{
		TrxID:          trx.ID,
		Level:          level,
		Duration:       duration,
		LockCount:      trx.LockCount,
		UndoLogSize:    trx.UndoLogSize,
		IsolationLevel: trx.IsolationLevel,
		IsReadOnly:     trx.IsReadOnly,
		Timestamp:      now,
		Message:        message,
	}

	// 发送告警
	select {
	case tm.alertChan <- alert:
	default:
		// 告警通道满，丢弃告警
	}

	// 更新统计
	tm.longTxnStats.Lock()
	if level == common.LONG_TXN_LEVEL_WARNING {
		tm.longTxnStats.TotalWarnings++
	} else {
		tm.longTxnStats.TotalCritical++
	}

	if duration > tm.longTxnStats.MaxDuration {
		tm.longTxnStats.MaxDuration = duration
	}
	tm.longTxnStats.Unlock()

	// 自动回滚（如果配置启用且达到严重级别）
	if autoRollback && level == common.LONG_TXN_LEVEL_CRITICAL {
		tm.mu.Lock()
		err := tm.rollbackLocked(active)
		tm.mu.Unlock()

		if err == nil {
			tm.longTxnStats.Lock()
			tm.longTxnStats.TotalAutoRollbacks++
			tm.longTxnStats.Unlock()
		}
	}
}

// SetLongTransactionConfig 设置长事务检测配置
func (tm *TransactionManager) SetLongTransactionConfig(config *LongTransactionConfig) {
	if config == nil {
		return
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if config.WarningThreshold > 0 {
		tm.longTxnConfig.WarningThreshold = config.WarningThreshold
	}
	if config.CriticalThreshold > 0 {
		tm.longTxnConfig.CriticalThreshold = config.CriticalThreshold
	}
	if config.CheckInterval > 0 && config.CheckInterval != tm.longTxnConfig.CheckInterval {
		tm.longTxnConfig.CheckInterval = config.CheckInterval
		if tm.monitorRunning {
			select {
			case tm.monitorChanged <- struct{}{}:
			default:
			}
		}
	}
	tm.longTxnConfig.AutoRollback = config.AutoRollback
	if config.MaxLockCount > 0 {
		tm.longTxnConfig.MaxLockCount = config.MaxLockCount
	}
	if config.MaxUndoLogSize > 0 {
		tm.longTxnConfig.MaxUndoLogSize = config.MaxUndoLogSize
	}
}

// GetLongTransactionConfig 获取长事务检测配置
func (tm *TransactionManager) GetLongTransactionConfig() *LongTransactionConfig {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	return &LongTransactionConfig{
		WarningThreshold:  tm.longTxnConfig.WarningThreshold,
		CriticalThreshold: tm.longTxnConfig.CriticalThreshold,
		CheckInterval:     tm.longTxnConfig.CheckInterval,
		AutoRollback:      tm.longTxnConfig.AutoRollback,
		MaxLockCount:      tm.longTxnConfig.MaxLockCount,
		MaxUndoLogSize:    tm.longTxnConfig.MaxUndoLogSize,
	}
}

// GetLongTransactionStats 获取长事务统计信息
func (tm *TransactionManager) GetLongTransactionStats() *LongTransactionStats {
	tm.longTxnStats.RLock()
	defer tm.longTxnStats.RUnlock()

	return &LongTransactionStats{
		TotalWarnings:      tm.longTxnStats.TotalWarnings,
		TotalCritical:      tm.longTxnStats.TotalCritical,
		TotalAutoRollbacks: tm.longTxnStats.TotalAutoRollbacks,
		CurrentLongTxns:    tm.longTxnStats.CurrentLongTxns,
		MaxDuration:        tm.longTxnStats.MaxDuration,
		LastCheckTime:      tm.longTxnStats.LastCheckTime,
	}
}

// GetAlertChannel 获取告警通道
func (tm *TransactionManager) GetAlertChannel() <-chan *LongTransactionAlert {
	return tm.alertChan
}

// GetLongTransactions 获取当前所有长事务
func (tm *TransactionManager) GetLongTransactions(threshold time.Duration) []*Transaction {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	now := time.Now()
	longTxns := make([]*Transaction, 0)

	for _, trx := range tm.activeTransactions {
		if trx.State == common.TRX_STATE_ACTIVE {
			duration := now.Sub(trx.StartTime)
			if duration >= threshold {
				longTxns = append(longTxns, cloneTransaction(trx))
			}
		}
	}
	sort.Slice(longTxns, func(i, j int) bool { return longTxns[i].ID < longTxns[j].ID })

	return longTxns
}

// GetLongTransactionSnapshots returns stable, sorted diagnostics for
// processlist/observability consumers.
func (tm *TransactionManager) GetLongTransactionSnapshots(threshold time.Duration) []LongTransactionSnapshot {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	now := time.Now()
	result := make([]LongTransactionSnapshot, 0)
	for _, trx := range tm.activeTransactions {
		if trx.State != common.TRX_STATE_ACTIVE || now.Sub(trx.StartTime) < threshold {
			continue
		}
		result = append(result, transactionSnapshot(trx, now))
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

func transactionSnapshot(trx *Transaction, now time.Time) LongTransactionSnapshot {
	return LongTransactionSnapshot{
		ID: trx.ID, State: trx.State, IsolationLevel: trx.IsolationLevel,
		StartTime: trx.StartTime, LastActiveTime: trx.LastActiveTime,
		Duration: now.Sub(trx.StartTime), IsReadOnly: trx.IsReadOnly,
		LockCount: trx.LockCount, UndoLogSize: trx.UndoLogSize,
	}
}

func cloneTransaction(trx *Transaction) *Transaction {
	copyTrx := *trx
	copyTrx.UndoLogs = append([]UndoLogEntry(nil), trx.UndoLogs...)
	copyTrx.RedoLogs = append([]RedoLogEntry(nil), trx.RedoLogs...)
	copyTrx.Savepoints = make(map[string]*Savepoint, len(trx.Savepoints))
	for name, savepoint := range trx.Savepoints {
		if savepoint == nil {
			continue
		}
		copySavepoint := *savepoint
		copyTrx.Savepoints[name] = &copySavepoint
	}
	return &copyTrx
}

// UpdateTransactionActivity 更新事务活跃时间
func (tm *TransactionManager) UpdateTransactionActivity(trxID int64) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if trx, ok := tm.activeTransactions[trxID]; ok {
		trx.LastActiveTime = time.Now()
	}
}

// UpdateTransactionLockCount 更新事务锁数量
func (tm *TransactionManager) UpdateTransactionLockCount(trxID int64, lockCount int) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if trx, ok := tm.activeTransactions[trxID]; ok {
		trx.LockCount = lockCount
	}
}

// UpdateTransactionUndoLogSize 更新事务Undo日志大小
func (tm *TransactionManager) UpdateTransactionUndoLogSize(trxID int64, size uint64) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	if trx, ok := tm.activeTransactions[trxID]; ok {
		trx.UndoLogSize = size
	}
}
