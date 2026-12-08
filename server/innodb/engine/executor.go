package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	innodbcommon "github.com/zhukovaskychina/xmysql-server/server/innodb/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/plan"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	observabilitymetrics "github.com/zhukovaskychina/xmysql-server/server/observability/metrics"
	"github.com/zhukovaskychina/xmysql-server/server/replication"
)

func jdbcTableCatIdentifierPresent(query string) bool {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return false
	}
	found := false
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		switch value := node.(type) {
		case *sqlparser.ColName:
			found = found || strings.EqualFold(value.Name.String(), "table_cat")
		case *sqlparser.AliasedExpr:
			found = found || strings.EqualFold(value.As.String(), "table_cat")
		}
		return !found, nil
	}, parsed.AST)
	return found
}

// XMySQLExecutor 是 SQL 执行器的核心结构，负责整个 SQL 的解析与执行
// 支持解析 SELECT、DDL、SHOW 等语句，并调用相应执行逻辑
// 注意：实际的算子执行使用volcano_executor.go中的Operator接口和火山模型
// 执行流程：解析 -> 生成逻辑计划 -> 转物理计划 -> 构造执行器 -> 流式迭代执行
// DML 统一通过 StorageIntegratedDMLExecutor 写入真实存储；仅保留少量
// 无存储上下文的 parser/routing helper 供单元测试使用。

// XMySQLExecutor SQL执行器结构体
type XMySQLExecutor struct {
	infosSchemaManager metadata.InfoSchemaManager // 信息模式管理器
	conf               *conf.Cfg                  // 配置项
	metadata           MetadataRepository         // metadata 内容读写
	metadataFS         MetadataFS                 // metadata 目录/文件生命周期
	serverStartedAt    time.Time                  // runtime start time used by status/observability views
	ctx                *ExecutionContext          // 执行上下文
	results            chan *Result               // 结果通道

	// 管理器组件 - 添加这些字段来访问各个管理器
	optimizerManager            interface{} // 查询优化器管理器
	bufferPoolManager           interface{} // 缓冲池管理器
	btreeManager                interface{} // B+树管理器
	tableManager                interface{} // 表管理器
	optimizerCostMu             sync.RWMutex
	optimizerCostSnapshot       optimizerCostRuntimeSnapshot
	optimizerCostSnapshotLoaded bool

	// 存储引擎相关管理器 - 新增字段
	indexManager                                                      *manager.IndexManager        // 索引管理器
	storageManager                                                    *manager.StorageManager      // 存储管理器
	tableStorageManager                                               *manager.TableStorageManager // 表存储映射管理器
	txManager                                                         *manager.TransactionManager  // 事务管理器
	lockManager                                                       *manager.LockManager         // 锁等待诊断
	metricsRecorder                                                   *observabilitymetrics.RuntimeRecorder
	replicationCommitHook                                             func([]replication.Statement) error
	replicationCommitTransactionHook                                  func([]replication.RowChange, []replication.Statement) error
	replicationCommitTransactionHookWithID                            func(string, []replication.RowChange, []replication.Statement) error
	replicationCommitMarkerHook                                       func(string) error // test-only fault injection
	transactionJournalSyncHook                                        func(string) error // test-only fault injection
	replicationXAPrepareHook                                          func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error
	replicationXAOnePhaseCommitHook                                   func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error
	replicationXACommitHook                                           func(string, replication.XAIdentity) error
	replicationXARollbackHook                                         func(string, replication.XAIdentity) error
	replicationStatus                                                 func() replication.StatusSnapshot
	replicationChannelStatuses                                        func() []replication.StatusSnapshot
	replicationStatusForChannel                                       func(string) (replication.StatusSnapshot, error)
	replicationSource                                                 func() *replication.Source
	replicationSourceForChannel                                       func(string) *replication.Source
	replicationReplica                                                func() *replication.Replica
	replicationReplicaForChannel                                      func(string) *replication.Replica
	replicaRegistrations                                              func() []replication.ReplicaRegistration
	replicationStart                                                  func() error
	replicationStartForChannel                                        func(string) error
	replicationStop                                                   func() error
	replicationStopForChannel                                         func(string) error
	replicationChangeSource                                           func(string) error
	replicationChangeSourceForChannel                                 func(string, string) error
	replicationChangeFilter                                           func(replication.ReplicationFilterConfig) error
	replicationChangeFilterForChannel                                 func(string, replication.ReplicationFilterConfig) error
	replicationReset                                                  func() error
	replicationResetForChannel                                        func(string) error
	replicationResetAll                                               func() error
	replicationResetAllForChannel                                     func(string) error
	replicationFlushLogs                                              func() error
	replicationResetMaster                                            func() error
	replicationResetBinaryLogsAndGTIDs                                func(uint32) error
	replicationPurgeBinaryLogsTo                                      func(string) error
	replicationPurgeBinaryLogsBefore                                  func(time.Time) error
	sessionKill                                                       func(uint32, server.MySQLServerSession) error
	sessionQueryKill                                                  func(uint32, server.MySQLServerSession) error
	processlistProvider                                               func() []server.MySQLServerSession
	eventScheduler                                                    *EventScheduler
	accountMu                                                         sync.Mutex
	ddlCoordinatorMu                                                  sync.Mutex
	ddlCoordinator                                                    *tableDDLCoordinator
	globalReadLock                                                    globalReadLockGate
	globalReadLockStateMu                                             sync.Mutex
	globalReadLockOwner                                               server.MySQLServerSession
	globalReadLockHeld                                                bool
	performanceSchemaMu                                               sync.RWMutex
	performanceSchemaMutexOwnerMu                                     sync.RWMutex
	performanceSchemaMutexOwners                                      map[string]int64
	performanceSchemaConsumers                                        map[string]performanceSchemaSetupSetting
	performanceSchemaInstruments                                      map[string]performanceSchemaSetupSetting
	performanceSchemaObjects                                          map[performanceSchemaObjectKey]performanceSchemaSetupSetting
	performanceSchemaLoggers                                          map[string]performanceSchemaTelemetryLogger
	performanceSchemaMeters                                           map[string]performanceSchemaTelemetryMeter
	performanceSchemaActors                                           performanceSchemaActorSetting
	performanceSchemaActorRules                                       map[performanceSchemaActorKey]performanceSchemaActorSetting
	performanceSchemaThreads                                          map[string]performanceSchemaThreadSetting
	performanceSchemaMainThreadSetting                                performanceSchemaActorSetting
	performanceSchemaActorSessions                                    map[server.MySQLServerSession]performanceSchemaActorSetting
	performanceSchemaThreadSessions                                   map[server.MySQLServerSession]performanceSchemaThreadSetting
	performanceSchemaTransactionHistoryLong                           []performanceSchemaTransactionEvent
	performanceSchemaTransactionHistoryLimit                          int
	performanceSchemaTransactionHistoryLongLimit                      int
	performanceSchemaTransactionHistoryGeneration                     uint64
	performanceSchemaTransactionSummaries                             []performanceSchemaTransactionEvent
	performanceSchemaTransactionSummaryReset                          []performanceSchemaTransactionEvent
	performanceSchemaTransactionSummarySequence                       uint64
	performanceSchemaTransactionSummaryDimensionReset                 map[string]uint64
	performanceSchemaWaitSummaryReset                                 []performanceSchemaWaitSummaryResetEvent
	performanceSchemaWaitSummaryByInstanceReset                       []performanceSchemaWaitSummaryResetEvent
	performanceSchemaWaitSummaryByInstanceResetKeys                   map[string]struct{}
	performanceSchemaWaitSummaryDimensionReset                        map[string]map[string]struct{}
	performanceSchemaWaitSummaryDimensionRows                         map[string][]performanceSchemaWaitSummaryResetEvent
	performanceSchemaObjectSummaryReset                               []performanceSchemaObjectSummaryResetEvent
	performanceSchemaTableLockSummaryReset                            []performanceSchemaTableLockSummaryResetEvent
	performanceSchemaProgramHistoryLong                               []performanceSchemaProgramEvent
	performanceSchemaProgramSummaries                                 map[string]performanceSchemaProgramEvent
	performanceSchemaSessionConnectAttrsLost                          atomic.Int64
	performanceSchemaSessionConnectAttrsLongestSeen                   atomic.Int64
	performanceSchemaMetadataLockLost                                 atomic.Int64
	performanceSchemaMetadataLockLostKeys                             map[string]struct{}
	performanceSchemaAccountsLost                                     atomic.Int64
	performanceSchemaAccountLostKeys                                  map[string]struct{}
	performanceSchemaHostsLost                                        atomic.Int64
	performanceSchemaHostLostKeys                                     map[string]struct{}
	performanceSchemaUsersLost                                        atomic.Int64
	performanceSchemaUserLostKeys                                     map[string]struct{}
	performanceSchemaPreparedStatementsLost                           atomic.Int64
	performanceSchemaPreparedStatementLostKeys                        map[string]struct{}
	performanceSchemaThreadInstancesLost                              atomic.Int64
	performanceSchemaThreadInstanceLostKeys                           map[string]struct{}
	performanceSchemaFileInstancesLost                                atomic.Int64
	performanceSchemaFileInstanceLostKeys                             map[string]struct{}
	performanceSchemaFileHandlesLost                                  atomic.Int64
	performanceSchemaFileHandleLostKeys                               map[string]struct{}
	performanceSchemaSocketInstancesLost                              atomic.Int64
	performanceSchemaSocketInstanceLostKeys                           map[string]struct{}
	performanceSchemaProgramLost                                      atomic.Int64
	performanceSchemaProgramLostKeys                                  map[string]struct{}
	performanceSchemaTableLockStatLost                                atomic.Int64
	performanceSchemaTableLockStatLostKeys                            map[string]struct{}
	performanceSchemaIndexStatLost                                    atomic.Int64
	performanceSchemaIndexStatLostKeys                                map[string]struct{}
	performanceSchemaDigestLost                                       atomic.Int64
	performanceSchemaDigestLostKeys                                   map[string]struct{}
	performanceSchemaTableHandlesLost                                 atomic.Int64
	performanceSchemaTableHandleLostKeys                              map[string]struct{}
	performanceSchemaTableInstancesLost                               atomic.Int64
	performanceSchemaTableInstanceLostKeys                            map[string]struct{}
	performanceSchemaMutexInstancesLost                               atomic.Int64
	performanceSchemaMutexInstanceLostKeys                            map[string]struct{}
	performanceSchemaCondInstancesLost                                atomic.Int64
	performanceSchemaCondInstanceLostKeys                             map[string]struct{}
	performanceSchemaGlobalReadLockWaitMu                             sync.RWMutex
	performanceSchemaGlobalReadLockWaits                              map[uint64]performanceSchemaGlobalReadLockWait
	performanceSchemaGlobalReadLockWaitHistory                        []performanceSchemaGlobalReadLockWait
	performanceSchemaGlobalReadLockWaitHistoryByThread                map[int64][]performanceSchemaGlobalReadLockWait
	performanceSchemaGlobalReadLockWaitSequence                       atomic.Uint64
	performanceSchemaGlobalReadLockWaitSummaryResetSequence           uint64
	performanceSchemaGlobalReadLockWaitSummaryByInstanceResetSequence uint64
	performanceSchemaMutexWaitMu                                      sync.RWMutex
	performanceSchemaMutexWaits                                       map[uint64]performanceSchemaMutexWait
	performanceSchemaMutexWaitHistory                                 []performanceSchemaMutexWait
	performanceSchemaMutexWaitHistoryByThread                         map[int64][]performanceSchemaMutexWait
	performanceSchemaMutexWaitSequence                                atomic.Uint64
	performanceSchemaMutexWaitSummaryResetSequence                    uint64
	performanceSchemaRWLockInstancesLost                              atomic.Int64
	performanceSchemaRWLockInstanceLostKeys                           map[string]struct{}
	performanceSchemaNestedStatementLost                              atomic.Int64
	innodbMetricMu                                                    sync.RWMutex
	innodbMetricEnabled                                               map[string]bool
	innodbMetricRuntime                                               map[string]*innodbMetricRuntimeState
	innodbLockMetricBaseline                                          int
	innodbLockMetricResetBaseline                                     int
	innodbTableLockWaitBaseline                                       int
	innodbTableLockWaitResetBaseline                                  int
	innodbLockTimeoutBaseline                                         int64
	innodbLockTimeoutResetBaseline                                    int64
	innodbRWCommitBaseline                                            int64
	innodbRWCommitResetBaseline                                       int64
	innodbROCommitBaseline                                            int64
	innodbROCommitResetBaseline                                       int64
	innodbNLROCommitBaseline                                          int64
	innodbNLROCommitResetBaseline                                     int64
	innodbTransactionAllocationBaseline                               int64
	innodbTransactionAllocationResetBaseline                          int64
	innodbDMLCommitBaseline                                           int64
	innodbDMLCommitResetBaseline                                      int64
	innodbRollbackSavepointBaseline                                   int64
	innodbRollbackSavepointResetBaseline                              int64
	innodbUndoSlotsUsedBaseline                                       int64
	innodbUndoSlotsUsedResetBaseline                                  int64
	innodbOSLogBytesWrittenBaseline                                   int64
	innodbOSLogBytesWrittenResetBaseline                              int64
	innodbLockLifecycleBaseline                                       manager.LockRuntimeStats
	innodbLockLifecycleResetBaseline                                  manager.LockRuntimeStats
	optimizerTraceMu                                                  sync.RWMutex
	optimizerTraces                                                   []optimizerTraceEntry
	activeTransactions                                                atomic.Int64
	activeQueryMu                                                     sync.Mutex
	activeQueries                                                     map[server.MySQLServerSession]activeQueryHandle
	activeQuerySequence                                               atomic.Uint64
	activeStatementMu                                                 sync.RWMutex
	activeStatements                                                  map[server.MySQLServerSession]activeStatement
	activeStatementSequence                                           atomic.Uint64
	transactionSequence                                               atomic.Uint64
	xaMu                                                              sync.Mutex
	xaPrepared                                                        map[string]*xaPreparedTransaction
	xaSuspended                                                       map[string]*xaSuspendedTransaction
}

type activeQueryHandle struct {
	token  uint64
	cancel context.CancelFunc
}

type activeStatement struct {
	token uint64
	event observabilitymetrics.StatementEvent
}

type definerExecutionSession struct {
	server.MySQLServerSession
	user string
	host string
}

func (s *definerExecutionSession) GetParamByName(name string) interface{} {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "user":
		return s.user
	case "host":
		return s.host
	default:
		return s.MySQLServerSession.GetParamByName(name)
	}
}

func (s *definerExecutionSession) SetParamByName(name string, value interface{}) {
	s.MySQLServerSession.SetParamByName(name, value)
}

func (s *definerExecutionSession) SessionContext() *server.SessionContext {
	return s.MySQLServerSession.SessionContext()
}

// NewXMySQLExecutor 构造 SQL 执行器实例
func NewXMySQLExecutor(infosSchemaManager metadata.InfoSchemaManager, conf *conf.Cfg) *XMySQLExecutor {
	if conf != nil {
		statePath := ""
		if strings.TrimSpace(conf.DataDir) != "" {
			statePath = filepath.Join(conf.DataDir, "uuid_short.state")
		}
		if err := plan.ConfigureDefaultUUIDShort(conf.ReplicationServerID, statePath); err != nil {
			logger.Warnf("failed to configure UUID_SHORT generator: %v", err)
		}
	}
	serverStartedAt := time.Now()
	return &XMySQLExecutor{
		infosSchemaManager:                                 infosSchemaManager,
		conf:                                               conf,
		metadata:                                           NewFileMetadataRepository(executorDataDir(conf)),
		metadataFS:                                         NewFileMetadataFS(),
		serverStartedAt:                                    serverStartedAt,
		metricsRecorder:                                    observabilitymetrics.DefaultRuntimeRecorder(),
		eventScheduler:                                     NewEventScheduler(false),
		ddlCoordinator:                                     newTableDDLCoordinator(),
		performanceSchemaConsumers:                         defaultPerformanceSchemaConsumers(),
		performanceSchemaInstruments:                       defaultPerformanceSchemaInstruments(),
		performanceSchemaObjects:                           defaultPerformanceSchemaObjects(),
		performanceSchemaLoggers:                           defaultPerformanceSchemaLoggers(),
		performanceSchemaMeters:                            defaultPerformanceSchemaMeters(),
		performanceSchemaActors:                            performanceSchemaActorSetting{Enabled: true, History: true},
		performanceSchemaActorRules:                        defaultPerformanceSchemaActorRules(),
		performanceSchemaThreads:                           defaultPerformanceSchemaThreadSettings(),
		performanceSchemaMainThreadSetting:                 performanceSchemaActorSetting{Enabled: true, History: true},
		performanceSchemaActorSessions:                     make(map[server.MySQLServerSession]performanceSchemaActorSetting),
		performanceSchemaThreadSessions:                    make(map[server.MySQLServerSession]performanceSchemaThreadSetting),
		performanceSchemaTransactionHistoryLimit:           performanceSchemaTransactionHistoryLimit,
		performanceSchemaTransactionHistoryLongLimit:       performanceSchemaTransactionHistoryLongLimit,
		performanceSchemaProgramSummaries:                  make(map[string]performanceSchemaProgramEvent),
		performanceSchemaIndexStatLostKeys:                 make(map[string]struct{}),
		performanceSchemaDigestLostKeys:                    make(map[string]struct{}),
		performanceSchemaTableHandleLostKeys:               make(map[string]struct{}),
		performanceSchemaTableInstanceLostKeys:             make(map[string]struct{}),
		performanceSchemaCondInstanceLostKeys:              make(map[string]struct{}),
		performanceSchemaGlobalReadLockWaits:               make(map[uint64]performanceSchemaGlobalReadLockWait),
		performanceSchemaGlobalReadLockWaitHistory:         make([]performanceSchemaGlobalReadLockWait, 0),
		performanceSchemaGlobalReadLockWaitHistoryByThread: make(map[int64][]performanceSchemaGlobalReadLockWait),
		performanceSchemaMutexWaits:                        make(map[uint64]performanceSchemaMutexWait),
		performanceSchemaMutexWaitHistory:                  make([]performanceSchemaMutexWait, 0),
		performanceSchemaMutexWaitHistoryByThread:          make(map[int64][]performanceSchemaMutexWait),
		performanceSchemaRWLockInstanceLostKeys:            make(map[string]struct{}),
		performanceSchemaMetadataLockLostKeys:              make(map[string]struct{}),
		performanceSchemaAccountLostKeys:                   make(map[string]struct{}),
		performanceSchemaHostLostKeys:                      make(map[string]struct{}),
		performanceSchemaUserLostKeys:                      make(map[string]struct{}),
		performanceSchemaFileHandleLostKeys:                make(map[string]struct{}),
		innodbMetricEnabled:                                defaultInnoDBMetricEnabledState(),
		innodbMetricRuntime:                                newInnoDBMetricRuntimeState(serverStartedAt),
		optimizerTraces:                                    make([]optimizerTraceEntry, 0, optimizerTraceHistoryLimit),
		activeQueries:                                      make(map[server.MySQLServerSession]activeQueryHandle),
		activeStatements:                                   make(map[server.MySQLServerSession]activeStatement),
		xaPrepared:                                         make(map[string]*xaPreparedTransaction),
		xaSuspended:                                        make(map[string]*xaSuspendedTransaction),
	}
}

func newExecutorErrorf(stage string, code ExecutionErrorCode, schema, table, sql string, err error, message string, args ...interface{}) error {
	if err == nil {
		return nil
	}
	var executionErr *ExecutionError
	if errors.As(err, &executionErr) && executionErr != nil {
		return err
	}
	if strings.TrimSpace(message) == "" {
		return NewExecutionErrorWithCause("engine", stage, code, schema, table, sql, 0, err, "")
	}
	return NewExecutionErrorf("engine", stage, code, schema, table, sql, 0, err, message, args...)
}

const triggerAtomicJournalStateParam = "__xmysql_trigger_atomic_journal"

type triggerAtomicJournalState struct {
	rootOffset         int
	priorJournalActive bool
	frames             []int
}

func (e *XMySQLExecutor) beginAfterTriggerAtomicJournal(session server.MySQLServerSession) (func(bool), error) {
	if e == nil || session == nil {
		return func(bool) {}, nil
	}
	state := e.sessionTransactionState(session)
	journal, _ := session.GetParamByName(triggerAtomicJournalStateParam).(*triggerAtomicJournalState)
	if journal == nil {
		prior, _ := session.GetParamByName("transaction_journal_active").(bool)
		journal = &triggerAtomicJournalState{rootOffset: len(state.Changes), priorJournalActive: prior}
		session.SetParamByName(triggerAtomicJournalStateParam, journal)
		session.SetParamByName("transaction_journal_active", true)
	}
	frameOffset := len(state.Changes)
	journal.frames = append(journal.frames, frameOffset)
	return func(success bool) {
		if len(journal.frames) == 0 {
			return
		}
		journal.frames = journal.frames[:len(journal.frames)-1]
		if success {
			return
		}
		if err := e.rollbackSessionTransaction(session, frameOffset); err != nil {
			logger.Warnf("rollback AFTER trigger side effects failed: %v", err)
		}
	}, nil
}

func (e *XMySQLExecutor) finishAfterTriggerAtomicJournal(parent *ExecutionContext, session server.MySQLServerSession, success bool) {
	if e == nil || session == nil || (parent != nil && len(parent.triggerStack) > 0) {
		return
	}
	journal, _ := session.GetParamByName(triggerAtomicJournalStateParam).(*triggerAtomicJournalState)
	if journal == nil {
		return
	}
	state := e.sessionTransactionState(session)
	if !success {
		if err := e.rollbackSessionTransaction(session, journal.rootOffset); err != nil {
			logger.Warnf("rollback failed after AFTER trigger statement failure: %v", err)
		}
	} else if !journal.priorJournalActive && journal.rootOffset <= len(state.Changes) {
		state.Changes = state.Changes[:journal.rootOffset]
		session.SetParamByName("transaction_dml_state", state)
	}
	session.SetParamByName("transaction_journal_active", journal.priorJournalActive)
	session.SetParamByName(triggerAtomicJournalStateParam, nil)
}

func (e *XMySQLExecutor) executeAfterTriggerStatement(parent *ExecutionContext, session server.MySQLServerSession, schema, statement, sourceTable, triggerName string) error {
	if e == nil {
		return fmt.Errorf("nil executor for AFTER trigger")
	}
	startedAt := time.Now()
	frame := strings.ToLower(strings.TrimSpace(schema) + "." + strings.TrimSpace(sourceTable) + "." + strings.TrimSpace(triggerName))
	if strings.Trim(frame, ".") == "" {
		frame = strings.ToLower(strings.TrimSpace(schema) + "." + strings.TrimSpace(sourceTable))
	}
	if parent != nil {
		for _, active := range parent.triggerStack {
			if active == frame {
				return fmt.Errorf("trigger recursion detected for %s", frame)
			}
		}
		if len(parent.triggerStack) >= e.performanceSchemaStatementStackCapacity() {
			e.performanceSchemaNestedStatementLost.Add(1)
		}
		if len(parent.triggerStack) >= 64 {
			return fmt.Errorf("trigger nesting depth exceeded while executing %s", frame)
		}
	}
	results := make(chan *Result, 8)
	nested := &ExecutionContext{Context: context.Background(), Results: results, Cfg: e.conf, DatabaseName: schema, RawQuery: statement, Session: session}
	if parent != nil && parent.Context != nil {
		nested.Context = parent.Context
	}
	if parent != nil {
		nested.triggerStack = append(append([]string(nil), parent.triggerStack...), frame)
	}
	go e.executeQuery(nested, session, statement, schema, results)
	accounting := statementResultAccounting{}
	var triggerErr error
	for result := range results {
		if result == nil {
			continue
		}
		resultAccounting := statementResultAccountingFor(result)
		accounting.rowsAffected += resultAccounting.rowsAffected
		accounting.rowsSent += resultAccounting.rowsSent
		accounting.warnings += resultAccounting.warnings
		if result.Err != nil && triggerErr == nil {
			triggerErr = result.Err
		}
	}
	timerWait := time.Since(startedAt).Nanoseconds() * 1000
	if timerWait <= 0 {
		timerWait = 1000
	}
	e.recordPerformanceSchemaProgramExecutionWithCPU("TRIGGER", schema, triggerName, timerWait, 1, timerWait, timerWait, timerWait,
		boolToInt64(triggerErr != nil), accounting.warnings, accounting.rowsAffected, accounting.rowsSent, 0,
		nested.statementCPUTime.Load(), nested.statementCPUTimeCaptured.Load(),
	)
	return triggerErr
}

func closeOwnedBTreeManager(btree basic.BPlusTreeManager) {
	if closer, ok := btree.(interface{ Close() error }); ok {
		_ = closer.Close()
	}
}

// ResetSession restores the session state required by COM_RESET_CONNECTION.
// The reset is a rollback boundary: any uncommitted DML is undone before the
// transaction journal and session-local variables are discarded.
func (e *XMySQLExecutor) ResetSession(session server.MySQLServerSession) error {
	if session == nil {
		return nil
	}
	if strings.EqualFold(strings.TrimSpace(fmt.Sprint(session.GetParamByName("xa_state"))), "PREPARED") {
		return fmt.Errorf("cannot reset a session with a prepared XA transaction")
	}
	e.releaseSessionTableLocks(session)
	if err := e.CleanupTemporaryTables(session); err != nil {
		return err
	}
	wasInTransaction, _ := session.GetParamByName("in_transaction").(bool)
	if _, hasClientStorageTransaction := session.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext); hasClientStorageTransaction {
		if err := e.rollbackClientStorageTransaction(session); err != nil {
			return err
		}
		if err := e.rollbackSessionTransaction(session, 0); err != nil {
			return err
		}
	} else if err := e.rollbackSessionTransaction(session, 0); err != nil {
		return err
	}
	e.discardSessionAccountChanges(session)
	e.clearSessionTransactionState(session)
	if names, ok := session.GetParamByName("user_variable_parameter_names").([]string); ok {
		for _, name := range names {
			session.SetParamByName(name, nil)
		}
	}
	session.SetParamByName("autocommit", "1")
	session.SetParamByName("in_transaction", false)
	session.SetParamByName("transaction_journal_active", false)
	session.SetParamByName("database", "")
	session.SetParamByName("last_insert_id", uint64(0))
	session.SetParamByName("row_count", int64(0))
	session.SetParamByName("locked_tables", map[string]string{})
	session.SetParamByName("warnings", []Warning{})
	session.SetParamByName("user_variables", map[string]interface{}{})
	session.SetParamByName("user_variable_parameter_names", []string{})
	session.SetParamByName("session_variables", map[string]interface{}{})
	session.SetParamByName("handler_cursors", map[string]*handlerCursorState{})
	session.SetParamByName(sqlPreparedStatementSessionParam, nil)
	session.SessionContext().SetInTransaction(false)
	if wasInTransaction {
		e.recordActiveTransactionDelta(session, -1)
	}
	return nil
}

func (e *XMySQLExecutor) newStorageIntegratedDMLExecutor() (*StorageIntegratedDMLExecutor, error) {
	txManager, err := e.getTransactionManager()
	if err != nil {
		return nil, err
	}
	var optimizerManager *manager.OptimizerManager
	var bufferPoolManager *manager.OptimizedBufferPoolManager
	var btreeManager basic.BPlusTreeManager
	var tableManager *manager.TableManager
	if managerValue, ok := e.optimizerManager.(*manager.OptimizerManager); ok {
		optimizerManager = managerValue
	}
	if managerValue, ok := e.bufferPoolManager.(*manager.OptimizedBufferPoolManager); ok {
		bufferPoolManager = managerValue
	}
	if managerValue, ok := e.btreeManager.(basic.BPlusTreeManager); ok {
		btreeManager = managerValue
	}
	if managerValue, ok := e.tableManager.(*manager.TableManager); ok {
		tableManager = managerValue
	}
	dml := NewStorageIntegratedDMLExecutor(
		optimizerManager,
		bufferPoolManager,
		btreeManager,
		tableManager,
		txManager,
		e.indexManager,
		e.storageManager,
		e.tableStorageManager,
	)
	dml.SetDataDir(e.getDataDir())
	return dml, nil
}

func (e *XMySQLExecutor) missingStorageIntegratedDMLManagersError(
	stage string,
	schema string,
	table string,
	indexManager *manager.IndexManager,
	storageManager *manager.StorageManager,
	tableStorageManager *manager.TableStorageManager,
) error {
	missing := make([]string, 0, 3)
	if indexManager == nil {
		missing = append(missing, "indexManager")
	}
	if storageManager == nil {
		missing = append(missing, "storageManager")
	}
	if tableStorageManager == nil {
		missing = append(missing, "tableStorageManager")
	}
	err := fmt.Errorf("storage-integrated DML requires managers: missing %s", strings.Join(missing, ", "))
	return NewExecutionErrorWithCause(
		"engine",
		stage,
		ExecutionErrorCodeStorageMissing,
		schema,
		table,
		"",
		0,
		err,
		"storage-integrated DML requires managers",
	)
}

// SetManagers 设置管理器组件
func (e *XMySQLExecutor) SetManagers(
	optimizerManager interface{},
	bufferPoolManager interface{},
	btreeManager interface{},
	tableManager interface{},
) {
	e.optimizerManager = optimizerManager
	e.bufferPoolManager = bufferPoolManager
	e.btreeManager = btreeManager
	e.tableManager = tableManager
}

func cloneStringMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	cloned := make(map[string]string, len(values))
	for key, value := range values {
		cloned[key] = value
	}
	return cloned
}

// ExecuteWithQuery 接收原始 SQL 查询，异步执行并返回结果通道
func (e *XMySQLExecutor) ExecuteWithQuery(mysqlSession server.MySQLServerSession, query string, databaseName string) <-chan *Result {
	results := make(chan *Result)
	workerResults := make(chan *Result)
	queryContext, cleanup := e.beginActiveQuery(mysqlSession)
	startedAt := time.Now()
	executionContext := &ExecutionContext{
		Context:                  queryContext,
		statementId:              0,
		QueryId:                  0,
		Results:                  workerResults,
		Cfg:                      nil,
		Session:                  mysqlSession,
		statementMetricsDeferred: true,
	}
	// Keep the legacy field populated for callers that inspect it, but capture
	// a query-local context in the worker so concurrent queries cannot execute
	// against whichever context was assigned most recently.
	e.ctx = executionContext
	go func() {
		defer cleanup()
		if mysqlSession != nil {
			previousProcesslistQuery := mysqlSession.GetParamByName("processlist_query")
			previousProcesslistStart := mysqlSession.GetParamByName("processlist_start_time")
			mysqlSession.SetParamByName("processlist_query", query)
			mysqlSession.SetParamByName("processlist_start_time", time.Now())
			defer mysqlSession.SetParamByName("processlist_query", previousProcesslistQuery)
			defer mysqlSession.SetParamByName("processlist_start_time", previousProcesslistStart)
		}
		e.executeQuery(executionContext, mysqlSession, query, databaseName, workerResults)
	}()
	go func() {
		defer close(results)
		for result := range workerResults {
			if result != nil && result.Err != nil {
				recordSessionError(mysqlSession, result.Err)
			} else if result != nil {
				e.recordInnoDBDMLMetric(metricStatementType(query), result.AffectedRows)
			}
			executionContext.recordStatementResult(result)
			results <- result
		}
		if e.metricsRecorder != nil {
			status := executionContext.statementMetricStatus
			if status == "" {
				status = "success"
			}
			e.recordStatementMetrics(executionContext, mysqlSession, query, databaseName, status, time.Since(startedAt))
		}
	}()
	return results
}

// ExecuteParsedQuery is the optional dispatcher entry point.  The caller has
// already validated the complete statement; the execution context receives
// that immutable result so authorization, locks and execution share it.
func (e *XMySQLExecutor) ExecuteParsedQuery(mysqlSession server.MySQLServerSession, parsed *sqlparser.ParsedStatement, databaseName string) <-chan *Result {
	if parsed == nil || !parsed.Complete {
		results := make(chan *Result, 1)
		results <- &Result{Err: fmt.Errorf("parsed SQL is incomplete"), ResultType: common.RESULT_TYPE_QUERY}
		close(results)
		return results
	}
	results := make(chan *Result)
	workerResults := make(chan *Result)
	queryContext, cleanup := e.beginActiveQuery(mysqlSession)
	executionContext := &ExecutionContext{Context: queryContext, Results: workerResults, Session: mysqlSession, RawQuery: parsed.RawSQL, Parsed: parsed, statementMetricsDeferred: true}
	e.ctx = executionContext
	go func() {
		defer cleanup()
		e.executeQuery(executionContext, mysqlSession, parsed.RawSQL, databaseName, workerResults)
	}()
	go func() {
		defer close(results)
		for result := range workerResults {
			if result != nil {
				executionContext.recordStatementResult(result)
			}
			results <- result
		}
	}()
	return results
}

// executeQuery 是实际的 SQL 执行过程，包括解析和语义分派
func (e *XMySQLExecutor) executeQuery(ctx *ExecutionContext, mysqlSession server.MySQLServerSession, query string, databaseName string, results chan *Result) {
	query = rewriteCharsetIntroducers(query)
	// Publish the result channel only after all query lifecycle defers have
	// completed. Callers that range until channel close must be able to observe
	// the matching metrics and statement-history records immediately afterward.
	defer close(results)
	defer e.beginActiveStatement(mysqlSession, query, databaseName)()
	if ctx != nil && ctx.Session == nil {
		ctx.Session = mysqlSession
	}
	startedAt := time.Now()
	metricStatus := "success"
	if e.metricsRecorder != nil {
		threadID := int64(0)
		if mysqlSession != nil {
			threadID = int64(sessionConnectionID(mysqlSession))
		}
		if e.performanceSchemaMemoryInstrumentEnabled() {
			user := sessionStringParam(mysqlSession, "user")
			host := sessionStringParam(mysqlSession, "host")
			e.metricsRecorder.BeginStatementMemory(threadID)
			e.metricsRecorder.RecordMemoryAllocationWithIdentity(threadID, user, host, "memory/sql/THD::main_mem_root", int64(len(query)))
			defer func() {
				e.metricsRecorder.RecordMemoryFreeWithIdentity(threadID, user, host, "memory/sql/THD::main_mem_root", int64(len(query)))
				e.metricsRecorder.EndStatementMemory(threadID)
			}()
		}
		defer func() {
			latency := time.Since(startedAt)
			statementType := metricStatementTypeForContext(ctx, query)
			e.metricsRecorder.RecordQuery(databaseName, statementType, metricStatus, latency)
			if ctx != nil {
				ctx.statementMetricStatus = metricStatus
			}
			if ctx != nil && ctx.statementMetricsDeferred {
				if metricStatus == "error" && !ctx.errorMetricsDeferred {
					e.recordQueryErrorCode(databaseName, string(ExecutionErrorCodeUnknown))
				}
				return
			}
			user, host := "", ""
			if mysqlSession != nil {
				user, _ = mysqlSession.GetParamByName("user").(string)
				host, _ = mysqlSession.GetParamByName("host").(string)
			}
			actorSetting := e.performanceSchemaStatementSettingForSession(mysqlSession)
			instrumentEnabled, instrumentTimed := e.performanceSchemaInstrumentSetting(performanceSchemaStatementEventName(statementType))
			stageInstrumented, stageTimed := e.performanceSchemaInstrumentSetting("stage/sql/execute")
			actorSetting.Enabled = actorSetting.Enabled && instrumentEnabled
			stageInstrumented = stageInstrumented && actorSetting.Enabled
			e.metricsRecorder.RecordStatementWithThreadIDAndIdentityAndAccountingWithRowsExaminedAndScanAndIndexUsageAndSortRowsAndScanAndRangeAndJoinWithTimerAndCPU(
				threadID, user, host, databaseName, strings.TrimSpace(query), statementType, metricStatus, latency,
				ctx.statementRowsAffected.Load(), ctx.statementRowsSent.Load(), ctx.statementRowsExamined.Load(), ctx.statementSelectScan.Load(), ctx.statementSelectRange.Load(), ctx.statementSelectFullJoin.Load(), ctx.statementSelectFullRangeJoin.Load(), ctx.statementSelectRangeCheck.Load(), ctx.statementNoIndexUsed.Load(), ctx.statementNoGoodIndexUsed.Load(), ctx.statementSortRows.Load(), ctx.statementSortScan.Load(), ctx.statementSortRange.Load(), ctx.statementWarnings.Load(), ctx.statementCPUTime.Load(), ctx.statementCPUTimeCaptured.Load(), actorSetting.Enabled, actorSetting.History, instrumentTimed, stageInstrumented, stageTimed,
			)
			if metricStatus == "error" && (ctx == nil || !ctx.errorMetricsDeferred) {
				e.recordQueryErrorCode(databaseName, string(ExecutionErrorCodeUnknown))
			}
		}()
	}
	if e.metricsRecorder != nil && ctx != nil && e.performanceSchemaConsumerEnabled("events_statements_cpu") {
		runtime.LockOSThread()
		cpuStart, cpuSupported := observabilitymetrics.CurrentThreadCPUTimeNanos()
		defer func() {
			if cpuSupported {
				cpuEnd, ok := observabilitymetrics.CurrentThreadCPUTimeNanos()
				if ok && cpuEnd >= cpuStart {
					cpuTime := (cpuEnd - cpuStart) * 1000
					if cpuTime <= 0 {
						cpuTime = 1
					}
					ctx.statementCPUTime.Store(cpuTime)
					ctx.statementCPUTimeCaptured.Store(true)
				}
			}
			runtime.UnlockOSThread()
		}()
	}
	defer func() {
		if mysqlSession == nil {
			return
		}
		journalActive, _ := mysqlSession.GetParamByName("transaction_journal_active").(bool)
		if !sessionTransactionActive(mysqlSession) && !journalActive {
			e.clearTransactionJournal(mysqlSession)
		}
	}()
	if ctx != nil {
		ctx.DatabaseName = databaseName
		ctx.RawQuery = query
		ctx.Session = mysqlSession
		// Parse staged families once at the execution boundary so early
		// compatibility handlers (views, accounts, SET and SHOW) can consume
		// the same AST as authorization and lock preparation. Unsupported
		// families deliberately fall through to their existing handlers.
		if ctx.Parsed == nil {
			if parsed, parseErr := e.ensureParsedStatement(ctx, query); parseErr == nil {
				ctx.Parsed = parsed
			}
		}
		if ctx.Parsed != nil && (ctx.Parsed.Family == sqlparser.StatementFamilySelect || ctx.Parsed.Family == sqlparser.StatementFamilyInsert || ctx.Parsed.Family == sqlparser.StatementFamilyUpdate || ctx.Parsed.Family == sqlparser.StatementFamilyDelete) {
			if detached, rewriteErr := rewriteStatementAST(ctx.Parsed.AST); rewriteErr == nil {
				copy := *ctx.Parsed
				copy.AST = detached
				ctx.Parsed = &copy
			}
		}
	}
	e.prepareRolesGraphMLSession(mysqlSession)
	if result, handled, err := e.executeDirectSystemVariableSelect(query, mysqlSession); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		} else {
			results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: result, Message: "system variable query executed successfully"}
		}
		return
	}
	if rewritten := rewriteQualifiedSystemVariables(query); rewritten != query {
		query = rewritten
		if ctx != nil {
			ctx.RawQuery = rewritten
		}
	}
	if effectiveSession, viewSecurityRequired, err := e.applyViewExecutionSecurity(mysqlSession, query, databaseName); err != nil {
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		return
	} else if effectiveSession != mysqlSession {
		mysqlSession = effectiveSession
		ctx.Session = effectiveSession
		ctx.ViewSecurityRequired = viewSecurityRequired
	} else {
		ctx.ViewSecurityRequired = viewSecurityRequired
	}
	if rewritten, err := rewriteJSONValueReturningQuery(query); err != nil {
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		return
	} else if rewritten != query {
		query = rewritten
		if ctx != nil {
			ctx.RawQuery = rewritten
		}
	}
	if handled, err := e.executeRawJSONValueCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeRawTemporaryTableCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeTablespaceCompatibility(ctx, query); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeHandlerCompatibility(ctx, mysqlSession, query, databaseName, results); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if rewritten := e.rewriteTemporaryTableReferences(mysqlSession, query); rewritten != query {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if rewritten, err := rewriteExtractDateFunctions(query); err != nil {
		metricStatus = "error"
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		return
	} else if rewritten != query {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if rewritten, err := e.rewriteNestedCTESubqueries(query); err != nil {
		metricStatus = "error"
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		return
	} else if rewritten != "" {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if unlock, err := e.acquireStatementTableLocks(ctx, mysqlSession, query, databaseName); err != nil {
		metricStatus = "error"
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		return
	} else {
		defer unlock()
	}
	globalUnlock, globalErr := e.acquireGlobalReadLockForStatement(ctx.Context, mysqlSession, query)
	if globalErr != nil {
		metricStatus = "error"
		results <- &Result{Err: globalErr, ResultType: common.RESULT_TYPE_QUERY, Message: globalErr.Error()}
		return
	}
	defer globalUnlock()
	if err := validateCTEQuerySyntax(query); err != nil {
		metricStatus = "error"
		results <- &Result{Err: newExecutorErrorf("cte-parse", ExecutionErrorCodeValidation, databaseName, "", query, err, "invalid CTE statement"), ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		return
	}
	if shouldClearSessionWarnings(query) {
		clearSessionWarnings(mysqlSession)
	}
	if e.executeUserVariableAssignment(ctx, query, mysqlSession) {
		return
	}
	if ctx != nil && ctx.Parsed != nil {
		if prepared, ok := ctx.Parsed.AST.(*sqlparser.PreparedStatement); ok {
			if handled, err := e.executeParsedPreparedStatement(ctx, mysqlSession, prepared, databaseName, results); handled {
				if err != nil {
					metricStatus = "error"
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
				}
				return
			}
		}
		if component, ok := ctx.Parsed.AST.(*sqlparser.ComponentStatement); ok {
			if handled, err := e.executeParsedComponentLifecycle(ctx, mysqlSession, component); handled {
				if err != nil {
					metricStatus = "error"
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
				}
				return
			}
		}
		if admin, ok := ctx.Parsed.AST.(*sqlparser.AdminStatement); ok {
			if handled, err := e.executeParsedReplicationAdmin(admin); handled {
				if err != nil {
					metricStatus = "error"
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
				} else {
					results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "statement executed successfully"}
				}
				return
			}
		}
	}
	if handled, err := e.executeSQLPreparedStatementCompatibility(ctx, mysqlSession, query, databaseName, results); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}

	if cmd, name, ok := normalizedTransactionCommand(query); ok {
		e.executeTransactionCommand(ctx, cmd, name, mysqlSession)
		return
	}
	if handled, err := e.executeXACompatibility(ctx, mysqlSession, query); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		} else if !isXARecoverQuery(query) {
			results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "XA statement executed successfully"}
		}
		return
	}
	if ctx != nil && ctx.Parsed != nil {
		if admin, ok := ctx.Parsed.AST.(*sqlparser.AdminStatement); ok {
			if parsedResult, parsedErr := e.executeParsedAdmin(ctx, admin, mysqlSession); parsedResult != nil || parsedErr != nil {
				if parsedErr != nil {
					metricStatus = "error"
					results <- &Result{Err: parsedErr, ResultType: common.RESULT_TYPE_QUERY, Message: parsedErr.Error()}
				} else {
					results <- parsedResult
				}
				return
			}
		}
	}
	if handled, err := e.executeAdminCompatibility(ctx, mysqlSession, query); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
			return
		}
		if ctx.AdminResult != nil {
			results <- ctx.AdminResult
			return
		}
		results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "statement executed successfully"}
		return
	}
	if handled, err := e.executeMySQLOptimizerCostMutation(ctx, mysqlSession, query); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
			return
		}
		results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "statement executed successfully"}
		return
	}

	if err := rejectUnsupportedCreateTableConstraintsSQL(query); err != nil {
		metricStatus = "error"
		results <- &Result{
			Err:        err,
			ResultType: common.RESULT_TYPE_QUERY,
			Message:    err.Error(),
		}
		return
	}
	if handled, err := e.executeShowCreateDatabaseCompatibility(ctx, query); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}

	if isShowFullTablesQuery(query) && ctx.Parsed == nil {
		e.executeShowFullTablesRaw(ctx, mysqlSession, query, databaseName)
		return
	}
	if handled := e.executeAccountStatement(ctx, query); handled {
		return
	}
	if handled, err := e.executeRawCreateTableLikeCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		}
		return
	}
	if handled := e.executeStoredObjectCall(ctx, query, databaseName); handled {
		return
	}
	if handled := e.executeStoredFunctionCall(ctx, query, databaseName); handled {
		return
	}
	if handled := e.executeShowCreateStoredObject(ctx, query, databaseName); handled {
		return
	}
	if handled := e.executeStoredObjectAlter(ctx, query, databaseName); handled {
		return
	}
	if handled := e.executeStoredObjectDDL(ctx, query, databaseName); handled {
		return
	}
	if handled, err := e.executeRawCreateTableIndexVisibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeRawFullTextSpatialCreate(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeRawStandaloneIndexCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		} else {
			results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: "index executed successfully"}
		}
		return
	}
	if ctx != nil && ctx.Parsed == nil {
		if family, classifyErr := sqlparser.ClassifyStatement(query); classifyErr == nil && family == sqlparser.StatementFamilyAlter {
			if parsed, parseErr := e.ensureParsedStatement(ctx, query); parseErr == nil {
				ctx.Parsed = parsed
			}
		}
	}
	if ctx != nil && ctx.Parsed != nil && ctx.Parsed.Family == sqlparser.StatementFamilyAlter {
		if alterStmt, ok := ctx.Parsed.AST.(*sqlparser.AlterTable); ok && len(alterStmt.Operations) == 1 && (alterStmt.Operations[0].Kind == sqlparser.AlterOperationTablespace || alterStmt.Operations[0].Kind == sqlparser.AlterOperationPartition) {
			if handled, err := e.executeStructuredAlterCompatibility(ctx, alterStmt, databaseName); handled {
				if err != nil {
					metricStatus = "error"
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
				} else {
					message := "ALTER TABLE TABLESPACE executed successfully"
					if alterStmt.Operations[0].Kind == sqlparser.AlterOperationPartition {
						message = "ALTER TABLE PARTITION executed successfully"
					}
					results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: message}
				}
				return
			}
		}
	}
	if handled, err := e.executeRawCreatePartitionCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeRawPartitionMaintenance(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeRawTableTablespaceCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeFullTextQuery(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeSpatialQuery(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if ctx != nil && ctx.Parsed == nil {
		if parsed, stagedErr := e.ensureParsedStatement(ctx, query); stagedErr != nil || parsed.Family != sqlparser.StatementFamilyAlter {
			// Keep the legacy compatibility path for unsupported or non-ALTER
			// families; the staged parser must not widen this branch.
		}
	}
	if ctx != nil && ctx.Parsed != nil && ctx.Parsed.Family == sqlparser.StatementFamilyAlter {
		if alterStmt, ok := ctx.Parsed.AST.(*sqlparser.AlterTable); ok {
			if handled, err := e.executeStructuredAlterCompatibility(ctx, alterStmt, databaseName); handled {
				if err != nil {
					metricStatus = "error"
					results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
					return
				}
				results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: "ALTER TABLE executed successfully"}
				return
			}
		}
	}
	if handled, err := e.executeRawAlterCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
			return
		}
		results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: "ALTER TABLE executed successfully"}
		return
	}
	if handled, dropped, err := e.executeRawDropTableCompatibility(ctx, query, databaseName, mysqlSession); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL, Message: err.Error()}
			return
		}
		results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("%d table(s) dropped successfully", dropped)}
		return
	}
	if handled, err := e.executeGeneralWindowQuery(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeAdvancedWindowQuery(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		}
		return
	}
	if handled, err := e.executeCTECompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeCorrelatedScalarSubqueryCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeCorrelatedPredicateSubqueryCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeCorrelatedDerivedOuterCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if handled, err := e.executeCorrelatedSubqueryCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		}
		return
	}
	if rewritten, handled, err := e.rewriteCorrelatedDMLSubquery(ctx, query, databaseName); handled {
		if err != nil {
			metricStatus = "error"
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
			return
		}
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if handled, err := e.executeSimpleWindowQuery(ctx, query, databaseName); handled {
		if err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		}
		return
	}
	if handled := e.executeViewDDL(ctx, query, databaseName); handled {
		return
	}
	if handled := e.executeShowCreateView(ctx, query, databaseName); handled {
		return
	}
	if rewritten, err := e.rewriteSimpleCTEQuery(query); err != nil {
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	} else if rewritten != "" {
		query = rewritten
		ctx.RawQuery = rewritten
	} else if withStatementPrefix(query) && !strings.HasPrefix(strings.ToLower(strings.TrimSpace(query)), "with recursive ") {
		err := common.NewErr(common.ErrNotSupportedYet, "CTE")
		metricStatus = "error"
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		return
	}
	if rewritten, err := e.rewriteViewQueryForExecution(query, databaseName); err != nil {
		results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY}
		return
	} else if rewritten != "" {
		query = rewritten
		ctx.RawQuery = rewritten
	}

	if handled := e.executeAdminReadQuery(ctx, query, databaseName); handled {
		return
	}
	if result, handled, err := e.executePerformanceSchemaThreadsUpdate(query, mysqlSession); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
			return
		}
		results <- result
		return
	}
	if result, handled, err := e.executePerformanceSchemaSetupActorsMutation(query, mysqlSession); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
			return
		}
		results <- result
		return
	}
	if result, handled, err := e.executePerformanceSchemaSetupObjectsMutation(query, mysqlSession); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
			return
		}
		results <- result
		return
	}
	if result, handled, err := e.executePerformanceSchemaSetupUpdate(query, mysqlSession); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
			return
		}
		results <- result
		return
	}

	if selectResult, handled, err := e.executeInformationSchemaMetadataSelect(query, mysqlSession); handled {
		if err != nil {
			results <- &Result{
				Err:        newExecutorErrorf("execute-metadata-select", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute metadata SELECT failed"),
				ResultType: common.RESULT_TYPE_QUERY,
				Message:    "metadata SELECT query failed",
			}
			return
		}
		selectResult = normalizeInformationSchemaAggregate(query, selectResult)
		results <- &Result{
			ResultType: common.RESULT_TYPE_QUERY,
			Data:       selectResult,
			Message:    fmt.Sprintf("SELECT query executed successfully, %d rows returned", selectResult.RowCount),
		}
		return
	}
	if handled, err := e.executeDerivedTableCompatibility(ctx, query, databaseName); handled {
		if err != nil {
			results <- &Result{Err: newExecutorErrorf("execute-derived-table", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute derived table failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "derived table query failed"}
		}
		return
	}
	if !isInsertOrReplaceQuery(query) {
		if branches, operators, ok := splitSetOperationQuery(query); ok && hasNonUnionSetOperator(operators) {
			selectResult, err := e.executeMixedSetOperationQuery(ctx, branches, operators, databaseName)
			if err != nil {
				results <- &Result{Err: newExecutorErrorf("execute-set-operation", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute set operation failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "set operation failed"}
				return
			}
			results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: selectResult, Message: fmt.Sprintf("set operation executed successfully, %d rows returned", selectResult.RowCount)}
			return
		}

		if branches, unionAll, ok := splitUnionQuery(query); ok {
			selectResult, err := e.executeUnionQuery(ctx, branches, unionAll, databaseName)
			if err != nil {
				results <- &Result{Err: newExecutorErrorf("execute-union", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute UNION failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "UNION query failed"}
				return
			}
			results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: selectResult, Message: fmt.Sprintf("UNION query executed successfully, %d rows returned", selectResult.RowCount)}
			return
		}
		if branches, operators, ok := splitIntersectExceptQuery(query); ok {
			selectResult, err := e.executeIntersectExceptQuery(ctx, branches, operators, databaseName)
			if err != nil {
				results <- &Result{Err: newExecutorErrorf("execute-set-operation", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute set operation failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "set operation failed"}
				return
			}
			results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: selectResult, Message: fmt.Sprintf("set operation executed successfully, %d rows returned", selectResult.RowCount)}
			return
		}
	}
	if rewritten, err := e.rewriteSimpleInSubquery(ctx, query, databaseName); err != nil {
		results <- &Result{Err: newExecutorErrorf("execute-subquery", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute subquery failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "subquery failed"}
		return
	} else if rewritten != "" {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if rewritten, err := e.rewriteSimpleQuantifiedSubqueries(ctx, query, databaseName); err != nil {
		results <- &Result{Err: newExecutorErrorf("execute-quantified-subquery", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute quantified subquery failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "quantified subquery failed"}
		return
	} else if rewritten != "" {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if rewritten, err := e.rewriteSimpleScalarSubqueries(ctx, query, databaseName); err != nil {
		results <- &Result{Err: newExecutorErrorf("execute-scalar-subquery", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute scalar subquery failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "scalar subquery failed"}
		return
	} else if rewritten != "" {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if rewritten := e.rewriteSessionUserVariables(query, mysqlSession); rewritten != query {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if rewritten := rewriteSessionMetadataFunctions(query); rewritten != query {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if rewritten := rewriteQualifiedSystemVariables(query); rewritten != query {
		query = rewritten
		ctx.RawQuery = rewritten
	}
	if handled, err := e.executeXACompatibility(ctx, mysqlSession, query); handled {
		if err != nil {
			results <- &Result{Err: err, ResultType: common.RESULT_TYPE_QUERY, Message: err.Error()}
		} else if !isXARecoverQuery(query) {
			results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: "XA statement executed successfully"}
		}
		return
	}
	// SQL语法解析。SHOW/DESCRIBE/EXPLAIN use the staged parser when their
	// structured AST is available; other families retain the existing parser
	// until their migration task is complete.
	var stmt sqlparser.Statement
	var err error
	if parsed, stagedErr := e.ensureParsedStatement(ctx, query); stagedErr == nil &&
		(parsed.Family == sqlparser.StatementFamilyShow || parsed.Family == sqlparser.StatementFamilyExplain || parsed.Family == sqlparser.StatementFamilySet || parsed.Family == sqlparser.StatementFamilyDDL) {
		if tableDDL, ok := parsed.AST.(*sqlparser.TableDDLStatement); ok && tableDDL.Primary != nil {
			stmt = tableDDL.Primary
		} else {
			stmt = parsed.AST
		}
	} else {
		stmt, err = sqlparser.Parse(query)
	}
	if err != nil {
		ctx.statementParseError = true
		results <- &Result{
			Err:        newExecutorErrorf("sql-parse", ExecutionErrorCodeValidation, "", "", query, err, "SQL parse error"),
			ResultType: common.RESULT_TYPE_QUERY,
			Message:    "Failed to parse SQL statement",
		}
		return
	}

	// 根据不同语句类型分派执行
	switch stmt := stmt.(type) {
	case *sqlparser.Select:
		// 执行SELECT查询
		selectResult, err := e.executeSelectStatement(ctx, stmt, databaseName)
		if err != nil {
			results <- &Result{
				Err:        newExecutorErrorf("execute-select", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute SELECT failed"),
				ResultType: common.RESULT_TYPE_QUERY,
				Message:    "SELECT query failed",
			}
		} else {
			e.recordInnoDBNonLockingAutocommitReadOnlyCommit(mysqlSession, query, stmt)
			// 将SelectResult转换为Result
			result := &Result{
				ResultType: common.RESULT_TYPE_QUERY,
				Data:       selectResult,
				Message:    fmt.Sprintf("SELECT query executed successfully, %d rows returned", selectResult.RowCount),
			}
			results <- result
		}
	case *sqlparser.Union:
		if selectResult, handled, err := e.executeInformationSchemaMetadataSelect(query, mysqlSession); handled {
			if err != nil {
				results <- &Result{
					Err:        newExecutorErrorf("execute-metadata-union", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute metadata UNION failed"),
					ResultType: common.RESULT_TYPE_QUERY,
					Message:    "metadata UNION query failed",
				}
				return
			}
			selectResult = normalizeInformationSchemaAggregate(query, selectResult)
			results <- &Result{
				ResultType: common.RESULT_TYPE_QUERY,
				Data:       selectResult,
				Message:    fmt.Sprintf("SELECT query executed successfully, %d rows returned", selectResult.RowCount),
			}
			return
		}
		results <- &Result{
			Err:        newExecutorErrorf("statement-dispatch", ExecutionErrorCodeValidation, databaseName, "", query, fmt.Errorf("unsupported statement type: %T", stmt), "unsupported statement type"),
			ResultType: common.RESULT_TYPE_QUERY,
			Message:    "Unsupported statement type",
		}
	case *sqlparser.Insert:
		// 执行INSERT语句
		if err := e.prepareTransactionalDML(mysqlSession); err != nil {
			ctx.observeStatementResult(&Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()})
			results <- &Result{
				Err:        err,
				ResultType: innodbcommon.RESULT_TYPE_ERROR,
				Message:    err.Error(),
			}
			return
		}
		dmlResult, err := e.executeInsertStatement(ctx, stmt, databaseName, mysqlSession)
		if err != nil {
			result := &Result{Err: newExecutorErrorf("execute-insert", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute INSERT failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "INSERT failed"}
			ctx.observeStatementResult(result)
			results <- &Result{
				Err:        result.Err,
				ResultType: common.RESULT_TYPE_QUERY,
				Message:    "INSERT failed",
			}
		} else {
			if mysqlSession != nil {
				mysqlSession.SetParamByName("row_count", int64(dmlResult.AffectedRows))
			}
			result := &Result{
				ResultType:   common.RESULT_TYPE_QUERY,
				Data:         dmlResult,
				AffectedRows: dmlResult.AffectedRows,
				LastInsertID: dmlResult.LastInsertId,
				Warnings:     dmlResult.Warnings,
				Message:      dmlResult.Message,
			}
			ctx.observeStatementResult(result)
			results <- result
		}
	case *sqlparser.Update:
		// 执行UPDATE语句
		if err := e.prepareTransactionalDML(mysqlSession); err != nil {
			ctx.observeStatementResult(&Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()})
			results <- &Result{
				Err:        err,
				ResultType: innodbcommon.RESULT_TYPE_ERROR,
				Message:    err.Error(),
			}
			return
		}
		dmlResult, err := e.executeUpdateStatement(ctx, stmt, databaseName, mysqlSession)
		if err != nil {
			result := &Result{Err: newExecutorErrorf("execute-update", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute UPDATE failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "UPDATE failed"}
			ctx.observeStatementResult(result)
			results <- &Result{
				Err:        result.Err,
				ResultType: common.RESULT_TYPE_QUERY,
				Message:    "UPDATE failed",
			}
		} else {
			if mysqlSession != nil {
				mysqlSession.SetParamByName("row_count", int64(dmlResult.AffectedRows))
			}
			result := &Result{
				ResultType:   common.RESULT_TYPE_QUERY,
				Data:         dmlResult,
				AffectedRows: dmlResult.AffectedRows,
				LastInsertID: dmlResult.LastInsertId,
				Warnings:     dmlResult.Warnings,
				Message:      dmlResult.Message,
			}
			ctx.observeStatementResult(result)
			results <- result
		}
	case *sqlparser.Delete:
		// 执行DELETE语句
		if err := e.prepareTransactionalDML(mysqlSession); err != nil {
			ctx.observeStatementResult(&Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()})
			results <- &Result{
				Err:        err,
				ResultType: innodbcommon.RESULT_TYPE_ERROR,
				Message:    err.Error(),
			}
			return
		}
		dmlResult, err := e.executeDeleteStatement(ctx, stmt, databaseName, mysqlSession)
		if err != nil {
			result := &Result{Err: newExecutorErrorf("execute-delete", ExecutionErrorCodeUnknown, databaseName, "", query, err, "execute DELETE failed"), ResultType: common.RESULT_TYPE_QUERY, Message: "DELETE failed"}
			ctx.observeStatementResult(result)
			results <- &Result{
				Err:        result.Err,
				ResultType: common.RESULT_TYPE_QUERY,
				Message:    "DELETE failed",
			}
		} else {
			if mysqlSession != nil {
				mysqlSession.SetParamByName("row_count", int64(dmlResult.AffectedRows))
			}
			result := &Result{
				ResultType:   common.RESULT_TYPE_QUERY,
				Data:         dmlResult,
				AffectedRows: dmlResult.AffectedRows,
				LastInsertID: dmlResult.LastInsertId,
				Warnings:     dmlResult.Warnings,
				Message:      dmlResult.Message,
			}
			ctx.observeStatementResult(result)
			results <- result
		}
	case *sqlparser.DDL:
		e.executeDDL(stmt, mysqlSession, databaseName, results, query)
	case *sqlparser.DBDDL:
		e.normalizeDBDDLOptions(stmt)
		e.executeDBDDL(stmt, mysqlSession, results)
	case *sqlparser.Show:
		e.executeShowStatementWithQuery(ctx, stmt, mysqlSession, query)
	case *sqlparser.ExplainStatement:
		e.executeExplainQuery(ctx, query, databaseName)
	case *sqlparser.Set:
		e.executeSetStatement(ctx, stmt, mysqlSession)
	case *sqlparser.Use:
		// 处理USE语句
		dbName := stmt.DBName.String()
		logger.Debugf(" 处理USE语句: %s", dbName)

		// 设置会话的数据库上下文（如果有会话的话）
		// 注意：这里的mysqlSession可能为nil，需要检查
		if mysqlSession != nil {
			mysqlSession.SetParamByName("database", dbName)
			logger.Debugf(" 会话数据库上下文已设置为: %s", dbName)
		}

		results <- &Result{
			ResultType: common.RESULT_TYPE_QUERY,
			Message:    fmt.Sprintf("Database changed to '%s'", dbName),
		}
	default:
		results <- &Result{
			Err:        newExecutorErrorf("statement-dispatch", ExecutionErrorCodeValidation, databaseName, "", query, fmt.Errorf("unsupported statement type: %T", stmt), "unsupported statement type"),
			ResultType: common.RESULT_TYPE_QUERY,
			Message:    "Unsupported statement type",
		}
	}
}

// RecordProtocolCommand records a protocol command using the command
// instrument's current setup_instruments state. Global command counters stay
// visible even when the individual Performance Schema instrument is disabled;
// only the statement event is filtered or untimed.
func (e *XMySQLExecutor) RecordProtocolCommand(threadID int64, user, host, database, statementType, status string, latency time.Duration) {
	if e == nil || e.metricsRecorder == nil {
		return
	}
	enabled, timed := e.performanceSchemaInstrumentSetting(statementType)
	e.metricsRecorder.RecordProtocolCommandWithSettings(threadID, user, host, database, statementType, status, latency, enabled, true, timed)
}

// performanceSchemaSessionAttributesWithLimit projects the per-session
// connection attributes into the bounded Performance Schema buffer. The
// current runtime receives already-decoded key/value attributes rather than
// the original protocol payload, so the compatibility boundary accounts for
// length-encoded key/value bytes and preserves deterministic key order. When
// the buffer can hold it, MySQL also exposes a _truncated attribute with the
// number of source bytes not retained.

// PhysicalPlan 是逻辑计划转换后的物理执行计划（别名）
type PhysicalPlan = plan.PhysicalPlan

// InfoSchemaAdapter在select_executor.go中已定义

// OptimizeLogicalPlan delegates to the shared optimizer pipeline so callers
// entering through the engine do not silently bypass plan normalization,
// predicate pushdown, pruning, and index access selection.
func OptimizeLogicalPlan(logicalPlan plan.LogicalPlan) plan.LogicalPlan {
	return plan.OptimizeLogicalPlan(logicalPlan)
}

// BuildShowPlan 构建 SHOW 语句的逻辑计划（简化实现）
func BuildShowPlan(stmt *sqlparser.Show) (plan.LogicalPlan, error) {
	if stmt == nil {
		return nil, fmt.Errorf("show statement is nil")
	}
	return &showLogicalPlan{
		showType: stmt.Type,
	}, nil
}

// SetAdditionalManagers 设置额外的管理器组件（用于存储引擎集成）
func (e *XMySQLExecutor) SetAdditionalManagers(
	indexManager *manager.IndexManager,
	storageManager *manager.StorageManager,
	tableStorageManager *manager.TableStorageManager,
) {
	// 存储额外的管理器，以便DML执行器可以访问
	e.indexManager = indexManager
	e.storageManager = storageManager
	e.tableStorageManager = tableStorageManager

	logger.Debugf(" Additional managers set: IndexManager=%v, StorageManager=%v, TableStorageManager=%v",
		indexManager != nil, storageManager != nil, tableStorageManager != nil)
}

func (e *XMySQLExecutor) getTransactionManager() (*manager.TransactionManager, error) {
	if e == nil {
		return nil, NewExecutionErrorWithCause(
			"engine",
			"get-transaction-manager",
			ExecutionErrorCodeTxnContextInvalid,
			"",
			"",
			"",
			0,
			fmt.Errorf("executor is nil"),
			"executor is nil",
		)
	}

	if e.txManager != nil {
		return e.txManager, nil
	}

	if e.storageManager == nil {
		return nil, NewExecutionErrorWithCause(
			"engine",
			"get-transaction-manager",
			ExecutionErrorCodeStorageMissing,
			"",
			"",
			"",
			0,
			fmt.Errorf("storage manager is not initialized"),
			"storage manager is not initialized",
		)
	}

	txManager := e.storageManager.GetTransactionManager()
	if txManager == nil {
		return nil, NewExecutionErrorWithCause(
			"engine",
			"get-transaction-manager",
			ExecutionErrorCodeTxnContextInvalid,
			"",
			"",
			"",
			0,
			fmt.Errorf("transaction manager is not initialized"),
			"transaction manager is not initialized",
		)
	}

	return txManager, nil
}

func (e *XMySQLExecutor) SetTransactionManager(txManager *manager.TransactionManager) {
	e.txManager = txManager
}

// SetLockManager attaches the lock manager used by PROCESSLIST and
// PERFORMANCE_SCHEMA compatibility views for live wait diagnostics.
func (e *XMySQLExecutor) SetLockManager(lockManager *manager.LockManager) {
	e.lockManager = lockManager
	e.syncPerformanceSchemaWaitInstrumentation()
}

func (e *XMySQLExecutor) getDataDir() string {
	if e == nil {
		return "data"
	}
	return executorDataDir(e.conf)
}
