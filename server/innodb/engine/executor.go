package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/plan"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	observabilitymetrics "github.com/zhukovaskychina/xmysql-server/server/observability/metrics"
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
	// handlers is the statement handler chain introduced by the executor
	// decomposition. executeQuery does not consult it yet; dispatch moves into
	// the registry in a later task. Registration order is the only ordering.
	handlers *HandlerRegistry
	// pipeline owns the per-statement lifecycle (metrics, rewrites, dispatch,
	// cleanups, channel close) that used to be inlined in executeQuery.
	pipeline *ExecutionPipeline
	// observability owns statement-observability lifecycle helpers (active
	// statements, error-code accounting, Performance Schema gates). The
	// pipeline routes through it; XMySQLExecutor keeps facades for existing
	// callers.
	observability *ObservabilityService

	// 管理器组件 - 添加这些字段来访问各个管理器
	optimizerManager            interface{} // 查询优化器管理器
	bufferPoolManager           interface{} // 缓冲池管理器
	btreeManager                interface{} // B+树管理器
	tableManager                interface{} // 表管理器
	optimizerCostMu             sync.RWMutex
	optimizerCostSnapshot       optimizerCostRuntimeSnapshot
	optimizerCostSnapshotLoaded bool

	// 存储引擎相关管理器 - 新增字段
	indexManager        *manager.IndexManager        // 索引管理器
	storageManager      *manager.StorageManager      // 存储管理器
	tableStorageManager *manager.TableStorageManager // 表存储映射管理器
	txManager           *manager.TransactionManager  // 事务管理器
	lockManager         *manager.LockManager         // 锁等待诊断
	metricsRecorder     *observabilitymetrics.RuntimeRecorder
	// 复制运行时控制：原先散落在 executor 上的 33 个 replication hook/provider
	// 字段收敛到 replicationControlState，并由 replication 统一暴露。
	replicationControlState                                           // 默认 ReplicationControl 的状态存储（嵌入以保持既有字段访问）
	replication                                                       ReplicationControl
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
	executor := &XMySQLExecutor{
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
	executor.replication = &defaultReplicationControl{executor: executor, state: &executor.replicationControlState}
	executor.observability = NewObservabilityService(executor)
	executor.handlers = NewHandlerRegistry(allStatementHandlers(executor)...)
	executor.pipeline = NewExecutionPipeline(executor.handlers, executor)
	return executor
}

// observabilityService returns the executor's observability service. Literal
// fixtures that bypass the constructor get an uncached service so lazy callers
// never mutate shared state; a nil executor yields an empty service whose
// methods retain their historical nil-receiver behavior.
func (e *XMySQLExecutor) observabilityService() *ObservabilityService {
	if e == nil {
		return &ObservabilityService{}
	}
	if e.observability == nil {
		return NewObservabilityService(e)
	}
	return e.observability
}

func (e *XMySQLExecutor) beginActiveStatement(session server.MySQLServerSession, query, database string) func() {
	return e.observabilityService().beginActiveStatement(session, query, database)
}

func (e *XMySQLExecutor) recordQueryErrorCode(database, code string) {
	e.observabilityService().recordQueryErrorCode(database, code)
}

func (e *XMySQLExecutor) performanceSchemaConsumerEnabled(name string) bool {
	return e.observabilityService().performanceSchemaConsumerEnabled(name)
}

func (e *XMySQLExecutor) performanceSchemaStatementSettingForSession(session server.MySQLServerSession) performanceSchemaActorSetting {
	return e.observabilityService().performanceSchemaStatementSettingForSession(session)
}

func (e *XMySQLExecutor) performanceSchemaMemoryInstrumentEnabled() bool {
	return e.observabilityService().performanceSchemaMemoryInstrumentEnabled()
}

func (e *XMySQLExecutor) performanceSchemaInstrumentSetting(name string) (bool, bool) {
	return e.observabilityService().performanceSchemaInstrumentSetting(name)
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
	pipeline := e.pipeline
	if pipeline == nil {
		// Literal-constructed executors (mostly tests) keep working.
		pipeline = NewExecutionPipeline(e.handlers, e)
	}
	pipeline.Run(ctx, mysqlSession, query, databaseName, results)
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
