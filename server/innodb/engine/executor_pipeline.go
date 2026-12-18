package engine

import (
	"runtime"
	"strings"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	observabilitymetrics "github.com/zhukovaskychina/xmysql-server/server/observability/metrics"
)

// ExecutionPipeline owns the per-statement lifecycle previously inlined in
// XMySQLExecutor.executeQuery: statement metrics, CPU/journal teardown, staged
// parsing and rewrites, handler dispatch, cleanup draining, and result channel
// publication.
//
// executor is a transitional dependency; a later task narrows it.
type ExecutionPipeline struct {
	handlers *HandlerRegistry
	executor *XMySQLExecutor // transitional; Task 13 narrows this
}

// NewExecutionPipeline builds a pipeline that dispatches through handlers and
// borrows the executor's lifecycle helpers.
func NewExecutionPipeline(handlers *HandlerRegistry, executor *XMySQLExecutor) *ExecutionPipeline {
	return &ExecutionPipeline{handlers: handlers, executor: executor}
}

// Run executes one statement end to end. The defer registration order is part
// of the observable behavior: the result channel is closed last, after the
// metrics, journal, and statement-lifecycle defers have run.
func (p *ExecutionPipeline) Run(ctx *ExecutionContext, mysqlSession server.MySQLServerSession, query string, databaseName string, results chan *Result) {
	query = rewriteCharsetIntroducers(query)
	// Publish the result channel only after all query lifecycle defers have
	// completed. Callers that range until channel close must be able to observe
	// the matching metrics and statement-history records immediately afterward.
	defer close(results)
	if err := p.executor.pointStatementFence(mysqlSession, query); err != nil {
		results <- &Result{Err: err}
		return
	}
	defer p.executor.observabilityService().beginActiveStatement(mysqlSession, query, databaseName)()
	if ctx != nil && ctx.Session == nil {
		ctx.Session = mysqlSession
	}
	startedAt := time.Now()
	metricStatus := "success"
	if p.executor.metricsRecorder != nil {
		threadID := int64(0)
		if mysqlSession != nil {
			threadID = int64(sessionConnectionID(mysqlSession))
		}
		if p.executor.observabilityService().performanceSchemaMemoryInstrumentEnabled() {
			user := sessionStringParam(mysqlSession, "user")
			host := sessionStringParam(mysqlSession, "host")
			p.executor.metricsRecorder.BeginStatementMemory(threadID)
			p.executor.metricsRecorder.RecordMemoryAllocationWithIdentity(threadID, user, host, "memory/sql/THD::main_mem_root", int64(len(query)))
			defer func() {
				p.executor.metricsRecorder.RecordMemoryFreeWithIdentity(threadID, user, host, "memory/sql/THD::main_mem_root", int64(len(query)))
				p.executor.metricsRecorder.EndStatementMemory(threadID)
			}()
		}
		defer func() {
			latency := time.Since(startedAt)
			statementType := metricStatementTypeForContext(ctx, query)
			p.executor.metricsRecorder.RecordQuery(databaseName, statementType, metricStatus, latency)
			if ctx != nil {
				ctx.statementMetricStatus = metricStatus
			}
			if ctx != nil && ctx.statementMetricsDeferred {
				if metricStatus == "error" && !ctx.errorMetricsDeferred {
					p.executor.observabilityService().recordQueryErrorCode(databaseName, string(ExecutionErrorCodeUnknown))
				}
				return
			}
			user, host := "", ""
			if mysqlSession != nil {
				user, _ = mysqlSession.GetParamByName("user").(string)
				host, _ = mysqlSession.GetParamByName("host").(string)
			}
			actorSetting := p.executor.observabilityService().performanceSchemaStatementSettingForSession(mysqlSession)
			instrumentEnabled, instrumentTimed := p.executor.observabilityService().performanceSchemaInstrumentSetting(performanceSchemaStatementEventName(statementType))
			stageInstrumented, stageTimed := p.executor.observabilityService().performanceSchemaInstrumentSetting("stage/sql/execute")
			actorSetting.Enabled = actorSetting.Enabled && instrumentEnabled
			stageInstrumented = stageInstrumented && actorSetting.Enabled
			p.executor.metricsRecorder.RecordStatementWithThreadIDAndIdentityAndAccountingWithRowsExaminedAndScanAndIndexUsageAndSortRowsAndScanAndRangeAndJoinWithTimerAndCPU(
				threadID, user, host, databaseName, strings.TrimSpace(query), statementType, metricStatus, latency,
				ctx.statementRowsAffected.Load(), ctx.statementRowsSent.Load(), ctx.statementRowsExamined.Load(), ctx.statementSelectScan.Load(), ctx.statementSelectRange.Load(), ctx.statementSelectFullJoin.Load(), ctx.statementSelectFullRangeJoin.Load(), ctx.statementSelectRangeCheck.Load(), ctx.statementNoIndexUsed.Load(), ctx.statementNoGoodIndexUsed.Load(), ctx.statementSortRows.Load(), ctx.statementSortScan.Load(), ctx.statementSortRange.Load(), ctx.statementWarnings.Load(), ctx.statementCPUTime.Load(), ctx.statementCPUTimeCaptured.Load(), actorSetting.Enabled, actorSetting.History, instrumentTimed, stageInstrumented, stageTimed,
			)
			if metricStatus == "error" && (ctx == nil || !ctx.errorMetricsDeferred) {
				p.executor.observabilityService().recordQueryErrorCode(databaseName, string(ExecutionErrorCodeUnknown))
			}
		}()
	}
	if p.executor.metricsRecorder != nil && ctx != nil && p.executor.observabilityService().performanceSchemaConsumerEnabled("events_statements_cpu") {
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
			p.executor.clearTransactionJournal(mysqlSession)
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
			if parsed, parseErr := p.executor.ensureParsedStatement(ctx, query); parseErr == nil {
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
	p.executor.prepareRolesGraphMLSession(mysqlSession)
	if result, handled, err := p.executor.executeDirectSystemVariableSelect(query, mysqlSession); handled {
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
	if effectiveSession, viewSecurityRequired, err := p.executor.applyViewExecutionSecurity(mysqlSession, query, databaseName); err != nil {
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
	// Compatibility handlers acquire statement-scoped locks inside the chain,
	// so the releases must run at function return, after later defers (registered
	// below) have completed. Do not defer unlock inside a handler.
	// Prefer the executor's live registry so callers that swap
	// executor.handlers keep the historical behavior. The constructor wires
	// both pointers to the same registry.
	handlers := p.handlers
	if p.executor != nil && p.executor.handlers != nil {
		handlers = p.executor.handlers
	}
	if handlers == nil {
		// Executors built as literals bypass the constructor (mostly tests); keep
		// their behavior identical to constructed executors.
		handlers = NewHandlerRegistry(allStatementHandlers(p.executor)...)
	}
	defer ctx.RunCleanups()
	if handled, err := handlers.Dispatch(ctx, query, databaseName, results); handled {
		if err != nil {
			if ctx.MetricError {
				metricStatus = "error"
			}
			message := err.Error()
			if ctx.ResultMessage != nil {
				message = *ctx.ResultMessage
			}
			results <- &Result{Err: err, ResultType: ctx.ResultType, Message: message}
		}
		return
	}
}
