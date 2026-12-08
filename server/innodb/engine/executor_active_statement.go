package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server"
	observabilitymetrics "github.com/zhukovaskychina/xmysql-server/server/observability/metrics"
)

func (e *XMySQLExecutor) beginActiveStatement(session server.MySQLServerSession, query, database string) func() {
	if e == nil || session == nil {
		return func() {}
	}
	token := e.activeStatementSequence.Add(1)
	statementType := metricStatementType(query)
	if command, ok := session.GetParamByName("performance_schema_statement_event_name").(string); ok && strings.TrimSpace(command) != "" {
		statementType = command
	}
	actorSetting := e.performanceSchemaStatementSettingForSession(session)
	instrumentEnabled, instrumentTimed := e.performanceSchemaInstrumentSetting(performanceSchemaStatementEventName(statementType))
	event := activeStatement{
		token: token,
		event: observabilitymetrics.StatementEvent{
			Time:          time.Now(),
			ThreadID:      int64(sessionConnectionID(session)),
			Schema:        database,
			SQL:           strings.TrimSpace(query),
			StatementType: statementType,
			Status:        "running",
			Instrumented:  actorSetting.Enabled && instrumentEnabled,
			History:       actorSetting.History,
			Timed:         instrumentTimed,
		},
	}
	e.activeStatementMu.Lock()
	if e.activeStatements == nil {
		e.activeStatements = make(map[server.MySQLServerSession]activeStatement)
	}
	e.activeStatements[session] = event
	e.activeStatementMu.Unlock()
	return func() {
		e.activeStatementMu.Lock()
		if current, ok := e.activeStatements[session]; ok && current.token == token {
			delete(e.activeStatements, session)
		}
		e.activeStatementMu.Unlock()
	}
}

func (e *XMySQLExecutor) activeStatementEvents() []observabilitymetrics.StatementEvent {
	if e == nil {
		return nil
	}
	e.activeStatementMu.RLock()
	events := make([]observabilitymetrics.StatementEvent, 0, len(e.activeStatements))
	for _, statement := range e.activeStatements {
		events = append(events, statement.event)
	}
	e.activeStatementMu.RUnlock()
	sort.Slice(events, func(i, j int) bool {
		if events[i].ThreadID != events[j].ThreadID {
			return events[i].ThreadID < events[j].ThreadID
		}
		return events[i].Time.Before(events[j].Time)
	})
	return events
}

func (e *XMySQLExecutor) beginActiveQuery(session server.MySQLServerSession) (context.Context, func()) {
	queryContext, cancel := context.WithCancel(context.Background())
	if e == nil || session == nil {
		return queryContext, cancel
	}
	token := e.activeQuerySequence.Add(1)
	e.lockPerformanceSchemaMutex(&e.activeQueryMu, "wait/synch/mutex/sql/xmysql/active_query", int64(sessionConnectionID(session)))
	if e.activeQueries == nil {
		e.activeQueries = make(map[server.MySQLServerSession]activeQueryHandle)
	}
	e.activeQueries[session] = activeQueryHandle{token: token, cancel: cancel}
	e.unlockPerformanceSchemaMutex(&e.activeQueryMu, "wait/synch/mutex/sql/xmysql/active_query")
	return queryContext, func() {
		e.lockPerformanceSchemaMutex(&e.activeQueryMu, "wait/synch/mutex/sql/xmysql/active_query", int64(sessionConnectionID(session)))
		if current, ok := e.activeQueries[session]; ok && current.token == token {
			delete(e.activeQueries, session)
		}
		e.unlockPerformanceSchemaMutex(&e.activeQueryMu, "wait/synch/mutex/sql/xmysql/active_query")
		cancel()
	}
}

// CancelActiveQuery interrupts the current query for the connection id. An
// idle target is a successful no-op, matching MySQL KILL QUERY semantics.
func (e *XMySQLExecutor) CancelActiveQuery(targetID uint32) error {
	if e == nil || targetID == 0 {
		return fmt.Errorf("invalid KILL QUERY thread id")
	}
	var cancel context.CancelFunc
	e.lockPerformanceSchemaMutex(&e.activeQueryMu, "wait/synch/mutex/sql/xmysql/active_query", 0)
	for session, handle := range e.activeQueries {
		if sessionConnectionID(session) == targetID {
			cancel = handle.cancel
			break
		}
	}
	e.unlockPerformanceSchemaMutex(&e.activeQueryMu, "wait/synch/mutex/sql/xmysql/active_query")
	if cancel != nil {
		cancel()
	}
	return nil
}

func sessionConnectionID(session server.MySQLServerSession) uint32 {
	if session == nil {
		return 0
	}
	if ctx := session.SessionContext(); ctx != nil {
		if id := ctx.GetConnectionID(); id != 0 {
			return id
		}
	}
	for _, name := range []string{"connection_id", "session_id"} {
		switch value := session.GetParamByName(name).(type) {
		case uint32:
			return value
		case uint64:
			return uint32(value)
		case int:
			return uint32(value)
		case int64:
			return uint32(value)
		case string:
			if parsed, err := strconv.ParseUint(value, 10, 32); err == nil {
				return uint32(parsed)
			}
		}
	}
	return 0
}

func (e *XMySQLExecutor) recordQueryError(database string, err error) {
	if e == nil || e.metricsRecorder == nil || err == nil || !e.performanceSchemaErrorInstrumentEnabled() {
		return
	}
	code := string(ExecutionErrorCodeUnknown)
	var executionErr *ExecutionError
	if errors.As(err, &executionErr) && executionErr != nil && executionErr.ErrorCode != "" {
		code = string(executionErr.ErrorCode)
	}
	e.metricsRecorder.RecordQueryError(database, "execution", code)
}

func (e *XMySQLExecutor) recordQueryErrorForSession(session server.MySQLServerSession, database string, err error) {
	if e == nil || e.metricsRecorder == nil || err == nil || !e.performanceSchemaErrorInstrumentEnabled() {
		return
	}
	code := string(ExecutionErrorCodeUnknown)
	var executionErr *ExecutionError
	if errors.As(err, &executionErr) && executionErr != nil && executionErr.ErrorCode != "" {
		code = string(executionErr.ErrorCode)
	}
	threadID := int64(0)
	user, host := "", ""
	if session != nil {
		threadID = int64(sessionConnectionID(session))
		user, _ = session.GetParamByName("user").(string)
		host, _ = session.GetParamByName("host").(string)
	}
	e.metricsRecorder.RecordQueryErrorWithIdentity(database, "execution", code, threadID, user, host)
}

func (e *XMySQLExecutor) recordQueryErrorHandledForSession(session server.MySQLServerSession, err error) {
	if e == nil || e.metricsRecorder == nil || err == nil || !e.performanceSchemaErrorInstrumentEnabled() {
		return
	}
	code := string(ExecutionErrorCodeUnknown)
	var executionErr *ExecutionError
	if errors.As(err, &executionErr) && executionErr != nil && executionErr.ErrorCode != "" {
		code = string(executionErr.ErrorCode)
	}
	threadID := int64(0)
	user, host := "", ""
	if session != nil {
		threadID = int64(sessionConnectionID(session))
		user, _ = session.GetParamByName("user").(string)
		host, _ = session.GetParamByName("host").(string)
	}
	e.metricsRecorder.RecordQueryErrorHandledWithIdentity(code, threadID, user, host)
}

func (e *XMySQLExecutor) recordQueryErrorCode(database, code string) {
	if e == nil || e.metricsRecorder == nil || !e.performanceSchemaErrorInstrumentEnabled() {
		return
	}
	if code == "" {
		code = string(ExecutionErrorCodeUnknown)
	}
	e.metricsRecorder.RecordQueryError(database, "execution", code)
}

func (e *XMySQLExecutor) recordStatementMetrics(ctx *ExecutionContext, mysqlSession server.MySQLServerSession, query, databaseName, status string, latency time.Duration) {
	if e == nil || e.metricsRecorder == nil || ctx == nil {
		return
	}
	threadID := int64(0)
	user, host := "", ""
	if mysqlSession != nil {
		threadID = int64(sessionConnectionID(mysqlSession))
		user, _ = mysqlSession.GetParamByName("user").(string)
		host, _ = mysqlSession.GetParamByName("host").(string)
	}
	statementType := metricStatementTypeForContext(ctx, query)
	actorSetting := e.performanceSchemaStatementSettingForSession(mysqlSession)
	instrumentEnabled, instrumentTimed := e.performanceSchemaInstrumentSetting(performanceSchemaStatementEventName(statementType))
	stageInstrumented, stageTimed := e.performanceSchemaInstrumentSetting("stage/sql/execute")
	actorSetting.Enabled = actorSetting.Enabled && instrumentEnabled
	stageInstrumented = stageInstrumented && actorSetting.Enabled
	e.metricsRecorder.RecordStatementWithThreadIDAndIdentityAndAccountingWithRowsExaminedAndScanAndIndexUsageAndSortRowsAndScanAndRangeAndJoinWithTimerAndCPU(
		threadID, user, host, databaseName, strings.TrimSpace(query), statementType, status, latency,
		ctx.statementRowsAffected.Load(), ctx.statementRowsSent.Load(), ctx.statementRowsExamined.Load(), ctx.statementSelectScan.Load(), ctx.statementSelectRange.Load(), ctx.statementSelectFullJoin.Load(), ctx.statementSelectFullRangeJoin.Load(), ctx.statementSelectRangeCheck.Load(), ctx.statementNoIndexUsed.Load(), ctx.statementNoGoodIndexUsed.Load(), ctx.statementSortRows.Load(), ctx.statementSortScan.Load(), ctx.statementSortRange.Load(), ctx.statementWarnings.Load(), ctx.statementCPUTime.Load(), ctx.statementCPUTimeCaptured.Load(), actorSetting.Enabled, actorSetting.History, instrumentTimed, stageInstrumented, stageTimed,
	)
}
