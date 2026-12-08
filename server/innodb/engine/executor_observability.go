package engine

import (
	"strings"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server"
	observabilitymetrics "github.com/zhukovaskychina/xmysql-server/server/observability/metrics"
)

// ObservabilityService owns the statement-observability lifecycle helpers used
// by the execution pipeline: active-statement tracking, error-code accounting,
// and the Performance Schema consumer/instrument gates. It borrows the
// executor for state and for the Performance Schema helpers that remain on
// XMySQLExecutor.
type ObservabilityService struct {
	executor *XMySQLExecutor
}

// NewObservabilityService builds a service that reads and writes observability
// state on the supplied executor.
func NewObservabilityService(executor *XMySQLExecutor) *ObservabilityService {
	return &ObservabilityService{executor: executor}
}

func (s *ObservabilityService) beginActiveStatement(session server.MySQLServerSession, query, database string) func() {
	if s == nil || s.executor == nil || session == nil {
		return func() {}
	}
	executor := s.executor
	token := executor.activeStatementSequence.Add(1)
	statementType := metricStatementType(query)
	if command, ok := session.GetParamByName("performance_schema_statement_event_name").(string); ok && strings.TrimSpace(command) != "" {
		statementType = command
	}
	actorSetting := s.performanceSchemaStatementSettingForSession(session)
	instrumentEnabled, instrumentTimed := s.performanceSchemaInstrumentSetting(performanceSchemaStatementEventName(statementType))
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
	executor.activeStatementMu.Lock()
	if executor.activeStatements == nil {
		executor.activeStatements = make(map[server.MySQLServerSession]activeStatement)
	}
	executor.activeStatements[session] = event
	executor.activeStatementMu.Unlock()
	return func() {
		executor.activeStatementMu.Lock()
		if current, ok := executor.activeStatements[session]; ok && current.token == token {
			delete(executor.activeStatements, session)
		}
		executor.activeStatementMu.Unlock()
	}
}

func (s *ObservabilityService) recordQueryErrorCode(database, code string) {
	if s == nil || s.executor == nil || s.executor.metricsRecorder == nil || !s.executor.performanceSchemaErrorInstrumentEnabled() {
		return
	}
	if code == "" {
		code = string(ExecutionErrorCodeUnknown)
	}
	s.executor.metricsRecorder.RecordQueryError(database, "execution", code)
}

func (s *ObservabilityService) performanceSchemaConsumerEnabled(name string) bool {
	s.executor.performanceSchemaMu.RLock()
	setting, ok := s.executor.performanceSchemaConsumers[strings.ToLower(name)]
	s.executor.performanceSchemaMu.RUnlock()
	return !ok || setting.Enabled
}

// performanceSchemaStatementSettingForSession applies the two global
// Performance Schema consumer gates after the actor snapshot. The global gate
// suppresses all instrumented threads; the thread gate suppresses foreground
// and background thread instrumentation. Actor HISTORY remains independent so
// callers can still distinguish collection from historical retention.
func (s *ObservabilityService) performanceSchemaStatementSettingForSession(session server.MySQLServerSession) performanceSchemaActorSetting {
	setting := s.executor.performanceSchemaActorSettingForSession(session)
	threadSetting := s.executor.performanceSchemaThreadSettingForSession(session)
	setting.Enabled = setting.Enabled && threadSetting.Enabled
	setting.History = setting.History && threadSetting.History
	if !s.executor.performanceSchemaInstrumentationConsumersEnabled() {
		setting.Enabled = false
	}
	return setting
}

func (s *ObservabilityService) performanceSchemaMemoryInstrumentEnabled() bool {
	if s == nil || s.executor == nil {
		return true
	}
	if !s.executor.performanceSchemaInstrumentationConsumersEnabled() {
		return false
	}
	enabled, _ := s.performanceSchemaInstrumentSetting("memory/sql/THD::main_mem_root")
	return enabled
}

func (s *ObservabilityService) performanceSchemaInstrumentSetting(name string) (bool, bool) {
	if !s.executor.performanceSchemaInstrumentClassLoaded(name) {
		return false, false
	}
	s.executor.performanceSchemaMu.RLock()
	setting, ok := s.executor.performanceSchemaInstruments[strings.ToLower(name)]
	if !ok {
		for configuredName, configuredSetting := range s.executor.performanceSchemaInstruments {
			if strings.EqualFold(configuredName, name) {
				setting, ok = configuredSetting, true
				break
			}
		}
	}
	s.executor.performanceSchemaMu.RUnlock()
	if !ok {
		return true, true
	}
	return setting.Enabled, setting.Timed
}
