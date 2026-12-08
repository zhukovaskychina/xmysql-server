package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	querypb "github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser/dependency/querypb"
	observabilitymetrics "github.com/zhukovaskychina/xmysql-server/server/observability/metrics"
)

type performanceSchemaSetupSetting struct {
	Enabled       bool
	Timed         bool
	TimedNullable bool
}

type performanceSchemaInstrumentMetadata struct {
	Properties    string
	Flags         interface{}
	Volatility    int64
	Documentation interface{}
}

type performanceSchemaObjectKey struct {
	ObjectType   string
	ObjectSchema string
	ObjectName   string
}

type performanceSchemaActorSetting struct {
	Enabled bool
	History bool
}

type performanceSchemaThreadSetting struct {
	Enabled       bool
	History       bool
	Properties    string
	Volatility    int64
	Documentation interface{}
}

type performanceSchemaActorKey struct {
	Host string
	User string
	Role string
}

func (e *XMySQLExecutor) performanceSchemaHistorySize(name string, fallback int) int {
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return fallback
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", name, manager.GlobalScope)
	if err != nil {
		return fallback
	}
	size := int64Param(raw)
	if size < 0 {
		return 0
	}
	return int(size)
}

// performanceSchemaSetupTableCapacity returns the configured maximum row
// count for a setup table. MySQL exposes -1 for autosizing while the default
// effective capacity of setup_actors/setup_objects is 100 rows.
func (e *XMySQLExecutor) performanceSchemaSetupTableCapacity(name string, fallback int) int {
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return fallback
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", name, manager.GlobalScope)
	if err != nil {
		return fallback
	}
	size := int64Param(raw)
	if size < 0 {
		return fallback
	}
	if size > 1048576 {
		return 1048576
	}
	return int(size)
}

func (e *XMySQLExecutor) performanceSchemaShowProcesslistEnabled() bool {
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return false
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_show_processlist", manager.GlobalScope)
	return err == nil && sessionBoolValue(raw)
}

func (e *XMySQLExecutor) performanceSchemaCapacity(name string) int {
	const autosizedCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", name, manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	size := int64Param(raw)
	if size < 0 {
		return autosizedCapacity
	}
	if size > autosizedCapacity {
		return autosizedCapacity
	}
	return int(size)
}

func (e *XMySQLExecutor) performanceSchemaConnectionSummaryCapacity(name string) int {
	return e.performanceSchemaCapacity(name)
}

func (e *XMySQLExecutor) performanceSchemaErrorCapacity() int {
	const defaultCapacity = 5377
	const maximumCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return defaultCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_error_size", manager.GlobalScope)
	if err != nil {
		return defaultCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return 0
	}
	if capacity > maximumCapacity {
		return maximumCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaMetadataLockCapacity() int {
	const autosizedCapacity = 10485760
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_metadata_locks", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > autosizedCapacity {
		return autosizedCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaPreparedStatementCapacity() int {
	const autosizedCapacity = 1048576
	const maximumCapacity = 4194304
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_prepared_statements_instances", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > maximumCapacity {
		return maximumCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaProgramCapacity() int {
	const autosizedCapacity = 1048576
	const maximumCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_program_instances", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > maximumCapacity {
		return maximumCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaThreadCapacity() int {
	const autosizedCapacity = 1048576
	const maximumCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_thread_instances", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > maximumCapacity {
		return maximumCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaFileCapacity() int {
	const autosizedCapacity = 1048576
	const maximumCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_file_instances", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > maximumCapacity {
		return maximumCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaFileHandleCapacity() int {
	const autosizedCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_file_handles", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > autosizedCapacity {
		return autosizedCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) refreshPerformanceSchemaFileHandleLost() {
	if e == nil || e.metricsRecorder == nil {
		return
	}
	capacity := int64(e.performanceSchemaFileHandleCapacity())
	summaries := e.metricsRecorder.FileSummary()
	sort.Slice(summaries, func(i, j int) bool {
		if summaries[i].FileName != summaries[j].FileName {
			return summaries[i].FileName < summaries[j].FileName
		}
		return summaries[i].EventName < summaries[j].EventName
	})
	lostKeys := make(map[string]struct{})
	remaining := capacity
	for _, summary := range summaries {
		if summary.OpenCount <= 0 {
			continue
		}
		if remaining >= summary.OpenCount {
			remaining -= summary.OpenCount
			continue
		}
		firstLost := remaining
		remaining = 0
		for ordinal := firstLost; ordinal < summary.OpenCount; ordinal++ {
			key := summary.FileName + "\x00" + summary.EventName + "\x00" + strconv.FormatInt(ordinal, 10)
			lostKeys[key] = struct{}{}
		}
	}
	e.performanceSchemaMu.Lock()
	if e.performanceSchemaFileHandleLostKeys == nil {
		e.performanceSchemaFileHandleLostKeys = make(map[string]struct{})
	}
	for key := range lostKeys {
		if _, exists := e.performanceSchemaFileHandleLostKeys[key]; !exists {
			e.performanceSchemaFileHandleLostKeys[key] = struct{}{}
			e.performanceSchemaFileHandlesLost.Add(1)
		}
	}
	for key := range e.performanceSchemaFileHandleLostKeys {
		if _, exists := lostKeys[key]; !exists {
			delete(e.performanceSchemaFileHandleLostKeys, key)
		}
	}
	e.performanceSchemaMu.Unlock()
}

func (e *XMySQLExecutor) performanceSchemaSocketCapacity() int {
	const autosizedCapacity = 1048576
	const maximumCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_socket_instances", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > maximumCapacity {
		return maximumCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaTableLockStatCapacity() int {
	const autosizedCapacity = 1048576
	const maximumCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_table_lock_stat", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > maximumCapacity {
		return maximumCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaIndexStatCapacity() int {
	const autosizedCapacity = 1048576
	const maximumCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_index_stat", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > maximumCapacity {
		return maximumCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaTableHandleCapacity() int {
	const autosizedCapacity = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_table_handles", manager.GlobalScope)
	if err != nil {
		return autosizedCapacity
	}
	capacity := int64Param(raw)
	if capacity < 0 {
		return autosizedCapacity
	}
	if capacity > autosizedCapacity {
		return autosizedCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaSessionConnectAttrsLimit() int {
	const autosizedLimit = 512
	const maximumLimit = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return autosizedLimit
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_session_connect_attrs_size", manager.GlobalScope)
	if err != nil {
		return autosizedLimit
	}
	limit := int64Param(raw)
	if limit < 0 {
		return autosizedLimit
	}
	if limit > maximumLimit {
		return maximumLimit
	}
	return int(limit)
}

func (e *XMySQLExecutor) performanceSchemaSQLTextLimit() int {
	const defaultLimit = 1024
	const maximumLimit = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return defaultLimit
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_sql_text_length", manager.GlobalScope)
	if err != nil {
		return defaultLimit
	}
	limit := int64Param(raw)
	if limit < 0 {
		return 0
	}
	if limit > maximumLimit {
		return maximumLimit
	}
	return int(limit)
}

func (e *XMySQLExecutor) performanceSchemaSQLText(value string) string {
	limit := e.performanceSchemaSQLTextLimit()
	if len([]byte(value)) <= limit {
		return value
	}
	return strings.ToValidUTF8(string([]byte(value)[:limit]), "")
}

func (e *XMySQLExecutor) performanceSchemaDigestText(sql string) string {
	value := performanceSchemaDigestText(sql)
	limit := e.performanceSchemaDigestLengthLimit()
	if len([]byte(value)) <= limit {
		return value
	}
	return strings.ToValidUTF8(string([]byte(value)[:limit]), "")
}

func (e *XMySQLExecutor) performanceSchemaDigestLengthLimit() int {
	const defaultLimit = 1024
	const maximumLimit = 1048576
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return defaultLimit
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_digest_length", manager.GlobalScope)
	if err != nil {
		return defaultLimit
	}
	limit := int64Param(raw)
	if limit < 0 {
		return 0
	}
	if limit > maximumLimit {
		return maximumLimit
	}
	return int(limit)
}

func (e *XMySQLExecutor) performanceSchemaDigestSampleAge() time.Duration {
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return 60 * time.Second
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_digest_sample_age", manager.GlobalScope)
	if err != nil {
		return 60 * time.Second
	}
	seconds := int64Param(raw)
	if seconds <= 0 {
		return 0
	}
	const maximumSeconds = 1048576
	if seconds > maximumSeconds {
		seconds = maximumSeconds
	}
	return time.Duration(seconds) * time.Second
}

func (e *XMySQLExecutor) syncPerformanceSchemaDigestSampleAge() {
	if e == nil || e.metricsRecorder == nil {
		return
	}
	e.metricsRecorder.SetDigestSampleAge(e.performanceSchemaDigestSampleAge())
}

func performanceSchemaConnectionSummaryVariable(table string) string {
	switch strings.ToLower(strings.TrimSpace(table)) {
	case "accounts", "status_by_account":
		return "performance_schema_accounts_size"
	case "hosts", "status_by_host":
		return "performance_schema_hosts_size"
	case "users", "status_by_user":
		return "performance_schema_users_size"
	default:
		return ""
	}
}

func (e *XMySQLExecutor) applyConfiguredPerformanceSchemaVariables() {
	if e == nil || e.conf == nil || e.conf.Raw == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return
	}
	section := e.conf.Raw.Section("performance_schema")
	if section == nil {
		return
	}
	for _, setting := range []struct {
		key  string
		name string
	}{
		{key: "accounts_size", name: "performance_schema_accounts_size"},
		{key: "digests_size", name: "performance_schema_digests_size"},
		{key: "error_size", name: "performance_schema_error_size"},
		{key: "max_digest_length", name: "performance_schema_max_digest_length"},
		{key: "max_cond_classes", name: "performance_schema_max_cond_classes"},
		{key: "max_cond_instances", name: "performance_schema_max_cond_instances"},
		{key: "max_digest_sample_age", name: "performance_schema_max_digest_sample_age"},
		{key: "max_file_classes", name: "performance_schema_max_file_classes"},
		{key: "max_file_handles", name: "performance_schema_max_file_handles"},
		{key: "max_memory_classes", name: "performance_schema_max_memory_classes"},
		{key: "max_meter_classes", name: "performance_schema_max_meter_classes"},
		{key: "max_metric_classes", name: "performance_schema_max_metric_classes"},
		{key: "max_mutex_classes", name: "performance_schema_max_mutex_classes"},
		{key: "max_mutex_instances", name: "performance_schema_max_mutex_instances"},
		{key: "max_rwlock_classes", name: "performance_schema_max_rwlock_classes"},
		{key: "max_rwlock_instances", name: "performance_schema_max_rwlock_instances"},
		{key: "max_socket_classes", name: "performance_schema_max_socket_classes"},
		{key: "max_stage_classes", name: "performance_schema_max_stage_classes"},
		{key: "max_statement_classes", name: "performance_schema_max_statement_classes"},
		{key: "max_statement_stack", name: "performance_schema_max_statement_stack"},
		{key: "max_table_instances", name: "performance_schema_max_table_instances"},
		{key: "max_thread_classes", name: "performance_schema_max_thread_classes"},
		{key: "max_file_instances", name: "performance_schema_max_file_instances"},
		{key: "hosts_size", name: "performance_schema_hosts_size"},
		{key: "max_index_stat", name: "performance_schema_max_index_stat"},
		{key: "max_metadata_locks", name: "performance_schema_max_metadata_locks"},
		{key: "max_prepared_statements_instances", name: "performance_schema_max_prepared_statements_instances"},
		{key: "max_program_instances", name: "performance_schema_max_program_instances"},
		{key: "max_table_handles", name: "performance_schema_max_table_handles"},
		{key: "max_thread_instances", name: "performance_schema_max_thread_instances"},
		{key: "max_socket_instances", name: "performance_schema_max_socket_instances"},
		{key: "max_table_lock_stat", name: "performance_schema_max_table_lock_stat"},
		{key: "session_connect_attrs_size", name: "performance_schema_session_connect_attrs_size"},
		{key: "users_size", name: "performance_schema_users_size"},
	} {
		if !section.HasKey(setting.key) {
			continue
		}
		value, err := section.Key(setting.key).Int64()
		if err != nil {
			logger.Warnf("invalid performance_schema.%s: %v", setting.key, err)
			continue
		}
		if minimum, maximum, bounded := performanceSchemaStartupVariableBounds(setting.name); bounded && (value < minimum || value > maximum) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_error_size" && (value < 0 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_digest_length" && (value < 0 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_file_instances" && (value < -1 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_metadata_locks" && (value < -1 || value > 10485760) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_index_stat" && (value < -1 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_prepared_statements_instances" && (value < -1 || value > 4194304) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_program_instances" && (value < -1 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_table_handles" && (value < -1 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_thread_instances" && (value < -1 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_socket_instances" && (value < -1 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_max_table_lock_stat" && (value < -1 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name == "performance_schema_session_connect_attrs_size" && (value < -1 || value > 1048576) {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if setting.name != "performance_schema_error_size" && setting.name != "performance_schema_max_digest_length" && setting.name != "performance_schema_max_file_instances" && setting.name != "performance_schema_max_index_stat" && setting.name != "performance_schema_max_metadata_locks" && setting.name != "performance_schema_max_table_handles" && setting.name != "performance_schema_max_socket_instances" && setting.name != "performance_schema_max_table_lock_stat" && setting.name != "performance_schema_max_thread_instances" && setting.name != "performance_schema_session_connect_attrs_size" && value < -1 {
			logger.Warnf("invalid performance_schema.%s value: %d", setting.key, value)
			continue
		}
		if err := e.storageManager.GetSystemVariablesManager().SetStartupVariable(setting.name, value); err != nil {
			logger.Warnf("failed to apply performance_schema.%s: %v", setting.key, err)
		}
	}
	if section.HasKey("max_sql_text_length") {
		value, err := section.Key("max_sql_text_length").Int64()
		if err != nil || value < 0 || value > 1048576 {
			logger.Warnf("invalid performance_schema.max_sql_text_length: %v", err)
		} else if err := e.storageManager.GetSystemVariablesManager().SetStartupVariable("performance_schema_max_sql_text_length", value); err != nil {
			logger.Warnf("failed to apply performance_schema.max_sql_text_length: %v", err)
		}
	}
}

func performanceSchemaStartupVariableBounds(name string) (int64, int64, bool) {
	switch name {
	case "performance_schema_max_cond_classes", "performance_schema_max_file_classes", "performance_schema_max_memory_classes", "performance_schema_max_mutex_classes", "performance_schema_max_rwlock_classes", "performance_schema_max_socket_classes", "performance_schema_max_stage_classes", "performance_schema_max_thread_classes":
		return 0, 1024, true
	case "performance_schema_max_cond_instances", "performance_schema_max_table_instances":
		return -1, 1048576, true
	case "performance_schema_max_digest_sample_age":
		return 0, 1048576, true
	case "performance_schema_max_file_handles":
		return 0, 1048576, true
	case "performance_schema_max_meter_classes":
		return 0, 64, true
	case "performance_schema_max_metric_classes":
		return 30, 11000, true
	case "performance_schema_max_mutex_instances", "performance_schema_max_rwlock_instances":
		return -1, 104857600, true
	case "performance_schema_max_statement_classes":
		return 0, 256, true
	case "performance_schema_max_statement_stack":
		return 1, 256, true
	default:
		return 0, 0, false
	}
}

// refreshPerformanceSchemaHistoryLimits applies the dynamic Performance
// Schema history-size variables to all in-process retention owners. MySQL
// trims existing rows when a size is reduced, so each owner performs that
// trim synchronously before the SET GLOBAL statement returns.
func (e *XMySQLExecutor) refreshPerformanceSchemaHistoryLimits() {
	if e == nil {
		return
	}
	statementShort := e.performanceSchemaHistorySize("performance_schema_events_statements_history_size", 10)
	statementLong := e.performanceSchemaHistorySize("performance_schema_events_statements_history_long_size", 10000)
	stageShort := e.performanceSchemaHistorySize("performance_schema_events_stages_history_size", 10)
	stageLong := e.performanceSchemaHistorySize("performance_schema_events_stages_history_long_size", 10000)
	transactionShort := e.performanceSchemaHistorySize("performance_schema_events_transactions_history_size", performanceSchemaTransactionHistoryLimit)
	transactionLong := e.performanceSchemaHistorySize("performance_schema_events_transactions_history_long_size", performanceSchemaTransactionHistoryLongLimit)
	waitShort := e.performanceSchemaHistorySize("performance_schema_events_waits_history_size", metadataLockWaitHistoryLimit)
	waitLong := e.performanceSchemaHistorySize("performance_schema_events_waits_history_long_size", metadataLockWaitHistoryLongLimit)
	if e.metricsRecorder != nil {
		e.metricsRecorder.SetStatementHistoryLimits(statementShort, statementLong)
		e.metricsRecorder.SetStageHistoryLimits(stageShort, stageLong)
	}
	if e.ddlCoordinator != nil {
		e.ddlCoordinator.SetPerformanceSchemaWaitHistoryLimits(waitShort, waitLong)
	}
	e.trimPerformanceSchemaMutexWaitHistory(waitShort, waitLong)
	e.performanceSchemaMu.Lock()
	e.performanceSchemaTransactionHistoryLimit = transactionShort
	e.performanceSchemaTransactionHistoryLongLimit = transactionLong
	if len(e.performanceSchemaTransactionHistoryLong) > transactionLong {
		if transactionLong == 0 {
			e.performanceSchemaTransactionHistoryLong = e.performanceSchemaTransactionHistoryLong[:0]
		} else {
			e.performanceSchemaTransactionHistoryLong = append([]performanceSchemaTransactionEvent(nil), e.performanceSchemaTransactionHistoryLong[len(e.performanceSchemaTransactionHistoryLong)-transactionLong:]...)
		}
	}
	e.performanceSchemaMu.Unlock()
	for _, session := range e.performanceSchemaSessions(nil) {
		if session == nil {
			continue
		}
		e.performanceSchemaMu.RLock()
		limit := e.performanceSchemaTransactionHistoryLimit
		e.performanceSchemaMu.RUnlock()
		e.trimPerformanceSchemaTransactionSessionHistory(session, limit)
	}
}

func (e *XMySQLExecutor) trimPerformanceSchemaTransactionSessionHistory(session server.MySQLServerSession, limit int) {
	if session == nil {
		return
	}
	events, _ := session.GetParamByName("performance_schema_transaction_history").([]performanceSchemaTransactionEvent)
	if limit <= 0 {
		session.SetParamByName("performance_schema_transaction_history", events[:0])
		return
	}
	if len(events) > limit {
		session.SetParamByName("performance_schema_transaction_history", append([]performanceSchemaTransactionEvent(nil), events[len(events)-limit:]...))
	}
}

func performanceSchemaTimerWait(latency time.Duration) int64 {
	timer := latency.Nanoseconds() * 1000
	if timer <= 0 {
		return 1
	}
	return timer
}

var performanceSchemaTimerOrigin = time.Now()

func performanceSchemaTimerTimestamp(at time.Time) int64 {
	if at.IsZero() {
		return 1
	}
	timer := at.Sub(performanceSchemaTimerOrigin).Nanoseconds() * 1000
	if timer <= 0 {
		return 1
	}
	return timer
}

func performanceSchemaWaitTimerValues(started time.Time, duration time.Duration, timed, current bool) (interface{}, interface{}, interface{}) {
	if !timed {
		return nil, nil, nil
	}
	wait := performanceSchemaTimerWait(duration)
	if current {
		end := performanceSchemaTimerTimestamp(time.Now())
		start := end - wait
		if start <= 0 {
			start = 1
		}
		return start, end, end - start
	}
	start := performanceSchemaTimerTimestamp(started)
	return start, start + wait, wait
}

// checkPerformanceSchemaTableSelectPrivilege applies MySQL's table-level
// SELECT boundary to direct Performance Schema reads. Internal projections
// often use a synthetic session that has no persisted account; those calls
// remain intentionally session-free. A real authenticated account is always
// persisted, so its table grant must be honored before the virtual handler
// returns rows.
func (e *XMySQLExecutor) checkPerformanceSchemaTableSelectPrivilege(session server.MySQLServerSession, table string) error {
	if e == nil || session == nil || strings.TrimSpace(table) == "" {
		return nil
	}
	// performance_schema.processlist has its own PROCESS-based visibility
	// rules in this executor and must not be treated as an ordinary table
	// projection by the generic SELECT gate.
	if strings.EqualFold(strings.TrimSpace(table), "processlist") {
		return nil
	}
	user, _ := session.GetParamByName("user").(string)
	user = strings.TrimSpace(user)
	if user == "" || strings.EqualFold(user, "root") {
		return nil
	}
	file, err := e.accountFileForSession(&ExecutionContext{Session: session})
	if err != nil {
		return err
	}
	if sessionAccount(file, session) == nil {
		return nil
	}
	return e.checkTablePrivilege(&ExecutionContext{Session: session}, "performance_schema", table, "SELECT")
}

// checkPerformanceSchemaTableSelectPrivileges applies the table-level SELECT
// boundary to every direct Performance Schema table reference in a query.
// The previous single-table check was sufficient for the common virtual-table
// path, but allowed a multi-table query to omit SELECT on a later P_S table.
func (e *XMySQLExecutor) checkPerformanceSchemaTableSelectPrivileges(session server.MySQLServerSession, query string) error {
	if e == nil || session == nil {
		return nil
	}

	seen := make(map[string]struct{})
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return nil
	}
	refs, err := sqlparser.CollectObjectReferences(parsed.AST, "")
	if err != nil {
		return nil
	}
	for _, ref := range refs {
		if !strings.EqualFold(ref.Schema, "performance_schema") || ref.Kind != sqlparser.ObjectKindTable {
			continue
		}
		table := strings.ToLower(ref.Name)
		if _, duplicate := seen[table]; duplicate {
			continue
		}
		seen[table] = struct{}{}
		if err := e.checkPerformanceSchemaTableSelectPrivilege(session, table); err != nil {
			return err
		}
	}
	if len(seen) == 0 {
		return nil
	}
	return nil
}

func (e *XMySQLExecutor) executePerformanceSchemaStatementsSelect(query string) *SelectResult {
	const table = "events_statements_summary_by_digest"
	columns := requestedInformationSchemaColumns(query, performanceSchemaTableColumns(table))
	if e == nil || e.metricsRecorder == nil || !e.performanceSchemaConsumerEnabled("statements_digest") {
		return newInformationSchemaSelectResult("performance_schema."+table, columns, nil)
	}
	type digestAggregate struct {
		schema, digest, digestText, sample                                                                                                                                                                                                           string
		count, sum, min, max, errors                                                                                                                                                                                                                 int64
		warnings, rowsAffected, rowsSent, rowsExamined, selectScan, selectRange, selectFullJoin, selectFullRangeJoin, selectRangeCheck, sortRows, sortScan, sortRange, noIndexUsed, noGoodIndexUsed, sumCPUTime, maxControlledMemory, maxTotalMemory int64
		firstSeen, lastSeen, sampleSeen                                                                                                                                                                                                              time.Time
		sampleTimer                                                                                                                                                                                                                                  int64
		latencies                                                                                                                                                                                                                                    []int64
	}
	aggregates := make(map[string]*digestAggregate)
	for _, event := range e.metricsRecorder.StatementDigestSummary() {
		digestText := e.performanceSchemaDigestText(event.SQL)
		key := event.Schema + "\x00" + digestText
		aggregate := aggregates[key]
		if aggregate == nil {
			digest := sha256.Sum256([]byte(digestText))
			aggregate = &digestAggregate{
				schema: event.Schema, digest: fmt.Sprintf("%x", digest[:]), digestText: digestText,
				min: -1, sample: event.SQL, sampleSeen: event.SampleSeen,
			}
			aggregates[key] = aggregate
		}
		if aggregate.count == 0 || (!event.FirstSeen.IsZero() && event.FirstSeen.Before(aggregate.firstSeen)) {
			aggregate.firstSeen = event.FirstSeen
		}
		if aggregate.count == 0 || (!event.SampleSeen.IsZero() && event.SampleSeen.Before(aggregate.sampleSeen)) {
			aggregate.sampleSeen = event.SampleSeen
			aggregate.sample = event.SQL
			aggregate.sampleTimer = event.SampleTimerWait
		}
		if aggregate.lastSeen.IsZero() || event.LastSeen.After(aggregate.lastSeen) {
			aggregate.lastSeen = event.LastSeen
		}
		aggregate.count += event.Count
		aggregate.sum += event.SumTimerWait
		if aggregate.min < 0 || event.MinTimerWait < aggregate.min {
			aggregate.min = event.MinTimerWait
		}
		if event.MaxTimerWait > aggregate.max {
			aggregate.max = event.MaxTimerWait
		}
		aggregate.latencies = append(aggregate.latencies, event.LatencySamples...)
		aggregate.errors += event.Errors
		aggregate.warnings += event.Warnings
		aggregate.rowsAffected += event.RowsAffected
		aggregate.rowsSent += event.RowsSent
		aggregate.rowsExamined += event.RowsExamined
		aggregate.selectScan += event.SelectScan
		aggregate.selectRange += event.SelectRange
		aggregate.selectFullJoin += event.SelectFullJoin
		aggregate.selectFullRangeJoin += event.SelectFullRangeJoin
		aggregate.selectRangeCheck += event.SelectRangeCheck
		aggregate.sortRows += event.SortRows
		aggregate.sortScan += event.SortScan
		aggregate.sortRange += event.SortRange
		aggregate.noIndexUsed += event.NoIndexUsed
		aggregate.noGoodIndexUsed += event.NoGoodIndexUsed
		aggregate.sumCPUTime += event.SumCPUTime
		if event.MaxControlledMemory > aggregate.maxControlledMemory {
			aggregate.maxControlledMemory = event.MaxControlledMemory
		}
		if event.MaxTotalMemory > aggregate.maxTotalMemory {
			aggregate.maxTotalMemory = event.MaxTotalMemory
		}
	}
	keys := make([]string, 0, len(aggregates))
	for key := range aggregates {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	digestCapacity := e.performanceSchemaCapacity("performance_schema_digests_size")
	if digestCapacity >= 0 && len(keys) > digestCapacity {
		e.recordPerformanceSchemaDigestLoss(keys[digestCapacity:])
		keys = keys[:digestCapacity]
	}
	rows := make([][]interface{}, 0, len(keys))
	for _, key := range keys {
		aggregate := aggregates[key]
		if !performanceSchemaTLSStatusQueryMatches(query, "schema_name", aggregate.schema) ||
			!performanceSchemaTLSStatusQueryMatches(query, "digest", aggregate.digest) ||
			!performanceSchemaTLSStatusQueryMatches(query, "digest_text", aggregate.digestText) {
			continue
		}
		average := int64(0)
		if aggregate.count > 0 {
			average = aggregate.sum / aggregate.count
		}
		values := map[string]interface{}{
			"SCHEMA_NAME": aggregate.schema, "DIGEST": aggregate.digest, "DIGEST_TEXT": aggregate.digestText,
			"COUNT_STAR": aggregate.count, "SUM_TIMER_WAIT": aggregate.sum, "MIN_TIMER_WAIT": aggregate.min,
			"AVG_TIMER_WAIT": average, "MAX_TIMER_WAIT": aggregate.max, "SUM_LOCK_TIME": int64(0),
			"SUM_ERRORS": aggregate.errors, "SUM_WARNINGS": aggregate.warnings, "SUM_ROWS_AFFECTED": aggregate.rowsAffected,
			"SUM_ROWS_SENT": aggregate.rowsSent, "SUM_ROWS_EXAMINED": aggregate.rowsExamined, "SUM_CREATED_TMP_DISK_TABLES": int64(0),
			"SUM_CREATED_TMP_TABLES": int64(0), "SUM_SELECT_FULL_JOIN": aggregate.selectFullJoin, "SUM_SELECT_FULL_RANGE_JOIN": aggregate.selectFullRangeJoin,
			"SUM_SELECT_RANGE": aggregate.selectRange, "SUM_SELECT_RANGE_CHECK": aggregate.selectRangeCheck, "SUM_SELECT_SCAN": aggregate.selectScan,
			"SUM_SORT_MERGE_PASSES": int64(0), "SUM_SORT_RANGE": aggregate.sortRange, "SUM_SORT_ROWS": aggregate.sortRows,
			"SUM_SORT_SCAN": aggregate.sortScan, "SUM_NO_INDEX_USED": aggregate.noIndexUsed, "SUM_NO_GOOD_INDEX_USED": aggregate.noGoodIndexUsed,
			"SUM_CPU_TIME": aggregate.sumCPUTime, "MAX_CONTROLLED_MEMORY": aggregate.maxControlledMemory, "MAX_TOTAL_MEMORY": aggregate.maxTotalMemory,
			"COUNT_SECONDARY": int64(0), "FIRST_SEEN": aggregate.firstSeen, "LAST_SEEN": aggregate.lastSeen,
			"QUANTILE_95":       performanceSchemaObservedQuantile(aggregate.latencies, 95, 100),
			"QUANTILE_99":       performanceSchemaObservedQuantile(aggregate.latencies, 99, 100),
			"QUANTILE_999":      performanceSchemaObservedQuantile(aggregate.latencies, 999, 1000),
			"QUERY_SAMPLE_TEXT": e.performanceSchemaSQLText(aggregate.sample), "QUERY_SAMPLE_SEEN": aggregate.sampleSeen,
			"QUERY_SAMPLE_TIMER_WAIT": aggregate.sampleTimer,
		}
		if performanceSchemaLockValuesMatch(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	return newInformationSchemaSelectResult("performance_schema."+table, columns, rows)
}

func (e *XMySQLExecutor) recordPerformanceSchemaDigestLoss(keys []string) {
	if e == nil || len(keys) == 0 {
		return
	}
	e.performanceSchemaMu.Lock()
	defer e.performanceSchemaMu.Unlock()
	if e.performanceSchemaDigestLostKeys == nil {
		e.performanceSchemaDigestLostKeys = make(map[string]struct{})
	}
	for _, key := range keys {
		if _, exists := e.performanceSchemaDigestLostKeys[key]; exists {
			continue
		}
		e.performanceSchemaDigestLostKeys[key] = struct{}{}
		e.performanceSchemaDigestLost.Add(1)
	}
}

// performanceSchemaObservedQuantile returns a nearest-rank quantile from the
// bounded statement observations.  The copy keeps the aggregate's insertion
// order stable for deterministic sample selection and preserves the recorder
// history as the source of truth.
func performanceSchemaObservedQuantile(values []int64, numerator, denominator int64) int64 {
	if len(values) == 0 || numerator <= 0 || denominator <= 0 {
		return 0
	}
	sortedValues := append([]int64(nil), values...)
	sort.Slice(sortedValues, func(i, j int) bool { return sortedValues[i] < sortedValues[j] })
	rank := (int64(len(sortedValues))*numerator + denominator - 1) / denominator
	if rank < 1 {
		rank = 1
	}
	if rank > int64(len(sortedValues)) {
		rank = int64(len(sortedValues))
	}
	return sortedValues[rank-1]
}

// performanceSchemaDigestText uses the SQL parser's value normalizer so
// literals share one digest while identifiers and statement structure remain
// visible. MySQL's digest algorithm has more server-specific token rules; a
// parse failure therefore falls back to a stable whitespace-normalized text
// instead of dropping the runtime observation.
func performanceSchemaDigestText(sql string) string {
	raw := strings.TrimSpace(sql)
	if raw == "" {
		return ""
	}
	stmt, err := sqlparser.Parse(raw)
	if err != nil {
		return performanceSchemaLexicalDigestText(raw)
	}
	bindVars := make(map[string]*querypb.BindVariable)
	sqlparser.Normalize(stmt, bindVars, "digest")
	text := sqlparser.String(stmt)
	text = replaceDigestPlaceholders(text)
	if strings.Contains(text, ":digest") || strings.Contains(text, "::digest") || text == strings.Join(strings.Fields(raw), " ") {
		return performanceSchemaLexicalDigestText(raw)
	}
	return strings.Join(strings.Fields(text), " ")
}

func performanceSchemaLexicalDigestText(raw string) string {
	var builder strings.Builder
	spacePending := false
	flushSpace := func() {
		if spacePending && builder.Len() > 0 {
			builder.WriteByte(' ')
		}
		spacePending = false
	}
	for index := 0; index < len(raw); {
		ch := raw[index]
		if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' {
			spacePending = true
			index++
			continue
		}
		if ch == '#' || (ch == '-' && index+2 < len(raw) && raw[index+1] == '-' && (raw[index+2] == ' ' || raw[index+2] == '\t')) {
			for index < len(raw) && raw[index] != '\n' {
				index++
			}
			spacePending = true
			continue
		}
		if ch == '/' && index+1 < len(raw) && raw[index+1] == '*' {
			index += 2
			for index+1 < len(raw) && !(raw[index] == '*' && raw[index+1] == '/') {
				index++
			}
			if index+1 < len(raw) {
				index += 2
			}
			spacePending = true
			continue
		}
		if ch == '\'' || ch == '"' {
			flushSpace()
			quote := ch
			index++
			for index < len(raw) {
				if raw[index] == '\\' && index+1 < len(raw) {
					index += 2
					continue
				}
				if raw[index] == quote {
					if index+1 < len(raw) && raw[index+1] == quote {
						index += 2
						continue
					}
					index++
					break
				}
				index++
			}
			builder.WriteByte('?')
			continue
		}
		if ch >= '0' && ch <= '9' && (index == 0 || !isPerformanceSchemaDigestIdentifierChar(raw[index-1])) {
			flushSpace()
			index++
			for index < len(raw) {
				next := raw[index]
				if (next >= '0' && next <= '9') || next == '.' || next == 'x' || next == 'X' || (next >= 'a' && next <= 'f') || (next >= 'A' && next <= 'F') || next == '+' || next == '-' {
					index++
					continue
				}
				break
			}
			builder.WriteByte('?')
			continue
		}
		flushSpace()
		builder.WriteByte(ch)
		index++
	}
	return strings.TrimSpace(builder.String())
}

func isPerformanceSchemaDigestIdentifierChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '$' || ch == '.'
}

func (e *XMySQLExecutor) executePerformanceSchemaStatementHistorySelect(name string, currentOnly bool, queries ...string) *SelectResult {
	query := ""
	if len(queries) > 0 {
		query = queries[0]
	}
	return e.executePerformanceSchemaStatementHistorySelectWithSession(name, currentOnly, nil, query)
}

func (e *XMySQLExecutor) executePerformanceSchemaStatementHistorySelectWithSession(name string, currentOnly bool, session server.MySQLServerSession, query string) *SelectResult {
	defaults := performanceSchemaStatementEventColumns
	columns := requestedInformationSchemaColumns(query, defaults)
	if e == nil || e.metricsRecorder == nil {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	if !e.performanceSchemaConsumerEnabled(name[strings.LastIndex(name, ".")+1:]) {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	events := e.metricsRecorder.StatementHistory()
	if !currentOnly {
		// MySQL's per-thread history table contains the recent history for
		// every instrumented thread. The per-thread boundary is the retention
		// unit, not the identity of the session issuing SELECT; callers can use
		// THREAD_ID in WHERE to narrow the result.
		events = performanceSchemaHistoricalStatementEvents(events)
	}
	if currentOnly {
		events = e.activeStatementEvents()
		// Internal executor tests and server-side statements without a client
		// session have thread ID 0. Preserve one such event for compatibility;
		// completed client statements must never be reported as current.
		if len(events) == 0 && len(e.metricsRecorder.StatementHistory()) > 0 {
			history := e.metricsRecorder.StatementHistory()
			if history[len(history)-1].ThreadID == 0 {
				events = history[len(history)-1:]
			}
		}
	}
	rows := make([][]interface{}, 0, len(events))
	startID := int64(1)
	for index, event := range events {
		// Statement history is an event-time snapshot.  The event's instrumented
		// bit determines whether it belongs in history; current setup settings
		// must not backfill or hide already captured events.
		if !event.Instrumented {
			continue
		}
		// TIMED belongs to the event that was captured. Reading the current
		// setup_instruments value here would retroactively rewrite history when
		// an instrument is disabled or re-enabled after the statement ran.
		instrumentTimed := event.Timed
		sqlText := e.performanceSchemaSQLText(event.SQL)
		eventID := startID + int64(index)
		eventName := performanceSchemaStatementEventName(event.StatementType)
		errno := int64(0)
		var state interface{}
		if event.Status == "error" {
			errno = 1105
			state = "HY000"
		}
		if !performanceSchemaSummaryFilterMatches(query, "event_id", fmt.Sprint(eventID)) ||
			!performanceSchemaSummaryFilterMatches(query, "thread_id", fmt.Sprint(event.ThreadID)) ||
			!performanceSchemaSummaryFilterMatches(query, "event_name", eventName) ||
			!performanceSchemaSummaryFilterMatches(query, "sql_text", sqlText) ||
			!performanceSchemaSummaryFilterMatches(query, "current_schema", event.Schema) ||
			!performanceSchemaSummaryFilterMatches(query, "sql_command", strings.ToUpper(event.StatementType)) ||
			!performanceSchemaSummaryFilterMatches(query, "mysql_errno", fmt.Sprint(errno)) ||
			!performanceSchemaSummaryFilterMatches(query, "returned_sqlstate", fmt.Sprint(state)) {
			continue
		}
		timerWait := performanceSchemaTimerWait(event.Latency)
		if !instrumentTimed {
			timerWait = 0
		}
		isCurrentEvent := currentOnly || strings.EqualFold(event.Status, "running")
		var timerStart interface{} = int64(0)
		var timerEnd interface{} = int64(0)
		var timerWaitValue interface{} = timerWait
		if instrumentTimed {
			if isCurrentEvent {
				timerStart = performanceSchemaTimerTimestamp(event.Time)
				timerEnd = nil
				timerWaitValue = nil
			} else {
				// StatementEvent.Time is captured when the completed event is
				// recorded. Reconstruct the execution start from the measured
				// latency so the three timer columns share one monotonic scale.
				timerEndValue := performanceSchemaTimerTimestamp(event.Time)
				timerStartValue := timerEndValue - timerWait
				if timerStartValue <= 0 {
					timerStartValue = 1
				}
				timerStart = timerStartValue
				timerEnd = timerEndValue
			}
		} else if isCurrentEvent {
			timerStart = performanceSchemaTimerTimestamp(event.Time)
			timerEnd = nil
			timerWaitValue = nil
		}
		endEventID := interface{}(eventID)
		if isCurrentEvent {
			endEventID = nil
		}
		digestText := e.performanceSchemaDigestText(event.SQL)
		digest := sha256.Sum256([]byte(digestText))
		errors := int64(0)
		if event.Status == "error" {
			errors = 1
		}
		rows = append(rows, projectInformationSchemaRow(columns, map[string]interface{}{
			"THREAD_ID": event.ThreadID, "EVENT_ID": eventID, "END_EVENT_ID": endEventID,
			"EVENT_NAME": eventName, "SOURCE": nil, "TIMER_START": timerStart, "TIMER_END": timerEnd,
			"TIMER_WAIT": timerWaitValue, "LOCK_TIME": nil, "SQL_TEXT": sqlText,
			"DIGEST": fmt.Sprintf("%x", digest[:]), "DIGEST_TEXT": digestText,
			"CURRENT_SCHEMA": event.Schema, "OBJECT_TYPE": nil, "OBJECT_SCHEMA": nil, "OBJECT_NAME": nil,
			"OBJECT_INSTANCE_BEGIN": nil, "MYSQL_ERRNO": errno, "RETURNED_SQLSTATE": state,
			"MESSAGE_TEXT": nil, "ERRORS": errors, "WARNINGS": event.Warnings, "ROWS_AFFECTED": event.RowsAffected,
			"ROWS_SENT": event.RowsSent, "ROWS_EXAMINED": event.RowsExamined, "CREATED_TMP_DISK_TABLES": nil,
			"CREATED_TMP_TABLES": nil, "SELECT_FULL_JOIN": event.SelectFullJoin, "SELECT_FULL_RANGE_JOIN": event.SelectFullRangeJoin,
			"SELECT_RANGE": event.SelectRange, "SELECT_RANGE_CHECK": event.SelectRangeCheck, "SELECT_SCAN": event.SelectScan, "SORT_MERGE_PASSES": nil,
			"SORT_RANGE": event.SortRange, "SORT_ROWS": event.SortRows, "SORT_SCAN": event.SortScan, "NO_INDEX_USED": event.NoIndexUsed,
			"NO_GOOD_INDEX_USED": event.NoGoodIndexUsed, "NESTING_EVENT_ID": nil, "NESTING_EVENT_TYPE": nil,
			"NESTING_EVENT_LEVEL": int64(0), "STATEMENT_ID": eventID, "CPU_TIME": performanceSchemaCPUTimeValue(event),
			"MAX_CONTROLLED_MEMORY": event.MaxControlledMemory, "MAX_TOTAL_MEMORY": event.MaxTotalMemory, "EXECUTION_ENGINE": "PRIMARY",
			// SQL_COMMAND is retained as a compatibility alias for existing xmysql
			// clients even though it is not part of the upstream event-table shape.
			"SQL_COMMAND": strings.ToUpper(event.StatementType),
		}))
	}
	return newInformationSchemaSelectResult(name, columns, rows)
}

func performanceSchemaHistoricalStatementEvents(events []observabilitymetrics.StatementEvent) []observabilitymetrics.StatementEvent {
	filtered := make([]observabilitymetrics.StatementEvent, 0, len(events))
	for _, event := range events {
		if event.History {
			filtered = append(filtered, event)
		}
	}
	return filtered
}

func performanceSchemaCPUTimeValue(event observabilitymetrics.StatementEvent) interface{} {
	if !event.CPUTimeCaptured {
		return nil
	}
	return event.CPUTime
}

func (e *XMySQLExecutor) executePerformanceSchemaStageHistorySelect(name string, currentOnly bool, queries ...string) *SelectResult {
	query := ""
	if len(queries) > 0 {
		query = queries[0]
	}
	return e.executePerformanceSchemaStageHistorySelectWithSession(name, currentOnly, nil, query)
}

func (e *XMySQLExecutor) executePerformanceSchemaStageHistorySelectWithSession(name string, currentOnly bool, session server.MySQLServerSession, query string) *SelectResult {
	defaults := []string{
		"THREAD_ID", "EVENT_ID", "END_EVENT_ID", "EVENT_NAME", "SOURCE", "TIMER_START",
		"TIMER_END", "TIMER_WAIT", "WORK_COMPLETED", "WORK_ESTIMATED", "NESTING_EVENT_ID",
		"NESTING_EVENT_TYPE",
	}
	columns := requestedInformationSchemaColumns(query, defaults)
	if e == nil || e.metricsRecorder == nil {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	consumer := "events_stages_history_long"
	if strings.Contains(name, "current") {
		consumer = "events_stages_current"
	} else if strings.HasSuffix(name, "events_stages_history") {
		consumer = "events_stages_history"
	}
	if !e.performanceSchemaConsumerEnabled(consumer) {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	events := e.metricsRecorder.StageHistory()
	if !currentOnly {
		// The per-thread stage history table contains the retained history for
		// every instrumented thread. The querying session is not the retention
		// scope; callers can filter by THREAD_ID.
		events = performanceSchemaHistoricalStatementEvents(events)
	}
	if currentOnly {
		events = e.activeStatementEvents()
		if len(events) == 0 && len(e.metricsRecorder.StageHistory()) > 0 {
			history := e.metricsRecorder.StageHistory()
			if history[len(history)-1].ThreadID == 0 {
				events = history[len(history)-1:]
			}
		}
	}
	rows := make([][]interface{}, 0, len(events))
	for index, event := range events {
		// Stage history is an event-time snapshot.  The current setup instrument
		// settings must not rewrite or hide events that were already captured.
		instrumentTimed := event.StageTimed
		threadID := event.ThreadID
		eventID := int64(index + 1)
		isCurrentEvent := currentOnly || strings.EqualFold(event.Status, "running")
		timerWait := performanceSchemaTimerWait(event.Latency)
		if !instrumentTimed || isCurrentEvent {
			timerWait = 0
		}
		if !performanceSchemaSummaryFilterMatches(query, "thread_id", fmt.Sprint(threadID)) ||
			!performanceSchemaSummaryFilterMatches(query, "event_id", fmt.Sprint(eventID)) ||
			!performanceSchemaSummaryFilterMatches(query, "end_event_id", func() string {
				if isCurrentEvent {
					return ""
				}
				return fmt.Sprint(eventID)
			}()) ||
			!performanceSchemaSummaryFilterMatches(query, "event_name", "stage/sql/execute") ||
			!performanceSchemaSummaryFilterMatches(query, "timer_wait", func() string {
				if isCurrentEvent {
					return ""
				}
				return fmt.Sprint(timerWait)
			}()) {
			continue
		}
		var timerStart interface{} = int64(0)
		var timerEnd interface{} = int64(0)
		var timerWaitValue interface{} = timerWait
		var endEventID interface{} = eventID
		if instrumentTimed {
			if isCurrentEvent {
				timerStart = performanceSchemaTimerTimestamp(event.Time)
				timerEnd = nil
				timerWaitValue = nil
				endEventID = nil
			} else {
				timerEndValue := performanceSchemaTimerTimestamp(event.Time)
				timerStartValue := timerEndValue - timerWait
				if timerStartValue <= 0 {
					timerStartValue = 1
				}
				timerStart = timerStartValue
				timerEnd = timerEndValue
			}
		} else if isCurrentEvent {
			timerStart = performanceSchemaTimerTimestamp(event.Time)
			timerEnd = nil
			timerWaitValue = nil
			endEventID = nil
		}
		rows = append(rows, projectInformationSchemaRow(columns, map[string]interface{}{
			"THREAD_ID": threadID, "EVENT_ID": eventID, "END_EVENT_ID": endEventID,
			"EVENT_NAME": "stage/sql/execute", "SOURCE": nil, "TIMER_START": timerStart,
			"TIMER_END": timerEnd, "TIMER_WAIT": timerWaitValue, "WORK_COMPLETED": nil,
			"WORK_ESTIMATED": nil, "NESTING_EVENT_ID": eventID, "NESTING_EVENT_TYPE": "STATEMENT",
		}))
	}
	return newInformationSchemaSelectResult(name, columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaStageSummarySelect(query string, byThread bool) *SelectResult {
	defaults := []string{"EVENT_NAME", "COUNT_STAR", "SUM_TIMER_WAIT", "MIN_TIMER_WAIT", "AVG_TIMER_WAIT", "MAX_TIMER_WAIT"}
	name := "performance_schema.events_stages_summary_global_by_event_name"
	if byThread {
		defaults = append([]string{"THREAD_ID"}, defaults...)
		name = "performance_schema.events_stages_summary_by_thread_by_event_name"
	}
	columns := requestedInformationSchemaColumns(query, defaults)
	if e == nil || e.metricsRecorder == nil {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	if !performanceSchemaSummaryFilterMatches(query, "event_name", "stage/sql/execute") {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	instrumentEnabled, instrumentTimed := e.performanceSchemaInstrumentSetting("stage/sql/execute")
	if !instrumentEnabled {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	byKey := make(map[string]*performanceSchemaWaitSummary)
	stageDimension := "global"
	if byThread {
		stageDimension = "thread"
	}
	for _, event := range e.metricsRecorder.StatementStageSummaryForDimension(stageDimension) {
		if byThread && !performanceSchemaSummaryFilterMatches(query, "thread_id", fmt.Sprint(event.ThreadID)) {
			continue
		}
		count := event.Count
		timerSum, timerMin, timerMax := int64(0), int64(0), int64(0)
		if instrumentTimed {
			timerSum, timerMin, timerMax = event.SumTimerWait, event.MinTimerWait, event.MaxTimerWait
		}
		key := "stage/sql/execute"
		if byThread {
			key = fmt.Sprintf("%d\x00%s", event.ThreadID, key)
		}
		summary := byKey[key]
		if summary == nil {
			summary = &performanceSchemaWaitSummary{threadID: event.ThreadID, event: "stage/sql/execute", min: timerMin, max: timerMax}
			byKey[key] = summary
		}
		summary.count += count
		summary.sum += timerSum
		if timerMin < summary.min {
			summary.min = timerMin
		}
		if timerMax > summary.max {
			summary.max = timerMax
		}
	}
	values := make([]performanceSchemaWaitSummary, 0, len(byKey))
	for _, summary := range byKey {
		values = append(values, *summary)
	}
	sort.Slice(values, func(i, j int) bool {
		if byThread && values[i].threadID != values[j].threadID {
			return values[i].threadID < values[j].threadID
		}
		return values[i].event < values[j].event
	})
	rows := make([][]interface{}, 0, len(values))
	for _, summary := range values {
		avg := int64(0)
		if summary.count > 0 {
			avg = summary.sum / summary.count
		}
		row := map[string]interface{}{
			"THREAD_ID": summary.threadID, "EVENT_NAME": summary.event, "COUNT_STAR": summary.count,
			"SUM_TIMER_WAIT": summary.sum, "MIN_TIMER_WAIT": summary.min, "AVG_TIMER_WAIT": avg,
			"MAX_TIMER_WAIT": summary.max,
		}
		if !performanceSchemaLockValuesMatch(query, row) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, row))
	}
	return newInformationSchemaSelectResult(name, columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaTransactionsSelect(query string, session server.MySQLServerSession, name string) *SelectResult {
	defaultColumns := performanceSchemaTransactionEventColumns
	consumer := "events_transactions_current"
	if strings.Contains(name, "history_long") {
		consumer = "events_transactions_history_long"
	} else if strings.Contains(name, "history") {
		consumer = "events_transactions_history"
	}
	columns := requestedInformationSchemaColumns(query, defaultColumns)
	transactionInstrumented := false
	transactionTimed := false
	if e != nil {
		transactionInstrumented, transactionTimed = e.performanceSchemaInstrumentSetting("transaction")
	}
	if e == nil || !e.performanceSchemaInstrumentationConsumersEnabled() || !e.performanceSchemaConsumerEnabled(consumer) || (session == nil && consumer != "events_transactions_history_long") {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	if !transactionInstrumented && consumer == "events_transactions_current" {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	if consumer != "events_transactions_current" {
		var histories [][]performanceSchemaTransactionEvent
		if consumer == "events_transactions_history_long" {
			e.performanceSchemaMu.RLock()
			histories = append(histories, append([]performanceSchemaTransactionEvent(nil), e.performanceSchemaTransactionHistoryLong...))
			e.performanceSchemaMu.RUnlock()
		} else {
			// The per-thread history table contains one retained history for
			// every live thread. Gather each session's bounded history rather
			// than using the session that issued SELECT as the scope.
			for _, liveSession := range e.performanceSchemaLiveSessions(session) {
				if liveSession == nil {
					continue
				}
				events, _ := liveSession.GetParamByName("performance_schema_transaction_history").([]performanceSchemaTransactionEvent)
				e.performanceSchemaMu.RLock()
				generation := e.performanceSchemaTransactionHistoryGeneration
				e.performanceSchemaMu.RUnlock()
				if uint64(int64Param(liveSession.GetParamByName("performance_schema_transaction_history_generation"))) != generation {
					continue
				}
				histories = append(histories, append([]performanceSchemaTransactionEvent(nil), events...))
			}
		}
		rows := make([][]interface{}, 0)
		for _, events := range histories {
			for _, event := range events {
				values := performanceSchemaTransactionRowValues(defaultColumns, event.Row)
				if !performanceSchemaTransactionRowMatches(query, values) {
					continue
				}
				rows = append(rows, projectInformationSchemaRow(columns, values))
			}
		}
		return newInformationSchemaSelectResult(name, columns, rows)
	}
	if !sessionBoolParam(session, "in_transaction") {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	threadID := int64(0)
	if raw := session.GetParamByName("connection_id"); raw != nil {
		threadID = int64Param(raw)
	}
	isolation := transactionIsolationForMetadata(session)
	autocommit := "YES"
	if raw := session.GetParamByName("autocommit"); raw != nil && !sessionBoolValue(raw) {
		autocommit = "NO"
	}
	accessMode := transactionAccessModeForMetadata(session)
	transactionID := interface{}(nil)
	if value := int64Param(session.GetParamByName("transaction_id")); value > 0 {
		transactionID = value
	}
	xidFormat, xidGtrid, xidBqual := performanceSchemaXAIdentity(session)
	startedAt := int64Param(session.GetParamByName("performance_schema_transaction_started_at"))
	var timerStart interface{}
	if transactionTimed && startedAt > 0 {
		timerStart = performanceSchemaTimerTimestamp(time.Unix(0, startedAt))
	}
	row := []interface{}{
		threadID, int64(1), nil, "transaction", "ACTIVE", transactionID, nil,
		xidFormat, xidGtrid, xidBqual, sessionXAState(session), nil, timerStart, nil, nil, accessMode, isolation,
		autocommit, int64Param(session.GetParamByName("performance_schema_savepoint_count")),
		int64Param(session.GetParamByName("performance_schema_rollback_to_savepoint_count")),
		int64Param(session.GetParamByName("performance_schema_release_savepoint_count")), nil, nil, nil,
	}
	values := performanceSchemaTransactionRowValues(defaultColumns, row)
	if !performanceSchemaTransactionRowMatches(query, values) {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	return newInformationSchemaSelectResult(name, columns, [][]interface{}{projectInformationSchemaRow(columns, values)})
}

func performanceSchemaTransactionRowMatches(query string, values map[string]interface{}) bool {
	for _, column := range []string{"thread_id", "event_id", "end_event_id", "event_name", "state", "trx_id", "gtid", "access_mode", "isolation_level", "autocommit"} {
		key := strings.ToUpper(column)
		value := ""
		if raw, ok := values[key]; ok && raw != nil {
			value = fmt.Sprint(raw)
		}
		if !performanceSchemaSummaryFilterMatches(query, column, value) {
			return false
		}
	}
	return true
}

func performanceSchemaTransactionRowValues(columns []string, row []interface{}) map[string]interface{} {
	values := informationSchemaRowValues(columns, row)
	// XID_FORMAT was exposed by an earlier xmysql schema. Keep it as an
	// explicit-query alias while the native column remains XID_FORMAT_ID.
	if value, ok := values["XID_FORMAT_ID"]; ok {
		values["XID_FORMAT"] = value
	}
	return values
}

// performanceSchemaXAIdentity decodes the canonical session XID key used by
// the XA state machine.  The key is an internal representation, but its
// components are the same authoritative values that MySQL exposes through
// XID_FORMAT_ID/XID_GTRID/XID_BQUAL. Invalid or absent keys remain NULL.
func performanceSchemaXAIdentity(session server.MySQLServerSession) (interface{}, interface{}, interface{}) {
	if session == nil {
		return nil, nil, nil
	}
	key := strings.TrimSpace(fmt.Sprint(session.GetParamByName("xa_xid")))
	parts := strings.Split(key, ":")
	if len(parts) != 3 {
		return nil, nil, nil
	}
	formatID, err := strconv.ParseUint(parts[0], 10, 32)
	if err != nil {
		return nil, nil, nil
	}
	gtrid, err := hex.DecodeString(parts[1])
	if err != nil {
		return nil, nil, nil
	}
	bqual, err := hex.DecodeString(parts[2])
	if err != nil {
		return nil, nil, nil
	}
	return int64(formatID), gtrid, bqual
}

const performanceSchemaProgramHistoryLongLimit = 1024

func (e *XMySQLExecutor) recordPerformanceSchemaProgramExecution(objectType, schema, name string, timerWait, statementCount, statementsWaitSum, statementsWaitMin, statementsWaitMax, errors, warnings, rowsAffected, rowsSent, rowsExamined int64) {
	e.recordPerformanceSchemaProgramExecutionWithCPU(objectType, schema, name, timerWait, statementCount, statementsWaitSum, statementsWaitMin, statementsWaitMax, errors, warnings, rowsAffected, rowsSent, rowsExamined, 0, false)
}

func (e *XMySQLExecutor) recordPerformanceSchemaProgramExecutionWithCPU(objectType, schema, name string, timerWait, statementCount, statementsWaitSum, statementsWaitMin, statementsWaitMax, errors, warnings, rowsAffected, rowsSent, rowsExamined, cpuTime int64, cpuTimeCaptured bool) {
	if e == nil || strings.TrimSpace(name) == "" {
		return
	}
	if !e.performanceSchemaInstrumentationConsumersEnabled() {
		return
	}
	objectType = strings.ToUpper(strings.TrimSpace(objectType))
	timed := true
	objectSetting, objectConfigured := e.performanceSchemaObjectSettingFor(objectType, schema, name)
	if !objectConfigured || !objectSetting.Enabled {
		return
	}
	if !objectSetting.Timed {
		timed = false
		timerWait = 0
		statementsWaitSum = 0
		statementsWaitMin = 0
		statementsWaitMax = 0
	}
	if timed {
		if timerWait <= 0 {
			timerWait = 1
		}
		if statementCount > 0 {
			if statementsWaitSum <= 0 {
				statementsWaitSum = timerWait
			}
			if statementsWaitMin <= 0 {
				statementsWaitMin = 1
			}
			if statementsWaitMax <= 0 {
				statementsWaitMax = statementsWaitMin
			}
		}
	}
	if timerWait < 0 {
		timerWait = 0
	}
	if cpuTime < 0 {
		cpuTime = 0
	}
	if !cpuTimeCaptured || !e.performanceSchemaConsumerEnabled("events_statements_cpu") {
		cpuTime = 0
		cpuTimeCaptured = false
	}
	e.performanceSchemaMu.Lock()
	defer e.performanceSchemaMu.Unlock()
	if e.performanceSchemaProgramSummaries == nil {
		e.performanceSchemaProgramSummaries = make(map[string]performanceSchemaProgramEvent)
	}
	key := objectType + "\x00" + schema + "\x00" + name
	summary := e.performanceSchemaProgramSummaries[key]
	if summary.Count == 0 {
		summary.ObjectType = objectType
		summary.ObjectSchema = schema
		summary.ObjectName = name
		summary.TimerWaitMin = timerWait
		summary.TimerWaitMax = timerWait
	}
	summary.Count++
	summary.TimerWait += timerWait
	if timerWait < summary.TimerWaitMin {
		summary.TimerWaitMin = timerWait
	}
	if timerWait > summary.TimerWaitMax {
		summary.TimerWaitMax = timerWait
	}
	summary.StatementCount += statementCount
	summary.StatementsWaitSum += statementsWaitSum
	if statementCount > 0 {
		if summary.StatementsWaitMin == 0 || statementsWaitMin < summary.StatementsWaitMin {
			summary.StatementsWaitMin = statementsWaitMin
		}
		if statementsWaitMax > summary.StatementsWaitMax {
			summary.StatementsWaitMax = statementsWaitMax
		}
	}
	summary.Errors += errors
	summary.Warnings += warnings
	summary.RowsAffected += rowsAffected
	summary.RowsSent += rowsSent
	summary.RowsExamined += rowsExamined
	if cpuTimeCaptured {
		summary.CPUTime += cpuTime
		summary.CPUTimeCaptured = true
	}
	e.performanceSchemaProgramSummaries[key] = summary
	if len(e.performanceSchemaProgramHistoryLong) >= performanceSchemaProgramHistoryLongLimit {
		e.performanceSchemaProgramHistoryLong = e.performanceSchemaProgramHistoryLong[1:]
	}
	e.performanceSchemaProgramHistoryLong = append(e.performanceSchemaProgramHistoryLong, performanceSchemaProgramEvent{
		ObjectType: objectType, ObjectSchema: schema, ObjectName: name, Count: 1,
		TimerWait: timerWait, StatementCount: statementCount, StatementsWaitSum: statementsWaitSum,
		StatementsWaitMin: statementsWaitMin, StatementsWaitMax: statementsWaitMax, Errors: errors,
		Warnings: warnings, RowsAffected: rowsAffected, RowsSent: rowsSent,
		RowsExamined: rowsExamined, CPUTime: cpuTime, CPUTimeCaptured: cpuTimeCaptured,
	})
}

// performanceSchemaObjectSettingFor applies the setup_objects lookup order
// used by MySQL: an exact schema/object pair wins over an exact schema with a
// wildcard object, which wins over the global wildcard row. setup_objects
// stores literal names or '%' wildcards; it does not use arbitrary LIKE
// precedence for runtime object lookup.
func (e *XMySQLExecutor) performanceSchemaObjectSettingFor(objectType, schema, name string) (performanceSchemaSetupSetting, bool) {
	if e == nil {
		return performanceSchemaSetupSetting{}, false
	}
	objectType = strings.ToUpper(strings.TrimSpace(objectType))
	schema = strings.TrimSpace(schema)
	name = strings.TrimSpace(name)
	e.performanceSchemaMu.RLock()
	defer e.performanceSchemaMu.RUnlock()
	for _, candidate := range []performanceSchemaObjectKey{
		{ObjectType: objectType, ObjectSchema: schema, ObjectName: name},
		{ObjectType: objectType, ObjectSchema: schema, ObjectName: "%"},
		{ObjectType: objectType, ObjectSchema: "%", ObjectName: "%"},
	} {
		for key, setting := range e.performanceSchemaObjects {
			if strings.EqualFold(key.ObjectType, candidate.ObjectType) &&
				strings.EqualFold(key.ObjectSchema, candidate.ObjectSchema) &&
				strings.EqualFold(key.ObjectName, candidate.ObjectName) {
				return setting, true
			}
		}
	}
	return performanceSchemaSetupSetting{}, false
}

func (e *XMySQLExecutor) resetPerformanceSchemaProgramSummaries() {
	if e == nil {
		return
	}
	e.performanceSchemaMu.Lock()
	defer e.performanceSchemaMu.Unlock()
	for key, summary := range e.performanceSchemaProgramSummaries {
		e.performanceSchemaProgramSummaries[key] = performanceSchemaProgramEvent{
			ObjectType: summary.ObjectType, ObjectSchema: summary.ObjectSchema, ObjectName: summary.ObjectName,
		}
	}
	e.performanceSchemaProgramHistoryLong = nil
}

func (e *XMySQLExecutor) markPerformanceSchemaTransactionStart(session server.MySQLServerSession) {
	if e == nil || session == nil {
		return
	}
	session.SetParamByName("performance_schema_transaction_started_at", time.Now().UnixNano())
}

func (e *XMySQLExecutor) recordPerformanceSchemaTransactionHistory(session server.MySQLServerSession, state string) {
	if e == nil || session == nil {
		return
	}
	transactionInstrumented, transactionTimed := e.performanceSchemaInstrumentSetting("transaction")
	if !transactionInstrumented {
		session.SetParamByName("performance_schema_transaction_started_at", nil)
		return
	}
	if !e.performanceSchemaInstrumentationConsumersEnabled() {
		session.SetParamByName("performance_schema_transaction_started_at", nil)
		return
	}
	keepSessionHistory := e.performanceSchemaConsumerEnabled("events_transactions_history")
	keepLongHistory := e.performanceSchemaConsumerEnabled("events_transactions_history_long")
	threadID := int64(0)
	if raw := session.GetParamByName("connection_id"); raw != nil {
		threadID = int64Param(raw)
	}
	eventID := int64Param(session.GetParamByName("performance_schema_transaction_event_id")) + 1
	session.SetParamByName("performance_schema_transaction_event_id", eventID)
	isolation := transactionIsolationForMetadata(session)
	autocommit := "YES"
	if raw := session.GetParamByName("autocommit"); raw != nil && !sessionBoolValue(raw) {
		autocommit = "NO"
	}
	accessMode := transactionAccessModeForMetadata(session)
	transactionID := interface{}(nil)
	if value := int64Param(session.GetParamByName("transaction_id")); value > 0 {
		transactionID = value
	}
	xidFormat, xidGtrid, xidBqual := performanceSchemaXAIdentity(session)
	startedAt := int64Param(session.GetParamByName("performance_schema_transaction_started_at"))
	var timerStart interface{}
	if transactionTimed && startedAt > 0 {
		timerStart = performanceSchemaTimerTimestamp(time.Unix(0, startedAt))
	}
	var timerEnd interface{}
	var timerWaitValue interface{}
	timerWait := int64(0)
	if transactionTimed && startedAt > 0 {
		timerWait = time.Since(time.Unix(0, startedAt)).Nanoseconds() * 1000
		if timerWait <= 0 {
			timerWait = 1000
		}
		timerEnd = timerStart.(int64) + timerWait
		timerWaitValue = timerWait
	}
	event := performanceSchemaTransactionEvent{Row: []interface{}{
		threadID, eventID, eventID, "transaction", state, transactionID, nil,
		xidFormat, xidGtrid, xidBqual, sessionXAState(session), nil, timerStart, timerEnd, timerWaitValue, accessMode, isolation,
		autocommit, int64Param(session.GetParamByName("performance_schema_savepoint_count")),
		int64Param(session.GetParamByName("performance_schema_rollback_to_savepoint_count")),
		int64Param(session.GetParamByName("performance_schema_release_savepoint_count")), nil, nil, nil,
	}, User: sessionStringParam(session, "user"), Host: sessionStringParam(session, "host"), TimerWait: timerWait}
	session.SetParamByName("performance_schema_transaction_started_at", nil)
	e.performanceSchemaMu.Lock()
	transactionHistoryLimit := e.performanceSchemaTransactionHistoryLimit
	transactionHistoryLongLimit := e.performanceSchemaTransactionHistoryLongLimit
	// Summary consumers need instance-lifetime totals; only the dedicated
	// history-long slice below is bounded to the Performance Schema history
	// window.
	e.performanceSchemaTransactionSummarySequence++
	event.Sequence = e.performanceSchemaTransactionSummarySequence
	e.performanceSchemaTransactionSummaries = append(e.performanceSchemaTransactionSummaries, event)
	if keepLongHistory && transactionHistoryLongLimit > 0 {
		if len(e.performanceSchemaTransactionHistoryLong) >= transactionHistoryLongLimit {
			e.performanceSchemaTransactionHistoryLong = e.performanceSchemaTransactionHistoryLong[1:]
		}
		e.performanceSchemaTransactionHistoryLong = append(e.performanceSchemaTransactionHistoryLong, event)
	}
	e.performanceSchemaMu.Unlock()
	if keepSessionHistory {
		e.performanceSchemaMu.RLock()
		generation := e.performanceSchemaTransactionHistoryGeneration
		e.performanceSchemaMu.RUnlock()
		events, _ := session.GetParamByName("performance_schema_transaction_history").([]performanceSchemaTransactionEvent)
		if uint64(int64Param(session.GetParamByName("performance_schema_transaction_history_generation"))) != generation {
			events = nil
			session.SetParamByName("performance_schema_transaction_history_generation", int64(generation))
		}
		if transactionHistoryLimit <= 0 {
			events = events[:0]
		} else if len(events) >= transactionHistoryLimit {
			events = events[1:]
		}
		events = append(events, event)
		session.SetParamByName("performance_schema_transaction_history", events)
	}
}

func performanceSchemaTransactionSummaryIdentityKey(event performanceSchemaTransactionEvent) string {
	threadID := int64(0)
	if len(event.Row) > 0 {
		threadID = int64Param(event.Row[0])
	}
	return fmt.Sprintf("%d\x00%s\x00%s", threadID, event.User, event.Host)
}

func (e *XMySQLExecutor) resetPerformanceSchemaTransactionSummaries() {
	if e == nil {
		return
	}
	e.performanceSchemaMu.Lock()
	defer e.performanceSchemaMu.Unlock()
	identities := make(map[string]performanceSchemaTransactionEvent)
	for _, event := range e.performanceSchemaTransactionSummaryReset {
		identities[performanceSchemaTransactionSummaryIdentityKey(event)] = event
	}
	for _, event := range e.performanceSchemaTransactionSummaries {
		identities[performanceSchemaTransactionSummaryIdentityKey(event)] = event
	}
	e.performanceSchemaTransactionSummaries = nil
	e.performanceSchemaTransactionSummaryReset = e.performanceSchemaTransactionSummaryReset[:0]
	for _, event := range identities {
		e.performanceSchemaTransactionSummaryReset = append(e.performanceSchemaTransactionSummaryReset, event)
	}
}

func (e *XMySQLExecutor) resetPerformanceSchemaTransactionSummaryDimension(dimension string) {
	if e == nil || dimension == "global" {
		return
	}
	e.performanceSchemaMu.Lock()
	if e.performanceSchemaTransactionSummaryDimensionReset == nil {
		e.performanceSchemaTransactionSummaryDimensionReset = make(map[string]uint64)
	}
	e.performanceSchemaTransactionSummaryDimensionReset[dimension] = e.performanceSchemaTransactionSummarySequence
	e.performanceSchemaMu.Unlock()
}

func (e *XMySQLExecutor) resetPerformanceSchemaTransactionHistory(long bool) {
	if e == nil {
		return
	}
	e.performanceSchemaMu.Lock()
	if long {
		e.performanceSchemaTransactionHistoryLong = nil
	} else {
		e.performanceSchemaTransactionHistoryGeneration++
	}
	e.performanceSchemaMu.Unlock()
}

func (e *XMySQLExecutor) resetPerformanceSchemaWaitHistory(long bool) {
	if e == nil {
		return
	}
	e.performanceSchemaGlobalReadLockWaitMu.Lock()
	if long {
		e.performanceSchemaGlobalReadLockWaitHistory = nil
	} else {
		e.performanceSchemaGlobalReadLockWaitHistoryByThread = make(map[int64][]performanceSchemaGlobalReadLockWait)
	}
	e.performanceSchemaGlobalReadLockWaitMu.Unlock()
	e.resetPerformanceSchemaMutexWaitHistory(long)
	if e.lockManager != nil {
		if long {
			e.lockManager.ResetWaitHistoryLong()
		} else {
			e.lockManager.ResetWaitHistory()
		}
	}
	if long {
		e.getDDLCoordinator().ResetMetadataLockWaitHistoryLong()
	} else {
		e.getDDLCoordinator().ResetMetadataLockWaitHistory()
	}
}

func (e *XMySQLExecutor) resetPerformanceSchemaWaitSummaries() {
	if e == nil {
		return
	}
	resetEvents := make([]performanceSchemaWaitSummaryResetEvent, 0)
	e.performanceSchemaMu.RLock()
	resetEvents = append(resetEvents, e.performanceSchemaWaitSummaryReset...)
	e.performanceSchemaMu.RUnlock()
	e.performanceSchemaGlobalReadLockWaitMu.Lock()
	e.performanceSchemaGlobalReadLockWaitSummaryResetSequence = e.performanceSchemaGlobalReadLockWaitSequence.Load()
	for _, wait := range e.performanceSchemaGlobalReadLockWaitHistory {
		resetEvents = append(resetEvents, performanceSchemaWaitSummaryResetEvent{
			ThreadID: wait.threadID,
			Event:    performanceSchemaGlobalReadLockConditionInstrument,
			Instance: strconv.FormatInt(e.performanceSchemaGlobalReadLockConditionObjectInstanceBegin(), 10),
		})
	}
	e.performanceSchemaGlobalReadLockWaitMu.Unlock()
	e.performanceSchemaMutexWaitMu.Lock()
	e.performanceSchemaMutexWaitSummaryResetSequence = e.performanceSchemaMutexWaitSequence.Load()
	e.performanceSchemaMutexWaitMu.Unlock()
	_, mutexHistory := e.performanceSchemaMutexWaitSnapshots(true, true)
	for _, wait := range mutexHistory {
		resetEvents = append(resetEvents, performanceSchemaWaitSummaryResetEvent{
			ThreadID: wait.threadID,
			Event:    wait.eventName,
			Instance: strconv.FormatInt(wait.objectInstanceBegin, 10),
		})
	}
	if e.lockManager != nil {
		for _, edge := range e.lockManager.ResetWaitSummary() {
			resetEvents = append(resetEvents, performanceSchemaWaitSummaryResetEvent{
				ThreadID: e.performanceSchemaTransactionThreadIDOrFallback(edge.WaitingTxID),
				Event:    "wait/lock/table/sql/handler",
				Instance: edge.ResourceID,
			})
		}
	}
	for _, edge := range e.getDDLCoordinator().ResetMetadataLockWaitSummary() {
		threadID := int64(0)
		if id, ok := metadataLockThreadID(edge.WaitingOwner).(int64); ok {
			threadID = id
		}
		resetEvents = append(resetEvents, performanceSchemaWaitSummaryResetEvent{
			ThreadID: threadID,
			Event:    "wait/lock/metadata/sql/mdl",
			Instance: edge.Table,
		})
	}
	unique := make(map[string]performanceSchemaWaitSummaryResetEvent, len(resetEvents))
	for _, event := range resetEvents {
		key := fmt.Sprintf("%d\x00%s\x00%s", event.ThreadID, event.Event, event.Instance)
		unique[key] = event
	}
	e.performanceSchemaMu.Lock()
	e.performanceSchemaWaitSummaryReset = e.performanceSchemaWaitSummaryReset[:0]
	for _, event := range unique {
		e.performanceSchemaWaitSummaryReset = append(e.performanceSchemaWaitSummaryReset, event)
	}
	e.performanceSchemaMu.Unlock()
}

func (e *XMySQLExecutor) resetPerformanceSchemaWaitSummaryByInstance() {
	if e == nil {
		return
	}
	resetEvents := make([]performanceSchemaWaitSummaryResetEvent, 0)
	resetKeys := make(map[string]struct{})
	if e.lockManager != nil {
		for _, edge := range e.lockManager.WaitSummarySnapshot() {
			threadID := e.performanceSchemaTransactionThreadIDOrFallback(edge.WaitingTxID)
			resetKeys[performanceSchemaWaitSummaryRawKey(threadID, "wait/lock/table/sql/handler", edge.ResourceID, edge.Since, edge.WaitDuration)] = struct{}{}
			resetEvents = append(resetEvents, performanceSchemaWaitSummaryResetEvent{ThreadID: threadID, Event: "wait/lock/table/sql/handler", Instance: edge.ResourceID})
		}
	}
	for _, edge := range e.getDDLCoordinator().MetadataLockWaitSummary() {
		threadID := int64(0)
		if id, ok := metadataLockThreadID(edge.WaitingOwner).(int64); ok {
			threadID = id
		}
		resetKeys[performanceSchemaWaitSummaryRawKey(threadID, "wait/lock/metadata/sql/mdl", edge.Table, edge.WaitStarted, edge.WaitDuration)] = struct{}{}
		resetEvents = append(resetEvents, performanceSchemaWaitSummaryResetEvent{ThreadID: threadID, Event: "wait/lock/metadata/sql/mdl", Instance: edge.Table})
	}
	e.performanceSchemaGlobalReadLockWaitMu.Lock()
	e.performanceSchemaGlobalReadLockWaitSummaryByInstanceResetSequence = e.performanceSchemaGlobalReadLockWaitSequence.Load()
	for _, wait := range e.performanceSchemaGlobalReadLockWaitHistory {
		resetEvents = append(resetEvents, performanceSchemaWaitSummaryResetEvent{
			ThreadID: wait.threadID,
			Event:    performanceSchemaGlobalReadLockConditionInstrument,
			Instance: strconv.FormatInt(e.performanceSchemaGlobalReadLockConditionObjectInstanceBegin(), 10),
		})
	}
	e.performanceSchemaGlobalReadLockWaitMu.Unlock()
	_, mutexHistory := e.performanceSchemaMutexWaitSnapshots(true, true)
	for _, wait := range mutexHistory {
		instance := strconv.FormatInt(wait.objectInstanceBegin, 10)
		resetKeys[performanceSchemaWaitSummaryRawKey(wait.threadID, wait.eventName, instance, wait.started, wait.waitDuration)] = struct{}{}
		resetEvents = append(resetEvents, performanceSchemaWaitSummaryResetEvent{
			ThreadID: wait.threadID,
			Event:    wait.eventName,
			Instance: instance,
		})
	}

	unique := make(map[string]performanceSchemaWaitSummaryResetEvent, len(resetEvents))
	for _, event := range resetEvents {
		key := fmt.Sprintf("%d\x00%s\x00%s", event.ThreadID, event.Event, event.Instance)
		unique[key] = event
	}
	e.performanceSchemaMu.Lock()
	e.performanceSchemaWaitSummaryByInstanceReset = e.performanceSchemaWaitSummaryByInstanceReset[:0]
	e.performanceSchemaWaitSummaryByInstanceResetKeys = resetKeys
	for _, event := range unique {
		e.performanceSchemaWaitSummaryByInstanceReset = append(e.performanceSchemaWaitSummaryByInstanceReset, event)
	}
	e.performanceSchemaMu.Unlock()
}

func performanceSchemaWaitSummaryRawKey(threadID int64, event, instance string, started time.Time, wait time.Duration) string {
	return fmt.Sprintf("%d\x00%s\x00%s\x00%d\x00%d", threadID, event, instance, started.UnixNano(), wait.Nanoseconds())
}

func (e *XMySQLExecutor) performanceSchemaWaitSummaryByInstanceWasReset(threadID int64, event, instance string, started time.Time, wait time.Duration) bool {
	if e == nil {
		return false
	}
	e.performanceSchemaMu.RLock()
	_, reset := e.performanceSchemaWaitSummaryByInstanceResetKeys[performanceSchemaWaitSummaryRawKey(threadID, event, instance, started, wait)]
	e.performanceSchemaMu.RUnlock()
	return reset
}

func (e *XMySQLExecutor) resetPerformanceSchemaWaitSummaryDimension(dimension string) {
	if e == nil || dimension == "global" {
		return
	}
	keys := make(map[string]struct{})
	rows := make(map[string]performanceSchemaWaitSummaryResetEvent)
	add := func(threadID int64, event, instance string, started time.Time, wait time.Duration) {
		user, host := e.performanceSchemaThreadIdentity(threadID)
		if host == "" {
			host = "localhost"
		}
		matches := dimension == "thread"
		if dimension == "account" {
			matches = user != "" || host != "localhost"
		}
		if !matches && dimension == "host" {
			matches = host != "localhost"
		}
		if !matches && dimension == "user" {
			matches = user != ""
		}
		if !matches {
			return
		}
		keys[performanceSchemaWaitSummaryRawKey(threadID, event, instance, started, wait)] = struct{}{}
		rowKey := fmt.Sprintf("%d\x00%s", threadID, event)
		rows[rowKey] = performanceSchemaWaitSummaryResetEvent{ThreadID: threadID, Event: event, Instance: instance}
	}
	if e.lockManager != nil {
		for _, edge := range e.lockManager.WaitSummarySnapshot() {
			add(e.performanceSchemaTransactionThreadIDOrFallback(edge.WaitingTxID), "wait/lock/table/sql/handler", edge.ResourceID, edge.Since, edge.WaitDuration)
		}
	}
	for _, edge := range e.getDDLCoordinator().MetadataLockWaitSummary() {
		if threadID, ok := metadataLockThreadID(edge.WaitingOwner).(int64); ok {
			add(threadID, "wait/lock/metadata/sql/mdl", edge.Table, edge.WaitStarted, edge.WaitDuration)
		}
	}
	_, mutexHistory := e.performanceSchemaMutexWaitSnapshots(true, true)
	for _, wait := range mutexHistory {
		add(wait.threadID, wait.eventName, strconv.FormatInt(wait.objectInstanceBegin, 10), wait.started, wait.waitDuration)
	}
	e.performanceSchemaMu.Lock()
	if e.performanceSchemaWaitSummaryDimensionReset == nil {
		e.performanceSchemaWaitSummaryDimensionReset = make(map[string]map[string]struct{})
	}
	if e.performanceSchemaWaitSummaryDimensionRows == nil {
		e.performanceSchemaWaitSummaryDimensionRows = make(map[string][]performanceSchemaWaitSummaryResetEvent)
	}
	e.performanceSchemaWaitSummaryDimensionReset[dimension] = keys
	e.performanceSchemaWaitSummaryDimensionRows[dimension] = make([]performanceSchemaWaitSummaryResetEvent, 0, len(rows))
	for _, row := range rows {
		e.performanceSchemaWaitSummaryDimensionRows[dimension] = append(e.performanceSchemaWaitSummaryDimensionRows[dimension], row)
	}
	e.performanceSchemaMu.Unlock()
}

func (e *XMySQLExecutor) resetPerformanceSchemaObjectSummaries() {
	if e == nil || e.lockManager == nil {
		return
	}
	reset := make([]performanceSchemaObjectSummaryResetEvent, 0)
	for _, edge := range e.lockManager.ResetObjectSummary() {
		reset = append(reset, performanceSchemaObjectSummaryResetEvent{
			ObjectType: "TABLE", ObjectName: edge.ResourceID,
		})
	}
	unique := make(map[string]performanceSchemaObjectSummaryResetEvent, len(reset))
	for _, event := range reset {
		if event.ObjectName == "" {
			continue
		}
		key := event.ObjectType + "\x00" + event.ObjectSchema + "\x00" + event.ObjectName
		unique[key] = event
	}
	e.performanceSchemaMu.Lock()
	e.performanceSchemaObjectSummaryReset = e.performanceSchemaObjectSummaryReset[:0]
	for _, event := range unique {
		e.performanceSchemaObjectSummaryReset = append(e.performanceSchemaObjectSummaryReset, event)
	}
	e.performanceSchemaMu.Unlock()
}

func (e *XMySQLExecutor) resetPerformanceSchemaTableLockSummaries() {
	if e == nil {
		return
	}
	reset := make([]performanceSchemaTableLockSummaryResetEvent, 0)
	if e.lockManager != nil {
		for _, edge := range e.lockManager.ResetTableLockWaitSummary() {
			reset = append(reset, performanceSchemaTableLockSummaryResetEvent{
				ObjectType: "TABLE", ObjectName: edge.ResourceID,
			})
		}
	}
	for _, edge := range e.getDDLCoordinator().ResetMetadataTableLockWaitSummary() {
		schema, table := compatibilityQualifiedTable(edge.Table, "")
		reset = append(reset, performanceSchemaTableLockSummaryResetEvent{
			ObjectType: "TABLE", ObjectSchema: schema, ObjectName: table,
		})
	}
	unique := make(map[string]performanceSchemaTableLockSummaryResetEvent, len(reset))
	for _, event := range reset {
		if event.ObjectName == "" {
			continue
		}
		key := event.ObjectType + "\x00" + event.ObjectSchema + "\x00" + event.ObjectName
		unique[key] = event
	}
	e.performanceSchemaMu.Lock()
	e.performanceSchemaTableLockSummaryReset = e.performanceSchemaTableLockSummaryReset[:0]
	for _, event := range unique {
		e.performanceSchemaTableLockSummaryReset = append(e.performanceSchemaTableLockSummaryReset, event)
	}
	e.performanceSchemaMu.Unlock()
}

func defaultPerformanceSchemaConsumers() map[string]performanceSchemaSetupSetting {
	return map[string]performanceSchemaSetupSetting{
		"global_instrumentation":           {Enabled: true, Timed: true},
		"thread_instrumentation":           {Enabled: true, Timed: true},
		"events_statements_cpu":            {Enabled: false, Timed: true},
		"events_statements_current":        {Enabled: true, Timed: true},
		"events_statements_history":        {Enabled: true, Timed: true},
		"events_statements_history_long":   {Enabled: false, Timed: true},
		"events_stages_current":            {Enabled: false, Timed: true},
		"events_stages_history":            {Enabled: false, Timed: true},
		"events_stages_history_long":       {Enabled: false, Timed: true},
		"events_waits_current":             {Enabled: false, Timed: true},
		"events_waits_history":             {Enabled: false, Timed: true},
		"events_waits_history_long":        {Enabled: false, Timed: true},
		"events_transactions_current":      {Enabled: true, Timed: true},
		"events_transactions_history":      {Enabled: true, Timed: true},
		"events_transactions_history_long": {Enabled: false, Timed: true},
		"statements_digest":                {Enabled: true, Timed: true},
	}
}

var performanceSchemaStatementInstrumentNames = []string{
	"statement/sql/select", "statement/sql/error", "statement/sql/insert", "statement/sql/insert_select",
	"statement/sql/replace", "statement/sql/replace_select", "statement/sql/update", "statement/sql/delete",
	"statement/sql/create_db", "statement/sql/create_table", "statement/sql/create_index", "statement/sql/create_user",
	"statement/sql/create_view", "statement/sql/create_procedure", "statement/sql/create_function",
	"statement/sql/create_trigger", "statement/sql/create_event", "statement/sql/create_role",
	"statement/sql/alter_db", "statement/sql/alter_table", "statement/sql/alter_user",
	"statement/sql/alter_view", "statement/sql/alter_procedure", "statement/sql/alter_function",
	"statement/sql/alter_event", "statement/sql/alter_tablespace",
	"statement/sql/drop_db", "statement/sql/drop_table", "statement/sql/drop_index", "statement/sql/drop_user",
	"statement/sql/drop_view", "statement/sql/drop_procedure", "statement/sql/drop_function",
	"statement/sql/drop_trigger", "statement/sql/drop_event", "statement/sql/drop_role",
	"statement/sql/rename_table", "statement/sql/rename_user", "statement/sql/truncate",
	"statement/sql/prepare_sql", "statement/sql/execute_sql", "statement/sql/dealloc_sql", "statement/sql/call_procedure",
	"statement/sql/show_databases", "statement/sql/show_tables", "statement/sql/show_fields",
	"statement/sql/show_keys", "statement/sql/show_variables", "statement/sql/show_status", "statement/sql/show_processlist",
	"statement/sql/show_grants", "statement/sql/show_create_table", "statement/sql/show_create_db", "statement/sql/show_create_proc",
	"statement/sql/show_create_func", "statement/sql/show_create_trigger", "statement/sql/show_create_event", "statement/sql/show_create_user",
	"statement/sql/show_table_status", "statement/sql/show_triggers", "statement/sql/show_events",
	"statement/sql/show_procedure_status", "statement/sql/show_function_status", "statement/sql/show_charsets",
	"statement/sql/show_collations", "statement/sql/show_plugins", "statement/sql/show_privileges",
	"statement/sql/show_storage_engines", "statement/sql/show_open_tables", "statement/sql/show_binlogs",
	"statement/sql/show_binlog_events", "statement/sql/show_relaylog_events", "statement/sql/show_master_status",
	"statement/sql/show_slave_status", "statement/sql/show_slave_hosts", "statement/sql/show_engine_logs",
	"statement/sql/show_engine_status", "statement/sql/show_engine_mutex", "statement/sql/show_profiles", "statement/sql/show_profile",
	"statement/sql/show_warnings", "statement/sql/show_errors", "statement/sql/set_option", "statement/sql/begin", "statement/sql/commit",
	"statement/sql/rollback", "statement/sql/rollback_to_savepoint", "statement/sql/savepoint", "statement/sql/release_savepoint",
	"statement/sql/grant", "statement/sql/grant_role", "statement/sql/revoke", "statement/sql/revoke_role", "statement/sql/revoke_all",
	"statement/sql/load", "statement/sql/lock_tables", "statement/sql/unlock_tables", "statement/sql/flush", "statement/sql/kill",
	"statement/sql/analyze", "statement/sql/optimize", "statement/sql/check", "statement/sql/checksum", "statement/sql/reset",
	"statement/sql/purge", "statement/sql/change_master", "statement/sql/change_repl_filter", "statement/sql/slave_start", "statement/sql/slave_stop",
	"statement/sql/change_db", "statement/sql/do", "statement/sql/empty_query",
	"statement/sql/xa_start", "statement/sql/xa_end",
	"statement/sql/xa_prepare", "statement/sql/xa_commit", "statement/sql/xa_rollback", "statement/sql/xa_recover",
}

var performanceSchemaCommandInstrumentNames = []string{
	"statement/com/Binlog Dump", "statement/com/Change user", "statement/com/Close stmt",
	"statement/com/Connect", "statement/com/Connect Out", "statement/com/Create DB",
	"statement/com/Daemon", "statement/com/Debug", "statement/com/Delayed insert",
	"statement/com/Drop DB", "statement/com/Execute", "statement/com/Fetch",
	"statement/com/Field List", "statement/com/Init DB", "statement/com/Kill",
	"statement/com/Long Data", "statement/com/Ping", "statement/com/Prepare",
	"statement/com/Processlist", "statement/com/Query", "statement/com/Quit",
	"statement/com/Refresh", "statement/com/Register Slave", "statement/com/Reset connection", "statement/com/Reset stmt",
	"statement/com/Set option", "statement/com/Shutdown", "statement/com/Sleep",
	"statement/com/Statistics", "statement/com/Table Dump", "statement/com/Time",
	"statement/com/Error",
}

var performanceSchemaStageInstrumentNames = []string{
	"stage/sql/execute",
}

var performanceSchemaFileInstrumentNames = []string{
	"wait/io/file/innodb/innodb_data_file",
	"wait/io/file/innodb/innodb_log_file",
	"wait/io/file/innodb/innodb_tablespace_open_file",
	"wait/io/file/innodb/innodb_temp_file",
	"wait/io/file/innodb/innodb_arch_file",
	"wait/io/file/innodb/innodb_clone_file",
	"wait/io/file/sql/FRM",
	"wait/io/file/sql/file",
}

var performanceSchemaSocketInstrumentNames = []string{
	"wait/io/socket/sql/client_connection",
}

var performanceSchemaMemoryInstrumentNames = []string{
	"memory/sql/THD::main_mem_root",
}

var performanceSchemaConditionInstrumentNames = []string{
	performanceSchemaGlobalReadLockConditionInstrument,
}

// These are the executor-owned sync.Mutex instances for which xmysql-server
// has a stable runtime object. They are deliberately a small, explicit set;
// generic Go locks elsewhere in the server are not exposed as MySQL
// instrumentation without an authoritative lifecycle and identity source.
var performanceSchemaMutexInstrumentNames = []string{
	"wait/synch/mutex/sql/xmysql/account",
	"wait/synch/mutex/sql/xmysql/ddl_coordinator",
	"wait/synch/mutex/sql/xmysql/global_read_lock_state",
	"wait/synch/mutex/sql/xmysql/active_query",
	"wait/synch/mutex/sql/xmysql/xa",
}

var performanceSchemaRWLockInstrumentNames = []string{
	performanceSchemaDDLCoordinatorRWLockInstrument,
}

// performanceSchemaStatementClassNames is the stable registration order for
// statement classes. max_statement_classes limits the number of these classes
// that can be registered; keeping the order stable also makes the lost count
// deterministic when a deliberately small capacity is configured.
var performanceSchemaStatementClassNames = func() []string {
	names := make([]string, 0, len(performanceSchemaStatementInstrumentNames)+len(performanceSchemaCommandInstrumentNames)+3)
	names = append(names, performanceSchemaStatementInstrumentNames...)
	names = append(names, performanceSchemaCommandInstrumentNames...)
	names = append(names, "statement/abstract/Query", "statement/abstract/new_packet", "statement/abstract/relay_log")
	return names
}()

func (e *XMySQLExecutor) performanceSchemaStatementClassCapacity() int {
	return e.performanceSchemaCapacity("performance_schema_max_statement_classes")
}

func (e *XMySQLExecutor) performanceSchemaStatementStackCapacity() int {
	const defaultCapacity = 256
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return defaultCapacity
	}
	raw, err := e.storageManager.GetSystemVariablesManager().GetVariable("", "performance_schema_max_statement_stack", manager.GlobalScope)
	if err != nil {
		return defaultCapacity
	}
	capacity := int64Param(raw)
	if capacity < 1 {
		return 1
	}
	if capacity > defaultCapacity {
		return defaultCapacity
	}
	return int(capacity)
}

func (e *XMySQLExecutor) performanceSchemaStatementClassesLost() int64 {
	capacity := e.performanceSchemaStatementClassCapacity()
	if capacity >= len(performanceSchemaStatementClassNames) {
		return 0
	}
	return int64(len(performanceSchemaStatementClassNames) - capacity)
}

func (e *XMySQLExecutor) performanceSchemaStatementClassLoaded(name string) bool {
	trimmed := strings.TrimSpace(name)
	for index, candidate := range performanceSchemaStatementClassNames {
		if strings.EqualFold(candidate, trimmed) {
			return index < e.performanceSchemaStatementClassCapacity()
		}
	}
	return false
}

func performanceSchemaInstrumentClassFamily(name string) (string, []string, bool) {
	trimmed := strings.TrimSpace(name)
	lower := strings.ToLower(trimmed)
	switch {
	case strings.HasPrefix(lower, "stage/"):
		return "performance_schema_max_stage_classes", performanceSchemaStageInstrumentNames, true
	case strings.HasPrefix(lower, "wait/io/file/"):
		return "performance_schema_max_file_classes", performanceSchemaFileInstrumentNames, true
	case strings.HasPrefix(lower, "wait/io/socket/"):
		return "performance_schema_max_socket_classes", performanceSchemaSocketInstrumentNames, true
	case strings.HasPrefix(lower, "wait/synch/mutex/"):
		return "performance_schema_max_mutex_classes", performanceSchemaMutexInstrumentNames, true
	case strings.HasPrefix(lower, "wait/synch/cond/"):
		return "performance_schema_max_cond_classes", performanceSchemaConditionInstrumentNames, true
	case strings.HasPrefix(lower, "wait/synch/rwlock/"):
		return "performance_schema_max_rwlock_classes", performanceSchemaRWLockInstrumentNames, true
	case strings.HasPrefix(lower, "memory/"):
		return "performance_schema_max_memory_classes", performanceSchemaMemoryInstrumentNames, true
	default:
		return "", nil, false
	}
}

func (e *XMySQLExecutor) performanceSchemaInstrumentClassLoaded(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if strings.HasPrefix(lower, "statement/") {
		return e.performanceSchemaStatementClassLoaded(name)
	}
	variableName, names, family := performanceSchemaInstrumentClassFamily(name)
	if !family {
		return true
	}
	for index, candidate := range names {
		if strings.EqualFold(candidate, strings.TrimSpace(name)) {
			return index < e.performanceSchemaCapacity(variableName)
		}
	}
	return false
}

func (e *XMySQLExecutor) performanceSchemaInstrumentClassLost(variableName string, names []string) int64 {
	capacity := e.performanceSchemaCapacity(variableName)
	if capacity >= len(names) {
		return 0
	}
	return int64(len(names) - capacity)
}

func defaultPerformanceSchemaInstruments() map[string]performanceSchemaSetupSetting {
	instruments := make(map[string]performanceSchemaSetupSetting, len(performanceSchemaStatementInstrumentNames)+len(performanceSchemaCommandInstrumentNames)+11)
	for _, name := range performanceSchemaStatementInstrumentNames {
		instruments[name] = performanceSchemaSetupSetting{Enabled: true, Timed: true}
	}
	for _, name := range performanceSchemaCommandInstrumentNames {
		instruments[name] = performanceSchemaSetupSetting{Enabled: true, Timed: true}
	}
	for name, setting := range map[string]performanceSchemaSetupSetting{
		"statement/abstract/Query":                           {Enabled: true, Timed: true},
		"statement/abstract/new_packet":                      {Enabled: true, Timed: true},
		"statement/abstract/relay_log":                       {Enabled: true, Timed: true},
		"transaction":                                        {Enabled: true, Timed: true},
		"stage/sql/execute":                                  {Enabled: true, Timed: true},
		"wait/lock/table/sql/handler":                        {Enabled: true, Timed: true},
		"wait/lock/metadata/sql/mdl":                         {Enabled: true, Timed: true},
		performanceSchemaGlobalReadLockConditionInstrument:   {Enabled: true, Timed: true},
		"wait/synch/mutex/sql/xmysql/account":                {Enabled: true, Timed: true},
		"wait/synch/mutex/sql/xmysql/ddl_coordinator":        {Enabled: true, Timed: true},
		"wait/synch/mutex/sql/xmysql/global_read_lock_state": {Enabled: true, Timed: true},
		"wait/synch/mutex/sql/xmysql/active_query":           {Enabled: true, Timed: true},
		"wait/synch/mutex/sql/xmysql/xa":                     {Enabled: true, Timed: true},
		performanceSchemaDDLCoordinatorRWLockInstrument:      {Enabled: true, Timed: true},
		"wait/io/file/innodb/innodb_data_file":               {Enabled: true, Timed: true},
		"wait/io/file/innodb/innodb_log_file":                {Enabled: true, Timed: true},
		"wait/io/file/innodb/innodb_tablespace_open_file":    {Enabled: true, Timed: true},
		"wait/io/file/innodb/innodb_temp_file":               {Enabled: true, Timed: true},
		"wait/io/file/innodb/innodb_arch_file":               {Enabled: true, Timed: true},
		"wait/io/file/innodb/innodb_clone_file":              {Enabled: true, Timed: true},
		"wait/io/file/sql/FRM":                               {Enabled: true, Timed: true},
		"wait/io/file/sql/file":                              {Enabled: true, Timed: true},
		"wait/io/socket/sql/client_connection":               {Enabled: true, Timed: true},
		"error":                                              {Enabled: true, Timed: false},
		"memory/sql/THD::main_mem_root":                      {Enabled: true, TimedNullable: true},
	} {
		instruments[name] = setting
	}
	return instruments
}

func defaultPerformanceSchemaObjects() map[performanceSchemaObjectKey]performanceSchemaSetupSetting {
	objects := make(map[performanceSchemaObjectKey]performanceSchemaSetupSetting)
	for _, objectType := range []string{"EVENT", "FUNCTION", "PROCEDURE", "TABLE", "TRIGGER"} {
		for _, schema := range []string{"mysql", "performance_schema", "information_schema"} {
			objects[performanceSchemaObjectKey{ObjectType: objectType, ObjectSchema: schema, ObjectName: "%"}] = performanceSchemaSetupSetting{}
		}
		objects[performanceSchemaObjectKey{ObjectType: objectType, ObjectSchema: "%", ObjectName: "%"}] = performanceSchemaSetupSetting{Enabled: true, Timed: true}
	}
	return objects
}

func defaultPerformanceSchemaActorRules() map[performanceSchemaActorKey]performanceSchemaActorSetting {
	return map[performanceSchemaActorKey]performanceSchemaActorSetting{
		{Host: "%", User: "%", Role: "%"}: {Enabled: true, History: true},
	}
}

// MySQL exposes setup_threads as the registry of thread classes, not as a
// snapshot of currently running threads. Keep the registry separate from
// performance_schema.threads: xmysql-server only materializes rows in the
// latter for actual client sessions and replication workers.
func defaultPerformanceSchemaThreadSettings() map[string]performanceSchemaThreadSetting {
	settings := map[string]performanceSchemaThreadSetting{
		"thread/performance_schema/setup": {Enabled: true, History: true, Properties: "singleton", Volatility: 0},
		"thread/sql/admin_interface":      {Enabled: true, History: true, Properties: "user", Volatility: 0},
		"thread/sql/bootstrap":            {Enabled: true, History: true, Properties: "singleton", Volatility: 0},
		"thread/sql/compress_gtid_table":  {Enabled: true, History: true, Properties: "singleton", Volatility: 0},
		"thread/sql/event_scheduler":      {Enabled: true, History: true, Properties: "singleton", Volatility: 0},
		"thread/sql/main":                 {Enabled: true, History: true, Properties: "singleton", Volatility: 0},
		"thread/sql/manager":              {Enabled: true, History: true, Properties: "singleton", Volatility: 0},
		"thread/sql/one_connection":       {Enabled: true, History: true, Properties: "user", Volatility: 0},
		"thread/sql/parser_service":       {Enabled: true, History: true, Properties: "singleton", Volatility: 0},
		"thread/sql/signal_handler":       {Enabled: true, History: true, Properties: "singleton", Volatility: 0},
	}
	if runtime.GOOS == "windows" {
		for _, name := range []string{
			"thread/sql/con_named_pipes",
			"thread/sql/con_shared_mem",
			"thread/sql/con_sockets",
			"thread/sql/shutdown_restart",
		} {
			settings[name] = performanceSchemaThreadSetting{Enabled: true, History: true, Properties: "singleton", Volatility: 0}
		}
	}
	return settings
}

var performanceSchemaThreadClassNames = func() []string {
	settings := defaultPerformanceSchemaThreadSettings()
	names := make([]string, 0, len(settings))
	for name := range settings {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}()

func (e *XMySQLExecutor) performanceSchemaThreadClassCapacity() int {
	return e.performanceSchemaCapacity("performance_schema_max_thread_classes")
}

func (e *XMySQLExecutor) performanceSchemaThreadClassLoaded(name string) bool {
	for index, candidate := range performanceSchemaThreadClassNames {
		if strings.EqualFold(candidate, strings.TrimSpace(name)) {
			return index < e.performanceSchemaThreadClassCapacity()
		}
	}
	return false
}

func (e *XMySQLExecutor) performanceSchemaThreadClassesLost() int64 {
	capacity := e.performanceSchemaThreadClassCapacity()
	if capacity >= len(performanceSchemaThreadClassNames) {
		return 0
	}
	return int64(len(performanceSchemaThreadClassNames) - capacity)
}

func performanceSchemaActorPatternMatches(pattern, value string) bool {
	pattern = strings.TrimSpace(pattern)
	value = strings.TrimSpace(value)
	if pattern == "" {
		return value == ""
	}
	return performanceSchemaSQLLike(pattern, value)
}

func performanceSchemaActorRoleMatches(pattern string, activeRoles []string) bool {
	pattern = strings.TrimSpace(pattern)
	if pattern == "%" {
		return true
	}
	if pattern == "" {
		return len(activeRoles) == 0
	}
	for _, activeRole := range activeRoles {
		activeRole = strings.TrimSpace(activeRole)
		if activeRole == "" {
			continue
		}
		if performanceSchemaActorPatternMatches(pattern, activeRole) {
			return true
		}
		// Session role parameters normally use user@host.  MySQL's setup_actors
		// ROLE column is the role identity; accept the user part as well so a
		// rule written with the role name matches the same active role.
		if parts := strings.SplitN(activeRole, "@", 2); len(parts) == 2 &&
			performanceSchemaActorPatternMatches(pattern, parts[0]) {
			return true
		}
	}
	return false
}

func performanceSchemaActorRuleMatches(key performanceSchemaActorKey, host, user string, activeRoles []string) bool {
	return performanceSchemaActorPatternMatches(key.Host, host) &&
		performanceSchemaActorPatternMatches(key.User, user) &&
		performanceSchemaActorRoleMatches(key.Role, activeRoles)
}

func performanceSchemaActorRuleSpecificity(key performanceSchemaActorKey) int {
	score := 0
	for _, value := range []string{key.Host, key.User, key.Role} {
		for _, char := range value {
			if char != '%' && char != '_' {
				score++
			}
		}
	}
	return score
}

func (e *XMySQLExecutor) performanceSchemaActorSettingForIdentityLocked(host, user string, activeRoles []string) performanceSchemaActorSetting {
	setting := e.performanceSchemaActors
	bestScore := -1
	for key, candidate := range e.performanceSchemaActorRules {
		if !performanceSchemaActorRuleMatches(key, host, user, activeRoles) {
			continue
		}
		score := performanceSchemaActorRuleSpecificity(key)
		if score > bestScore {
			setting = candidate
			bestScore = score
		}
	}
	return setting
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupConsumersSelect(query string) *SelectResult {
	columns := []string{"NAME", "ENABLED"}
	names := []string{"global_instrumentation", "thread_instrumentation", "events_statements_cpu", "events_statements_current", "events_statements_history", "events_statements_history_long", "events_stages_current", "events_stages_history", "events_stages_history_long", "events_waits_current", "events_waits_history", "events_waits_history_long", "events_transactions_current", "events_transactions_history", "events_transactions_history_long", "statements_digest"}
	e.performanceSchemaMu.RLock()
	rows := make([][]interface{}, 0, len(names))
	for _, name := range names {
		setting := e.performanceSchemaConsumers[name]
		rows = append(rows, []interface{}{name, performanceSchemaYesNo(setting.Enabled)})
	}
	e.performanceSchemaMu.RUnlock()
	rows = filterPerformanceSchemaSetupRows(query, rows)
	return newInformationSchemaSelectResult("performance_schema.setup_consumers", columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupInstrumentsSelect(query string) *SelectResult {
	columns := []string{"NAME", "ENABLED", "TIMED", "PROPERTIES", "FLAGS", "VOLATILITY", "DOCUMENTATION"}
	statementClassCapacity := e.performanceSchemaStatementClassCapacity()
	if statementClassCapacity > len(performanceSchemaStatementClassNames) {
		statementClassCapacity = len(performanceSchemaStatementClassNames)
	}
	names := append([]string(nil), performanceSchemaStatementClassNames[:statementClassCapacity]...)
	names = append(names,
		"transaction",
		"stage/sql/execute", "wait/lock/table/sql/handler", "wait/lock/metadata/sql/mdl",
		performanceSchemaConditionInstrumentNames[0],
		performanceSchemaDDLCoordinatorRWLockInstrument,
		performanceSchemaMutexInstrumentNames[0], performanceSchemaMutexInstrumentNames[1],
		performanceSchemaMutexInstrumentNames[2], performanceSchemaMutexInstrumentNames[3],
		performanceSchemaMutexInstrumentNames[4],
		"wait/io/file/innodb/innodb_data_file", "wait/io/file/innodb/innodb_log_file",
		"wait/io/file/innodb/innodb_tablespace_open_file", "wait/io/file/innodb/innodb_temp_file",
		"wait/io/file/innodb/innodb_arch_file", "wait/io/file/innodb/innodb_clone_file",
		"wait/io/file/sql/FRM", "wait/io/file/sql/file", "wait/io/socket/sql/client_connection",
		"error", "memory/sql/THD::main_mem_root",
	)
	e.performanceSchemaMu.RLock()
	rows := make([][]interface{}, 0, len(names))
	for _, name := range names {
		if !e.performanceSchemaInstrumentClassLoaded(name) {
			continue
		}
		setting := e.performanceSchemaInstruments[name]
		metadata := performanceSchemaInstrumentMetadataFor(name)
		timed := interface{}(performanceSchemaYesNo(setting.Timed))
		if setting.TimedNullable {
			timed = nil
		}
		rows = append(rows, []interface{}{name, performanceSchemaYesNo(setting.Enabled), timed, metadata.Properties, metadata.Flags, metadata.Volatility, metadata.Documentation})
	}
	e.performanceSchemaMu.RUnlock()
	rows = filterPerformanceSchemaSetupRows(query, rows)
	return newInformationSchemaSelectResult("performance_schema.setup_instruments", columns, rows)
}

// performanceSchemaInstrumentMetadataFor mirrors metadata that is part of the
// official instrument registration, rather than inventing properties from the
// event name. The client connection socket is registered with PSI_FLAG_USER
// in MySQL, so its PROPERTIES column is the SET value "user".
func performanceSchemaInstrumentMetadataFor(name string) performanceSchemaInstrumentMetadata {
	switch {
	case strings.EqualFold(strings.TrimSpace(name), "wait/io/socket/sql/client_connection"):
		return performanceSchemaInstrumentMetadata{Properties: "user"}
	case strings.EqualFold(strings.TrimSpace(name), "memory/sql/THD::main_mem_root"):
		return performanceSchemaInstrumentMetadata{
			Properties:    "controlled_by_default",
			Flags:         "controlled",
			Documentation: "Main mem root used for e.g. the query arena.",
		}
	case strings.EqualFold(strings.TrimSpace(name), "statement/abstract/Query"):
		return performanceSchemaInstrumentMetadata{
			Properties:    "mutable",
			Documentation: "SQL query just received from the network. At this point, the real statement type is unknown, the type will be refined after SQL parsing.",
		}
	case strings.EqualFold(strings.TrimSpace(name), "statement/abstract/new_packet"):
		return performanceSchemaInstrumentMetadata{
			Properties:    "mutable",
			Documentation: "New packet just received from the network. At this point, the real command type is unknown, the type will be refined after reading the packet header.",
		}
	case strings.EqualFold(strings.TrimSpace(name), "statement/abstract/relay_log"):
		return performanceSchemaInstrumentMetadata{
			Properties:    "mutable",
			Documentation: "New event just read from the relay log. At this point, the real statement type is unknown, the type will be refined after parsing the event.",
		}
	}
	return performanceSchemaInstrumentMetadata{}
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupActorsSelect(query string) *SelectResult {
	columns := []string{"HOST", "USER", "ROLE", "ENABLED", "HISTORY"}
	e.performanceSchemaMu.RLock()
	keys := make([]performanceSchemaActorKey, 0, len(e.performanceSchemaActorRules))
	for key := range e.performanceSchemaActorRules {
		keys = append(keys, key)
	}
	settings := make(map[performanceSchemaActorKey]performanceSchemaActorSetting, len(e.performanceSchemaActorRules))
	for key, setting := range e.performanceSchemaActorRules {
		settings[key] = setting
	}
	e.performanceSchemaMu.RUnlock()
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Host != keys[j].Host {
			return keys[i].Host < keys[j].Host
		}
		if keys[i].User != keys[j].User {
			return keys[i].User < keys[j].User
		}
		return keys[i].Role < keys[j].Role
	})
	rows := make([][]interface{}, 0, len(keys))
	matcher, ok := performanceSchemaSetupActorMatcher(query)
	for _, key := range keys {
		if ok && !matcher(key) {
			continue
		}
		setting := settings[key]
		rows = append(rows, []interface{}{key.Host, key.User, key.Role, performanceSchemaYesNo(setting.Enabled), performanceSchemaYesNo(setting.History)})
	}
	return newInformationSchemaSelectResult("performance_schema.setup_actors", columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupObjectsSelect(query string) *SelectResult {
	columns := []string{"OBJECT_TYPE", "OBJECT_SCHEMA", "OBJECT_NAME", "ENABLED", "TIMED"}
	e.performanceSchemaMu.RLock()
	keys := make([]performanceSchemaObjectKey, 0, len(e.performanceSchemaObjects))
	for key := range e.performanceSchemaObjects {
		keys = append(keys, key)
	}
	e.performanceSchemaMu.RUnlock()
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].ObjectType != keys[j].ObjectType {
			return keys[i].ObjectType < keys[j].ObjectType
		}
		if keys[i].ObjectSchema != keys[j].ObjectSchema {
			return keys[i].ObjectSchema < keys[j].ObjectSchema
		}
		return keys[i].ObjectName < keys[j].ObjectName
	})
	rows := make([][]interface{}, 0, len(keys))
	e.performanceSchemaMu.RLock()
	for _, key := range keys {
		setting := e.performanceSchemaObjects[key]
		rows = append(rows, []interface{}{key.ObjectType, key.ObjectSchema, key.ObjectName, performanceSchemaYesNo(setting.Enabled), performanceSchemaYesNo(setting.Timed)})
	}
	e.performanceSchemaMu.RUnlock()
	return filterPerformanceSchemaSetupObjectRows(query, columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupTimersSelect(query string) *SelectResult {
	columns := []string{"NAME", "TIMER_NAME", "TIMER_FREQUENCY", "TIMER_RESOLUTION", "TIMER_OVERHEAD"}
	rows := [][]interface{}{
		{"CYCLE", "CYCLE", int64(0), int64(0), int64(0)},
		{"NANOSECOND", "NANOSECOND", int64(1000000000), int64(1), int64(0)},
		{"MICROSECOND", "MICROSECOND", int64(1000000), int64(1), int64(0)},
		{"MILLISECOND", "MILLISECOND", int64(1000), int64(1), int64(0)},
		{"TICK", "TICK", int64(0), int64(0), int64(0)},
	}
	return newInformationSchemaSelectResult("performance_schema.setup_timers", columns, filterPerformanceSchemaSetupRows(query, rows))
}

func filterPerformanceSchemaSetupObjectRows(query string, columns []string, rows [][]interface{}) *SelectResult {
	matcher, ok := performanceSchemaSetupObjectMatcher(query)
	if !ok {
		return newInformationSchemaSelectResult("performance_schema.setup_objects", columns, rows)
	}
	filtered := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		if len(row) >= 3 && matcher(fmt.Sprint(row[0]), fmt.Sprint(row[1]), fmt.Sprint(row[2])) {
			filtered = append(filtered, row)
		}
	}
	return newInformationSchemaSelectResult("performance_schema.setup_objects", columns, filtered)
}

func (e *XMySQLExecutor) performanceSchemaConsumerEnabled(name string) bool {
	e.performanceSchemaMu.RLock()
	setting, ok := e.performanceSchemaConsumers[strings.ToLower(name)]
	e.performanceSchemaMu.RUnlock()
	return !ok || setting.Enabled
}

// PerformanceSchemaConsumerEnabled exposes a read-only consumer gate to the
// protocol layer for command paths that own their result accounting, such as
// COM_STMT_EXECUTE. The SQL executor remains the source of truth for setup
// consumers; callers cannot mutate the setting through this method.
func (e *XMySQLExecutor) PerformanceSchemaConsumerEnabled(name string) bool {
	return e.performanceSchemaConsumerEnabled(name)
}

// performanceSchemaActorSettingForSession snapshots setup_actors when a
// foreground session is first observed. MySQL applies setup_actors changes to
// foreground threads created after the change; keeping the snapshot per
// session preserves that boundary instead of retroactively changing an
// existing thread. Internal statements without a session use the background
// thread default and remain instrumented and historical.
func (e *XMySQLExecutor) performanceSchemaActorSettingForSession(session server.MySQLServerSession) performanceSchemaActorSetting {
	if e == nil || session == nil {
		return performanceSchemaActorSetting{Enabled: true, History: true}
	}
	activeRoles := e.performanceSchemaActiveRolesForSession(session)
	e.performanceSchemaMu.Lock()
	defer e.performanceSchemaMu.Unlock()
	if e.performanceSchemaActorSessions == nil {
		e.performanceSchemaActorSessions = make(map[server.MySQLServerSession]performanceSchemaActorSetting)
	}
	if setting, ok := e.performanceSchemaActorSessions[session]; ok {
		return setting
	}
	setting := e.performanceSchemaActorSettingForIdentityLocked(sessionStringParam(session, "host"), sessionStringParam(session, "user"), activeRoles)
	e.performanceSchemaActorSessions[session] = setting
	return setting
}

// performanceSchemaActiveRolesForSession mirrors the role source used by
// INFORMATION_SCHEMA.ENABLED_ROLES. An explicitly stored active_roles slice,
// including an empty slice from SET ROLE NONE, is authoritative. When the
// session has not been initialized with that parameter yet, use the account's
// persisted default roles and mandatory roles instead of treating the session
// as role-less.
func (e *XMySQLExecutor) performanceSchemaActiveRolesForSession(session server.MySQLServerSession) []string {
	if e == nil || session == nil {
		return nil
	}
	if roles, ok := session.GetParamByName("active_roles").([]string); ok {
		return append([]string(nil), roles...)
	}
	file, err := e.accountFileForSession(&ExecutionContext{Session: session})
	if err != nil {
		return nil
	}
	account := sessionAccount(file, session)
	if account == nil {
		return nil
	}
	return e.addMandatoryRoles(file, append([]string(nil), account.DefaultRoles...))
}

// performanceSchemaThreadSettingForSession snapshots setup_threads when a
// foreground session is first observed. MySQL applies setup_threads changes
// to threads created after the change; keeping the snapshot per session avoids
// retroactively changing an existing foreground thread.
func (e *XMySQLExecutor) performanceSchemaThreadSettingForSession(session server.MySQLServerSession) performanceSchemaThreadSetting {
	if e == nil || session == nil {
		return performanceSchemaThreadSetting{Enabled: true, History: true}
	}
	e.performanceSchemaMu.Lock()
	defer e.performanceSchemaMu.Unlock()
	if e.performanceSchemaThreadSessions == nil {
		e.performanceSchemaThreadSessions = make(map[server.MySQLServerSession]performanceSchemaThreadSetting)
	}
	if setting, ok := e.performanceSchemaThreadSessions[session]; ok {
		return setting
	}
	setting := performanceSchemaThreadSetting{Enabled: true, History: true}
	if !e.performanceSchemaThreadClassLoaded("thread/sql/one_connection") {
		setting = performanceSchemaThreadSetting{Enabled: false, History: false}
	} else if configured, ok := e.performanceSchemaThreads["thread/sql/one_connection"]; ok {
		setting = configured
	}
	e.performanceSchemaThreadSessions[session] = setting
	return setting
}

// performanceSchemaStatementSettingForSession applies the two global
// Performance Schema consumer gates after the actor snapshot. The global gate
// suppresses all instrumented threads; the thread gate suppresses foreground
// and background thread instrumentation. Actor HISTORY remains independent so
// callers can still distinguish collection from historical retention.
func (e *XMySQLExecutor) performanceSchemaStatementSettingForSession(session server.MySQLServerSession) performanceSchemaActorSetting {
	setting := e.performanceSchemaActorSettingForSession(session)
	threadSetting := e.performanceSchemaThreadSettingForSession(session)
	setting.Enabled = setting.Enabled && threadSetting.Enabled
	setting.History = setting.History && threadSetting.History
	if !e.performanceSchemaInstrumentationConsumersEnabled() {
		setting.Enabled = false
	}
	return setting
}

func (e *XMySQLExecutor) performanceSchemaInstrumentationConsumersEnabled() bool {
	if e == nil {
		return true
	}
	return e.performanceSchemaConsumerEnabled("global_instrumentation") &&
		e.performanceSchemaConsumerEnabled("thread_instrumentation")
}

func (e *XMySQLExecutor) performanceSchemaErrorInstrumentEnabled() bool {
	if e == nil {
		return true
	}
	if !e.performanceSchemaInstrumentationConsumersEnabled() {
		return false
	}
	enabled, _ := e.performanceSchemaInstrumentSetting("error")
	return enabled
}

func (e *XMySQLExecutor) performanceSchemaMemoryInstrumentEnabled() bool {
	if e == nil {
		return true
	}
	if !e.performanceSchemaInstrumentationConsumersEnabled() {
		return false
	}
	enabled, _ := e.performanceSchemaInstrumentSetting("memory/sql/THD::main_mem_root")
	return enabled
}

func (e *XMySQLExecutor) performanceSchemaInstrumentSetting(name string) (bool, bool) {
	if !e.performanceSchemaInstrumentClassLoaded(name) {
		return false, false
	}
	e.performanceSchemaMu.RLock()
	setting, ok := e.performanceSchemaInstruments[strings.ToLower(name)]
	if !ok {
		for configuredName, configuredSetting := range e.performanceSchemaInstruments {
			if strings.EqualFold(configuredName, name) {
				setting, ok = configuredSetting, true
				break
			}
		}
	}
	e.performanceSchemaMu.RUnlock()
	if !ok {
		return true, true
	}
	return setting.Enabled, setting.Timed
}

func (e *XMySQLExecutor) performanceSchemaObservedWait(event string, wait time.Duration) (bool, time.Duration) {
	if e == nil {
		return true, wait
	}
	if !e.performanceSchemaInstrumentationConsumersEnabled() {
		return false, 0
	}
	enabled, timed := e.performanceSchemaInstrumentSetting(event)
	if !enabled {
		return false, 0
	}
	if !timed {
		return true, 0
	}
	return true, wait
}

func performanceSchemaRecordedWait(instrumented, timed bool, wait time.Duration) (bool, time.Duration) {
	if !instrumented {
		return false, 0
	}
	if !timed {
		return true, 0
	}
	return true, wait
}

func performanceSchemaYesNo(value bool) string {
	if value {
		return "YES"
	}
	return "NO"
}

func parsePerformanceSchemaMutation(query string) (performanceSchemaMutation, bool) {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return performanceSchemaMutation{}, false
	}
	switch stmt := parsed.AST.(type) {
	case *sqlparser.Insert:
		if !strings.EqualFold(stmt.Table.Qualifier.String(), "performance_schema") && !stmt.Table.Qualifier.IsEmpty() {
			return performanceSchemaMutation{}, false
		}
		if stmt.Table.Qualifier.IsEmpty() && !isPerformanceSchemaMutationTable(stmt.Table.Name.String()) {
			return performanceSchemaMutation{}, false
		}
		values, ok := stmt.Rows.(sqlparser.Values)
		if !ok || len(values) != 1 {
			return performanceSchemaMutation{}, false
		}
		items := make([]string, 0, len(values[0]))
		for _, value := range values[0] {
			items = append(items, sqlparser.String(value))
		}
		columns := make([]string, 0, len(stmt.Columns))
		for _, column := range stmt.Columns {
			columns = append(columns, sqlparser.String(column))
		}
		return performanceSchemaMutation{kind: "insert", table: strings.ToLower(stmt.Table.Name.String()), columns: strings.Join(columns, ","), values: strings.Join(items, ",")}, true
	case *sqlparser.Update:
		table, ok := optimizerCostTableFromExprs(stmt.TableExprs)
		if !ok || (!strings.EqualFold(table.Qualifier.String(), "performance_schema") && !table.Qualifier.IsEmpty()) {
			return performanceSchemaMutation{}, false
		}
		if table.Qualifier.IsEmpty() && !isPerformanceSchemaMutationTable(table.Name.String()) {
			return performanceSchemaMutation{}, false
		}
		assignments := make([]string, 0, len(stmt.Exprs))
		for _, assignment := range stmt.Exprs {
			assignments = append(assignments, sqlparser.String(assignment.Name)+" = "+sqlparser.String(assignment.Expr))
		}
		where := ""
		if stmt.Where != nil {
			where = sqlparser.String(stmt.Where.Expr)
		}
		return performanceSchemaMutation{kind: "update", table: strings.ToLower(table.Name.String()), assignments: strings.Join(assignments, ","), where: where}, true
	case *sqlparser.Delete:
		table, ok := optimizerCostTableFromExprs(stmt.TableExprs)
		if !ok || (!strings.EqualFold(table.Qualifier.String(), "performance_schema") && !table.Qualifier.IsEmpty()) {
			return performanceSchemaMutation{}, false
		}
		if table.Qualifier.IsEmpty() && !isPerformanceSchemaMutationTable(table.Name.String()) {
			return performanceSchemaMutation{}, false
		}
		where := ""
		if stmt.Where != nil {
			where = sqlparser.String(stmt.Where.Expr)
		}
		return performanceSchemaMutation{kind: "delete", table: strings.ToLower(table.Name.String()), where: where}, true
	default:
		return performanceSchemaMutation{}, false
	}
}

func isPerformanceSchemaMutationTable(name string) bool {
	switch strings.ToLower(strings.Trim(name, "` ")) {
	case "setup_consumers", "setup_instruments", "setup_actors", "setup_objects", "setup_threads", "setup_loggers", "setup_meters", "threads":
		return true
	default:
		return false
	}
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupActorsMutation(query string, sessions ...server.MySQLServerSession) (*Result, bool, error) {
	if mutation, ok := parsePerformanceSchemaMutation(query); ok && mutation.table == "setup_actors" && mutation.kind == "insert" {
		if len(sessions) > 0 && sessions[0] != nil {
			if err := e.checkTablePrivilege(&ExecutionContext{Session: sessions[0]}, "performance_schema", "setup_actors", "INSERT"); err != nil {
				return nil, true, err
			}
		}
		key, setting, err := parsePerformanceSchemaSetupActorInsert(mutation.columns, mutation.values)
		if err != nil {
			return nil, true, err
		}
		e.performanceSchemaMu.Lock()
		defer e.performanceSchemaMu.Unlock()
		if _, exists := e.performanceSchemaActorRules[key]; exists {
			return nil, true, fmt.Errorf("duplicate Performance Schema setup_actors row for %s/%s/%s", key.Host, key.User, key.Role)
		}
		if len(e.performanceSchemaActorRules) >= e.performanceSchemaSetupTableCapacity("performance_schema_setup_actors_size", 100) {
			return nil, true, fmt.Errorf("Performance Schema setup_actors has reached its maximum row count")
		}
		if e.performanceSchemaActorRules == nil {
			e.performanceSchemaActorRules = make(map[performanceSchemaActorKey]performanceSchemaActorSetting)
		}
		e.performanceSchemaActorRules[key] = setting
		return &Result{AffectedRows: 1, ResultType: common.RESULT_TYPE_QUERY, Message: "Performance Schema setup_actors row inserted"}, true, nil
	}
	if mutation, ok := parsePerformanceSchemaMutation(query); ok && mutation.table == "setup_actors" && mutation.kind == "delete" {
		if len(sessions) > 0 && sessions[0] != nil {
			if err := e.checkTablePrivilege(&ExecutionContext{Session: sessions[0]}, "performance_schema", "setup_actors", "DELETE"); err != nil {
				return nil, true, err
			}
		}
		matcher := func(performanceSchemaActorKey) bool { return true }
		if strings.TrimSpace(mutation.where) != "" {
			parsed, ok := performanceSchemaSetupActorMatcher(mutation.where)
			if !ok {
				return nil, true, fmt.Errorf("unsupported Performance Schema setup_actors WHERE clause %q", strings.TrimSpace(mutation.where))
			}
			matcher = parsed
		}
		e.performanceSchemaMu.Lock()
		defer e.performanceSchemaMu.Unlock()
		affected := 0
		for key := range e.performanceSchemaActorRules {
			if matcher(key) {
				delete(e.performanceSchemaActorRules, key)
				affected++
			}
		}
		return &Result{AffectedRows: affected, ResultType: common.RESULT_TYPE_QUERY, Message: fmt.Sprintf("Performance Schema setup_actors deleted, %d rows affected", affected)}, true, nil
	}
	return nil, false, nil
}

func parsePerformanceSchemaSetupActorInsert(columnList, valueList string) (performanceSchemaActorKey, performanceSchemaActorSetting, error) {
	columns := []string{"host", "user", "role", "enabled", "history"}
	if strings.TrimSpace(columnList) != "" {
		columns = splitTopLevelComma(columnList)
	}
	values := splitTopLevelComma(valueList)
	if len(columns) != len(values) || len(columns) != 5 {
		return performanceSchemaActorKey{}, performanceSchemaActorSetting{}, fmt.Errorf("Performance Schema setup_actors INSERT requires five columns and values")
	}
	fields := make(map[string]string, len(columns))
	for index, column := range columns {
		name := strings.ToLower(strings.Trim(strings.TrimSpace(column), "`"))
		switch name {
		case "host", "user", "role", "enabled", "history":
		default:
			return performanceSchemaActorKey{}, performanceSchemaActorSetting{}, fmt.Errorf("unsupported Performance Schema setup_actors column %q", column)
		}
		if _, exists := fields[name]; exists {
			return performanceSchemaActorKey{}, performanceSchemaActorSetting{}, fmt.Errorf("duplicate Performance Schema setup_actors column %q", column)
		}
		fields[name] = unquotePerformanceSchemaSetupValue(values[index])
	}
	key := performanceSchemaActorKey{Host: strings.TrimSpace(fields["host"]), User: strings.TrimSpace(fields["user"]), Role: strings.TrimSpace(fields["role"])}
	if key.Host == "" || key.User == "" || key.Role == "" {
		return performanceSchemaActorKey{}, performanceSchemaActorSetting{}, fmt.Errorf("Performance Schema setup_actors HOST, USER, and ROLE cannot be empty")
	}
	enabled, ok := performanceSchemaSetupBoolean(fields["enabled"])
	if !ok {
		return performanceSchemaActorKey{}, performanceSchemaActorSetting{}, fmt.Errorf("invalid Performance Schema setup_actors ENABLED value %q", fields["enabled"])
	}
	history, ok := performanceSchemaSetupBoolean(fields["history"])
	if !ok {
		return performanceSchemaActorKey{}, performanceSchemaActorSetting{}, fmt.Errorf("invalid Performance Schema setup_actors HISTORY value %q", fields["history"])
	}
	return key, performanceSchemaActorSetting{Enabled: enabled, History: history}, nil
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupObjectsMutation(query string, sessions ...server.MySQLServerSession) (*Result, bool, error) {
	if mutation, ok := parsePerformanceSchemaMutation(query); ok && mutation.table == "setup_objects" && mutation.kind == "insert" {
		if len(sessions) > 0 && sessions[0] != nil {
			if err := e.checkTablePrivilege(&ExecutionContext{Session: sessions[0]}, "performance_schema", "setup_objects", "INSERT"); err != nil {
				return nil, true, err
			}
		}
		key, setting, err := parsePerformanceSchemaSetupObjectInsert(mutation.columns, mutation.values)
		if err != nil {
			return nil, true, err
		}
		e.performanceSchemaMu.Lock()
		defer e.performanceSchemaMu.Unlock()
		if _, exists := e.performanceSchemaObjects[key]; exists {
			return nil, true, fmt.Errorf("duplicate Performance Schema setup_objects row for %s/%s/%s", key.ObjectType, key.ObjectSchema, key.ObjectName)
		}
		if len(e.performanceSchemaObjects) >= e.performanceSchemaSetupTableCapacity("performance_schema_setup_objects_size", 100) {
			return nil, true, fmt.Errorf("Performance Schema setup_objects has reached its maximum row count")
		}
		e.performanceSchemaObjects[key] = setting
		return &Result{AffectedRows: 1, ResultType: common.RESULT_TYPE_QUERY, Message: "Performance Schema setup_objects row inserted"}, true, nil
	}
	if mutation, ok := parsePerformanceSchemaMutation(query); ok && mutation.table == "setup_objects" && mutation.kind == "delete" {
		if len(sessions) > 0 && sessions[0] != nil {
			if err := e.checkTablePrivilege(&ExecutionContext{Session: sessions[0]}, "performance_schema", "setup_objects", "DELETE"); err != nil {
				return nil, true, err
			}
		}
		matcher := func(string, string, string) bool { return true }
		if strings.TrimSpace(mutation.where) != "" {
			parsed, ok := performanceSchemaSetupObjectMatcher(mutation.where)
			if !ok {
				return nil, true, fmt.Errorf("unsupported Performance Schema setup_objects WHERE clause %q", strings.TrimSpace(mutation.where))
			}
			matcher = parsed
		}
		e.performanceSchemaMu.Lock()
		defer e.performanceSchemaMu.Unlock()
		affected := 0
		for key := range e.performanceSchemaObjects {
			if matcher(key.ObjectType, key.ObjectSchema, key.ObjectName) {
				delete(e.performanceSchemaObjects, key)
				affected++
			}
		}
		return &Result{AffectedRows: affected, ResultType: common.RESULT_TYPE_QUERY, Message: fmt.Sprintf("Performance Schema setup_objects deleted, %d rows affected", affected)}, true, nil
	}
	return nil, false, nil
}

func parsePerformanceSchemaSetupObjectInsert(columnList, valueList string) (performanceSchemaObjectKey, performanceSchemaSetupSetting, error) {
	columns := []string{"object_type", "object_schema", "object_name", "enabled", "timed"}
	if strings.TrimSpace(columnList) != "" {
		columns = splitTopLevelComma(columnList)
	}
	values := splitTopLevelComma(valueList)
	if len(columns) != len(values) || len(columns) != 5 {
		return performanceSchemaObjectKey{}, performanceSchemaSetupSetting{}, fmt.Errorf("Performance Schema setup_objects INSERT requires five columns and values")
	}
	fields := make(map[string]string, len(columns))
	for index, column := range columns {
		name := strings.ToLower(strings.Trim(strings.TrimSpace(column), "`"))
		switch name {
		case "object_type", "object_schema", "object_name", "enabled", "timed":
		default:
			return performanceSchemaObjectKey{}, performanceSchemaSetupSetting{}, fmt.Errorf("unsupported Performance Schema setup_objects column %q", column)
		}
		if _, exists := fields[name]; exists {
			return performanceSchemaObjectKey{}, performanceSchemaSetupSetting{}, fmt.Errorf("duplicate Performance Schema setup_objects column %q", column)
		}
		fields[name] = unquotePerformanceSchemaSetupValue(values[index])
	}
	objectType := strings.ToUpper(strings.TrimSpace(fields["object_type"]))
	switch objectType {
	case "EVENT", "FUNCTION", "PROCEDURE", "TABLE", "TRIGGER":
	default:
		return performanceSchemaObjectKey{}, performanceSchemaSetupSetting{}, fmt.Errorf("invalid Performance Schema setup_objects OBJECT_TYPE %q", fields["object_type"])
	}
	objectSchema := strings.TrimSpace(fields["object_schema"])
	objectName := strings.TrimSpace(fields["object_name"])
	if objectSchema == "" || objectName == "" {
		return performanceSchemaObjectKey{}, performanceSchemaSetupSetting{}, fmt.Errorf("Performance Schema setup_objects schema and name cannot be empty")
	}
	enabled, ok := performanceSchemaSetupBoolean(fields["enabled"])
	if !ok {
		return performanceSchemaObjectKey{}, performanceSchemaSetupSetting{}, fmt.Errorf("invalid Performance Schema setup_objects ENABLED value %q", fields["enabled"])
	}
	timed, ok := performanceSchemaSetupBoolean(fields["timed"])
	if !ok {
		return performanceSchemaObjectKey{}, performanceSchemaSetupSetting{}, fmt.Errorf("invalid Performance Schema setup_objects TIMED value %q", fields["timed"])
	}
	return performanceSchemaObjectKey{ObjectType: objectType, ObjectSchema: objectSchema, ObjectName: objectName}, performanceSchemaSetupSetting{Enabled: enabled, Timed: timed}, nil
}

func unquotePerformanceSchemaSetupValue(raw string) string {
	value := strings.TrimSpace(raw)
	if len(value) >= 2 && ((value[0] == '\'' && value[len(value)-1] == '\'') || (value[0] == '"' && value[len(value)-1] == '"')) {
		value = value[1 : len(value)-1]
	}
	return strings.ReplaceAll(value, "\\'", "'")
}

func (e *XMySQLExecutor) executePerformanceSchemaThreadsUpdate(query string, sessions ...server.MySQLServerSession) (*Result, bool, error) {
	mutation, matched := parsePerformanceSchemaMutation(query)
	if !matched || mutation.kind != "update" || mutation.table != "threads" {
		return nil, false, nil
	}
	if len(sessions) > 0 && sessions[0] != nil {
		if err := e.checkTablePrivilege(&ExecutionContext{Session: sessions[0]}, "performance_schema", "threads", "UPDATE"); err != nil {
			return nil, true, err
		}
	}
	threadID, found := informationSchemaUint64Filter("select 1 from dual where "+mutation.where, "thread_id")
	if !found {
		return nil, true, fmt.Errorf("unsupported Performance Schema threads WHERE clause %q", strings.TrimSpace(mutation.where))
	}
	updates := make(map[string]bool)
	for _, assignment := range splitTopLevelComma(mutation.assignments) {
		parts := strings.SplitN(assignment, "=", 2)
		if len(parts) != 2 {
			return nil, true, fmt.Errorf("unsupported Performance Schema threads assignment %q", strings.TrimSpace(assignment))
		}
		column := strings.ToLower(strings.Trim(strings.TrimSpace(parts[0]), "`"))
		if column != "instrumented" && column != "history" {
			return nil, true, fmt.Errorf("unsupported Performance Schema threads assignment %q", strings.TrimSpace(assignment))
		}
		value, ok := performanceSchemaSetupBoolean(parts[1])
		if !ok {
			return nil, true, fmt.Errorf("invalid Performance Schema threads boolean %q", strings.TrimSpace(parts[1]))
		}
		updates[column] = value
	}

	e.performanceSchemaMu.Lock()
	defer e.performanceSchemaMu.Unlock()
	if threadID == 1 {
		setting := e.performanceSchemaMainThreadSetting
		if value, exists := updates["instrumented"]; exists {
			setting.Enabled = value
		}
		if value, exists := updates["history"]; exists {
			setting.History = value
		}
		e.performanceSchemaMainThreadSetting = setting
		return &Result{
			AffectedRows: 1,
			ResultType:   common.RESULT_TYPE_QUERY,
			Message:      "Performance Schema thread updated, 1 rows affected",
		}, true, nil
	}
	if e.performanceSchemaActorSessions == nil {
		e.performanceSchemaActorSessions = make(map[server.MySQLServerSession]performanceSchemaActorSetting)
	}
	affected := 0
	for _, session := range e.performanceSchemaSessions(nil) {
		if session == nil || uint64(sessionConnectionID(session)) != threadID {
			continue
		}
		setting, exists := e.performanceSchemaActorSessions[session]
		if !exists {
			setting = e.performanceSchemaActors
		}
		if value, exists := updates["instrumented"]; exists {
			setting.Enabled = value
		}
		if value, exists := updates["history"]; exists {
			setting.History = value
		}
		e.performanceSchemaActorSessions[session] = setting
		affected++
	}
	return &Result{AffectedRows: affected, ResultType: common.RESULT_TYPE_QUERY, Message: fmt.Sprintf("Performance Schema thread updated, %d rows affected", affected)}, true, nil
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupUpdate(query string, sessions ...server.MySQLServerSession) (*Result, bool, error) {
	mutation, matched := parsePerformanceSchemaMutation(query)
	if !matched || mutation.kind != "update" {
		return nil, false, nil
	}
	if len(sessions) > 0 && sessions[0] != nil {
		if err := e.checkTablePrivilege(&ExecutionContext{Session: sessions[0]}, "performance_schema", mutation.table, "UPDATE"); err != nil {
			return nil, true, err
		}
	}
	if strings.EqualFold(mutation.table, "setup_loggers") || strings.EqualFold(mutation.table, "setup_meters") {
		return e.executePerformanceSchemaTelemetrySetupUpdate(mutation.table, mutation.assignments, mutation.where)
	}

	setupTable := strings.ToLower(mutation.table)
	updates := make(map[string]bool)
	for _, assignment := range splitTopLevelComma(mutation.assignments) {
		parts := strings.SplitN(assignment, "=", 2)
		if len(parts) != 2 {
			return nil, true, fmt.Errorf("unsupported Performance Schema setup assignment %q", strings.TrimSpace(assignment))
		}
		column := strings.ToLower(strings.Trim(strings.TrimSpace(parts[0]), "`"))
		value, ok := performanceSchemaSetupBoolean(parts[1])
		allowed := false
		switch setupTable {
		case "setup_consumers":
			allowed = column == "enabled"
		case "setup_instruments", "setup_objects":
			allowed = column == "enabled" || column == "timed"
		case "setup_actors", "setup_threads":
			allowed = column == "enabled" || column == "history"
		}
		if !ok || !allowed {
			return nil, true, fmt.Errorf("unsupported Performance Schema setup assignment %q", strings.TrimSpace(assignment))
		}
		updates[column] = value
	}

	var nameMatches func(string) bool
	var actorMatches func(performanceSchemaActorKey) bool
	var objectMatches func(string, string, string) bool
	var ok bool
	if strings.EqualFold(mutation.table, "setup_actors") {
		actorMatches, ok = performanceSchemaSetupActorMatcher(mutation.where)
	} else if strings.EqualFold(mutation.table, "setup_objects") {
		objectMatches, ok = performanceSchemaSetupObjectMatcher(mutation.where)
	} else {
		nameMatches, ok = performanceSchemaSetupNameMatcher(mutation.where)
	}
	if !ok {
		return nil, true, fmt.Errorf("unsupported Performance Schema setup WHERE clause %q", strings.TrimSpace(mutation.where))
	}

	e.performanceSchemaMu.Lock()
	affected := 0
	switch strings.ToLower(mutation.table) {
	case "setup_consumers":
		for name, setting := range e.performanceSchemaConsumers {
			if !nameMatches(name) {
				continue
			}
			if value, exists := updates["enabled"]; exists {
				setting.Enabled = value
			}
			if value, exists := updates["timed"]; exists {
				setting.Timed = value
			}
			e.performanceSchemaConsumers[name] = setting
			affected++
		}
	case "setup_instruments":
		for name, setting := range e.performanceSchemaInstruments {
			if !nameMatches(name) {
				continue
			}
			if value, exists := updates["enabled"]; exists {
				setting.Enabled = value
			}
			if value, exists := updates["timed"]; exists && !setting.TimedNullable {
				setting.Timed = value
			}
			e.performanceSchemaInstruments[name] = setting
			if e.metricsRecorder != nil {
				e.metricsRecorder.SetInstrument(name, setting.Enabled, setting.Timed)
			}
			affected++
		}
	case "setup_objects":
		for key, setting := range e.performanceSchemaObjects {
			if !objectMatches(key.ObjectType, key.ObjectSchema, key.ObjectName) {
				continue
			}
			if value, exists := updates["enabled"]; exists {
				setting.Enabled = value
			}
			if value, exists := updates["timed"]; exists {
				setting.Timed = value
			}
			e.performanceSchemaObjects[key] = setting
			affected++
		}
	case "setup_actors":
		for key, setting := range e.performanceSchemaActorRules {
			if !actorMatches(key) {
				continue
			}
			if value, exists := updates["enabled"]; exists {
				setting.Enabled = value
			}
			if value, exists := updates["history"]; exists {
				setting.History = value
			}
			e.performanceSchemaActorRules[key] = setting
			if key == (performanceSchemaActorKey{Host: "%", User: "%", Role: "%"}) {
				e.performanceSchemaActors = setting
			}
			affected++
		}
	case "setup_threads":
		for name, setting := range e.performanceSchemaThreads {
			if !nameMatches(name) {
				continue
			}
			if value, exists := updates["enabled"]; exists {
				setting.Enabled = value
			}
			if value, exists := updates["history"]; exists {
				setting.History = value
			}
			e.performanceSchemaThreads[name] = setting
			affected++
		}
	}
	e.performanceSchemaMu.Unlock()
	e.syncPerformanceSchemaWaitInstrumentation()
	return &Result{AffectedRows: affected, ResultType: common.RESULT_TYPE_QUERY, Message: fmt.Sprintf("Performance Schema setup updated, %d rows affected", affected)}, true, nil
}

func performanceSchemaSetupActorMatcher(where string) (func(performanceSchemaActorKey) bool, bool) {
	predicates := make(map[string][]performanceSchemaSetupPredicate)
	for _, column := range []string{"host", "user", "role"} {
		if parsed, ok := parsePerformanceSchemaSetupPredicates(where, column); ok {
			predicates[column] = parsed
		}
	}
	if len(predicates) == 0 {
		return nil, false
	}
	return func(key performanceSchemaActorKey) bool {
		values := map[string]string{"host": key.Host, "user": key.User, "role": key.Role}
		for column, columnPredicates := range predicates {
			if !performanceSchemaSetupPredicatesMatch(columnPredicates, values[column]) {
				return false
			}
		}
		return true
	}, true
}

func performanceSchemaSetupBoolean(raw string) (bool, bool) {
	value := strings.ToUpper(strings.Trim(strings.TrimSpace(raw), "'\"`"))
	switch value {
	case "YES", "ON", "1":
		return true, true
	case "NO", "OFF", "0":
		return false, true
	default:
		return false, false
	}
}

func performanceSchemaSetupNameMatcher(where string) (func(string) bool, bool) {
	predicates, ok := parsePerformanceSchemaSetupPredicates(where, "name")
	if !ok {
		return nil, false
	}
	return func(name string) bool {
		return performanceSchemaSetupPredicatesMatch(predicates, name)
	}, true
}

func performanceSchemaSetupObjectMatcher(where string) (func(string, string, string) bool, bool) {
	predicates := make(map[string][]performanceSchemaSetupPredicate)
	for _, column := range []string{"object_type", "object_schema", "object_name"} {
		if parsed, ok := parsePerformanceSchemaSetupPredicates(where, column); ok {
			predicates[column] = parsed
		}
	}
	if len(predicates) == 0 {
		return nil, false
	}
	return func(objectType, objectSchema, objectName string) bool {
		values := map[string]string{
			"object_type":   objectType,
			"object_schema": objectSchema,
			"object_name":   objectName,
		}
		for column, columnPredicates := range predicates {
			if !performanceSchemaSetupPredicatesMatch(columnPredicates, values[column]) {
				return false
			}
		}
		return true
	}, true
}

func parsePerformanceSchemaSetupPredicates(where, column string) ([]performanceSchemaSetupPredicate, bool) {
	var expr sqlparser.Expr
	if parsedExpr, err := metadataPredicateFromQuery(where); err == nil && parsedExpr != nil {
		expr = parsedExpr
	} else {
		parsed, err := sqlparser.Parse("select 1 from dual where " + strings.TrimSpace(where))
		if err != nil {
			return nil, false
		}
		selectStmt, ok := parsed.(*sqlparser.Select)
		if !ok || selectStmt.Where == nil {
			return nil, false
		}
		expr = selectStmt.Where.Expr
	}
	predicates := make([]performanceSchemaSetupPredicate, 0)
	_ = sqlparser.Walk(func(node sqlparser.SQLNode) (bool, error) {
		if isExpr, ok := node.(*sqlparser.IsExpr); ok {
			if col, colOK := isExpr.Expr.(*sqlparser.ColName); colOK && strings.EqualFold(col.Name.String(), column) {
				isNull := strings.EqualFold(strings.TrimSpace(isExpr.Operator), sqlparser.IsNullStr)
				predicates = append(predicates, performanceSchemaSetupPredicate{nullTest: &isNull})
			}
			return true, nil
		}
		comparison, ok := node.(*sqlparser.ComparisonExpr)
		if !ok || (comparison.Operator != sqlparser.EqualStr && !strings.EqualFold(comparison.Operator, sqlparser.LikeStr) && comparison.Operator != sqlparser.InStr && comparison.Operator != sqlparser.NotInStr) {
			return true, nil
		}
		col, colOK := comparison.Left.(*sqlparser.ColName)
		if !colOK || !strings.EqualFold(col.Name.String(), column) {
			return true, nil
		}
		values := make([]string, 0, 1)
		if tuple, tupleOK := comparison.Right.(sqlparser.ValTuple); tupleOK {
			for _, item := range tuple {
				if literal, literalOK := item.(*sqlparser.SQLVal); literalOK {
					values = append(values, unquotePerformanceSchemaSetupValue(string(literal.Val)))
				}
			}
		} else if literal, literalOK := comparison.Right.(*sqlparser.SQLVal); literalOK {
			values = append(values, unquotePerformanceSchemaSetupValue(string(literal.Val)))
		}
		if len(values) > 0 {
			predicates = append(predicates, performanceSchemaSetupPredicate{operator: strings.ToLower(comparison.Operator), values: values})
		}
		return true, nil
	}, expr)
	return predicates, len(predicates) > 0
}

func performanceSchemaSetupPredicatesMatch(predicates []performanceSchemaSetupPredicate, actual string) bool {
	for _, predicate := range predicates {
		if predicate.nullTest != nil {
			// setup_* identity columns are non-NULL. IS NULL matches no row;
			// IS NOT NULL matches every row.
			if *predicate.nullTest {
				return false
			}
			continue
		}
		switch predicate.operator {
		case "=":
			if len(predicate.values) != 1 || !strings.EqualFold(actual, predicate.values[0]) {
				return false
			}
		case "like":
			if len(predicate.values) != 1 || !performanceSchemaSQLLike(predicate.values[0], actual) {
				return false
			}
		case "in":
			matched := false
			for _, value := range predicate.values {
				if strings.EqualFold(actual, value) {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
		case "not in":
			for _, value := range predicate.values {
				if strings.EqualFold(actual, value) {
					return false
				}
			}
		default:
			return false
		}
	}
	return true
}

func performanceSchemaSQLLike(pattern, value string) bool {
	pattern = strings.ToLower(pattern)
	value = strings.ToLower(value)
	var match func(int, int) bool
	match = func(patternIndex, valueIndex int) bool {
		if patternIndex == len(pattern) {
			return valueIndex == len(value)
		}
		if pattern[patternIndex] == '%' {
			return match(patternIndex+1, valueIndex) || (valueIndex < len(value) && match(patternIndex, valueIndex+1))
		}
		if valueIndex == len(value) {
			return false
		}
		return (pattern[patternIndex] == '_' || pattern[patternIndex] == value[valueIndex]) && match(patternIndex+1, valueIndex+1)
	}
	return match(0, 0)
}

func filterPerformanceSchemaSetupRows(query string, rows [][]interface{}) [][]interface{} {
	matcher, ok := performanceSchemaSetupNameMatcher(query)
	if !ok {
		return rows
	}
	filtered := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		if len(row) > 0 && matcher(fmt.Sprint(row[0])) {
			filtered = append(filtered, row)
		}
	}
	return filtered
}

func (e *XMySQLExecutor) executePerformanceSchemaVariablesSelect(name string, queries ...string) *SelectResult {
	defaults := []string{"VARIABLE_NAME", "VARIABLE_VALUE"}
	columns := defaults
	if len(queries) > 0 {
		columns = requestedInformationSchemaColumns(queries[0], defaults)
	}
	rows := make([][]interface{}, 0)
	if e != nil && e.storageManager != nil && e.storageManager.GetSystemVariablesManager() != nil && strings.Contains(strings.ToLower(name), "global_variables") {
		values := e.storageManager.GetSystemVariablesManager().ListVariables("", manager.GlobalScope)
		names := make([]string, 0, len(values))
		for variableName := range values {
			names = append(names, variableName)
		}
		sort.Strings(names)
		for _, variableName := range names {
			rows = append(rows, []interface{}{variableName, fmt.Sprint(values[variableName])})
		}
	} else {
		rows = [][]interface{}{
			{"max_connections", "151"},
			{"autocommit", "ON"},
			{"character_set_client", "utf8mb4"},
			{"character_set_connection", "utf8mb4"},
			{"character_set_results", "utf8mb4"},
			{"collation_connection", "utf8mb4_0900_ai_ci"},
			{"transaction_isolation", "REPEATABLE-READ"},
		}
	}
	if len(queries) > 0 {
		rows = filterPerformanceSchemaVariableRows(queries[0], rows)
	}
	projected := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		if len(row) < 2 {
			continue
		}
		projected = append(projected, projectInformationSchemaRow(columns, map[string]interface{}{
			"VARIABLE_NAME": row[0], "VARIABLE_VALUE": row[1],
		}))
	}
	return newInformationSchemaSelectResult(name, columns, projected)
}

func (e *XMySQLExecutor) executePerformanceSchemaSessionVariablesSelect(name, query string, session server.MySQLServerSession) *SelectResult {
	defaults := []string{"VARIABLE_NAME", "VARIABLE_VALUE"}
	columns := requestedInformationSchemaColumns(query, defaults)
	rows := filterPerformanceSchemaVariableRows(query, e.performanceSchemaSessionVariableRows(session))
	projected := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		if len(row) < 2 {
			continue
		}
		projected = append(projected, projectInformationSchemaRow(columns, map[string]interface{}{
			"VARIABLE_NAME": row[0], "VARIABLE_VALUE": row[1],
		}))
	}
	return newInformationSchemaSelectResult(name, columns, projected)
}

func filterPerformanceSchemaVariableRows(query string, rows [][]interface{}) [][]interface{} {
	filtered := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		if len(row) > 0 && performanceSchemaSummaryFilterMatches(query, "variable_name", fmt.Sprint(row[0])) {
			filtered = append(filtered, row)
		}
	}
	expr, err := metadataPredicateFromQuery(query)
	variableNamePredicate := false
	if err == nil && expr != nil {
		for _, column := range predicateASTColumns(expr) {
			if strings.EqualFold(column, "variable_name") {
				variableNamePredicate = true
				break
			}
		}
	}
	if len(filtered) == 0 && !variableNamePredicate {
		return rows
	}
	return filtered
}

func (e *XMySQLExecutor) executePerformanceSchemaStatusSelect(name, query string, current ...server.MySQLServerSession) *SelectResult {
	queryCount := "0"
	if e != nil && e.metricsRecorder != nil {
		for _, line := range strings.Split(e.metricsRecorder.PrometheusText(), "\n") {
			if strings.HasPrefix(line, "xmysql_queries_total{") {
				queryCount = strings.TrimSpace(line[strings.LastIndex(line, "} ")+2:])
				break
			}
		}
	}
	columns := []string{"VARIABLE_NAME", "VARIABLE_VALUE"}
	if query != "" {
		columns = requestedInformationSchemaColumns(query, columns)
	}
	threadsConnected := "0"
	threadsRunning := "0"
	connections := "0"
	abortedConnections := "0"
	questions := int64(0)
	commandCounts := make(map[string]int64)
	if e != nil && e.metricsRecorder != nil {
		var total int64
		for _, account := range e.metricsRecorder.ConnectionTotals() {
			total += account.TotalConnections
		}
		connections = strconv.FormatInt(total, 10)
		abortedConnections = strconv.FormatInt(e.metricsRecorder.AuthenticationFailuresTotal(), 10)
		if !strings.HasSuffix(name, "session_status") {
			for statementType, count := range e.metricsRecorder.QueryTotals() {
				questions += count
				if variableName := performanceSchemaCommandStatusVariable(statementType); variableName != "" {
					commandCounts[variableName] += count
				}
			}
		}
	}
	if strings.HasSuffix(name, "session_status") {
		if len(current) > 0 && current[0] != nil {
			threadsConnected = "1"
			threadID, _, _ := performanceSchemaSessionIdentity(current[0])
			if e != nil && e.metricsRecorder != nil {
				count := int64(0)
				for _, event := range e.metricsRecorder.StatementSummary() {
					if event.ThreadID == threadID {
						count += event.Count
						questions += event.Count
						if variableName := performanceSchemaCommandStatusVariable(event.StatementType); variableName != "" {
							commandCounts[variableName] += event.Count
						}
					}
				}
				queryCount = strconv.FormatInt(count, 10)
			}
			for _, event := range e.activeStatementEvents() {
				if event.ThreadID == threadID {
					threadsRunning = "1"
					break
				}
			}
		}
	} else {
		if e != nil {
			var currentSession server.MySQLServerSession
			if len(current) > 0 {
				currentSession = current[0]
			}
			threadsConnected = strconv.Itoa(len(e.performanceSchemaSessions(currentSession)))
			threadsRunning = strconv.Itoa(len(e.activeStatementEvents()))
		}
	}
	connectAttrsLost := int64(0)
	connectAttrsLongestSeen := int64(0)
	metadataLockLost := int64(0)
	accountsLost := int64(0)
	hostsLost := int64(0)
	usersLost := int64(0)
	preparedStatementsLost := int64(0)
	threadInstancesLost := int64(0)
	fileInstancesLost := int64(0)
	fileHandlesLost := int64(0)
	socketInstancesLost := int64(0)
	programLost := int64(0)
	tableLockStatLost := int64(0)
	indexStatLost := int64(0)
	digestLost := int64(0)
	statementClassesLost := int64(0)
	stageClassesLost := int64(0)
	fileClassesLost := int64(0)
	socketClassesLost := int64(0)
	memoryClassesLost := int64(0)
	threadClassesLost := int64(0)
	mutexClassesLost := int64(0)
	condClassesLost := int64(0)
	rwlockClassesLost := int64(0)
	meterClassesLost := int64(0)
	metricClassesLost := int64(0)
	tableHandlesLost := int64(0)
	tableInstancesLost := int64(0)
	mutexInstancesLost := int64(0)
	condInstancesLost := int64(0)
	rwlockInstancesLost := int64(0)
	nestedStatementLost := int64(0)
	if e != nil {
		e.refreshPerformanceSchemaFileHandleLost()
		connectAttrsLost = e.performanceSchemaSessionConnectAttrsLost.Load()
		connectAttrsLongestSeen = e.performanceSchemaSessionConnectAttrsLongestSeen.Load()
		metadataLockLost = e.performanceSchemaMetadataLockLost.Load()
		accountsLost = e.performanceSchemaAccountsLost.Load()
		hostsLost = e.performanceSchemaHostsLost.Load()
		usersLost = e.performanceSchemaUsersLost.Load()
		preparedStatementsLost = e.performanceSchemaPreparedStatementsLost.Load()
		threadInstancesLost = e.performanceSchemaThreadInstancesLost.Load()
		fileInstancesLost = e.performanceSchemaFileInstancesLost.Load()
		fileHandlesLost = e.performanceSchemaFileHandlesLost.Load()
		socketInstancesLost = e.performanceSchemaSocketInstancesLost.Load()
		programLost = e.performanceSchemaProgramLost.Load()
		tableLockStatLost = e.performanceSchemaTableLockStatLost.Load()
		indexStatLost = e.performanceSchemaIndexStatLost.Load()
		digestLost = e.performanceSchemaDigestLost.Load()
		statementClassesLost = e.performanceSchemaStatementClassesLost()
		stageClassesLost = e.performanceSchemaInstrumentClassLost("performance_schema_max_stage_classes", performanceSchemaStageInstrumentNames)
		fileClassesLost = e.performanceSchemaInstrumentClassLost("performance_schema_max_file_classes", performanceSchemaFileInstrumentNames)
		socketClassesLost = e.performanceSchemaInstrumentClassLost("performance_schema_max_socket_classes", performanceSchemaSocketInstrumentNames)
		memoryClassesLost = e.performanceSchemaInstrumentClassLost("performance_schema_max_memory_classes", performanceSchemaMemoryInstrumentNames)
		threadClassesLost = e.performanceSchemaThreadClassesLost()
		mutexClassesLost = e.performanceSchemaInstrumentClassLost("performance_schema_max_mutex_classes", performanceSchemaMutexInstrumentNames)
		condClassesLost = e.performanceSchemaInstrumentClassLost("performance_schema_max_cond_classes", performanceSchemaConditionInstrumentNames)
		rwlockClassesLost = e.performanceSchemaInstrumentClassLost("performance_schema_max_rwlock_classes", performanceSchemaRWLockInstrumentNames)
		meterClassesLost = e.performanceSchemaMeterClassesLost()
		metricClassesLost = e.performanceSchemaMetricClassesLost()
		tableHandlesLost = e.performanceSchemaTableHandlesLost.Load()
		e.refreshPerformanceSchemaTableInstancesLost()
		tableInstancesLost = e.performanceSchemaTableInstancesLost.Load()
		e.refreshPerformanceSchemaMutexInstancesLost()
		mutexInstancesLost = e.performanceSchemaMutexInstancesLost.Load()
		e.refreshPerformanceSchemaConditionInstancesLost()
		condInstancesLost = e.performanceSchemaCondInstancesLost.Load()
		e.refreshPerformanceSchemaRWLockInstancesLost()
		rwlockInstancesLost = e.performanceSchemaRWLockInstancesLost.Load()
		nestedStatementLost = e.performanceSchemaNestedStatementLost.Load()
	}
	rows := [][]interface{}{
		{"Threads_connected", threadsConnected},
		{"Threads_running", threadsRunning},
		{"Connections", connections},
		{"Aborted_connects", abortedConnections},
		{"Questions", strconv.FormatInt(questions, 10)},
		{"Queries", queryCount},
		{"Uptime", e.performanceSchemaUptimeSeconds()},
		{"Performance_schema_session_connect_attrs_longest_seen", strconv.FormatInt(connectAttrsLongestSeen, 10)},
		{"Performance_schema_session_connect_attrs_lost", strconv.FormatInt(connectAttrsLost, 10)},
		{"Performance_schema_metadata_lock_lost", strconv.FormatInt(metadataLockLost, 10)},
		{"Performance_schema_accounts_lost", strconv.FormatInt(accountsLost, 10)},
		{"Performance_schema_hosts_lost", strconv.FormatInt(hostsLost, 10)},
		{"Performance_schema_users_lost", strconv.FormatInt(usersLost, 10)},
		{"Performance_schema_prepared_statements_lost", strconv.FormatInt(preparedStatementsLost, 10)},
		{"Performance_schema_thread_instances_lost", strconv.FormatInt(threadInstancesLost, 10)},
		{"Performance_schema_file_instances_lost", strconv.FormatInt(fileInstancesLost, 10)},
		{"Performance_schema_file_handles_lost", strconv.FormatInt(fileHandlesLost, 10)},
		{"Performance_schema_socket_instances_lost", strconv.FormatInt(socketInstancesLost, 10)},
		{"Performance_schema_program_lost", strconv.FormatInt(programLost, 10)},
		{"Performance_schema_table_lock_stat_lost", strconv.FormatInt(tableLockStatLost, 10)},
		{"Performance_schema_index_stat_lost", strconv.FormatInt(indexStatLost, 10)},
		{"Performance_schema_digest_lost", strconv.FormatInt(digestLost, 10)},
		{"Performance_schema_statement_classes_lost", strconv.FormatInt(statementClassesLost, 10)},
		{"Performance_schema_stage_classes_lost", strconv.FormatInt(stageClassesLost, 10)},
		{"Performance_schema_file_classes_lost", strconv.FormatInt(fileClassesLost, 10)},
		{"Performance_schema_socket_classes_lost", strconv.FormatInt(socketClassesLost, 10)},
		{"Performance_schema_memory_classes_lost", strconv.FormatInt(memoryClassesLost, 10)},
		{"Performance_schema_thread_classes_lost", strconv.FormatInt(threadClassesLost, 10)},
		{"Performance_schema_mutex_classes_lost", strconv.FormatInt(mutexClassesLost, 10)},
		{"Performance_schema_cond_classes_lost", strconv.FormatInt(condClassesLost, 10)},
		{"Performance_schema_rwlock_classes_lost", strconv.FormatInt(rwlockClassesLost, 10)},
		{"Performance_schema_meter_lost", strconv.FormatInt(meterClassesLost, 10)},
		{"Performance_schema_metric_lost", strconv.FormatInt(metricClassesLost, 10)},
		{"Performance_schema_table_handles_lost", strconv.FormatInt(tableHandlesLost, 10)},
		{"Performance_schema_table_instances_lost", strconv.FormatInt(tableInstancesLost, 10)},
		{"Performance_schema_mutex_instances_lost", strconv.FormatInt(mutexInstancesLost, 10)},
		{"Performance_schema_cond_instances_lost", strconv.FormatInt(condInstancesLost, 10)},
		{"Performance_schema_rwlock_instances_lost", strconv.FormatInt(rwlockInstancesLost, 10)},
		{"Performance_schema_nested_statement_lost", strconv.FormatInt(nestedStatementLost, 10)},
	}
	for _, variableName := range []string{
		"Performance_schema_locker_lost",
		"Performance_schema_logger_lost",
	} {
		rows = append(rows, []interface{}{variableName, "0"})
	}
	for _, variableName := range []string{
		"Com_select", "Com_insert", "Com_update", "Com_delete", "Com_begin", "Com_commit", "Com_rollback", "Com_show",
		"Com_replace", "Com_truncate", "Com_set_option", "Com_flush", "Com_call_procedure",
		"Com_change_db", "Com_explain", "Com_describe", "Com_analyze", "Com_savepoint", "Com_grant", "Com_revoke",
		"Com_lock_tables", "Com_unlock_tables", "Com_kill", "Com_reset",
		"Com_stmt_prepare", "Com_stmt_execute", "Com_stmt_close", "Com_stmt_reset",
		"Com_stmt_send_long_data", "Com_stmt_fetch",
	} {
		rows = append(rows, []interface{}{variableName, strconv.FormatInt(commandCounts[variableName], 10)})
	}
	if query != "" {
		rows = filterPerformanceSchemaVariableRows(query, rows)
	}
	projected := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		if len(row) < 2 {
			continue
		}
		projected = append(projected, projectInformationSchemaRow(columns, map[string]interface{}{
			"VARIABLE_NAME":  row[0],
			"VARIABLE_VALUE": row[1],
		}))
	}
	return newInformationSchemaSelectResult(name, columns, projected)
}

func performanceSchemaCommandStatusVariable(statementType string) string {
	switch strings.ToLower(strings.TrimSpace(statementType)) {
	case "select":
		return "Com_select"
	case "insert":
		return "Com_insert"
	case "update":
		return "Com_update"
	case "delete":
		return "Com_delete"
	case "begin", "start":
		return "Com_begin"
	case "commit":
		return "Com_commit"
	case "rollback":
		return "Com_rollback"
	case "show":
		return "Com_show"
	case "replace":
		return "Com_replace"
	case "truncate":
		return "Com_truncate"
	case "set":
		return "Com_set_option"
	case "flush":
		return "Com_flush"
	case "call":
		return "Com_call_procedure"
	case "use":
		return "Com_change_db"
	case "explain":
		return "Com_explain"
	case "describe", "desc":
		return "Com_describe"
	case "analyze":
		return "Com_analyze"
	case "savepoint":
		return "Com_savepoint"
	case "grant":
		return "Com_grant"
	case "revoke":
		return "Com_revoke"
	case "lock":
		return "Com_lock_tables"
	case "unlock":
		return "Com_unlock_tables"
	case "kill":
		return "Com_kill"
	case "reset":
		return "Com_reset"
	case "stmt_prepare":
		return "Com_stmt_prepare"
	case "stmt_execute":
		return "Com_stmt_execute"
	case "stmt_close":
		return "Com_stmt_close"
	case "stmt_reset":
		return "Com_stmt_reset"
	case "stmt_send_long_data":
		return "Com_stmt_send_long_data"
	case "stmt_fetch":
		return "Com_stmt_fetch"
	case "statement/com/prepare":
		return "Com_stmt_prepare"
	case "statement/com/execute":
		return "Com_stmt_execute"
	case "statement/com/close stmt":
		return "Com_stmt_close"
	case "statement/com/reset stmt":
		return "Com_stmt_reset"
	case "statement/com/long data":
		return "Com_stmt_send_long_data"
	case "statement/com/fetch":
		return "Com_stmt_fetch"
	default:
		return ""
	}
}

func (e *XMySQLExecutor) performanceSchemaUptimeSeconds() string {
	if e == nil || e.serverStartedAt.IsZero() {
		return "0"
	}
	elapsed := time.Since(e.serverStartedAt)
	if elapsed < 0 {
		return "0"
	}
	return strconv.FormatInt(int64(elapsed/time.Second), 10)
}

// performanceSchemaThreadMemory returns memory tracked at the execution
// boundary for one connection thread. The recorder may contain multiple
// memory instruments for a thread, so current and high-water bytes are
// summed before they are projected into performance_schema.threads.
func (e *XMySQLExecutor) performanceSchemaThreadMemory(threadID int64) (current, high int64) {
	if e == nil || e.metricsRecorder == nil || threadID == 0 {
		return 0, 0
	}
	for _, row := range e.metricsRecorder.MemorySummary() {
		if row.ThreadID != threadID {
			continue
		}
		current += row.CurrentBytesUsed
		high += row.HighBytesUsed
	}
	return current, high
}

func (e *XMySQLExecutor) performanceSchemaMainThreadInstrumentation() performanceSchemaActorSetting {
	if e == nil {
		return performanceSchemaActorSetting{Enabled: true, History: true}
	}
	if !e.performanceSchemaThreadClassLoaded("thread/sql/main") {
		return performanceSchemaActorSetting{Enabled: false, History: false}
	}
	e.performanceSchemaMu.RLock()
	defer e.performanceSchemaMu.RUnlock()
	return e.performanceSchemaMainThreadSetting
}

func (e *XMySQLExecutor) performanceSchemaMainThreadProcesslistTime() int64 {
	if e == nil || e.serverStartedAt.IsZero() {
		return 0
	}
	elapsed := time.Since(e.serverStartedAt)
	if elapsed < 0 {
		return 0
	}
	return int64(elapsed / time.Second)
}

func (e *XMySQLExecutor) recordPerformanceSchemaThreadLoss(threadIDs []int64) {
	if e == nil {
		return
	}
	capacity := e.performanceSchemaThreadCapacity()
	if capacity < 0 {
		return
	}
	ids := append([]int64(nil), threadIDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	unique := ids[:0]
	for _, id := range ids {
		if len(unique) == 0 || unique[len(unique)-1] != id {
			unique = append(unique, id)
		}
	}
	lostKeys := make(map[string]struct{})
	if capacity < len(unique) {
		for _, id := range unique[capacity:] {
			lostKeys[strconv.FormatInt(id, 10)] = struct{}{}
		}
	}
	e.performanceSchemaMu.Lock()
	if e.performanceSchemaThreadInstanceLostKeys == nil {
		e.performanceSchemaThreadInstanceLostKeys = make(map[string]struct{})
	}
	for key := range lostKeys {
		if _, exists := e.performanceSchemaThreadInstanceLostKeys[key]; !exists {
			e.performanceSchemaThreadInstanceLostKeys[key] = struct{}{}
			e.performanceSchemaThreadInstancesLost.Add(1)
		}
	}
	for key := range e.performanceSchemaThreadInstanceLostKeys {
		if _, exists := lostKeys[key]; !exists {
			delete(e.performanceSchemaThreadInstanceLostKeys, key)
		}
	}
	e.performanceSchemaMu.Unlock()
}

func (e *XMySQLExecutor) performanceSchemaThreadsResult(columns []string, rows [][]interface{}) *SelectResult {
	capacity := e.performanceSchemaThreadCapacity()
	if capacity >= 0 && len(rows) > capacity {
		rows = rows[:capacity]
	}
	return newInformationSchemaSelectResult("performance_schema.threads", columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaThreadsSelect(query string, current ...server.MySQLServerSession) *SelectResult {
	defaults := []string{
		"THREAD_ID", "NAME", "TYPE", "PROCESSLIST_ID", "PROCESSLIST_USER", "PROCESSLIST_HOST",
		"PROCESSLIST_DB", "PROCESSLIST_COMMAND", "PROCESSLIST_TIME", "PROCESSLIST_STATE", "PROCESSLIST_INFO",
		"PARENT_THREAD_ID", "ROLE", "INSTRUMENTED", "HISTORY", "CONNECTION_TYPE", "THREAD_OS_ID",
		"RESOURCE_GROUP", "EXECUTION_ENGINE", "CONTROLLED_MEMORY", "MAX_CONTROLLED_MEMORY", "TOTAL_MEMORY",
		"MAX_TOTAL_MEMORY", "TELEMETRY_ACTIVE",
	}
	columns := requestedInformationSchemaColumns(query, defaults)
	if e == nil || e.processlistProvider == nil {
		if len(current) > 0 && current[0] != nil {
			process := e.processlistRow(current[0], query, true)
			e.recordPerformanceSchemaThreadLoss([]int64{int64Param(process[0])})
			actorSetting := e.performanceSchemaStatementSettingForSession(current[0])
			currentMemory, maxMemory := e.performanceSchemaThreadMemory(int64Param(process[0]))
			values := map[string]interface{}{
				"THREAD_ID": process[0], "NAME": "thread/sql/one_connection", "TYPE": "FOREGROUND",
				"PROCESSLIST_ID": process[0], "PROCESSLIST_USER": nullableInformationSchemaString(process[1]),
				"PROCESSLIST_HOST": nullableInformationSchemaString(process[2]), "PROCESSLIST_DB": nullableInformationSchemaString(process[3]),
				"PROCESSLIST_COMMAND": nullableInformationSchemaString(process[4]), "PROCESSLIST_TIME": process[5],
				"PROCESSLIST_STATE": nullableInformationSchemaString(process[6]), "PROCESSLIST_INFO": nullableInformationSchemaString(process[7]),
				"PARENT_THREAD_ID": nil, "ROLE": nil, "INSTRUMENTED": performanceSchemaYesNo(actorSetting.Enabled), "HISTORY": performanceSchemaYesNo(actorSetting.History),
				"CONNECTION_TYPE": "TCP/IP", "THREAD_OS_ID": performanceSchemaThreadOSID(current[0]), "RESOURCE_GROUP": nil, "EXECUTION_ENGINE": "PRIMARY",
				"CONTROLLED_MEMORY": currentMemory, "MAX_CONTROLLED_MEMORY": maxMemory, "TOTAL_MEMORY": currentMemory,
				"MAX_TOTAL_MEMORY": maxMemory, "TELEMETRY_ACTIVE": "NO",
			}
			if !performanceSchemaLockValuesMatch(query, values) {
				return e.performanceSchemaThreadsResult(columns, nil)
			}
			return e.performanceSchemaThreadsResult(columns, [][]interface{}{projectInformationSchemaRow(columns, values)})
		}
		e.recordPerformanceSchemaThreadLoss([]int64{1})
		state := ""
		if e != nil && e.lockManager != nil && len(e.lockManager.WaitGraphSnapshot()) > 0 {
			state = "Waiting for lock"
		}
		mainThreadSetting := e.performanceSchemaMainThreadInstrumentation()
		values := map[string]interface{}{
			"THREAD_ID": int64(1), "NAME": "thread/sql/main", "TYPE": "BACKGROUND", "PROCESSLIST_ID": nil,
			"PROCESSLIST_USER": nil, "PROCESSLIST_HOST": nil, "PROCESSLIST_DB": "mysql",
			"PROCESSLIST_COMMAND": nil, "PROCESSLIST_TIME": e.performanceSchemaMainThreadProcesslistTime(), "PROCESSLIST_STATE": state,
			"PROCESSLIST_INFO": nil, "PARENT_THREAD_ID": nil, "ROLE": nil, "INSTRUMENTED": "YES",
			"HISTORY": performanceSchemaYesNo(mainThreadSetting.History), "CONNECTION_TYPE": nil, "THREAD_OS_ID": nil, "RESOURCE_GROUP": "SYS_default",
			"EXECUTION_ENGINE": "PRIMARY", "CONTROLLED_MEMORY": int64(0), "MAX_CONTROLLED_MEMORY": int64(0),
			"TOTAL_MEMORY": int64(0), "MAX_TOTAL_MEMORY": int64(0), "TELEMETRY_ACTIVE": "NO",
		}
		values["INSTRUMENTED"] = performanceSchemaYesNo(mainThreadSetting.Enabled)
		if !performanceSchemaLockValuesMatch(query, values) {
			return e.performanceSchemaThreadsResult(columns, nil)
		}
		return e.performanceSchemaThreadsResult(columns, [][]interface{}{projectInformationSchemaRow(columns, values)})
	}
	var session server.MySQLServerSession
	if len(current) > 0 {
		session = current[0]
	}
	canInspectAll := session == nil || sessionHasProcessPrivilege(session)
	currentUser := ""
	if session != nil {
		currentUser, _ = session.GetParamByName("user").(string)
	}
	rows := make([][]interface{}, 0)
	listedSessions := append([]server.MySQLServerSession(nil), e.processlistProvider()...)
	sort.SliceStable(listedSessions, func(i, j int) bool {
		return sessionConnectionID(listedSessions[i]) < sessionConnectionID(listedSessions[j])
	})
	threadIDs := make([]int64, 0, len(listedSessions))
	for _, listedSession := range listedSessions {
		if listedSession == nil {
			continue
		}
		threadID, _, _ := performanceSchemaSessionIdentity(listedSession)
		threadIDs = append(threadIDs, threadID)
	}
	e.recordPerformanceSchemaThreadLoss(threadIDs)
	capacity := e.performanceSchemaThreadCapacity()
	threadIndex := 0
	for _, listedSession := range listedSessions {
		if listedSession == nil {
			continue
		}
		if capacity >= 0 && threadIndex >= capacity {
			break
		}
		threadIndex++
		listedUser, _ := listedSession.GetParamByName("user").(string)
		isCurrent := listedSession == session
		if !canInspectAll && !isCurrent && (currentUser == "" || !strings.EqualFold(currentUser, listedUser)) {
			continue
		}
		process := e.processlistRow(listedSession, query, isCurrent)
		actorSetting := e.performanceSchemaStatementSettingForSession(listedSession)
		currentMemory, maxMemory := e.performanceSchemaThreadMemory(int64Param(process[0]))
		values := map[string]interface{}{
			"THREAD_ID": process[0], "NAME": "thread/sql/one_connection", "TYPE": "FOREGROUND",
			"PROCESSLIST_ID": process[0], "PROCESSLIST_USER": nullableInformationSchemaString(process[1]),
			"PROCESSLIST_HOST": nullableInformationSchemaString(process[2]), "PROCESSLIST_DB": nullableInformationSchemaString(process[3]),
			"PROCESSLIST_COMMAND": nullableInformationSchemaString(process[4]), "PROCESSLIST_TIME": process[5],
			"PROCESSLIST_STATE": nullableInformationSchemaString(process[6]), "PROCESSLIST_INFO": nullableInformationSchemaString(process[7]),
			"PARENT_THREAD_ID": nil, "ROLE": nil, "INSTRUMENTED": performanceSchemaYesNo(actorSetting.Enabled), "HISTORY": performanceSchemaYesNo(actorSetting.History),
			"CONNECTION_TYPE": "TCP/IP", "THREAD_OS_ID": performanceSchemaThreadOSID(listedSession), "RESOURCE_GROUP": nil, "EXECUTION_ENGINE": "PRIMARY",
			"CONTROLLED_MEMORY": currentMemory, "MAX_CONTROLLED_MEMORY": maxMemory, "TOTAL_MEMORY": currentMemory,
			"MAX_TOTAL_MEMORY": maxMemory, "TELEMETRY_ACTIVE": "NO",
		}
		if performanceSchemaLockValuesMatch(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	if len(rows) == 0 && session == nil {
		e.recordPerformanceSchemaThreadLoss([]int64{1})
		mainThreadSetting := e.performanceSchemaMainThreadInstrumentation()
		values := map[string]interface{}{
			"THREAD_ID": int64(1), "NAME": "thread/sql/main", "TYPE": "BACKGROUND", "PROCESSLIST_ID": nil,
			"PROCESSLIST_USER": nil, "PROCESSLIST_HOST": nil, "PROCESSLIST_DB": "mysql", "PROCESSLIST_COMMAND": nil,
			"PROCESSLIST_TIME": e.performanceSchemaMainThreadProcesslistTime(), "PROCESSLIST_STATE": nil, "PROCESSLIST_INFO": nil, "PARENT_THREAD_ID": nil,
			"ROLE": nil, "INSTRUMENTED": performanceSchemaYesNo(mainThreadSetting.Enabled), "HISTORY": performanceSchemaYesNo(mainThreadSetting.History), "CONNECTION_TYPE": nil, "THREAD_OS_ID": nil,
			"RESOURCE_GROUP": "SYS_default", "EXECUTION_ENGINE": "PRIMARY", "CONTROLLED_MEMORY": int64(0),
			"MAX_CONTROLLED_MEMORY": int64(0), "TOTAL_MEMORY": int64(0), "MAX_TOTAL_MEMORY": int64(0), "TELEMETRY_ACTIVE": "NO",
		}
		if performanceSchemaLockValuesMatch(query, values) {
			rows = [][]interface{}{projectInformationSchemaRow(columns, values)}
		}
	}
	return e.performanceSchemaThreadsResult(columns, rows)
}

// performanceSchemaThreadOSID returns the OS-thread identity captured at the
// protocol execution boundary. A Go connection may not have an OS-thread
// identity in unit tests or when it has never executed through that boundary;
// in that case NULL is more truthful than using the connection ID as a
// synthetic thread ID.
func performanceSchemaThreadOSID(session server.MySQLServerSession) interface{} {
	if session == nil {
		return nil
	}
	id := int64Param(session.GetParamByName("__thread_os_id"))
	if id <= 0 {
		return nil
	}
	return id
}

func (e *XMySQLExecutor) executePerformanceSchemaSetupThreadsSelect(query string, current server.MySQLServerSession) *SelectResult {
	defaults := []string{"NAME", "ENABLED", "HISTORY", "PROPERTIES", "VOLATILITY", "DOCUMENTATION"}
	columns := requestedInformationSchemaColumns(query, defaults)
	e.performanceSchemaMu.RLock()
	names := make([]string, 0, len(e.performanceSchemaThreads))
	for name := range e.performanceSchemaThreads {
		names = append(names, name)
	}
	sort.Strings(names)
	capacity := e.performanceSchemaThreadClassCapacity()
	if capacity < len(names) {
		names = names[:capacity]
	}
	rawRows := make([][]interface{}, 0, len(names))
	for _, name := range names {
		setting := e.performanceSchemaThreads[name]
		rawRows = append(rawRows, []interface{}{
			name,
			performanceSchemaYesNo(setting.Enabled),
			performanceSchemaYesNo(setting.History),
			setting.Properties,
			setting.Volatility,
			setting.Documentation,
		})
	}
	e.performanceSchemaMu.RUnlock()
	rawRows = filterPerformanceSchemaSetupRows(query, rawRows)
	rows := make([][]interface{}, 0, len(rawRows))
	for _, raw := range rawRows {
		values := make(map[string]interface{}, len(defaults))
		for index, name := range defaults {
			if index < len(raw) {
				values[name] = raw[index]
			}
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("performance_schema.setup_threads", columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaSessionConnectAttrsSelect(query string, current server.MySQLServerSession) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"PROCESSLIST_ID", "ATTR_NAME", "ATTR_VALUE", "ORDINAL_POSITION"})
	sessions := make([]server.MySQLServerSession, 0)
	if e != nil && e.processlistProvider != nil {
		sessions = append(sessions, e.processlistProvider()...)
	}
	if current != nil {
		seen := false
		for _, listed := range sessions {
			if listed == current {
				seen = true
				break
			}
		}
		if !seen {
			sessions = append(sessions, current)
		}
	}
	processlistID, hasProcesslistID := informationSchemaUint64Filter(query, "processlist_id")
	type attrRow struct {
		processlistID int64
		name          string
		value         string
	}
	attrRows := make([]attrRow, 0)
	for _, listed := range sessions {
		if listed == nil {
			continue
		}
		id := int64Param(listed.GetParamByName("connection_id"))
		if hasProcesslistID && (id < 0 || uint64(id) != processlistID) {
			continue
		}
		attributes := e.performanceSchemaSessionAttributesWithLimit(listed)
		keys := make([]string, 0, len(attributes))
		for key := range attributes {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			attrRows = append(attrRows, attrRow{processlistID: id, name: key, value: attributes[key]})
		}
	}
	sort.Slice(attrRows, func(i, j int) bool {
		if attrRows[i].processlistID != attrRows[j].processlistID {
			return attrRows[i].processlistID < attrRows[j].processlistID
		}
		return attrRows[i].name < attrRows[j].name
	})
	rows := make([][]interface{}, 0, len(attrRows))
	lastID := int64(-1)
	ordinal := int64(0)
	for _, attr := range attrRows {
		if attr.processlistID != lastID {
			lastID = attr.processlistID
			ordinal = 0
		}
		values := map[string]interface{}{
			"PROCESSLIST_ID": attr.processlistID, "ATTR_NAME": attr.name, "ATTR_VALUE": attr.value, "ORDINAL_POSITION": ordinal,
		}
		if performanceSchemaLockValuesMatch(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
		ordinal++
	}
	return newInformationSchemaSelectResult("performance_schema.session_connect_attrs", columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaSessionAccountConnectAttrsSelect(query string, current server.MySQLServerSession) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"PROCESSLIST_ID", "ATTR_NAME", "ATTR_VALUE", "ORDINAL_POSITION"})
	if current == nil {
		return newInformationSchemaSelectResult("performance_schema.session_account_connect_attrs", columns, nil)
	}
	_, currentUser, currentHost := performanceSchemaSessionIdentity(current)
	type attrRow struct {
		processlistID int64
		name          string
		value         string
		ordinal       int64
	}
	attrRows := make([]attrRow, 0)
	for _, listed := range e.performanceSchemaLiveSessions(current) {
		if listed == nil {
			continue
		}
		threadID, user, host := performanceSchemaSessionIdentity(listed)
		// MySQL exposes attributes for the current account, not all accounts.
		// If the current session has no authenticated user identity, retain the
		// safe behavior of exposing only that session.
		if listed != current && (currentUser == "" || user != currentUser || !strings.EqualFold(host, currentHost)) {
			continue
		}
		attributes := e.performanceSchemaSessionAttributesWithLimit(listed)
		keys := make([]string, 0, len(attributes))
		for key := range attributes {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for ordinal, key := range keys {
			values := map[string]interface{}{
				"PROCESSLIST_ID": threadID, "ATTR_NAME": key, "ATTR_VALUE": attributes[key], "ORDINAL_POSITION": int64(ordinal),
			}
			if !performanceSchemaLockValuesMatch(query, values) {
				continue
			}
			attrRows = append(attrRows, attrRow{processlistID: threadID, name: key, value: attributes[key], ordinal: int64(ordinal)})
		}
	}
	sort.SliceStable(attrRows, func(i, j int) bool {
		if attrRows[i].processlistID != attrRows[j].processlistID {
			return attrRows[i].processlistID < attrRows[j].processlistID
		}
		return attrRows[i].ordinal < attrRows[j].ordinal
	})
	rows := make([][]interface{}, 0, len(attrRows))
	for _, attr := range attrRows {
		values := map[string]interface{}{
			"PROCESSLIST_ID": attr.processlistID, "ATTR_NAME": attr.name, "ATTR_VALUE": attr.value, "ORDINAL_POSITION": attr.ordinal,
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("performance_schema.session_account_connect_attrs", columns, rows)
}

func performanceSchemaSessionAttributes(raw interface{}) map[string]string {
	switch attributes := raw.(type) {
	case map[string]string:
		return attributes
	case map[string]interface{}:
		result := make(map[string]string, len(attributes))
		for key, value := range attributes {
			result[key] = fmt.Sprint(value)
		}
		return result
	case interface{ GetAll() map[string]string }:
		return attributes.GetAll()
	default:
		return nil
	}
}

func (e *XMySQLExecutor) performanceSchemaSessionAttributesWithLimit(session server.MySQLServerSession) map[string]string {
	if session == nil {
		return nil
	}
	raw := session.GetParamByName("connection_attributes")
	attributes := performanceSchemaSessionAttributes(raw)
	if e != nil {
		e.recordPerformanceSchemaSessionConnectAttrsLongestSeen(attributes)
	}
	limit := e.performanceSchemaSessionConnectAttrsLimit()
	if limit <= 0 || len(attributes) == 0 {
		return nil
	}
	keys := make([]string, 0, len(attributes))
	for key := range attributes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	totalSize := int64(0)
	for key, value := range attributes {
		totalSize += performanceSchemaLengthEncodedStringSize(len(key))
		totalSize += performanceSchemaLengthEncodedStringSize(len(value))
	}
	if totalSize <= int64(limit) {
		return attributes
	}
	truncated := true
	markerKey := "_truncated"
	markerValueUpperBound := strconv.FormatInt(totalSize, 10)
	markerReserve := performanceSchemaLengthEncodedStringSize(len(markerKey)) +
		performanceSchemaLengthEncodedStringSize(len(markerValueUpperBound))
	ordinaryLimit := int64(limit)
	if markerReserve < ordinaryLimit {
		ordinaryLimit -= markerReserve
	} else {
		markerReserve = 0
	}
	remaining := ordinaryLimit
	retainedSize := int64(0)
	result := make(map[string]string, len(keys)+1)
	for _, key := range keys {
		if remaining <= 0 {
			break
		}
		value := attributes[key]
		valueBytes := []byte(value)
		keySize := performanceSchemaLengthEncodedStringSize(len(key))
		valueSize := performanceSchemaLengthEncodedStringSize(len(valueBytes))
		if keySize+valueSize <= remaining {
			result[key] = value
			remaining -= keySize + valueSize
			retainedSize += keySize + valueSize
			continue
		}
		if keySize >= remaining {
			break
		}
		maxValueBytes := remaining - keySize - 1
		if maxValueBytes <= 0 {
			break
		}
		if maxValueBytes > int64(len(valueBytes)) {
			maxValueBytes = int64(len(valueBytes))
		}
		for maxValueBytes > 0 && keySize+performanceSchemaLengthEncodedStringSize(int(maxValueBytes)) > remaining {
			maxValueBytes--
		}
		if maxValueBytes <= 0 {
			break
		}
		result[key] = strings.ToValidUTF8(string(valueBytes[:maxValueBytes]), "")
		retainedValueSize := performanceSchemaLengthEncodedStringSize(len([]byte(result[key])))
		remaining -= keySize + retainedValueSize
		retainedSize += keySize + retainedValueSize
		break
	}
	if markerReserve > 0 {
		lost := totalSize - retainedSize
		markerValue := strconv.FormatInt(lost, 10)
		markerSize := performanceSchemaLengthEncodedStringSize(len(markerKey)) +
			performanceSchemaLengthEncodedStringSize(len(markerValue))
		if int64(limit)-retainedSize >= markerSize {
			result[markerKey] = markerValue
		}
	}
	if truncated && !sessionBoolParam(session, "__performance_schema_session_connect_attrs_truncated") {
		session.SetParamByName("__performance_schema_session_connect_attrs_truncated", true)
		if e != nil {
			e.performanceSchemaSessionConnectAttrsLost.Add(1)
		}
	}
	return result
}

func (e *XMySQLExecutor) recordPerformanceSchemaSessionConnectAttrsLongestSeen(attributes map[string]string) {
	if e == nil || len(attributes) == 0 {
		return
	}
	var size int64
	for key, value := range attributes {
		size += performanceSchemaLengthEncodedStringSize(len(key))
		size += performanceSchemaLengthEncodedStringSize(len(value))
	}
	for {
		current := e.performanceSchemaSessionConnectAttrsLongestSeen.Load()
		if size <= current || e.performanceSchemaSessionConnectAttrsLongestSeen.CompareAndSwap(current, size) {
			return
		}
	}
}

func performanceSchemaLengthEncodedStringSize(length int) int64 {
	if length < 251 {
		return int64(length + 1)
	}
	if length < 1<<16 {
		return int64(length + 3)
	}
	if int64(length) < 1<<24 {
		return int64(length + 4)
	}
	return int64(length + 9)
}

func (e *XMySQLExecutor) executePerformanceSchemaSocketInstancesSelect(query string, current server.MySQLServerSession) *SelectResult {
	defaults := []string{"EVENT_NAME", "OBJECT_INSTANCE_BEGIN", "THREAD_ID", "SOCKET_ID", "IP", "PORT", "STATE"}
	columns := requestedInformationSchemaColumns(query, defaults)
	if e != nil && !e.performanceSchemaInstrumentClassLoaded(performanceSchemaSocketInstrumentNames[0]) {
		return newInformationSchemaSelectResult("performance_schema.socket_instances", columns, nil)
	}
	sessions := make([]server.MySQLServerSession, 0)
	if e != nil && e.processlistProvider != nil {
		sessions = append(sessions, e.processlistProvider()...)
	}
	if current != nil {
		seen := false
		for _, listed := range sessions {
			if listed == current {
				seen = true
				break
			}
		}
		if !seen {
			sessions = append(sessions, current)
		}
	}
	socketIDs := make([]int64, 0, len(sessions))
	for _, listed := range sessions {
		if listed != nil {
			socketIDs = append(socketIDs, int64Param(listed.GetParamByName("connection_id")))
		}
	}
	e.recordPerformanceSchemaSocketLoss(socketIDs)
	orderedSessions := make([]server.MySQLServerSession, 0, len(sessions))
	for _, listed := range sessions {
		if listed != nil {
			orderedSessions = append(orderedSessions, listed)
		}
	}
	sort.SliceStable(orderedSessions, func(i, j int) bool {
		return int64Param(orderedSessions[i].GetParamByName("connection_id")) < int64Param(orderedSessions[j].GetParamByName("connection_id"))
	})
	visibleSessions := orderedSessions
	capacity := e.performanceSchemaSocketCapacity()
	if capacity >= 0 && len(visibleSessions) > capacity {
		// Capacity is applied to the live socket set before SQL predicates, so
		// a filtered query cannot resurrect an evicted socket instance.
		visibleSessions = visibleSessions[:capacity]
	}
	rows := make([][]interface{}, 0, len(visibleSessions))
	for _, listed := range visibleSessions {
		if listed == nil {
			continue
		}
		threadID := int64Param(listed.GetParamByName("connection_id"))
		ip, port := performanceSchemaSocketEndpoint(listed)
		if !performanceSchemaSummaryFilterMatches(query, "event_name", "wait/io/socket/sql/client_connection") ||
			!performanceSchemaSummaryFilterMatches(query, "thread_id", fmt.Sprint(threadID)) ||
			!performanceSchemaSummaryFilterMatches(query, "socket_id", fmt.Sprint(threadID)) ||
			!performanceSchemaSummaryFilterMatches(query, "ip", ip) ||
			!performanceSchemaSummaryFilterMatches(query, "port", fmt.Sprint(port)) {
			continue
		}
		values := map[string]interface{}{
			"EVENT_NAME": "wait/io/socket/sql/client_connection", "OBJECT_INSTANCE_BEGIN": threadID,
			"THREAD_ID": threadID, "SOCKET_ID": threadID, "IP": ip, "PORT": port, "STATE": "ACTIVE",
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("performance_schema.socket_instances", columns, rows)
}

func (e *XMySQLExecutor) recordPerformanceSchemaSocketLoss(socketIDs []int64) {
	if e == nil {
		return
	}
	capacity := e.performanceSchemaSocketCapacity()
	if capacity < 0 {
		return
	}
	ids := append([]int64(nil), socketIDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	unique := ids[:0]
	for _, id := range ids {
		if len(unique) == 0 || unique[len(unique)-1] != id {
			unique = append(unique, id)
		}
	}
	lostKeys := make(map[string]struct{})
	if capacity < len(unique) {
		for _, id := range unique[capacity:] {
			lostKeys[strconv.FormatInt(id, 10)] = struct{}{}
		}
	}
	e.performanceSchemaMu.Lock()
	if e.performanceSchemaSocketInstanceLostKeys == nil {
		e.performanceSchemaSocketInstanceLostKeys = make(map[string]struct{})
	}
	for key := range lostKeys {
		if _, exists := e.performanceSchemaSocketInstanceLostKeys[key]; !exists {
			e.performanceSchemaSocketInstanceLostKeys[key] = struct{}{}
			e.performanceSchemaSocketInstancesLost.Add(1)
		}
	}
	for key := range e.performanceSchemaSocketInstanceLostKeys {
		if _, exists := lostKeys[key]; !exists {
			delete(e.performanceSchemaSocketInstanceLostKeys, key)
		}
	}
	e.performanceSchemaMu.Unlock()
}

func performanceSchemaSocketEndpoint(session server.MySQLServerSession) (string, int64) {
	host, _ := session.GetParamByName("host").(string)
	raw, _ := session.GetParamByName("remote_addr").(string)
	ip := strings.TrimSpace(host)
	var port int64
	if parsedHost, parsedPort, err := net.SplitHostPort(strings.TrimSpace(raw)); err == nil {
		if strings.TrimSpace(parsedHost) != "" {
			ip = strings.Trim(parsedHost, "[]")
		}
		if parsed, parseErr := strconv.ParseInt(parsedPort, 10, 64); parseErr == nil && parsed >= 0 {
			port = parsed
		}
	} else if parsedIP := net.ParseIP(strings.TrimSpace(raw)); parsedIP != nil {
		ip = parsedIP.String()
	}
	if ip == "" {
		ip = "localhost"
	}
	return ip, port
}

func (e *XMySQLExecutor) executePerformanceSchemaSocketSummarySelect(query string, current server.MySQLServerSession, byInstance bool) *SelectResult {
	instanceColumns := []string{
		"EVENT_NAME", "OBJECT_INSTANCE_BEGIN",
		"COUNT_STAR", "SUM_TIMER_WAIT", "MIN_TIMER_WAIT", "AVG_TIMER_WAIT", "MAX_TIMER_WAIT",
		"COUNT_READ", "SUM_TIMER_READ", "MIN_TIMER_READ", "AVG_TIMER_READ", "MAX_TIMER_READ", "SUM_NUMBER_OF_BYTES_READ",
		"COUNT_WRITE", "SUM_TIMER_WRITE", "MIN_TIMER_WRITE", "AVG_TIMER_WRITE", "MAX_TIMER_WRITE", "SUM_NUMBER_OF_BYTES_WRITE",
		"COUNT_MISC", "SUM_TIMER_MISC", "MIN_TIMER_MISC", "AVG_TIMER_MISC", "MAX_TIMER_MISC",
	}
	eventColumns := []string{
		"EVENT_NAME", "COUNT_STAR", "SUM_TIMER_WAIT", "MIN_TIMER_WAIT", "AVG_TIMER_WAIT", "MAX_TIMER_WAIT",
		"COUNT_READ", "SUM_TIMER_READ", "MIN_TIMER_READ", "AVG_TIMER_READ", "MAX_TIMER_READ", "SUM_NUMBER_OF_BYTES_READ",
		"COUNT_WRITE", "SUM_TIMER_WRITE", "MIN_TIMER_WRITE", "AVG_TIMER_WRITE", "MAX_TIMER_WRITE", "SUM_NUMBER_OF_BYTES_WRITE",
		"COUNT_MISC", "SUM_TIMER_MISC", "MIN_TIMER_MISC", "AVG_TIMER_MISC", "MAX_TIMER_MISC",
	}
	name := "performance_schema.socket_summary_by_event_name"
	defaults := eventColumns
	if byInstance {
		name = "performance_schema.socket_summary_by_instance"
		defaults = instanceColumns
	}
	columns := requestedInformationSchemaColumns(query, defaults)
	if e != nil && !e.performanceSchemaInstrumentClassLoaded(performanceSchemaSocketInstrumentNames[0]) {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	sessions := make([]server.MySQLServerSession, 0)
	if e != nil && e.processlistProvider != nil {
		sessions = append(sessions, e.processlistProvider()...)
	}
	if current != nil {
		seen := false
		for _, listed := range sessions {
			if listed == current {
				seen = true
				break
			}
		}
		if !seen {
			sessions = append(sessions, current)
		}
	}
	rows := make([][]interface{}, 0, len(sessions))
	var socketSummaries []observabilitymetrics.SocketSummaryRow
	socketSummaryReset := false
	if e != nil && e.metricsRecorder != nil {
		socketSummaries = e.metricsRecorder.SocketSummary()
		socketSummaryReset = e.metricsRecorder.SocketSummaryWasReset()
	}
	socketByThread := make(map[int64]observabilitymetrics.SocketSummaryRow, len(socketSummaries))
	for _, summary := range socketSummaries {
		socketByThread[summary.ThreadID] = summary
	}
	if byInstance {
		for _, listed := range sessions {
			if listed == nil {
				continue
			}
			threadID := int64Param(listed.GetParamByName("connection_id"))
			ip, port := performanceSchemaSocketEndpoint(listed)
			if !performanceSchemaSummaryFilterMatches(query, "event_name", "wait/io/socket/sql/client_connection") ||
				!performanceSchemaSummaryFilterMatches(query, "thread_id", fmt.Sprint(threadID)) ||
				!performanceSchemaSummaryFilterMatches(query, "socket_id", fmt.Sprint(threadID)) ||
				!performanceSchemaSummaryFilterMatches(query, "ip", ip) ||
				!performanceSchemaSummaryFilterMatches(query, "port", fmt.Sprint(port)) {
				continue
			}
			values := performanceSchemaSocketSummaryValues(socketByThread[threadID])
			values["OBJECT_INSTANCE_BEGIN"] = threadID
			values["THREAD_ID"] = threadID
			values["SOCKET_ID"] = threadID
			values["IP"] = ip
			values["PORT"] = port
			if !performanceSchemaLockValuesMatch(query, values) {
				continue
			}
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
		return newInformationSchemaSelectResult(name, columns, rows)
	}

	count := int64(0)
	for _, listed := range sessions {
		if listed != nil {
			count++
		}
	}
	if count > 0 && performanceSchemaSummaryFilterMatches(query, "event_name", "wait/io/socket/sql/client_connection") {
		fallbackCount := count
		if socketSummaryReset {
			fallbackCount = 0
		}
		values := performanceSchemaSocketAggregateValues(socketSummaries, fallbackCount)
		if performanceSchemaLockValuesMatch(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	return newInformationSchemaSelectResult(name, columns, rows)
}

func performanceSchemaSocketSummaryValues(summary observabilitymetrics.SocketSummaryRow) map[string]interface{} {
	eventName := summary.EventName
	if eventName == "" {
		eventName = "wait/io/socket/sql/client_connection"
	}
	countStar := summary.CountRead + summary.CountWrite + summary.CountMisc
	sumTimerWait := summary.SumTimerRead + summary.SumTimerWrite + summary.SumTimerMisc
	return map[string]interface{}{
		"EVENT_NAME": eventName, "COUNT_STAR": countStar,
		"SUM_TIMER_WAIT": sumTimerWait,
		"MIN_TIMER_WAIT": performanceSchemaTimerMin(summary.MinTimerRead, performanceSchemaTimerMin(summary.MinTimerWrite, summary.MinTimerMisc)),
		"AVG_TIMER_WAIT": performanceSchemaTimerAverage(sumTimerWait, countStar),
		"MAX_TIMER_WAIT": maxInt64(summary.MaxTimerRead, maxInt64(summary.MaxTimerWrite, summary.MaxTimerMisc)),
		"COUNT_READ":     summary.CountRead, "SUM_TIMER_READ": summary.SumTimerRead, "MIN_TIMER_READ": summary.MinTimerRead,
		"AVG_TIMER_READ": performanceSchemaTimerAverage(summary.SumTimerRead, summary.CountRead), "MAX_TIMER_READ": summary.MaxTimerRead,
		"SUM_NUMBER_OF_BYTES_READ": summary.BytesRead,
		"COUNT_WRITE":              summary.CountWrite, "SUM_TIMER_WRITE": summary.SumTimerWrite, "MIN_TIMER_WRITE": summary.MinTimerWrite,
		"AVG_TIMER_WRITE": performanceSchemaTimerAverage(summary.SumTimerWrite, summary.CountWrite), "MAX_TIMER_WRITE": summary.MaxTimerWrite,
		"SUM_NUMBER_OF_BYTES_WRITE": summary.BytesWrite,
		"COUNT_MISC":                summary.CountMisc, "SUM_TIMER_MISC": summary.SumTimerMisc, "MIN_TIMER_MISC": summary.MinTimerMisc,
		"AVG_TIMER_MISC": performanceSchemaTimerAverage(summary.SumTimerMisc, summary.CountMisc), "MAX_TIMER_MISC": summary.MaxTimerMisc,
	}
}

func performanceSchemaSocketAggregateValues(summaries []observabilitymetrics.SocketSummaryRow, fallbackCount int64) map[string]interface{} {
	var aggregate observabilitymetrics.SocketSummaryRow
	aggregate.EventName = "wait/io/socket/sql/client_connection"
	for _, summary := range summaries {
		aggregate.CountRead += summary.CountRead
		aggregate.SumTimerRead += summary.SumTimerRead
		aggregate.MinTimerRead = mergePerformanceSchemaTimerMin(aggregate.MinTimerRead, summary.MinTimerRead)
		aggregate.MaxTimerRead = maxInt64(aggregate.MaxTimerRead, summary.MaxTimerRead)
		aggregate.BytesRead += summary.BytesRead
		aggregate.CountWrite += summary.CountWrite
		aggregate.SumTimerWrite += summary.SumTimerWrite
		aggregate.MinTimerWrite = mergePerformanceSchemaTimerMin(aggregate.MinTimerWrite, summary.MinTimerWrite)
		aggregate.MaxTimerWrite = maxInt64(aggregate.MaxTimerWrite, summary.MaxTimerWrite)
		aggregate.BytesWrite += summary.BytesWrite
		aggregate.CountMisc += summary.CountMisc
		aggregate.SumTimerMisc += summary.SumTimerMisc
		aggregate.MinTimerMisc = mergePerformanceSchemaTimerMin(aggregate.MinTimerMisc, summary.MinTimerMisc)
		aggregate.MaxTimerMisc = maxInt64(aggregate.MaxTimerMisc, summary.MaxTimerMisc)
	}
	values := performanceSchemaSocketSummaryValues(aggregate)
	if values["COUNT_STAR"] == int64(0) {
		values["COUNT_STAR"] = fallbackCount
	}
	return values
}

func (e *XMySQLExecutor) executePerformanceSchemaFileInstancesSelect(query string) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"FILE_NAME", "EVENT_NAME", "OPEN_COUNT"})
	if e != nil && !e.performanceSchemaInstrumentClassLoaded(performanceSchemaFileInstrumentNames[0]) {
		return newInformationSchemaSelectResult("performance_schema.file_instances", columns, nil)
	}
	dataDir := "data"
	if e != nil {
		dataDir = e.getDataDir()
	}
	instances := performanceSchemaFileInstanceSnapshot(dataDir, nil)
	if e != nil {
		instances = performanceSchemaFileInstanceSnapshot(dataDir, e.metricsRecorder)
	}
	e.recordPerformanceSchemaFileLoss(instances)
	orderedInstances := append([]performanceSchemaFileInstance(nil), instances...)
	sort.SliceStable(orderedInstances, func(i, j int) bool {
		if orderedInstances[i].name != orderedInstances[j].name {
			return orderedInstances[i].name < orderedInstances[j].name
		}
		return orderedInstances[i].event < orderedInstances[j].event
	})
	visibleInstances := orderedInstances
	capacity := e.performanceSchemaFileCapacity()
	if capacity >= 0 && len(visibleInstances) > capacity {
		// Capacity is applied to the complete live file-instance set before
		// SQL predicates, matching MySQL's Performance Schema buffer behavior.
		visibleInstances = visibleInstances[:capacity]
	}
	rows := make([][]interface{}, 0, len(visibleInstances))
	for _, instance := range visibleInstances {
		if !performanceSchemaSummaryFilterMatches(query, "file_name", instance.name) ||
			!performanceSchemaSummaryFilterMatches(query, "event_name", instance.event) {
			continue
		}
		values := map[string]interface{}{
			"FILE_NAME": instance.name, "EVENT_NAME": instance.event, "OPEN_COUNT": instance.openCount,
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("performance_schema.file_instances", columns, rows)
}

func (e *XMySQLExecutor) recordPerformanceSchemaFileLoss(instances []performanceSchemaFileInstance) {
	if e == nil {
		return
	}
	capacity := e.performanceSchemaFileCapacity()
	if capacity < 0 {
		return
	}
	ordered := append([]performanceSchemaFileInstance(nil), instances...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].name != ordered[j].name {
			return ordered[i].name < ordered[j].name
		}
		return ordered[i].event < ordered[j].event
	})
	lostKeys := make(map[string]struct{})
	if capacity < len(ordered) {
		for _, instance := range ordered[capacity:] {
			lostKeys[instance.name+"\x00"+instance.event] = struct{}{}
		}
	}
	e.performanceSchemaMu.Lock()
	if e.performanceSchemaFileInstanceLostKeys == nil {
		e.performanceSchemaFileInstanceLostKeys = make(map[string]struct{})
	}
	for key := range lostKeys {
		if _, exists := e.performanceSchemaFileInstanceLostKeys[key]; !exists {
			e.performanceSchemaFileInstanceLostKeys[key] = struct{}{}
			e.performanceSchemaFileInstancesLost.Add(1)
		}
	}
	for key := range e.performanceSchemaFileInstanceLostKeys {
		if _, exists := lostKeys[key]; !exists {
			delete(e.performanceSchemaFileInstanceLostKeys, key)
		}
	}
	e.performanceSchemaMu.Unlock()
}

func performanceSchemaFileInstances(dataDir string) []performanceSchemaFileInstance {
	instances := make([]performanceSchemaFileInstance, 0)
	if _, err := os.Stat(dataDir); err != nil {
		return instances
	}
	_ = filepath.WalkDir(dataDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if entry == nil || !entry.Type().IsRegular() {
			return nil
		}
		instances = append(instances, performanceSchemaFileInstance{name: path, event: performanceSchemaFileEventName(path)})
		return nil
	})
	sort.Slice(instances, func(i, j int) bool { return instances[i].name < instances[j].name })
	return instances
}

func performanceSchemaFileInstanceSnapshot(dataDir string, recorder *observabilitymetrics.RuntimeRecorder) []performanceSchemaFileInstance {
	physical := performanceSchemaFileInstances(dataDir)
	byName := make(map[string]int, len(physical))
	for index := range physical {
		byName[filepath.Clean(physical[index].name)] = index
	}
	if recorder != nil {
		for _, summary := range recorder.FileSummary() {
			if !performanceSchemaPathWithin(summary.FileName, dataDir) {
				continue
			}
			cleanName := filepath.Clean(summary.FileName)
			index, exists := byName[cleanName]
			if !exists {
				byName[cleanName] = len(physical)
				physical = append(physical, performanceSchemaFileInstance{name: cleanName, event: summary.EventName})
				index = len(physical) - 1
			}
			physical[index].openCount = summary.OpenCount
			copySummary := summary
			physical[index].summary = &copySummary
		}
	}
	sort.Slice(physical, func(i, j int) bool { return physical[i].name < physical[j].name })
	return physical
}

func performanceSchemaPathWithin(path, dataDir string) bool {
	path = filepath.Clean(path)
	dataDir = filepath.Clean(strings.TrimSpace(dataDir))
	if path == "" || dataDir == "" {
		return false
	}
	relative, err := filepath.Rel(dataDir, path)
	if err != nil {
		return false
	}
	return relative == "." || (relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)))
}

func (e *XMySQLExecutor) executePerformanceSchemaFileSummarySelect(query string, byInstance bool) *SelectResult {
	instanceColumns := []string{
		"FILE_NAME", "EVENT_NAME", "OBJECT_INSTANCE_BEGIN",
		"COUNT_STAR", "SUM_TIMER_WAIT", "MIN_TIMER_WAIT", "AVG_TIMER_WAIT", "MAX_TIMER_WAIT",
		"COUNT_READ", "SUM_TIMER_READ", "MIN_TIMER_READ", "AVG_TIMER_READ", "MAX_TIMER_READ", "SUM_NUMBER_OF_BYTES_READ",
		"COUNT_WRITE", "SUM_TIMER_WRITE", "MIN_TIMER_WRITE", "AVG_TIMER_WRITE", "MAX_TIMER_WRITE", "SUM_NUMBER_OF_BYTES_WRITE",
		"COUNT_MISC", "SUM_TIMER_MISC", "MIN_TIMER_MISC", "AVG_TIMER_MISC", "MAX_TIMER_MISC",
	}
	eventColumns := []string{
		"EVENT_NAME", "COUNT_STAR", "SUM_TIMER_WAIT", "MIN_TIMER_WAIT", "AVG_TIMER_WAIT", "MAX_TIMER_WAIT",
		"COUNT_READ", "SUM_TIMER_READ", "MIN_TIMER_READ", "AVG_TIMER_READ", "MAX_TIMER_READ", "SUM_NUMBER_OF_BYTES_READ",
		"COUNT_WRITE", "SUM_TIMER_WRITE", "MIN_TIMER_WRITE", "AVG_TIMER_WRITE", "MAX_TIMER_WRITE", "SUM_NUMBER_OF_BYTES_WRITE",
		"COUNT_MISC", "SUM_TIMER_MISC", "MIN_TIMER_MISC", "AVG_TIMER_MISC", "MAX_TIMER_MISC",
	}
	name := "performance_schema.file_summary_by_event_name"
	defaults := eventColumns
	if byInstance {
		name = "performance_schema.file_summary_by_instance"
		defaults = instanceColumns
	}
	columns := requestedInformationSchemaColumns(query, defaults)
	if e != nil && !e.performanceSchemaInstrumentClassLoaded(performanceSchemaFileInstrumentNames[0]) {
		return newInformationSchemaSelectResult(name, columns, nil)
	}
	dataDir := "data"
	if e != nil {
		dataDir = e.getDataDir()
	}
	instances := performanceSchemaFileInstanceSnapshot(dataDir, nil)
	if e != nil {
		instances = performanceSchemaFileInstanceSnapshot(dataDir, e.metricsRecorder)
	}
	rows := make([][]interface{}, 0, len(instances))
	if byInstance {
		for index, instance := range instances {
			if !performanceSchemaSummaryFilterMatches(query, "file_name", instance.name) ||
				!performanceSchemaSummaryFilterMatches(query, "event_name", instance.event) {
				continue
			}
			values := performanceSchemaFileSummaryValues(instance, int64(index+1))
			if !performanceSchemaLockValuesMatch(query, values) {
				continue
			}
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
		return newInformationSchemaSelectResult(name, columns, rows)
	}
	counts := make(map[string]performanceSchemaFileEventSummary)
	for _, instance := range instances {
		summary := counts[instance.event]
		if instance.summary == nil {
			// Preserve a discoverable event row for a physical file that has not
			// produced an observable page operation in this process.
			summary.instanceCount++
		} else {
			summary.countRead += instance.summary.CountRead
			summary.sumTimerRead += instance.summary.SumTimerRead
			summary.bytesRead += instance.summary.BytesRead
			summary.minTimerRead = mergePerformanceSchemaTimerMin(summary.minTimerRead, instance.summary.MinTimerRead)
			summary.maxTimerRead = maxInt64(summary.maxTimerRead, instance.summary.MaxTimerRead)
			summary.countWrite += instance.summary.CountWrite
			summary.sumTimerWrite += instance.summary.SumTimerWrite
			summary.bytesWrite += instance.summary.BytesWrite
			summary.minTimerWrite = mergePerformanceSchemaTimerMin(summary.minTimerWrite, instance.summary.MinTimerWrite)
			summary.maxTimerWrite = maxInt64(summary.maxTimerWrite, instance.summary.MaxTimerWrite)
			summary.countMisc += instance.summary.CountMisc
			summary.sumTimerMisc += instance.summary.SumTimerMisc
			summary.minTimerMisc = mergePerformanceSchemaTimerMin(summary.minTimerMisc, instance.summary.MinTimerMisc)
			summary.maxTimerMisc = maxInt64(summary.maxTimerMisc, instance.summary.MaxTimerMisc)
		}
		counts[instance.event] = summary
	}
	events := make([]string, 0, len(counts))
	for event := range counts {
		events = append(events, event)
	}
	sort.Strings(events)
	for _, event := range events {
		if !performanceSchemaSummaryFilterMatches(query, "event_name", event) {
			continue
		}
		summary := counts[event]
		countStar := summary.countRead + summary.countWrite + summary.countMisc
		if countStar == 0 {
			countStar = summary.instanceCount
		}
		values := map[string]interface{}{
			"EVENT_NAME": event, "COUNT_STAR": countStar,
			"SUM_TIMER_WAIT": summary.sumTimerRead + summary.sumTimerWrite + summary.sumTimerMisc,
			"MIN_TIMER_WAIT": performanceSchemaTimerMin(summary.minTimerRead, summary.minTimerWrite, summary.minTimerMisc),
			"AVG_TIMER_WAIT": performanceSchemaTimerAverage(summary.sumTimerRead+summary.sumTimerWrite+summary.sumTimerMisc, summary.countRead+summary.countWrite+summary.countMisc),
			"MAX_TIMER_WAIT": maxInt64(summary.maxTimerRead, maxInt64(summary.maxTimerWrite, summary.maxTimerMisc)),
			"COUNT_READ":     summary.countRead, "SUM_TIMER_READ": summary.sumTimerRead, "MIN_TIMER_READ": summary.minTimerRead, "AVG_TIMER_READ": performanceSchemaTimerAverage(summary.sumTimerRead, summary.countRead), "MAX_TIMER_READ": summary.maxTimerRead, "SUM_NUMBER_OF_BYTES_READ": summary.bytesRead,
			"COUNT_WRITE": summary.countWrite, "SUM_TIMER_WRITE": summary.sumTimerWrite, "MIN_TIMER_WRITE": summary.minTimerWrite, "AVG_TIMER_WRITE": performanceSchemaTimerAverage(summary.sumTimerWrite, summary.countWrite), "MAX_TIMER_WRITE": summary.maxTimerWrite, "SUM_NUMBER_OF_BYTES_WRITE": summary.bytesWrite,
			"COUNT_MISC": summary.countMisc, "SUM_TIMER_MISC": summary.sumTimerMisc, "MIN_TIMER_MISC": summary.minTimerMisc, "AVG_TIMER_MISC": performanceSchemaTimerAverage(summary.sumTimerMisc, summary.countMisc), "MAX_TIMER_MISC": summary.maxTimerMisc,
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult(name, columns, rows)
}

func performanceSchemaFileSummaryValues(instance performanceSchemaFileInstance, fallbackInstance int64) map[string]interface{} {
	values := map[string]interface{}{
		"FILE_NAME": instance.name, "EVENT_NAME": instance.event, "OBJECT_INSTANCE_BEGIN": fallbackInstance,
		"COUNT_STAR": int64(0), "SUM_TIMER_WAIT": int64(0), "MIN_TIMER_WAIT": int64(0), "AVG_TIMER_WAIT": int64(0), "MAX_TIMER_WAIT": int64(0),
		"COUNT_READ": int64(0), "SUM_TIMER_READ": int64(0), "MIN_TIMER_READ": int64(0), "AVG_TIMER_READ": int64(0), "MAX_TIMER_READ": int64(0), "SUM_NUMBER_OF_BYTES_READ": int64(0),
		"COUNT_WRITE": int64(0), "SUM_TIMER_WRITE": int64(0), "MIN_TIMER_WRITE": int64(0), "AVG_TIMER_WRITE": int64(0), "MAX_TIMER_WRITE": int64(0), "SUM_NUMBER_OF_BYTES_WRITE": int64(0),
		"COUNT_MISC": int64(0), "SUM_TIMER_MISC": int64(0), "MIN_TIMER_MISC": int64(0), "AVG_TIMER_MISC": int64(0), "MAX_TIMER_MISC": int64(0),
	}
	if instance.summary == nil {
		return values
	}
	if instance.summary.ObjectInstanceBegin != 0 {
		values["OBJECT_INSTANCE_BEGIN"] = instance.summary.ObjectInstanceBegin
	}
	values["COUNT_STAR"] = instance.summary.CountRead + instance.summary.CountWrite + instance.summary.CountMisc
	values["SUM_TIMER_WAIT"] = instance.summary.SumTimerRead + instance.summary.SumTimerWrite + instance.summary.SumTimerMisc
	values["MIN_TIMER_WAIT"] = performanceSchemaTimerMin(instance.summary.MinTimerRead, instance.summary.MinTimerWrite, instance.summary.MinTimerMisc)
	values["AVG_TIMER_WAIT"] = performanceSchemaTimerAverage(instance.summary.SumTimerRead+instance.summary.SumTimerWrite+instance.summary.SumTimerMisc, instance.summary.CountRead+instance.summary.CountWrite+instance.summary.CountMisc)
	values["MAX_TIMER_WAIT"] = maxInt64(instance.summary.MaxTimerRead, maxInt64(instance.summary.MaxTimerWrite, instance.summary.MaxTimerMisc))
	values["COUNT_READ"] = instance.summary.CountRead
	values["SUM_TIMER_READ"] = instance.summary.SumTimerRead
	values["MIN_TIMER_READ"] = instance.summary.MinTimerRead
	values["AVG_TIMER_READ"] = performanceSchemaTimerAverage(instance.summary.SumTimerRead, instance.summary.CountRead)
	values["MAX_TIMER_READ"] = instance.summary.MaxTimerRead
	values["SUM_NUMBER_OF_BYTES_READ"] = instance.summary.BytesRead
	values["COUNT_WRITE"] = instance.summary.CountWrite
	values["SUM_TIMER_WRITE"] = instance.summary.SumTimerWrite
	values["MIN_TIMER_WRITE"] = instance.summary.MinTimerWrite
	values["AVG_TIMER_WRITE"] = performanceSchemaTimerAverage(instance.summary.SumTimerWrite, instance.summary.CountWrite)
	values["MAX_TIMER_WRITE"] = instance.summary.MaxTimerWrite
	values["SUM_NUMBER_OF_BYTES_WRITE"] = instance.summary.BytesWrite
	values["COUNT_MISC"] = instance.summary.CountMisc
	values["SUM_TIMER_MISC"] = instance.summary.SumTimerMisc
	values["MIN_TIMER_MISC"] = instance.summary.MinTimerMisc
	values["AVG_TIMER_MISC"] = performanceSchemaTimerAverage(instance.summary.SumTimerMisc, instance.summary.CountMisc)
	values["MAX_TIMER_MISC"] = instance.summary.MaxTimerMisc
	return values
}

func performanceSchemaTimerAverage(sum, count int64) int64 {
	if count <= 0 {
		return 0
	}
	return sum / count
}

func performanceSchemaTimerMin(values ...int64) int64 {
	minimum := int64(0)
	for _, value := range values {
		minimum = mergePerformanceSchemaTimerMin(minimum, value)
	}
	return minimum
}

func mergePerformanceSchemaTimerMin(current, candidate int64) int64 {
	if candidate <= 0 {
		return current
	}
	if current <= 0 || candidate < current {
		return candidate
	}
	return current
}

func performanceSchemaFileEventName(path string) string {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".ibd":
		return "wait/io/file/innodb/innodb_data_file"
	case ".log":
		return "wait/io/file/innodb/innodb_log_file"
	case ".frm":
		return "wait/io/file/sql/FRM"
	default:
		return "wait/io/file/sql/file"
	}
}

// resetPerformanceSchemaConnectionSummary applies MySQL's connection-table
// TRUNCATE semantics to the in-process totals: rows with no live connection
// disappear and each retained row's total becomes its current count.
func (e *XMySQLExecutor) resetPerformanceSchemaConnectionSummary(tableName string, current server.MySQLServerSession) {
	if e == nil || e.metricsRecorder == nil {
		return
	}
	sessions := make([]server.MySQLServerSession, 0)
	if e.processlistProvider != nil {
		sessions = append(sessions, e.processlistProvider()...)
	}
	if current != nil {
		seen := false
		for _, listed := range sessions {
			if listed == current {
				seen = true
				break
			}
		}
		if !seen {
			sessions = append(sessions, current)
		}
	}
	byKey := make(map[string]int64)
	for _, session := range sessions {
		if session == nil {
			continue
		}
		user, _ := session.GetParamByName("user").(string)
		if strings.TrimSpace(user) == "" {
			continue
		}
		host, _ := session.GetParamByName("host").(string)
		if strings.TrimSpace(host) == "" {
			host = "localhost"
		}
		byKey[user+"\x00"+host]++
	}
	rows := make([]observabilitymetrics.ConnectionSummaryRow, 0, len(byKey))
	for key, count := range byKey {
		parts := strings.SplitN(key, "\x00", 2)
		if len(parts) != 2 {
			continue
		}
		rows = append(rows, observabilitymetrics.ConnectionSummaryRow{
			User:             parts[0],
			Host:             parts[1],
			TotalConnections: count,
		})
	}
	e.metricsRecorder.ResetConnectionTotals(rows)

	dimensions := []string{"account", "thread"}
	switch strings.ToLower(strings.TrimSpace(tableName)) {
	case "hosts":
		dimensions = append(dimensions, "host")
	case "users":
		dimensions = append(dimensions, "user")
	}
	for _, dimension := range dimensions {
		e.metricsRecorder.ResetErrorSummaryDimension(dimension)
		e.metricsRecorder.ResetStatementSummaryDimension(dimension)
		e.metricsRecorder.ResetStatementStageSummaryDimension(dimension)
		e.metricsRecorder.ResetMemorySummaryDimension(dimension)
		e.resetPerformanceSchemaTransactionSummaryDimension(dimension)
		e.resetPerformanceSchemaWaitSummaryDimension(dimension)
	}
}

func (e *XMySQLExecutor) executePerformanceSchemaConnectionSummarySelect(query, name string, current server.MySQLServerSession) *SelectResult {
	table := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(name)), "performance_schema.")
	capacityVariable := performanceSchemaConnectionSummaryVariable(table)
	capacity := e.performanceSchemaConnectionSummaryCapacity(capacityVariable)
	sessions := make([]server.MySQLServerSession, 0)
	if e != nil && e.processlistProvider != nil {
		sessions = append(sessions, e.processlistProvider()...)
	}
	if current != nil {
		seen := false
		for _, listed := range sessions {
			if listed == current {
				seen = true
				break
			}
		}
		if !seen {
			sessions = append(sessions, current)
		}
	}

	byKey := make(map[string]*performanceSchemaConnectionSummary)
	for _, session := range sessions {
		if session == nil {
			continue
		}
		user, _ := session.GetParamByName("user").(string)
		if strings.TrimSpace(user) == "" {
			continue
		}
		host, _ := session.GetParamByName("host").(string)
		if strings.TrimSpace(host) == "" {
			host = "localhost"
		}
		key := user + "\x00" + host
		summary := byKey[key]
		if summary == nil {
			summary = &performanceSchemaConnectionSummary{user: user, host: host}
			byKey[key] = summary
		}
		summary.current++
		summary.total++
	}
	if e != nil && e.metricsRecorder != nil {
		for _, total := range e.metricsRecorder.ConnectionTotals() {
			key := total.User + "\x00" + total.Host
			summary := byKey[key]
			if summary == nil {
				summary = &performanceSchemaConnectionSummary{user: total.User, host: total.Host}
				byKey[key] = summary
			}
			if total.TotalConnections > summary.total {
				summary.total = total.TotalConnections
			}
		}
		// The connection summary views expose the maximum memory observed for
		// each account identity, not just connection counts. Memory summaries
		// are maintained independently from connection totals so the high-water
		// mark survives a client disconnect and remains available to the
		// historical accounts/hosts/users rows.
		for _, memory := range e.metricsRecorder.MemorySummaryForDimension("account") {
			if strings.TrimSpace(memory.User) == "" {
				continue
			}
			key := memory.User + "\x00" + memory.Host
			summary := byKey[key]
			if summary == nil {
				summary = &performanceSchemaConnectionSummary{user: memory.User, host: memory.Host}
				byKey[key] = summary
			}
			if memory.HighBytesUsed > summary.maxControlled {
				summary.maxControlled = memory.HighBytesUsed
			}
			if memory.HighBytesUsed > summary.maxAll {
				summary.maxAll = memory.HighBytesUsed
			}
		}
	}

	values := make([]performanceSchemaConnectionSummary, 0, len(byKey))
	for _, summary := range byKey {
		values = append(values, *summary)
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].user != values[j].user {
			return values[i].user < values[j].user
		}
		return values[i].host < values[j].host
	})

	if name == "performance_schema.users" {
		columns := []string{"USER", "CURRENT_CONNECTIONS", "TOTAL_CONNECTIONS", "MAX_SESSION_CONTROLLED_MEMORY", "MAX_SESSION_TOTAL_MEMORY"}
		byUser := make(map[string]*performanceSchemaConnectionSummary)
		for _, summary := range values {
			combined := byUser[summary.user]
			if combined == nil {
				combined = &performanceSchemaConnectionSummary{user: summary.user}
				byUser[summary.user] = combined
			}
			combined.current += summary.current
			combined.total += summary.total
			combined.maxControlled = maxInt64(combined.maxControlled, summary.maxControlled)
			combined.maxAll = maxInt64(combined.maxAll, summary.maxAll)
			combined.hosts++
		}
		userValues := make([]performanceSchemaConnectionSummary, 0, len(byUser))
		for _, summary := range byUser {
			userValues = append(userValues, *summary)
		}
		sort.Slice(userValues, func(i, j int) bool { return userValues[i].user < userValues[j].user })
		allKeys := make([]string, 0, len(userValues))
		for _, summary := range userValues {
			allKeys = append(allKeys, summary.user)
		}
		e.recordPerformanceSchemaConnectionSummaryLoss(table, allKeys, capacity)
		rows := make([][]interface{}, 0, len(userValues))
		for index, summary := range userValues {
			if capacity >= 0 && index >= capacity {
				break
			}
			if !performanceSchemaSummaryFilterMatches(query, "user", summary.user) {
				continue
			}
			row := map[string]interface{}{
				"USER": summary.user, "CURRENT_CONNECTIONS": summary.current, "TOTAL_CONNECTIONS": summary.total,
				"MAX_SESSION_CONTROLLED_MEMORY": summary.maxControlled, "MAX_SESSION_TOTAL_MEMORY": summary.maxAll,
			}
			if performanceSchemaLockValuesMatch(query, row) {
				rows = append(rows, projectInformationSchemaRow(columns, row))
			}
		}
		return newInformationSchemaSelectResult(name, columns, rows)
	}

	var columns []string
	rows := make([][]interface{}, 0, len(values))
	switch name {
	case "performance_schema.accounts":
		columns = []string{"USER", "HOST", "CURRENT_CONNECTIONS", "TOTAL_CONNECTIONS", "MAX_SESSION_CONTROLLED_MEMORY", "MAX_SESSION_TOTAL_MEMORY"}
		allKeys := make([]string, 0, len(values))
		for _, summary := range values {
			allKeys = append(allKeys, summary.user+"\x00"+summary.host)
		}
		e.recordPerformanceSchemaConnectionSummaryLoss(table, allKeys, capacity)
		for index, summary := range values {
			if capacity >= 0 && index >= capacity {
				break
			}
			if !performanceSchemaSummaryFilterMatches(query, "user", summary.user) || !performanceSchemaSummaryFilterMatches(query, "host", summary.host) {
				continue
			}
			row := map[string]interface{}{
				"USER": summary.user, "HOST": summary.host, "CURRENT_CONNECTIONS": summary.current, "TOTAL_CONNECTIONS": summary.total,
				"MAX_SESSION_CONTROLLED_MEMORY": summary.maxControlled, "MAX_SESSION_TOTAL_MEMORY": summary.maxAll,
			}
			if performanceSchemaLockValuesMatch(query, row) {
				rows = append(rows, projectInformationSchemaRow(columns, row))
			}
		}
	case "performance_schema.hosts":
		columns = []string{"HOST", "CURRENT_CONNECTIONS", "TOTAL_CONNECTIONS", "MAX_SESSION_CONTROLLED_MEMORY", "MAX_SESSION_TOTAL_MEMORY"}
		byHost := make(map[string]*performanceSchemaConnectionSummary)
		for _, summary := range values {
			combined := byHost[summary.host]
			if combined == nil {
				combined = &performanceSchemaConnectionSummary{host: summary.host}
				byHost[summary.host] = combined
			}
			combined.current += summary.current
			combined.total += summary.total
			combined.maxControlled = maxInt64(combined.maxControlled, summary.maxControlled)
			combined.maxAll = maxInt64(combined.maxAll, summary.maxAll)
		}
		hostValues := make([]performanceSchemaConnectionSummary, 0, len(byHost))
		for _, summary := range byHost {
			hostValues = append(hostValues, *summary)
		}
		sort.Slice(hostValues, func(i, j int) bool { return hostValues[i].host < hostValues[j].host })
		allKeys := make([]string, 0, len(hostValues))
		for _, summary := range hostValues {
			allKeys = append(allKeys, summary.host)
		}
		e.recordPerformanceSchemaConnectionSummaryLoss(table, allKeys, capacity)
		for index, summary := range hostValues {
			if capacity >= 0 && index >= capacity {
				break
			}
			if !performanceSchemaSummaryFilterMatches(query, "host", summary.host) {
				continue
			}
			row := map[string]interface{}{
				"HOST": summary.host, "CURRENT_CONNECTIONS": summary.current, "TOTAL_CONNECTIONS": summary.total,
				"MAX_SESSION_CONTROLLED_MEMORY": summary.maxControlled, "MAX_SESSION_TOTAL_MEMORY": summary.maxAll,
			}
			if performanceSchemaLockValuesMatch(query, row) {
				rows = append(rows, projectInformationSchemaRow(columns, row))
			}
		}
	}
	if columns == nil {
		switch name {
		case "performance_schema.users":
			columns = []string{"USER", "CURRENT_CONNECTIONS", "TOTAL_CONNECTIONS", "MAX_SESSION_CONTROLLED_MEMORY", "MAX_SESSION_TOTAL_MEMORY"}
		case "performance_schema.accounts":
			columns = []string{"USER", "HOST", "CURRENT_CONNECTIONS", "TOTAL_CONNECTIONS", "MAX_SESSION_CONTROLLED_MEMORY", "MAX_SESSION_TOTAL_MEMORY"}
		default:
			columns = []string{"HOST", "CURRENT_CONNECTIONS", "TOTAL_CONNECTIONS", "MAX_SESSION_CONTROLLED_MEMORY", "MAX_SESSION_TOTAL_MEMORY"}
		}
	}
	return newInformationSchemaSelectResult(name, columns, rows)
}

func (e *XMySQLExecutor) recordPerformanceSchemaConnectionSummaryLoss(table string, keys []string, capacity int) {
	if e == nil || capacity < 0 {
		return
	}
	sort.Strings(keys)
	unique := keys[:0]
	for _, key := range keys {
		if len(unique) == 0 || unique[len(unique)-1] != key {
			unique = append(unique, key)
		}
	}
	lostKeys := make(map[string]struct{})
	if capacity < len(unique) {
		for _, key := range unique[capacity:] {
			lostKeys[key] = struct{}{}
		}
	}
	var counter *atomic.Int64
	var stored *map[string]struct{}
	switch table {
	case "accounts":
		counter, stored = &e.performanceSchemaAccountsLost, &e.performanceSchemaAccountLostKeys
	case "hosts":
		counter, stored = &e.performanceSchemaHostsLost, &e.performanceSchemaHostLostKeys
	case "users":
		counter, stored = &e.performanceSchemaUsersLost, &e.performanceSchemaUserLostKeys
	default:
		return
	}
	e.performanceSchemaMu.Lock()
	if *stored == nil {
		*stored = make(map[string]struct{})
	}
	for key := range lostKeys {
		if _, exists := (*stored)[key]; !exists {
			(*stored)[key] = struct{}{}
			counter.Add(1)
		}
	}
	for key := range *stored {
		if _, exists := lostKeys[key]; !exists {
			delete(*stored, key)
		}
	}
	e.performanceSchemaMu.Unlock()
}

func performanceSchemaSummaryFilterMatches(query, column, value string) bool {
	expr, err := metadataPredicateFromQuery(query)
	if err != nil || expr == nil {
		return true
	}
	keep, handled, evalErr := evaluateMetadataPredicateForColumnValue(expr, column, value)
	return !handled || evalErr != nil || keep
}

func performanceSchemaSummaryNullFilterMatches(query, column string, valueIsNull bool) bool {
	expr, err := metadataPredicateFromQuery(query)
	if err != nil || expr == nil {
		return true
	}
	value := interface{}(fmt.Sprint("<nil>"))
	if valueIsNull {
		value = nil
	}
	keep, handled, evalErr := evaluateMetadataPredicateForColumnValue(expr, column, value)
	return !handled || evalErr != nil || keep
}

func (e *XMySQLExecutor) performanceSchemaWaitEdges() []manager.WaitEdge {
	if e == nil || e.lockManager == nil {
		return nil
	}
	return e.lockManager.WaitGraphSnapshot()
}

func (e *XMySQLExecutor) performanceSchemaMetadataWaitEdges() []MetadataLockWaitEdge {
	if e == nil {
		return nil
	}
	return e.getDDLCoordinator().MetadataLockWaitEdges()
}

// performanceSchemaTransactionThreadID resolves the SQL connection that owns
// a storage transaction. LockManager intentionally stores transaction
// identity, not session identity, so the live session registry is the
// authoritative bridge for Performance Schema's THREAD_ID columns.
func (e *XMySQLExecutor) performanceSchemaTransactionThreadID(transactionID uint64) interface{} {
	if e == nil || e.processlistProvider == nil || transactionID == 0 {
		return nil
	}
	for _, session := range e.processlistProvider() {
		if session == nil {
			continue
		}
		for _, key := range []string{clientStorageTransactionContextKey, replicationStorageTransactionContextKey} {
			txn, ok := session.GetParamByName(key).(*StorageTransactionContext)
			if !ok || txn == nil || txn.TransactionID != transactionID {
				continue
			}
			threadID, _, _ := performanceSchemaSessionIdentity(session)
			if threadID != 0 {
				return threadID
			}
		}
	}
	return nil
}

func (e *XMySQLExecutor) performanceSchemaTransactionThreadIDOrFallback(transactionID uint64) int64 {
	if threadID, ok := e.performanceSchemaTransactionThreadID(transactionID).(int64); ok {
		return threadID
	}
	// Keep manager-only projections usable for callers without a live session
	// registry; real sessions take the authoritative mapping above.
	return int64(transactionID)
}

func (e *XMySQLExecutor) executePerformanceSchemaDataLockWaitsSelect(query string) *SelectResult {
	defaults := []string{"ENGINE", "REQUESTING_ENGINE_LOCK_ID", "REQUESTING_ENGINE_TRANSACTION_ID", "REQUESTING_THREAD_ID", "REQUESTING_EVENT_ID", "REQUESTING_OBJECT_INSTANCE_BEGIN", "BLOCKING_ENGINE_LOCK_ID", "BLOCKING_ENGINE_TRANSACTION_ID", "BLOCKING_THREAD_ID", "BLOCKING_EVENT_ID", "BLOCKING_OBJECT_INSTANCE_BEGIN"}
	columns := requestedInformationSchemaColumns(query, defaults)
	rows := make([][]interface{}, 0)
	for _, edge := range e.performanceSchemaWaitEdges() {
		included, _ := e.performanceSchemaObservedWait("wait/lock/table/sql/handler", edge.WaitDuration)
		if !included {
			continue
		}
		values := map[string]interface{}{
			"ENGINE": "INNODB", "REQUESTING_ENGINE_LOCK_ID": fmt.Sprintf("%s:%d", edge.ResourceID, edge.WaitingTxID), "REQUESTING_ENGINE_TRANSACTION_ID": int64(edge.WaitingTxID),
			"REQUESTING_THREAD_ID": e.performanceSchemaTransactionThreadID(edge.WaitingTxID), "REQUESTING_EVENT_ID": int64(0), "REQUESTING_OBJECT_INSTANCE_BEGIN": int64(0),
			"BLOCKING_ENGINE_LOCK_ID": fmt.Sprintf("%s:%d", edge.ResourceID, edge.BlockingTxID), "BLOCKING_ENGINE_TRANSACTION_ID": int64(edge.BlockingTxID),
			"BLOCKING_THREAD_ID": e.performanceSchemaTransactionThreadID(edge.BlockingTxID), "BLOCKING_EVENT_ID": int64(0), "BLOCKING_OBJECT_INSTANCE_BEGIN": int64(0),
			"REQUESTING_LOCK_ID": fmt.Sprintf("%s:%d", edge.ResourceID, edge.WaitingTxID), "BLOCKING_LOCK_ID": fmt.Sprintf("%s:%d", edge.ResourceID, edge.BlockingTxID),
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	for _, edge := range e.performanceSchemaMetadataWaitEdges() {
		included, _ := e.performanceSchemaObservedWait("wait/lock/metadata/sql/mdl", edge.WaitDuration)
		if !included {
			continue
		}
		waitingThread := metadataLockThreadID(edge.WaitingOwner)
		blockingThread := metadataLockThreadID(edge.BlockingOwner)
		if waitingThread == nil || blockingThread == nil {
			continue
		}
		resource := "metadata:" + edge.Table
		values := map[string]interface{}{
			"ENGINE": "INNODB", "REQUESTING_ENGINE_LOCK_ID": resource, "REQUESTING_ENGINE_TRANSACTION_ID": waitingThread,
			"REQUESTING_THREAD_ID": waitingThread, "REQUESTING_EVENT_ID": int64(0), "REQUESTING_OBJECT_INSTANCE_BEGIN": int64(0),
			"BLOCKING_ENGINE_LOCK_ID": resource, "BLOCKING_ENGINE_TRANSACTION_ID": blockingThread,
			"BLOCKING_THREAD_ID": blockingThread, "BLOCKING_EVENT_ID": int64(0), "BLOCKING_OBJECT_INSTANCE_BEGIN": int64(0),
			"REQUESTING_LOCK_ID": resource, "BLOCKING_LOCK_ID": resource,
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("performance_schema.data_lock_waits", columns, rows)
}

func (e *XMySQLExecutor) executePerformanceSchemaDataLocksSelect(query string) *SelectResult {
	defaults := []string{"ENGINE", "ENGINE_LOCK_ID", "ENGINE_TRANSACTION_ID", "THREAD_ID", "EVENT_ID", "OBJECT_SCHEMA", "OBJECT_NAME", "PARTITION_NAME", "SUBPARTITION_NAME", "INDEX_NAME", "OBJECT_INSTANCE_BEGIN", "LOCK_TYPE", "LOCK_MODE", "LOCK_STATUS", "LOCK_DATA"}
	columns := requestedInformationSchemaColumns(query, defaults)
	rows := make([][]interface{}, 0)
	if e != nil && e.lockManager != nil {
		for _, lock := range e.lockManager.LockSnapshots() {
			lockStatus := "WAITING"
			if lock.Granted {
				lockStatus = "GRANTED"
			}
			if !lock.Granted {
				waitDuration := time.Since(lock.Created)
				if waitDuration < 0 {
					waitDuration = 0
				}
				included, _ := e.performanceSchemaObservedWait("wait/lock/table/sql/handler", waitDuration)
				if !included {
					continue
				}
			}
			values := map[string]interface{}{
				"ENGINE": "INNODB", "ENGINE_LOCK_ID": fmt.Sprintf("%s:%d", lock.ResourceID, lock.TransactionID), "ENGINE_TRANSACTION_ID": int64(lock.TransactionID),
				"THREAD_ID": e.performanceSchemaTransactionThreadID(lock.TransactionID), "EVENT_ID": int64(0), "OBJECT_SCHEMA": nil, "OBJECT_NAME": lock.ResourceID,
				"PARTITION_NAME": nil, "SUBPARTITION_NAME": nil, "INDEX_NAME": nil, "OBJECT_INSTANCE_BEGIN": int64(0),
				"LOCK_TYPE": performanceSchemaLockType(lock.LockType), "LOCK_MODE": performanceSchemaLockMode(lock.LockType, lock.Mode),
				"LOCK_STATUS": lockStatus, "LOCK_DATA": nil,
			}
			if !performanceSchemaLockValuesMatch(query, values) {
				continue
			}
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	for _, edge := range e.performanceSchemaWaitEdges() {
		included, _ := e.performanceSchemaObservedWait("wait/lock/table/sql/handler", edge.WaitDuration)
		if !included {
			continue
		}
		// The lock-manager snapshots above already contain both sides of this
		// wait edge. Do not append duplicate rows here.
	}
	for _, edge := range e.performanceSchemaMetadataWaitEdges() {
		included, _ := e.performanceSchemaObservedWait("wait/lock/metadata/sql/mdl", edge.WaitDuration)
		if !included {
			continue
		}
		for _, lock := range []struct {
			owner string
			state string
		}{
			{owner: edge.WaitingOwner, state: "WAITING"},
			{owner: edge.BlockingOwner, state: "GRANTED"},
		} {
			threadID := metadataLockThreadID(lock.owner)
			if threadID == nil {
				continue
			}
			values := map[string]interface{}{
				"ENGINE": "XMYSQL", "ENGINE_LOCK_ID": fmt.Sprintf("metadata:%s:%s", edge.Table, lock.owner), "ENGINE_TRANSACTION_ID": threadID,
				"THREAD_ID": threadID, "EVENT_ID": int64(0), "OBJECT_SCHEMA": nil, "OBJECT_NAME": edge.Table, "PARTITION_NAME": nil, "SUBPARTITION_NAME": nil, "INDEX_NAME": nil,
				"OBJECT_INSTANCE_BEGIN": int64(0), "LOCK_TYPE": "METADATA", "LOCK_MODE": performanceSchemaMetadataLockMode(edge.WaitingMode, lock.owner == edge.BlockingOwner, edge.BlockingMode),
				"LOCK_STATUS": lock.state, "LOCK_DATA": nil,
			}
			if !performanceSchemaLockValuesMatch(query, values) {
				continue
			}
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	return newInformationSchemaSelectResult("performance_schema.data_locks", columns, rows)
}

func performanceSchemaMetadataLockMode(waitingMode tableLockMode, blocking bool, blockingMode tableLockMode) string {
	mode := waitingMode
	if blocking {
		mode = blockingMode
	}
	switch mode {
	case tableLockWrite:
		return "EXCLUSIVE"
	case tableLockShared:
		return "SHARED"
	default:
		return "SHARED_READ"
	}
}

func (e *XMySQLExecutor) executePerformanceSchemaMetadataLocksSelect(query string) *SelectResult {
	defaults := []string{"OBJECT_TYPE", "OBJECT_SCHEMA", "OBJECT_NAME", "COLUMN_NAME", "OBJECT_INSTANCE_BEGIN", "LOCK_TYPE", "LOCK_DURATION", "LOCK_STATUS", "SOURCE", "OWNER_THREAD_ID", "OWNER_EVENT_ID"}
	columns := requestedInformationSchemaColumns(query, defaults)
	rows := make([][]interface{}, 0)
	if e == nil {
		return newInformationSchemaSelectResult("performance_schema.metadata_locks", columns, rows)
	}
	allCandidateKeys := make([]string, 0)
	locks := e.getDDLCoordinator().MetadataLocks()
	capacity := e.performanceSchemaMetadataLockCapacity()
	for _, lock := range locks {
		allCandidateKeys = append(allCandidateKeys, performanceSchemaMetadataLockKey(lock))
	}
	e.recordPerformanceSchemaMetadataLockLoss(allCandidateKeys)
	if capacity == 0 {
		locks = nil
	} else if capacity >= 0 && len(locks) > capacity {
		locks = locks[:capacity]
	}
	for _, lock := range locks {
		schema, table := compatibilityQualifiedTable(lock.Table, "")
		values := map[string]interface{}{
			"OBJECT_TYPE": "TABLE", "OBJECT_SCHEMA": schema, "OBJECT_NAME": table, "COLUMN_NAME": nil, "OBJECT_INSTANCE_BEGIN": nil,
			"LOCK_TYPE": "SHARED", "LOCK_DURATION": normalizeMetadataLockDuration(lock.Duration), "LOCK_STATUS": lock.Status,
			"SOURCE": "xmysql-server/ddl_lock_coordinator.go", "OWNER_THREAD_ID": metadataLockThreadID(lock.Owner),
			"OWNER_EVENT_ID": int64(0), "INSTRUMENTED": "YES",
		}
		if lock.Mode == tableLockDML {
			values["LOCK_TYPE"] = "SHARED_WRITE"
		} else if lock.Mode == tableLockWrite {
			values["LOCK_TYPE"] = "EXCLUSIVE"
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("performance_schema.metadata_locks", columns, rows)
}

func performanceSchemaMetadataLockKey(lock MetadataLockSnapshot) string {
	return strings.Join([]string{lock.Table, lock.Owner, lock.Status, string(lock.Mode)}, "\x00")
}

func (e *XMySQLExecutor) recordPerformanceSchemaMetadataLockLoss(keys []string) {
	if e == nil {
		return
	}
	capacity := e.performanceSchemaMetadataLockCapacity()
	if capacity < 0 {
		return
	}
	unique := append([]string(nil), keys...)
	sort.Strings(unique)
	deduped := unique[:0]
	for _, key := range unique {
		if len(deduped) == 0 || deduped[len(deduped)-1] != key {
			deduped = append(deduped, key)
		}
	}
	lostKeys := make(map[string]struct{})
	if capacity < len(deduped) {
		for _, key := range deduped[capacity:] {
			lostKeys[key] = struct{}{}
		}
	}
	e.performanceSchemaMu.Lock()
	if e.performanceSchemaMetadataLockLostKeys == nil {
		e.performanceSchemaMetadataLockLostKeys = make(map[string]struct{})
	}
	for key := range lostKeys {
		if _, exists := e.performanceSchemaMetadataLockLostKeys[key]; !exists {
			e.performanceSchemaMetadataLockLostKeys[key] = struct{}{}
			e.performanceSchemaMetadataLockLost.Add(1)
		}
	}
	for key := range e.performanceSchemaMetadataLockLostKeys {
		if _, exists := lostKeys[key]; !exists {
			delete(e.performanceSchemaMetadataLockLostKeys, key)
		}
	}
	e.performanceSchemaMu.Unlock()
}

func performanceSchemaLockValuesMatch(query string, values map[string]interface{}) bool {
	if expr, err := metadataPredicateFromQuery(query); err == nil && expr != nil {
		normalized := make(map[string]interface{}, len(values))
		for key, value := range values {
			normalized[strings.ToLower(strings.TrimSpace(key))] = value
		}
		if keep, handled, evalErr := evaluateMetadataPredicateForKnownValues(expr, normalized); evalErr == nil && handled {
			return keep
		}
	}
	return true
}

func (e *XMySQLExecutor) executePerformanceSchemaEventsWaitsSelect(query string) *SelectResult {
	return e.executePerformanceSchemaEventsWaitsSelectWithSession(query, nil)
}

func (e *XMySQLExecutor) executePerformanceSchemaEventsWaitsSelectWithSession(query string, session server.MySQLServerSession) *SelectResult {
	defaults := performanceSchemaEventsWaitColumns
	columns := requestedInformationSchemaColumns(query, defaults)
	viewName := "performance_schema.events_waits_current"
	if strings.Contains(strings.ToLower(query), "events_waits_history_long") {
		viewName = "performance_schema.events_waits_history_long"
	} else if strings.Contains(strings.ToLower(query), "events_waits_history") {
		viewName = "performance_schema.events_waits_history"
	}
	consumer := viewName[strings.LastIndex(viewName, ".")+1:]
	if e != nil && !e.performanceSchemaConsumerEnabled(consumer) {
		return newInformationSchemaSelectResult(viewName, columns, nil)
	}
	rows := make([][]interface{}, 0)
	eventSequence := int64(0)
	buildWaitValues := func(threadID int64, eventName, source, objectName, operation string, started time.Time, wait time.Duration, timed, current bool) map[string]interface{} {
		eventSequence++
		timerStart, timerEnd, timerWait := performanceSchemaWaitTimerValues(started, wait, timed, current)
		var endEventID interface{} = eventSequence
		if current {
			endEventID = nil
		}
		objectNameValue := interface{}(objectName)
		objectTypeValue := interface{}("TABLE")
		objectInstanceValue := interface{}(eventSequence)
		if strings.HasPrefix(eventName, "wait/synch/") {
			objectNameValue = nil
			objectTypeValue = nil
			if e != nil && eventName == performanceSchemaGlobalReadLockConditionInstrument {
				for _, instance := range e.performanceSchemaConditionInstances() {
					if instance.name == eventName {
						objectInstanceValue = instance.objectInstanceBegin
						break
					}
				}
			}
			if e != nil && strings.HasPrefix(eventName, "wait/synch/mutex/") {
				objectInstanceValue = e.performanceSchemaMutexObjectInstance(eventName)
			}
		}
		return map[string]interface{}{
			"THREAD_ID": threadID, "EVENT_ID": eventSequence, "END_EVENT_ID": endEventID, "EVENT_NAME": eventName,
			"SOURCE": source, "TIMER_START": timerStart, "TIMER_END": timerEnd, "TIMER_WAIT": timerWait,
			"SPINS": int64(0), "OBJECT_SCHEMA": nil, "OBJECT_NAME": objectNameValue, "INDEX_NAME": nil, "OBJECT_TYPE": objectTypeValue,
			"OBJECT_INSTANCE_BEGIN": objectInstanceValue, "NESTING_EVENT_ID": nil, "NESTING_EVENT_TYPE": nil, "OPERATION": operation,
			"NUMBER_OF_BYTES": nil, "FLAGS": int64(0),
		}
	}
	appendRow := func(values map[string]interface{}) {
		if performanceSchemaLockValuesMatch(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	for _, edge := range e.performanceSchemaWaitEdges() {
		included, wait := e.performanceSchemaObservedWait("wait/lock/table/sql/handler", edge.WaitDuration)
		if !included {
			continue
		}
		_, timed := e.performanceSchemaInstrumentSetting("wait/lock/table/sql/handler")
		values := buildWaitValues(e.performanceSchemaTransactionThreadIDOrFallback(edge.WaitingTxID), "wait/lock/table/sql/handler", "xmysql/lock_manager.go", edge.ResourceID, "lock", edge.Since, wait, timed, true)
		appendRow(values)
	}
	for _, edge := range e.performanceSchemaMetadataWaitEdges() {
		included, wait := e.performanceSchemaObservedWait("wait/lock/metadata/sql/mdl", edge.WaitDuration)
		if !included {
			continue
		}
		threadID := metadataLockThreadID(edge.WaitingOwner)
		if threadID == nil {
			continue
		}
		_, timed := e.performanceSchemaInstrumentSetting("wait/lock/metadata/sql/mdl")
		values := buildWaitValues(threadID.(int64), "wait/lock/metadata/sql/mdl", "xmysql/ddl_lock_coordinator.go", edge.Table, "metadata lock", edge.WaitStarted, wait, timed, true)
		appendRow(values)
	}
	if e != nil {
		current, _ := e.performanceSchemaGlobalReadLockWaitSnapshots(false)
		for _, wait := range current {
			included, observed := e.performanceSchemaObservedWait(performanceSchemaGlobalReadLockConditionInstrument, wait.waitDuration)
			if !included {
				continue
			}
			_, timed := e.performanceSchemaInstrumentSetting(performanceSchemaGlobalReadLockConditionInstrument)
			values := buildWaitValues(wait.threadID, performanceSchemaGlobalReadLockConditionInstrument, "xmysql/global_read_lock.go", "global_read_lock", "wait", wait.started, observed, timed, true)
			appendRow(values)
		}
		mutexCurrent, _ := e.performanceSchemaMutexWaitSnapshots(false, false)
		for _, wait := range mutexCurrent {
			included, observed := performanceSchemaRecordedWait(wait.instrumented, wait.timed, time.Since(wait.started))
			if !included {
				continue
			}
			values := buildWaitValues(wait.threadID, wait.eventName, "xmysql/performance_schema_mutex.go", "", "lock", wait.started, observed, wait.timed, true)
			appendRow(values)
		}
	}
	if viewName != "performance_schema.events_waits_current" {
		rows = rows[:0]
		if e != nil && e.lockManager != nil {
			waitHistory := e.lockManager.WaitHistorySnapshot()
			if viewName == "performance_schema.events_waits_history_long" {
				waitHistory = e.lockManager.WaitHistoryLongSnapshot()
			}
			for _, edge := range waitHistory {
				included, wait := performanceSchemaRecordedWait(edge.Instrumented, edge.Timed, edge.WaitDuration)
				if !included {
					continue
				}
				values := buildWaitValues(e.performanceSchemaTransactionThreadIDOrFallback(edge.WaitingTxID), "wait/lock/table/sql/handler", "xmysql/lock_manager.go", edge.ResourceID, "lock", edge.Since, wait, edge.Timed, false)
				appendRow(values)
			}
		}
		if e != nil {
			metadataHistory := e.getDDLCoordinator().MetadataLockWaitHistory()
			if viewName == "performance_schema.events_waits_history_long" {
				metadataHistory = e.getDDLCoordinator().MetadataLockWaitHistoryLong()
			}
			for _, edge := range metadataHistory {
				included, wait := performanceSchemaRecordedWait(edge.Instrumented, edge.Timed, edge.WaitDuration)
				if !included {
					continue
				}
				threadID := metadataLockThreadID(edge.WaitingOwner)
				if threadID == nil {
					continue
				}
				values := buildWaitValues(threadID.(int64), "wait/lock/metadata/sql/mdl", "xmysql/ddl_lock_coordinator.go", edge.Table, "metadata lock", edge.WaitStarted, wait, edge.Timed, false)
				appendRow(values)
			}
			globalReadLockHistory := e.performanceSchemaGlobalReadLockWaitHistorySnapshot(viewName == "performance_schema.events_waits_history_long")
			for _, wait := range globalReadLockHistory {
				included, observed := performanceSchemaRecordedWait(wait.instrumented, wait.timed, wait.waitDuration)
				if !included {
					continue
				}
				values := buildWaitValues(wait.threadID, performanceSchemaGlobalReadLockConditionInstrument, "xmysql/global_read_lock.go", "global_read_lock", "wait", wait.started, observed, wait.timed, false)
				appendRow(values)
			}
			_, mutexHistory := e.performanceSchemaMutexWaitSnapshots(true, viewName == "performance_schema.events_waits_history_long")
			for _, wait := range mutexHistory {
				included, observed := performanceSchemaRecordedWait(wait.instrumented, wait.timed, wait.waitDuration)
				if !included {
					continue
				}
				values := buildWaitValues(wait.threadID, wait.eventName, "xmysql/performance_schema_mutex.go", "", "lock", wait.started, observed, wait.timed, false)
				appendRow(values)
			}
		}
	}
	return newInformationSchemaSelectResult(viewName, columns, rows)
}

// executePerformanceSchemaWaitSummarySelect aggregates real bounded wait
// history together with the same live wait edges exposed by
// events_waits_current. Instrument settings control both visibility and
// whether the retained duration is reported.
func (e *XMySQLExecutor) executePerformanceSchemaWaitSummarySelect(query string, byThread bool) *SelectResult {
	return e.executePerformanceSchemaWaitSummarySelectWithDimension(query, byThread, "")
}

func (e *XMySQLExecutor) executePerformanceSchemaWaitSummarySelectWithDimension(query string, byThread bool, dimension string) *SelectResult {
	defaults := []string{"EVENT_NAME", "COUNT_STAR", "SUM_TIMER_WAIT", "MIN_TIMER_WAIT", "AVG_TIMER_WAIT", "MAX_TIMER_WAIT"}
	if byThread {
		defaults = append([]string{"THREAD_ID"}, defaults...)
	}
	columns := requestedInformationSchemaColumns(query, defaults)
	byKey := make(map[string]*performanceSchemaWaitSummary)
	resetEvents := make([]performanceSchemaWaitSummaryResetEvent, 0)
	dimensionReset := map[string]struct{}(nil)
	globalReadLockSummaryResetSequence := e.performanceSchemaGlobalReadLockWaitSummaryResetCutoff()
	mutexSummaryResetSequence := e.performanceSchemaMutexWaitSummaryResetCutoff()
	if e != nil {
		e.performanceSchemaMu.RLock()
		resetEvents = append(resetEvents, e.performanceSchemaWaitSummaryReset...)
		if dimension != "" && dimension != "global" && e.performanceSchemaWaitSummaryDimensionReset != nil {
			dimensionReset = e.performanceSchemaWaitSummaryDimensionReset[dimension]
		}
		e.performanceSchemaMu.RUnlock()
	}
	add := func(threadID int64, event, instance string, started time.Time, wait time.Duration, fromSummary bool) {
		if strings.TrimSpace(event) == "" {
			return
		}
		if fromSummary && len(dimensionReset) > 0 {
			if _, skipped := dimensionReset[performanceSchemaWaitSummaryRawKey(threadID, event, instance, started, wait)]; skipped {
				return
			}
		}
		timer := wait.Nanoseconds() * 1000
		if timer < 0 {
			timer = 0
		}
		key := fmt.Sprintf("%d\x00%s", threadID, event)
		summary := byKey[key]
		if summary == nil {
			summary = &performanceSchemaWaitSummary{threadID: threadID, event: event, min: timer, max: timer}
			byKey[key] = summary
		}
		summary.count++
		summary.sum += timer
		if !summary.hasWait || timer < summary.min {
			summary.min = timer
		}
		if !summary.hasWait || timer > summary.max {
			summary.max = timer
		}
		summary.hasWait = true
	}
	if e != nil && e.lockManager != nil {
		for _, edge := range e.lockManager.WaitSummarySnapshot() {
			included, wait := performanceSchemaRecordedWait(edge.Instrumented, edge.Timed, edge.WaitDuration)
			if included {
				add(e.performanceSchemaTransactionThreadIDOrFallback(edge.WaitingTxID), "wait/lock/table/sql/handler", edge.ResourceID, edge.Since, wait, true)
			}
		}
	}
	if e != nil {
		for _, edge := range e.getDDLCoordinator().MetadataLockWaitSummary() {
			included, wait := performanceSchemaRecordedWait(edge.Instrumented, edge.Timed, edge.WaitDuration)
			if included {
				if id, ok := metadataLockThreadID(edge.WaitingOwner).(int64); ok {
					add(id, "wait/lock/metadata/sql/mdl", edge.Table, edge.WaitStarted, wait, true)
				}
			}
		}
	}
	for _, edge := range e.performanceSchemaWaitEdges() {
		included, wait := e.performanceSchemaObservedWait("wait/lock/table/sql/handler", edge.WaitDuration)
		if included {
			add(e.performanceSchemaTransactionThreadIDOrFallback(edge.WaitingTxID), "wait/lock/table/sql/handler", edge.ResourceID, edge.Since, wait, false)
		}
	}
	for _, edge := range e.performanceSchemaMetadataWaitEdges() {
		included, wait := e.performanceSchemaObservedWait("wait/lock/metadata/sql/mdl", edge.WaitDuration)
		if included {
			threadID := metadataLockThreadID(edge.WaitingOwner)
			if id, ok := threadID.(int64); ok {
				add(id, "wait/lock/metadata/sql/mdl", edge.Table, edge.WaitStarted, wait, false)
			}
		}
	}
	if e != nil {
		current, history := e.performanceSchemaGlobalReadLockWaitSnapshots(true)
		for _, wait := range current {
			included, observed := e.performanceSchemaObservedWait(performanceSchemaGlobalReadLockConditionInstrument, wait.waitDuration)
			if included {
				add(wait.threadID, performanceSchemaGlobalReadLockConditionInstrument, "global_read_lock", wait.started, observed, false)
			}
		}
		for _, wait := range history {
			if wait.sequence <= globalReadLockSummaryResetSequence {
				continue
			}
			included, observed := performanceSchemaRecordedWait(wait.instrumented, wait.timed, wait.waitDuration)
			if included {
				add(wait.threadID, performanceSchemaGlobalReadLockConditionInstrument, "global_read_lock", wait.started, observed, true)
			}
		}
		mutexCurrent, mutexHistory := e.performanceSchemaMutexWaitSnapshots(true, true)
		for _, wait := range mutexCurrent {
			included, observed := performanceSchemaRecordedWait(wait.instrumented, wait.timed, time.Since(wait.started))
			if included {
				add(wait.threadID, wait.eventName, strconv.FormatInt(wait.objectInstanceBegin, 10), wait.started, observed, false)
			}
		}
		for _, wait := range mutexHistory {
			if wait.sequence <= mutexSummaryResetSequence {
				continue
			}
			included, observed := performanceSchemaRecordedWait(wait.instrumented, wait.timed, wait.waitDuration)
			if included {
				add(wait.threadID, wait.eventName, strconv.FormatInt(wait.objectInstanceBegin, 10), wait.started, observed, true)
			}
		}
	}
	if len(resetEvents) > 0 {
		liveEvents := make(map[string]struct{})
		for _, summary := range byKey {
			liveEvents[summary.event] = struct{}{}
		}
		for _, event := range resetEvents {
			if byThread {
				key := fmt.Sprintf("%d\x00%s", event.ThreadID, event.Event)
				if _, exists := byKey[key]; !exists {
					byKey[key] = &performanceSchemaWaitSummary{threadID: event.ThreadID, event: event.Event}
				}
				continue
			}
			if _, exists := liveEvents[event.Event]; !exists {
				byKey[fmt.Sprintf("%d\x00%s", event.ThreadID, event.Event)] = &performanceSchemaWaitSummary{
					threadID: event.ThreadID, event: event.Event,
				}
				liveEvents[event.Event] = struct{}{}
			}
		}
	}
	if byThread && dimension == "thread" && e != nil {
		e.performanceSchemaMu.RLock()
		dimensionRows := append([]performanceSchemaWaitSummaryResetEvent(nil), e.performanceSchemaWaitSummaryDimensionRows[dimension]...)
		e.performanceSchemaMu.RUnlock()
		for _, event := range dimensionRows {
			key := fmt.Sprintf("%d\x00%s", event.ThreadID, event.Event)
			if _, exists := byKey[key]; !exists {
				byKey[key] = &performanceSchemaWaitSummary{threadID: event.ThreadID, event: event.Event}
			}
		}
	}

	values := make([]performanceSchemaWaitSummary, 0, len(byKey))
	for _, summary := range byKey {
		values = append(values, *summary)
	}
	sort.Slice(values, func(i, j int) bool {
		if byThread && values[i].threadID != values[j].threadID {
			return values[i].threadID < values[j].threadID
		}
		return values[i].event < values[j].event
	})
	rows := make([][]interface{}, 0, len(values))
	if byThread {
		for _, summary := range values {
			avg := averagePerformanceSchemaTimer(summary.sum, summary.count)
			row := map[string]interface{}{
				"THREAD_ID": summary.threadID, "EVENT_NAME": summary.event, "COUNT_STAR": summary.count,
				"SUM_TIMER_WAIT": summary.sum, "MIN_TIMER_WAIT": summary.min, "AVG_TIMER_WAIT": avg,
				"MAX_TIMER_WAIT": summary.max,
			}
			if !performanceSchemaLockValuesMatch(query, row) {
				continue
			}
			if performanceSchemaLockValuesMatch(query, row) {
				rows = append(rows, projectInformationSchemaRow(columns, row))
			}
		}
		return newInformationSchemaSelectResult("performance_schema.events_waits_summary_by_thread_by_event_name", columns, rows)
	}

	global := make(map[string]*performanceSchemaWaitSummary)
	for _, summary := range values {
		combined := global[summary.event]
		if combined == nil {
			combined = &performanceSchemaWaitSummary{event: summary.event}
			global[summary.event] = combined
		}
		combined.count += summary.count
		combined.sum += summary.sum
		if summary.hasWait {
			if !combined.hasWait || summary.min < combined.min {
				combined.min = summary.min
			}
			if !combined.hasWait || summary.max > combined.max {
				combined.max = summary.max
			}
			combined.hasWait = true
		}
	}
	globalValues := make([]performanceSchemaWaitSummary, 0, len(global))
	for _, summary := range global {
		globalValues = append(globalValues, *summary)
	}
	sort.Slice(globalValues, func(i, j int) bool { return globalValues[i].event < globalValues[j].event })
	for _, summary := range globalValues {
		row := map[string]interface{}{
			"EVENT_NAME": summary.event, "COUNT_STAR": summary.count, "SUM_TIMER_WAIT": summary.sum,
			"MIN_TIMER_WAIT": summary.min, "AVG_TIMER_WAIT": averagePerformanceSchemaTimer(summary.sum, summary.count), "MAX_TIMER_WAIT": summary.max,
		}
		if !performanceSchemaLockValuesMatch(query, row) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, row))
	}
	return newInformationSchemaSelectResult("performance_schema.events_waits_summary_global_by_event_name", columns, rows)
}

func (e *XMySQLExecutor) recordPerformanceSchemaTableLockStatLoss(values []performanceSchemaTableLockWaitSummary) {
	if e == nil {
		return
	}
	capacity := e.performanceSchemaTableLockStatCapacity()
	if capacity < 0 {
		return
	}
	ordered := append([]performanceSchemaTableLockWaitSummary(nil), values...)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].objectSchema != ordered[j].objectSchema {
			return ordered[i].objectSchema < ordered[j].objectSchema
		}
		if ordered[i].objectName != ordered[j].objectName {
			return ordered[i].objectName < ordered[j].objectName
		}
		return ordered[i].objectType < ordered[j].objectType
	})
	lostKeys := make(map[string]struct{})
	if capacity < len(ordered) {
		for _, summary := range ordered[capacity:] {
			lostKeys[summary.objectType+"\x00"+summary.objectSchema+"\x00"+summary.objectName] = struct{}{}
		}
	}
	e.performanceSchemaMu.Lock()
	if e.performanceSchemaTableLockStatLostKeys == nil {
		e.performanceSchemaTableLockStatLostKeys = make(map[string]struct{})
	}
	for key := range lostKeys {
		if _, exists := e.performanceSchemaTableLockStatLostKeys[key]; !exists {
			e.performanceSchemaTableLockStatLostKeys[key] = struct{}{}
			e.performanceSchemaTableLockStatLost.Add(1)
		}
	}
	for key := range e.performanceSchemaTableLockStatLostKeys {
		if _, exists := lostKeys[key]; !exists {
			delete(e.performanceSchemaTableLockStatLostKeys, key)
		}
	}
	e.performanceSchemaMu.Unlock()
}

// executePerformanceSchemaTableLockWaitSummarySelect projects completed and
// currently observable table-lock waits into MySQL's table summary shape.
// Completed record-lock and owner-aware metadata-lock waits come from their
// bounded histories; canceled and legacy helper waits are not fabricated.
func (e *XMySQLExecutor) executePerformanceSchemaTableLockWaitSummarySelect(query string) *SelectResult {
	defaults := performanceSchemaTableLockWaitSummaryColumns
	columns := requestedInformationSchemaColumns(query, defaults)
	byKey := make(map[string]*performanceSchemaTableLockWaitSummary)
	ensure := func(objectType, objectSchema, objectName string) {
		if objectName == "" {
			return
		}
		if objectType == "TABLE" {
			setting, configured := e.performanceSchemaObjectSettingFor(objectType, objectSchema, objectName)
			if !configured || !setting.Enabled {
				return
			}
		}
		key := objectType + "\x00" + objectSchema + "\x00" + objectName
		if byKey[key] == nil {
			byKey[key] = &performanceSchemaTableLockWaitSummary{
				objectType: objectType, objectSchema: objectSchema, objectName: objectName,
			}
		}
	}
	add := func(objectType, objectSchema, objectName string, wait time.Duration, mode manager.LockType, metadata bool) {
		if objectName == "" {
			return
		}
		untimed := false
		if objectType == "TABLE" {
			setting, configured := e.performanceSchemaObjectSettingFor(objectType, objectSchema, objectName)
			if !configured || !setting.Enabled {
				return
			}
			untimed = !setting.Timed
		}
		timer := wait.Nanoseconds() * 1000
		if timer < 0 {
			timer = 0
		}
		if untimed {
			timer = 0
		}
		key := objectType + "\x00" + objectSchema + "\x00" + objectName
		summary := byKey[key]
		if summary == nil {
			summary = &performanceSchemaTableLockWaitSummary{
				objectType: objectType, objectSchema: objectSchema, objectName: objectName,
				min: timer, max: timer, readMin: timer, readMax: timer, writeMin: timer, writeMax: timer,
				miscMin: timer, miscMax: timer,
			}
			byKey[key] = summary
		}
		summary.count++
		summary.sum += timer
		if !summary.hasWait || timer < summary.min {
			summary.min = timer
		}
		if !summary.hasWait || timer > summary.max {
			summary.max = timer
		}
		summary.hasWait = true
		if metadata {
			summary.miscCount++
			summary.miscSum += timer
			if summary.miscCount == 1 || timer < summary.miscMin {
				summary.miscMin = timer
			}
			if summary.miscCount == 1 || timer > summary.miscMax {
				summary.miscMax = timer
			}
			return
		}
		if mode == manager.LOCK_S {
			summary.readCount++
			summary.readSum += timer
			if summary.readCount == 1 || timer < summary.readMin {
				summary.readMin = timer
			}
			if summary.readCount == 1 || timer > summary.readMax {
				summary.readMax = timer
			}
			return
		}
		summary.writeCount++
		summary.writeSum += timer
		if summary.writeCount == 1 || timer < summary.writeMin {
			summary.writeMin = timer
		}
		if summary.writeCount == 1 || timer > summary.writeMax {
			summary.writeMax = timer
		}
	}
	if e != nil {
		e.performanceSchemaMu.RLock()
		for _, reset := range e.performanceSchemaTableLockSummaryReset {
			ensure(reset.ObjectType, reset.ObjectSchema, reset.ObjectName)
		}
		e.performanceSchemaMu.RUnlock()
	}
	if e != nil && e.lockManager != nil {
		for _, edge := range e.lockManager.TableLockWaitSummarySnapshot() {
			included, wait := performanceSchemaRecordedWait(edge.Instrumented, edge.Timed, edge.WaitDuration)
			if included {
				add("TABLE", "", edge.ResourceID, wait, edge.LockType, false)
			}
		}
	}
	if e != nil {
		for _, edge := range e.getDDLCoordinator().MetadataTableLockWaitSummary() {
			included, wait := performanceSchemaRecordedWait(edge.Instrumented, edge.Timed, edge.WaitDuration)
			if included {
				schema, table := compatibilityQualifiedTable(edge.Table, "")
				add("TABLE", schema, table, wait, manager.LOCK_X, true)
			}
		}
	}
	for _, edge := range e.performanceSchemaWaitEdges() {
		included, wait := e.performanceSchemaObservedWait("wait/lock/table/sql/handler", edge.WaitDuration)
		if included {
			add("TABLE", "", edge.ResourceID, wait, edge.LockType, false)
		}
	}
	for _, edge := range e.performanceSchemaMetadataWaitEdges() {
		included, wait := e.performanceSchemaObservedWait("wait/lock/metadata/sql/mdl", edge.WaitDuration)
		if included {
			schema, table := compatibilityQualifiedTable(edge.Table, "")
			add("TABLE", schema, table, wait, manager.LOCK_X, true)
		}
	}

	values := make([]performanceSchemaTableLockWaitSummary, 0, len(byKey))
	for _, summary := range byKey {
		values = append(values, *summary)
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].objectSchema != values[j].objectSchema {
			return values[i].objectSchema < values[j].objectSchema
		}
		return values[i].objectName < values[j].objectName
	})
	e.recordPerformanceSchemaTableLockStatLoss(values)
	capacity := e.performanceSchemaTableLockStatCapacity()
	rows := make([][]interface{}, 0, len(values))
	for index, summary := range values {
		if capacity >= 0 && index >= capacity {
			break
		}
		row := map[string]interface{}{
			"OBJECT_TYPE": summary.objectType, "OBJECT_SCHEMA": summary.objectSchema, "OBJECT_NAME": summary.objectName,
			"COUNT_STAR": summary.count, "SUM_TIMER_WAIT": summary.sum, "MIN_TIMER_WAIT": summary.min,
			"AVG_TIMER_WAIT": averagePerformanceSchemaTimer(summary.sum, summary.count), "MAX_TIMER_WAIT": summary.max,
			"COUNT_READ": summary.readCount, "SUM_TIMER_READ": summary.readSum, "MIN_TIMER_READ": summary.readMin,
			"AVG_TIMER_READ": averagePerformanceSchemaTimer(summary.readSum, summary.readCount), "MAX_TIMER_READ": summary.readMax,
			"COUNT_WRITE": summary.writeCount, "SUM_TIMER_WRITE": summary.writeSum, "MIN_TIMER_WRITE": summary.writeMin,
			"AVG_TIMER_WRITE": averagePerformanceSchemaTimer(summary.writeSum, summary.writeCount), "MAX_TIMER_WRITE": summary.writeMax,
			// xmysql currently distinguishes only shared/read and exclusive/write
			// table-lock waits.  Those native categories map to MySQL's NORMAL
			// buckets; the other priority/concurrency categories remain zero until
			// the lock manager exposes a more detailed mode.
			"COUNT_READ_NORMAL": summary.readCount, "SUM_TIMER_READ_NORMAL": summary.readSum, "MIN_TIMER_READ_NORMAL": summary.readMin,
			"AVG_TIMER_READ_NORMAL": averagePerformanceSchemaTimer(summary.readSum, summary.readCount), "MAX_TIMER_READ_NORMAL": summary.readMax,
			"COUNT_READ_WITH_SHARED_LOCKS": int64(0), "SUM_TIMER_READ_WITH_SHARED_LOCKS": int64(0), "MIN_TIMER_READ_WITH_SHARED_LOCKS": int64(0),
			"AVG_TIMER_READ_WITH_SHARED_LOCKS": int64(0), "MAX_TIMER_READ_WITH_SHARED_LOCKS": int64(0),
			"COUNT_READ_HIGH_PRIORITY": int64(0), "SUM_TIMER_READ_HIGH_PRIORITY": int64(0), "MIN_TIMER_READ_HIGH_PRIORITY": int64(0),
			"AVG_TIMER_READ_HIGH_PRIORITY": int64(0), "MAX_TIMER_READ_HIGH_PRIORITY": int64(0),
			"COUNT_READ_NO_INSERT": int64(0), "SUM_TIMER_READ_NO_INSERT": int64(0), "MIN_TIMER_READ_NO_INSERT": int64(0),
			"AVG_TIMER_READ_NO_INSERT": int64(0), "MAX_TIMER_READ_NO_INSERT": int64(0),
			"COUNT_READ_EXTERNAL": int64(0), "SUM_TIMER_READ_EXTERNAL": int64(0), "MIN_TIMER_READ_EXTERNAL": int64(0),
			"AVG_TIMER_READ_EXTERNAL": int64(0), "MAX_TIMER_READ_EXTERNAL": int64(0),
			"COUNT_WRITE_ALLOW_WRITE": int64(0), "SUM_TIMER_WRITE_ALLOW_WRITE": int64(0), "MIN_TIMER_WRITE_ALLOW_WRITE": int64(0),
			"AVG_TIMER_WRITE_ALLOW_WRITE": int64(0), "MAX_TIMER_WRITE_ALLOW_WRITE": int64(0),
			"COUNT_WRITE_CONCURRENT_INSERT": int64(0), "SUM_TIMER_WRITE_CONCURRENT_INSERT": int64(0), "MIN_TIMER_WRITE_CONCURRENT_INSERT": int64(0),
			"AVG_TIMER_WRITE_CONCURRENT_INSERT": int64(0), "MAX_TIMER_WRITE_CONCURRENT_INSERT": int64(0),
			"COUNT_WRITE_LOW_PRIORITY": int64(0), "SUM_TIMER_WRITE_LOW_PRIORITY": int64(0), "MIN_TIMER_WRITE_LOW_PRIORITY": int64(0),
			"AVG_TIMER_WRITE_LOW_PRIORITY": int64(0), "MAX_TIMER_WRITE_LOW_PRIORITY": int64(0),
			"COUNT_WRITE_NORMAL": summary.writeCount, "SUM_TIMER_WRITE_NORMAL": summary.writeSum, "MIN_TIMER_WRITE_NORMAL": summary.writeMin,
			"AVG_TIMER_WRITE_NORMAL": averagePerformanceSchemaTimer(summary.writeSum, summary.writeCount), "MAX_TIMER_WRITE_NORMAL": summary.writeMax,
			"COUNT_WRITE_EXTERNAL": int64(0), "SUM_TIMER_WRITE_EXTERNAL": int64(0), "MIN_TIMER_WRITE_EXTERNAL": int64(0),
			"AVG_TIMER_WRITE_EXTERNAL": int64(0), "MAX_TIMER_WRITE_EXTERNAL": int64(0),
			// COUNT_MISC is retained as a query-only compatibility alias for
			// older xmysql callers; it is intentionally absent from SELECT * and
			// INFORMATION_SCHEMA.COLUMNS because MySQL 8.4 no longer exposes it.
			"COUNT_MISC": summary.miscCount, "SUM_TIMER_MISC": summary.miscSum, "MIN_TIMER_MISC": summary.miscMin,
			"AVG_TIMER_MISC": averagePerformanceSchemaTimer(summary.miscSum, summary.miscCount), "MAX_TIMER_MISC": summary.miscMax,
		}
		if !performanceSchemaLockValuesMatch(query, row) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, row))
	}
	return newInformationSchemaSelectResult("performance_schema.table_lock_waits_summary_by_table", columns, rows)
}

func averagePerformanceSchemaTimer(sum, count int64) int64 {
	if count <= 0 {
		return 0
	}
	return sum / count
}

func (e *XMySQLExecutor) executePerformanceSchemaMemorySummarySelect(query string) *SelectResult {
	defaults := []string{"EVENT_NAME", "COUNT_ALLOC", "COUNT_FREE", "SUM_NUMBER_OF_BYTES_ALLOC", "SUM_NUMBER_OF_BYTES_FREE", "LOW_COUNT_USED", "CURRENT_COUNT_USED", "HIGH_COUNT_USED", "LOW_NUMBER_OF_BYTES_USED", "CURRENT_NUMBER_OF_BYTES_USED", "HIGH_NUMBER_OF_BYTES_USED"}
	columns := requestedInformationSchemaColumns(query, defaults)
	if e != nil && !e.performanceSchemaInstrumentClassLoaded(performanceSchemaMemoryInstrumentNames[0]) {
		return newInformationSchemaSelectResult("performance_schema.memory_summary_global_by_event_name", columns, nil)
	}
	if e == nil || e.metricsRecorder == nil {
		values := map[string]interface{}{
			"EVENT_NAME": "memory/sql/THD::main_mem_root", "COUNT_ALLOC": int64(0), "COUNT_FREE": int64(0),
			"SUM_NUMBER_OF_BYTES_ALLOC": int64(0), "SUM_NUMBER_OF_BYTES_FREE": int64(0), "LOW_COUNT_USED": int64(0),
			"CURRENT_COUNT_USED": int64(0), "HIGH_COUNT_USED": int64(0), "LOW_NUMBER_OF_BYTES_USED": int64(0),
			"CURRENT_NUMBER_OF_BYTES_USED": int64(0), "HIGH_NUMBER_OF_BYTES_USED": int64(0),
		}
		return newInformationSchemaSelectResult("performance_schema.memory_summary_global_by_event_name", columns, [][]interface{}{projectInformationSchemaRow(columns, values)})
	}
	type aggregate struct{ alloc, free, bytesAlloc, bytesFree, lowCount, currentCount, highCount, lowBytes, currentBytes, highBytes int64 }
	byEvent := make(map[string]*aggregate)
	for _, summary := range e.metricsRecorder.MemorySummaryForDimension("global") {
		if !performanceSchemaSummaryFilterMatches(query, "EVENT_NAME", summary.EventName) {
			continue
		}
		total := byEvent[summary.EventName]
		if total == nil {
			total = &aggregate{}
			byEvent[summary.EventName] = total
		}
		total.alloc += summary.CountAlloc
		total.free += summary.CountFree
		total.bytesAlloc += summary.BytesAlloc
		total.bytesFree += summary.BytesFree
		total.lowCount += summary.LowCountUsed
		total.currentCount += summary.CurrentCountUsed
		total.highCount += summary.HighCountUsed
		total.lowBytes += summary.LowBytesUsed
		total.currentBytes += summary.CurrentBytesUsed
		total.highBytes += summary.HighBytesUsed
	}
	if len(byEvent) == 0 {
		byEvent["memory/sql/THD::main_mem_root"] = &aggregate{}
	}
	eventNames := make([]string, 0, len(byEvent))
	for eventName := range byEvent {
		eventNames = append(eventNames, eventName)
	}
	sort.Strings(eventNames)
	rows := make([][]interface{}, 0, len(eventNames))
	for _, eventName := range eventNames {
		total := byEvent[eventName]
		values := map[string]interface{}{
			"EVENT_NAME": eventName, "COUNT_ALLOC": total.alloc, "COUNT_FREE": total.free,
			"SUM_NUMBER_OF_BYTES_ALLOC": total.bytesAlloc, "SUM_NUMBER_OF_BYTES_FREE": total.bytesFree,
			"LOW_COUNT_USED": total.lowCount, "CURRENT_COUNT_USED": total.currentCount, "HIGH_COUNT_USED": total.highCount,
			"LOW_NUMBER_OF_BYTES_USED": total.lowBytes, "CURRENT_NUMBER_OF_BYTES_USED": total.currentBytes, "HIGH_NUMBER_OF_BYTES_USED": total.highBytes,
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("performance_schema.memory_summary_global_by_event_name", columns, rows)
}

func performanceSchemaLockType(lockType manager.LockType) string {
	if lockType == manager.LOCK_S {
		return "RECORD"
	}
	return "RECORD"
}

func performanceSchemaLockMode(lockType manager.LockType, mode manager.LockMode) string {
	if mode == manager.LOCK_MODE_TABLE {
		return "EXCLUSIVE"
	}
	if lockType == manager.LOCK_S {
		return "S"
	}
	return "X"
}

// executePerformanceSchemaShowProcesslist projects the Performance Schema
// processlist table into the legacy SHOW PROCESSLIST result shape. The
// source-backed session visibility and row data remain shared with the table
// implementation, while this path models MySQL's alternate implementation.
func (e *XMySQLExecutor) executePerformanceSchemaShowProcesslist(session server.MySQLServerSession) *SelectResult {
	base := e.executePerformanceSchemaProcesslistSelect("select * from performance_schema.processlist", session)
	columns := []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info", "Rows_sent", "Rows_examined"}
	rows := make([][]interface{}, 0, len(base.Records))
	for _, record := range base.Records {
		values := record.GetValues()
		if len(values) < 10 {
			continue
		}
		rows = append(rows, []interface{}{values[0].Raw(), values[1].Raw(), values[2].Raw(), values[3].Raw(), values[4].Raw(), values[5].Raw(), values[6].Raw(), values[7].Raw(), values[8].Raw(), values[9].Raw()})
	}
	return newInformationSchemaSelectResult("processlist", columns, rows)
}

func isPerformanceSchemaMetadataQuery(query string) bool {
	lower := strings.ToLower(strings.TrimSpace(query))
	lower = strings.ReplaceAll(lower, "`", "")
	return strings.Contains(lower, "performance_schema.")
}

func isPerformanceSchemaRegistryQuery(query string) bool {
	name := performanceSchemaTableName(query)
	if name == "" {
		return false
	}
	_, registered := performanceSchemaTableRegistry[name]
	return registered
}

func (e *XMySQLExecutor) syncPerformanceSchemaWaitInstrumentation() {
	if e == nil {
		return
	}
	tableEnabled, tableTimed := e.performanceSchemaInstrumentSetting("wait/lock/table/sql/handler")
	metadataEnabled, metadataTimed := e.performanceSchemaInstrumentSetting("wait/lock/metadata/sql/mdl")
	if e.lockManager != nil {
		e.lockManager.SetPerformanceSchemaWaitInstrumentation(tableEnabled, tableTimed)
	}
	if e.ddlCoordinator != nil {
		e.ddlCoordinator.SetPerformanceSchemaWaitInstrumentation(metadataEnabled, metadataTimed)
	}
}

type performanceSchemaMutation struct {
	kind, table, columns, values, assignments, where string
}

type performanceSchemaSetupPredicate struct {
	operator string
	values   []string
	nullTest *bool
}

type performanceSchemaFileInstance struct {
	name      string
	event     string
	openCount int64
	summary   *observabilitymetrics.FileSummaryRow
}

type performanceSchemaFileEventSummary struct {
	instanceCount int64
	countRead     int64
	sumTimerRead  int64
	bytesRead     int64
	minTimerRead  int64
	maxTimerRead  int64
	countWrite    int64
	sumTimerWrite int64
	bytesWrite    int64
	minTimerWrite int64
	maxTimerWrite int64
	countMisc     int64
	sumTimerMisc  int64
	minTimerMisc  int64
	maxTimerMisc  int64
}

type performanceSchemaConnectionSummary struct {
	user, host            string
	current, total, hosts int64
	maxControlled, maxAll int64
}

type performanceSchemaWaitSummary struct {
	threadID int64
	event    string
	hasWait  bool
	count    int64
	sum      int64
	min      int64
	max      int64
}

type performanceSchemaTableLockWaitSummary struct {
	objectType   string
	objectSchema string
	objectName   string
	hasWait      bool
	count        int64
	sum          int64
	min          int64
	max          int64
	readCount    int64
	readSum      int64
	readMin      int64
	readMax      int64
	writeCount   int64
	writeSum     int64
	writeMin     int64
	writeMax     int64
	miscCount    int64
	miscSum      int64
	miscMin      int64
	miscMax      int64
}
