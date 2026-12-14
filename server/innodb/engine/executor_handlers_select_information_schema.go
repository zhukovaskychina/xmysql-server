package engine

import (
	"context"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// stripLeadingSQLComments returns the query with leading whitespace and SQL
// comments removed. Clients such as DataGrip prefix statements with a
// /* ApplicationName=... */ comment, which must not hide the leading verb
// from the routing checks in executeInformationSchemaMetadataSelect.
func stripLeadingSQLComments(query string) string {
	s := strings.TrimSpace(query)
	for {
		switch {
		case strings.HasPrefix(s, "/*"):
			end := strings.Index(s[2:], "*/")
			if end < 0 {
				return s
			}
			s = strings.TrimSpace(s[2+end+2:])
		case strings.HasPrefix(s, "--"), strings.HasPrefix(s, "#"):
			nl := strings.IndexByte(s, '\n')
			if nl < 0 {
				return ""
			}
			s = strings.TrimSpace(s[nl+1:])
		default:
			return s
		}
	}
}

func (e *XMySQLExecutor) executeInformationSchemaMetadataSelect(query string, sessions ...server.MySQLServerSession) (*SelectResult, bool, error) {
	// This compatibility handler is intentionally limited to read statements.
	// Metadata table names can also appear in DDL/DML (for example
	// TRUNCATE performance_schema.log_status); those statements must continue
	// through the normal parser so their statement-specific semantics apply.
	trimmed := stripLeadingSQLComments(strings.ToLower(query))
	if !strings.HasPrefix(trimmed, "select") &&
		!strings.HasPrefix(trimmed, "show") &&
		!strings.HasPrefix(trimmed, "describe") &&
		!strings.HasPrefix(trimmed, "desc ") &&
		!strings.HasPrefix(trimmed, "explain") &&
		!strings.HasPrefix(trimmed, "with ") {
		return nil, false, nil
	}
	if !isInformationSchemaMetadataQuery(query) && !isMySQLMetadataQuery(query) && !isPerformanceSchemaMetadataQuery(query) {
		return nil, false, nil
	}

	lower := strings.ToLower(query)
	// Routing below matches literal "schema.table" text, but clients such as
	// DataGrip quote identifiers as `schema`.`table`. Strip backticks for the
	// text-based checks; the AST guard above already decided this is a
	// metadata query, and execution still uses the original query.
	lower = strings.ReplaceAll(lower, "`", "")
	var session server.MySQLServerSession
	if len(sessions) > 0 {
		session = sessions[0]
	}
	if isPerformanceSchemaMetadataQuery(query) {
		if err := e.checkPerformanceSchemaTableSelectPrivileges(session, query); err != nil {
			return nil, true, err
		}
	}
	if isMySQLMetadataQuery(query) {
		if err := e.checkMySQLMetadataTableSelectPrivileges(session, query); err != nil {
			return nil, true, err
		}
	}
	if err := e.checkInformationSchemaProcessPrivileges(session, query); err != nil {
		return nil, true, err
	}
	registryName := informationSchemaRegistryTableName(lower)
	switch {
	case strings.Contains(lower, "information_schema.processlist"):
		return e.executeProcesslistSelect(session, query), true, nil
	case registryName == "innodb_tablespaces" || registryName == "innodb_datafiles" || registryName == "innodb_tables" || registryName == "innodb_session_temp_tablespaces":
		switch registryName {
		case "innodb_tablespaces":
			return e.executeInformationSchemaInnoDBTablespacesSelect(query), true, nil
		case "innodb_datafiles":
			return e.executeInformationSchemaInnoDBDatafilesSelect(query), true, nil
		case "innodb_tables":
			return e.executeInformationSchemaInnoDBTablesSelect(query), true, nil
		case "innodb_session_temp_tablespaces":
			return e.executeInformationSchemaTemporaryTablesSelect(query, session, "innodb_session_temp_tablespaces"), true, nil
		default:
			return nil, false, nil
		}
	case strings.Contains(lower, "information_schema.innodb_buffer_pool_stats"),
		strings.Contains(lower, "information_schema.innodb_buffer_page_lru"),
		strings.Contains(lower, "information_schema.innodb_buffer_page"):
		if session != nil && !sessionHasProcessPrivilege(session) {
			return nil, true, fmt.Errorf("Access denied; you need (at least one of) the PROCESS privilege(s) for this operation")
		}
		if strings.Contains(lower, "information_schema.innodb_buffer_pool_stats") {
			return e.executeInformationSchemaInnoDBBufferPoolStatsSelect(query), true, nil
		}
		return e.executeInformationSchemaInnoDBBufferPagesSelect(query, strings.Contains(lower, "information_schema.innodb_buffer_page_lru")), true, nil
	case strings.Contains(lower, "information_schema.innodb_cmp"):
		if session != nil && !sessionHasProcessPrivilege(session) {
			return nil, true, fmt.Errorf("Access denied; you need (at least one of) the PROCESS privilege(s) for this operation")
		}
		name := informationSchemaRegistryTableName(query)
		return e.executeInformationSchemaInnoDBCompressionSelect(query, name), true, nil
	case strings.Contains(lower, "information_schema.innodb_tablespaces_brief"):
		if session != nil && !sessionHasProcessPrivilege(session) {
			return nil, true, fmt.Errorf("Access denied; you need (at least one of) the PROCESS privilege(s) for this operation")
		}
		return e.executeInformationSchemaInnoDBTablespacesBriefSelect(query), true, nil
	case isInformationSchemaRegistryQuery(lower):
		return e.executeInformationSchemaRegistrySelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.enabled_roles"):
		return e.executeInformationSchemaEnabledRolesSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.applicable_roles"):
		return e.executeInformationSchemaApplicableRolesSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.administrable_role_authorizations"):
		return e.executeInformationSchemaAdministrableRoleAuthorizationsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.role_table_grants"):
		return e.executeInformationSchemaRoleTableGrantsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.role_column_grants"):
		return e.executeInformationSchemaRoleColumnGrantsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.role_routine_grants"):
		return e.executeInformationSchemaRoleRoutineGrantsSelect(session, query), true, nil
	case strings.Contains(lower, "information_schema.innodb_tablespaces"):
		return e.executeInformationSchemaInnoDBTablespacesSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_datafiles"):
		return e.executeInformationSchemaInnoDBDatafilesSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_tablestats"):
		return e.executeInformationSchemaInnoDBTableStatsSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_indexes"):
		return e.executeInformationSchemaInnoDBIndexesSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_columns"):
		return e.executeInformationSchemaInnoDBColumnsSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_metrics"):
		if session != nil && !sessionHasProcessPrivilege(session) {
			return nil, true, fmt.Errorf("Access denied; you need (at least one of) the PROCESS privilege(s) for this operation")
		}
		return e.executeInformationSchemaInnoDBMetricsSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_foreign_cols"):
		return e.executeInformationSchemaInnoDBForeignColsSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_foreign"):
		return e.executeInformationSchemaInnoDBForeignSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_trx"):
		if session != nil && !sessionHasProcessPrivilege(session) {
			return nil, true, fmt.Errorf("Access denied; you need (at least one of) the PROCESS privilege(s) for this operation")
		}
		return e.executeInformationSchemaInnoDBTrxSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_lock_waits"):
		return e.executeInformationSchemaInnoDBLockWaitsSelect(query), true, nil
	case strings.Contains(lower, "information_schema.innodb_locks"):
		return e.executeInformationSchemaInnoDBLocksSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.log_status"):
		if session != nil && !sessionHasBackupAdminPrivilege(session) {
			return nil, true, fmt.Errorf("Access denied; you need (at least one of) the BACKUP_ADMIN privilege(s) for this operation")
		}
		return e.executePerformanceSchemaReplicationSelect(query, "log_status"), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_summary_by_digest"):
		return e.executePerformanceSchemaStatementsSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_summary_by_program"):
		return e.executePerformanceSchemaProgramSummarySelect(query), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_current"):
		return e.executePerformanceSchemaStatementHistorySelectWithSession("performance_schema.events_statements_current", true, session, query), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_history_long"):
		return e.executePerformanceSchemaStatementHistorySelectWithSession("performance_schema.events_statements_history_long", false, session, query), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_history"):
		return e.executePerformanceSchemaStatementHistorySelectWithSession("performance_schema.events_statements_history", false, session, query), true, nil
	case strings.Contains(lower, "performance_schema.events_stages_current"):
		return e.executePerformanceSchemaStageHistorySelectWithSession("performance_schema.events_stages_current", true, session, query), true, nil
	case strings.Contains(lower, "performance_schema.events_stages_history_long"):
		return e.executePerformanceSchemaStageHistorySelectWithSession("performance_schema.events_stages_history_long", false, session, query), true, nil
	case strings.Contains(lower, "performance_schema.events_stages_history"):
		return e.executePerformanceSchemaStageHistorySelectWithSession("performance_schema.events_stages_history", false, session, query), true, nil
	case strings.Contains(lower, "performance_schema.events_transactions_current"):
		return e.executePerformanceSchemaTransactionsSelect(query, session, "performance_schema.events_transactions_current"), true, nil
	case strings.Contains(lower, "performance_schema.events_transactions_history_long"):
		return e.executePerformanceSchemaTransactionsSelect(query, session, "performance_schema.events_transactions_history_long"), true, nil
	case strings.Contains(lower, "performance_schema.events_transactions_history"):
		return e.executePerformanceSchemaTransactionsSelect(query, session, "performance_schema.events_transactions_history"), true, nil
	case strings.Contains(lower, "performance_schema.events_stages_summary_by_thread_by_event_name"):
		return e.executePerformanceSchemaStageSummarySelect(query, true), true, nil
	case strings.Contains(lower, "performance_schema.events_stages_summary_by_account_by_event_name"):
		return e.executePerformanceSchemaStageSummaryRegistrySelect(query, "account"), true, nil
	case strings.Contains(lower, "performance_schema.events_stages_summary_by_host_by_event_name"):
		return e.executePerformanceSchemaStageSummaryRegistrySelect(query, "host"), true, nil
	case strings.Contains(lower, "performance_schema.events_stages_summary_by_user_by_event_name"):
		return e.executePerformanceSchemaStageSummaryRegistrySelect(query, "user"), true, nil
	case strings.Contains(lower, "performance_schema.events_stages_summary_global_by_event_name"):
		return e.executePerformanceSchemaStageSummarySelect(query, false), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_summary_by_thread_by_event_name"):
		return e.executePerformanceSchemaStatementSummaryRegistrySelect(query, "thread"), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_summary_by_account_by_event_name"):
		return e.executePerformanceSchemaStatementSummaryRegistrySelect(query, "account"), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_summary_by_host_by_event_name"):
		return e.executePerformanceSchemaStatementSummaryRegistrySelect(query, "host"), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_summary_by_user_by_event_name"):
		return e.executePerformanceSchemaStatementSummaryRegistrySelect(query, "user"), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_summary_global_by_event_name"):
		return e.executePerformanceSchemaStatementSummaryRegistrySelect(query, "global"), true, nil
	case strings.Contains(lower, "performance_schema.events_transactions_summary_by_thread_by_event_name"):
		return e.executePerformanceSchemaTransactionSummaryRegistrySelect(query, "thread"), true, nil
	case strings.Contains(lower, "performance_schema.events_transactions_summary_by_account_by_event_name"):
		return e.executePerformanceSchemaTransactionSummaryRegistrySelect(query, "account"), true, nil
	case strings.Contains(lower, "performance_schema.events_transactions_summary_by_host_by_event_name"):
		return e.executePerformanceSchemaTransactionSummaryRegistrySelect(query, "host"), true, nil
	case strings.Contains(lower, "performance_schema.events_transactions_summary_by_user_by_event_name"):
		return e.executePerformanceSchemaTransactionSummaryRegistrySelect(query, "user"), true, nil
	case strings.Contains(lower, "performance_schema.events_transactions_summary_global_by_event_name"):
		return e.executePerformanceSchemaTransactionSummaryRegistrySelect(query, "global"), true, nil
	case strings.Contains(lower, "performance_schema.data_lock_waits"):
		return e.executePerformanceSchemaDataLockWaitsSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.data_locks"):
		return e.executePerformanceSchemaDataLocksSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.metadata_locks"):
		return e.executePerformanceSchemaMetadataLocksSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_summary_by_thread_by_event_name"):
		return e.executePerformanceSchemaWaitSummarySelectWithDimension(query, true, "thread"), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_summary_by_instance"):
		return e.executePerformanceSchemaWaitSummaryByInstanceSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_summary_by_account_by_event_name"):
		return e.executePerformanceSchemaWaitSummaryRegistrySelect(query, "account"), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_summary_by_host_by_event_name"):
		return e.executePerformanceSchemaWaitSummaryRegistrySelect(query, "host"), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_summary_by_user_by_event_name"):
		return e.executePerformanceSchemaWaitSummaryRegistrySelect(query, "user"), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_summary_global_by_event_name"):
		return e.executePerformanceSchemaWaitSummarySelect(query, false), true, nil
	case strings.Contains(lower, "performance_schema.table_lock_waits_summary_by_table"):
		return e.executePerformanceSchemaTableLockWaitSummarySelect(query), true, nil
	case strings.Contains(lower, "performance_schema.table_io_waits_summary_by_index_usage"):
		return e.executePerformanceSchemaTableIOSummarySelect(query, true), true, nil
	case strings.Contains(lower, "performance_schema.table_io_waits_summary_by_table"):
		return e.executePerformanceSchemaTableIOSummarySelect(query, false), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_current"):
		return e.executePerformanceSchemaEventsWaitsSelectWithSession(query, session), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_history"):
		return e.executePerformanceSchemaEventsWaitsSelectWithSession(query, session), true, nil
	case strings.Contains(lower, "performance_schema.events_waits_history_long"):
		return e.executePerformanceSchemaEventsWaitsSelectWithSession(query, session), true, nil
	case strings.Contains(lower, "performance_schema.memory_summary_global_by_event_name"):
		return e.executePerformanceSchemaMemorySummarySelect(query), true, nil
	case strings.Contains(lower, "performance_schema.memory_summary_by_thread_by_event_name"):
		return e.executePerformanceSchemaMemorySummaryByThreadSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.memory_summary_by_account_by_event_name"):
		return e.executePerformanceSchemaMemorySummaryByIdentitySelect(query, "account"), true, nil
	case strings.Contains(lower, "performance_schema.memory_summary_by_host_by_event_name"):
		return e.executePerformanceSchemaMemorySummaryByIdentitySelect(query, "host"), true, nil
	case strings.Contains(lower, "performance_schema.memory_summary_by_user_by_event_name"):
		return e.executePerformanceSchemaMemorySummaryByIdentitySelect(query, "user"), true, nil
	case strings.Contains(lower, "performance_schema.performance_timers"):
		return e.executePerformanceSchemaPerformanceTimersSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.host_cache"):
		return e.executePerformanceSchemaHostCacheSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.mutex_instances"):
		return e.executePerformanceSchemaSyncInstancesSelect(query, "performance_schema.mutex_instances"), true, nil
	case strings.Contains(lower, "performance_schema.cond_instances"):
		return e.executePerformanceSchemaSyncInstancesSelect(query, "performance_schema.cond_instances"), true, nil
	case strings.Contains(lower, "performance_schema.rwlock_instances"):
		return e.executePerformanceSchemaSyncInstancesSelect(query, "performance_schema.rwlock_instances"), true, nil
	case strings.Contains(lower, "performance_schema.objects_summary_global_by_type"):
		return e.executePerformanceSchemaObjectsSummarySelect(query), true, nil
	case strings.Contains(lower, "performance_schema.threads"):
		if session != nil {
			if err := e.checkTablePrivilege(&ExecutionContext{Session: session}, "performance_schema", "threads", "SELECT"); err != nil {
				return nil, true, err
			}
		}
		return e.executePerformanceSchemaThreadsSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.setup_threads"):
		return e.executePerformanceSchemaSetupThreadsSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.session_connect_attrs"):
		return e.executePerformanceSchemaSessionConnectAttrsSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.session_account_connect_attrs"):
		return e.executePerformanceSchemaSessionAccountConnectAttrsSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.socket_instances"):
		return e.executePerformanceSchemaSocketInstancesSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.socket_summary_by_instance"):
		return e.executePerformanceSchemaSocketSummarySelect(query, session, true), true, nil
	case strings.Contains(lower, "performance_schema.socket_summary_by_event_name"):
		return e.executePerformanceSchemaSocketSummarySelect(query, session, false), true, nil
	case strings.Contains(lower, "performance_schema.file_instances"):
		return e.executePerformanceSchemaFileInstancesSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.file_summary_by_instance"):
		return e.executePerformanceSchemaFileSummarySelect(query, true), true, nil
	case strings.Contains(lower, "performance_schema.file_summary_by_event_name"):
		return e.executePerformanceSchemaFileSummarySelect(query, false), true, nil
	case strings.Contains(lower, "performance_schema.users"):
		return e.executePerformanceSchemaConnectionSummarySelect(query, "performance_schema.users", session), true, nil
	case strings.Contains(lower, "performance_schema.accounts"):
		return e.executePerformanceSchemaConnectionSummarySelect(query, "performance_schema.accounts", session), true, nil
	case strings.Contains(lower, "performance_schema.hosts"):
		return e.executePerformanceSchemaConnectionSummarySelect(query, "performance_schema.hosts", session), true, nil
	case strings.Contains(lower, "performance_schema.setup_consumers"):
		return e.executePerformanceSchemaSetupConsumersSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.setup_instruments"):
		return e.executePerformanceSchemaSetupInstrumentsSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.setup_actors"):
		return e.executePerformanceSchemaSetupActorsSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.setup_objects"):
		return e.executePerformanceSchemaSetupObjectsSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.setup_timers"):
		return e.executePerformanceSchemaSetupTimersSelect(query), true, nil
	case strings.Contains(lower, "performance_schema.table_handles"):
		return e.executePerformanceSchemaTableHandlesSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.global_variables"):
		return e.executePerformanceSchemaVariablesSelect("performance_schema.global_variables", query), true, nil
	case strings.Contains(lower, "performance_schema.session_variables"):
		return e.executePerformanceSchemaSessionVariablesSelect("performance_schema.session_variables", query, session), true, nil
	case strings.Contains(lower, "performance_schema.global_status"):
		return e.executePerformanceSchemaStatusSelect("performance_schema.global_status", query, session), true, nil
	case strings.Contains(lower, "performance_schema.session_status"):
		return e.executePerformanceSchemaStatusSelect("performance_schema.session_status", query, session), true, nil
	case strings.Contains(lower, "performance_schema.replication_"):
		return e.executePerformanceSchemaReplicationSelect(query, performanceSchemaTableName(query)), true, nil
	case strings.Contains(lower, "performance_schema.replication_connection_status"):
		return e.executePerformanceSchemaReplicationSelect(query, "replication_connection_status"), true, nil
	case strings.Contains(lower, "performance_schema.replication_applier_status"):
		return e.executePerformanceSchemaReplicationSelect(query, "replication_applier_status"), true, nil
	case strings.Contains(lower, "performance_schema.replication_connection_configuration"):
		return e.executePerformanceSchemaReplicationSelect(query, "replication_connection_configuration"), true, nil
	case strings.Contains(lower, "performance_schema.replication_applier_configuration"):
		return e.executePerformanceSchemaReplicationSelect(query, "replication_applier_configuration"), true, nil
	case strings.Contains(lower, "performance_schema.log_status"):
		return e.executePerformanceSchemaReplicationSelect(query, "log_status"), true, nil
	case strings.Contains(lower, "performance_schema.status_by_account"):
		return e.executePerformanceSchemaSessionRuntimeRegistrySelect(query, "status_by_account", session), true, nil
	case strings.Contains(lower, "performance_schema.status_by_host"):
		return e.executePerformanceSchemaSessionRuntimeRegistrySelect(query, "status_by_host", session), true, nil
	case strings.Contains(lower, "performance_schema.status_by_thread"):
		return e.executePerformanceSchemaSessionRuntimeRegistrySelect(query, "status_by_thread", session), true, nil
	case strings.Contains(lower, "performance_schema.status_by_user"):
		return e.executePerformanceSchemaSessionRuntimeRegistrySelect(query, "status_by_user", session), true, nil
	case strings.Contains(lower, "performance_schema.variables_by_thread"):
		return e.executePerformanceSchemaSessionRuntimeRegistrySelect(query, "variables_by_thread", session), true, nil
	case strings.Contains(lower, "performance_schema.user_variables_by_thread"):
		return e.executePerformanceSchemaSessionRuntimeRegistrySelect(query, "user_variables_by_thread", session), true, nil
	case strings.Contains(lower, "performance_schema.prepared_statements_instances"):
		return e.executePerformanceSchemaPreparedStatementsSelect(query, session), true, nil
	case strings.Contains(lower, "performance_schema.events_errors_summary_by_account_by_error"):
		return e.executePerformanceSchemaErrorSummarySelect(query, "events_errors_summary_by_account_by_error"), true, nil
	case strings.Contains(lower, "performance_schema.events_errors_summary_by_host_by_error"):
		return e.executePerformanceSchemaErrorSummarySelect(query, "events_errors_summary_by_host_by_error"), true, nil
	case strings.Contains(lower, "performance_schema.events_errors_summary_by_thread_by_error"):
		return e.executePerformanceSchemaErrorSummarySelect(query, "events_errors_summary_by_thread_by_error"), true, nil
	case strings.Contains(lower, "performance_schema.events_errors_summary_by_user_by_error"):
		return e.executePerformanceSchemaErrorSummarySelect(query, "events_errors_summary_by_user_by_error"), true, nil
	case strings.Contains(lower, "performance_schema.events_errors_summary_global_by_error"):
		return e.executePerformanceSchemaErrorSummarySelect(query, "events_errors_summary_global_by_error"), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_histogram_by_digest"):
		return e.executePerformanceSchemaStatementHistogramSelect(query, true), true, nil
	case strings.Contains(lower, "performance_schema.events_statements_histogram_global"):
		return e.executePerformanceSchemaStatementHistogramSelect(query, false), true, nil
	case isPerformanceSchemaRegistryQuery(lower):
		return e.executePerformanceSchemaRegistrySelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.system_variables"):
		return e.executePerformanceSchemaVariablesSelect("information_schema.system_variables", query), true, nil
	case strings.Contains(lower, "information_schema.global_variables"):
		return e.executePerformanceSchemaVariablesSelect("information_schema.global_variables", query), true, nil
	case strings.Contains(lower, "information_schema.session_variables"):
		return e.executePerformanceSchemaSessionVariablesSelect("information_schema.session_variables", query, session), true, nil
	case strings.Contains(lower, "information_schema.column_privileges") &&
		strings.Contains(lower, "information_schema.table_privileges") &&
		strings.Contains(lower, " union all "):
		return e.executeInformationSchemaPrivilegesUnionAll(query, session), true, nil
	case strings.Contains(lower, "information_schema.column_privileges") &&
		strings.Contains(lower, "information_schema.table_privileges") &&
		(strings.Contains(lower, " union distinct ") || strings.Contains(lower, " union ")):
		return e.executeInformationSchemaPrivilegesUnionDistinct(query, session), true, nil
	case (strings.Contains(lower, "information_schema.column_privileges") || strings.Contains(lower, "information_schema.table_privileges")) &&
		(strings.Contains(lower, " intersect ") || strings.Contains(lower, " except ")):
		return e.executeInformationSchemaPrivilegesIntersectExcept(query, session), true, nil
	case strings.Contains(lower, "information_schema.tablespaces"):
		return e.executeInformationSchemaTablespacesSelect(query), true, nil
	case strings.Contains(lower, "information_schema.tables"):
		return e.executeInformationSchemaTablesSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.schemata"):
		return e.executeInformationSchemaSchemataSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.columns"):
		return e.executeInformationSchemaColumnsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.routines"):
		result, err := e.executeInformationSchemaRoutinesSelect(query, session)
		return result, true, err
	case strings.Contains(lower, "information_schema.parameters"):
		result, err := e.executeInformationSchemaParametersSelect(query, session)
		return result, true, err
	case strings.Contains(lower, "information_schema.statistics"):
		return e.executeInformationSchemaStatisticsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.key_column_usage"):
		return e.executeInformationSchemaKeyColumnUsageSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.table_constraints"):
		return e.executeInformationSchemaTableConstraintsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.check_constraints"):
		return e.executeInformationSchemaCheckConstraintsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.referential_constraints"):
		return e.executeInformationSchemaReferentialConstraintsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.column_privileges"):
		return e.executeInformationSchemaColumnPrivilegesSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.table_privileges"):
		return e.executeInformationSchemaTablePrivilegesSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.views"):
		return e.executeInformationSchemaViewsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.partitions"):
		return e.executeInformationSchemaPartitionsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.triggers"):
		result, err := e.executeInformationSchemaTriggersSelect(query, session)
		return result, true, err
	case strings.Contains(lower, "information_schema.events"):
		result, err := e.executeInformationSchemaEventsSelect(query, session)
		return result, true, err
	case strings.Contains(lower, "information_schema.collations"):
		return executeInformationSchemaCollationsSelect(query), true, nil
	case strings.Contains(lower, "information_schema.character_sets"):
		return executeInformationSchemaCharacterSetsSelect(query), true, nil
	case strings.Contains(lower, "information_schema.engines"):
		return executeInformationSchemaEnginesSelect(query), true, nil
	case strings.Contains(lower, "information_schema.plugins"):
		return executeInformationSchemaPluginsSelect(query), true, nil
	case strings.Contains(lower, "information_schema.column_statistics"):
		return e.executeInformationSchemaColumnStatisticsSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.files"):
		return e.executeInformationSchemaFilesSelect(query), true, nil
	case strings.Contains(lower, "information_schema.user_privileges"):
		return e.executeInformationSchemaUserPrivilegesSelect(query, session), true, nil
	case strings.Contains(lower, "information_schema.schema_privileges"):
		return e.executeInformationSchemaSchemaPrivilegesSelect(query, session), true, nil
	case strings.Contains(lower, "mysql.procs_priv"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "procs_priv"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLProcsPrivSelect(query), true, nil
	case strings.Contains(lower, "mysql.proxies_priv"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "proxies_priv"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLProxiesPrivSelect(query), true, nil
	case strings.Contains(lower, "mysql.global_grants"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "global_grants"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLGlobalGrantsSelect(query), true, nil
	case strings.Contains(lower, "mysql.role_edges"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "role_edges"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLRoleEdgesSelect(query), true, nil
	case strings.Contains(lower, "mysql.default_roles"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "default_roles"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLDefaultRolesSelect(query), true, nil
	case strings.Contains(lower, "mysql.component"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "component"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLSystemTableSelect(query, session, "component"), true, nil
	case strings.Contains(lower, "mysql.password_history"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "password_history"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLSystemTableSelect(query, session, "password_history"), true, nil
	case strings.Contains(lower, "mysql.server_cost"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "server_cost"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLSystemTableSelect(query, session, "server_cost"), true, nil
	case strings.Contains(lower, "mysql.engine_cost"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "engine_cost"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLSystemTableSelect(query, session, "engine_cost"), true, nil
	case strings.Contains(lower, "information_schema.xmysql_vector_index_progress"):
		return e.executeInformationSchemaVectorIndexProgressSelect(query), true, nil
	case strings.Contains(lower, "information_schema.xmysql_vector_indexes"):
		return e.executeInformationSchemaVectorIndexesSelect(query), true, nil
	case strings.Contains(lower, "mysql.xmysql_vector_indexes"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "xmysql_vector_indexes"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLVectorIndexesSelect(query), true, nil
	case strings.Contains(lower, "mysql.user"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "user"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLUserSelect(query), true, nil
	case strings.Contains(lower, "mysql.db"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "db"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLDBSelect(query), true, nil
	case strings.Contains(lower, "mysql.tables_priv"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "tables_priv"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLTablesPrivSelect(query), true, nil
	case strings.Contains(lower, "mysql.columns_priv"):
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, "columns_priv"); err != nil {
			return nil, true, err
		}
		return e.executeMySQLColumnsPrivSelect(query), true, nil
	default:
		return nil, false, nil
	}
}

// checkMySQLMetadataTableSelectPrivilege closes the privilege-dispatch hole
// for virtual mysql grant tables. They are handled before the physical SELECT
// planner, so they must enforce their own table-level SELECT check.
func (e *XMySQLExecutor) checkMySQLMetadataTableSelectPrivilege(session server.MySQLServerSession, table string) error {
	if session == nil {
		return nil
	}
	return e.checkTablePrivilege(&ExecutionContext{Session: session}, "mysql", table, "SELECT")
}

// checkMySQLMetadataTableSelectPrivileges applies the table-level SELECT
// boundary to every direct virtual mysql grant-table reference. The metadata
// dispatcher may otherwise return the first table's projection without
// checking a later mysql.* table in the same statement.
func (e *XMySQLExecutor) checkMySQLMetadataTableSelectPrivileges(session server.MySQLServerSession, query string) error {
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
		if !strings.EqualFold(ref.Schema, "mysql") || ref.Kind != sqlparser.ObjectKindTable {
			continue
		}
		table := strings.ToLower(ref.Name)
		if _, duplicate := seen[table]; duplicate {
			continue
		}
		seen[table] = struct{}{}
		if err := e.checkMySQLMetadataTableSelectPrivilege(session, table); err != nil {
			return err
		}
	}
	return nil
}

func informationSchemaInnoDBProcessTable(name string) bool {
	for _, processTable := range informationSchemaInnoDBProcessTableNames() {
		if strings.EqualFold(name, processTable) {
			return true
		}
	}
	return false
}

func informationSchemaInnoDBProcessTableNames() []string {
	return []string{
		"innodb_buffer_pool_stats", "innodb_buffer_page", "innodb_buffer_page_lru", "innodb_cached_indexes",
		"innodb_cmp", "innodb_cmp_reset", "innodb_cmp_per_index", "innodb_cmp_per_index_reset", "innodb_cmpmem", "innodb_cmpmem_reset",
		"tablespaces", "innodb_tablespaces", "innodb_tablespaces_brief", "innodb_datafiles", "innodb_tables", "innodb_session_temp_tablespaces",
		"innodb_fields", "innodb_columns", "innodb_indexes", "innodb_foreign", "innodb_foreign_cols", "innodb_tablestats",
		"innodb_temp_table_info", "innodb_virtual", "innodb_metrics", "innodb_trx", "files",
	}
}

func mysqlMetadataTableNames() []string {
	return []string{"user", "procs_priv", "proxies_priv", "db", "tables_priv", "columns_priv", "global_grants", "role_edges", "default_roles", "component", "password_history", "server_cost", "engine_cost", "xmysql_vector_indexes"}
}

// checkInformationSchemaProcessPrivileges applies the PROCESS boundary to
// every direct InnoDB/FILES table reference in a metadata query. Looking only
// at the first INFORMATION_SCHEMA table lets a join place a PROCESS-protected
// table later in the FROM clause and bypass the gate.
func (e *XMySQLExecutor) checkInformationSchemaProcessPrivileges(session server.MySQLServerSession, query string) error {
	if e == nil || session == nil || sessionHasProcessPrivilege(session) {
		return nil
	}
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return nil
	}
	refs, err := sqlparser.CollectObjectReferences(parsed.AST, "")
	if err != nil {
		return nil
	}
	protected := make(map[string]struct{}, len(informationSchemaInnoDBProcessTableNames()))
	for _, table := range informationSchemaInnoDBProcessTableNames() {
		protected[strings.ToLower(table)] = struct{}{}
	}
	for _, ref := range refs {
		if strings.EqualFold(ref.Schema, "information_schema") && ref.Kind == sqlparser.ObjectKindTable {
			if _, ok := protected[strings.ToLower(ref.Name)]; ok {
				return fmt.Errorf("Access denied; you need (at least one of) the PROCESS privilege(s) for this operation")
			}
		}
	}
	return nil
}

func replaceDigestPlaceholders(text string) string {
	var builder strings.Builder
	for index := 0; index < len(text); {
		if text[index] == ':' {
			start := index
			if index+1 < len(text) && text[index+1] == ':' {
				index += 2
			} else {
				index++
			}
			if strings.HasPrefix(strings.ToLower(text[index:]), "digest") {
				index += len("digest")
				digitStart := index
				for index < len(text) && text[index] >= '0' && text[index] <= '9' {
					index++
				}
				if index > digitStart {
					builder.WriteByte('?')
					continue
				}
			}
			builder.WriteString(text[start:index])
			continue
		}
		builder.WriteByte(text[index])
		index++
	}
	return builder.String()
}

func sessionXAState(session server.MySQLServerSession) interface{} {
	if session == nil {
		return nil
	}
	state := strings.ToUpper(strings.TrimSpace(fmt.Sprint(session.GetParamByName("xa_state"))))
	if state == "" || state == "<NIL>" {
		return nil
	}
	return state
}

func informationSchemaRowValues(columns []string, row []interface{}) map[string]interface{} {
	values := make(map[string]interface{}, len(columns))
	for index, column := range columns {
		if index < len(row) {
			values[column] = row[index]
		}
	}
	return values
}

func (e *XMySQLExecutor) markServerStarted() {
	if e != nil {
		e.serverStartedAt = time.Now()
	}
}

func nullableInformationSchemaString(value interface{}) interface{} {
	if value == nil {
		return nil
	}
	text := strings.TrimSpace(fmt.Sprint(value))
	if text == "" {
		return nil
	}
	return text
}

func nullableInformationSchemaStringPtr(value *string) interface{} {
	if value == nil {
		return nil
	}
	return nullableInformationSchemaString(*value)
}

func nullableInformationSchemaInt64(value *int64) interface{} {
	if value == nil {
		return nil
	}
	return strconv.FormatInt(*value, 10)
}

func nullableInformationSchemaBoolFlag(value *bool) interface{} {
	if value == nil {
		return nil
	}
	if *value {
		return "Y"
	}
	return "N"
}

func evaluateMetadataPredicateForKnownValues(expr sqlparser.Expr, values map[string]interface{}) (bool, bool, error) {
	switch node := expr.(type) {
	case *sqlparser.ParenExpr:
		return evaluateMetadataPredicateForKnownValues(node.Expr, values)
	case *sqlparser.AndExpr:
		left, leftHandled, err := evaluateMetadataPredicateForKnownValues(node.Left, values)
		if err != nil {
			return false, leftHandled, err
		}
		right, rightHandled, err := evaluateMetadataPredicateForKnownValues(node.Right, values)
		if err != nil {
			return false, rightHandled, err
		}
		if !leftHandled && !rightHandled {
			return true, false, nil
		}
		if leftHandled && rightHandled {
			return left && right, true, nil
		}
		if leftHandled {
			return left, true, nil
		}
		return right, true, nil
	case *sqlparser.OrExpr:
		left, leftHandled, err := evaluateMetadataPredicateForKnownValues(node.Left, values)
		if err != nil {
			return false, leftHandled, err
		}
		right, rightHandled, err := evaluateMetadataPredicateForKnownValues(node.Right, values)
		if err != nil {
			return false, rightHandled, err
		}
		if !leftHandled || !rightHandled {
			return true, false, nil
		}
		return left || right, true, nil
	default:
		for _, column := range predicateASTColumns(expr) {
			if _, exists := values[strings.ToLower(column)]; !exists {
				return true, false, nil
			}
		}
		keep, err := evaluateMetadataPredicateCaseInsensitive(expr, values)
		return keep, true, err
	}
}

func metadataLockThreadID(owner string) interface{} {
	if strings.HasPrefix(owner, "thread/") {
		if id, err := strconv.ParseUint(strings.TrimPrefix(owner, "thread/"), 10, 32); err == nil {
			return int64(id)
		}
	}
	return nil
}

func (e *XMySQLExecutor) executeShowProcesslist(ctx *ExecutionContext, session server.MySQLServerSession) {
	query := ""
	if ctx != nil {
		query = ctx.RawQuery
	}
	result := e.executeProcesslistSelect(session, query)
	if e.performanceSchemaShowProcesslistEnabled() {
		result = e.executePerformanceSchemaShowProcesslist(session)
	}
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Data: result, Message: fmt.Sprintf("processlist returned %d rows", result.RowCount)}
}

func (e *XMySQLExecutor) executeProcesslistSelect(session server.MySQLServerSession, query string) *SelectResult {
	informationSchema := strings.Contains(strings.ToLower(query), "information_schema.processlist")
	informationSchemaColumns := []string{"ID", "USER", "HOST", "DB", "COMMAND", "TIME", "STATE", "INFO"}
	columns := []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info", "Rows_sent", "Rows_examined"}
	if informationSchema {
		columns = requestedInformationSchemaColumns(query, informationSchemaColumns)
	}
	sessions := []server.MySQLServerSession{session}
	if e != nil && e.processlistProvider != nil {
		if provided := e.processlistProvider(); len(provided) > 0 {
			sessions = provided
		}
	}
	rows := make([][]interface{}, 0, len(sessions))
	canInspectAll := sessionHasProcessPrivilege(session)
	currentUser := ""
	if session != nil {
		currentUser, _ = session.GetParamByName("user").(string)
	}
	for _, listedSession := range sessions {
		if listedSession == nil {
			continue
		}
		listedUser, _ := listedSession.GetParamByName("user").(string)
		isCurrent := listedSession == session
		if !canInspectAll && !isCurrent && (currentUser == "" || !strings.EqualFold(currentUser, listedUser)) {
			continue
		}
		row := e.processlistRow(listedSession, query, isCurrent)
		if processlistRowMatchesQuery(row, query, int64(sessionConnectionID(session))) {
			if !informationSchema {
				rows = append(rows, row)
				continue
			}
			rows = append(rows, projectInformationSchemaRow(columns, map[string]interface{}{
				"ID": row[0], "USER": row[1], "HOST": row[2], "DB": row[3], "COMMAND": row[4],
				"TIME": row[5], "STATE": row[6], "INFO": row[7], "TIME_MS": row[5].(int64) * 1000,
				"ROWS_SENT": row[8], "ROWS_EXAMINED": row[9],
			}))
		}
	}
	return newInformationSchemaSelectResult("processlist", columns, rows)
}

func processlistRowMatchesQuery(row []interface{}, query string, currentID ...int64) bool {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return false
	}
	var expr sqlparser.Expr
	switch stmt := parsed.AST.(type) {
	case *sqlparser.Select:
		if stmt.Where != nil {
			expr = stmt.Where.Expr
		}
	case *sqlparser.Show:
		expr = extractShowWhereExprFromStmt(stmt)
	default:
		return false
	}
	if expr == nil {
		return true
	}
	indexes := map[string]int{"id": 0, "user": 1, "host": 2, "db": 3, "command": 4, "time": 5, "state": 6, "info": 7, "rows_sent": 8, "rows_examined": 9}
	return processlistPredicateMatches(row, indexes, expr, currentID...)
}

func processlistConditionMatches(row []interface{}, indexes map[string]int, condition string, currentID ...int64) bool {
	expr, err := metadataPredicateFromQuery("select 1 from dual where " + condition)
	if err != nil {
		return false
	}
	return processlistPredicateMatches(row, indexes, expr, currentID...)
}

func processlistPredicateMatches(row []interface{}, indexes map[string]int, expr sqlparser.Expr, currentID ...int64) bool {
	values := make(map[string]interface{}, len(indexes)+1)
	for name, index := range indexes {
		if index >= 0 && index < len(row) {
			values[name] = row[index]
		}
	}
	if len(currentID) > 0 {
		values["connection_id()"] = currentID[0]
	}
	keep, err := evaluateMetadataPredicateCaseInsensitive(expr, values)
	return err == nil && keep
}

func sessionHasProcessPrivilege(session server.MySQLServerSession) bool {
	if session == nil {
		return false
	}
	privileges, ok := session.GetParamByName("global_privileges").([]common.PrivilegeType)
	if !ok {
		return false
	}
	for _, privilege := range privileges {
		if privilege == common.ProcessPriv || privilege == common.SuperPriv || privilege == common.AllPriv {
			return true
		}
	}
	return false
}

func sessionHasBackupAdminPrivilege(session server.MySQLServerSession) bool {
	if session == nil {
		return false
	}
	if privileges, ok := session.GetParamByName("global_privileges").([]common.PrivilegeType); ok {
		for _, privilege := range privileges {
			if privilege == common.SuperPriv || privilege == common.AllPriv {
				return true
			}
		}
	}
	if dynamicPrivileges, ok := session.GetParamByName("dynamic_privileges").([]string); ok {
		for _, privilege := range dynamicPrivileges {
			if strings.EqualFold(strings.TrimSpace(privilege), "BACKUP_ADMIN") {
				return true
			}
		}
	}
	return false
}

func (e *XMySQLExecutor) processlistRow(session server.MySQLServerSession, query string, isCurrent bool) []interface{} {
	threadID := int64(sessionConnectionID(session))
	user, host, database, command, state, info := "", "", "", "Sleep", "", ""
	processTime, rowsSent, rowsExamined := int64(0), int64(0), int64(0)
	if session != nil {
		if value, ok := session.GetParamByName("user").(string); ok {
			user = value
		}
		if value, ok := session.GetParamByName("host").(string); ok {
			host = value
		}
		if value, ok := session.GetParamByName("database").(string); ok {
			database = value
		}
		if inTxn, ok := session.GetParamByName("in_transaction").(bool); ok && inTxn {
			state = "In transaction"
		}
		if value, ok := session.GetParamByName("processlist_query").(string); ok {
			info = value
		}
		if started, ok := session.GetParamByName("processlist_start_time").(time.Time); ok && !started.IsZero() {
			if elapsed := int64(time.Since(started).Seconds()); elapsed > 0 {
				processTime = elapsed
			}
		}
		rowsSent = processlistCounter(session.GetParamByName("processlist_rows_sent"))
		rowsExamined = processlistCounter(session.GetParamByName("processlist_rows_examined"))
	}
	if isCurrent {
		info = query
	}
	if strings.TrimSpace(info) != "" {
		command = "Query"
	}
	if e != nil && e.lockManager != nil {
		transactionID := threadID
		if session != nil {
			if value, ok := session.GetParamByName("transaction_id").(int64); ok {
				transactionID = value
			}
		}
		for _, edge := range e.lockManager.WaitGraphSnapshot() {
			if int64(edge.WaitingTxID) == transactionID {
				state = "Waiting for lock"
				break
			}
		}
	}
	return []interface{}{threadID, user, host, database, command, processTime, state, info, rowsSent, rowsExamined}
}

func processlistCounter(value interface{}) int64 {
	switch number := value.(type) {
	case int:
		return int64(number)
	case int64:
		return number
	case uint:
		return int64(number)
	case uint64:
		return int64(number)
	case uint32:
		return int64(number)
	case string:
		parsed, _ := strconv.ParseInt(number, 10, 64)
		return parsed
	default:
		return 0
	}
}

func (e *XMySQLExecutor) executeInformationSchemaPartitionsSelect(query string, session server.MySQLServerSession) *SelectResult {
	defaults := []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "PARTITION_NAME", "SUBPARTITION_NAME", "PARTITION_ORDINAL_POSITION", "SUBPARTITION_ORDINAL_POSITION", "PARTITION_METHOD", "SUBPARTITION_METHOD", "PARTITION_EXPRESSION", "SUBPARTITION_EXPRESSION", "PARTITION_DESCRIPTION", "TABLE_ROWS", "AVG_ROW_LENGTH", "DATA_LENGTH", "MAX_DATA_LENGTH", "INDEX_LENGTH", "DATA_FREE", "CREATE_TIME", "UPDATE_TIME", "CHECK_TIME", "CHECKSUM", "PARTITION_COMMENT", "NODEGROUP", "TABLESPACE_NAME"}
	columns := requestedInformationSchemaColumns(query, defaults)
	filters := informationSchemaMetadataFilters(query)
	rows := make([][]interface{}, 0)
	for _, table := range e.scanFrmTables() {
		if !e.informationSchemaTableVisible(session, table.schemaName, table.tableName, false) {
			continue
		}
		if !metadataPatternMatches(table.schemaName, filters["table_schema"]) || !metadataPatternMatches(table.tableName, filters["table_name"]) {
			continue
		}
		values := map[string]interface{}{
			"TABLE_CATALOG": "def", "TABLE_SCHEMA": table.schemaName, "TABLE_NAME": table.tableName,
			"PARTITION_NAME": nil, "SUBPARTITION_NAME": nil, "PARTITION_ORDINAL_POSITION": nil, "SUBPARTITION_ORDINAL_POSITION": nil,
			"PARTITION_METHOD": nil, "SUBPARTITION_METHOD": nil, "PARTITION_EXPRESSION": nil, "SUBPARTITION_EXPRESSION": nil,
			"PARTITION_DESCRIPTION": nil, "TABLE_ROWS": int64(0), "AVG_ROW_LENGTH": int64(0), "DATA_LENGTH": int64(0),
			"MAX_DATA_LENGTH": nil, "INDEX_LENGTH": int64(0), "DATA_FREE": int64(0), "CREATE_TIME": nil, "UPDATE_TIME": nil,
			"CHECK_TIME": nil, "CHECKSUM": nil, "PARTITION_COMMENT": "", "NODEGROUP": nil, "TABLESPACE_NAME": nil,
		}
		if table.createdAt != "" {
			values["CREATE_TIME"] = table.createdAt
		}
		partitionRows := e.partitionRowsForTable(table.schemaName, table.tableName)
		if len(partitionRows) == 0 {
			rowCount, avgRowLength, dataLength, indexLength := e.informationSchemaTableSizes(table.schemaName, table.tableName)
			values["TABLE_ROWS"] = rowCount
			values["AVG_ROW_LENGTH"] = avgRowLength
			values["DATA_LENGTH"] = dataLength
			values["INDEX_LENGTH"] = indexLength
			if performanceSchemaLockValuesMatch(query, values) {
				rows = append(rows, projectInformationSchemaRow(columns, values))
			}
			continue
		}
		for _, partition := range partitionRows {
			rowValues := make(map[string]interface{}, len(values)+len(partition))
			for key, value := range values {
				rowValues[key] = value
			}
			for key, value := range partition {
				rowValues[key] = value
			}
			if partitionName := strings.TrimSpace(fmt.Sprint(partition["PARTITION_NAME"])); partitionName != "" {
				rowValues["TABLE_ROWS"] = e.physicalPartitionRowCount(table.schemaName, table.tableName, partitionName)
			}
			if performanceSchemaLockValuesMatch(query, rowValues) {
				rows = append(rows, projectInformationSchemaRow(columns, rowValues))
			}
		}
	}
	return newInformationSchemaSelectResult("information_schema_partitions", columns, rows)
}

func (e *XMySQLExecutor) physicalPartitionRowCount(schemaName, tableName, partitionName string) int64 {
	if e == nil || e.tableStorageManager == nil {
		return 0
	}
	btree, err := e.tableStorageManager.CreateBTreeManagerForPartition(context.Background(), schemaName, tableName, partitionName)
	if err != nil {
		return 0
	}
	scanner, ok := btree.(interface {
		FullScan(context.Context) ([]basic.Row, error)
	})
	if !ok {
		return 0
	}
	rows, err := scanner.FullScan(context.Background())
	if err != nil {
		return 0
	}
	return int64(len(rows))
}

func isInformationSchemaMetadataQuery(query string) bool {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return false
	}
	refs, err := sqlparser.CollectObjectReferences(parsed.AST, "")
	if err != nil {
		return false
	}
	known := make(map[string]struct{}, len(informationSchemaMetadataTableNames()))
	for _, tableName := range informationSchemaMetadataTableNames() {
		known[strings.ToLower(tableName)] = struct{}{}
	}
	for _, ref := range refs {
		if strings.EqualFold(ref.Schema, "information_schema") && ref.Kind == sqlparser.ObjectKindTable {
			if _, ok := known[strings.ToLower(ref.Name)]; ok {
				return true
			}
		}
	}
	return false
}

func isMySQLMetadataQuery(query string) bool {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return false
	}
	refs, err := sqlparser.CollectObjectReferences(parsed.AST, "")
	if err != nil {
		return false
	}
	known := make(map[string]struct{}, len(mysqlMetadataTableNames()))
	for _, tableName := range mysqlMetadataTableNames() {
		known[strings.ToLower(tableName)] = struct{}{}
	}
	for _, ref := range refs {
		if strings.EqualFold(ref.Schema, "mysql") && ref.Kind == sqlparser.ObjectKindTable {
			if _, ok := known[strings.ToLower(ref.Name)]; ok {
				return true
			}
		}
	}
	return false
}

func informationSchemaMetadataTableNames() []string {
	names := []string{
		"information_schema_catalog_name",
		"tables",
		"columns",
		"schemata",
		"routines",
		"parameters",
		"statistics",
		"key_column_usage",
		"table_constraints",
		"check_constraints",
		"referential_constraints",
		"column_privileges",
		"table_privileges",
		"views",
		"partitions",
		"triggers",
		"events",
		"collations",
		"character_sets",
		"engines",
		"plugins",
		"column_statistics",
		"tablespaces",
		"files",
		"processlist",
		"user_privileges",
		"schema_privileges",
		"enabled_roles",
		"applicable_roles",
		"administrable_role_authorizations",
		"xmysql_vector_indexes",
		"xmysql_vector_index_progress",
		"role_table_grants",
		"role_column_grants",
		"role_routine_grants",
		"innodb_tablespaces",
		"innodb_datafiles",
		"innodb_tablestats",
		"innodb_indexes",
		"innodb_columns",
		"innodb_metrics",
		"innodb_foreign",
		"innodb_foreign_cols",
		"innodb_trx",
		"innodb_lock_waits",
		"innodb_locks",
		"system_variables",
		"global_variables",
		"session_variables",
	}
	for name := range informationSchemaTableRegistry {
		names = append(names, name)
	}
	return names
}

// executeInformationSchemaEnabledRolesSelect projects the roles currently
// active on this connection. MySQL exposes one row per active role in
// INFORMATION_SCHEMA.ENABLED_ROLES.
func (e *XMySQLExecutor) executeInformationSchemaEnabledRolesSelect(query string, session server.MySQLServerSession) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"ROLE_NAME", "ROLE_HOST", "IS_DEFAULT", "IS_MANDATORY"})
	if session == nil {
		return newInformationSchemaSelectResult("information_schema.enabled_roles", columns, nil)
	}
	roles, ok := session.GetParamByName("active_roles").([]string)
	if !ok {
		// Authenticated network sessions carry active_roles explicitly. A
		// synthetic metadata session may omit it; in that case MySQL starts the
		// connection with its persisted default roles, not with every granted
		// role. Keep an explicit empty slice authoritative for SET ROLE NONE.
		if file, err := e.accountFileForSession(&ExecutionContext{Session: session}); err == nil {
			if account := sessionAccount(file, session); account != nil {
				roles = append([]string(nil), account.DefaultRoles...)
				roles = e.addMandatoryRoles(file, roles)
				ok = true
			}
		}
	}
	if !ok || len(roles) == 0 {
		return newInformationSchemaSelectResult("information_schema.enabled_roles", columns, nil)
	}
	file, _ := e.accountFileForSession(&ExecutionContext{Session: session})
	account := sessionAccount(file, session)
	mandatoryRoles := e.mandatoryRoles()
	rows := make([][]interface{}, 0, len(roles))
	for _, role := range roles {
		roleName, roleHost := role, "%"
		if at := strings.LastIndex(role, "@"); at > 0 && at < len(role)-1 {
			roleName, roleHost = role[:at], role[at+1:]
		}
		isDefault := "NO"
		if account != nil && containsRole(account.DefaultRoles, role) {
			isDefault = "YES"
		}
		isMandatory := "NO"
		if containsConfiguredRole(mandatoryRoles, role) {
			isMandatory = "YES"
		}
		values := map[string]interface{}{"ROLE_NAME": roleName, "ROLE_HOST": roleHost, "IS_DEFAULT": isDefault, "IS_MANDATORY": isMandatory}
		if !informationSchemaRoleQueryMatches(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult("information_schema.enabled_roles", columns, rows)
}

func informationSchemaRoleQueryMatches(query string, values map[string]interface{}) bool {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return true
	}
	selectStmt, ok := parsed.AST.(*sqlparser.Select)
	if !ok || selectStmt.Where == nil {
		return true
	}
	normalized := make(map[string]interface{}, len(values))
	for key, value := range values {
		normalized[strings.ToLower(strings.TrimSpace(key))] = value
	}
	keep, evalErr := evaluateMetadataPredicate(selectStmt.Where.Expr, normalized)
	return evalErr == nil && keep
}

// informationSchemaRoleAdminAvailable mirrors the privilege source used by
// authorization checks: a real authenticated session may carry ROLE_ADMIN in
// its dynamic-privilege parameter, while local metadata sessions may only have
// the persisted mysql.global_grants representation available.
func informationSchemaRoleAdminAvailable(file persistedAccountFile, account persistedAccount, session server.MySQLServerSession) bool {
	if sessionHasRoleAdmin(session) {
		return true
	}
	return grantsContain(effectiveAccountGrants(file, account, session), "*.*", "ROLE_ADMIN")
}

// executeInformationSchemaApplicableRolesSelect exposes the direct role
// grants for the authenticated account. Role inheritance beyond the direct
// grant edge is intentionally kept bounded to the role graph used by the
// privilege checker.
func (e *XMySQLExecutor) executeInformationSchemaApplicableRolesSelect(query string, session server.MySQLServerSession) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"USER", "HOST", "GRANTEE", "GRANTEE_HOST", "ROLE_NAME", "ROLE_HOST", "IS_GRANTABLE", "IS_DEFAULT", "IS_MANDATORY"})
	if e == nil || session == nil {
		return newInformationSchemaSelectResult("information_schema.applicable_roles", columns, nil)
	}
	user, _ := session.GetParamByName("user").(string)
	if user == "" {
		return newInformationSchemaSelectResult("information_schema.applicable_roles", columns, nil)
	}
	file, err := e.accountFileForSession(&ExecutionContext{Session: session})
	if err != nil {
		return newInformationSchemaSelectResult("information_schema.applicable_roles", columns, nil)
	}
	account := sessionAccount(file, session)
	if account == nil {
		return newInformationSchemaSelectResult("information_schema.applicable_roles", columns, nil)
	}
	grantee := fmt.Sprintf("'%s'@'%s'", escapeAccountSQL(account.User), escapeAccountSQL(account.Host))
	roleAdmin := informationSchemaRoleAdminAvailable(file, *account, session)
	roleAccounts := collectRoleAccounts(file, e.allGrantedRoles(file, *account))
	rows := make([][]interface{}, 0, len(roleAccounts))
	for _, roleAccount := range roleAccounts {
		role := roleAccount.User + "@" + roleAccount.Host
		roleName, roleHost := roleAccount.User, roleAccount.Host
		if roleHost == "" {
			roleHost = "%"
		}
		grantable := "NO"
		if roleAdmin || containsRole(account.RoleAdminOptions, role) {
			grantable = "YES"
		}
		defaultRole := "NO"
		if containsRole(account.DefaultRoles, role) {
			defaultRole = "YES"
		}
		mandatoryRole := "NO"
		if e.isMandatoryRole(roleName, roleHost) {
			mandatoryRole = "YES"
		}
		values := map[string]interface{}{
			"USER": account.User, "HOST": account.Host, "GRANTEE": grantee, "GRANTEE_HOST": account.Host,
			"ROLE_NAME": roleName, "ROLE_HOST": roleHost, "IS_GRANTABLE": grantable,
			"IS_DEFAULT": defaultRole, "IS_MANDATORY": mandatoryRole, "DEFAULT_ROLE": defaultRole,
		}
		if informationSchemaRoleQueryMatches(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	return newInformationSchemaSelectResult("information_schema.applicable_roles", columns, rows)
}

// executeInformationSchemaAdministrableRoleAuthorizationsSelect exposes the
// subset of applicable roles for which the current account has WITH ADMIN
// OPTION. The role graph is bounded by collectRoleAccounts, consistent with
// the privilege checker and the other role metadata projections.
func (e *XMySQLExecutor) executeInformationSchemaAdministrableRoleAuthorizationsSelect(query string, session server.MySQLServerSession) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"USER", "HOST", "GRANTEE", "GRANTEE_HOST", "ROLE_NAME", "ROLE_HOST", "IS_GRANTABLE", "IS_DEFAULT", "IS_MANDATORY"})
	if e == nil || session == nil {
		return newInformationSchemaSelectResult("information_schema.administrable_role_authorizations", columns, nil)
	}
	user, _ := session.GetParamByName("user").(string)
	if user == "" {
		return newInformationSchemaSelectResult("information_schema.administrable_role_authorizations", columns, nil)
	}
	file, err := e.accountFileForSession(&ExecutionContext{Session: session})
	if err != nil {
		return newInformationSchemaSelectResult("information_schema.administrable_role_authorizations", columns, nil)
	}
	account := sessionAccount(file, session)
	if account == nil {
		return newInformationSchemaSelectResult("information_schema.administrable_role_authorizations", columns, nil)
	}
	grantee := fmt.Sprintf("'%s'@'%s'", escapeAccountSQL(account.User), escapeAccountSQL(account.Host))
	roleAdmin := informationSchemaRoleAdminAvailable(file, *account, session)
	rows := make([][]interface{}, 0)
	for _, roleAccount := range collectRoleAccounts(file, e.allGrantedRoles(file, *account)) {
		role := roleAccount.User + "@" + roleAccount.Host
		if !roleAdmin && !containsRole(account.RoleAdminOptions, role) {
			continue
		}
		values := map[string]interface{}{
			"USER": account.User, "HOST": account.Host, "GRANTEE": grantee, "GRANTEE_HOST": account.Host,
			"ROLE_NAME": roleAccount.User, "ROLE_HOST": roleAccount.Host, "IS_GRANTABLE": "YES",
			"IS_DEFAULT": func() string {
				if containsRole(account.DefaultRoles, role) {
					return "YES"
				}
				return "NO"
			}(),
			"IS_MANDATORY": func() string {
				if e.isMandatoryRole(roleAccount.User, roleAccount.Host) {
					return "YES"
				}
				return "NO"
			}(),
		}
		if informationSchemaRoleQueryMatches(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		for column := range rows[i] {
			left, right := fmt.Sprint(rows[i][column]), fmt.Sprint(rows[j][column])
			if left == right {
				continue
			}
			return left < right
		}
		return false
	})
	return newInformationSchemaSelectResult("information_schema.administrable_role_authorizations", columns, rows)
}

func containsRole(roles []string, target string) bool {
	for _, role := range roles {
		if strings.EqualFold(role, target) {
			return true
		}
	}
	return false
}

func collectRoleAccounts(file persistedAccountFile, roles []string) []persistedAccount {
	accountsByName := make(map[string]persistedAccount, len(file.Accounts))
	for _, account := range file.Accounts {
		accountsByName[strings.ToLower(account.User+"@"+account.Host)] = account
	}
	result := make([]persistedAccount, 0, len(roles))
	visited := make(map[string]bool)
	var visit func(string, int)
	visit = func(role string, depth int) {
		if depth > 16 {
			return
		}
		role = strings.TrimSpace(role)
		if role == "" {
			return
		}
		key := strings.ToLower(role)
		if visited[key] {
			return
		}
		visited[key] = true
		parts := strings.SplitN(role, "@", 2)
		var account persistedAccount
		var ok bool
		if len(parts) == 2 {
			account, ok = accountsByName[strings.ToLower(parts[0]+"@"+parts[1])]
		} else {
			for accountKey, candidate := range accountsByName {
				if strings.HasPrefix(accountKey, strings.ToLower(parts[0])+"@") {
					account, ok = candidate, true
					break
				}
			}
		}
		if !ok {
			return
		}
		result = append(result, account)
		for _, nested := range account.Roles {
			visit(nested, depth+1)
		}
	}
	for _, role := range roles {
		visit(role, 1)
	}
	return result
}

func enabledRoleReferences(account persistedAccount, session server.MySQLServerSession) []string {
	if session != nil {
		if active, ok := session.GetParamByName("active_roles").([]string); ok {
			return active
		}
	}
	// Authenticated network sessions always carry active_roles, including an
	// explicit empty slice. Synthetic metadata sessions may omit that parameter;
	// in that case mirror MySQL's connection default rather than treating every
	// granted role as active. A role grant becomes visible here only when it is
	// a default role or the session explicitly activates it with SET ROLE.
	return account.DefaultRoles
}

func (e *XMySQLExecutor) executeInformationSchemaRoleTableGrantsSelect(query string, session server.MySQLServerSession) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"GRANTOR", "GRANTOR_HOST", "GRANTEE", "GRANTEE_HOST", "TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE"})
	if e == nil || session == nil {
		return newInformationSchemaSelectResult("information_schema.role_table_grants", columns, nil)
	}
	user, _ := session.GetParamByName("user").(string)
	if user == "" {
		return newInformationSchemaSelectResult("information_schema.role_table_grants", columns, nil)
	}
	file, err := e.accountFileForSession(&ExecutionContext{Session: session})
	if err != nil {
		return newInformationSchemaSelectResult("information_schema.role_table_grants", columns, nil)
	}
	account := sessionAccount(file, session)
	if account == nil {
		return newInformationSchemaSelectResult("information_schema.role_table_grants", columns, nil)
	}
	rows := make([][]interface{}, 0)
	for _, roleAccount := range collectRoleAccounts(file, enabledRoleReferences(*account, session)) {
		grantee := fmt.Sprintf("'%s'@'%s'", escapeAccountSQL(roleAccount.User), escapeAccountSQL(roleAccount.Host))
		for scope, privileges := range roleAccount.Grants {
			parts := strings.Split(scope, ".")
			if len(parts) != 2 || parts[0] == "*" || parts[1] == "*" {
				continue
			}
			grantable := "NO"
			if hasGrantOption(privileges) {
				grantable = "YES"
			}
			for _, privilege := range informationSchemaPrivilegeRows(privileges, "table") {
				grantor, grantorHost := splitPersistedAccountReference(persistedGrantor(roleAccount, scope, privilege))
				values := map[string]interface{}{
					"GRANTOR": grantor, "GRANTOR_HOST": grantorHost, "GRANTEE": grantee, "GRANTEE_HOST": roleAccount.Host,
					"TABLE_CATALOG": "def", "TABLE_SCHEMA": parts[0], "TABLE_NAME": parts[1],
					"PRIVILEGE_TYPE": privilege, "IS_GRANTABLE": grantable,
				}
				if informationSchemaRoleQueryMatches(query, values) {
					rows = append(rows, projectInformationSchemaRow(columns, values))
				}
			}
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		for column := range rows[i] {
			left, right := fmt.Sprint(rows[i][column]), fmt.Sprint(rows[j][column])
			if left == right {
				continue
			}
			return left < right
		}
		return false
	})
	return newInformationSchemaSelectResult("information_schema.role_table_grants", columns, rows)
}

func (e *XMySQLExecutor) executeInformationSchemaRoleColumnGrantsSelect(query string, session server.MySQLServerSession) *SelectResult {
	columns := requestedInformationSchemaColumns(query, []string{"GRANTOR", "GRANTOR_HOST", "GRANTEE", "GRANTEE_HOST", "TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE"})
	if e == nil || session == nil {
		return newInformationSchemaSelectResult("information_schema.role_column_grants", columns, nil)
	}
	user, _ := session.GetParamByName("user").(string)
	if user == "" {
		return newInformationSchemaSelectResult("information_schema.role_column_grants", columns, nil)
	}
	file, err := e.accountFileForSession(&ExecutionContext{Session: session})
	if err != nil {
		return newInformationSchemaSelectResult("information_schema.role_column_grants", columns, nil)
	}
	account := sessionAccount(file, session)
	if account == nil {
		return newInformationSchemaSelectResult("information_schema.role_column_grants", columns, nil)
	}
	rows := make([][]interface{}, 0)
	for _, roleAccount := range collectRoleAccounts(file, enabledRoleReferences(*account, session)) {
		grantee := fmt.Sprintf("'%s'@'%s'", escapeAccountSQL(roleAccount.User), escapeAccountSQL(roleAccount.Host))
		for scope, privileges := range roleAccount.ColumnGrants {
			parts := strings.Split(scope, ".")
			if len(parts) != 3 {
				continue
			}
			grantable := "NO"
			if hasGrantOption(privileges) {
				grantable = "YES"
			}
			for _, privilege := range informationSchemaPrivilegeRows(privileges, "column") {
				grantor, grantorHost := splitPersistedAccountReference(persistedColumnGrantor(roleAccount, scope, privilege))
				values := map[string]interface{}{
					"GRANTOR": grantor, "GRANTOR_HOST": grantorHost, "GRANTEE": grantee, "GRANTEE_HOST": roleAccount.Host,
					"TABLE_CATALOG": "def", "TABLE_SCHEMA": parts[0], "TABLE_NAME": parts[1], "COLUMN_NAME": parts[2],
					"PRIVILEGE_TYPE": privilege, "IS_GRANTABLE": grantable,
				}
				if informationSchemaRoleQueryMatches(query, values) {
					rows = append(rows, projectInformationSchemaRow(columns, values))
				}
			}
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		for column := range rows[i] {
			left, right := fmt.Sprint(rows[i][column]), fmt.Sprint(rows[j][column])
			if left == right {
				continue
			}
			return left < right
		}
		return false
	})
	return newInformationSchemaSelectResult("information_schema.role_column_grants", columns, rows)
}

// executeInformationSchemaRoleRoutineGrantsSelect exposes the routine-level
// privileges held by roles available to the authenticated account. The
// persisted grant file does not retain the original grantor edge, so the
// compatibility projection uses the server bootstrap account as GRANTOR and
// keeps the role account as GRANTEE, matching the useful routine identity and
// privilege fields exposed by MySQL.
func (e *XMySQLExecutor) executeInformationSchemaRoleRoutineGrantsSelect(session server.MySQLServerSession, query string) *SelectResult {
	allColumns := []string{
		"GRANTOR", "GRANTOR_HOST", "GRANTEE", "GRANTEE_HOST", "SPECIFIC_CATALOG",
		"SPECIFIC_SCHEMA", "SPECIFIC_NAME", "ROUTINE_CATALOG", "ROUTINE_SCHEMA",
		"ROUTINE_NAME", "PRIVILEGE_TYPE", "IS_GRANTABLE",
	}
	columns := requestedInformationSchemaColumns(query, allColumns)
	if e == nil || session == nil {
		return newInformationSchemaSelectResult("information_schema.role_routine_grants", columns, nil)
	}
	user, _ := session.GetParamByName("user").(string)
	if user == "" {
		return newInformationSchemaSelectResult("information_schema.role_routine_grants", columns, nil)
	}
	file, err := e.accountFileForSession(&ExecutionContext{Session: session})
	if err != nil {
		return newInformationSchemaSelectResult("information_schema.role_routine_grants", columns, nil)
	}
	account := sessionAccount(file, session)
	if account == nil {
		return newInformationSchemaSelectResult("information_schema.role_routine_grants", columns, nil)
	}
	routines := append(e.scanStoredObjects("procedure"), e.scanStoredObjects("function")...)
	rows := make([][]interface{}, 0)
	for _, roleAccount := range collectRoleAccounts(file, enabledRoleReferences(*account, session)) {
		grantee := roleAccount.User
		granteeHost := roleAccount.Host
		for _, routine := range routines {
			privileges := routinePrivilegesForRole(roleAccount, routine.Schema, routine.Name)
			for _, privilege := range privileges {
				grantor, grantorHost := splitPersistedAccountReference(persistedGrantor(roleAccount, routine.Schema+"."+routine.Name, privilege))
				values := map[string]interface{}{
					"GRANTOR": grantor, "GRANTOR_HOST": grantorHost,
					"GRANTEE": grantee, "GRANTEE_HOST": granteeHost,
					"SPECIFIC_CATALOG": "def", "SPECIFIC_SCHEMA": routine.Schema, "SPECIFIC_NAME": routine.Name,
					"ROUTINE_CATALOG": "def", "ROUTINE_SCHEMA": routine.Schema, "ROUTINE_NAME": routine.Name,
					"PRIVILEGE_TYPE": privilege, "IS_GRANTABLE": boolToYesNo(routineGrantOptionForRole(roleAccount, routine.Schema, routine.Name)),
				}
				if informationSchemaRoleQueryMatches(query, values) {
					rows = append(rows, projectInformationSchemaRow(columns, values))
				}
			}
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		for column := range rows[i] {
			left, right := fmt.Sprint(rows[i][column]), fmt.Sprint(rows[j][column])
			if left == right {
				continue
			}
			return left < right
		}
		return false
	})
	return newInformationSchemaSelectResult("information_schema.role_routine_grants", columns, rows)
}

func routinePrivilegesForRole(role persistedAccount, schema, name string) []string {
	privileges := make([]string, 0)
	for scope, granted := range role.Grants {
		if !scopeCovers(schema+"."+name, scope) {
			continue
		}
		for _, privilege := range informationSchemaPrivilegeRows(granted, "routine") {
			normalized := strings.ToUpper(strings.TrimSpace(privilege))
			privileges = appendUniqueStrings(privileges, normalized)
		}
	}
	sort.Strings(privileges)
	return privileges
}

func routineGrantOptionForRole(role persistedAccount, schema, name string) bool {
	requested := schema + "." + name
	for scope, privileges := range role.Grants {
		if scopeCovers(requested, scope) && hasGrantOption(privileges) {
			return true
		}
	}
	return false
}

func (e *XMySQLExecutor) executeInformationSchemaTablesSelect(query string, session server.MySQLServerSession) *SelectResult {
	filters := informationSchemaMetadataFilters(query)
	schemaPattern := filters["table_schema"]
	tablePattern := filters["table_name"]
	columns := informationSchemaTablesRequestedColumns(query)

	rows := make([][]interface{}, 0)
	for _, table := range e.scanFrmTables() {
		visibleTableName, visible := temporaryMetadataTableName(session, table.schemaName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, table.schemaName, table.tableName, false) || !informationSchemaMetadataQueryMatches(query, "table_schema", table.schemaName, schemaPattern) || !informationSchemaMetadataQueryMatches(query, "table_name", visibleTableName, tablePattern) {
			continue
		}
		rowCount, avgRowLength, dataLength, indexLength := e.informationSchemaTableSizes(table.schemaName, table.tableName)
		engineName, tableCollation, createOptions := persistedTableDisplayOptions(e, table.schemaName, table.tableName)
		rowFormat := persistedTableRowFormat(e, table.schemaName, table.tableName)
		autoIncrement := persistedAutoIncrementValue(e.getDataDir(), table.schemaName, table.tableName, table.columns)
		var createTime interface{}
		if table.createdAt != "" {
			createTime = table.createdAt
		}
		values := map[string]interface{}{
			"TABLE_CATALOG": "def", "TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName,
			"TABLE_TYPE": "TABLE", "ENGINE": engineName, "VERSION": int64(10),
			"ROW_FORMAT": rowFormat, "TABLE_ROWS": rowCount, "AVG_ROW_LENGTH": avgRowLength,
			"DATA_LENGTH": dataLength, "MAX_DATA_LENGTH": nil, "INDEX_LENGTH": indexLength,
			"DATA_FREE": int64(0), "AUTO_INCREMENT": autoIncrement, "CREATE_TIME": createTime, "UPDATE_TIME": nil,
			"CHECK_TIME": nil, "TABLE_COLLATION": tableCollation, "CHECKSUM": nil,
			"CREATE_OPTIONS": createOptions, "TABLE_COMMENT": persistedTableComment(e, table.schemaName, table.tableName),
			// JDBC's historical aliases are kept as first-class projections.
			"TABLE_CAT": table.schemaName, "TABLE_SCHEM": nil, "REMARKS": "",
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	// INFORMATION_SCHEMA and PERFORMANCE_SCHEMA are virtual schemas.  Their
	// tables do not necessarily have user-table .frm metadata, but MySQL
	// exposes them through INFORMATION_SCHEMA.TABLES and clients use that
	// discovery path before querying a diagnostic table directly.
	persistedTables := make(map[string]struct{})
	for _, table := range e.scanFrmTables() {
		persistedTables[strings.ToLower(table.schemaName+"."+table.tableName)] = struct{}{}
	}
	virtualNames := make([]string, 0)
	for qualified := range informationSchemaVirtualTableDefinitions() {
		virtualNames = append(virtualNames, qualified)
	}
	sort.Strings(virtualNames)
	for _, qualified := range virtualNames {
		parts := strings.SplitN(qualified, ".", 2)
		if len(parts) != 2 || !informationSchemaMetadataQueryMatches(query, "table_schema", parts[0], schemaPattern) || !informationSchemaMetadataQueryMatches(query, "table_name", parts[1], tablePattern) {
			continue
		}
		// Virtual catalog rows have NULL AUTO_INCREMENT.  Honor the common
		// predicate used by JDBC metadata probes instead of returning a row
		// merely because the virtual table itself was discoverable.
		if strings.Contains(strings.ToLower(query), "auto_increment is not null") {
			continue
		}
		if _, exists := persistedTables[strings.ToLower(qualified)]; exists {
			continue
		}
		values := map[string]interface{}{
			"TABLE_CATALOG": "def", "TABLE_SCHEMA": parts[0], "TABLE_NAME": parts[1],
			"TABLE_TYPE": "SYSTEM VIEW", "ENGINE": nil, "VERSION": nil, "ROW_FORMAT": nil,
			"TABLE_ROWS": int64(0), "AVG_ROW_LENGTH": int64(0), "DATA_LENGTH": int64(0),
			"MAX_DATA_LENGTH": nil, "INDEX_LENGTH": int64(0), "DATA_FREE": int64(0), "AUTO_INCREMENT": nil,
			"CREATE_TIME": nil, "UPDATE_TIME": nil, "CHECK_TIME": nil, "TABLE_COLLATION": "utf8mb4_general_ci",
			"CHECKSUM": nil, "CREATE_OPTIONS": "", "TABLE_COMMENT": nil,
			"TABLE_CAT": parts[0], "TABLE_SCHEM": nil, "REMARKS": "",
		}
		if performanceSchemaLockValuesMatch(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	for qualified := range mysqlSystemTableVirtualDefinitions() {
		parts := strings.SplitN(qualified, ".", 2)
		if len(parts) != 2 || !informationSchemaMetadataQueryMatches(query, "table_schema", parts[0], schemaPattern) || !informationSchemaMetadataQueryMatches(query, "table_name", parts[1], tablePattern) {
			continue
		}
		values := map[string]interface{}{
			"TABLE_CATALOG": "def", "TABLE_SCHEMA": parts[0], "TABLE_NAME": parts[1],
			"TABLE_TYPE": "BASE TABLE", "ENGINE": "InnoDB", "VERSION": int64(10), "ROW_FORMAT": "Dynamic",
			"TABLE_ROWS": int64(0), "AVG_ROW_LENGTH": int64(0), "DATA_LENGTH": int64(0), "MAX_DATA_LENGTH": nil,
			"INDEX_LENGTH": int64(0), "DATA_FREE": int64(0), "AUTO_INCREMENT": nil, "CREATE_TIME": nil,
			"UPDATE_TIME": nil, "CHECK_TIME": nil, "TABLE_COLLATION": "utf8mb3_general_ci", "CHECKSUM": nil,
			"CREATE_OPTIONS": "", "TABLE_COMMENT": nil, "TABLE_CAT": parts[0], "TABLE_SCHEM": nil, "REMARKS": "",
		}
		if performanceSchemaLockValuesMatch(query, values) {
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	schemaEntries, _ := e.metadataFileSystem().ReadDir(e.getDataDir())
	for _, schemaEntry := range schemaEntries {
		if !schemaEntry.IsDir() || !metadataPatternMatches(schemaEntry.Name(), schemaPattern) {
			continue
		}
		viewEntries, _ := e.metadataFileSystem().ReadDir(filepath.Join(e.getDataDir(), schemaEntry.Name()))
		for _, viewEntry := range viewEntries {
			if viewEntry.IsDir() || !strings.HasSuffix(strings.ToLower(viewEntry.Name()), ".view.json") {
				continue
			}
			viewName := strings.TrimSuffix(viewEntry.Name(), ".view.json")
			visibleViewName, visible := temporaryMetadataTableName(session, schemaEntry.Name(), viewName)
			if !visible || !e.informationSchemaTableVisible(session, schemaEntry.Name(), viewName, true) || !informationSchemaMetadataQueryMatches(query, "table_name", visibleViewName, tablePattern) {
				continue
			}
			values := map[string]interface{}{
				"TABLE_CATALOG": "def", "TABLE_SCHEMA": schemaEntry.Name(), "TABLE_NAME": visibleViewName,
				"TABLE_TYPE": "VIEW", "ENGINE": nil, "VERSION": nil, "ROW_FORMAT": nil, "TABLE_ROWS": nil,
				"AVG_ROW_LENGTH": nil, "DATA_LENGTH": nil, "MAX_DATA_LENGTH": nil, "INDEX_LENGTH": nil,
				"DATA_FREE": nil, "AUTO_INCREMENT": nil, "CREATE_TIME": nil, "UPDATE_TIME": nil,
				"CHECK_TIME": nil, "TABLE_COLLATION": "utf8mb4_general_ci", "CHECKSUM": nil,
				"CREATE_OPTIONS": "", "TABLE_COMMENT": nil,
				"TABLE_CAT": schemaEntry.Name(), "TABLE_SCHEM": nil, "REMARKS": "",
			}
			if !performanceSchemaLockValuesMatch(query, values) {
				continue
			}
			rows = append(rows, projectInformationSchemaRow(columns, values))
		}
	}
	schemaIndex, tableIndex := -1, -1
	for index, column := range columns {
		switch strings.ToUpper(column) {
		case "TABLE_SCHEMA":
			schemaIndex = index
		case "TABLE_NAME":
			tableIndex = index
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if tableIndex < 0 || tableIndex >= len(rows[i]) || tableIndex >= len(rows[j]) {
			return false
		}
		left, right := fmt.Sprint(rows[i][tableIndex]), fmt.Sprint(rows[j][tableIndex])
		if schemaIndex >= 0 && schemaIndex < len(rows[i]) && schemaIndex < len(rows[j]) {
			left = fmt.Sprintf("%s.%s", rows[i][schemaIndex], left)
			right = fmt.Sprintf("%s.%s", rows[j][schemaIndex], right)
		}
		return left < right
	})

	return newInformationSchemaSelectResult("information_schema_tables", columns, rows)
}

// informationSchemaTableSizes projects the durable ANALYZE statistics into
// INFORMATION_SCHEMA.TABLES.  The physical row counter is retained as a
// fallback for tables without analyzed statistics; index length is estimated
// from the page counters already exposed by the storage/index managers.
func (e *XMySQLExecutor) informationSchemaTableSizes(schemaName, tableName string) (rowCount, avgRowLength, dataLength, indexLength int64) {
	rowCount = e.physicalTableRowCount(schemaName, tableName)
	if e != nil && e.infosSchemaManager != nil {
		stats, err := e.infosSchemaManager.GetTableStats(context.Background(), schemaName, tableName)
		if err == nil && stats != nil {
			if stats.RowCount > 0 {
				rowCount = int64(stats.RowCount)
			}
			avgRowLength = int64(stats.AvgRowSize)
			dataLength = int64(stats.DataSize)
			indexLength = int64(stats.IndexSize)
		}
	}
	if indexLength == 0 {
		info, err := e.readPersistedTableInfo(schemaName, tableName)
		if err != nil {
			return rowCount, avgRowLength, dataLength, indexLength
		}
		for _, rawIndex := range info.Indexes {
			indexName, ok := rawIndex["name"].(string)
			if !ok || strings.TrimSpace(indexName) == "" {
				continue
			}
			pages := e.informationSchemaIndexPages(context.Background(), schemaName, tableName, indexName)
			if pages > 0 {
				indexLength += pages * int64(manager.PAGE_SIZE)
			}
		}
	}
	return rowCount, avgRowLength, dataLength, indexLength
}

func informationSchemaTablesRequestedColumns(query string) []string {
	defaults := []string{"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "TABLE_TYPE", "ENGINE", "VERSION", "ROW_FORMAT", "TABLE_ROWS", "AVG_ROW_LENGTH", "DATA_LENGTH", "MAX_DATA_LENGTH", "INDEX_LENGTH", "DATA_FREE", "AUTO_INCREMENT", "CREATE_TIME", "UPDATE_TIME", "CHECK_TIME", "TABLE_COLLATION", "CHECKSUM", "CREATE_OPTIONS", "TABLE_COMMENT"}
	return requestedInformationSchemaColumns(query, defaults)
}

func (e *XMySQLExecutor) executeInformationSchemaSchemataSelect(query string, session server.MySQLServerSession) *SelectResult {
	filters := informationSchemaMetadataFilters(query)
	schemaPattern := filters["schema_name"]
	defaultColumns := []string{"CATALOG_NAME", "SCHEMA_NAME", "DEFAULT_CHARACTER_SET_NAME", "DEFAULT_COLLATION_NAME", "SQL_PATH", "DEFAULT_ENCRYPTION"}
	columns := requestedInformationSchemaColumns(query, defaultColumns)

	schemaSet := map[string]struct{}{
		"information_schema": {},
		"mysql":              {},
		"performance_schema": {},
		"sys":                {},
	}
	for _, table := range e.scanFrmTables() {
		schemaSet[table.schemaName] = struct{}{}
	}
	// A database is a schema even when it does not contain a table yet.  MySQL
	// exposes such schemas through INFORMATION_SCHEMA.SCHEMATA when the
	// session has a matching global or schema privilege, so include persisted
	// data-directory entries in addition to schemas discovered from .frm files.
	if entries, err := e.metadataFileSystem().ReadDir(e.getDataDir()); err == nil {
		for _, entry := range entries {
			if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") || strings.HasPrefix(entry.Name(), "_") {
				continue
			}
			schemaSet[entry.Name()] = struct{}{}
		}
	}

	schemas := make([]string, 0, len(schemaSet))
	for schemaName := range schemaSet {
		if metadataPatternMatches(schemaName, schemaPattern) {
			schemas = append(schemas, schemaName)
		}
	}
	sort.Strings(schemas)

	rows := make([][]interface{}, 0, len(schemas))
	for _, schemaName := range schemas {
		if !e.schemaMetadataVisibleToSession(session, schemaName) {
			continue
		}
		values := map[string]interface{}{
			"CATALOG_NAME": "def", "SCHEMA_NAME": schemaName, "DEFAULT_CHARACTER_SET_NAME": "utf8mb4",
			"DEFAULT_COLLATION_NAME": "utf8mb4_general_ci", "SQL_PATH": nil, "DEFAULT_ENCRYPTION": "N",
		}
		if !performanceSchemaLockValuesMatch(query, values) {
			continue
		}
		rows = append(rows, projectInformationSchemaRow(columns, values))
	}
	return newInformationSchemaSelectResult(
		"information_schema_schemata",
		columns,
		rows,
	)
}

func (e *XMySQLExecutor) executeInformationSchemaColumnsSelect(query string, session server.MySQLServerSession) *SelectResult {
	filters := informationSchemaMetadataFilters(query)
	schemaPattern := filters["table_schema"]
	tablePattern := filters["table_name"]
	columnPattern := filters["column_name"]

	defaultColumns := []string{
		"TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION", "COLUMN_DEFAULT",
		"IS_NULLABLE", "DATA_TYPE", "CHARACTER_MAXIMUM_LENGTH", "CHARACTER_OCTET_LENGTH", "NUMERIC_PRECISION",
		"NUMERIC_SCALE", "DATETIME_PRECISION", "CHARACTER_SET_NAME", "COLLATION_NAME", "COLUMN_TYPE", "COLUMN_KEY",
		"EXTRA", "PRIVILEGES", "COLUMN_COMMENT", "GENERATION_EXPRESSION", "SRS_ID",
	}
	columns := requestedInformationSchemaColumns(query, defaultColumns)
	rows := make([][]interface{}, 0)
	allTables := append(e.scanFrmTables(), e.scanViewTables(session)...)
	for _, table := range allTables {
		visibleTableName, visible := temporaryMetadataTableName(session, table.schemaName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, table.schemaName, table.tableName, e.isViewMetadataTable(table)) || !informationSchemaMetadataQueryMatches(query, "table_schema", table.schemaName, schemaPattern) || !informationSchemaMetadataQueryMatches(query, "table_name", visibleTableName, tablePattern) {
			continue
		}
		for ordinal, column := range table.columns {
			if !metadataPatternMatches(column.name, columnPattern) {
				continue
			}
			if strings.TrimSpace(column.charset) == "" && strings.TrimSpace(table.charset) != "" && informationSchemaCharacterSet(column.typeName) != nil {
				column.charset = table.charset
			}
			if strings.TrimSpace(column.collation) == "" && strings.TrimSpace(table.collation) != "" && informationSchemaCharacterSet(column.typeName) != nil {
				column.collation = table.collation
			}
			nullable := int64(1)
			if !column.nullable {
				nullable = 0
			}
			columnType := formatInformationSchemaColumnTypeWithPrecision(column)
			if strings.HasPrefix(strings.ToLower(strings.TrimSpace(table.tableName)), "__xmysql_tmp_") {
				columnType = strings.ToUpper(strings.TrimSpace(strings.SplitN(column.typeName, "(", 2)[0]))
			}
			dataType := int64(12)
			if strings.EqualFold(strings.TrimSpace(column.typeName), string(metadata.TypeBit)) {
				dataType = -7 // java.sql.Types.BIT
			}
			dataTypeValue := interface{}(strings.ToUpper(strings.TrimSpace(strings.SplitN(column.typeName, "(", 2)[0])))
			if jdbcTableCatIdentifierPresent(query) || strings.Contains(strings.ToLower(query), "type_name") || strings.Contains(strings.ToLower(query), "column_size") {
				dataTypeValue = dataType
			}
			columnKey := ""
			if column.isPrimary {
				columnKey = "PRI"
			} else if column.isUnique {
				columnKey = "UNI"
			}
			extra := ""
			if column.autoIncrement {
				extra = "auto_increment"
			}
			values := map[string]interface{}{
				"TABLE_CATALOG": "def", "TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName,
				"TABLE_CAT": table.schemaName, "TABLE_SCHEM": nil,
				"COLUMN_NAME": column.name, "DATA_TYPE": dataTypeValue, "TYPE_NAME": strings.ToUpper(column.typeName), "COLUMN_TYPE": columnType,
				"CHARACTER_MAXIMUM_LENGTH": informationSchemaCharacterLength(column), "CHARACTER_OCTET_LENGTH": informationSchemaCharacterOctetLength(column),
				"NUMERIC_PRECISION": informationSchemaNumericPrecision(column), "NUMERIC_SCALE": informationSchemaNumericScale(column), "DATETIME_PRECISION": informationSchemaDateTimePrecision(column), "CHARACTER_SET_NAME": informationSchemaColumnCharacterSet(column), "COLLATION_NAME": informationSchemaColumnCollation(column),
				"COLUMN_SIZE": int64(column.length), "NULLABLE": nullable, "IS_NULLABLE": map[bool]string{true: "YES", false: "NO"}[column.nullable], "REMARKS": column.comment,
				"ORDINAL_POSITION": int64(ordinal + 1), "COLUMN_KEY": columnKey, "EXTRA": extra, "PRIVILEGES": e.informationSchemaColumnPrivileges(session, table.schemaName, table.tableName, column.name), "COLUMN_COMMENT": column.comment,
				"COLUMN_DEFAULT": column.defaultValue, "GENERATION_EXPRESSION": column.generatedExpression, "SRS_ID": nil,
			}
			if performanceSchemaLockValuesMatch(query, values) {
				rows = append(rows, projectInformationSchemaRow(columns, values))
			}
		}
	}
	for qualified, virtualColumns := range informationSchemaVirtualTableDefinitions() {
		parts := strings.SplitN(qualified, ".", 2)
		if len(parts) != 2 || !informationSchemaMetadataQueryMatches(query, "table_schema", parts[0], schemaPattern) || !informationSchemaMetadataQueryMatches(query, "table_name", parts[1], tablePattern) {
			continue
		}
		for ordinal, columnName := range virtualColumns {
			if !metadataPatternMatches(columnName, columnPattern) {
				continue
			}
			column := informationSchemaVirtualColumnMetadata(parts[0], parts[1], columnName)
			typeName, length, nullable := column.typeName, column.length, column.nullable
			dataType := interface{}(informationSchemaBaseDataType(typeName))
			if strings.Contains(strings.ToLower(query), "type_name") || strings.Contains(strings.ToLower(query), "column_size") {
				dataType = int64(12)
			}
			characterMaximumLength := informationSchemaCharacterLength(column)
			characterOctetLength := informationSchemaCharacterOctetLength(column)
			numericPrecision := informationSchemaNumericPrecision(column)
			numericScale := informationSchemaNumericScale(column)
			datetimePrecision := informationSchemaDateTimePrecision(column)
			columnSize := interface{}(int64(length))
			if numericPrecision != nil {
				columnSize = numericPrecision
			} else if characterMaximumLength != nil {
				columnSize = characterMaximumLength
			}
			values := map[string]interface{}{
				"TABLE_CATALOG": "def", "TABLE_SCHEMA": parts[0], "TABLE_NAME": parts[1],
				"TABLE_CAT": parts[0], "TABLE_SCHEM": nil, "COLUMN_NAME": columnName,
				"ORDINAL_POSITION": int64(ordinal + 1), "COLUMN_DEFAULT": column.defaultValue, "IS_NULLABLE": map[bool]string{true: "YES", false: "NO"}[nullable],
				"DATA_TYPE": dataType, "TYPE_NAME": typeName, "COLUMN_TYPE": formatInformationSchemaColumnTypeWithPrecision(column),
				"CHARACTER_MAXIMUM_LENGTH": characterMaximumLength, "CHARACTER_OCTET_LENGTH": characterOctetLength,
				"NUMERIC_PRECISION": numericPrecision, "NUMERIC_SCALE": numericScale, "DATETIME_PRECISION": datetimePrecision,
				"CHARACTER_SET_NAME": informationSchemaColumnCharacterSet(column), "COLLATION_NAME": informationSchemaColumnCollation(column),
				"COLUMN_SIZE": columnSize, "NULLABLE": map[bool]int64{true: 1, false: 0}[nullable], "REMARKS": nil,
				"COLUMN_KEY": column.columnKey, "EXTRA": "", "PRIVILEGES": "select", "COLUMN_COMMENT": nil,
				"GENERATION_EXPRESSION": nil, "SRS_ID": nil,
			}
			if performanceSchemaLockValuesMatch(query, values) {
				rows = append(rows, projectInformationSchemaRow(columns, values))
			}
		}
	}
	for qualified, virtualColumns := range mysqlSystemTableVirtualDefinitions() {
		parts := strings.SplitN(qualified, ".", 2)
		if len(parts) != 2 || !informationSchemaMetadataQueryMatches(query, "table_schema", parts[0], schemaPattern) || !informationSchemaMetadataQueryMatches(query, "table_name", parts[1], tablePattern) {
			continue
		}
		for ordinal, columnName := range virtualColumns {
			if !metadataPatternMatches(columnName, columnPattern) {
				continue
			}
			column := mysqlSystemTableVirtualColumnMetadata(parts[1], columnName)
			typeName, nullable := column.typeName, column.nullable
			dataType := interface{}(informationSchemaBaseDataType(typeName))
			values := map[string]interface{}{
				"TABLE_CATALOG": "def", "TABLE_SCHEMA": parts[0], "TABLE_NAME": parts[1], "COLUMN_NAME": columnName,
				"ORDINAL_POSITION": int64(ordinal + 1), "COLUMN_DEFAULT": column.defaultValue, "IS_NULLABLE": map[bool]string{true: "YES", false: "NO"}[nullable],
				"DATA_TYPE": dataType, "COLUMN_TYPE": formatInformationSchemaColumnTypeWithPrecision(column),
				"CHARACTER_MAXIMUM_LENGTH": informationSchemaCharacterLength(column), "CHARACTER_OCTET_LENGTH": informationSchemaCharacterOctetLength(column),
				"NUMERIC_PRECISION": informationSchemaNumericPrecision(column), "NUMERIC_SCALE": informationSchemaNumericScale(column), "DATETIME_PRECISION": informationSchemaDateTimePrecision(column),
				"CHARACTER_SET_NAME": informationSchemaColumnCharacterSet(column), "COLLATION_NAME": informationSchemaColumnCollation(column),
				"COLUMN_KEY": "", "EXTRA": "", "PRIVILEGES": "select", "COLUMN_COMMENT": nil, "GENERATION_EXPRESSION": nil, "SRS_ID": nil,
			}
			if performanceSchemaLockValuesMatch(query, values) {
				rows = append(rows, projectInformationSchemaRow(columns, values))
			}
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		left := informationSchemaRowSortKey(rows[i], columns)
		right := informationSchemaRowSortKey(rows[j], columns)
		return left < right
	})

	return newInformationSchemaSelectResult("information_schema_columns", columns, rows)
}

func informationSchemaBaseDataType(typeName string) string {
	base := strings.TrimSpace(typeName)
	if index := strings.IndexByte(base, '('); index >= 0 {
		base = base[:index]
	}
	return strings.ToUpper(strings.TrimSpace(base))
}

func formatInformationSchemaColumnType(typeName string, length int) string {
	trimmed := strings.TrimSpace(typeName)
	upper := strings.ToUpper(trimmed)
	if upper == "" {
		return upper
	}
	// MySQL preserves the spelling of ENUM/SET members in COLUMN_TYPE while
	// reporting the type keyword canonically. Do not uppercase the literal
	// values (for example setup_loggers LEVEL uses lowercase values).
	for _, collectionType := range []string{"ENUM", "SET"} {
		prefix := collectionType + "("
		if strings.HasPrefix(upper, prefix) {
			return collectionType + trimmed[len(collectionType):]
		}
	}
	if length > 0 {
		switch upper {
		case "BIT", "CHAR", "VARCHAR", "BINARY", "VARBINARY", "VECTOR":
			return fmt.Sprintf("%s(%d)", upper, length)
		}
	}
	return upper
}

func formatInformationSchemaColumnTypeWithPrecision(column frmMetadataColumn) string {
	base := strings.ToUpper(strings.TrimSpace(strings.SplitN(column.typeName, "(", 2)[0]))
	formatted := formatInformationSchemaColumnType(column.typeName, column.length)
	switch base {
	case "DECIMAL", "NUMERIC":
		if column.length > 0 {
			formatted = fmt.Sprintf("%s(%d,%d)", base, column.length, column.scale)
		}
	case "FLOAT", "DOUBLE", "REAL":
		if column.length > 0 {
			formatted = fmt.Sprintf("%s(%d,%d)", base, column.length, column.scale)
		}
	case "TIME", "DATETIME", "TIMESTAMP":
		precision := column.scale
		if precision == 0 {
			precision = column.length
		}
		if precision > 0 {
			formatted = fmt.Sprintf("%s(%d)", base, precision)
		}
	}
	if column.unsigned && formatted != "" {
		formatted += " UNSIGNED"
	}
	return formatted
}

func informationSchemaRowSortKey(row []interface{}, columns []string) string {
	value := func(name string) interface{} {
		for index, column := range columns {
			if strings.EqualFold(column, name) && index < len(row) {
				return row[index]
			}
		}
		return nil
	}
	return fmt.Sprintf("%v.%v.%03v", value("TABLE_CAT"), value("TABLE_NAME"), value("ORDINAL_POSITION"))
}

func (e *XMySQLExecutor) executeInformationSchemaKeyColumnUsageSelect(query string, session server.MySQLServerSession) *SelectResult {
	defaults := []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "TABLE_CATALOG", "TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "ORDINAL_POSITION", "POSITION_IN_UNIQUE_CONSTRAINT", "REFERENCED_TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "REFERENCED_COLUMN_NAME"}
	columns := requestedInformationSchemaColumns(query, defaults)
	filters := informationSchemaMetadataFilters(query)
	rows := make([][]interface{}, 0)
	for _, table := range e.scanFrmTables() {
		visibleTableName, visible := temporaryMetadataTableName(session, table.schemaName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, table.schemaName, table.tableName, false) || !metadataPatternMatches(table.schemaName, filters["table_schema"]) || !metadataPatternMatches(visibleTableName, filters["table_name"]) {
			continue
		}
		info, err := e.readPersistedTableInfo(table.schemaName, table.tableName)
		if err != nil {
			continue
		}
		for _, index := range info.Indexes {
			if autoForeignKey, _ := index["auto_foreign_key"].(bool); autoForeignKey {
				continue
			}
			name, _ := index["name"].(string)
			constraintType := "UNIQUE"
			if primary, _ := index["primary"].(bool); primary || strings.EqualFold(name, "PRIMARY") {
				constraintType = "PRIMARY KEY"
			}
			indexColumns, _ := index["columns"].([]interface{})
			for ordinal, indexColumn := range indexColumns {
				constraintName := name
				if !metadataPatternMatches(constraintName, filters["constraint_name"]) {
					continue
				}
				row := map[string]interface{}{
					"CONSTRAINT_CATALOG": "def", "CONSTRAINT_SCHEMA": table.schemaName, "CONSTRAINT_NAME": constraintName,
					"TABLE_CATALOG": "def", "TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName,
					"COLUMN_NAME": fmt.Sprint(indexColumn), "ORDINAL_POSITION": int64(ordinal + 1),
					"POSITION_IN_UNIQUE_CONSTRAINT": nil, "REFERENCED_TABLE_SCHEMA": nil, "REFERENCED_TABLE_NAME": nil, "REFERENCED_COLUMN_NAME": nil,
					"CONSTRAINT_TYPE": constraintType,
				}
				if performanceSchemaLockValuesMatch(query, row) {
					rows = append(rows, projectInformationSchemaRow(columns, row))
				}
			}
		}
		for fkIndex, rawFK := range info.ForeignKeys {
			constraintName := fmt.Sprint(rawFK["name"])
			if constraintName == "" || constraintName == "<nil>" {
				constraintName = fmt.Sprintf("FOREIGN_KEY_%d", fkIndex+1)
			}
			if !metadataPatternMatches(constraintName, filters["constraint_name"]) {
				continue
			}
			localColumns, _ := rawFK["columns"].([]interface{})
			refColumns, _ := rawFK["ref_columns"].([]interface{})
			for ordinal, localColumn := range localColumns {
				var refColumn interface{}
				if ordinal < len(refColumns) {
					refColumn = refColumns[ordinal]
				}
				row := map[string]interface{}{
					"CONSTRAINT_CATALOG": "def", "CONSTRAINT_SCHEMA": table.schemaName, "CONSTRAINT_NAME": constraintName,
					"TABLE_CATALOG": "def", "TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName,
					"COLUMN_NAME": fmt.Sprint(localColumn), "ORDINAL_POSITION": int64(ordinal + 1),
					"POSITION_IN_UNIQUE_CONSTRAINT": int64(ordinal + 1), "REFERENCED_TABLE_SCHEMA": foreignKeyReferencedSchema(rawFK, table.schemaName),
					"REFERENCED_TABLE_NAME": rawFK["ref_table"], "REFERENCED_COLUMN_NAME": refColumn,
					"CONSTRAINT_TYPE": "FOREIGN KEY",
				}
				if performanceSchemaLockValuesMatch(query, row) {
					rows = append(rows, projectInformationSchemaRow(columns, row))
				}
			}
		}
	}
	return newInformationSchemaSelectResult("information_schema_key_column_usage", columns, rows)
}

func (e *XMySQLExecutor) executeInformationSchemaTableConstraintsSelect(query string, session server.MySQLServerSession) *SelectResult {
	defaults := []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "TABLE_SCHEMA", "TABLE_NAME", "CONSTRAINT_TYPE", "ENFORCED"}
	columns := requestedInformationSchemaColumns(query, defaults)
	filters := informationSchemaMetadataFilters(query)
	rows := make([][]interface{}, 0)
	for _, table := range e.scanFrmTables() {
		visibleTableName, visible := temporaryMetadataTableName(session, table.schemaName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, table.schemaName, table.tableName, false) || !metadataPatternMatches(table.schemaName, filters["table_schema"]) || !metadataPatternMatches(visibleTableName, filters["table_name"]) {
			continue
		}
		info, err := e.readPersistedTableInfo(table.schemaName, table.tableName)
		if err != nil {
			continue
		}
		for _, index := range info.Indexes {
			if autoForeignKey, _ := index["auto_foreign_key"].(bool); autoForeignKey {
				continue
			}
			name, _ := index["name"].(string)
			if name == "" {
				continue
			}
			unique, _ := index["unique"].(bool)
			primary, _ := index["primary"].(bool)
			if !unique && !primary && !strings.EqualFold(name, "PRIMARY") {
				continue
			}
			constraintType := "UNIQUE"
			if primary || strings.EqualFold(name, "PRIMARY") {
				constraintType = "PRIMARY KEY"
			}
			row := map[string]interface{}{"CONSTRAINT_CATALOG": "def", "CONSTRAINT_SCHEMA": table.schemaName, "CONSTRAINT_NAME": name, "TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName, "CONSTRAINT_TYPE": constraintType, "ENFORCED": "YES"}
			if metadataPatternMatches(name, filters["constraint_name"]) && metadataPatternMatches(constraintType, filters["constraint_type"]) {
				if performanceSchemaLockValuesMatch(query, row) {
					rows = append(rows, projectInformationSchemaRow(columns, row))
				}
			}
		}
		for fkIndex, rawFK := range info.ForeignKeys {
			name := fmt.Sprint(rawFK["name"])
			if name == "" || name == "<nil>" {
				name = fmt.Sprintf("FOREIGN_KEY_%d", fkIndex+1)
			}
			if metadataPatternMatches(name, filters["constraint_name"]) && metadataPatternMatches("FOREIGN KEY", filters["constraint_type"]) {
				row := map[string]interface{}{"CONSTRAINT_CATALOG": "def", "CONSTRAINT_SCHEMA": table.schemaName, "CONSTRAINT_NAME": name, "TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName, "CONSTRAINT_TYPE": "FOREIGN KEY", "ENFORCED": "YES"}
				if performanceSchemaLockValuesMatch(query, row) {
					rows = append(rows, projectInformationSchemaRow(columns, row))
				}
			}
		}
		checkNames := make(map[string]string, len(info.CheckNames))
		for name, expression := range info.CheckNames {
			checkNames[name] = expression
		}
		for checkIndex, expression := range info.Checks {
			name := ""
			for candidate, candidateExpression := range checkNames {
				if strings.EqualFold(candidateExpression, expression) {
					name = candidate
					break
				}
			}
			if name == "" {
				name = fmt.Sprintf("check_%d", checkIndex+1)
			}
			if !metadataPatternMatches(name, filters["constraint_name"]) || !metadataPatternMatches("CHECK", filters["constraint_type"]) {
				continue
			}
			enforced := "YES"
			if value, ok := info.CheckEnforced[strings.ToLower(name)]; ok && !value {
				enforced = "NO"
			}
			row := map[string]interface{}{
				"CONSTRAINT_CATALOG": "def", "CONSTRAINT_SCHEMA": table.schemaName, "CONSTRAINT_NAME": name,
				"TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName, "CONSTRAINT_TYPE": "CHECK", "ENFORCED": enforced,
			}
			if performanceSchemaLockValuesMatch(query, row) {
				rows = append(rows, projectInformationSchemaRow(columns, row))
			}
		}
	}
	return newInformationSchemaSelectResult("information_schema_table_constraints", columns, rows)
}

func (e *XMySQLExecutor) executeInformationSchemaCheckConstraintsSelect(query string, session server.MySQLServerSession) *SelectResult {
	defaults := []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "CHECK_CLAUSE"}
	columns := requestedInformationSchemaColumns(query, defaults)
	filters := informationSchemaMetadataFilters(query)
	rows := make([][]interface{}, 0)
	for _, table := range e.scanFrmTables() {
		visibleTableName, visible := temporaryMetadataTableName(session, table.schemaName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, table.schemaName, table.tableName, false) || !metadataPatternMatches(table.schemaName, filters["table_schema"]) || !metadataPatternMatches(visibleTableName, filters["table_name"]) {
			continue
		}
		info, err := e.readPersistedTableInfo(table.schemaName, table.tableName)
		if err != nil {
			continue
		}
		checkNames := make(map[string]string, len(info.CheckNames))
		for name, expression := range info.CheckNames {
			checkNames[name] = expression
		}
		for index, expression := range info.Checks {
			name := ""
			for candidate, candidateExpression := range checkNames {
				if strings.EqualFold(candidateExpression, expression) {
					name = candidate
					break
				}
			}
			if name == "" {
				name = fmt.Sprintf("check_%d", index+1)
			}
			if !metadataPatternMatches(name, filters["constraint_name"]) {
				continue
			}
			row := map[string]interface{}{
				"CONSTRAINT_CATALOG": "def", "CONSTRAINT_SCHEMA": table.schemaName, "CONSTRAINT_NAME": name,
				"TABLE_SCHEMA": table.schemaName, "TABLE_NAME": visibleTableName, "CHECK_CLAUSE": expression,
			}
			if performanceSchemaLockValuesMatch(query, row) {
				rows = append(rows, projectInformationSchemaRow(columns, row))
			}
		}
	}
	return newInformationSchemaSelectResult("information_schema_check_constraints", columns, rows)
}

func (e *XMySQLExecutor) executeInformationSchemaReferentialConstraintsSelect(query string, session server.MySQLServerSession) *SelectResult {
	defaults := []string{"CONSTRAINT_CATALOG", "CONSTRAINT_SCHEMA", "CONSTRAINT_NAME", "UNIQUE_CONSTRAINT_CATALOG", "UNIQUE_CONSTRAINT_SCHEMA", "UNIQUE_CONSTRAINT_NAME", "MATCH_OPTION", "UPDATE_RULE", "DELETE_RULE", "TABLE_NAME", "REFERENCED_TABLE_NAME"}
	columns := requestedInformationSchemaColumns(query, defaults)
	filters := informationSchemaMetadataFilters(query)
	rows := make([][]interface{}, 0)
	for _, table := range e.scanFrmTables() {
		visibleTableName, visible := temporaryMetadataTableName(session, table.schemaName, table.tableName)
		if !visible || !e.informationSchemaTableVisible(session, table.schemaName, table.tableName, false) || !metadataPatternMatches(table.schemaName, filters["table_schema"]) || !metadataPatternMatches(visibleTableName, filters["table_name"]) {
			continue
		}
		info, err := e.readPersistedTableInfo(table.schemaName, table.tableName)
		if err != nil {
			continue
		}
		for fkIndex, rawFK := range info.ForeignKeys {
			name := fmt.Sprint(rawFK["name"])
			if name == "" || name == "<nil>" {
				name = fmt.Sprintf("FOREIGN_KEY_%d", fkIndex+1)
			}
			if !metadataPatternMatches(name, filters["constraint_name"]) {
				continue
			}
			row := map[string]interface{}{
				"CONSTRAINT_CATALOG": "def", "CONSTRAINT_SCHEMA": table.schemaName, "CONSTRAINT_NAME": name,
				"UNIQUE_CONSTRAINT_CATALOG": "def", "UNIQUE_CONSTRAINT_SCHEMA": foreignKeyReferencedSchema(rawFK, table.schemaName), "UNIQUE_CONSTRAINT_NAME": e.referencedUniqueConstraintName(rawFK, table.schemaName),
				"MATCH_OPTION": "NONE", "UPDATE_RULE": foreignKeyReferentialRule(rawFK, "on_update"), "DELETE_RULE": foreignKeyReferentialRule(rawFK, "on_delete"),
				"TABLE_NAME": visibleTableName, "REFERENCED_TABLE_NAME": rawFK["ref_table"],
			}
			if performanceSchemaLockValuesMatch(query, row) {
				rows = append(rows, projectInformationSchemaRow(columns, row))
			}
		}
	}
	return newInformationSchemaSelectResult("information_schema_referential_constraints", columns, rows)
}
