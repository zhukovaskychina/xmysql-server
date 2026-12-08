package engine

import (
	"sort"
	"strings"
	"time"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/replication"
)

// finishAutocommitReplicationState closes the lightweight replication state
// created for one autocommit statement. Explicit transactions keep their
// changes and CommitKey until COMMIT/ROLLBACK; otherwise consecutive DDL/DML
// statements on one connection could share a publisher identity.
func (e *XMySQLExecutor) finishAutocommitReplicationState(session server.MySQLServerSession) {
	if e == nil || session == nil {
		return
	}
	state := e.sessionTransactionState(session)
	if state == nil {
		return
	}
	state.Changes = nil
	state.Statements = nil
	state.CommitKey = ""
	state.StorageCommitted = false
	session.SetParamByName("transaction_dml_state", state)
	e.clearTransactionJournal(session)
}

func appendReplicationStatement(state *sessionTransactionState, statement replication.Statement) {
	if state == nil || strings.TrimSpace(statement.SQL) == "" {
		return
	}
	for _, existing := range state.Statements {
		if existing.Database == statement.Database && existing.SQL == statement.SQL {
			return
		}
	}
	state.Statements = append(state.Statements, statement)
}

func (e *XMySQLExecutor) commitReplicationStatements(session server.MySQLServerSession) error {
	return e.commitReplicationStatementsWithID(session, "")
}

func (e *XMySQLExecutor) commitReplicationStatementsWithID(session server.MySQLServerSession, transactionID string) error {
	if e == nil || (e.replicationCommitHook == nil && e.replicationCommitTransactionHook == nil && e.replicationCommitTransactionHookWithID == nil) || session == nil {
		return nil
	}
	replaying, _ := session.GetParamByName("replication_replay").(bool)
	if replaying {
		return nil
	}
	state := e.sessionTransactionState(session)
	if state == nil || len(state.Statements) == 0 {
		return nil
	}
	if strings.TrimSpace(transactionID) == "" {
		transactionID = strings.TrimSpace(state.CommitKey)
	}
	statements := append([]replication.Statement(nil), state.Statements...)
	if strings.TrimSpace(transactionID) != "" && e.replicationCommitTransactionHookWithID != nil {
		if err := e.replicationCommitTransactionHookWithID(transactionID, replicationRowsFromTransactionChanges(state.Changes), statements); err != nil {
			return err
		}
	} else if e.replicationCommitTransactionHook != nil {
		if err := e.replicationCommitTransactionHook(replicationRowsFromTransactionChanges(state.Changes), statements); err != nil {
			return err
		}
	} else if e.replicationCommitHook != nil {
		if err := e.replicationCommitHook(statements); err != nil {
			return err
		}
	}
	state.Statements = nil
	session.SetParamByName("transaction_dml_state", state)
	return nil
}

// SetReplicationCommitHook receives successfully executed, committed logical
// DML/DDL statements. The hook is intentionally injected from the engine so
// the executor remains usable without clustering.
func (e *XMySQLExecutor) SetReplicationCommitHook(hook func([]replication.Statement) error) {
	if e != nil {
		e.replicationCommitHook = hook
	}
}

// SetReplicationCommitTransactionHook receives one committed transaction's
// row images and statements together, allowing native row-event consumers and
// statement-based replicas to share one GTID boundary.
func (e *XMySQLExecutor) SetReplicationCommitTransactionHook(hook func([]replication.RowChange, []replication.Statement) error) {
	if e != nil {
		e.replicationCommitTransactionHook = hook
	}
}

// SetReplicationCommitTransactionHookWithID is used by XA-aware replication
// coordinators. The transaction ID remains stable when the client retries a
// commit after the downstream append has already succeeded.
func (e *XMySQLExecutor) SetReplicationCommitTransactionHookWithID(hook func(string, []replication.RowChange, []replication.Statement) error) {
	if e != nil {
		e.replicationCommitTransactionHookWithID = hook
	}
}

// SetReplicationXAPrepareHook receives an XA transaction at the durable
// PREPARE boundary. It is separate from the ordinary commit hook because a
// prepared XA GTID must not enter the executed set before XA COMMIT.
func (e *XMySQLExecutor) SetReplicationXAPrepareHook(hook func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error) {
	if e != nil {
		e.replicationXAPrepareHook = hook
	}
}

// SetReplicationXAOnePhaseCommitHook receives XA COMMIT ONE PHASE after the
// local storage commit. The source must publish XA_PREPARE_EVENT(one_phase=1)
// rather than a regular XID_EVENT.
func (e *XMySQLExecutor) SetReplicationXAOnePhaseCommitHook(hook func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error) {
	if e != nil {
		e.replicationXAOnePhaseCommitHook = hook
	}
}

// SetReplicationXACommitHook receives the terminal commit of a prepared XA
// transaction after storage/account changes have committed locally.
func (e *XMySQLExecutor) SetReplicationXACommitHook(hook func(string, replication.XAIdentity) error) {
	if e != nil {
		e.replicationXACommitHook = hook
	}
}

// SetReplicationXARollbackHook receives the terminal rollback of a prepared
// XA transaction so the source can publish XA ROLLBACK without advancing
// executed GTIDs.
func (e *XMySQLExecutor) SetReplicationXARollbackHook(hook func(string, replication.XAIdentity) error) {
	if e != nil {
		e.replicationXARollbackHook = hook
	}
}

func replicationRowsFromTransactionChanges(changes []transactionDMLChange) []replication.RowChange {
	if len(changes) == 0 {
		return nil
	}
	rows := make([]replication.RowChange, 0, len(changes))
	for _, change := range changes {
		columns := make(map[string]struct{}, len(change.before)+len(change.after))
		for column := range change.before {
			columns[column] = struct{}{}
		}
		for column := range change.after {
			columns[column] = struct{}{}
		}
		orderedColumns := make([]string, 0, len(columns))
		for column := range columns {
			orderedColumns = append(orderedColumns, column)
		}
		sort.Strings(orderedColumns)
		rows = append(rows, replication.RowChange{
			Table:       change.tableName,
			Action:      change.kind,
			Columns:     orderedColumns,
			ColumnTypes: cloneStringMap(change.columnTypes),
			Before:      cloneTransactionRow(change.before),
			After:       cloneTransactionRow(change.after),
		})
	}
	return rows
}

func (e *XMySQLExecutor) recordReplicationStatement(session server.MySQLServerSession, statement replication.Statement) {
	if e == nil || session == nil || (e.replicationCommitHook == nil && e.replicationCommitTransactionHook == nil && e.replicationCommitTransactionHookWithID == nil) || strings.TrimSpace(statement.SQL) == "" {
		return
	}
	if replaying, _ := session.GetParamByName("replication_replay").(bool); replaying {
		return
	}
	state := e.sessionTransactionState(session)
	e.ensureTransactionCommitKey(session, state)
	before := len(state.Statements)
	appendReplicationStatement(state, statement)
	if len(state.Statements) == before {
		return
	}
	session.SetParamByName("transaction_dml_state", state)
	journalActive, _ := session.GetParamByName("transaction_journal_active").(bool)
	if !sessionTransactionActive(session) && !journalActive {
		// Statement-only autocommit work (for example DDL) has no storage
		// transaction commit hook to establish the durable publication boundary.
		// Record the stable key and exact statement before calling the external
		// source publisher so a publisher outage can be retried after restart.
		if err := e.persistTransactionCommitRecord(e.transactionJournalID(session), state.CommitKey, state.Statements); err != nil {
			logger.Errorf("persist autocommit replication commit record failed: %v", err)
			return
		}
		if err := e.syncTransactionJournal(session); err != nil {
			logger.Errorf("sync autocommit replication commit record failed: %v", err)
			return
		}
		if err := e.commitReplicationStatements(session); err != nil {
			logger.Errorf("replication append failed after autocommit statement: %v", err)
		} else {
			e.finishAutocommitReplicationState(session)
		}
	}
}

// SetReplicationStatusProvider attaches the runtime status source used by
// SHOW REPLICA STATUS and SHOW SLAVE STATUS.
func (e *XMySQLExecutor) SetReplicationStatusProvider(provider func() replication.StatusSnapshot) {
	if e == nil {
		return
	}
	e.replicationStatus = provider
	// Tests and embedders frequently replace the default provider after engine
	// initialization. Do not let a previously wired channel snapshot provider
	// mask that replacement; production wiring installs the channel provider
	// explicitly afterwards.
	e.replicationChannelStatuses = nil
}

// SetReplicationChannelStatusProvider attaches the complete channel snapshot
// used by Performance Schema replication views.
func (e *XMySQLExecutor) SetReplicationChannelStatusProvider(provider func() []replication.StatusSnapshot) {
	if e == nil {
		return
	}
	e.replicationChannelStatuses = provider
}

// SetReplicationChannelProviders attaches named-channel status and stream
// providers while preserving the default-channel callbacks above.
func (e *XMySQLExecutor) SetReplicationChannelProviders(status func(string) (replication.StatusSnapshot, error), source func(string) *replication.Source, replica func(string) *replication.Replica) {
	if e == nil {
		return
	}
	e.replicationStatusForChannel = status
	e.replicationSourceForChannel = source
	e.replicationReplicaForChannel = replica
}

// SetReplicationSourceProvider attaches the source stream used by SHOW
// BINARY LOGS and SHOW BINLOG EVENTS.
func (e *XMySQLExecutor) SetReplicationSourceProvider(provider func() *replication.Source) {
	e.replicationSource = provider
}

// SetReplicationReplicaProvider attaches the local replica relay stream used
// by SHOW RELAYLOG EVENTS.
func (e *XMySQLExecutor) SetReplicationReplicaProvider(provider func() *replication.Replica) {
	e.replicationReplica = provider
}

// SetReplicationControl attaches the runtime operations used by START/STOP
// REPLICA (and their legacy SLAVE aliases). Keeping the callbacks at the
// executor boundary avoids coupling SQL execution to the replication package.
func (e *XMySQLExecutor) SetReplicationControl(start func() error, stop func() error) {
	if e == nil {
		return
	}
	e.replicationStart = start
	e.replicationStop = stop
}

// SetReplicationChannelControl attaches START/STOP operations for named
// replication channels.
func (e *XMySQLExecutor) SetReplicationChannelControl(start func(string) error, stop func(string) error) {
	if e == nil {
		return
	}
	e.replicationStartForChannel = start
	e.replicationStopForChannel = stop
}

// SetReplicationSourceControl attaches CHANGE REPLICATION SOURCE support.
func (e *XMySQLExecutor) SetReplicationSourceControl(change func(string) error) {
	if e == nil {
		return
	}
	e.replicationChangeSource = change
}

func (e *XMySQLExecutor) SetReplicationChannelSourceControl(change func(string, string) error) {
	if e == nil {
		return
	}
	e.replicationChangeSourceForChannel = change
}

// SetReplicationFilterControl attaches CHANGE REPLICATION FILTER support.
func (e *XMySQLExecutor) SetReplicationFilterControl(change func(replication.ReplicationFilterConfig) error) {
	if e == nil {
		return
	}
	e.replicationChangeFilter = change
}

func (e *XMySQLExecutor) SetReplicationChannelFilterControl(change func(string, replication.ReplicationFilterConfig) error) {
	if e == nil {
		return
	}
	e.replicationChangeFilterForChannel = change
}

// SetReplicationResetControl attaches RESET REPLICA support.
func (e *XMySQLExecutor) SetReplicationResetControl(reset func() error) {
	if e == nil {
		return
	}
	e.replicationReset = reset
}

func (e *XMySQLExecutor) SetReplicationChannelResetControl(reset func(string) error) {
	if e == nil {
		return
	}
	e.replicationResetForChannel = reset
}

// SetReplicationResetAllControl attaches RESET REPLICA ALL support.
func (e *XMySQLExecutor) SetReplicationResetAllControl(resetAll func() error) {
	if e == nil {
		return
	}
	e.replicationResetAll = resetAll
}

func (e *XMySQLExecutor) SetReplicationChannelResetAllControl(resetAll func(string) error) {
	if e == nil {
		return
	}
	e.replicationResetAllForChannel = resetAll
}

// SetReplicationSourceAdminControl attaches source-side binlog maintenance
// operations used by FLUSH BINARY LOGS and RESET MASTER.
func (e *XMySQLExecutor) SetReplicationSourceAdminControl(flush func() error, resetMaster func() error) {
	if e == nil {
		return
	}
	e.replicationFlushLogs = flush
	e.replicationResetMaster = resetMaster
}

// SetReplicationResetBinaryLogsAndGTIDsControl attaches MySQL 8.4's
// RESET BINARY LOGS AND GTIDS [TO n] source-side reset operation.
func (e *XMySQLExecutor) SetReplicationResetBinaryLogsAndGTIDsControl(reset func(uint32) error) {
	if e == nil {
		return
	}
	e.replicationResetBinaryLogsAndGTIDs = reset
}

// SetReplicationSourcePurgeControl attaches source-side PURGE BINARY LOGS.
func (e *XMySQLExecutor) SetReplicationSourcePurgeControl(purgeTo func(string) error) {
	if e == nil {
		return
	}
	e.replicationPurgeBinaryLogsTo = purgeTo
}

// SetReplicationSourcePurgeBeforeControl attaches source-side timestamp
// based PURGE BINARY LOGS maintenance.
func (e *XMySQLExecutor) SetReplicationSourcePurgeBeforeControl(purgeBefore func(time.Time) error) {
	if e == nil {
		return
	}
	e.replicationPurgeBinaryLogsBefore = purgeBefore
}

// SetSessionKillControl attaches the connection registry used by KILL
// CONNECTION. The network layer owns live sessions; the executor only
// validates and dispatches the SQL command through this callback.
func (e *XMySQLExecutor) SetSessionKillControl(kill func(uint32, server.MySQLServerSession) error) {
	if e == nil {
		return
	}
	e.sessionKill = kill
}

// SetSessionQueryKillControl attaches the connection registry used by KILL
// QUERY. The callback performs target ownership and privilege checks in the
// network layer before calling CancelActiveQuery.
func (e *XMySQLExecutor) SetSessionQueryKillControl(kill func(uint32, server.MySQLServerSession) error) {
	if e == nil {
		return
	}
	e.sessionQueryKill = kill
}

// SetProcesslistProvider attaches the live server session snapshot used by
// SHOW PROCESSLIST and INFORMATION_SCHEMA.PROCESSLIST.
func (e *XMySQLExecutor) SetProcesslistProvider(provider func() []server.MySQLServerSession) {
	if e == nil {
		return
	}
	e.processlistProvider = provider
}

// SetReplicaRegistrationProvider attaches the live native replication
// registrations used by SHOW REPLICAS and SHOW SLAVE HOSTS.
func (e *XMySQLExecutor) SetReplicaRegistrationProvider(provider func() []replication.ReplicaRegistration) {
	e.replicaRegistrations = provider
}
