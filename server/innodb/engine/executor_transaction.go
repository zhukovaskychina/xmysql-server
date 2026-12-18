package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	innodbcommon "github.com/zhukovaskychina/xmysql-server/server/innodb/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"github.com/zhukovaskychina/xmysql-server/server/replication"
)

type sessionTransactionState struct {
	Changes        []transactionDMLChange
	Statements     []replication.Statement
	Savepoints     []sessionSavepoint
	AccessMode     string
	IsolationLevel string
	// CommitKey is stable for one client transaction and is used by the
	// replication source to make commit retries idempotent.
	CommitKey        string
	StorageCommitted bool
	FullTextTables   map[string]string
}

type sessionSavepoint struct {
	name   string
	offset int
}

func normalizedTransactionCommand(query string) (cmd string, name string, ok bool) {
	q := strings.TrimSpace(query)
	q = strings.TrimSpace(strings.TrimRight(q, ";"))
	lower := strings.ToLower(q)
	switch {
	case lower == "begin" || lower == "begin work" || lower == "start transaction":
		return "begin", "", true
	case strings.HasPrefix(lower, "start transaction "):
		return normalizeStartTransactionOptions(strings.TrimSpace(lower[len("start transaction "):]))
	case lower == "commit" || strings.HasPrefix(lower, "commit work") || strings.HasPrefix(lower, "commit and") || strings.HasPrefix(lower, "commit release") || strings.HasPrefix(lower, "commit no release"):
		if option, ok := normalizedTransactionCompletionOptions(lower, "commit"); ok {
			return "commit", option, true
		}
		return "", "", false
	case lower == "rollback" || strings.HasPrefix(lower, "rollback work") || strings.HasPrefix(lower, "rollback and") || strings.HasPrefix(lower, "rollback release") || strings.HasPrefix(lower, "rollback no release"):
		if option, ok := normalizedTransactionCompletionOptions(lower, "rollback"); ok {
			return "rollback", option, true
		}
		return "", "", false
	case strings.HasPrefix(lower, "savepoint "):
		name := strings.TrimSpace(q[len("savepoint "):])
		return "savepoint", name, name != ""
	case strings.HasPrefix(lower, "rollback to savepoint "):
		name := strings.TrimSpace(q[len("rollback to savepoint "):])
		return "rollback_to_savepoint", name, name != ""
	case strings.HasPrefix(lower, "rollback to "):
		name := strings.TrimSpace(q[len("rollback to "):])
		return "rollback_to_savepoint", name, name != "" && !strings.EqualFold(name, "savepoint")
	case strings.HasPrefix(lower, "release savepoint "):
		name := strings.TrimSpace(q[len("release savepoint "):])
		return "release_savepoint", name, name != ""
	default:
		return "", "", false
	}
}

// normalizeStartTransactionOptions accepts MySQL's comma-separated
// transaction characteristics in either order. WITH CONSISTENT SNAPSHOT is
// independent of the access mode, while READ ONLY and READ WRITE are
// mutually exclusive and may each appear at most once.
func normalizeStartTransactionOptions(options string) (string, string, bool) {
	tokens := strings.Fields(strings.ReplaceAll(options, ",", " "))
	if len(tokens) == 0 {
		return "", "", false
	}
	consistentSnapshot := false
	accessMode := ""
	for index := 0; index < len(tokens); {
		switch tokens[index] {
		case "with":
			if index+2 >= len(tokens) || tokens[index+1] != "consistent" || tokens[index+2] != "snapshot" || consistentSnapshot {
				return "", "", false
			}
			consistentSnapshot = true
			index += 3
		case "read":
			if index+1 >= len(tokens) || (tokens[index+1] != "only" && tokens[index+1] != "write") || accessMode != "" {
				return "", "", false
			}
			if tokens[index+1] == "only" {
				accessMode = "READ ONLY"
			} else {
				accessMode = "READ WRITE"
			}
			index += 2
		default:
			return "", "", false
		}
	}
	switch accessMode {
	case "READ ONLY":
		return "begin_read_only", "", true
	case "READ WRITE":
		return "begin_read_write", "", true
	default:
		return "begin", "", true
	}
}

// normalizedTransactionCompletionOptions accepts the optional WORK, CHAIN,
// and RELEASE clauses shared by COMMIT and ROLLBACK. The option string is
// retained so execution can both start a chained transaction and request
// connection release after the completion has been acknowledged.
func normalizedTransactionCompletionOptions(query, verb string) (string, bool) {
	rest := strings.TrimSpace(strings.TrimPrefix(query, verb))
	if rest == "" {
		return "", true
	}
	if rest == "work" {
		return "", true
	}
	if strings.HasPrefix(rest, "work ") {
		rest = strings.TrimSpace(strings.TrimPrefix(rest, "work"))
	}
	if rest == "release" || rest == "no release" {
		return rest, true
	}
	if !strings.HasPrefix(rest, "and ") {
		return "", false
	}
	rest = strings.TrimSpace(strings.TrimPrefix(rest, "and "))
	chain := ""
	switch {
	case rest == "chain":
		chain = "chain"
		rest = ""
	case rest == "no chain":
		chain = "no chain"
		rest = ""
	case strings.HasPrefix(rest, "chain "):
		chain = "chain"
		rest = strings.TrimSpace(strings.TrimPrefix(rest, "chain"))
	case strings.HasPrefix(rest, "no chain "):
		chain = "no chain"
		rest = strings.TrimSpace(strings.TrimPrefix(rest, "no chain"))
	default:
		return "", false
	}
	if rest == "" {
		return chain, true
	}
	if rest != "release" && rest != "no release" {
		return "", false
	}
	return chain + " " + rest, true
}

func IsTransactionCommand(query string) bool {
	_, _, ok := normalizedTransactionCommand(query)
	return ok
}

func (e *XMySQLExecutor) executeTransactionCommand(ctx *ExecutionContext, cmd string, name string, session server.MySQLServerSession) {
	if session != nil {
		xaState := strings.ToUpper(strings.TrimSpace(fmt.Sprint(session.GetParamByName("xa_state"))))
		if xaState != "" && xaState != "<NIL>" {
			err := fmt.Errorf("XAER_PROTO: regular transaction command %s cannot be executed while an XA transaction is %s", strings.ToUpper(cmd), xaState)
			e.recordQueryError(ctx.DatabaseName, err)
			ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
			return
		}
		switch cmd {
		case "begin", "begin_read_only", "begin_read_write":
			e.syncTransactionDefaults(session)
			wasInTransaction, _ := session.GetParamByName("in_transaction").(bool)
			pendingIsolation, _ := session.GetParamByName("next_transaction_isolation").(string)
			pendingReadOnly := session.GetParamByName("next_transaction_read_only")
			pendingReadOnlySet := pendingReadOnly != nil
			if wasInTransaction {
				previousState := e.sessionTransactionState(session)
				// START TRANSACTION implicitly commits the previous transaction.
				// Do this before replacing its state so account changes,
				// replication statements, history, and active-transaction metrics
				// observe the same boundary as ordinary COMMIT.
				if err := e.commitSessionAccountChanges(session); err != nil {
					e.recordQueryError(ctx.DatabaseName, err)
					ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
					return
				}
				if _, hasClientStorageTransaction := session.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext); hasClientStorageTransaction {
					if err := e.commitClientStorageTransaction(session); err != nil {
						e.recordQueryError(ctx.DatabaseName, err)
						ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
						return
					}
				}
				if err := e.commitReplicationStatements(session); err != nil {
					e.recordQueryError(ctx.DatabaseName, err)
					ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
					return
				}
				e.refreshQueuedFullTextIndexes(previousState)
				e.recordPerformanceSchemaTransactionHistory(session, "COMMITTED")
				e.recordActiveTransactionDelta(session, -1)
			}
			e.clearSessionTransactionState(session)
			if cmd == "begin_read_only" {
				session.SetParamByName("tx_read_only", int64(1))
				session.SetParamByName("transaction_read_only", int64(1))
			} else if cmd == "begin_read_write" {
				session.SetParamByName("tx_read_only", int64(0))
				session.SetParamByName("transaction_read_only", int64(0))
			}
			state := e.sessionTransactionState(session)
			e.ensureTransactionCommitKey(session, state)
			state.AccessMode = transactionAccessMode(session)
			state.IsolationLevel = transactionIsolation(session)
			if strings.TrimSpace(pendingIsolation) != "" {
				state.IsolationLevel = pendingIsolation
			}
			if cmd == "begin" && pendingReadOnlySet {
				if sessionBoolValue(pendingReadOnly) {
					state.AccessMode = "READ ONLY"
				} else {
					state.AccessMode = "READ WRITE"
				}
			}
			session.SetParamByName("transaction_dml_state", state)
			session.SetParamByName("next_transaction_isolation", nil)
			session.SetParamByName("next_transaction_read_only", nil)
			session.SetParamByName("in_transaction", true)
			session.SetParamByName("transaction_journal_active", true)
			session.SessionContext().SetInTransaction(true)
			e.markPerformanceSchemaTransactionStart(session)
			e.recordActiveTransactionDelta(session, 1)
			if strings.Contains(strings.ToLower(strings.Join(strings.Fields(ctx.RawQuery), " ")), "with consistent snapshot") {
				ensureTransactionSnapshot(session)
				if transactionSnapshotCaptured(session) {
					_, release := e.withSQLReadView(context.Background(), session)
					release()
				}
			}
		case "commit", "rollback":
			wasInTransaction, _ := session.GetParamByName("in_transaction").(bool)
			hadInsertUpdate := sessionTransactionHasInsertUpdate(session)
			completionOptions := strings.ToLower(strings.TrimSpace(name))
			chain := completionOptions == "chain" || strings.HasPrefix(completionOptions, "chain ")
			release := completionOptions == "release" || strings.HasSuffix(completionOptions, " release")
			chainedIsolation := transactionIsolationForMetadata(session)
			chainedAccessMode := transactionAccessModeForMetadata(session)
			_, hasReplicationStorageTransaction := session.GetParamByName(replicationStorageTransactionContextKey).(*StorageTransactionContext)
			_, hasClientStorageTransaction := session.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext)
			if cmd == "rollback" {
				var err error
				if hasClientStorageTransaction {
					err = e.rollbackClientStorageTransaction(session)
					if err == nil {
						err = e.rollbackSessionTransaction(session, 0)
					}
				} else if hasReplicationStorageTransaction {
					err = e.rollbackReplicationStorageTransaction(session)
				} else {
					err = e.rollbackSessionTransaction(session, 0)
				}
				if err != nil {
					e.recordQueryError(ctx.DatabaseName, err)
					ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
					return
				}
				e.discardSessionAccountChanges(session)
			} else if err := e.commitSessionAccountChanges(session); err != nil {
				e.recordQueryError(ctx.DatabaseName, err)
				ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
				return
			} else if cmd == "commit" {
				if hasReplicationStorageTransaction {
					if err := e.commitReplicationStorageTransaction(session); err != nil {
						e.recordQueryError(ctx.DatabaseName, err)
						ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
						return
					}
				}
				if hasClientStorageTransaction {
					if err := e.commitClientStorageTransaction(session); err != nil {
						e.recordQueryError(ctx.DatabaseName, err)
						ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
						return
					}
				}
				// The local storage transaction is the commit authority. Publish
				// replication only after it succeeds; CommitKey makes a retry
				// idempotent if the publisher fails after its durable append.
				if err := e.commitReplicationStatements(session); err != nil {
					e.recordQueryError(ctx.DatabaseName, err)
					ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
					return
				}
				e.refreshQueuedFullTextIndexes(e.sessionTransactionState(session))
				if sessionBoolParam(session, "replication_replay") {
					transactionID := strings.TrimSpace(fmt.Sprint(session.GetParamByName("replication_transaction_id")))
					if transactionID != "" && transactionID != "<nil>" {
						// The commit record must be durable in the active journal
						// before the separate committed marker. This closes the
						// storage-page/marker window: if marker publication fails,
						// recovery preserves the already committed storage changes.
						if err := e.persistReplicationCommitRecord(transactionID); err != nil {
							e.recordQueryError(ctx.DatabaseName, err)
							ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
							return
						}
						if err := e.syncTransactionJournal(session); err != nil {
							e.recordQueryError(ctx.DatabaseName, err)
							ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
							return
						}
						if err := e.markReplicationTransactionCommitted(transactionID); err != nil {
							e.recordQueryError(ctx.DatabaseName, err)
							ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
							return
						}
					}
				}
			}
			if wasInTransaction {
				state := "COMMITTED"
				if cmd == "rollback" {
					state = "ROLLED BACK"
				}
				e.recordPerformanceSchemaTransactionHistory(session, state)
			}
			e.clearSessionTransactionState(session)
			session.SetParamByName("transaction_journal_active", false)
			session.SetParamByName("in_transaction", false)
			session.SessionContext().SetInTransaction(false)
			if wasInTransaction && e.metricsRecorder != nil {
				e.recordActiveTransactionDelta(session, -1)
				if cmd == "commit" {
					e.metricsRecorder.RecordTransactionCommitWithModeAndDML(transactionIsolation(session), transactionReadOnlyMode(session), hadInsertUpdate)
				} else {
					e.metricsRecorder.RecordTransactionRollback(transactionIsolation(session), "explicit")
				}
			} else if wasInTransaction {
				e.recordActiveTransactionDelta(session, -1)
			}
			if chain {
				e.startChainedTransaction(session, chainedIsolation, chainedAccessMode)
			}
			if release {
				// The network handler observes this marker after sending the OK
				// packet and closes the connection, matching COMMIT/ROLLBACK
				// RELEASE without dropping the completion response.
				session.SetParamByName("should_close", true)
			}
		case "savepoint":
			if err := e.captureTransactionSavepoint(session, name); err != nil {
				ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
				return
			}
		case "rollback_to_savepoint":
			if err := e.restoreTransactionSavepoint(session, name); err != nil {
				ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
				return
			}
			if e.metricsRecorder != nil {
				e.metricsRecorder.RecordTransactionRollbackToSavepoint()
			}
		case "release_savepoint":
			if err := e.releaseTransactionSavepoint(session, name); err != nil {
				ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
				return
			}
		}
	}
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_QUERY, Message: strings.ToUpper(cmd)}
}

// startChainedTransaction starts the transaction promised by COMMIT/ROLLBACK
// AND CHAIN. MySQL carries the just-finished transaction's characteristics
// into the new transaction instead of re-reading the session defaults.
func (e *XMySQLExecutor) startChainedTransaction(session server.MySQLServerSession, isolation, accessMode string) {
	if session == nil {
		return
	}
	isolation = strings.ToUpper(strings.TrimSpace(isolation))
	if isolation == "" {
		isolation = "REPEATABLE-READ"
	}
	if accessMode != "READ ONLY" {
		accessMode = "READ WRITE"
	}
	readOnly := int64(0)
	if accessMode == "READ ONLY" {
		readOnly = 1
	}
	session.SetParamByName("transaction_isolation", isolation)
	session.SetParamByName("tx_isolation", isolation)
	session.SetParamByName("tx_read_only", readOnly)
	session.SetParamByName("transaction_read_only", readOnly)
	session.SetParamByName("next_transaction_isolation", nil)
	session.SetParamByName("next_transaction_read_only", nil)
	state := e.sessionTransactionState(session)
	e.ensureTransactionCommitKey(session, state)
	state.AccessMode = accessMode
	state.IsolationLevel = isolation
	session.SetParamByName("transaction_dml_state", state)
	session.SetParamByName("transaction_journal_active", true)
	session.SetParamByName("in_transaction", true)
	session.SessionContext().SetInTransaction(true)
	e.markPerformanceSchemaTransactionStart(session)
	e.recordActiveTransactionDelta(session, 1)
}

// beginImplicitTransactionIfNeeded materializes the transaction state that
// MySQL exposes after the first DML in an autocommit=0 session. The storage
// journal can already be active before that first statement, but clients and
// transaction metadata must see an active transaction as well.
func (e *XMySQLExecutor) beginImplicitTransactionIfNeeded(session server.MySQLServerSession) {
	if e == nil || session == nil || sessionBoolParam(session, "in_transaction") || !sessionTransactionActive(session) {
		return
	}
	e.syncTransactionDefaults(session)
	state := e.sessionTransactionState(session)
	e.ensureTransactionCommitKey(session, state)
	state.AccessMode = transactionAccessMode(session)
	state.IsolationLevel = transactionIsolation(session)
	session.SetParamByName("transaction_dml_state", state)
	session.SetParamByName("transaction_journal_active", true)
	session.SetParamByName("in_transaction", true)
	session.SessionContext().SetInTransaction(true)
	e.markPerformanceSchemaTransactionStart(session)
	e.recordActiveTransactionDelta(session, 1)
}

// commitAutocommitTransaction applies the implicit COMMIT performed by
// SET autocommit=1 when an autocommit=0 transaction is active.
func (e *XMySQLExecutor) commitAutocommitTransaction(session server.MySQLServerSession) error {
	if e == nil || session == nil {
		return nil
	}
	if !sessionBoolParam(session, "in_transaction") {
		e.releaseSessionTransactionTableLocks(session)
		// A read-only REPEATABLE-READ transaction can have an active snapshot
		// without having opened a storage transaction. SET autocommit=1 still
		// ends that transaction and must discard the snapshot before the next
		// transaction on the same connection starts.
		if transactionSnapshotCaptured(session) {
			e.clearSessionTransactionState(session)
			session.SetParamByName("transaction_journal_active", false)
			session.SetParamByName("in_transaction", false)
			session.SessionContext().SetInTransaction(false)
		}
		return nil
	}
	if err := e.commitSessionAccountChanges(session); err != nil {
		return err
	}
	if err := e.commitClientStorageTransaction(session); err != nil {
		return err
	}
	if err := e.commitReplicationStatements(session); err != nil {
		return err
	}
	e.refreshQueuedFullTextIndexes(e.sessionTransactionState(session))
	isolation := transactionIsolation(session)
	hadInsertUpdate := sessionTransactionHasInsertUpdate(session)
	e.recordPerformanceSchemaTransactionHistory(session, "COMMITTED")
	e.clearSessionTransactionState(session)
	session.SetParamByName("transaction_journal_active", false)
	session.SetParamByName("in_transaction", false)
	session.SessionContext().SetInTransaction(false)
	e.recordActiveTransactionDelta(session, -1)
	if e.metricsRecorder != nil {
		e.metricsRecorder.RecordTransactionCommitWithModeAndDML(isolation, transactionReadOnlyMode(session), hadInsertUpdate)
	}
	return nil
}

// beginAutocommitDMLBoundary turns one autocommit DML statement into an
// explicit one-statement transaction boundary. This lets the DML executor
// write its row images and transaction journal before the physical storage
// commit, while commitAutocommitTransaction publishes the native transaction
// only after that storage commit succeeds.
func (e *XMySQLExecutor) beginAutocommitDMLBoundary(session server.MySQLServerSession) bool {
	if e == nil || session == nil || !sessionAutocommitEnabled(session) || sessionBoolParam(session, "in_transaction") {
		return false
	}
	e.syncTransactionDefaults(session)
	state := e.sessionTransactionState(session)
	e.ensureTransactionCommitKey(session, state)
	state.AccessMode = transactionAccessMode(session)
	state.IsolationLevel = transactionIsolation(session)
	session.SetParamByName("transaction_dml_state", state)
	session.SetParamByName("transaction_journal_active", true)
	session.SetParamByName("in_transaction", true)
	session.SetParamByName("autocommit_dml_boundary", true)
	session.SessionContext().SetInTransaction(true)
	e.markPerformanceSchemaTransactionStart(session)
	e.recordActiveTransactionDelta(session, 1)
	return true
}

func (e *XMySQLExecutor) finishAutocommitDMLBoundary(session server.MySQLServerSession, success bool) error {
	if e == nil || session == nil || !sessionBoolParam(session, "autocommit_dml_boundary") {
		return nil
	}
	if !success {
		if err := e.rollbackClientStorageTransaction(session); err != nil {
			return err
		}
		if err := e.rollbackSessionTransaction(session, 0); err != nil {
			return err
		}
		e.recordPerformanceSchemaTransactionHistory(session, "ROLLED BACK")
		e.clearSessionTransactionState(session)
		session.SetParamByName("transaction_journal_active", false)
		session.SetParamByName("in_transaction", false)
		session.SetParamByName("autocommit_dml_boundary", false)
		session.SessionContext().SetInTransaction(false)
		e.recordActiveTransactionDelta(session, -1)
		return nil
	}
	if err := e.commitAutocommitTransaction(session); err != nil {
		// Keep the transaction state intact when the storage commit has already
		// succeeded but native publication failed; the caller can retry COMMIT.
		return err
	}
	session.SetParamByName("autocommit_dml_boundary", false)
	return nil
}

func transactionIsolation(session server.MySQLServerSession) string {
	if session != nil {
		if value, ok := session.GetParamByName("transaction_isolation").(string); ok && strings.TrimSpace(value) != "" {
			return strings.ToUpper(value)
		}
		if value, ok := session.GetParamByName("tx_isolation").(string); ok && strings.TrimSpace(value) != "" {
			return strings.ToUpper(value)
		}
	}
	return "REPEATABLE-READ"
}

func transactionReadOnlyMode(session server.MySQLServerSession) bool {
	return sessionBoolParam(session, "tx_read_only") || sessionBoolParam(session, "transaction_read_only")
}

func sessionTransactionHasInsertUpdate(session server.MySQLServerSession) bool {
	if session == nil {
		return false
	}
	state, _ := session.GetParamByName("transaction_dml_state").(*sessionTransactionState)
	if state == nil {
		return false
	}
	for _, change := range state.Changes {
		if change.kind == "insert" || change.kind == "update" {
			return true
		}
	}
	return false
}

// syncTransactionDefaults materializes the manager's global transaction
// defaults for sessions that have not overridden them locally. The network
// handshake normally initializes these values, but direct engine users and
// newly-created sessions must observe SET GLOBAL TRANSACTION changes too.
func (e *XMySQLExecutor) syncTransactionDefaults(session server.MySQLServerSession) {
	if e == nil || session == nil || e.storageManager == nil {
		return
	}
	sysVars := e.storageManager.GetSystemVariablesManager()
	if sysVars == nil {
		return
	}
	sessionID := ""
	if value := session.GetParamByName("session_id"); value != nil {
		sessionID = strings.TrimSpace(fmt.Sprint(value))
	}
	isolation := session.GetParamByName("transaction_isolation")
	legacyIsolation := session.GetParamByName("tx_isolation")
	if isolation == nil && legacyIsolation == nil {
		if value, err := sysVars.GetVariable(sessionID, "transaction_isolation", manager.SessionScope); err == nil {
			if normalized, normalizeErr := normalizeTransactionIsolationValue(value); normalizeErr == nil {
				if strings.EqualFold(strings.TrimSpace(fmt.Sprint(value)), "REPEATABLE-READ") {
					normalized = "REPEATABLE-READ"
				}
				session.SetParamByName("transaction_isolation", normalized)
				session.SetParamByName("tx_isolation", normalized)
			}
		}
	} else if isolation == nil {
		session.SetParamByName("transaction_isolation", legacyIsolation)
	} else if legacyIsolation == nil {
		session.SetParamByName("tx_isolation", isolation)
	}
	readOnly := session.GetParamByName("transaction_read_only")
	legacyReadOnly := session.GetParamByName("tx_read_only")
	if readOnly == nil && legacyReadOnly == nil {
		if value, err := sysVars.GetVariable(sessionID, "transaction_read_only", manager.SessionScope); err == nil {
			readOnlyValue := int64(boolishToInt(value))
			session.SetParamByName("transaction_read_only", readOnlyValue)
			session.SetParamByName("tx_read_only", readOnlyValue)
		}
	} else if readOnly == nil {
		session.SetParamByName("transaction_read_only", legacyReadOnly)
	} else if legacyReadOnly == nil {
		session.SetParamByName("tx_read_only", readOnly)
	}
}

func transactionContextForSession(ctx context.Context, session server.MySQLServerSession) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if session == nil {
		return ctx
	}
	isolation := transactionIsolation(session)
	inTransaction := sessionBoolParam(session, "in_transaction")
	readOnly := false
	if inTransaction {
		readOnly = sessionBoolParam(session, "tx_read_only") || sessionBoolParam(session, "transaction_read_only")
		if raw := session.GetParamByName("transaction_dml_state"); raw != nil {
			if state, ok := raw.(*sessionTransactionState); ok && state != nil {
				if strings.TrimSpace(state.IsolationLevel) != "" {
					isolation = state.IsolationLevel
				}
				if state.AccessMode != "" {
					readOnly = strings.EqualFold(state.AccessMode, "READ ONLY")
				}
			}
		}
	} else {
		if pending, ok := session.GetParamByName("next_transaction_isolation").(string); ok && strings.TrimSpace(pending) != "" {
			isolation = pending
		}
		if pending := session.GetParamByName("next_transaction_read_only"); pending != nil {
			readOnly = sessionBoolValue(pending)
		}
	}
	isolation = strings.ToUpper(strings.ReplaceAll(isolation, "_", "-"))
	var isolationLevel uint8
	switch strings.ReplaceAll(isolation, "-", " ") {
	case "READ UNCOMMITTED":
		isolationLevel = common.TRX_ISO_READ_UNCOMMITTED
	case "READ COMMITTED":
		isolationLevel = common.TRX_ISO_READ_COMMITTED
	case "SERIALIZABLE":
		isolationLevel = common.TRX_ISO_SERIALIZABLE
	default:
		isolationLevel = common.TRX_ISO_REPEATABLE_READ
	}
	ctx = context.WithValue(ctx, "isolation_level", isolationLevel)
	ctx = context.WithValue(ctx, "read_only", readOnly)
	ctx = context.WithValue(ctx, storageTransactionSessionContextKey, session)
	if shared, ok := session.GetParamByName(replicationStorageTransactionContextKey).(*StorageTransactionContext); ok && shared != nil {
		ctx = context.WithValue(ctx, replicationStorageTransactionContextKey, shared)
	}
	if shared, ok := session.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext); ok && shared != nil {
		ctx = context.WithValue(ctx, clientStorageTransactionContextKey, shared)
	}
	return ctx
}

func (e *XMySQLExecutor) recordActiveTransactionDelta(session server.MySQLServerSession, delta int64) {
	if e == nil || e.metricsRecorder == nil {
		return
	}
	count := e.activeTransactions.Add(delta)
	if count < 0 {
		e.activeTransactions.Store(0)
		count = 0
	}
	e.metricsRecorder.SetActiveTransactions(transactionIsolation(session), int(count))
}

func (e *XMySQLExecutor) prepareTransactionalDML(session server.MySQLServerSession) error {
	return nil
}

func (e *XMySQLExecutor) sessionTransactionState(session server.MySQLServerSession) *sessionTransactionState {
	if session == nil {
		return nil
	}
	if raw := session.GetParamByName("transaction_dml_state"); raw != nil {
		if state, ok := raw.(*sessionTransactionState); ok {
			return state
		}
	}
	state := &sessionTransactionState{}
	session.SetParamByName("transaction_dml_state", state)
	return state
}

func (e *XMySQLExecutor) queueFullTextIndexRefresh(session server.MySQLServerSession, databaseName, tableName string) {
	if e == nil || session == nil || strings.TrimSpace(databaseName) == "" || strings.TrimSpace(tableName) == "" {
		return
	}
	state := e.sessionTransactionState(session)
	if state == nil {
		return
	}
	if state.FullTextTables == nil {
		state.FullTextTables = make(map[string]string)
	}
	key := strings.ToLower(strings.TrimSpace(databaseName) + "\x00" + strings.TrimSpace(tableName))
	state.FullTextTables[key] = strings.TrimSpace(databaseName) + "\x00" + strings.TrimSpace(tableName)
	session.SetParamByName("transaction_dml_state", state)
}

func (e *XMySQLExecutor) refreshQueuedFullTextIndexes(state *sessionTransactionState) {
	if e == nil || state == nil {
		return
	}
	for _, target := range state.FullTextTables {
		parts := strings.SplitN(target, "\x00", 2)
		if len(parts) != 2 {
			continue
		}
		if err := e.refreshFullTextIndexStateForTable(parts[0], parts[1]); err != nil {
			logger.Warnf("refresh FULLTEXT index state after COMMIT for %s.%s failed: %v", parts[0], parts[1], err)
		}
	}
}

// ensureTransactionCommitKey assigns one durable-publisher identity to the
// current client transaction. It must not be derived from the session alone:
// the same connection can commit many transactions over its lifetime.
func (e *XMySQLExecutor) ensureTransactionCommitKey(session server.MySQLServerSession, state *sessionTransactionState) string {
	if e == nil || session == nil || state == nil {
		return ""
	}
	if key := strings.TrimSpace(state.CommitKey); key != "" {
		return key
	}
	sequence := e.transactionSequence.Add(1)
	journalID := e.transactionJournalID(session)
	if journalID == "" {
		journalID = "session"
	}
	state.CommitKey = fmt.Sprintf("client:%s:%d", journalID, sequence)
	return state.CommitKey
}

func sessionTransactionActive(session server.MySQLServerSession) bool {
	return NewSessionTransactionState(session).Active()
}

func sessionAutocommitEnabled(session server.MySQLServerSession) bool {
	return NewSessionTransactionState(session).Autocommit()
}

// recordInnoDBNonLockingAutocommitReadOnlyCommit mirrors MySQL's
// trx_nl_ro_commits boundary: a successful table-backed SELECT executed with
// autocommit enabled and no explicit transaction. Metadata and constant
// SELECTs do not enter InnoDB and are intentionally excluded.
func (e *XMySQLExecutor) recordInnoDBNonLockingAutocommitReadOnlyCommit(session server.MySQLServerSession, query string, stmt *sqlparser.Select) {
	if e == nil || e.metricsRecorder == nil || session == nil || stmt == nil ||
		!sessionAutocommitEnabled(session) || sessionBoolParam(session, "in_transaction") ||
		selectHasNoFrom(stmt) {
		return
	}
	lowerQuery := strings.ToLower(strings.TrimSpace(query))
	if strings.Contains(lowerQuery, "information_schema.") || strings.Contains(lowerQuery, "performance_schema.") ||
		strings.Contains(lowerQuery, " for update") || strings.Contains(lowerQuery, " for share") ||
		strings.Contains(lowerQuery, " lock in share mode") {
		return
	}
	e.metricsRecorder.RecordNonLockingAutocommitReadOnlyCommit()
}

func (e *XMySQLExecutor) captureTransactionSavepoint(session server.MySQLServerSession, name string) error {
	if session == nil {
		return nil
	}
	state := e.sessionTransactionState(session)
	points := state.Savepoints[:0]
	for _, point := range state.Savepoints {
		if strings.EqualFold(point.name, name) {
			continue
		}
		points = append(points, point)
	}
	state.Savepoints = append(points, sessionSavepoint{name: name, offset: len(state.Changes)})
	session.SetParamByName("transaction_dml_state", state)
	session.SetParamByName("savepoints", transactionSavepointNames(state.Savepoints))
	session.SetParamByName("performance_schema_savepoint_count", int64Param(session.GetParamByName("performance_schema_savepoint_count"))+1)
	return nil
}

func (e *XMySQLExecutor) restoreTransactionSavepoint(session server.MySQLServerSession, name string) error {
	state := e.sessionTransactionState(session)
	if state == nil {
		return fmt.Errorf("savepoint %s does not exist", name)
	}
	for i := len(state.Savepoints) - 1; i >= 0; i-- {
		point := state.Savepoints[i]
		if !strings.EqualFold(point.name, name) {
			continue
		}
		if err := e.rollbackSessionTransaction(session, point.offset); err != nil {
			return err
		}
		state.Savepoints = state.Savepoints[:i+1]
		session.SetParamByName("transaction_dml_state", state)
		session.SetParamByName("savepoints", transactionSavepointNames(state.Savepoints))
		session.SetParamByName("performance_schema_rollback_to_savepoint_count", int64Param(session.GetParamByName("performance_schema_rollback_to_savepoint_count"))+1)
		return nil
	}
	return fmt.Errorf("savepoint %s does not exist", name)
}

func (e *XMySQLExecutor) releaseTransactionSavepoint(session server.MySQLServerSession, name string) error {
	state := e.sessionTransactionState(session)
	if state == nil {
		return nil
	}
	previousCount := len(state.Savepoints)
	next := state.Savepoints[:0]
	for _, point := range state.Savepoints {
		if strings.EqualFold(point.name, name) {
			continue
		}
		next = append(next, point)
	}
	state.Savepoints = next
	session.SetParamByName("transaction_dml_state", state)
	session.SetParamByName("savepoints", transactionSavepointNames(state.Savepoints))
	if len(next) != previousCount {
		session.SetParamByName("performance_schema_release_savepoint_count", int64Param(session.GetParamByName("performance_schema_release_savepoint_count"))+1)
	}
	return nil
}

func (e *XMySQLExecutor) clearSessionTransactionState(session server.MySQLServerSession) {
	e.releaseSessionTransactionTableLocks(session)
	if session != nil {
		clearTransactionSnapshot(session)
	}
	state := e.sessionTransactionState(session)
	if state == nil {
		return
	}
	state.Changes = nil
	state.Statements = nil
	state.Savepoints = nil
	state.AccessMode = ""
	state.IsolationLevel = ""
	state.CommitKey = ""
	state.StorageCommitted = false
	state.FullTextTables = nil
	session.SetParamByName("transaction_dml_state", state)
	session.SetParamByName(clientStorageTransactionContextKey, nil)
	session.SetParamByName("savepoints", []string{})
	session.SetParamByName("performance_schema_savepoint_count", int64(0))
	session.SetParamByName("performance_schema_rollback_to_savepoint_count", int64(0))
	session.SetParamByName("performance_schema_release_savepoint_count", int64(0))
	e.clearTransactionJournal(session)
}

func transactionSavepointNames(points []sessionSavepoint) []string {
	names := make([]string, 0, len(points))
	for _, point := range points {
		names = append(names, point.name)
	}
	return names
}

func (e *XMySQLExecutor) recordTransactionDMLChanges(session server.MySQLServerSession, changes []transactionDMLChange) {
	if session == nil || len(changes) == 0 {
		return
	}
	e.beginImplicitTransactionIfNeeded(session)
	journalActive, _ := session.GetParamByName("transaction_journal_active").(bool)
	replaying, _ := session.GetParamByName("replication_replay").(bool)
	_, hasClientStorageTransaction := session.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext)
	_, hasReplicationStorageTransaction := session.GetParamByName(replicationStorageTransactionContextKey).(*StorageTransactionContext)
	if !sessionTransactionActive(session) && !journalActive && !e.replicationControl().CommitPublishEnabled() {
		if !replaying && !hasClientStorageTransaction && !hasReplicationStorageTransaction {
			recordAutocommitClientTransactionChanges(e.getDataDir(), changes)
		}
		return
	}
	state := e.sessionTransactionState(session)
	e.ensureTransactionCommitKey(session, state)
	txn, _ := session.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext)
	if txn == nil {
		txn, _ = session.GetParamByName(replicationStorageTransactionContextKey).(*StorageTransactionContext)
	}
	if txn != nil {
		if e.txManager != nil {
			lsn := e.txManager.GetUndoLogManager().GetCurrentLSN(int64(txn.TransactionID))
			for i := range changes {
				changes[i].physical = txn.clusteredTables[strings.ToLower(changes[i].tableName)]
				changes[i].undoLSN = lsn
			}
		}
		if !replaying {
			registerPendingClientTransactionChanges(txn, changes)
		}
	}
	state.Changes = append(state.Changes, changes...)
	if !replaying {
		if statement, ok := session.GetParamByName("replication_current_statement").(replication.Statement); ok && strings.TrimSpace(statement.SQL) != "" {
			appendReplicationStatement(state, statement)
		}
	}
	session.SetParamByName("transaction_dml_state", state)
	if err := e.persistTransactionJournal(session, changes); err != nil {
		logger.Warnf("persist transaction journal failed: %v", err)
	}
	if !sessionTransactionActive(session) && !journalActive && !replaying {
		if err := e.commitReplicationStatements(session); err != nil {
			logger.Errorf("replication append failed after autocommit DML: %v", err)
		} else {
			e.finishAutocommitReplicationState(session)
		}
	}
}

func (e *XMySQLExecutor) rollbackSessionTransaction(session server.MySQLServerSession, offset int) error {
	state := e.sessionTransactionState(session)
	if state == nil || offset < 0 || offset > len(state.Changes) {
		return fmt.Errorf("invalid transaction rollback offset %d", offset)
	}
	// A storage commit may already have completed before replication publication
	// returned an error. In that ambiguous-but-durable state a later ROLLBACK
	// must not apply inverse DML to committed rows.
	if state.StorageCommitted {
		return nil
	}
	if len(state.Changes) == offset {
		return nil
	}
	dml, err := e.newStorageIntegratedDMLExecutor()
	if err != nil {
		return err
	}
	txn, _ := session.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext)
	if txn != nil && len(txn.clusteredTables) > 0 && e.txManager != nil {
		var lsn uint64
		if offset > 0 {
			lsn = state.Changes[offset-1].undoLSN
		}
		if err := e.txManager.GetUndoLogManager().PartialRollback(int64(txn.TransactionID), lsn); err != nil {
			return err
		}
	}
	for i := len(state.Changes) - 1; i >= offset; i-- {
		if state.Changes[i].physical {
			continue
		}
		if err := rollbackDMLChange(dml, state.Changes[i]); err != nil {
			return err
		}
	}
	state.Changes = state.Changes[:offset]
	if txn != nil {
		pendingClientTransactionChanges.Lock()
		pendingClientTransactionChanges.items[txn] = append([]transactionDMLChange(nil), state.Changes...)
		pendingClientTransactionChanges.Unlock()
	}
	session.SetParamByName("transaction_dml_state", state)
	return nil
}

func transactionAccessMode(session server.MySQLServerSession) string {
	if sessionBoolParam(session, "tx_read_only") || sessionBoolParam(session, "transaction_read_only") {
		return "READ ONLY"
	}
	return "READ WRITE"
}

func transactionAccessModeForMetadata(session server.MySQLServerSession) string {
	if session != nil {
		if raw := session.GetParamByName("transaction_dml_state"); raw != nil {
			if state, ok := raw.(*sessionTransactionState); ok && state != nil && state.AccessMode != "" {
				return state.AccessMode
			}
		}
	}
	return transactionAccessMode(session)
}

func transactionIsolationForMetadata(session server.MySQLServerSession) string {
	if session != nil {
		if raw := session.GetParamByName("transaction_dml_state"); raw != nil {
			if state, ok := raw.(*sessionTransactionState); ok && state != nil && state.IsolationLevel != "" {
				return strings.ReplaceAll(strings.ToUpper(state.IsolationLevel), "-", " ")
			}
		}
	}
	isolation := transactionIsolation(session)
	return strings.ReplaceAll(strings.ToUpper(isolation), "-", " ")
}
