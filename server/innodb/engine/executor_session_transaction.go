package engine

import (
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server"
)

// SessionTransactionState is a typed view over the transaction state stored in
// the transaction_dml_state session parameter. It deliberately keeps using the
// existing session parameter keys and value formats: old code keeps reading and
// writing those parameters directly while the migration is in progress, so this
// type must never cache state and must always read the session on demand.
type SessionTransactionState struct {
	session server.MySQLServerSession
}

func NewSessionTransactionState(session server.MySQLServerSession) *SessionTransactionState {
	return &SessionTransactionState{session: session}
}

// Active reports whether the session is in an explicit transaction or has
// autocommit disabled. It mirrors sessionTransactionActive.
func (s *SessionTransactionState) Active() bool {
	if s == nil || s.session == nil {
		return false
	}
	if inTxn, ok := s.session.GetParamByName("in_transaction").(bool); ok && inTxn {
		return true
	}
	switch v := s.session.GetParamByName("autocommit").(type) {
	case string:
		return boolishToInt(v) == 0
	case int64:
		return v == 0
	case int:
		return v == 0
	case bool:
		return !v
	default:
		return false
	}
}

// Autocommit reports whether autocommit is enabled, defaulting to enabled when
// the session has not stored the parameter yet. It mirrors
// sessionAutocommitEnabled.
func (s *SessionTransactionState) Autocommit() bool {
	if s == nil || s.session == nil {
		return false
	}
	raw := s.session.GetParamByName("autocommit")
	if raw == nil {
		return true
	}
	return sessionBoolValue(raw)
}

// Isolation returns the session transaction isolation level using the same
// precedence as transactionIsolation.
func (s *SessionTransactionState) Isolation() string {
	if s == nil {
		return "REPEATABLE-READ"
	}
	return transactionIsolation(s.session)
}

// ReadOnly reports the session transaction access mode using the same
// precedence as transactionReadOnlyMode.
func (s *SessionTransactionState) ReadOnly() bool {
	if s == nil {
		return false
	}
	return transactionReadOnlyMode(s.session)
}

// HasDML reports whether the stored transaction state contains an INSERT or
// UPDATE change.
func (s *SessionTransactionState) HasDML() bool {
	if s == nil {
		return false
	}
	return sessionTransactionHasInsertUpdate(s.session)
}

// JournalActive reports whether the transaction journal is active for the
// session.
func (s *SessionTransactionState) JournalActive() bool {
	if s == nil || s.session == nil {
		return false
	}
	active, _ := s.session.GetParamByName("transaction_journal_active").(bool)
	return active
}

// Savepoints returns the savepoints stored on the transaction state. The slice
// is the live storage value; callers must not assume it is a copy.
func (s *SessionTransactionState) Savepoints() []sessionSavepoint {
	if s == nil || s.session == nil {
		return nil
	}
	state := s.storedState()
	if state == nil {
		return nil
	}
	return state.Savepoints
}

// AddSavepoint records a savepoint at the current change offset, replacing any
// savepoint with the same name. It updates the same transaction_dml_state and
// savepoints session parameters that captureTransactionSavepoint uses.
func (s *SessionTransactionState) AddSavepoint(name string) {
	if s == nil || s.session == nil {
		return
	}
	state := s.ensureState()
	if state == nil {
		return
	}
	points := state.Savepoints[:0]
	for _, point := range state.Savepoints {
		if strings.EqualFold(point.name, name) {
			continue
		}
		points = append(points, point)
	}
	state.Savepoints = append(points, sessionSavepoint{name: name, offset: len(state.Changes)})
	s.session.SetParamByName("transaction_dml_state", state)
	s.session.SetParamByName("savepoints", transactionSavepointNames(state.Savepoints))
}

// Clear resets the fields of the stored transaction state. Transaction
// boundary flags, table locks, snapshots, and the transaction journal are owned
// by the executor-level lifecycle and are intentionally left untouched.
func (s *SessionTransactionState) Clear() {
	if s == nil || s.session == nil {
		return
	}
	state := s.ensureState()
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
	s.session.SetParamByName("transaction_dml_state", state)
	s.session.SetParamByName("savepoints", []string{})
}

// storedState returns the transaction state already stored on the session, or
// nil when there is none. It never creates state.
func (s *SessionTransactionState) storedState() *sessionTransactionState {
	if s == nil || s.session == nil {
		return nil
	}
	raw := s.session.GetParamByName("transaction_dml_state")
	state, _ := raw.(*sessionTransactionState)
	return state
}

// ensureState returns the stored transaction state, creating and storing an
// empty one when the session does not have it yet. This mirrors
// XMySQLExecutor.sessionTransactionState.
func (s *SessionTransactionState) ensureState() *sessionTransactionState {
	if state := s.storedState(); state != nil {
		return state
	}
	state := &sessionTransactionState{}
	s.session.SetParamByName("transaction_dml_state", state)
	return state
}
