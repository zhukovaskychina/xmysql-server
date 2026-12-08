package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSessionTransactionStateWrapsSessionParams(t *testing.T) {
	session := newTestMySQLSession()
	session.SetParamByName("in_transaction", true)
	session.SetParamByName("autocommit", "1")

	state := NewSessionTransactionState(session)
	require.True(t, state.Active())
	require.True(t, state.Autocommit())
}

func TestSessionTransactionStateDefaults(t *testing.T) {
	session := newTestMySQLSession()
	state := NewSessionTransactionState(session)

	require.False(t, state.Active())
	require.True(t, state.Autocommit())
	require.Equal(t, "REPEATABLE-READ", state.Isolation())
	require.False(t, state.ReadOnly())
	require.False(t, state.HasDML())
	require.False(t, state.JournalActive())
	require.Nil(t, state.Savepoints())
}

func TestSessionTransactionStateActiveMatchesLegacyHelper(t *testing.T) {
	cases := []struct {
		name     string
		params   map[string]interface{}
		expected bool
	}{
		{
			name:     "in transaction",
			params:   map[string]interface{}{"in_transaction": true},
			expected: true,
		},
		{
			name:     "autocommit string zero",
			params:   map[string]interface{}{"autocommit": "0"},
			expected: true,
		},
		{
			name:     "autocommit int64 zero",
			params:   map[string]interface{}{"autocommit": int64(0)},
			expected: true,
		},
		{
			name:     "autocommit int zero",
			params:   map[string]interface{}{"autocommit": 0},
			expected: true,
		},
		{
			name:     "autocommit bool false",
			params:   map[string]interface{}{"autocommit": false},
			expected: true,
		},
		{
			name:     "autocommit enabled",
			params:   map[string]interface{}{"autocommit": "1"},
			expected: false,
		},
		{
			// boolishToInt only recognizes 1/on/true/enabled, so the legacy
			// helper treats "off" like any other non-enabled value: disabled.
			name:     "autocommit off string is treated as disabled",
			params:   map[string]interface{}{"autocommit": "off"},
			expected: true,
		},
		{
			name:     "in transaction wins over enabled autocommit",
			params:   map[string]interface{}{"in_transaction": true, "autocommit": "1"},
			expected: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session := newTestMySQLSession()
			for key, value := range tc.params {
				session.SetParamByName(key, value)
			}
			state := NewSessionTransactionState(session)
			require.Equal(t, tc.expected, state.Active())
			require.Equal(t, tc.expected, sessionTransactionActive(session))
		})
	}
}

func TestSessionTransactionStateAutocommitMatchesLegacyHelper(t *testing.T) {
	cases := []struct {
		name     string
		params   map[string]interface{}
		expected bool
	}{
		{name: "unset defaults on", expected: true},
		{name: "string one", params: map[string]interface{}{"autocommit": "1"}, expected: true},
		{name: "string zero", params: map[string]interface{}{"autocommit": "0"}, expected: false},
		{name: "int64 one", params: map[string]interface{}{"autocommit": int64(1)}, expected: true},
		{name: "int zero", params: map[string]interface{}{"autocommit": 0}, expected: false},
		{name: "bool true", params: map[string]interface{}{"autocommit": true}, expected: true},
		{name: "bool false", params: map[string]interface{}{"autocommit": false}, expected: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			session := newTestMySQLSession()
			for key, value := range tc.params {
				session.SetParamByName(key, value)
			}
			state := NewSessionTransactionState(session)
			require.Equal(t, tc.expected, state.Autocommit())
			require.Equal(t, tc.expected, sessionAutocommitEnabled(session))
		})
	}
}

func TestSessionTransactionStateIsolation(t *testing.T) {
	session := newTestMySQLSession()
	state := NewSessionTransactionState(session)

	session.SetParamByName("transaction_isolation", "read-committed")
	require.Equal(t, "READ-COMMITTED", state.Isolation())

	// transaction_isolation is blank, so the legacy tx_isolation value wins.
	session.SetParamByName("transaction_isolation", "  ")
	session.SetParamByName("tx_isolation", "serializable")
	require.Equal(t, "SERIALIZABLE", state.Isolation())

	session.SetParamByName("transaction_isolation", "READ-UNCOMMITTED")
	require.Equal(t, "READ-UNCOMMITTED", state.Isolation())
}

func TestSessionTransactionStateReadOnly(t *testing.T) {
	session := newTestMySQLSession()
	state := NewSessionTransactionState(session)

	require.False(t, state.ReadOnly())

	session.SetParamByName("tx_read_only", int64(1))
	require.True(t, state.ReadOnly())

	session.SetParamByName("tx_read_only", int64(0))
	session.SetParamByName("transaction_read_only", true)
	require.True(t, state.ReadOnly())
}

func TestSessionTransactionStateHasDML(t *testing.T) {
	session := newTestMySQLSession()
	state := NewSessionTransactionState(session)

	require.False(t, state.HasDML())

	session.SetParamByName("transaction_dml_state", &sessionTransactionState{
		Changes: []transactionDMLChange{{kind: "delete"}},
	})
	require.False(t, state.HasDML())

	session.SetParamByName("transaction_dml_state", &sessionTransactionState{
		Changes: []transactionDMLChange{{kind: "delete"}, {kind: "insert"}},
	})
	require.True(t, state.HasDML())
	require.True(t, sessionTransactionHasInsertUpdate(session))

	session.SetParamByName("transaction_dml_state", &sessionTransactionState{
		Changes: []transactionDMLChange{{kind: "update"}},
	})
	require.True(t, state.HasDML())
	require.True(t, sessionTransactionHasInsertUpdate(session))
}

func TestSessionTransactionStateJournalActive(t *testing.T) {
	session := newTestMySQLSession()
	state := NewSessionTransactionState(session)

	require.False(t, state.JournalActive())

	session.SetParamByName("transaction_journal_active", true)
	require.True(t, state.JournalActive())

	session.SetParamByName("transaction_journal_active", false)
	require.False(t, state.JournalActive())
}

func TestSessionTransactionStateSavepointsReadsSharedStorage(t *testing.T) {
	session := newTestMySQLSession()
	state := NewSessionTransactionState(session)

	require.Nil(t, state.Savepoints())

	stored := &sessionTransactionState{
		Savepoints: []sessionSavepoint{{name: "sp1", offset: 2}, {name: "sp2", offset: 4}},
	}
	session.SetParamByName("transaction_dml_state", stored)

	require.Equal(t, stored.Savepoints, state.Savepoints())

	// The view does not cache: later mutations of the stored state are visible.
	stored.Savepoints = append(stored.Savepoints, sessionSavepoint{name: "sp3", offset: 5})
	require.Equal(t, stored.Savepoints, state.Savepoints())
}

func TestSessionTransactionStateAddSavepointMutatesSharedStorage(t *testing.T) {
	session := newTestMySQLSession()
	stored := &sessionTransactionState{
		Changes: []transactionDMLChange{{kind: "insert"}, {kind: "update"}},
	}
	session.SetParamByName("transaction_dml_state", stored)
	state := NewSessionTransactionState(session)

	state.AddSavepoint("sp1")

	require.Same(t, stored, session.GetParamByName("transaction_dml_state"))
	require.Equal(t, []sessionSavepoint{{name: "sp1", offset: 2}}, stored.Savepoints)
	require.Equal(t, []sessionSavepoint{{name: "sp1", offset: 2}}, state.Savepoints())
	require.Equal(t, []string{"sp1"}, session.GetParamByName("savepoints"))

	// Re-adding an existing savepoint replaces it instead of duplicating it.
	stored.Changes = append(stored.Changes, transactionDMLChange{kind: "insert"})
	state.AddSavepoint("sp1")
	require.Equal(t, []sessionSavepoint{{name: "sp1", offset: 3}}, stored.Savepoints)
	require.Equal(t, []string{"sp1"}, session.GetParamByName("savepoints"))

	state.AddSavepoint("sp2")
	require.Equal(t, []string{"sp1", "sp2"}, session.GetParamByName("savepoints"))
}

func TestSessionTransactionStateAddSavepointCreatesMissingState(t *testing.T) {
	session := newTestMySQLSession()
	state := NewSessionTransactionState(session)

	state.AddSavepoint("first")

	stored, ok := session.GetParamByName("transaction_dml_state").(*sessionTransactionState)
	require.True(t, ok)
	require.NotNil(t, stored)
	require.Equal(t, []sessionSavepoint{{name: "first", offset: 0}}, stored.Savepoints)
	require.Equal(t, []sessionSavepoint{{name: "first", offset: 0}}, state.Savepoints())
}

func TestSessionTransactionStateClearResetsSharedStorage(t *testing.T) {
	session := newTestMySQLSession()
	stored := &sessionTransactionState{
		Changes:          []transactionDMLChange{{kind: "insert"}},
		Statements:       nil,
		Savepoints:       []sessionSavepoint{{name: "sp1", offset: 1}},
		AccessMode:       "READ ONLY",
		IsolationLevel:   "SERIALIZABLE",
		CommitKey:        "client:journal:1",
		StorageCommitted: true,
		FullTextTables:   map[string]string{"db\x00t": "db\x00t"},
	}
	session.SetParamByName("transaction_dml_state", stored)
	session.SetParamByName("savepoints", []string{"sp1"})
	session.SetParamByName("in_transaction", true)
	session.SetParamByName("transaction_journal_active", true)

	state := NewSessionTransactionState(session)
	state.Clear()

	require.Same(t, stored, session.GetParamByName("transaction_dml_state"))
	require.Nil(t, stored.Changes)
	require.Nil(t, stored.Statements)
	require.Nil(t, stored.Savepoints)
	require.Empty(t, stored.AccessMode)
	require.Empty(t, stored.IsolationLevel)
	require.Empty(t, stored.CommitKey)
	require.False(t, stored.StorageCommitted)
	require.Nil(t, stored.FullTextTables)
	require.Equal(t, []string{}, session.GetParamByName("savepoints"))

	// Clear only owns the transaction state storage; transaction boundary and
	// journal flags belong to the executor-level transaction lifecycle.
	require.Equal(t, true, session.GetParamByName("in_transaction"))
	require.Equal(t, true, session.GetParamByName("transaction_journal_active"))
}

func TestSessionTransactionStateNilSession(t *testing.T) {
	state := NewSessionTransactionState(nil)

	require.False(t, state.Active())
	require.False(t, state.Autocommit())
	require.Equal(t, "REPEATABLE-READ", state.Isolation())
	require.False(t, state.ReadOnly())
	require.False(t, state.HasDML())
	require.False(t, state.JournalActive())
	require.Nil(t, state.Savepoints())
	require.NotPanics(t, func() {
		state.AddSavepoint("sp1")
		state.Clear()
	})
}
