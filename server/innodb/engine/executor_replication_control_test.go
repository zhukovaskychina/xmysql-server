package engine

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
	"github.com/zhukovaskychina/xmysql-server/server/replication"
)

// fakeReplicationControl is a test double for the complete ReplicationControl
// surface. Only the commit/XA entry points record calls; every administrative
// operation intentionally succeeds so the fake can be injected into any path.
type fakeReplicationControl struct {
	commits      int
	lastID       string
	lastChanges  []replication.RowChange
	lastStmts    []replication.Statement
	xaCommits    int
	xaRollbacks  int
	started      int
	stopped      int
	statusLoads  int
	statusSource replication.StatusSnapshot
}

func (f *fakeReplicationControl) Status() replication.StatusSnapshot {
	f.statusLoads++
	return f.statusSource
}

func (f *fakeReplicationControl) ChannelStatuses() []replication.StatusSnapshot { return nil }

func (f *fakeReplicationControl) StatusForChannel(string) (replication.StatusSnapshot, error) {
	return replication.StatusSnapshot{}, nil
}

func (f *fakeReplicationControl) Source() *replication.Source { return nil }
func (f *fakeReplicationControl) SourceForChannel(string) *replication.Source {
	return nil
}
func (f *fakeReplicationControl) Replica() *replication.Replica { return nil }
func (f *fakeReplicationControl) ReplicaForChannel(string) *replication.Replica {
	return nil
}
func (f *fakeReplicationControl) ReplicaRegistrations() []replication.ReplicaRegistration {
	return nil
}

func (f *fakeReplicationControl) Commit(statements []replication.Statement) error {
	f.commits++
	f.lastStmts = statements
	return nil
}

func (f *fakeReplicationControl) CommitTransaction(changes []replication.RowChange, statements []replication.Statement) error {
	f.commits++
	f.lastChanges = changes
	f.lastStmts = statements
	return nil
}

func (f *fakeReplicationControl) CommitTransactionWithID(id string, changes []replication.RowChange, statements []replication.Statement) error {
	f.commits++
	f.lastID = id
	f.lastChanges = changes
	f.lastStmts = statements
	return nil
}

func (f *fakeReplicationControl) CommitPublishEnabled() bool { return true }

func (f *fakeReplicationControl) XAPrepare(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error {
	return nil
}

func (f *fakeReplicationControl) XAOnePhaseCommit(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error {
	return nil
}

func (f *fakeReplicationControl) XACommit(string, replication.XAIdentity) error {
	f.xaCommits++
	return nil
}

func (f *fakeReplicationControl) XARollback(string, replication.XAIdentity) error {
	f.xaRollbacks++
	return nil
}

func (f *fakeReplicationControl) NativeXAEnabled() bool { return true }

func (f *fakeReplicationControl) Start() error {
	f.started++
	return nil
}

func (f *fakeReplicationControl) StartForChannel(string) error { return nil }

func (f *fakeReplicationControl) Stop() error {
	f.stopped++
	return nil
}

func (f *fakeReplicationControl) StopForChannel(string) error { return nil }

func (f *fakeReplicationControl) ChangeSource(string) error { return nil }
func (f *fakeReplicationControl) ChangeSourceForChannel(string, string) error {
	return nil
}
func (f *fakeReplicationControl) ChangeFilter(replication.ReplicationFilterConfig) error {
	return nil
}
func (f *fakeReplicationControl) ChangeFilterForChannel(string, replication.ReplicationFilterConfig) error {
	return nil
}

func (f *fakeReplicationControl) Reset() error                 { return nil }
func (f *fakeReplicationControl) ResetForChannel(string) error { return nil }
func (f *fakeReplicationControl) ResetAll() error              { return nil }
func (f *fakeReplicationControl) ResetAllForChannel(string) error {
	return nil
}
func (f *fakeReplicationControl) FlushLogs() error                      { return nil }
func (f *fakeReplicationControl) ResetMaster() error                    { return nil }
func (f *fakeReplicationControl) ResetBinaryLogsAndGTIDs(uint32) error  { return nil }
func (f *fakeReplicationControl) PurgeBinaryLogsTo(string) error        { return nil }
func (f *fakeReplicationControl) PurgeBinaryLogsBefore(time.Time) error { return nil }

func (f *fakeReplicationControl) Processlist() []server.MySQLServerSession { return nil }

func (f *fakeReplicationControl) SessionKill(uint32, server.MySQLServerSession) error {
	return nil
}

func (f *fakeReplicationControl) SessionQueryKill(uint32, server.MySQLServerSession) error {
	return nil
}

func (f *fakeReplicationControl) RunCommitMarkerHook(string) (bool, error) { return false, nil }

func (f *fakeReplicationControl) RunTransactionJournalSyncHook(string) (bool, error) {
	return false, nil
}

func TestReplicationControlReceivesCommit(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	control := &fakeReplicationControl{}
	executor.SetReplicationControlForTesting(control)
	require.NoError(t, executor.replication.CommitTransaction(nil, nil))
	require.Equal(t, 1, control.commits)
}

func TestReplicationControlReceivesCommitTransactionWithID(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	control := &fakeReplicationControl{}
	executor.SetReplicationControlForTesting(control)
	statements := []replication.Statement{{Database: "app", SQL: "insert into t values (1)"}}
	require.NoError(t, executor.replication.CommitTransactionWithID("tx-1", nil, statements))
	require.Equal(t, 1, control.commits)
	require.Equal(t, "tx-1", control.lastID)
	require.Equal(t, statements, control.lastStmts)
}

func TestExecutorCommitPathUsesReplicationControl(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	control := &fakeReplicationControl{}
	executor.SetReplicationControlForTesting(control)
	session := newTestMySQLSession()
	state := &sessionTransactionState{
		Statements: []replication.Statement{{Database: "app", SQL: "insert into t values (1)"}},
	}
	session.SetParamByName("transaction_dml_state", state)

	require.NoError(t, executor.commitReplicationStatements(session))
	require.Equal(t, 1, control.commits)
	require.Empty(t, state.Statements)
}

func TestDefaultReplicationControlHonorsLegacyCommitSetters(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	var got []replication.Statement
	executor.SetReplicationCommitTransactionHook(func(_ []replication.RowChange, statements []replication.Statement) error {
		got = statements
		return nil
	})
	require.True(t, executor.replication.CommitPublishEnabled())

	statements := []replication.Statement{{Database: "app", SQL: "insert into t values (1)"}}
	require.NoError(t, executor.replication.CommitTransaction(nil, statements))
	require.Equal(t, statements, got)
}

func TestDefaultReplicationControlPrefersIDHook(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	var (
		gotID      string
		gotStmts   []replication.Statement
		fallbackIn int
	)
	executor.SetReplicationCommitTransactionHook(func(_ []replication.RowChange, _ []replication.Statement) error {
		fallbackIn++
		return nil
	})
	executor.SetReplicationCommitTransactionHookWithID(func(id string, _ []replication.RowChange, statements []replication.Statement) error {
		gotID = id
		gotStmts = statements
		return nil
	})
	statements := []replication.Statement{{Database: "app", SQL: "insert into t values (1)"}}

	require.NoError(t, executor.replication.CommitTransactionWithID("tx-9", nil, statements))
	require.Equal(t, "tx-9", gotID)
	require.Equal(t, statements, gotStmts)
	require.Zero(t, fallbackIn)

	// An empty ID must fall back to the plain transaction hook, matching the
	// historical commitReplicationStatementsWithID dispatch.
	require.NoError(t, executor.replication.CommitTransactionWithID("", nil, statements))
	require.Equal(t, 1, fallbackIn)
}

func TestDefaultReplicationControlNilHooksAreNoOps(t *testing.T) {
	executor := &XMySQLExecutor{}
	control := executor.replicationControl()

	require.False(t, control.CommitPublishEnabled())
	require.False(t, control.NativeXAEnabled())
	require.NoError(t, control.Commit(nil))
	require.NoError(t, control.CommitTransaction(nil, nil))
	require.NoError(t, control.CommitTransactionWithID("tx-1", nil, nil))
	require.NoError(t, control.XAPrepare("tx-1", replication.XAIdentity{}, nil, nil))
	require.NoError(t, control.XACommit("tx-1", replication.XAIdentity{}))
	require.NoError(t, control.XARollback("tx-1", replication.XAIdentity{}))
	require.Nil(t, control.Source())
	require.Nil(t, control.Replica())
	require.Nil(t, control.Processlist())
	require.Equal(t, replication.StatusSnapshot{}, control.Status())
	require.Error(t, control.Start())
	require.Error(t, control.Stop())
}

func TestReplicationStatusProviderClearsChannelStatuses(t *testing.T) {
	executor := &XMySQLExecutor{}
	executor.SetReplicationChannelStatusProvider(func() []replication.StatusSnapshot {
		return []replication.StatusSnapshot{{Role: replication.RoleSource}}
	})
	require.Len(t, executor.replicationControl().ChannelStatuses(), 1)

	executor.SetReplicationStatusProvider(func() replication.StatusSnapshot {
		return replication.StatusSnapshot{Role: replication.RoleReplica}
	})
	require.Nil(t, executor.replicationControl().ChannelStatuses())
	require.Equal(t, replication.RoleReplica, executor.replicationControl().Status().Role)
}

func TestReplicationControlExposesTestHooks(t *testing.T) {
	executor := &XMySQLExecutor{}
	var marked, synced string
	executor.replicationCommitMarkerHook = func(transactionID string) error {
		marked = transactionID
		return nil
	}
	executor.transactionJournalSyncHook = func(journalID string) error {
		synced = journalID
		return nil
	}

	used, err := executor.replicationControl().RunCommitMarkerHook("tx-1")
	require.NoError(t, err)
	require.True(t, used)
	require.Equal(t, "tx-1", marked)

	used, err = executor.replicationControl().RunTransactionJournalSyncHook("journal-1")
	require.NoError(t, err)
	require.True(t, used)
	require.Equal(t, "journal-1", synced)
}

func TestInjectedReplicationControlReceivesAdministrativeOperations(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	control := &fakeReplicationControl{}
	executor.SetReplicationControlForTesting(control)

	require.NoError(t, executor.replication.Start())
	require.NoError(t, executor.replication.Stop())
	require.Equal(t, 1, control.started)
	require.Equal(t, 1, control.stopped)
}
