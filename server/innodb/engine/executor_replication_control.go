package engine

import (
	"fmt"
	"strings"
	"time"

	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/replication"
)

// ReplicationControl is the executor-facing view of the replication runtime.
// It collapses the previously scattered replication hook/provider fields into
// one cohesive surface: status snapshots, source/replica streams, commit and
// XA publication, START/STOP and CHANGE operations, reset/purge maintenance,
// the session registry providers used by SHOW PROCESSLIST/KILL, and the
// test-only fault-injection hooks.
//
// The interface is deliberately only the read/execute side. Configuration is
// provided by ReplicationControlConfig so legacy SetReplication* adapters can
// keep writing the same storage without widening the operational contract.
type ReplicationControl interface {
	// Status snapshots.
	Status() replication.StatusSnapshot
	ChannelStatuses() []replication.StatusSnapshot
	StatusForChannel(channel string) (replication.StatusSnapshot, error)

	// Source/replica streams and registrations.
	Source() *replication.Source
	SourceForChannel(channel string) *replication.Source
	Replica() *replication.Replica
	ReplicaForChannel(channel string) *replication.Replica
	ReplicaRegistrations() []replication.ReplicaRegistration

	// Commit and XA publication.
	Commit(statements []replication.Statement) error
	CommitTransaction(changes []replication.RowChange, statements []replication.Statement) error
	CommitTransactionWithID(id string, changes []replication.RowChange, statements []replication.Statement) error
	CommitPublishEnabled() bool
	XAPrepare(id string, identity replication.XAIdentity, changes []replication.RowChange, statements []replication.Statement) error
	XAOnePhaseCommit(id string, identity replication.XAIdentity, changes []replication.RowChange, statements []replication.Statement) error
	XACommit(id string, identity replication.XAIdentity) error
	XARollback(id string, identity replication.XAIdentity) error
	NativeXAEnabled() bool

	// START/STOP REPLICA control operations.
	Start() error
	StartForChannel(channel string) error
	Stop() error
	StopForChannel(channel string) error

	// CHANGE REPLICATION SOURCE / CHANGE REPLICATION FILTER.
	ChangeSource(sourceURL string) error
	ChangeSourceForChannel(channel, sourceURL string) error
	ChangeFilter(config replication.ReplicationFilterConfig) error
	ChangeFilterForChannel(channel string, config replication.ReplicationFilterConfig) error

	// RESET/PURGE/FLUSH source administration.
	Reset() error
	ResetForChannel(channel string) error
	ResetAll() error
	ResetAllForChannel(channel string) error
	FlushLogs() error
	ResetMaster() error
	ResetBinaryLogsAndGTIDs(index uint32) error
	PurgeBinaryLogsTo(target string) error
	PurgeBinaryLogsBefore(cutoff time.Time) error

	// Session registry providers (SHOW PROCESSLIST / KILL).
	Processlist() []server.MySQLServerSession
	SessionKill(id uint32, session server.MySQLServerSession) error
	SessionQueryKill(id uint32, session server.MySQLServerSession) error

	// Test-only fault injection hooks. The bool reports whether a hook was
	// installed; a missing hook is a no-op, matching the historical direct
	// nil checks.
	RunCommitMarkerHook(transactionID string) (bool, error)
	RunTransactionJournalSyncHook(journalID string) (bool, error)
}

// ReplicationControlConfig is the write side of ReplicationControl. It is
// implemented by the default control so the existing SetReplication* public
// adapters can keep their signatures while writing into the control.
type ReplicationControlConfig interface {
	SetCommitHook(hook func([]replication.Statement) error)
	SetCommitTransactionHook(hook func([]replication.RowChange, []replication.Statement) error)
	SetCommitTransactionHookWithID(hook func(string, []replication.RowChange, []replication.Statement) error)
	SetXAPrepareHook(hook func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error)
	SetXAOnePhaseCommitHook(hook func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error)
	SetXACommitHook(hook func(string, replication.XAIdentity) error)
	SetXARollbackHook(hook func(string, replication.XAIdentity) error)
	SetStatusProvider(provider func() replication.StatusSnapshot)
	SetChannelStatusProvider(provider func() []replication.StatusSnapshot)
	SetChannelProviders(status func(string) (replication.StatusSnapshot, error), source func(string) *replication.Source, replica func(string) *replication.Replica)
	SetSourceProvider(provider func() *replication.Source)
	SetReplicaProvider(provider func() *replication.Replica)
	SetReplicaRegistrationProvider(provider func() []replication.ReplicaRegistration)
	SetControl(start func() error, stop func() error)
	SetChannelControl(start func(string) error, stop func(string) error)
	SetSourceControl(change func(string) error)
	SetChannelSourceControl(change func(string, string) error)
	SetFilterControl(change func(replication.ReplicationFilterConfig) error)
	SetChannelFilterControl(change func(string, replication.ReplicationFilterConfig) error)
	SetResetControl(reset func() error)
	SetChannelResetControl(reset func(string) error)
	SetResetAllControl(resetAll func() error)
	SetChannelResetAllControl(resetAll func(string) error)
	SetSourceAdminControl(flush func() error, resetMaster func() error)
	SetResetBinaryLogsAndGTIDsControl(reset func(uint32) error)
	SetSourcePurgeControl(purgeTo func(string) error)
	SetSourcePurgeBeforeControl(purgeBefore func(time.Time) error)
	SetSessionKillControl(kill func(uint32, server.MySQLServerSession) error)
	SetSessionQueryKillControl(kill func(uint32, server.MySQLServerSession) error)
	SetProcesslistProvider(provider func() []server.MySQLServerSession)
}

// replicationControlState is the single storage location that used to be 33
// separate fields on XMySQLExecutor. It is embedded in XMySQLExecutor so
// existing in-package callers that still read a specific hook keep compiling
// while the control becomes the only writer.
type replicationControlState struct {
	replicationCommitHook                  func([]replication.Statement) error
	replicationCommitTransactionHook       func([]replication.RowChange, []replication.Statement) error
	replicationCommitTransactionHookWithID func(string, []replication.RowChange, []replication.Statement) error
	replicationCommitMarkerHook            func(string) error // test-only fault injection
	transactionJournalSyncHook             func(string) error // test-only fault injection
	replicationXAPrepareHook               func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error
	replicationXAOnePhaseCommitHook        func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error
	replicationXACommitHook                func(string, replication.XAIdentity) error
	replicationXARollbackHook              func(string, replication.XAIdentity) error
	replicationStatus                      func() replication.StatusSnapshot
	replicationChannelStatuses             func() []replication.StatusSnapshot
	replicationStatusForChannel            func(string) (replication.StatusSnapshot, error)
	replicationSource                      func() *replication.Source
	replicationSourceForChannel            func(string) *replication.Source
	replicationReplica                     func() *replication.Replica
	replicationReplicaForChannel           func(string) *replication.Replica
	replicaRegistrations                   func() []replication.ReplicaRegistration
	replicationStart                       func() error
	replicationStartForChannel             func(string) error
	replicationStop                        func() error
	replicationStopForChannel              func(string) error
	replicationChangeSource                func(string) error
	replicationChangeSourceForChannel      func(string, string) error
	replicationChangeFilter                func(replication.ReplicationFilterConfig) error
	replicationChangeFilterForChannel      func(string, replication.ReplicationFilterConfig) error
	replicationReset                       func() error
	replicationResetForChannel             func(string) error
	replicationResetAll                    func() error
	replicationResetAllForChannel          func(string) error
	replicationFlushLogs                   func() error
	replicationResetMaster                 func() error
	replicationResetBinaryLogsAndGTIDs     func(uint32) error
	replicationPurgeBinaryLogsTo           func(string) error
	replicationPurgeBinaryLogsBefore       func(time.Time) error
}

// defaultReplicationControl implements both ReplicationControl and
// ReplicationControlConfig over executor-owned state. The executor back
// pointer is only used for the processlist/kill providers, which remain
// ordinary XMySQLExecutor fields because existing test fixtures build them in
// composite literals.
type defaultReplicationControl struct {
	executor *XMySQLExecutor
	state    *replicationControlState
}

func (c *defaultReplicationControl) controlState() *replicationControlState {
	if c == nil {
		return nil
	}
	return c.state
}

func (c *defaultReplicationControl) Status() replication.StatusSnapshot {
	state := c.controlState()
	if state == nil || state.replicationStatus == nil {
		return replication.StatusSnapshot{}
	}
	return state.replicationStatus()
}

func (c *defaultReplicationControl) ChannelStatuses() []replication.StatusSnapshot {
	state := c.controlState()
	if state == nil || state.replicationChannelStatuses == nil {
		return nil
	}
	return state.replicationChannelStatuses()
}

func (c *defaultReplicationControl) StatusForChannel(channel string) (replication.StatusSnapshot, error) {
	state := c.controlState()
	if state == nil || state.replicationStatusForChannel == nil {
		return replication.StatusSnapshot{}, fmt.Errorf("only the default replication channel is supported")
	}
	return state.replicationStatusForChannel(channel)
}

func (c *defaultReplicationControl) Source() *replication.Source {
	state := c.controlState()
	if state == nil || state.replicationSource == nil {
		return nil
	}
	return state.replicationSource()
}

func (c *defaultReplicationControl) SourceForChannel(channel string) *replication.Source {
	state := c.controlState()
	if state == nil || state.replicationSourceForChannel == nil {
		return nil
	}
	return state.replicationSourceForChannel(channel)
}

func (c *defaultReplicationControl) Replica() *replication.Replica {
	state := c.controlState()
	if state == nil || state.replicationReplica == nil {
		return nil
	}
	return state.replicationReplica()
}

func (c *defaultReplicationControl) ReplicaForChannel(channel string) *replication.Replica {
	state := c.controlState()
	if state == nil || state.replicationReplicaForChannel == nil {
		return nil
	}
	return state.replicationReplicaForChannel(channel)
}

func (c *defaultReplicationControl) ReplicaRegistrations() []replication.ReplicaRegistration {
	state := c.controlState()
	if state == nil || state.replicaRegistrations == nil {
		return nil
	}
	return state.replicaRegistrations()
}

func (c *defaultReplicationControl) Commit(statements []replication.Statement) error {
	state := c.controlState()
	if state == nil || state.replicationCommitHook == nil {
		return nil
	}
	return state.replicationCommitHook(statements)
}

func (c *defaultReplicationControl) CommitTransaction(changes []replication.RowChange, statements []replication.Statement) error {
	state := c.controlState()
	if state == nil {
		return nil
	}
	if state.replicationCommitTransactionHook != nil {
		return state.replicationCommitTransactionHook(changes, statements)
	}
	if state.replicationCommitHook != nil {
		return state.replicationCommitHook(statements)
	}
	return nil
}

func (c *defaultReplicationControl) CommitTransactionWithID(id string, changes []replication.RowChange, statements []replication.Statement) error {
	state := c.controlState()
	if state == nil {
		return nil
	}
	if strings.TrimSpace(id) != "" && state.replicationCommitTransactionHookWithID != nil {
		return state.replicationCommitTransactionHookWithID(id, changes, statements)
	}
	return c.CommitTransaction(changes, statements)
}

func (c *defaultReplicationControl) CommitPublishEnabled() bool {
	state := c.controlState()
	if state == nil {
		return false
	}
	return state.replicationCommitHook != nil ||
		state.replicationCommitTransactionHook != nil ||
		state.replicationCommitTransactionHookWithID != nil
}

func (c *defaultReplicationControl) XAPrepare(id string, identity replication.XAIdentity, changes []replication.RowChange, statements []replication.Statement) error {
	state := c.controlState()
	if state == nil || state.replicationXAPrepareHook == nil {
		return nil
	}
	return state.replicationXAPrepareHook(id, identity, changes, statements)
}

func (c *defaultReplicationControl) XAOnePhaseCommit(id string, identity replication.XAIdentity, changes []replication.RowChange, statements []replication.Statement) error {
	state := c.controlState()
	if state == nil || state.replicationXAOnePhaseCommitHook == nil {
		return nil
	}
	return state.replicationXAOnePhaseCommitHook(id, identity, changes, statements)
}

func (c *defaultReplicationControl) XACommit(id string, identity replication.XAIdentity) error {
	state := c.controlState()
	if state == nil || state.replicationXACommitHook == nil {
		return nil
	}
	return state.replicationXACommitHook(id, identity)
}

func (c *defaultReplicationControl) XARollback(id string, identity replication.XAIdentity) error {
	state := c.controlState()
	if state == nil || state.replicationXARollbackHook == nil {
		return nil
	}
	return state.replicationXARollbackHook(id, identity)
}

func (c *defaultReplicationControl) NativeXAEnabled() bool {
	state := c.controlState()
	if state == nil {
		return false
	}
	return state.replicationXAPrepareHook != nil ||
		state.replicationXAOnePhaseCommitHook != nil ||
		state.replicationXACommitHook != nil ||
		state.replicationXARollbackHook != nil
}

func (c *defaultReplicationControl) Start() error {
	state := c.controlState()
	if state == nil || state.replicationStart == nil {
		return fmt.Errorf("replication runtime is not configured")
	}
	return state.replicationStart()
}

func (c *defaultReplicationControl) StartForChannel(channel string) error {
	state := c.controlState()
	if state == nil || state.replicationStartForChannel == nil {
		return fmt.Errorf("only the default replication channel is supported")
	}
	return state.replicationStartForChannel(channel)
}

func (c *defaultReplicationControl) Stop() error {
	state := c.controlState()
	if state == nil || state.replicationStop == nil {
		return fmt.Errorf("replication runtime is not configured")
	}
	return state.replicationStop()
}

func (c *defaultReplicationControl) StopForChannel(channel string) error {
	state := c.controlState()
	if state == nil || state.replicationStopForChannel == nil {
		return fmt.Errorf("only the default replication channel is supported")
	}
	return state.replicationStopForChannel(channel)
}

func (c *defaultReplicationControl) ChangeSource(sourceURL string) error {
	state := c.controlState()
	if state == nil || state.replicationChangeSource == nil {
		return fmt.Errorf("replication runtime is not configured")
	}
	return state.replicationChangeSource(sourceURL)
}

func (c *defaultReplicationControl) ChangeSourceForChannel(channel, sourceURL string) error {
	state := c.controlState()
	if state == nil || state.replicationChangeSourceForChannel == nil {
		return fmt.Errorf("only the default replication channel is supported")
	}
	return state.replicationChangeSourceForChannel(channel, sourceURL)
}

func (c *defaultReplicationControl) ChangeFilter(config replication.ReplicationFilterConfig) error {
	state := c.controlState()
	if state == nil || state.replicationChangeFilter == nil {
		return fmt.Errorf("replication runtime is not configured")
	}
	return state.replicationChangeFilter(config)
}

func (c *defaultReplicationControl) ChangeFilterForChannel(channel string, config replication.ReplicationFilterConfig) error {
	state := c.controlState()
	if state == nil || state.replicationChangeFilterForChannel == nil {
		return fmt.Errorf("only the default replication channel is supported")
	}
	return state.replicationChangeFilterForChannel(channel, config)
}

func (c *defaultReplicationControl) Reset() error {
	state := c.controlState()
	if state == nil || state.replicationReset == nil {
		return fmt.Errorf("replication runtime is not configured")
	}
	return state.replicationReset()
}

func (c *defaultReplicationControl) ResetForChannel(channel string) error {
	state := c.controlState()
	if state == nil || state.replicationResetForChannel == nil {
		return fmt.Errorf("only the default replication channel is supported")
	}
	return state.replicationResetForChannel(channel)
}

func (c *defaultReplicationControl) ResetAll() error {
	state := c.controlState()
	if state == nil || state.replicationResetAll == nil {
		return fmt.Errorf("replication runtime is not configured")
	}
	return state.replicationResetAll()
}

func (c *defaultReplicationControl) ResetAllForChannel(channel string) error {
	state := c.controlState()
	if state == nil || state.replicationResetAllForChannel == nil {
		return fmt.Errorf("only the default replication channel is supported")
	}
	return state.replicationResetAllForChannel(channel)
}

func (c *defaultReplicationControl) FlushLogs() error {
	state := c.controlState()
	if state == nil || state.replicationFlushLogs == nil {
		return fmt.Errorf("replication source is not configured")
	}
	return state.replicationFlushLogs()
}

func (c *defaultReplicationControl) ResetMaster() error {
	state := c.controlState()
	if state == nil || state.replicationResetMaster == nil {
		return fmt.Errorf("replication source is not configured")
	}
	return state.replicationResetMaster()
}

func (c *defaultReplicationControl) ResetBinaryLogsAndGTIDs(index uint32) error {
	state := c.controlState()
	if state == nil || state.replicationResetBinaryLogsAndGTIDs == nil {
		return fmt.Errorf("replication source is not configured")
	}
	return state.replicationResetBinaryLogsAndGTIDs(index)
}

func (c *defaultReplicationControl) PurgeBinaryLogsTo(target string) error {
	state := c.controlState()
	if state == nil || state.replicationPurgeBinaryLogsTo == nil {
		return fmt.Errorf("replication source is not configured")
	}
	return state.replicationPurgeBinaryLogsTo(target)
}

func (c *defaultReplicationControl) PurgeBinaryLogsBefore(cutoff time.Time) error {
	state := c.controlState()
	if state == nil || state.replicationPurgeBinaryLogsBefore == nil {
		return fmt.Errorf("replication source is not configured")
	}
	return state.replicationPurgeBinaryLogsBefore(cutoff)
}

func (c *defaultReplicationControl) Processlist() []server.MySQLServerSession {
	if c == nil || c.executor == nil || c.executor.processlistProvider == nil {
		return nil
	}
	return c.executor.processlistProvider()
}

func (c *defaultReplicationControl) SessionKill(id uint32, session server.MySQLServerSession) error {
	if c == nil || c.executor == nil || c.executor.sessionKill == nil {
		return fmt.Errorf("session kill control is not configured")
	}
	return c.executor.sessionKill(id, session)
}

func (c *defaultReplicationControl) SessionQueryKill(id uint32, session server.MySQLServerSession) error {
	if c == nil || c.executor == nil || c.executor.sessionQueryKill == nil {
		return fmt.Errorf("session query kill control is not configured")
	}
	return c.executor.sessionQueryKill(id, session)
}

func (c *defaultReplicationControl) RunCommitMarkerHook(transactionID string) (bool, error) {
	state := c.controlState()
	if state == nil || state.replicationCommitMarkerHook == nil {
		return false, nil
	}
	return true, state.replicationCommitMarkerHook(transactionID)
}

func (c *defaultReplicationControl) RunTransactionJournalSyncHook(journalID string) (bool, error) {
	state := c.controlState()
	if state == nil || state.transactionJournalSyncHook == nil {
		return false, nil
	}
	return true, state.transactionJournalSyncHook(journalID)
}

func (c *defaultReplicationControl) SetCommitHook(hook func([]replication.Statement) error) {
	if state := c.controlState(); state != nil {
		state.replicationCommitHook = hook
	}
}

func (c *defaultReplicationControl) SetCommitTransactionHook(hook func([]replication.RowChange, []replication.Statement) error) {
	if state := c.controlState(); state != nil {
		state.replicationCommitTransactionHook = hook
	}
}

func (c *defaultReplicationControl) SetCommitTransactionHookWithID(hook func(string, []replication.RowChange, []replication.Statement) error) {
	if state := c.controlState(); state != nil {
		state.replicationCommitTransactionHookWithID = hook
	}
}

func (c *defaultReplicationControl) SetXAPrepareHook(hook func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error) {
	if state := c.controlState(); state != nil {
		state.replicationXAPrepareHook = hook
	}
}

func (c *defaultReplicationControl) SetXAOnePhaseCommitHook(hook func(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error) {
	if state := c.controlState(); state != nil {
		state.replicationXAOnePhaseCommitHook = hook
	}
}

func (c *defaultReplicationControl) SetXACommitHook(hook func(string, replication.XAIdentity) error) {
	if state := c.controlState(); state != nil {
		state.replicationXACommitHook = hook
	}
}

func (c *defaultReplicationControl) SetXARollbackHook(hook func(string, replication.XAIdentity) error) {
	if state := c.controlState(); state != nil {
		state.replicationXARollbackHook = hook
	}
}

func (c *defaultReplicationControl) SetStatusProvider(provider func() replication.StatusSnapshot) {
	state := c.controlState()
	if state == nil {
		return
	}
	state.replicationStatus = provider
	// Tests and embedders frequently replace the default provider after engine
	// initialization. Do not let a previously wired channel snapshot provider
	// mask that replacement; production wiring installs the channel provider
	// explicitly afterwards.
	state.replicationChannelStatuses = nil
}

func (c *defaultReplicationControl) SetChannelStatusProvider(provider func() []replication.StatusSnapshot) {
	if state := c.controlState(); state != nil {
		state.replicationChannelStatuses = provider
	}
}

func (c *defaultReplicationControl) SetChannelProviders(status func(string) (replication.StatusSnapshot, error), source func(string) *replication.Source, replica func(string) *replication.Replica) {
	state := c.controlState()
	if state == nil {
		return
	}
	state.replicationStatusForChannel = status
	state.replicationSourceForChannel = source
	state.replicationReplicaForChannel = replica
}

func (c *defaultReplicationControl) SetSourceProvider(provider func() *replication.Source) {
	if state := c.controlState(); state != nil {
		state.replicationSource = provider
	}
}

func (c *defaultReplicationControl) SetReplicaProvider(provider func() *replication.Replica) {
	if state := c.controlState(); state != nil {
		state.replicationReplica = provider
	}
}

func (c *defaultReplicationControl) SetReplicaRegistrationProvider(provider func() []replication.ReplicaRegistration) {
	if state := c.controlState(); state != nil {
		state.replicaRegistrations = provider
	}
}

func (c *defaultReplicationControl) SetControl(start func() error, stop func() error) {
	state := c.controlState()
	if state == nil {
		return
	}
	state.replicationStart = start
	state.replicationStop = stop
}

func (c *defaultReplicationControl) SetChannelControl(start func(string) error, stop func(string) error) {
	state := c.controlState()
	if state == nil {
		return
	}
	state.replicationStartForChannel = start
	state.replicationStopForChannel = stop
}

func (c *defaultReplicationControl) SetSourceControl(change func(string) error) {
	if state := c.controlState(); state != nil {
		state.replicationChangeSource = change
	}
}

func (c *defaultReplicationControl) SetChannelSourceControl(change func(string, string) error) {
	if state := c.controlState(); state != nil {
		state.replicationChangeSourceForChannel = change
	}
}

func (c *defaultReplicationControl) SetFilterControl(change func(replication.ReplicationFilterConfig) error) {
	if state := c.controlState(); state != nil {
		state.replicationChangeFilter = change
	}
}

func (c *defaultReplicationControl) SetChannelFilterControl(change func(string, replication.ReplicationFilterConfig) error) {
	if state := c.controlState(); state != nil {
		state.replicationChangeFilterForChannel = change
	}
}

func (c *defaultReplicationControl) SetResetControl(reset func() error) {
	if state := c.controlState(); state != nil {
		state.replicationReset = reset
	}
}

func (c *defaultReplicationControl) SetChannelResetControl(reset func(string) error) {
	if state := c.controlState(); state != nil {
		state.replicationResetForChannel = reset
	}
}

func (c *defaultReplicationControl) SetResetAllControl(resetAll func() error) {
	if state := c.controlState(); state != nil {
		state.replicationResetAll = resetAll
	}
}

func (c *defaultReplicationControl) SetChannelResetAllControl(resetAll func(string) error) {
	if state := c.controlState(); state != nil {
		state.replicationResetAllForChannel = resetAll
	}
}

func (c *defaultReplicationControl) SetSourceAdminControl(flush func() error, resetMaster func() error) {
	state := c.controlState()
	if state == nil {
		return
	}
	state.replicationFlushLogs = flush
	state.replicationResetMaster = resetMaster
}

func (c *defaultReplicationControl) SetResetBinaryLogsAndGTIDsControl(reset func(uint32) error) {
	if state := c.controlState(); state != nil {
		state.replicationResetBinaryLogsAndGTIDs = reset
	}
}

func (c *defaultReplicationControl) SetSourcePurgeControl(purgeTo func(string) error) {
	if state := c.controlState(); state != nil {
		state.replicationPurgeBinaryLogsTo = purgeTo
	}
}

func (c *defaultReplicationControl) SetSourcePurgeBeforeControl(purgeBefore func(time.Time) error) {
	if state := c.controlState(); state != nil {
		state.replicationPurgeBinaryLogsBefore = purgeBefore
	}
}

func (c *defaultReplicationControl) SetSessionKillControl(kill func(uint32, server.MySQLServerSession) error) {
	if c == nil || c.executor == nil {
		return
	}
	c.executor.sessionKill = kill
}

func (c *defaultReplicationControl) SetSessionQueryKillControl(kill func(uint32, server.MySQLServerSession) error) {
	if c == nil || c.executor == nil {
		return
	}
	c.executor.sessionQueryKill = kill
}

func (c *defaultReplicationControl) SetProcesslistProvider(provider func() []server.MySQLServerSession) {
	if c == nil || c.executor == nil {
		return
	}
	c.executor.processlistProvider = provider
}
