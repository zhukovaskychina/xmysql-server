package engine

import (
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"strings"
)

func (e *XMySQLExecutor) xaStorageID(s server.MySQLServerSession) int64 {
	if s == nil || e.txManager == nil {
		return 0
	}
	t, _ := s.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext)
	if t == nil || t.RealTransaction == nil {
		return 0
	}
	if !e.txManager.GetUndoLogManager().HasClusteredUndo(t.RealTransaction.ID) && len(e.txManager.XARanges(t.RealTransaction.ID)) == 0 {
		return 0
	}
	return t.RealTransaction.ID
}

// Read durable coordinator ownership before classifying ordinary losers.
func (e *XMySQLExecutor) recoverXAStorage() error {
	if err := e.loadPreparedXATransactions(); err != nil {
		return err
	}
	if err := e.loadSuspendedXATransactions(); err != nil {
		return err
	}
	seen := map[int64]bool{}
	restore := func(id int64, ranges []manager.XAKeyRange, lockOnly bool, changes []transactionDMLChange) error {
		if lockOnly {
			if id <= 0 || len(ranges) == 0 {
				return fmt.Errorf("invalid lock-only XA transaction %d", id)
			}
			for _, ch := range changes {
				if ch.physical {
					return fmt.Errorf("lock-only XA transaction %d contains physical changes", id)
				}
			}
		}
		if id == 0 {
			return nil
		}
		if seen[id] {
			return fmt.Errorf("multiple XA owners for transaction %d", id)
		}
		seen[id] = true
		return e.txManager.RecoverXAWithRanges(id, ranges, lockOnly)
	}
	for _, p := range e.xaPrepared {
		if p.storageID == 0 {
			continue
		}
		committed, err := e.storageTransactionCommitted(p.storageID)
		if err != nil {
			return err
		}
		if committed && p.rollbackOnly {
			return fmt.Errorf("conflicting XA recovery decision for %d", p.storageID)
		}
		if committed || p.rollbackOnly {
			continue
		}
		if err = restore(p.storageID, p.ranges, p.lockOnly, p.changes); err != nil {
			return err
		}
	}
	for _, s := range e.xaSuspended {
		if err := restore(s.storageID, s.ranges, s.lockOnly, s.state.Changes); err != nil {
			return err
		}
	}
	return nil
}

// At this point redo and loser undo have completed. Finish publication and
// release manifests for decisions interrupted before coordinator cleanup.
func (e *XMySQLExecutor) finishRecoveredXA() error {
	for key, p := range e.xaPrepared {
		if p.storageID == 0 || p.session != nil {
			continue
		}
		if !p.rollbackOnly {
			committed, err := e.storageTransactionCommitted(p.storageID)
			if err != nil {
				return err
			}
			if !committed {
				continue
			}
		}
		if err := e.finishPreparedXATransaction(p, p.rollbackOnly); err != nil {
			return err
		}
		delete(e.xaPrepared, key)
	}
	return nil
}

func (e *XMySQLExecutor) resolveXAStorage(id int64, rollback bool) error {
	if id == 0 {
		return nil
	}
	t := e.txManager.GetTransaction(id)
	if t == nil {
		committed, err := e.storageTransactionCommitted(id)
		if err != nil {
			return err
		}
		if committed == rollback {
			return fmt.Errorf("contradictory XA outcome for transaction %d", id)
		}
		return nil
	}
	if rollback {
		return e.txManager.Rollback(t)
	}
	return e.txManager.Commit(t)
}
func (e *XMySQLExecutor) resumeXAStorage(x *xaSuspendedTransaction, participants []server.MySQLServerSession, s server.MySQLServerSession) error {
	if x.storageID == 0 {
		return nil
	}
	t := e.txManager.GetTransaction(x.storageID)
	if t == nil {
		return fmt.Errorf("missing suspended XA transaction %d", x.storageID)
	}
	shared := &StorageTransactionContext{RealTransaction: t, TransactionID: uint64(t.ID), Status: "ACTIVE", StartTime: t.StartTime, Session: s, DataDir: e.getDataDir(), ModifiedPages: make(map[string]uint32), clusteredTables: make(map[string]bool)}
	for _, prev := range participants {
		if prev == nil {
			continue
		}
		if old, ok := prev.GetParamByName(clientStorageTransactionContextKey).(*StorageTransactionContext); ok && old != nil && old.RealTransaction == t {
			shared = old
			break
		}
	}
	for _, ch := range x.state.Changes {
		if ch.physical {
			shared.clusteredTables[strings.ToLower(ch.tableName)] = true
		}
	}
	for _, p := range participants {
		if p != nil {
			p.SetParamByName(clientStorageTransactionContextKey, shared)
		}
	}
	e.txManager.ProtectXA(t.ID, false)
	return nil
}
