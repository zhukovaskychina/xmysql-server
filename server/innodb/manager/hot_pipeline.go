package manager

import (
	"bytes"
	"context"
	"errors"
	"time"
)

// Both streams allocate from one sequence, but advance independent fences.
type commitDependency struct {
	physical bool
	tx       int64
	lsn      uint64
}

func (r *RedoLogManager) dependencyDurable(d commitDependency) bool {
	if d.lsn == 0 {
		return true
	}
	if d.physical {
		w := r.pages
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.failure == nil && d.lsn <= w.durable
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return d.lsn <= r.pipeline.durable
}

type hotStageKey struct{}
type hotStage struct {
	parent     *pointHandoff
	stats      *jointCommit
	index      *EnhancedBTreeIndex
	base, next *BTreePage
	image      []byte
}

// ReplaceClustered overlaps CPU work with the undo writer only after a
// contended handoff. No I/O is acknowledged speculatively.
func (tm *TransactionManager) ReplaceClustered(ctx context.Context, tx *Transaction, table string, a *EnhancedBTreeAdapter, key any, after []byte, stamp func([]byte, int64, uint64) []byte) error {
	tm.mu.RLock()
	if tx == nil || tm.activeTransactions[tx.ID] != tx || tm.finishing[tx.ID] || tx.rollbackOnly {
		tm.mu.RUnlock()
		return ErrInvalidTrxState
	}
	dep := tx.prior
	parent := tx.parent
	tm.mu.RUnlock()
	if dep.lsn != 0 {
		r := tm.redoManager
		if !r.dependencyDurable(dep) {
			return errors.New("hot update before predecessor durability")
		}
		tm.joint.pipelined.Add(1)
		ctx = context.WithValue(ctx, hotStageKey{}, &hotStage{stats: &tm.joint})
	}
	if parent != nil {
		ctx = context.WithValue(ctx, hotStageKey{}, &hotStage{stats: &tm.joint, parent: parent})
	}
	if writer, ok := ctx.Value(pointWriterKey{}).(pointWriter); ok && writer.tm == tm && writer.tx == tx {
		if staged, err := tm.stagePoint(ctx, tx, table, a, key, after, stamp, parent); staged || err != nil {
			return err
		}
	}
	// A fallback must never overwrite the base while its predecessor is
	// still private. Rejoin normal physical updates only after publication.
	if parent != nil && parent.write != nil {
		if err := parent.wait(); err != nil {
			return err
		}
	}
	err := tm.undoManager.ReplaceClustered(ctx, tx.ID, table, a, key, after, stamp)
	if intent, ok := ctx.Value(pointCommitKey{}).(pointIntent); ok && err == nil {
		tm.mu.Lock()
		tx.point = intent.target
		tm.mu.Unlock()
	}
	return err
}

// Build only a private copy. No latch or page reservation crosses the undo
// wait. On a split, eviction or concurrent edit, use normal replacement.
func (s *hotStage) prepare(ctx context.Context, a *EnhancedBTreeAdapter, v ClusteredUndo) {
	raw, err := a.enhancedManager.GetIndex(a.defaultIndexID)
	idx, ok := raw.(*EnhancedBTreeIndex)
	if err != nil || !ok {
		return
	}
	idx.AddRef()
	defer idx.Release()
	if !idx.treeMu.TryRLock() {
		return
	}
	defer idx.treeMu.RUnlock()
	base, _, i, err := idx.lowerBound(ctx, v.Key)
	if err != nil || base.PageNo == idx.GetRootPageNo() || checkReplace(base, i, v.Key, v.Before) != nil {
		return
	}
	p := cloneTreeNode(base)
	p.Records[i].Value = bytes.Clone(v.After)
	b, err := idx.pageImage(p, idx.freeHead, idx.metadata.PageCount)
	if err == nil {
		s.index, s.base, s.next, s.image = idx, base, p, b
	}
}

// HotPipelineStats reports monotonically increasing counts and the current
// time budget for an ordinary, otherwise isolated fence on each stream.
type HotPipelineStats struct {
	PointDepthLimit, PointDepthPeak                                                   uint64
	OverlapHandoffs, OverlapPrepared                                                  uint64
	CoalescedFrames, CoalescedBatches, CoalescedTransactions                          uint64
	SharedUndoGroups, SharedPageGroups, SharedPageUpdates                             uint64
	PointWindow                                                                       time.Duration
	PointBatchLimit, PointDeadlineTrims, PointBackoffs                                uint64
	SharedPointFences, SharedPointTransactions, MaxPointChain, PointWindowExpirations uint64
	PointCollect                                                                      StageLatency
	PairedFlushes                                                                     uint64
	EarlyHandoffs                                                                     uint64
	LockWait, LockHold, Commit, Journal, Queue, Redo, Publication, Undo, Page         StageLatency
	Updates, PreparedLeafHits, HotCommitGroups                                        uint64
	UndoSharedWaits, RedoSharedWaits                                                  uint64
	UndoWindow, RedoWindow                                                            time.Duration
}

func (tm *TransactionManager) HotPipelineStats() HotPipelineStats {
	u, r := &tm.undoManager.group.reserve, &tm.redoManager.pipeline.control
	g := &tm.joint
	var paired uint64
	if u.shared != nil {
		paired = u.shared.paired.Load()
	}
	return HotPipelineStats{
		PointDepthLimit: max(1, g.depthLimit.Load()), PointDepthPeak: g.depthPeak.Load(),
		OverlapHandoffs: g.overlapHandoffs.Load(), OverlapPrepared: g.overlapPrepared.Load(),
		CoalescedFrames: g.coalescedFrames.Load(), CoalescedBatches: g.coalescedBatches.Load(),
		CoalescedTransactions: g.coalescedTransactions.Load(),
		SharedUndoGroups:      g.sharedUndoGroups.Load(), SharedPageGroups: g.sharedPageGroups.Load(),
		SharedPageUpdates: g.sharedPageUpdates.Load(),
		PointWindow:       time.Duration(g.pointWindow.Load()), PointBatchLimit: g.pointLimit.Load(),
		PointDeadlineTrims: g.pointTrims.Load(), PointBackoffs: g.pointBackoffs.Load(),
		SharedPointFences: g.chains.Load(), SharedPointTransactions: g.members.Load(),
		MaxPointChain: g.longest.Load(), PointWindowExpirations: g.expirations.Load(),
		PointCollect: g.collect.snapshot(), PairedFlushes: paired, EarlyHandoffs: g.early.Load(),
		LockWait: tm.ranges.wait.snapshot(), LockHold: tm.ranges.hold.snapshot(),
		Commit: g.commit.snapshot(), Journal: g.journal.snapshot(),
		Queue: g.queue.snapshot(), Redo: g.redo.snapshot(), Publication: g.publication.snapshot(),
		Undo: tm.undoManager.group.undoTime.snapshot(), Page: tm.undoManager.group.pageTime.snapshot(),
		Updates: g.pipelined.Load(), PreparedLeafHits: g.reused.Load(), HotCommitGroups: g.hotGroups.Load(),
		UndoSharedWaits: u.coalesced.Load(), RedoSharedWaits: r.coalesced.Load(),
		UndoWindow: u.window(false), RedoWindow: r.window(false),
	}
}
