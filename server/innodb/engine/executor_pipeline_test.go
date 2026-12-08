package engine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	observabilitymetrics "github.com/zhukovaskychina/xmysql-server/server/observability/metrics"
)

func executorErrorCount(recorder *observabilitymetrics.RuntimeRecorder) int64 {
	var total int64
	for _, row := range recorder.ErrorSummary() {
		total += row.ErrorCount
	}
	return total
}

// TestPipelineRecordsErrorMetricsOnEarlyReturn proves the statement lifecycle
// still records a failed statement even when the query returns early.
func TestPipelineRecordsErrorMetricsOnEarlyReturn(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	before := executorErrorCount(executor.QueryExecutor.metricsRecorder)

	got := <-executor.ExecuteQuery(nil, "select * from app.missing", "app")
	require.Error(t, got.Err)

	after := executorErrorCount(executor.QueryExecutor.metricsRecorder)
	require.Greater(t, after, before, "early return must still record an error")
}

// TestPipelineClosesChannelAfterMetrics proves the public entry point closes the
// result channel only after the statement metrics are visible.
func TestPipelineClosesChannelAfterMetrics(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	results := executor.ExecuteQuery(nil, "select * from app.missing", "app")

	_, ok := <-results
	require.True(t, ok)
	_, open := <-results
	require.False(t, open, "channel must be closed")

	// Once the channel is closed, the metrics must already be visible.
	require.Positive(t, executorErrorCount(executor.QueryExecutor.metricsRecorder))
}

// pipelineCleanupRecorderHandler is a terminal handler that registers a
// statement-scoped cleanup through the execution context.
type pipelineCleanupRecorderHandler struct {
	onExecute func(ctx *ExecutionContext)
}

func (h *pipelineCleanupRecorderHandler) Name() string { return "test-pipeline-cleanup-recorder" }

func (h *pipelineCleanupRecorderHandler) Phase() HandlerPhase { return PhaseFallback }

func (h *pipelineCleanupRecorderHandler) CanHandle(ctx *ExecutionContext, query string) bool {
	return true
}

func (h *pipelineCleanupRecorderHandler) Execute(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error) {
	if h.onExecute != nil {
		h.onExecute(ctx)
	}
	return true, nil
}

// TestPipelineDrainsCleanupsBeforeClosingResults proves Run executes the
// context cleanups registered by the handler chain before it closes the result
// channel. The channel close is the observable boundary, so observing it means
// the cleanup defer has already run.
func TestPipelineDrainsCleanupsBeforeClosingResults(t *testing.T) {
	executor := &XMySQLExecutor{}
	cleanupRan := false
	handler := &pipelineCleanupRecorderHandler{
		onExecute: func(ctx *ExecutionContext) {
			ctx.AddCleanup(func() { cleanupRan = true })
		},
	}
	pipeline := NewExecutionPipeline(NewHandlerRegistry(handler), executor)

	results := make(chan *Result)
	ctx := &ExecutionContext{Context: context.Background(), Results: results}
	go pipeline.Run(ctx, nil, "select 1", "", results)
	for range results {
	}

	require.True(t, cleanupRan, "Run must drain cleanups before closing results")
}

// TestExecuteQueryFallsBackToPipelineForLiteralExecutor proves a literal
// XMySQLExecutor (nil pipeline) still forwards through a freshly built
// ExecutionPipeline instead of panicking.
func TestExecuteQueryFallsBackToPipelineForLiteralExecutor(t *testing.T) {
	executor := &XMySQLExecutor{}
	results := make(chan *Result, 64)
	ctx := &ExecutionContext{Context: context.Background(), Results: results}

	require.NotPanics(t, func() {
		executor.executeQuery(ctx, nil, "select 1", "", results)
	})

	for range results {
	}
}
