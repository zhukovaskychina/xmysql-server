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

// pipelineErrorQuery reaches a handler that returns an error and sets
// ctx.MetricError (the general-window handler). A plain missing-table SELECT is
// handled by the structured select handler, which emits its own error result and
// reports handled=true with a nil error, so it intentionally does not mark the
// statement metric as failed.
const pipelineErrorQuery = "select id, row_number() over (order by id) as rn from app.compat_missing_window"

// TestPipelineRecordsErrorMetricsOnEarlyReturn drives ExecutionPipeline.Run
// directly and proves the statement lifecycle still records a failed statement
// even when dispatch returns an error.
func TestPipelineRecordsErrorMetricsOnEarlyReturn(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	queryExecutor := executor.QueryExecutor
	before := executorErrorCount(queryExecutor.metricsRecorder)

	results := make(chan *Result, 8)
	ctx := &ExecutionContext{Context: context.Background(), Results: results, Session: newTestMySQLSession()}
	queryExecutor.executeQuery(ctx, ctx.Session, pipelineErrorQuery, "app", results)

	emitted := make([]*Result, 0, 1)
	for result := range results {
		emitted = append(emitted, result)
	}
	require.Len(t, emitted, 1)
	require.Error(t, emitted[0].Err)

	after := executorErrorCount(queryExecutor.metricsRecorder)
	require.Greater(t, after, before, "early return must still record an error")
}

// TestPipelineClosesChannelAfterMetrics drives ExecutionPipeline.Run directly
// and observes the channel close. Run registers close(results) first and the
// metrics defer later, so by the time the close is observable the failed
// statement must already be recorded.
func TestPipelineClosesChannelAfterMetrics(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	queryExecutor := executor.QueryExecutor
	before := executorErrorCount(queryExecutor.metricsRecorder)

	results := make(chan *Result, 8)
	ctx := &ExecutionContext{Context: context.Background(), Results: results, Session: newTestMySQLSession()}
	go queryExecutor.executeQuery(ctx, ctx.Session, pipelineErrorQuery, "app", results)

	for {
		if _, open := <-results; !open {
			break
		}
	}

	// The channel is now observed closed; metrics must already be visible.
	after := executorErrorCount(queryExecutor.metricsRecorder)
	require.Greater(t, after, before, "metrics must be recorded before the channel closes")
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
// ExecutionPipeline: it routes the statement to a handler and emits its result
// instead of panicking.
func TestExecuteQueryFallsBackToPipelineForLiteralExecutor(t *testing.T) {
	executor := &XMySQLExecutor{}
	results := make(chan *Result, 64)
	ctx := &ExecutionContext{Context: context.Background(), Results: results}

	require.NotPanics(t, func() {
		executor.executeQuery(ctx, nil, "select 1", "", results)
	})

	emitted := make([]*Result, 0, 1)
	for result := range results {
		emitted = append(emitted, result)
	}
	require.NotEmpty(t, emitted, "the fallback pipeline must dispatch the statement")
}
