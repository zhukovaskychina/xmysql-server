package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/conf"
)

func TestObservabilityServiceInitializedByConstructor(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	require.NotNil(t, executor.observability)
	require.NotNil(t, executor.observability.executor)
	require.Same(t, executor, executor.observability.executor)
}

func TestObservabilityFacadesDelegate(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	service := executor.observabilityService()
	require.NotNil(t, service)
	session := newTestMySQLSession()

	require.Equal(t,
		service.performanceSchemaConsumerEnabled("global_instrumentation"),
		executor.performanceSchemaConsumerEnabled("global_instrumentation"))

	require.Equal(t,
		service.performanceSchemaMemoryInstrumentEnabled(),
		executor.performanceSchemaMemoryInstrumentEnabled())

	require.Equal(t,
		service.performanceSchemaStatementSettingForSession(session),
		executor.performanceSchemaStatementSettingForSession(session))

	serviceEnabled, serviceTimed := service.performanceSchemaInstrumentSetting("statement/sql/select")
	facadeEnabled, facadeTimed := executor.performanceSchemaInstrumentSetting("statement/sql/select")
	require.Equal(t, serviceEnabled, facadeEnabled)
	require.Equal(t, serviceTimed, facadeTimed)
}

func TestBeginActiveStatementFacadeTracksAndCleans(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	session := newTestMySQLSession()
	session.ctx.SetConnectionID(321)

	cleanup := executor.beginActiveStatement(session, "select 321", "app")
	require.NotEmpty(t, executor.activeStatementEvents())

	executor.activeStatementMu.RLock()
	_, tracked := executor.activeStatements[session]
	executor.activeStatementMu.RUnlock()
	require.True(t, tracked)

	cleanup()

	executor.activeStatementMu.RLock()
	_, tracked = executor.activeStatements[session]
	executor.activeStatementMu.RUnlock()
	require.False(t, tracked)
}

func TestRecordQueryErrorCodeFacadeNilSafe(t *testing.T) {
	executor := &XMySQLExecutor{}
	require.NotPanics(t, func() {
		executor.recordQueryErrorCode("app", "XX000")
	})

	var nilExecutor *XMySQLExecutor
	require.NotPanics(t, func() {
		nilExecutor.recordQueryErrorCode("app", "XX000")
	})
}
