package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type stubHandler struct {
	name    string
	phase   HandlerPhase
	match   bool
	handled bool
	calls   int
}

func (s *stubHandler) Name() string                             { return s.name }
func (s *stubHandler) Phase() HandlerPhase                      { return s.phase }
func (s *stubHandler) CanHandle(*ExecutionContext, string) bool { return s.match }
func (s *stubHandler) Execute(*ExecutionContext, string, string, chan *Result) (bool, error) {
	s.calls++
	return s.handled, nil
}

func TestHandlerRegistryPreservesRegistrationOrder(t *testing.T) {
	a := &stubHandler{name: "a", phase: PhaseCompatibility}
	b := &stubHandler{name: "b", phase: PhaseSession}
	c := &stubHandler{name: "c", phase: PhasePreRewrite}
	r := NewHandlerRegistry(a, b, c)
	require.Equal(t, []string{"a", "b", "c"}, []string{r.Handlers()[0].Name(), r.Handlers()[1].Name(), r.Handlers()[2].Name()})
}

func TestHandlerRegistryAppliesRewriteAndContinues(t *testing.T) {
	rewrite := &rewriteStub{name: "rewrite"}
	terminal := &captureStub{name: "terminal"}
	r := NewHandlerRegistry(rewrite, terminal)
	ctx := &ExecutionContext{}
	handled, err := r.Dispatch(ctx, "old", "", nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "new", terminal.gotQuery)
}

type rewriteStub struct{ name string }

func (s *rewriteStub) Name() string                             { return s.name }
func (s *rewriteStub) Phase() HandlerPhase                      { return PhasePreRewrite }
func (s *rewriteStub) CanHandle(*ExecutionContext, string) bool { return true }
func (s *rewriteStub) Execute(ctx *ExecutionContext, _ string, _ string, _ chan *Result) (bool, error) {
	ctx.RawQuery = "new"
	return false, nil
}

type captureStub struct{ name, gotQuery string }

func (s *captureStub) Name() string                             { return s.name }
func (s *captureStub) Phase() HandlerPhase                      { return PhaseCompatibility }
func (s *captureStub) CanHandle(*ExecutionContext, string) bool { return true }
func (s *captureStub) Execute(_ *ExecutionContext, query string, _ string, _ chan *Result) (bool, error) {
	s.gotQuery = query
	return true, nil
}

func TestHandlerRegistryStopsAtFirstHandled(t *testing.T) {
	first := &stubHandler{name: "first", match: true, handled: true}
	second := &stubHandler{name: "second", match: true, handled: true}
	r := NewHandlerRegistry(first, second)
	handled, err := r.Dispatch(nil, "x", "", nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, 1, first.calls)
	require.Equal(t, 0, second.calls)
}

func TestHandlerRegistryRejectsDuplicateNames(t *testing.T) {
	require.Panics(t, func() {
		NewHandlerRegistry(
			&stubHandler{name: "dup"},
			&stubHandler{name: "dup"},
		)
	})
}
