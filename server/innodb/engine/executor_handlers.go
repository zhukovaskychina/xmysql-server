package engine

// HandlerPhase is a documentation/debugging tag for a StatementHandler.
// It deliberately does not influence dispatch: the handler registry executes
// handlers strictly in registration order.
type HandlerPhase int

const (
	PhasePreRewrite HandlerPhase = iota
	PhaseSession
	PhaseTransaction
	PhaseCompatibility
	PhaseStructuredExecution
	PhaseFallback
)

// StatementHandler is one link in the statement handler chain.
type StatementHandler interface {
	Name() string
	Phase() HandlerPhase // 仅用于文档/调试，不参与排序
	CanHandle(ctx *ExecutionContext, query string) bool
	Execute(ctx *ExecutionContext, query, databaseName string, results chan *Result) (handled bool, err error)
}

// HandlerRegistry holds statement handlers in dispatch order. Registration
// order is the only ordering contract; there is intentionally no Priority and
// Phase() does not affect dispatch.
type HandlerRegistry struct {
	handlers []StatementHandler
}

// NewHandlerRegistry returns a registry that dispatches in the given order.
// Duplicate handler names panic because they are a development-time error.
func NewHandlerRegistry(handlers ...StatementHandler) *HandlerRegistry {
	seen := make(map[string]struct{}, len(handlers))
	for _, handler := range handlers {
		name := handler.Name()
		if _, duplicate := seen[name]; duplicate {
			panic("engine: duplicate statement handler name: " + name)
		}
		seen[name] = struct{}{}
	}
	return &HandlerRegistry{handlers: append([]StatementHandler(nil), handlers...)}
}

// Handlers returns a copy of the registered handlers in dispatch order.
func (r *HandlerRegistry) Handlers() []StatementHandler {
	if r == nil {
		return nil
	}
	return append([]StatementHandler(nil), r.handlers...)
}

// Dispatch walks the handlers in registration order. Handlers whose CanHandle
// is false are skipped, and the first handler whose Execute reports
// handled=true terminates the chain. If a handler rewrites ctx.RawQuery and
// reports handled=false, the rewritten query is passed to the next handler.
// Dispatch never sends on results itself and does not recover panics; the
// existing execution path owns panic handling.
func (r *HandlerRegistry) Dispatch(ctx *ExecutionContext, query, databaseName string, results chan *Result) (handled bool, err error) {
	if r == nil {
		return false, nil
	}
	current := query
	for _, handler := range r.handlers {
		if !handler.CanHandle(ctx, current) {
			continue
		}
		previousQuery := ""
		if ctx != nil {
			previousQuery = ctx.RawQuery
		}
		handled, err = handler.Execute(ctx, current, databaseName, results)
		if ctx != nil && ctx.RawQuery != previousQuery {
			current = ctx.RawQuery
		}
		if handled || err != nil {
			return handled, err
		}
	}
	return false, nil
}

// defaultStatementHandlers returns the production handler chain in dispatch
// order. It is intentionally empty until the executeQuery migration fills it;
// this scaffold must not change any execution path yet.
func defaultStatementHandlers() []StatementHandler {
	return nil
}
