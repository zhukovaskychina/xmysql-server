package engine

import (
	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

// TableCommand is the organization boundary for the table-level DDL actions
// that executeDDL historically dispatched inline. Concrete commands only adapt
// the existing execution methods; they do not move validation, privilege
// checks, locks, or result emission.
type TableCommand interface {
	Name() string
	Validate(ctx *ExecutionContext, query, databaseName string) error
	Execute(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error)
}

// alterTableCommand adapts ALTER TABLE execution.
type alterTableCommand struct {
	executor *XMySQLExecutor
	stmt     *sqlparser.DDL
}

func (c *alterTableCommand) Name() string { return "alter" }

// Validate is intentionally a no-op: ALTER validation (privileges, foreign
// keys, unsupported actions) stays inside executeAlterTableStatement so the
// historical error ordering and text are preserved.
func (c *alterTableCommand) Validate(ctx *ExecutionContext, query, databaseName string) error {
	return nil
}

func (c *alterTableCommand) Execute(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
	logger.Debugf("ALTER TABLE使用数据库: %s", databaseName)
	c.executor.executeAlterTableStatement(ctx, databaseName, c.stmt, query)
	return true, nil
}

// dropTableCommand adapts DROP TABLE execution.
type dropTableCommand struct {
	executor *XMySQLExecutor
	stmt     *sqlparser.DDL
}

func (c *dropTableCommand) Name() string { return "drop" }

// Validate is intentionally a no-op; DROP validation stays in
// executeDropTableStatement.
func (c *dropTableCommand) Validate(ctx *ExecutionContext, query, databaseName string) error {
	return nil
}

func (c *dropTableCommand) Execute(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
	logger.Debugf("🗑️ DROP TABLE使用数据库: %s", databaseName)
	c.executor.executeDropTableStatement(ctx, databaseName, c.stmt, ctx.Session)
	return true, nil
}

// truncateTableCommand adapts TRUNCATE TABLE execution.
type truncateTableCommand struct {
	executor *XMySQLExecutor
	stmt     *sqlparser.DDL
}

func (c *truncateTableCommand) Name() string { return "truncate" }

// Validate is intentionally a no-op; TRUNCATE validation stays in
// executeTruncateTableStatement.
func (c *truncateTableCommand) Validate(ctx *ExecutionContext, query, databaseName string) error {
	return nil
}

func (c *truncateTableCommand) Execute(ctx *ExecutionContext, query, databaseName string, _ chan *Result) (bool, error) {
	logger.Debugf("TRUNCATE TABLE使用数据库: %s", databaseName)
	c.executor.executeTruncateTableStatement(ctx, databaseName, c.stmt)
	return true, nil
}

// tableCommandFor selects the command wrapping a DDL action. CREATE and the
// unsupported default branch deliberately stay in executeDDL's switch, and
// RENAME continues to be handled inside executeRawAlterCompatibility.
func (e *XMySQLExecutor) tableCommandFor(stmt *sqlparser.DDL) TableCommand {
	if stmt == nil {
		return nil
	}
	switch stmt.Action {
	case "alter":
		return &alterTableCommand{executor: e, stmt: stmt}
	case "drop":
		return &dropTableCommand{executor: e, stmt: stmt}
	case "truncate":
		return &truncateTableCommand{executor: e, stmt: stmt}
	default:
		return nil
	}
}
