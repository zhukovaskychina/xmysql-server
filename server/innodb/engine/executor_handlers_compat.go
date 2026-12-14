package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/basic"
	innodbcommon "github.com/zhukovaskychina/xmysql-server/server/innodb/common"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// executeDirectSystemVariableSelect handles the no-FROM form used by native
// replication clients (for example SELECT @@GLOBAL.SERVER_ID). The general
// parser treats scoped @@ names as a column-like token and rejects some
// combinations before expression evaluation; these values are server state,
// so resolving the narrow token form directly is both more precise and closer
// to MySQL's protocol-visible behavior.
func (e *XMySQLExecutor) executeDirectSystemVariableSelect(query string, session server.MySQLServerSession) (*SelectResult, bool, error) {
	parsed, err := sqlparser.ParseForExecution(query)
	tokens := make([]struct{ raw, scope, name string }, 0)
	if err == nil {
		if selectStmt, ok := parsed.AST.(*sqlparser.Select); ok && len(selectStmt.From) == 0 {
			for _, expression := range selectStmt.SelectExprs {
				aliased, ok := expression.(*sqlparser.AliasedExpr)
				if !ok {
					tokens = nil
					break
				}
				column, ok := aliased.Expr.(*sqlparser.ColName)
				if !ok {
					tokens = nil
					break
				}
				raw := strings.TrimSpace(sqlparser.String(column))
				token, ok := directSystemVariableToken(raw)
				if !ok {
					tokens = nil
					break
				}
				tokens = append(tokens, token)
			}
		}
	}
	if len(tokens) == 0 {
		tokens = directSystemVariableTokensFromLexer(query)
	}
	if len(tokens) == 0 {
		return nil, false, nil
	}
	values := newSessionExpressionValues(session)
	if e != nil && e.replicationStatus != nil {
		// @@GLOBAL.gtid_executed is a runtime-owned value, not a static
		// session variable. Expose the same durable GTID set used by SHOW
		// REPLICA STATUS and Performance Schema so native clients can verify
		// crash/reconnect progress.
		values["gtid_executed"] = e.replicationStatus().ExecutedGTIDs
	}
	recordValues := make([]basic.Value, 0, len(tokens))
	columns := make([]string, 0, len(tokens))
	columnTypes := make([]string, 0, len(tokens))
	meta := &metadata.TableMeta{Name: "system_variables", Columns: make([]*metadata.ColumnMeta, 0, len(tokens))}
	var sysVars *manager.SystemVariablesManager
	if e != nil && e.storageManager != nil {
		sysVars = e.storageManager.GetSystemVariablesManager()
	}
	for _, token := range tokens {
		scope, name := token.scope, token.name
		value, exists := values[name]
		if !exists && session != nil {
			if sessionValue := session.GetParamByName(name); sessionValue != nil {
				value, exists = normalizeSystemVariableValue(sysVars, name, sessionValue), true
			}
		}
		if !exists && sysVars != nil {
			varScope := manager.SessionScope
			if scope == "global" {
				varScope = manager.GlobalScope
			}
			if systemValue, err := sysVars.GetVariable("", name, varScope); err == nil {
				value, exists = systemValue, true
			}
		}
		if !exists {
			return nil, false, nil
		}
		columns = append(columns, token.raw)
		if value == nil {
			recordValues = append(recordValues, basic.NewNull())
			columnTypes = append(columnTypes, "VARCHAR")
			meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: token.raw, Type: metadata.TypeVarchar})
			continue
		}
		switch typed := value.(type) {
		case int:
			recordValues = append(recordValues, basic.NewInt64Value(int64(typed)))
			columnTypes = append(columnTypes, "BIGINT")
			meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: token.raw, Type: metadata.TypeBigInt})
		case int8:
			recordValues = append(recordValues, basic.NewInt64Value(int64(typed)))
			columnTypes = append(columnTypes, "BIGINT")
			meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: token.raw, Type: metadata.TypeBigInt})
		case int16:
			recordValues = append(recordValues, basic.NewInt64Value(int64(typed)))
			columnTypes = append(columnTypes, "BIGINT")
			meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: token.raw, Type: metadata.TypeBigInt})
		case int32:
			recordValues = append(recordValues, basic.NewInt64Value(int64(typed)))
			columnTypes = append(columnTypes, "BIGINT")
			meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: token.raw, Type: metadata.TypeBigInt})
		case int64:
			recordValues = append(recordValues, basic.NewInt64Value(typed))
			columnTypes = append(columnTypes, "BIGINT")
			meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: token.raw, Type: metadata.TypeBigInt})
		case uint, uint8, uint16, uint32, uint64:
			recordValues = append(recordValues, basic.NewStringValue(fmt.Sprintf("%v", typed)))
			columnTypes = append(columnTypes, "BIGINT UNSIGNED")
			meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: token.raw, Type: metadata.TypeBigInt})
		default:
			recordValues = append(recordValues, basic.NewStringValue(fmt.Sprintf("%v", value)))
			columnTypes = append(columnTypes, "VARCHAR")
			meta.Columns = append(meta.Columns, &metadata.ColumnMeta{Name: token.raw, Type: metadata.TypeVarchar})
		}
	}
	return &SelectResult{Records: []Record{NewExecutorRecord(recordValues, meta)}, RowCount: 1, Columns: columns, ColumnTypes: columnTypes, ResultType: common.RESULT_TYPE_QUERY}, true, nil
}

func normalizeSystemVariableValue(sysVars *manager.SystemVariablesManager, name string, value interface{}) interface{} {
	text, isString := value.(string)
	if !isString || sysVars == nil {
		return value
	}
	definition, err := sysVars.GetVariableDefinition(name)
	if err != nil || definition == nil {
		return value
	}
	switch definition.DefaultValue.(type) {
	case int64, int, int32:
		if parsed, err := strconv.ParseInt(strings.TrimSpace(text), 10, 64); err == nil {
			return parsed
		}
	}
	return value
}

func directSystemVariableToken(raw string) (struct{ raw, scope, name string }, bool) {
	result := struct{ raw, scope, name string }{raw: strings.TrimSpace(raw)}
	lower := strings.ToLower(result.raw)
	if !strings.HasPrefix(lower, "@@") {
		return result, false
	}
	rest, scope := strings.TrimSpace(result.raw[2:]), ""
	for _, candidate := range []string{"global", "session", "local"} {
		prefix := candidate + "."
		if strings.HasPrefix(strings.ToLower(rest), prefix) {
			scope, rest = candidate, strings.TrimSpace(rest[len(prefix):])
			break
		}
	}
	name := strings.Trim(strings.TrimSpace(rest), "`")
	if name == "" || strings.ContainsAny(name, " .@()") {
		return result, false
	}
	result.scope, result.name = scope, strings.ToLower(name)
	return result, true
}

func directSystemVariableTokensFromLexer(query string) []struct{ raw, scope, name string } {
	tokenizer := sqlparser.NewStringTokenizer(query)
	kind, value := tokenizer.Scan()
	if kind != sqlparser.SELECT && !strings.EqualFold(string(value), "select") {
		return nil
	}
	result := make([]struct{ raw, scope, name string }, 0, 2)
	current := strings.Builder{}
	flush := func() bool {
		if current.Len() == 0 {
			return false
		}
		token, ok := directSystemVariableToken(current.String())
		if ok {
			result = append(result, token)
		}
		current.Reset()
		return ok
	}
	for {
		kind, value = tokenizer.Scan()
		if kind == 0 {
			break
		}
		if kind == sqlparser.COMMENT || kind == sqlparser.COMMENT_KEYWORD {
			continue
		}
		if kind == ';' {
			if !flush() {
				return nil
			}
			continue
		}
		if kind == ',' {
			if !flush() {
				return nil
			}
			continue
		}
		text := string(value)
		if text == "" {
			text = sqlparser.KeywordString(kind)
		}
		if text == "" && kind < 256 {
			text = string(rune(kind))
		}
		current.WriteString(text)
	}
	if current.Len() > 0 && !flush() {
		return nil
	}
	if tokenizer.LastError != nil {
		return nil
	}
	return result
}

// MySQL's transaction history consumers use the same default retention
// windows as the other Performance Schema event families: ten rows per
// thread and ten thousand rows for the instance-wide history_long view.
const performanceSchemaTransactionHistoryLimit = 10

const performanceSchemaTransactionHistoryLongLimit = 10000

type performanceSchemaTransactionEvent struct {
	Row       []interface{}
	User      string
	Host      string
	TimerWait int64
	Sequence  uint64
}

type performanceSchemaWaitSummaryResetEvent struct {
	ThreadID int64
	Event    string
	Instance string
}

type performanceSchemaObjectSummaryResetEvent struct {
	ObjectType   string
	ObjectSchema string
	ObjectName   string
}

type performanceSchemaTableLockSummaryResetEvent struct {
	ObjectType   string
	ObjectSchema string
	ObjectName   string
}

type performanceSchemaProgramEvent struct {
	ObjectType        string
	ObjectSchema      string
	ObjectName        string
	Count             int64
	TimerWait         int64
	TimerWaitMin      int64
	TimerWaitMax      int64
	StatementCount    int64
	StatementsWaitSum int64
	StatementsWaitMin int64
	StatementsWaitMax int64
	Errors            int64
	Warnings          int64
	RowsAffected      int64
	RowsSent          int64
	RowsExamined      int64
	CPUTime           int64
	CPUTimeCaptured   bool
}

func sessionBoolParam(session server.MySQLServerSession, name string) bool {
	if session == nil {
		return false
	}
	raw := session.GetParamByName(name)
	return raw != nil && sessionBoolValue(raw)
}

func sessionBoolValue(raw interface{}) bool {
	switch value := raw.(type) {
	case bool:
		return value
	case int:
		return value != 0
	case int64:
		return value != 0
	case uint64:
		return value != 0
	case string:
		switch strings.ToLower(strings.TrimSpace(value)) {
		case "1", "true", "on", "yes":
			return true
		}
	}
	return false
}

func int64Param(raw interface{}) int64 {
	switch value := raw.(type) {
	case int:
		return int64(value)
	case int64:
		return value
	case uint64:
		return int64(value)
	case string:
		parsed, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		return parsed
	default:
		return 0
	}
}

// executeSetStatement 执行 SET 语句
func (e *XMySQLExecutor) executeSetStatement(ctx *ExecutionContext, stmt *sqlparser.Set, session server.MySQLServerSession) {
	if ctx == nil || ctx.Results == nil {
		logger.Errorf(" [executeSetStatement] execution context is not initialized")
		return
	}

	logger.Debugf(" [executeSetStatement] 执行SET语句，包含 %d 个表达式", len(stmt.Exprs))
	unscopedTransaction := isUnscopedSetTransaction(ctx.RawQuery)

	if session == nil {
		logger.Errorf(" [executeSetStatement] session is nil, 无法设置会话变量")
		ctx.Results <- &Result{
			Err:        fmt.Errorf("session is required for SET statements"),
			ResultType: innodbcommon.RESULT_TYPE_ERROR,
			Message:    "session unavailable for SET statement",
		}
		return
	}
	if sessionBoolParam(session, "in_transaction") && isSessionTransactionCharacteristics(ctx.RawQuery) {
		err := fmt.Errorf("Transaction characteristics can't be changed while a transaction is in progress")
		ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
		return
	}
	if isSessionTransactionCharacteristics(ctx.RawQuery) {
		if err := validateTransactionCharacteristics(stmt); err != nil {
			ctx.Results <- &Result{Err: err, ResultType: innodbcommon.RESULT_TYPE_ERROR, Message: err.Error()}
			return
		}
	}

	affectedVars := 0
	var errors []string

	for _, expr := range stmt.Exprs {
		varName := expr.Name.String()
		logger.Debugf(" [executeSetStatement] 处理变量: %s", varName)

		value, err := e.evaluateSetValue(expr.Expr)
		if err != nil {
			errMsg := fmt.Sprintf("failed to evaluate value for %s: %v", varName, err)
			logger.Errorf(" [executeSetStatement] %s", errMsg)
			errors = append(errors, errMsg)
			continue
		}
		cleanName := strings.ToLower(strings.Trim(strings.TrimSpace(varName), "`"))
		if unscopedTransaction && (cleanName == "tx_isolation" || cleanName == "transaction_isolation") {
			isolation, normalizeErr := normalizeTransactionIsolationValue(value)
			if normalizeErr != nil {
				errors = append(errors, fmt.Sprintf("failed to set %s: %v", varName, normalizeErr))
				continue
			}
			session.SetParamByName("next_transaction_isolation", isolation)
			affectedVars++
			continue
		}
		if unscopedTransaction && (cleanName == "tx_read_only" || cleanName == "transaction_read_only") {
			session.SetParamByName("next_transaction_read_only", int64(boolishToInt(value)))
			affectedVars++
			continue
		}
		if cleanName == "autocommit" && boolishToInt(value) != 0 && !sessionBoolValue(session.GetParamByName("autocommit")) && (sessionBoolParam(session, "in_transaction") || sessionHasTransactionTableLocks(session) || transactionSnapshotCaptured(session)) {
			if err := e.commitAutocommitTransaction(session); err != nil {
				errMsg := fmt.Sprintf("failed to commit transaction while enabling autocommit: %v", err)
				logger.Warnf(" [executeSetStatement] %s", errMsg)
				errors = append(errors, errMsg)
				continue
			}
		}

		var setErr error
		if setScope, ok := setStatementScope(stmt.Scope, varName); ok && setScope == manager.GlobalScope {
			setErr = e.setGlobalVariable(session, varName, value)
		} else {
			setErr = e.setSessionVariable(session, varName, value)
		}
		if setErr != nil {
			errMsg := fmt.Sprintf("failed to set %s: %v", varName, setErr)
			logger.Warnf(" [executeSetStatement] %s", errMsg)
			errors = append(errors, errMsg)
			continue
		}
		if cleanName == "names" {
			collation := ""
			if ctx.Parsed != nil {
				if setStmt, ok := ctx.Parsed.AST.(*sqlparser.Set); ok {
					collation = setStmt.NamesCollation
				}
			}
			if collation == "" {
				collation = parseSetNamesCollation(ctx.RawQuery)
			}
			if collation != "" {
				session.SetParamByName("collation_connection", collation)
			}
		}

		affectedVars++
		logger.Debugf(" [executeSetStatement] 成功设置变量: %s = %v", varName, value)
	}

	if affectedVars == 0 && len(errors) > 0 {
		ctx.Results <- &Result{
			Err:        fmt.Errorf("SET statement failed: %s", strings.Join(errors, "; ")),
			ResultType: innodbcommon.RESULT_TYPE_ERROR,
			Message:    "SET statement failed",
		}
		return
	}

	message := fmt.Sprintf("SET statement executed, %d variables processed", affectedVars)
	if len(errors) > 0 {
		message = fmt.Sprintf("%s (%d warnings: %s)", message, len(errors), strings.Join(errors, "; "))
	}

	ctx.Results <- &Result{
		ResultType: innodbcommon.RESULT_TYPE_SET,
		Message:    message,
	}
	logger.Debugf(" [executeSetStatement] SET语句执行完成: %s", message)
}

func parseSetNamesCollation(query string) string {
	parsed, err := sqlparser.ParseForExecution(query)
	if err != nil {
		return ""
	}
	stmt, ok := parsed.AST.(*sqlparser.Set)
	if !ok {
		return ""
	}
	return strings.TrimSpace(stmt.NamesCollation)
}

// validateTransactionCharacteristics rejects duplicate or conflicting
// characteristics before executeSetStatement mutates the session/global
// variable state. MySQL permits one isolation level and one access mode per
// SET TRANSACTION statement; silently applying the last duplicate would make
// a malformed statement appear successful and could leave partial state.
func validateTransactionCharacteristics(stmt *sqlparser.Set) error {
	if stmt == nil {
		return fmt.Errorf("invalid SET TRANSACTION statement")
	}
	isolationCount := 0
	accessModeCount := 0
	for _, expr := range stmt.Exprs {
		name := strings.ToLower(strings.Trim(strings.TrimSpace(expr.Name.String()), "`"))
		switch name {
		case "transaction_isolation", "tx_isolation":
			isolationCount++
		case "transaction_read_only", "tx_read_only":
			accessModeCount++
		}
	}
	if isolationCount > 1 {
		return fmt.Errorf("Transaction isolation level specified more than once")
	}
	if accessModeCount > 1 {
		return fmt.Errorf("Transaction access mode specified more than once")
	}
	return nil
}

// evaluateSetValue 计算 SET 表达式的值
func (e *XMySQLExecutor) evaluateSetValue(expr sqlparser.Expr) (interface{}, error) {
	switch v := expr.(type) {
	case *sqlparser.SQLVal:
		switch v.Type {
		case sqlparser.IntVal:
			val, err := strconv.ParseInt(string(v.Val), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid integer value '%s'", string(v.Val))
			}
			return val, nil
		case sqlparser.FloatVal:
			val, err := strconv.ParseFloat(string(v.Val), 64)
			if err != nil {
				return nil, fmt.Errorf("invalid float value '%s'", string(v.Val))
			}
			// Numeric system variables should retain integer values when the
			// literal is mathematically integral. Otherwise a value such as
			// 33554432 can be stored as float64 and later exposed as
			// 3.3554432e+07 through Performance Schema.
			if val == math.Trunc(val) && val >= -9.0e18 && val <= 9.0e18 {
				return int64(val), nil
			}
			return val, nil
		case sqlparser.StrVal:
			return string(v.Val), nil
		default:
			return string(v.Val), nil
		}
	case sqlparser.BoolVal:
		if bool(v) {
			return int64(1), nil
		}
		return int64(0), nil
	case *sqlparser.NullVal:
		return nil, nil
	case *sqlparser.ColName:
		return v.Name.String(), nil
	case *sqlparser.ParenExpr:
		return e.evaluateSetValue(v.Expr)
	default:
		value, err := evaluateExpressionWithRow(expr, map[string]interface{}{})
		if err != nil {
			return sqlparser.String(expr), nil
		}
		return value, nil
	}
}

// setSessionVariable 设置会话变量
func (e *XMySQLExecutor) setSessionVariable(session server.MySQLServerSession, name string, value interface{}) error {
	if session == nil {
		return fmt.Errorf("session is nil")
	}

	cleanName := strings.TrimSpace(name)
	cleanName = strings.Trim(cleanName, "`")
	cleanName = strings.TrimPrefix(cleanName, "@@")
	cleanName = strings.TrimPrefix(cleanName, "session.")
	cleanName = strings.TrimPrefix(cleanName, "global.")
	cleanName = strings.ToLower(cleanName)

	if cleanName == "" {
		return fmt.Errorf("variable name cannot be empty")
	}

	logger.Debugf(" [setSessionVariable] 设置变量: %s = %v (type=%T)", cleanName, value, value)

	switch cleanName {
	case "autocommit":
		session.SetParamByName(cleanName, fmt.Sprintf("%d", boolishToInt(value)))
	case "tx_read_only", "transaction_read_only":
		readOnly := int64(boolishToInt(value))
		session.SetParamByName("tx_read_only", readOnly)
		session.SetParamByName("transaction_read_only", readOnly)
	case "transaction_isolation", "tx_isolation":
		isolation, err := normalizeTransactionIsolationValue(value)
		if err != nil {
			return err
		}
		session.SetParamByName("transaction_isolation", isolation)
		session.SetParamByName("tx_isolation", isolation)
	case "names":
		charset := fmt.Sprintf("%v", value)
		if charset == "" {
			charset = "utf8mb4"
		}
		session.SetParamByName("character_set_client", charset)
		session.SetParamByName("character_set_connection", charset)
		session.SetParamByName("character_set_results", charset)
	case "character_set_client", "character_set_connection", "character_set_results",
		"character_set_database", "character_set_server":
		session.SetParamByName(cleanName, fmt.Sprintf("%v", value))
	case "sql_mode", "time_zone",
		"net_write_timeout", "net_read_timeout", "max_allowed_packet":
		session.SetParamByName(cleanName, fmt.Sprintf("%v", value))
	default:
		session.SetParamByName(cleanName, fmt.Sprintf("%v", value))
	}

	return nil
}

func normalizeTransactionIsolationValue(value interface{}) (string, error) {
	text := strings.ToUpper(strings.TrimSpace(fmt.Sprint(value)))
	text = strings.ReplaceAll(text, "_", " ")
	text = strings.ReplaceAll(text, "-", " ")
	text = strings.Join(strings.Fields(text), " ")
	switch text {
	case "READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE":
		return text, nil
	default:
		return "", fmt.Errorf("invalid transaction isolation level %q", fmt.Sprint(value))
	}
}

func setStatementScope(statementScope, name string) (manager.SystemVariableScope, bool) {
	if strings.EqualFold(strings.TrimSpace(statementScope), sqlparser.GlobalStr) {
		return manager.GlobalScope, true
	}
	lowerName := strings.ToLower(strings.TrimSpace(name))
	if strings.HasPrefix(lowerName, "@@global.") || strings.HasPrefix(lowerName, "global.") {
		return manager.GlobalScope, true
	}
	if strings.EqualFold(strings.TrimSpace(statementScope), sqlparser.SessionStr) ||
		strings.HasPrefix(lowerName, "@@session.") || strings.HasPrefix(lowerName, "session.") {
		return manager.SessionScope, true
	}
	return manager.SessionScope, false
}

func isUnscopedSetTransaction(query string) bool {
	fields := strings.Fields(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";")))
	if len(fields) < 2 || !strings.EqualFold(fields[0], "set") {
		return false
	}
	return strings.EqualFold(fields[1], "transaction")
}

func isSessionTransactionCharacteristics(query string) bool {
	fields := strings.Fields(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(query), ";")))
	if len(fields) < 2 || !strings.EqualFold(fields[0], "set") {
		return false
	}
	if strings.EqualFold(fields[1], "transaction") {
		return true
	}
	return len(fields) >= 3 && strings.EqualFold(fields[1], "session") && strings.EqualFold(fields[2], "transaction")
}

func (e *XMySQLExecutor) setGlobalVariable(session server.MySQLServerSession, name string, value interface{}) error {
	if !sessionHasGlobalVariableAdmin(session) {
		return fmt.Errorf("Access denied; you need the SUPER or SYSTEM_VARIABLES_ADMIN privilege for this operation")
	}
	if e == nil || e.storageManager == nil || e.storageManager.GetSystemVariablesManager() == nil {
		return fmt.Errorf("system variable manager is unavailable")
	}
	cleanName := strings.ToLower(strings.TrimSpace(name))
	cleanName = strings.Trim(cleanName, "`")
	cleanName = strings.TrimPrefix(cleanName, "@@global.")
	cleanName = strings.TrimPrefix(cleanName, "global.")
	if cleanName == "" {
		return fmt.Errorf("variable name cannot be empty")
	}
	if cleanName == "mandatory_roles" && !sessionHasRoleAdmin(session) {
		return fmt.Errorf("Access denied; you need the ROLE_ADMIN privilege for this operation")
	}
	sysVars := e.storageManager.GetSystemVariablesManager()
	switch cleanName {
	case "super_read_only":
		superReadOnly := boolishToInt(value)
		if superReadOnly != 0 {
			if err := validateGlobalReadOnlyEnable(session); err != nil {
				return err
			}
			if err := sysVars.SetVariable("", "read_only", "ON", manager.GlobalScope); err != nil {
				return err
			}
		}
		if err := sysVars.SetVariable("", "super_read_only", superReadOnly, manager.GlobalScope); err != nil {
			return err
		}
	case "read_only":
		if boolishToInt(value) != 0 {
			if err := validateGlobalReadOnlyEnable(session); err != nil {
				return err
			}
		}
		if err := sysVars.SetVariable("", "read_only", value, manager.GlobalScope); err != nil {
			return err
		}
		if boolishToInt(value) == 0 {
			// MySQL implicitly disables super_read_only when read_only is
			// turned off, keeping the two global switches consistent.
			if err := sysVars.SetVariable("", "super_read_only", "OFF", manager.GlobalScope); err != nil {
				return err
			}
		}
	case "transaction_isolation", "tx_isolation":
		isolation, err := normalizeTransactionIsolationValue(value)
		if err != nil {
			return err
		}
		for _, alias := range []string{"transaction_isolation", "tx_isolation"} {
			if err := sysVars.SetVariable("", alias, isolation, manager.GlobalScope); err != nil {
				return err
			}
		}
	case "transaction_read_only", "tx_read_only":
		readOnly := int64(boolishToInt(value))
		for _, alias := range []string{"transaction_read_only", "tx_read_only"} {
			if err := sysVars.SetVariable("", alias, readOnly, manager.GlobalScope); err != nil {
				return err
			}
		}
	default:
		if err := e.validateCompressionMonitorVariable(cleanName, value); err != nil {
			return err
		}
		if cleanName == "performance_schema_show_processlist" {
			if boolishToInt(value) != 0 {
				value = "ON"
			} else {
				value = "OFF"
			}
		}
		if strings.EqualFold(cleanName, "innodb_monitor_reset_all") {
			if err := e.validateInnoDBMonitorResetAll(value); err != nil {
				return err
			}
		}
		if err := sysVars.SetVariable("", cleanName, value, manager.GlobalScope); err != nil {
			return err
		}
		if cleanName == "performance_schema_max_digest_sample_age" {
			e.syncPerformanceSchemaDigestSampleAge()
		}
		e.syncCompressionPerIndexEnabled(cleanName)
		e.syncInnoDBMonitorVariable(cleanName, value)
		e.syncCompressionMonitorVariable(cleanName, value)
	}
	e.refreshPerformanceSchemaHistoryLimits()
	return nil
}

func (e *XMySQLExecutor) validateCompressionMonitorVariable(name string, value interface{}) error {
	if !strings.EqualFold(strings.TrimSpace(name), "innodb_monitor_reset_all") || e == nil || e.storageManager == nil {
		return nil
	}
	compression := e.storageManager.GetCompressionManager()
	if compression == nil {
		return nil
	}
	for _, metric := range []string{compressionMetricPagesCompressed, compressionMetricPagesDecompressed} {
		if compressionMonitorTargets(compressionMonitorTokens(value), metric) && compression.IsCompressionMetricEnabled(metric) {
			return fmt.Errorf("innodb_monitor_reset_all requires disabled counter %s", metric)
		}
	}
	return nil
}

func defaultInnoDBMetricEnabledState() map[string]bool {
	return map[string]bool{
		"dml_inserts":                 true,
		"dml_updates":                 true,
		"dml_deletes":                 true,
		"dml_reads":                   false,
		"trx_active_transactions":     false,
		"trx_rw_commits":              false,
		"trx_ro_commits":              false,
		"trx_nl_ro_commits":           false,
		"trx_allocations":             false,
		"trx_commits_insert_update":   false,
		"trx_rollbacks_savepoint":     false,
		"trx_rollback_active":         false,
		"trx_undo_slots_used":         false,
		"os_log_bytes_written":        true,
		"os_log_pending_writes":       true,
		"os_log_pending_fsyncs":       true,
		"log_lsn_current":             false,
		"log_lsn_last_checkpoint":     false,
		"log_lsn_checkpoint_age":      false,
		"lock_row_lock_current_waits": true,
		"lock_threads_waiting":        true,
		"lock_row_lock_waits":         true,
		"lock_row_lock_time":          true,
		"lock_row_lock_time_avg":      true,
		"lock_row_lock_time_max":      true,
		"lock_rec_lock_waits":         true,
		"lock_table_lock_waits":       true,
		"lock_timeouts":               true,
		"lock_rec_lock_requests":      true,
		"lock_rec_grant_attempts":     true,
		"lock_rec_release_attempts":   true,
		"lock_rec_lock_created":       true,
		"lock_rec_lock_removed":       true,
		"lock_deadlocks":              true,
	}
}

type innodbMetricRuntimeState struct {
	count         uint64
	maxCount      uint64
	minCount      uint64
	avgCount      float64
	countReset    uint64
	maxCountReset uint64
	minCountReset uint64
	avgCountReset float64
	hasCount      bool
	hasCountReset bool
	enabled       bool
	timeEnabled   time.Time
	timeDisabled  time.Time
	timeReset     time.Time
	enabledSince  time.Time
	elapsed       time.Duration
}

func newInnoDBMetricRuntimeState(start time.Time) map[string]*innodbMetricRuntimeState {
	if start.IsZero() {
		start = time.Now()
	}
	states := make(map[string]*innodbMetricRuntimeState)
	for _, name := range []string{"dml_inserts", "dml_updates", "dml_deletes", "dml_reads", "trx_rw_commits", "trx_ro_commits", "trx_nl_ro_commits", "trx_allocations", "trx_commits_insert_update", "trx_rollbacks_savepoint", "trx_undo_slots_used", "os_log_bytes_written", "lock_row_lock_waits", "lock_row_lock_time", "lock_row_lock_time_avg", "lock_row_lock_time_max", "lock_rec_lock_waits", "lock_table_lock_waits", "lock_timeouts", "lock_rec_lock_requests", "lock_rec_grant_attempts", "lock_rec_release_attempts", "lock_rec_lock_created", "lock_rec_lock_removed", "lock_deadlocks"} {
		enabled := defaultInnoDBMetricEnabledState()[name]
		timeEnabled := time.Time{}
		enabledSince := time.Time{}
		if enabled {
			timeEnabled = start
			enabledSince = start
		}
		states[name] = &innodbMetricRuntimeState{
			enabled:      enabled,
			timeEnabled:  timeEnabled,
			enabledSince: enabledSince,
		}
	}
	return states
}

func (e *XMySQLExecutor) isInnoDBMetricEnabled(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if e == nil {
		return false
	}
	e.innodbMetricMu.RLock()
	if enabled, ok := e.innodbMetricEnabled[name]; ok {
		e.innodbMetricMu.RUnlock()
		return enabled
	}
	e.innodbMetricMu.RUnlock()
	return defaultInnoDBMetricEnabledState()[name]
}

func (e *XMySQLExecutor) setInnoDBMetricEnabled(name string, enabled bool) {
	if e == nil {
		return
	}
	name = strings.ToLower(strings.TrimSpace(name))
	lockSummaryCount := 0
	tableLockWaitCount := 0
	lockTimeoutCount := int64(0)
	rwCommitCount := int64(0)
	roCommitCount := int64(0)
	nlRoCommitCount := int64(0)
	transactionAllocationCount := int64(0)
	dmlCommitCount := int64(0)
	rollbackSavepointCount := int64(0)
	undoSlotsUsedCount := int64(0)
	osLogBytesWrittenCount := int64(0)
	lockLifecycleStats := manager.LockRuntimeStats{}
	if (strings.HasPrefix(name, "lock_row_lock_") || name == "lock_rec_lock_waits") && e.lockManager != nil {
		lockSummaryCount = len(e.lockManager.WaitSummarySnapshot())
	}
	if name == "lock_table_lock_waits" {
		tableLockWaitCount = len(e.getDDLCoordinator().MetadataLockWaitSummary())
	}
	if name == "lock_timeouts" && e.metricsRecorder != nil {
		lockTimeoutCount = e.metricsRecorder.LockTimeouts()
	}
	if (name == "trx_rw_commits" || name == "trx_ro_commits" || name == "trx_nl_ro_commits" || name == "trx_commits_insert_update" || name == "trx_rollbacks_savepoint") && e.metricsRecorder != nil {
		rwCommitCount, roCommitCount = e.metricsRecorder.TransactionCommitModeTotals()
		nlRoCommitCount = e.metricsRecorder.TransactionNonLockingReadOnlyCommitTotal()
		dmlCommitCount = e.metricsRecorder.TransactionDMLCommitTotal()
		rollbackSavepointCount = e.metricsRecorder.TransactionRollbackSavepointTotal()
	}
	if e.txManager != nil {
		transactionAllocationCount = e.txManager.GetTransactionAllocations()
	}
	undoSlotsUsedCount = e.innoDBUndoSlotsUsed()
	osLogBytesWrittenCount = e.innoDBRedoLogBytesWritten()
	if innoDBLockLifecycleMetricName(name) && e.lockManager != nil {
		lockLifecycleStats = e.lockManager.LockRuntimeStatsSnapshot()
	}
	e.innodbMetricMu.Lock()
	if e.innodbMetricEnabled == nil {
		e.innodbMetricEnabled = defaultInnoDBMetricEnabledState()
	}
	previous, ok := e.innodbMetricEnabled[name]
	if ok {
		e.innodbMetricEnabled[name] = enabled
	}
	if runtime := e.innodbMetricRuntime[name]; runtime != nil && ok && previous != enabled {
		now := time.Now()
		if runtime.enabled && !runtime.enabledSince.IsZero() {
			runtime.elapsed += now.Sub(runtime.enabledSince)
			runtime.enabledSince = time.Time{}
		}
		runtime.enabled = enabled
		if enabled {
			runtime.timeEnabled = now
			runtime.enabledSince = now
		} else {
			runtime.timeDisabled = now
		}
		if enabled && (strings.HasPrefix(name, "lock_row_lock_") || name == "lock_rec_lock_waits") {
			e.innodbLockMetricBaseline = lockSummaryCount
			e.innodbLockMetricResetBaseline = lockSummaryCount
		}
		if enabled && name == "lock_table_lock_waits" {
			e.innodbTableLockWaitBaseline = tableLockWaitCount
			e.innodbTableLockWaitResetBaseline = tableLockWaitCount
		}
		if enabled && name == "lock_timeouts" {
			e.innodbLockTimeoutBaseline = lockTimeoutCount
			e.innodbLockTimeoutResetBaseline = lockTimeoutCount
		}
		if enabled && name == "trx_rw_commits" {
			e.innodbRWCommitBaseline = rwCommitCount
			e.innodbRWCommitResetBaseline = rwCommitCount
		}
		if enabled && name == "trx_ro_commits" {
			e.innodbROCommitBaseline = roCommitCount
			e.innodbROCommitResetBaseline = roCommitCount
		}
		if enabled && name == "trx_nl_ro_commits" {
			e.innodbNLROCommitBaseline = nlRoCommitCount
			e.innodbNLROCommitResetBaseline = nlRoCommitCount
		}
		if enabled && name == "trx_allocations" {
			e.innodbTransactionAllocationBaseline = transactionAllocationCount
			e.innodbTransactionAllocationResetBaseline = transactionAllocationCount
		}
		if enabled && name == "trx_commits_insert_update" {
			e.innodbDMLCommitBaseline = dmlCommitCount
			e.innodbDMLCommitResetBaseline = dmlCommitCount
		}
		if enabled && name == "trx_rollbacks_savepoint" {
			e.innodbRollbackSavepointBaseline = rollbackSavepointCount
			e.innodbRollbackSavepointResetBaseline = rollbackSavepointCount
		}
		if enabled && name == "trx_undo_slots_used" {
			e.innodbUndoSlotsUsedBaseline = undoSlotsUsedCount
			e.innodbUndoSlotsUsedResetBaseline = undoSlotsUsedCount
		}
		if enabled && name == "os_log_bytes_written" {
			e.innodbOSLogBytesWrittenBaseline = osLogBytesWrittenCount
			e.innodbOSLogBytesWrittenResetBaseline = osLogBytesWrittenCount
		}
		if enabled && innoDBLockLifecycleMetricName(name) {
			e.innodbLockLifecycleBaseline = lockLifecycleStats
			e.innodbLockLifecycleResetBaseline = lockLifecycleStats
		}
	}
	e.innodbMetricMu.Unlock()
}

func (e *XMySQLExecutor) recordInnoDBDMLMetric(statement string, affectedRows int) {
	if e == nil || affectedRows <= 0 {
		return
	}
	metric := ""
	switch strings.ToLower(strings.TrimSpace(statement)) {
	case "insert", "replace":
		metric = "dml_inserts"
	case "update":
		metric = "dml_updates"
	case "delete":
		metric = "dml_deletes"
	default:
		return
	}
	e.innodbMetricMu.Lock()
	defer e.innodbMetricMu.Unlock()
	if !e.innodbMetricEnabled[metric] {
		return
	}
	runtime := e.innodbMetricRuntime[metric]
	if runtime == nil {
		return
	}
	count := uint64(affectedRows)
	runtime.count += count
	runtime.countReset += count
	runtime.hasCount = true
	runtime.hasCountReset = true
	runtime.maxCount = runtime.count
	runtime.minCount = runtime.count
	runtime.avgCount = float64(runtime.count)
	runtime.maxCountReset = runtime.countReset
	runtime.minCountReset = runtime.countReset
	runtime.avgCountReset = float64(runtime.countReset)
}

func (e *XMySQLExecutor) recordInnoDBDMLReadMetric(rowsExamined int64) {
	if e == nil || rowsExamined <= 0 {
		return
	}
	e.innodbMetricMu.Lock()
	defer e.innodbMetricMu.Unlock()
	if !e.innodbMetricEnabled["dml_reads"] {
		return
	}
	runtime := e.innodbMetricRuntime["dml_reads"]
	if runtime == nil {
		return
	}
	count := uint64(rowsExamined)
	runtime.count += count
	runtime.countReset += count
	runtime.hasCount = true
	runtime.hasCountReset = true
	runtime.maxCount = runtime.count
	runtime.minCount = runtime.count
	runtime.avgCount = float64(runtime.count)
	runtime.maxCountReset = runtime.countReset
	runtime.minCountReset = runtime.countReset
	runtime.avgCountReset = float64(runtime.countReset)
}

func (e *XMySQLExecutor) innoDBMetricRuntimeSnapshot(name string) *innodbMetricRuntimeSnapshot {
	if e == nil {
		return nil
	}
	name = strings.ToLower(strings.TrimSpace(name))
	e.innodbMetricMu.RLock()
	runtime := e.innodbMetricRuntime[name]
	if runtime == nil {
		e.innodbMetricMu.RUnlock()
		return nil
	}
	snapshot := &innodbMetricRuntimeSnapshot{
		Count: runtime.count, MaxCount: runtime.maxCount, MinCount: runtime.minCount, AvgCount: runtime.avgCount,
		CountReset: runtime.countReset, MaxCountReset: runtime.maxCountReset, MinCountReset: runtime.minCountReset, AvgCountReset: runtime.avgCountReset,
		HasCount: runtime.hasCount, HasCountReset: runtime.hasCountReset, Enabled: runtime.enabled,
		TimeEnabled: runtime.timeEnabled, TimeDisabled: runtime.timeDisabled, TimeReset: runtime.timeReset,
	}
	if runtime.enabled && !runtime.enabledSince.IsZero() {
		snapshot.TimeElapsed = int64((runtime.elapsed + time.Since(runtime.enabledSince)) / time.Second)
	} else {
		snapshot.TimeElapsed = int64(runtime.elapsed / time.Second)
	}
	e.innodbMetricMu.RUnlock()
	return snapshot
}

func (e *XMySQLExecutor) resetInnoDBMetricRuntime(target string, resetAll bool) {
	if e == nil {
		return
	}
	lockSummaryCount := 0
	tableLockWaitCount := 0
	lockLifecycleStats := manager.LockRuntimeStats{}
	if e.lockManager != nil {
		lockSummaryCount = len(e.lockManager.WaitSummarySnapshot())
		lockLifecycleStats = e.lockManager.LockRuntimeStatsSnapshot()
	}
	tableLockWaitCount = len(e.getDDLCoordinator().MetadataLockWaitSummary())
	lockTimeoutCount := int64(0)
	if e.metricsRecorder != nil {
		lockTimeoutCount = e.metricsRecorder.LockTimeouts()
	}
	rwCommitCount := int64(0)
	roCommitCount := int64(0)
	nlRoCommitCount := int64(0)
	transactionAllocationCount := int64(0)
	dmlCommitCount := int64(0)
	rollbackSavepointCount := int64(0)
	undoSlotsUsedCount := int64(0)
	osLogBytesWrittenCount := int64(0)
	if e.metricsRecorder != nil {
		rwCommitCount, roCommitCount = e.metricsRecorder.TransactionCommitModeTotals()
		nlRoCommitCount = e.metricsRecorder.TransactionNonLockingReadOnlyCommitTotal()
		dmlCommitCount = e.metricsRecorder.TransactionDMLCommitTotal()
		rollbackSavepointCount = e.metricsRecorder.TransactionRollbackSavepointTotal()
	}
	if e.txManager != nil {
		transactionAllocationCount = e.txManager.GetTransactionAllocations()
	}
	undoSlotsUsedCount = e.innoDBUndoSlotsUsed()
	osLogBytesWrittenCount = e.innoDBRedoLogBytesWritten()
	e.innodbMetricMu.Lock()
	defer e.innodbMetricMu.Unlock()
	if resetAll && innoDBLockMetricMonitorTargetMatches(target) {
		e.innodbLockMetricBaseline = lockSummaryCount
		e.innodbLockMetricResetBaseline = lockSummaryCount
	} else if !resetAll && innoDBLockMetricMonitorTargetMatches(target) {
		e.innodbLockMetricResetBaseline = lockSummaryCount
	}
	if resetAll && innoDBMetricMonitorTargetMatches(target, "lock_table_lock_waits", "lock", "module_lock") {
		e.innodbTableLockWaitBaseline = tableLockWaitCount
		e.innodbTableLockWaitResetBaseline = tableLockWaitCount
	} else if !resetAll && innoDBMetricMonitorTargetMatches(target, "lock_table_lock_waits", "lock", "module_lock") {
		e.innodbTableLockWaitResetBaseline = tableLockWaitCount
	}
	if resetAll && innoDBMetricMonitorTargetMatches(target, "lock_timeouts", "lock", "module_lock") {
		e.innodbLockTimeoutBaseline = lockTimeoutCount
		e.innodbLockTimeoutResetBaseline = lockTimeoutCount
	} else if !resetAll && innoDBMetricMonitorTargetMatches(target, "lock_timeouts", "lock", "module_lock") {
		e.innodbLockTimeoutResetBaseline = lockTimeoutCount
	}
	if resetAll && innoDBTransactionMetricMonitorTargetMatches(target) {
		e.innodbRWCommitBaseline = rwCommitCount
		e.innodbRWCommitResetBaseline = rwCommitCount
		e.innodbROCommitBaseline = roCommitCount
		e.innodbROCommitResetBaseline = roCommitCount
		e.innodbNLROCommitBaseline = nlRoCommitCount
		e.innodbNLROCommitResetBaseline = nlRoCommitCount
		e.innodbTransactionAllocationBaseline = transactionAllocationCount
		e.innodbTransactionAllocationResetBaseline = transactionAllocationCount
	} else if !resetAll && innoDBTransactionMetricMonitorTargetMatches(target) {
		e.innodbRWCommitResetBaseline = rwCommitCount
		e.innodbROCommitResetBaseline = roCommitCount
		e.innodbNLROCommitResetBaseline = nlRoCommitCount
		e.innodbTransactionAllocationResetBaseline = transactionAllocationCount
		e.innodbDMLCommitResetBaseline = dmlCommitCount
	}
	if resetAll && innoDBTransactionMetricMonitorTargetMatches(target) {
		e.innodbUndoSlotsUsedBaseline = undoSlotsUsedCount
		e.innodbUndoSlotsUsedResetBaseline = undoSlotsUsedCount
	} else if !resetAll && innoDBTransactionMetricMonitorTargetMatches(target) {
		e.innodbUndoSlotsUsedResetBaseline = undoSlotsUsedCount
	}
	if resetAll && innoDBMetricMonitorTargetMatches(target, "os_log_bytes_written", "os", "module_os") {
		e.innodbOSLogBytesWrittenBaseline = osLogBytesWrittenCount
		e.innodbOSLogBytesWrittenResetBaseline = osLogBytesWrittenCount
	} else if !resetAll && innoDBMetricMonitorTargetMatches(target, "os_log_bytes_written", "os", "module_os") {
		e.innodbOSLogBytesWrittenResetBaseline = osLogBytesWrittenCount
	}
	if resetAll && innoDBTransactionMetricMonitorTargetMatches(target) {
		e.innodbDMLCommitBaseline = dmlCommitCount
		e.innodbDMLCommitResetBaseline = dmlCommitCount
	}
	if resetAll && innoDBTransactionMetricMonitorTargetMatches(target) {
		e.innodbRollbackSavepointBaseline = rollbackSavepointCount
		e.innodbRollbackSavepointResetBaseline = rollbackSavepointCount
	} else if !resetAll && innoDBTransactionMetricMonitorTargetMatches(target) {
		e.innodbRollbackSavepointResetBaseline = rollbackSavepointCount
	}
	if resetAll && innoDBLockMetricMonitorTargetMatches(target) {
		e.innodbLockLifecycleBaseline = lockLifecycleStats
		e.innodbLockLifecycleResetBaseline = lockLifecycleStats
	} else if !resetAll && innoDBLockMetricMonitorTargetMatches(target) {
		e.innodbLockLifecycleResetBaseline = lockLifecycleStats
	}
	now := time.Now()
	for name, runtime := range e.innodbMetricRuntime {
		dmlTarget := innoDBMetricMonitorTargetMatches(target, name, "dml", "module_dml")
		lockTarget := innoDBLockMetricMonitorTargetMatches(target) && (strings.HasPrefix(name, "lock_row_lock_") || name == "lock_rec_lock_waits" || name == "lock_table_lock_waits" || name == "lock_timeouts" || innoDBLockLifecycleMetricName(name))
		transactionTarget := innoDBTransactionMetricMonitorTargetMatches(target) && (name == "trx_rw_commits" || name == "trx_ro_commits" || name == "trx_nl_ro_commits" || name == "trx_allocations" || name == "trx_commits_insert_update" || name == "trx_rollbacks_savepoint" || name == "trx_undo_slots_used")
		osTarget := innoDBMetricMonitorTargetMatches(target, name, "os", "module_os") && name == "os_log_bytes_written"
		if !dmlTarget && !lockTarget && !transactionTarget && !osTarget {
			continue
		}
		if resetAll {
			if dmlTarget {
				runtime.count = 0
				runtime.maxCount = 0
				runtime.minCount = 0
				runtime.avgCount = 0
				runtime.hasCount = false
			}
			if osTarget {
				runtime.count = 0
				runtime.maxCount = 0
				runtime.minCount = 0
				runtime.avgCount = 0
				runtime.hasCount = false
			}
			runtime.timeEnabled = time.Time{}
			runtime.timeDisabled = time.Time{}
			runtime.timeReset = time.Time{}
			runtime.elapsed = 0
			if runtime.enabled {
				runtime.enabledSince = now
			}
		} else {
			if dmlTarget {
				runtime.countReset = 0
				runtime.maxCountReset = 0
				runtime.minCountReset = 0
				runtime.avgCountReset = 0
				runtime.hasCountReset = false
			}
			if osTarget {
				runtime.countReset = 0
				runtime.maxCountReset = 0
				runtime.minCountReset = 0
				runtime.avgCountReset = 0
				runtime.hasCountReset = false
			}
			runtime.timeReset = now
		}
	}
}

func innoDBLockMetricMonitorTargetMatches(target string) bool {
	for _, name := range []string{"lock_row_lock_waits", "lock_row_lock_time", "lock_row_lock_time_avg", "lock_row_lock_time_max", "lock_rec_lock_waits", "lock_table_lock_waits", "lock_timeouts", "lock_rec_lock_requests", "lock_rec_grant_attempts", "lock_rec_release_attempts", "lock_rec_lock_created", "lock_rec_lock_removed", "lock_deadlocks"} {
		if innoDBMetricMonitorTargetMatches(target, name, "lock", "module_lock") {
			return true
		}
	}
	return false
}

func innoDBTransactionMetricMonitorTargetMatches(target string) bool {
	for _, name := range []string{"trx_rw_commits", "trx_ro_commits", "trx_nl_ro_commits", "trx_allocations", "trx_commits_insert_update", "trx_rollbacks_savepoint", "trx_rollback_active", "trx_undo_slots_used"} {
		if innoDBMetricMonitorTargetMatches(target, name, "transaction", "module_trx") {
			return true
		}
	}
	return false
}

func innoDBLockLifecycleMetricName(name string) bool {
	switch name {
	case "lock_rec_lock_requests", "lock_rec_grant_attempts", "lock_rec_release_attempts", "lock_rec_lock_created", "lock_rec_lock_removed", "lock_deadlocks":
		return true
	default:
		return false
	}
}

func innoDBMetricMonitorTargetMatches(token string, name string, subsystem string, module string) bool {
	return token == "all" || token == name || token == subsystem || token == module ||
		(strings.ContainsAny(token, "%_") && metricNameMatches(name, "like", token))
}

func (e *XMySQLExecutor) syncInnoDBMonitorVariable(name string, value interface{}) {
	if e == nil {
		return
	}
	targets := []struct {
		name      string
		subsystem string
		module    string
	}{
		{name: "dml_inserts", subsystem: "dml", module: "module_dml"},
		{name: "dml_updates", subsystem: "dml", module: "module_dml"},
		{name: "dml_deletes", subsystem: "dml", module: "module_dml"},
		{name: "dml_reads", subsystem: "dml", module: "module_dml"},
		{name: "trx_active_transactions", subsystem: "transaction", module: "module_trx"},
		{name: "trx_rw_commits", subsystem: "transaction", module: "module_trx"},
		{name: "trx_ro_commits", subsystem: "transaction", module: "module_trx"},
		{name: "trx_nl_ro_commits", subsystem: "transaction", module: "module_trx"},
		{name: "trx_allocations", subsystem: "transaction", module: "module_trx"},
		{name: "trx_commits_insert_update", subsystem: "transaction", module: "module_trx"},
		{name: "trx_rollbacks_savepoint", subsystem: "transaction", module: "module_trx"},
		{name: "trx_rollback_active", subsystem: "transaction", module: "module_trx"},
		{name: "trx_undo_slots_used", subsystem: "transaction", module: "module_trx"},
		{name: "os_log_bytes_written", subsystem: "os", module: "module_os"},
		{name: "os_log_pending_writes", subsystem: "os", module: "module_os"},
		{name: "os_log_pending_fsyncs", subsystem: "os", module: "module_os"},
		{name: "log_lsn_current", subsystem: "log", module: "module_log"},
		{name: "log_lsn_last_checkpoint", subsystem: "log", module: "module_log"},
		{name: "log_lsn_checkpoint_age", subsystem: "log", module: "module_log"},
		{name: "lock_row_lock_current_waits", subsystem: "lock", module: "module_lock"},
		{name: "lock_threads_waiting", subsystem: "lock", module: "module_lock"},
		{name: "lock_row_lock_waits", subsystem: "lock", module: "module_lock"},
		{name: "lock_row_lock_time", subsystem: "lock", module: "module_lock"},
		{name: "lock_row_lock_time_avg", subsystem: "lock", module: "module_lock"},
		{name: "lock_row_lock_time_max", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_lock_waits", subsystem: "lock", module: "module_lock"},
		{name: "lock_table_lock_waits", subsystem: "lock", module: "module_lock"},
		{name: "lock_timeouts", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_lock_requests", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_grant_attempts", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_release_attempts", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_lock_created", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_lock_removed", subsystem: "lock", module: "module_lock"},
		{name: "lock_deadlocks", subsystem: "lock", module: "module_lock"},
	}
	operation := strings.ToLower(strings.TrimSpace(name))
	if operation == "innodb_monitor_reset" || operation == "innodb_monitor_reset_all" {
		for _, token := range compressionMonitorTokens(value) {
			e.resetInnoDBMetricRuntime(token, operation == "innodb_monitor_reset_all")
		}
		return
	}
	if operation != "innodb_monitor_enable" && operation != "innodb_monitor_disable" {
		return
	}
	for _, target := range targets {
		matched := false
		for _, token := range compressionMonitorTokens(value) {
			if innoDBMetricMonitorTargetMatches(token, target.name, target.subsystem, target.module) {
				matched = true
				break
			}
		}
		if matched {
			e.setInnoDBMetricEnabled(target.name, operation == "innodb_monitor_enable")
		}
	}
}

func (e *XMySQLExecutor) validateInnoDBMonitorResetAll(value interface{}) error {
	if e == nil {
		return nil
	}
	targets := []struct {
		name      string
		subsystem string
		module    string
	}{
		{name: "dml_inserts", subsystem: "dml", module: "module_dml"},
		{name: "dml_updates", subsystem: "dml", module: "module_dml"},
		{name: "dml_deletes", subsystem: "dml", module: "module_dml"},
		{name: "trx_active_transactions", subsystem: "transaction", module: "module_trx"},
		{name: "trx_rw_commits", subsystem: "transaction", module: "module_trx"},
		{name: "trx_ro_commits", subsystem: "transaction", module: "module_trx"},
		{name: "trx_nl_ro_commits", subsystem: "transaction", module: "module_trx"},
		{name: "trx_allocations", subsystem: "transaction", module: "module_trx"},
		{name: "trx_commits_insert_update", subsystem: "transaction", module: "module_trx"},
		{name: "trx_rollbacks_savepoint", subsystem: "transaction", module: "module_trx"},
		{name: "trx_rollback_active", subsystem: "transaction", module: "module_trx"},
		{name: "os_log_bytes_written", subsystem: "os", module: "module_os"},
		{name: "os_log_pending_writes", subsystem: "os", module: "module_os"},
		{name: "os_log_pending_fsyncs", subsystem: "os", module: "module_os"},
		{name: "lock_row_lock_current_waits", subsystem: "lock", module: "module_lock"},
		{name: "lock_threads_waiting", subsystem: "lock", module: "module_lock"},
		{name: "lock_row_lock_waits", subsystem: "lock", module: "module_lock"},
		{name: "lock_row_lock_time", subsystem: "lock", module: "module_lock"},
		{name: "lock_row_lock_time_avg", subsystem: "lock", module: "module_lock"},
		{name: "lock_row_lock_time_max", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_lock_waits", subsystem: "lock", module: "module_lock"},
		{name: "lock_table_lock_waits", subsystem: "lock", module: "module_lock"},
		{name: "lock_timeouts", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_lock_requests", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_grant_attempts", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_release_attempts", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_lock_created", subsystem: "lock", module: "module_lock"},
		{name: "lock_rec_lock_removed", subsystem: "lock", module: "module_lock"},
		{name: "lock_deadlocks", subsystem: "lock", module: "module_lock"},
	}
	for _, target := range targets {
		for _, token := range compressionMonitorTokens(value) {
			if innoDBMetricMonitorTargetMatches(token, target.name, target.subsystem, target.module) && e.isInnoDBMetricEnabled(target.name) {
				return fmt.Errorf("innodb_monitor_reset_all requires disabled counter %s", target.name)
			}
		}
	}
	return nil
}

func (e *XMySQLExecutor) syncCompressionPerIndexEnabled(name string) {
	if e == nil || e.storageManager == nil || !strings.EqualFold(strings.TrimSpace(name), "innodb_cmp_per_index_enabled") {
		return
	}
	sysVars := e.storageManager.GetSystemVariablesManager()
	compression := e.storageManager.GetCompressionManager()
	if sysVars == nil || compression == nil {
		return
	}
	value, err := sysVars.GetVariable("", "innodb_cmp_per_index_enabled", manager.GlobalScope)
	if err != nil {
		return
	}
	compression.SetPerIndexEnabled(boolishToInt(value) != 0)
}

func (e *XMySQLExecutor) syncCompressionMonitorVariable(name string, value interface{}) {
	if e == nil || e.storageManager == nil {
		return
	}
	compression := e.storageManager.GetCompressionManager()
	if compression == nil {
		return
	}
	tokens := compressionMonitorTokens(value)
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "innodb_monitor_enable":
		for _, metric := range []string{compressionMetricPagesCompressed, compressionMetricPagesDecompressed} {
			if compressionMonitorTargets(tokens, metric) {
				compression.SetCompressionMetricEnabled(metric, true)
			}
		}
	case "innodb_monitor_disable":
		for _, metric := range []string{compressionMetricPagesCompressed, compressionMetricPagesDecompressed} {
			if compressionMonitorTargets(tokens, metric) {
				compression.SetCompressionMetricEnabled(metric, false)
			}
		}
	case "innodb_monitor_reset", "innodb_monitor_reset_all":
		if strings.EqualFold(strings.TrimSpace(name), "innodb_monitor_reset_all") || compressionMonitorTargets(tokens, "all") {
			compression.ResetCompressionMetric("all")
			return
		}
		for _, metric := range []string{compressionMetricPagesCompressed, compressionMetricPagesDecompressed} {
			if compressionMonitorTargets(tokens, metric) {
				compression.ResetCompressionMetric(metric)
			}
		}
	}
}

func compressionMonitorTokens(value interface{}) []string {
	parts := strings.Split(strings.ToLower(strings.TrimSpace(fmt.Sprint(value))), ",")
	tokens := make([]string, 0, len(parts))
	for _, part := range parts {
		if token := strings.TrimSpace(part); token != "" {
			tokens = append(tokens, token)
		}
	}
	return tokens
}

func compressionMonitorTargets(tokens []string, target string) bool {
	for _, token := range tokens {
		if token == "all" || token == "compression" || token == "module_compress" || token == target {
			return true
		}
		if strings.ContainsAny(token, "%_") && metricNameMatches(target, "like", token) {
			return true
		}
	}
	return false
}

// validateGlobalReadOnlyEnable mirrors MySQL's guard against enabling the
// global read-only switches while the changing session still owns an active
// transaction.  In that state the server must not leave a transaction open
// across the read-only transition.
func validateGlobalReadOnlyEnable(session server.MySQLServerSession) error {
	if session == nil {
		return nil
	}
	if sessionBoolParam(session, "in_transaction") || sessionBoolParam(session, "transaction_journal_active") {
		return fmt.Errorf("Cannot set read_only while a transaction is in progress")
	}
	if lockedTables, ok := session.GetParamByName("locked_tables").(map[string]string); ok && len(lockedTables) > 0 {
		return fmt.Errorf("Cannot set read_only while tables are explicitly locked")
	}
	return nil
}

func sessionHasGlobalVariableAdmin(session server.MySQLServerSession) bool {
	if session == nil {
		return false
	}
	if privileges, ok := session.GetParamByName("global_privileges").([]common.PrivilegeType); ok {
		for _, privilege := range privileges {
			if privilege == common.SuperPriv || privilege == common.AllPriv {
				return true
			}
		}
	}
	if dynamicPrivileges, ok := session.GetParamByName("dynamic_privileges").([]string); ok {
		for _, privilege := range dynamicPrivileges {
			if strings.EqualFold(strings.TrimSpace(privilege), "SYSTEM_VARIABLES_ADMIN") {
				return true
			}
		}
	}
	return false
}

func sessionHasRoleAdmin(session server.MySQLServerSession) bool {
	if session == nil {
		return false
	}
	if privileges, ok := session.GetParamByName("global_privileges").([]common.PrivilegeType); ok {
		for _, privilege := range privileges {
			if privilege == common.SuperPriv || privilege == common.AllPriv {
				return true
			}
		}
	}
	if dynamicPrivileges, ok := session.GetParamByName("dynamic_privileges").([]string); ok {
		for _, privilege := range dynamicPrivileges {
			if strings.EqualFold(strings.TrimSpace(privilege), "ROLE_ADMIN") {
				return true
			}
		}
	}
	return false
}

func (e *XMySQLExecutor) prepareRolesGraphMLSession(session server.MySQLServerSession) {
	if session == nil {
		return
	}
	graph := emptyRolesGraphML
	if e != nil {
		file, err := e.accountFileForSession(&ExecutionContext{Session: session})
		if err == nil {
			if account := sessionAccount(file, session); account != nil {
				if informationSchemaRoleAdminAvailable(file, *account, session) {
					graph = rolesGraphMLForAccounts(file)
				}
			} else if sessionHasRoleAdmin(session) {
				graph = rolesGraphMLForAccounts(file)
			}
		}
	}
	session.SetParamByName("__xmysql_roles_graphml", graph)
}

func boolishToInt(value interface{}) int64 {
	switch v := value.(type) {
	case int64:
		if v != 0 {
			return 1
		}
		return 0
	case int:
		if v != 0 {
			return 1
		}
		return 0
	case bool:
		if v {
			return 1
		}
		return 0
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "1", "on", "true", "enabled":
			return 1
		default:
			return 0
		}
	case nil:
		return 0
	default:
		return 0
	}
}

func (e *XMySQLExecutor) executeViewDDL(ctx *ExecutionContext, query, databaseName string) bool {
	trimmedQuery := strings.TrimSpace(strings.TrimSuffix(query, ";"))
	lower := strings.ToLower(trimmedQuery)
	isCreateView, isAlterView := false, false
	parsedView := (*sqlparser.ViewStatement)(nil)
	if parsed, parseErr := sqlparser.ParseForExecution(trimmedQuery); parseErr == nil {
		if staged, ok := parsed.AST.(*sqlparser.ViewStatement); ok && staged.Definition != nil && staged.Kind != "drop" {
			parsedView = staged
			isCreateView = strings.EqualFold(staged.Kind, "create")
			isAlterView = strings.EqualFold(staged.Kind, "alter")
		}
	}
	if parsedView != nil {
		isCreateView = strings.EqualFold(parsedView.Kind, "create")
		isAlterView = strings.EqualFold(parsedView.Kind, "alter")
	}
	if !isCreateView && !isAlterView && !strings.HasPrefix(lower, "drop view ") {
		return false
	}
	if err := e.prepareDDLImplicitCommit(ctx.Session); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	if strings.HasPrefix(lower, "drop view ") {
		targets, ifExists, _, err := parseDropViewTargets(trimmedQuery, databaseName)
		if err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
			return true
		}
		viewLocks := make([]string, 0, len(targets))
		for _, target := range targets {
			viewLocks = append(viewLocks, strings.ToLower(strings.TrimSpace(target.databaseName))+"."+strings.ToLower(strings.TrimSpace(target.tableName)))
		}
		releaseViewLocks, lockErr := e.acquireDDLTableLocks(ctx, ctx.Session, viewLocks)
		if lockErr != nil {
			ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_DDL}
			return true
		}
		defer releaseViewLocks()
		present := make([]dropTableTarget, 0, len(targets))
		for _, target := range targets {
			path := filepath.Join(e.getDataDir(), target.databaseName, target.tableName+".view.json")
			if _, statErr := e.metadataFileSystem().Stat(path); statErr != nil {
				if os.IsNotExist(statErr) && ifExists {
					continue
				}
				if os.IsNotExist(statErr) {
					statErr = fmt.Errorf("view '%s.%s' does not exist", target.databaseName, target.tableName)
				}
				ctx.Results <- &Result{Err: statErr, ResultType: common.RESULT_TYPE_DDL}
				return true
			}
			present = append(present, target)
		}
		for _, target := range present {
			if err := e.checkTablePrivilege(ctx, target.databaseName, target.tableName, "DROP"); err != nil {
				ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
				return true
			}
		}
		for _, target := range present {
			path := filepath.Join(e.getDataDir(), target.databaseName, target.tableName+".view.json")
			if err := e.metadataFileSystem().Remove(path); err != nil && !os.IsNotExist(err) {
				ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
				return true
			}
		}
		ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("%d view(s) dropped", len(present))}
		return true
	}
	isAlter := isAlterView
	isCreateOrReplace := false
	structuredView := parsedView
	var definition string
	schemaName, viewName := databaseName, ""
	if structuredView != nil {
		isAlter = strings.EqualFold(structuredView.Kind, "alter")
		isCreateOrReplace = structuredView.OrReplace
		schemaName, viewName = databaseName, structuredView.Name.Name.String()
		if structuredView.Name.Qualifier.String() != "" {
			schemaName = structuredView.Name.Qualifier.String()
		}
		definition = strings.TrimSpace(sqlparser.String(structuredView.Definition))
		applyViewOutputColumnAliases(structuredView.Definition, structuredView.Columns)
		definition = strings.TrimSpace(sqlparser.String(structuredView.Definition))
	}
	if ctx != nil && ctx.Parsed != nil {
		if staged, ok := ctx.Parsed.AST.(*sqlparser.ViewStatement); ok && staged.Definition != nil && staged.Kind != "drop" {
			structuredView = staged
			isAlter = strings.EqualFold(staged.Kind, "alter")
			isCreateOrReplace = staged.OrReplace
			schemaName, viewName = databaseName, staged.Name.Name.String()
			if staged.Name.Qualifier.String() != "" {
				schemaName = staged.Name.Qualifier.String()
			}
			definition = strings.TrimSpace(sqlparser.String(staged.Definition))
			applyViewOutputColumnAliases(staged.Definition, staged.Columns)
			definition = strings.TrimSpace(sqlparser.String(staged.Definition))
		}
	}
	if structuredView == nil {
		ctx.Results <- &Result{Err: fmt.Errorf("%s VIEW requires an AST AS SELECT definition", map[bool]string{true: "ALTER", false: "CREATE"}[isAlter]), ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	sourceTables, sourceErr := e.collectViewSourceTables(schemaName, viewName, definition)
	if sourceErr != nil {
		ctx.Results <- &Result{Err: sourceErr, ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	viewLock := strings.ToLower(strings.TrimSpace(schemaName)) + "." + strings.ToLower(strings.TrimSpace(viewName))
	releaseViewLock, lockErr := e.acquireDDLTableLocks(ctx, ctx.Session, []string{viewLock})
	if lockErr != nil {
		ctx.Results <- &Result{Err: tableLockWaitError(lockErr), ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	defer releaseViewLock()
	if len(sourceTables) > 0 {
		// CREATE/ALTER VIEW reads every referenced object while validating and
		// persisting the definition. Keep shared metadata leases on the full
		// nested dependency set so a concurrent DROP/ALTER of a base table
		// cannot race past a view definition that depends on it.
		syntheticQuery := "select * from " + strings.Join(sourceTables, " join ")
		releaseSourceLocks, sourceLockErr := e.acquireStatementTableLocks(ctx, ctx.Session, syntheticQuery, schemaName)
		if sourceLockErr != nil {
			ctx.Results <- &Result{Err: tableLockWaitError(sourceLockErr), ResultType: common.RESULT_TYPE_DDL}
			return true
		}
		defer releaseSourceLocks()
	}
	checkOption := ""
	if structuredView != nil {
		checkOption = structuredView.CheckOption
	}
	if schemaName == "" {
		ctx.Results <- &Result{Err: fmt.Errorf("no database selected"), ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	if err := e.checkViewDefinerClausePrivilege(ctx, trimmedQuery); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	if isAlter {
		if err := e.checkDatabasePrivilege(ctx, schemaName, "CREATE VIEW"); err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
			return true
		}
		if err := e.checkTablePrivilege(ctx, schemaName, viewName, "DROP"); err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
			return true
		}
	} else if err := e.checkDatabasePrivilege(ctx, schemaName, "CREATE VIEW"); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
		return true
	} else if isCreateOrReplace {
		if err := e.checkTablePrivilege(ctx, schemaName, viewName, "DROP"); err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
			return true
		}
	}
	if err := e.validateViewDefinitionSources(ctx, schemaName, viewName, definition); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	dir := filepath.Join(e.getDataDir(), schemaName)
	viewPath := filepath.Join(dir, viewName+".view.json")
	if isAlter {
		if _, err := e.metadataFileSystem().Stat(viewPath); err != nil {
			if os.IsNotExist(err) {
				err = fmt.Errorf("view '%s.%s' does not exist", schemaName, viewName)
			}
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
			return true
		}
		if err := e.checkViewDefinerPrivilege(ctx, viewPath); err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
			return true
		}
	} else {
		if tableExists, err := e.checkTableExists(schemaName, viewName); err != nil {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
			return true
		} else if tableExists {
			ctx.Results <- &Result{Err: fmt.Errorf("table '%s.%s' already exists", schemaName, viewName), ResultType: common.RESULT_TYPE_DDL}
			return true
		}
		if _, err := e.metadataFileSystem().Stat(viewPath); err == nil && !isCreateOrReplace {
			ctx.Results <- &Result{Err: fmt.Errorf("view '%s.%s' already exists", schemaName, viewName), ResultType: common.RESULT_TYPE_DDL}
			return true
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
			return true
		}
	}
	if err := e.metadataFileSystem().MkdirAll(dir, 0755); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	_, _, characterSetClient, collationConnection := storedObjectSessionMetadata(ctx.Session)
	viewInfo := map[string]interface{}{"view_name": viewName, "definition": definition, "schema": schemaName, "created_at": time.Now().UTC().Format(time.RFC3339), "character_set_client": characterSetClient, "collation_connection": collationConnection}
	if structuredView != nil {
		if len(structuredView.Columns) > 0 {
			viewInfo["columns"] = append([]string(nil), structuredView.Columns...)
		}
		if structuredView.Algorithm != "" {
			viewInfo["algorithm"] = strings.ToUpper(structuredView.Algorithm)
		}
		if structuredView.Definer.User != "" {
			viewInfo["definer"] = structuredView.Definer.User + "@" + structuredView.Definer.Host
		}
		if structuredView.Security != "" {
			viewInfo["sql_security"] = strings.ToUpper(structuredView.Security)
		}
	}
	if checkOption != "" {
		viewInfo["check_option"] = checkOption
	}
	data, err := json.MarshalIndent(viewInfo, "", "  ")
	if err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	if err := e.metadataRepo().WriteFileAtomic(viewPath, data); err != nil {
		ctx.Results <- &Result{Err: err, ResultType: common.RESULT_TYPE_DDL}
		return true
	}
	action := "created"
	if isAlter {
		action = "altered"
	}
	ctx.Results <- &Result{ResultType: common.RESULT_TYPE_DDL, Message: fmt.Sprintf("View '%s' %s", viewName, action)}
	return true
}
