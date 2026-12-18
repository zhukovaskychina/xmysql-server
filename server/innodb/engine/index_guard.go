package engine

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/zhukovaskychina/xmysql-server/server"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

type intBounds struct{ lo, hi int64 }

var unbounded = intBounds{math.MinInt64, math.MaxInt64}

func lockInteger(expr sqlparser.Expr) (int64, bool) {
	switch p := expr.(type) {
	case *sqlparser.SQLVal:
		if p.Type == sqlparser.IntVal {
			v, err := strconv.ParseInt(string(p.Val), 10, 64)
			return v, err == nil
		}
	case *sqlparser.UnaryExpr:
		if p.Operator == sqlparser.UMinusStr || p.Operator == sqlparser.UPlusStr {
			v, err := strconv.ParseInt(sqlparser.String(p), 10, 64)
			return v, err == nil
		}
	}
	return 0, false
}

// Only derive bounds implied by every match. OR and expressions that need
// conversion or collation stay unconstrained.
func predicateBounds(where *sqlparser.Where) map[string]intBounds {
	bounds := make(map[string]intBounds)
	add := func(left sqlparser.Expr, op string, right sqlparser.Expr) {
		name, ok := left.(*sqlparser.ColName)
		if !ok {
			name, ok = right.(*sqlparser.ColName)
			if !ok {
				return
			}
			right = left
			switch op {
			case ">":
				op = "<"
			case "<":
				op = ">"
			case ">=":
				op = "<="
			case "<=":
				op = ">="
			}
		}
		n, ok := lockInteger(right)
		if !ok {
			return
		}
		key := strings.ToLower(name.Name.String())
		b, ok := bounds[key]
		if !ok {
			b = unbounded
		}
		switch op {
		case "=":
			b.lo = max(n, b.lo)
			b.hi = min(n, b.hi)
		case ">=":
			b.lo = max(n, b.lo)
		case "<=":
			b.hi = min(n, b.hi)
		case ">":
			if n < math.MaxInt64 {
				b.lo = max(n+1, b.lo)
			}
		case "<":
			if n > math.MinInt64 {
				b.hi = min(n-1, b.hi)
			}
		default:
			return
		}
		bounds[key] = b
	}
	var visit func(sqlparser.Expr)
	visit = func(expr sqlparser.Expr) {
		switch p := expr.(type) {
		case *sqlparser.AndExpr:
			visit(p.Left)
			visit(p.Right)
		case *sqlparser.ParenExpr:
			visit(p.Expr)
		case *sqlparser.ComparisonExpr:
			add(p.Left, p.Operator, p.Right)
		case *sqlparser.RangeCond:
			if p.Operator == sqlparser.BetweenStr {
				add(p.Left, ">=", p.From)
				add(p.Left, "<=", p.To)
			}
		}
	}
	if where != nil {
		visit(where.Expr)
	}
	return bounds
}

func integralKey(meta *metadata.TableMeta, name string) bool {
	c := findColumnMeta(meta, name)
	if c == nil {
		return false
	}
	switch strings.ToUpper(string(c.Type)) {
	case "INT", "INTEGER", "TINYINT", "SMALLINT", "MEDIUMINT", "BIGINT":
		return true
	}
	return false
}

// Match the same leading integer columns on the read and write paths.
// Fold case to keep .frm and dictionary names in one lock namespace.
func tupleIndexes(meta *metadata.TableMeta) []metadata.IndexMeta {
	var out []metadata.IndexMeta
	add := func(name string, cols []string) {
		n := 0
		for n < len(cols) && integralKey(meta, cols[n]) {
			n++
		}
		if n > 0 {
			out = append(out, metadata.IndexMeta{Name: name, Columns: cols[:n]})
		}
	}
	if pk := effectivePrimaryKeyColumns(meta); len(pk) > 1 {
		add("PRIMARY", pk)
	}
	for _, idx := range meta.Indices {
		if idx.Name != "" && !strings.EqualFold(idx.Name, "primary") {
			add(strings.ToLower(idx.Name), idx.Columns)
		}
	}
	return out
}

// Sign-bit inversion makes byte ordering identical to signed integer order.
func appendPart(dst []byte, v int64) []byte {
	return binary.BigEndian.AppendUint64(dst, uint64(v)^(uint64(1)<<63))
}

func scanSpan(meta *metadata.TableMeta, where *sqlparser.Where) manager.KeyRange {
	best := manager.KeyRange{Low: math.MinInt64, High: math.MaxInt64}
	if where == nil {
		return best
	}
	if span, ok := stringPrimarySpan(meta, effectivePrimaryKeyColumns(meta), where); ok {
		return span
	}
	bounds := predicateBounds(where)
	score := 0
	if pk := effectivePrimaryKeyColumns(meta); len(pk) == 1 && integralKey(meta, pk[0]) {
		if b, ok := bounds[strings.ToLower(pk[0])]; ok {
			best.Low, best.High = b.lo, b.hi
			if b.lo >= b.hi {
				return best
			}
			score = 1
		}
	}
	for _, idx := range tupleIndexes(meta) {
		var low, high []byte
		rank := 0
		prefix := true
		for _, col := range idx.Columns {
			b, ok := bounds[strings.ToLower(col)]
			if !prefix || !ok {
				b = unbounded
			} else {
				rank++
				if b.lo == b.hi {
					rank++
				}
			}
			prefix = prefix && ok && b.lo == b.hi
			low = appendPart(low, b.lo)
			high = appendPart(high, b.hi)
		}
		if rank > score {
			score = rank
			best = manager.KeyRange{Index: idx.Name, Start: string(low), End: string(high)}
		}
	}
	return best
}

func mutationSpan(idx metadata.IndexMeta, row map[string]any) manager.KeyRange {
	var low, high []byte
	for _, column := range idx.Columns {
		val, _ := resolveExpressionRowValue(row, column)
		raw := fmt.Sprint(val)
		if b, ok := val.([]byte); ok {
			raw = string(b)
		}
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			// Unknown or out-of-range values cannot safely narrow the interval.
			low = appendPart(low, math.MinInt64)
			high = appendPart(high, math.MaxInt64)
		} else {
			low = appendPart(low, n)
			high = appendPart(high, n)
		}
	}
	return manager.KeyRange{Index: idx.Name, Start: string(low), End: string(high), Mutation: true}
}

func (d *StorageIntegratedDMLExecutor) guardWrite(ctx context.Context, txn any, info *manager.TableStorageInfo, meta *metadata.TableMeta, key any, row map[string]any, oldKey any, before map[string]any) error {
	table := d.transactionTableName()
	if info != nil && info.SchemaName != "" && info.TableName != "" {
		table = info.SchemaName + "." + info.TableName
	}
	point := primaryPoint(meta, key)
	point.Mutation = true
	// Writers always advertise inserts so readers in a different session
	// can use physical gap locking without changing the writer's settings.
	insert := oldKey == nil || primaryPoint(meta, oldKey) != primaryPoint(meta, key)
	if insert {
		point.Mode = manager.LOCK_MODE_INSERT_INTENTION
	}
	if err := d.guard(ctx, txn, table, point, true); err != nil {
		return err
	}
	for _, idx := range tupleIndexes(meta) {
		span := mutationSpan(idx, row)
		if insert || (before != nil && mutationSpan(idx, before) != span) {
			span.Mode = manager.LOCK_MODE_INSERT_INTENTION
		}
		if err := d.guard(ctx, txn, table, span, true); err != nil {
			return err
		}
	}
	return nil
}

var nextScanLease atomic.Uint64

type scanLease struct {
	lockRow func(any) error
	table   string
	span    manager.KeyRange
	tx      int64
	tm      *manager.TransactionManager
}

func (l scanLease) release() {
	if l.span.StatementID != 0 {
		l.tm.ReleaseScan(l.tx, l.table, l.span)
	}
}
func (l scanLease) needsRecords() bool {
	return l.span.Index != "" || l.span.StatementID != 0 || l.span.Mode == manager.LOCK_MODE_NEXT_KEY
}

func (d *StorageIntegratedDMLExecutor) guardScan(ctx context.Context, txn any, table string, meta *metadata.TableMeta, where *sqlparser.Where, write bool) (scanLease, error) {
	l := scanLease{table: table, span: scanSpan(meta, where), tm: d.txManager}
	session, _ := ctx.Value(storageTransactionSessionContextKey).(server.MySQLServerSession)
	if session != nil {
		switch transactionIsolationForMetadata(session) {
		case "READ COMMITTED", "READ UNCOMMITTED":
			l.tx = int64(extractTransactionIDFromStorageCtx(txn))
			l.span.StatementID = nextScanLease.Add(1)
		case "REPEATABLE READ", "SERIALIZABLE":
			if boolishToInt(session.GetParamByName("xmysql_next_key_locking")) == 1 && d.tableStorageManager != nil {
				return d.guardNextKey(ctx, txn, meta, l, write)
			}
		}
	}
	return l, d.guard(ctx, txn, table, l.span, write)
}

func (d *StorageIntegratedDMLExecutor) guardMatched(ctx context.Context, txn any, l scanLease, meta *metadata.TableMeta, rows []*RowUpdateInfo, write bool) error {
	if !l.needsRecords() {
		return nil
	}
	for _, row := range rows {
		key, err := d.clusteredKeyFromRowData(row.OldValues, meta, row.StorageKey)
		if err != nil {
			return err
		}
		if err = d.guard(ctx, txn, l.table, primaryPoint(meta, key), write); err != nil {
			return err
		}
	}
	return nil
}
