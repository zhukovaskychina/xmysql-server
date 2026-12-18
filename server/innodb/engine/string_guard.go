package engine

import (
	"strings"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

func textLockColumn(meta *metadata.TableMeta, col string) bool {
	c := findColumnMeta(meta, col)
	if c == nil {
		return false
	}
	switch strings.ToUpper(string(c.Type)) {
	case "CHAR", "VARCHAR":
		return true
	}
	return false
}

// Numeric-looking text must retain its exact clustered bytes. The leading
// marker also distinguishes the empty string from an unbounded predicate.
func primaryPoint(meta *metadata.TableMeta, key any) manager.KeyRange {
	if meta != nil {
		pk := effectivePrimaryKeyColumns(meta)
		if len(pk) > 1 || len(pk) == 1 && textLockColumn(meta, pk[0]) {
			switch v := key.(type) {
			case string:
				return manager.KeyRange{Opaque: "=" + v}
			case []byte:
				return manager.KeyRange{Opaque: "=" + string(v)}
			}
			if raw, ok := storageKeyToBytes(key); ok {
				return manager.KeyRange{Opaque: "=" + string(raw)}
			}
		}
	}
	return pointSpan(key)
}

// Derive only bytewise literal comparisons implied by the conjunction.
// Strict string bounds include the endpoint conservatively.
func stringPrimarySpan(meta *metadata.TableMeta, pk []string, where *sqlparser.Where) (manager.KeyRange, bool) {
	var none manager.KeyRange
	text := false
	for _, name := range pk {
		text = text || textLockColumn(meta, name)
	}
	if !text || where == nil {
		return none, false
	}
	values := make(map[string]any)
	lo, hi := "=", ">"
	bounded := false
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
			case ">=":
				op = "<="
			case "<":
				op = ">"
			case "<=":
				op = ">="
			}
		}
		col := strings.ToLower(name.Name.String())
		if integralKey(meta, col) {
			if n, ok := lockInteger(right); ok && op == "=" && n > -(1<<53) && n < 1<<53 {
				values[col] = n
			}
			return
		}
		v, ok := right.(*sqlparser.SQLVal)
		if !ok || v.Type != sqlparser.StrVal || !textLockColumn(meta, col) {
			return
		}
		raw := string(v.Val)
		if op == "=" {
			values[col] = raw
		}
		if len(pk) != 1 || !strings.EqualFold(pk[0], col) {
			return
		}
		switch op {
		case ">=", ">":
			lo = max(lo, "="+raw)
		case "<=", "<":
			hi = min(hi, "="+raw)
		default:
			return
		}
		bounded = true
	}
	var visit func(sqlparser.Expr)
	visit = func(expr sqlparser.Expr) {
		switch x := expr.(type) {
		case *sqlparser.AndExpr:
			visit(x.Left)
			visit(x.Right)
		case *sqlparser.ParenExpr:
			visit(x.Expr)
		case *sqlparser.ComparisonExpr:
			add(x.Left, x.Operator, x.Right)
		case *sqlparser.RangeCond:
			if x.Operator == sqlparser.BetweenStr {
				add(x.Left, ">=", x.From)
				add(x.Left, "<=", x.To)
			}
		}
	}
	visit(where.Expr)
	n := 0
	for _, name := range pk {
		if _, ok := values[strings.ToLower(name)]; !ok {
			break
		}
		n++
	}
	if len(pk) == 1 {
		if n == 1 {
			return manager.KeyRange{Opaque: "=" + values[strings.ToLower(pk[0])].(string)}, true
		}
		if bounded && lo <= hi {
			return manager.KeyRange{Opaque: lo, End: hi}, true
		}
		return none, false
	}
	if n == 0 {
		return none, false
	}
	raw, err := buildCompositeKey(values, pk[:n])
	if err != nil {
		return none, false
	}
	span := manager.KeyRange{Opaque: "=" + string(raw)}
	if n < len(pk) {
		// Every extension sorts before the next byte prefix. A valid full
		// clustered key cannot equal this shorter sentinel.
		for i := len(raw) - 1; i >= 0; i-- {
			if raw[i] != 255 {
				raw[i]++
				span.End = "=" + string(raw[:i+1])
				break
			}
		}
		if span.End == "" {
			return none, false
		}
	}
	return span, true
}
