package engine

import (
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"reflect"
	"strconv"
	"strings"
)

// Restrict physical reads only for equalities required by every match.
// Keep evaluating WHERE after MVCC reconstruction, including on a miss.
// A missing current key may still have a visible version in undo.
func primaryProbe(meta *metadata.TableMeta, where *sqlparser.Where) map[string]struct{} {
	if meta == nil || where == nil || !predicateASTAllowsPruning(where.Expr) {
		return nil
	}
	pk := effectivePrimaryKeyColumns(meta)
	if len(pk) == 0 {
		return nil
	}
	values := map[string]any{}
	var visit func(sqlparser.Expr)
	visit = func(e sqlparser.Expr) {
		switch x := e.(type) {
		case *sqlparser.AndExpr:
			visit(x.Left)
			visit(x.Right)
		case *sqlparser.ParenExpr:
			visit(x.Expr)
		case *sqlparser.ComparisonExpr:
			if x.Operator != "=" {
				return
			}
			col, ok := x.Left.(*sqlparser.ColName)
			val := x.Right
			if !ok {
				col, ok = x.Right.(*sqlparser.ColName)
				val = x.Left
			}
			if !ok {
				return
			}
			name := strings.ToLower(col.Name.String())
			if integralKey(meta, name) {
				if n, ok := lockInteger(val); ok && n > -(1<<53) && n < 1<<53 {
					values[name] = strconv.FormatInt(n, 10)
				}
			} else if lit, ok := val.(*sqlparser.SQLVal); ok && lit.Type == sqlparser.StrVal && textLockColumn(meta, name) {
				values[name] = string(lit.Val)
			}
		}
	}
	visit(where.Expr)
	if len(pk) == 1 {
		if k, ok := values[strings.ToLower(pk[0])].(string); ok {
			return map[string]struct{}{k: {}}
		}
		return nil
	}
	k, err := buildCompositeKey(values, pk)
	if err != nil {
		return nil
	}
	return map[string]struct{}{string(k): {}}
}

// Decimal storage keys preserve numeric order within one positive width.
// Longer keys can interleave, so retain the original residual predicate.
func primaryWindow(meta *metadata.TableMeta, where *sqlparser.Where) (string, string) {
	if meta == nil || where == nil {
		return "", ""
	}
	pk := effectivePrimaryKeyColumns(meta)
	pair, ok := where.Expr.(*sqlparser.AndExpr)
	if !ok || len(pk) != 1 || !integralKey(meta, strings.ToLower(pk[0])) {
		return "", ""
	}
	bound := func(expr sqlparser.Expr, op string) string {
		c, ok := expr.(*sqlparser.ComparisonExpr)
		if !ok || c.Operator != op {
			return ""
		}
		col, ok := c.Left.(*sqlparser.ColName)
		if !ok || !strings.EqualFold(col.Name.String(), pk[0]) {
			return ""
		}
		n, ok := lockInteger(c.Right)
		if !ok || n < 1 || n >= 1<<53 {
			return ""
		}
		return strconv.FormatInt(n, 10)
	}
	lo, hi := bound(pair.Left, ">="), bound(pair.Right, "<=")
	if len(lo) != len(hi) || lo > hi {
		return "", ""
	}
	return lo, hi
}

// Changing only non-key columns cannot create a new uniqueness conflict.
func unchangedUniqueKeys(meta *metadata.TableMeta, old []map[string]any, updated []*InsertRowData) bool {
	keys := uniqueConstraintColumnSets(meta, uniqueConstraintColumns(meta))
	keys = append(keys, effectivePrimaryKeyColumns(meta))
	for i, row := range updated {
		for _, set := range keys {
			for _, col := range set {
				a, ok := lookupDMLRowValue(old[i], col)
				b, found := lookupDMLRowValue(row.ColumnValues, col)
				if !ok || !found || !reflect.DeepEqual(a, b) {
					return false
				}
			}
		}
	}
	return true
}
