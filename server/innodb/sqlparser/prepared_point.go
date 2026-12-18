package sqlparser

// PreparedPoint is a private, immutable parse of a single integer-key
// SELECT. Each binding gets fresh columns, expressions and literal bytes.
type PreparedPoint struct{ template *Select }

const BoundPointSessionKey = "xmysql_internal_bound_point"

type BoundPoint struct {
	SQL    string
	Select *Select
}

func CompilePoint(sql string) *PreparedPoint {
	ast, err := Parse(sql)
	s, ok := ast.(*Select)
	if err != nil || !ok || len(s.From) != 1 || s.Where == nil || len(s.Comments)+len(s.OrderBy)+len(s.Windows)+len(s.GroupBy) > 0 || s.Limit != nil || s.Having != nil || s.Hints != "" || s.Cache != "" || s.Distinct != "" {
		return nil
	}
	table, ok := s.From[0].(*AliasedTableExpr)
	if !ok || table.Hints != nil || len(table.Partitions) > 0 {
		return nil
	}
	if _, ok := table.Expr.(TableName); !ok {
		return nil
	}
	cmp, ok := s.Where.Expr.(*ComparisonExpr)
	if !ok || cmp.Operator != "=" || cmp.Escape != nil {
		return nil
	}
	if _, ok := cmp.Left.(*ColName); !ok {
		return nil
	}
	v, ok := cmp.Right.(*SQLVal)
	if !ok || v.Type != ValArg {
		return nil
	}
	for _, x := range s.SelectExprs {
		a, ok := x.(*AliasedExpr)
		if !ok {
			return nil
		}
		if _, ok := a.Expr.(*ColName); !ok {
			return nil
		}
	}
	return &PreparedPoint{template: s}
}
func (p *PreparedPoint) BindDigits(query, digits string) *BoundPoint {
	if p == nil || len(digits) == 0 || len(digits) > 20 {
		return nil
	}
	for i := range digits {
		if digits[i] < '0' || digits[i] > '9' {
			return nil
		}
	}
	s := *p.template
	from := *s.From[0].(*AliasedTableExpr)
	s.From = TableExprs{&from}
	s.SelectExprs = make(SelectExprs, len(p.template.SelectExprs))
	for i, x := range p.template.SelectExprs {
		a := *x.(*AliasedExpr)
		c := *a.Expr.(*ColName)
		a.Expr = &c
		s.SelectExprs[i] = &a
	}
	w := *s.Where
	cmp := *w.Expr.(*ComparisonExpr)
	left := *cmp.Left.(*ColName)
	cmp.Left = &left
	cmp.Right = NewIntVal([]byte(digits))
	w.Expr = &cmp
	s.Where = &w
	return &BoundPoint{query, &s}
}
