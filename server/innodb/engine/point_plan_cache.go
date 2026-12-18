package engine

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
)

// Point templates contain no session objects, literal values, bound pointers
// or mutable expression trees. The storage step revalidates the key against
// current metadata on every execution, even after drop/recreate.
type pointPlanKey struct {
	schema, table, column, projection, lock string
	kind                                    int
}
type pointPlanCache struct {
	frames [64]atomic.Pointer[pointFrame]
	mu     sync.RWMutex
	plans  map[pointPlanKey]manager.PlanNode
	order  [256]pointPlanKey
	next   int
}

func (c *pointPlanCache) get(k pointPlanKey) (manager.PlanNode, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	v, ok := c.plans[k]
	return v, ok
}
func (c *pointPlanCache) put(k pointPlanKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.plans == nil {
		c.plans = make(map[pointPlanKey]manager.PlanNode)
	}
	if _, ok := c.plans[k]; ok {
		return
	}
	k.schema, k.table, k.column = strings.Clone(k.schema), strings.Clone(k.table), strings.Clone(k.column)
	delete(c.plans, c.order[c.next])
	c.order[c.next] = k
	c.next = (c.next + 1) % len(c.order)
	c.plans[k] = manager.PlanNode{PlanType: manager.PLAN_TYPE_INDEX_SCAN, IndexName: "PRIMARY", TableName: k.table, RowCount: 1}
}
func (se *SelectExecutor) pointShape(stmt *sqlparser.Select) (pointPlanKey, bool) {
	var zero pointPlanKey
	if se.pointPlans == nil || !se.predicatePruningAllowed || len(stmt.From) != 1 || stmt.Where == nil || se.candidateStorageKeys != nil || stmt.Cache != "" || len(stmt.Comments) > 0 || stmt.Hints != "" || stmt.Distinct != "" || stmt.Having != nil || len(stmt.GroupBy)+len(stmt.OrderBy)+len(stmt.Windows) > 0 || stmt.Limit != nil {
		return zero, false
	}
	from, ok := stmt.From[0].(*sqlparser.AliasedTableExpr)
	if !ok || from.Hints != nil || len(from.Partitions) != 0 || !from.As.IsEmpty() {
		return zero, false
	}
	cmp, ok := stmt.Where.Expr.(*sqlparser.ComparisonExpr)
	if !ok || cmp.Operator != "=" {
		return zero, false
	}
	col, ok := cmp.Left.(*sqlparser.ColName)
	if !ok || !col.Qualifier.IsEmpty() {
		return zero, false
	}
	val, ok := cmp.Right.(*sqlparser.SQLVal)
	if !ok || (val.Type != sqlparser.IntVal && val.Type != sqlparser.StrVal) {
		return zero, false
	}
	for _, x := range stmt.SelectExprs {
		a, ok := x.(*sqlparser.AliasedExpr)
		if !ok || !a.As.IsEmpty() {
			return zero, false
		}
		if _, ok := a.Expr.(*sqlparser.ColName); !ok {
			return zero, false
		}
	}
	projection := sqlparser.String(stmt.SelectExprs)
	if len(projection)+len(se.schemaName)+len(se.tableName)+len(col.Name.String()) > 1024 {
		return zero, false
	}
	return pointPlanKey{se.schemaName, se.tableName, col.Name.String(), projection, stmt.Lock, int(val.Type)}, true
}
func (se *SelectExecutor) planSelect(ctx context.Context, stmt *sqlparser.Select) error {
	if err := se.buildLogicalPlan(ctx, stmt); err != nil {
		return err
	}
	if err := se.optimizeQuery(ctx); err != nil {
		return err
	}
	return se.generatePhysicalPlan(ctx)
}
