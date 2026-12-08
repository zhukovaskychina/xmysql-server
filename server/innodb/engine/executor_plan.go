package engine

import (
	"context"
	"fmt"
	"github.com/zhukovaskychina/xmysql-server/logger"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/plan"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/sqlparser"
	"strings"
)

// buildExecutorTree 从物理计划构建VolcanoExecutor
func (e *XMySQLExecutor) buildExecutorTree(ctx context.Context, physicalPlan plan.PhysicalPlan) (*VolcanoExecutor, error) {
	// 验证管理器实例有效性
	var tableManager *manager.TableManager
	var bufferPoolManager *manager.OptimizedBufferPoolManager
	var storageManager *manager.StorageManager
	var indexManager *manager.IndexManager

	// 类型断言获取管理器
	if e.tableManager != nil {
		if tm, ok := e.tableManager.(*manager.TableManager); ok {
			tableManager = tm
		}
	}
	if e.bufferPoolManager != nil {
		if bpm, ok := e.bufferPoolManager.(*manager.OptimizedBufferPoolManager); ok {
			bufferPoolManager = bpm
		}
	}
	storageManager = e.storageManager
	indexManager = e.indexManager

	// 验证必需的管理器
	if tableManager == nil {
		return nil, NewExecutionErrorWithCause(
			"engine",
			"build-executor-tree",
			ExecutionErrorCodeMetadataMissing,
			"",
			"",
			"",
			0,
			fmt.Errorf("tableManager is nil"),
			"cannot build executor tree",
		)
	}
	if bufferPoolManager == nil {
		return nil, NewExecutionErrorWithCause(
			"engine",
			"build-executor-tree",
			ExecutionErrorCodeStorageMissing,
			"",
			"",
			"",
			0,
			fmt.Errorf("bufferPoolManager is nil"),
			"cannot build executor tree",
		)
	}

	// 创建VolcanoExecutor实例
	volcanoExec := NewVolcanoExecutor(
		tableManager,
		bufferPoolManager,
		storageManager,
		indexManager,
	)

	// 构建算子树
	if err := volcanoExec.BuildFromPhysicalPlan(ctx, physicalPlan); err != nil {
		return nil, newExecutorErrorf(
			"build-executor-tree",
			ExecutionErrorCodeUnknown,
			"",
			"",
			"",
			err,
			"failed to build operator tree",
		)
	}

	return volcanoExec, nil
}

// generateLogicalPlan 从SQL生成逻辑计划
func (e *XMySQLExecutor) generateLogicalPlan(stmt *sqlparser.Select, databaseName string) (plan.LogicalPlan, error) {
	if stmt == nil {
		return nil, NewExecutionErrorWithCause(
			"engine",
			"generate-logical-plan",
			ExecutionErrorCodeValidation,
			"",
			"",
			"",
			0,
			fmt.Errorf("select statement is nil"),
			"logical plan generation failed",
		)
	}

	// 简化回退：优先返回最小可执行的表扫描计划
	tableName := ""
	if stmt.From != nil && len(stmt.From) > 0 {
		if expr, ok := stmt.From[0].(*sqlparser.AliasedTableExpr); ok {
			if tableExpr, ok := expr.Expr.(sqlparser.TableName); ok {
				tableName = tableExpr.Name.String()
			}
		}
	}
	if tableName == "" {
		tableName = "unknown"
	}

	return &plan.LogicalTableScan{
		BaseLogicalPlan: plan.BaseLogicalPlan{},
		Table: &metadata.Table{
			Name: tableName,
		},
	}, nil
}

type showLogicalPlan struct {
	plan.BaseLogicalPlan
	showType string
}

func (s *showLogicalPlan) String() string {
	if s == nil {
		return "SHOW"
	}
	return fmt.Sprintf("SHOW %s", strings.ToUpper(s.showType))
}

// optimizeToPhysicalPlan 逻辑计划优化为物理计划
func (e *XMySQLExecutor) optimizeToPhysicalPlan(logicalPlan plan.LogicalPlan) (plan.PhysicalPlan, error) {
	if err := e.ensureOptimizerCostModelLoaded(); err != nil {
		return nil, newExecutorErrorf("load-optimizer-costs", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to load optimizer cost model")
	}
	// 获取优化器管理器
	var optimizerManager *manager.OptimizerManager
	if e.optimizerManager != nil {
		if om, ok := e.optimizerManager.(*manager.OptimizerManager); ok {
			optimizerManager = om
		}
	}

	if optimizerManager == nil {
		return nil, NewExecutionErrorWithCause(
			"engine",
			"optimize-physical-plan",
			ExecutionErrorCodeOptimizer,
			"",
			"",
			"",
			0,
			fmt.Errorf("optimizerManager is nil"),
			"cannot optimize to physical plan",
		)
	}

	logger.Debugf("🔧 开始物理计划优化...")

	// 使用优化器管理器生成物理计划
	physicalPlan, err := e.generatePhysicalPlan(logicalPlan, optimizerManager)
	if err != nil {
		return nil, newExecutorErrorf("optimize-physical-plan", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to generate physical plan")
	}

	logger.Debugf("✅ 物理计划优化完成")
	return physicalPlan, nil
}

// generatePhysicalPlan 生成物理计划
func (e *XMySQLExecutor) generatePhysicalPlan(logicalPlan plan.LogicalPlan, optimizerManager *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	if logicalPlan == nil {
		return nil, fmt.Errorf("cannot generate physical plan from nil logical plan")
	}

	// 根据逻辑计划类型生成对应的物理计划
	switch lp := logicalPlan.(type) {
	case *plan.LogicalTableScan:
		return e.generatePhysicalTableScan(lp, optimizerManager)

	case *plan.LogicalIndexScan:
		return e.generatePhysicalIndexScan(lp, optimizerManager)

	case *plan.LogicalJoin:
		return e.generatePhysicalJoin(lp, optimizerManager)

	case *plan.LogicalAggregation:
		return e.generatePhysicalAggregation(lp, optimizerManager)

	case *plan.LogicalProjection:
		return e.generatePhysicalProjection(lp, optimizerManager)

	case *plan.LogicalSelection:
		return e.generatePhysicalSelection(lp, optimizerManager)

	default:
		// Keep all supported logical nodes on the same conversion path and make
		// genuinely unknown nodes fail explicitly. Returning an empty table scan
		// here would silently change the query result.
		physical := plan.ConvertToPhysicalPlan(logicalPlan)
		if physical == nil {
			return nil, fmt.Errorf("unsupported logical plan type: %T", logicalPlan)
		}
		return physical, nil
	}
}

// generatePhysicalTableScan 生成物理表扫描计划
func (e *XMySQLExecutor) generatePhysicalTableScan(lp *plan.LogicalTableScan, om *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	logger.Debugf("生成物理表扫描计划: table=%s", lp.Table.Name)

	physical := &plan.PhysicalTableScan{
		BasePhysicalPlan: plan.BasePhysicalPlan{},
		Table:            lp.Table,
		RequiredColumns:  plan.RequiredColumnNames(lp.Table, lp.Schema()),
	}
	physical.SetSchema(lp.Schema())
	return physical, nil
}

// generatePhysicalIndexScan 生成物理索引扫描计划
func (e *XMySQLExecutor) generatePhysicalIndexScan(lp *plan.LogicalIndexScan, om *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	logger.Debugf("生成物理索引扫描计划: table=%s, index=%s", lp.Table.Name, lp.Index.Name)

	// 将plan.Index转换为metadata.Index
	metadataIndex := &metadata.Index{
		Name:     lp.Index.Name,
		Columns:  lp.Index.Columns,
		IsUnique: lp.Index.Unique,
	}

	physical := &plan.PhysicalIndexScan{
		BasePhysicalPlan: plan.BasePhysicalPlan{},
		Table:            lp.Table,
		Index:            metadataIndex,
		RequiredColumns:  plan.RequiredColumnNames(lp.Table, lp.Schema()),
	}
	physical.SetSchema(lp.Schema())
	return physical, nil
}

// generatePhysicalJoin 生成物理连接计划
func (e *XMySQLExecutor) generatePhysicalJoin(lp *plan.LogicalJoin, om *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	logger.Debugf("生成物理连接计划: type=%s", lp.JoinType)

	// 递归生成左右子计划
	children := lp.Children()
	if len(children) < 2 {
		return nil, NewExecutionErrorWithCause("engine", "generate-physical-plan", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("join plan needs at least 2 children"), "join plan invalid")
	}

	leftPlan, err := e.generatePhysicalPlan(children[0], om)
	if err != nil {
		return nil, newExecutorErrorf("generate-physical-plan", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to generate left plan")
	}

	rightPlan, err := e.generatePhysicalPlan(children[1], om)
	if err != nil {
		return nil, newExecutorErrorf("generate-physical-plan", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to generate right plan")
	}

	// 选择连接算法（Hash Join, Nested Loop Join, Sort-Merge Join）
	joinAlgorithm := e.chooseJoinAlgorithm(lp, leftPlan, rightPlan, om)

	switch joinAlgorithm {
	case "hash":
		physical := &plan.PhysicalHashJoin{
			BasePhysicalPlan: plan.BasePhysicalPlan{},
			JoinType:         lp.JoinType,
			Conditions:       lp.Conditions,
			LeftSchema:       lp.LeftSchema,
			RightSchema:      lp.RightSchema,
		}
		physical.SetChildren([]plan.PhysicalPlan{leftPlan, rightPlan})
		return physical, nil

	case "merge":
		physical := &plan.PhysicalMergeJoin{
			BasePhysicalPlan: plan.BasePhysicalPlan{},
			JoinType:         lp.JoinType,
			Conditions:       lp.Conditions,
			LeftSchema:       lp.LeftSchema,
			RightSchema:      lp.RightSchema,
		}
		physical.SetChildren([]plan.PhysicalPlan{leftPlan, rightPlan})
		return physical, nil

	default:
		// 默认使用Hash Join
		physical := &plan.PhysicalHashJoin{
			BasePhysicalPlan: plan.BasePhysicalPlan{},
			JoinType:         lp.JoinType,
			Conditions:       lp.Conditions,
			LeftSchema:       lp.LeftSchema,
			RightSchema:      lp.RightSchema,
		}
		physical.SetChildren([]plan.PhysicalPlan{leftPlan, rightPlan})
		return physical, nil
	}
}

// generatePhysicalAggregation 生成物理聚合计划
func (e *XMySQLExecutor) generatePhysicalAggregation(lp *plan.LogicalAggregation, om *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	logger.Debugf("生成物理聚合计划")

	// 递归生成子计划
	children := lp.Children()
	if len(children) == 0 {
		return nil, NewExecutionErrorWithCause("engine", "generate-physical-plan", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("aggregation plan has no child"), "aggregation plan has no child")
	}

	childPlan, err := e.generatePhysicalPlan(children[0], om)
	if err != nil {
		return nil, newExecutorErrorf("generate-physical-plan", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to generate child plan")
	}

	// 选择聚合算法（Hash Aggregate, Sort Aggregate）
	aggAlgorithm := e.chooseAggregateAlgorithm(lp, childPlan, om)

	switch aggAlgorithm {
	case "hash":
		physical := &plan.PhysicalHashAgg{
			BasePhysicalPlan: plan.BasePhysicalPlan{},
			GroupByItems:     lp.GroupByItems,
			AggFuncs:         lp.AggFuncs,
		}
		physical.SetChildren([]plan.PhysicalPlan{childPlan})
		return physical, nil

	case "stream":
		physical := &plan.PhysicalStreamAgg{
			BasePhysicalPlan: plan.BasePhysicalPlan{},
			GroupByItems:     lp.GroupByItems,
			AggFuncs:         lp.AggFuncs,
		}
		physical.SetChildren([]plan.PhysicalPlan{childPlan})
		return physical, nil

	default:
		// 默认使用Hash Aggregate
		physical := &plan.PhysicalHashAgg{
			BasePhysicalPlan: plan.BasePhysicalPlan{},
			GroupByItems:     lp.GroupByItems,
			AggFuncs:         lp.AggFuncs,
		}
		physical.SetChildren([]plan.PhysicalPlan{childPlan})
		return physical, nil
	}
}

// generatePhysicalProjection 生成物理投影计划
func (e *XMySQLExecutor) generatePhysicalProjection(lp *plan.LogicalProjection, om *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	logger.Debugf("生成物理投影计划")

	// 递归生成子计划
	children := lp.Children()
	if len(children) == 0 {
		return nil, NewExecutionErrorWithCause("engine", "generate-physical-plan", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("projection plan has no child"), "projection plan has no child")
	}

	childPlan, err := e.generatePhysicalPlan(children[0], om)
	if err != nil {
		return nil, newExecutorErrorf("generate-physical-plan", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to generate child plan")
	}

	physical := &plan.PhysicalProjection{
		BasePhysicalPlan: plan.BasePhysicalPlan{},
		Exprs:            lp.Exprs,
		OutputNames:      lp.OutputNames,
		Distinct:         lp.Distinct,
		OrderBy:          lp.OrderBy,
		Offset:           lp.Offset,
		Limit:            lp.Limit,
		HasLimit:         lp.HasLimit,
	}
	physical.SetChildren([]plan.PhysicalPlan{childPlan})
	return physical, nil
}

// generatePhysicalSelection 生成物理选择计划
func (e *XMySQLExecutor) generatePhysicalSelection(lp *plan.LogicalSelection, om *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	logger.Debugf("生成物理选择计划")

	// 递归生成子计划
	children := lp.Children()
	if len(children) == 0 {
		return nil, NewExecutionErrorWithCause("engine", "generate-physical-plan", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("selection plan has no child"), "selection plan has no child")
	}

	childPlan, err := e.generatePhysicalPlan(children[0], om)
	if err != nil {
		return nil, newExecutorErrorf("generate-physical-plan", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to generate child plan")
	}

	physical := &plan.PhysicalSelection{
		BasePhysicalPlan: plan.BasePhysicalPlan{},
		Conditions:       lp.Conditions,
	}
	physical.SetChildren([]plan.PhysicalPlan{childPlan})
	return physical, nil
}

// generatePhysicalSort 生成物理排序计划
func (e *XMySQLExecutor) generatePhysicalSort(lp *plan.BaseLogicalPlan, om *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	logger.Debugf("生成物理排序计划")

	// 递归生成子计划
	children := lp.Children()
	if len(children) == 0 {
		return nil, NewExecutionErrorWithCause("engine", "generate-physical-plan", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("sort plan has no child"), "sort plan has no child")
	}

	childPlan, err := e.generatePhysicalPlan(children[0], om)
	if err != nil {
		return nil, newExecutorErrorf("generate-physical-plan", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to generate child plan")
	}

	physical := &plan.PhysicalSort{
		BasePhysicalPlan: plan.BasePhysicalPlan{},
		ByItems:          []plan.ByItem{}, // 简化：空排序项
	}
	physical.SetChildren([]plan.PhysicalPlan{childPlan})
	return physical, nil
}

// generatePhysicalLimit 生成物理限制计划
func (e *XMySQLExecutor) generatePhysicalLimit(lp *plan.BaseLogicalPlan, om *manager.OptimizerManager) (plan.PhysicalPlan, error) {
	logger.Debugf("生成物理限制计划")

	// 递归生成子计划
	children := lp.Children()
	if len(children) == 0 {
		return nil, NewExecutionErrorWithCause("engine", "generate-physical-plan", ExecutionErrorCodeValidation, "", "", "", 0,
			fmt.Errorf("limit plan has no child"), "limit plan has no child")
	}

	childPlan, err := e.generatePhysicalPlan(children[0], om)
	if err != nil {
		return nil, newExecutorErrorf("generate-physical-plan", ExecutionErrorCodeOptimizer, "", "", "", err, "failed to generate child plan")
	}

	// 简化：直接返回子计划，limit逻辑在执行时处理
	return childPlan, nil
}

// chooseJoinAlgorithm 选择连接算法
func (e *XMySQLExecutor) chooseJoinAlgorithm(lp *plan.LogicalJoin, leftPlan, rightPlan plan.PhysicalPlan, om *manager.OptimizerManager) string {
	// 简化实现：基于表大小选择算法
	// 实际应该使用代价估算

	// 如果有等值连接条件，优先使用Hash Join
	if e.hasEquiJoinCondition(lp.Conditions) {
		return "hash"
	}

	// 否则使用Nested Loop Join
	return "nested_loop"
}

// chooseAggregateAlgorithm 选择聚合算法
func (e *XMySQLExecutor) chooseAggregateAlgorithm(lp *plan.LogicalAggregation, childPlan plan.PhysicalPlan, om *manager.OptimizerManager) string {
	// 简化实现：默认使用Hash Aggregate
	// 实际应该使用代价估算

	// 如果有GROUP BY，使用Hash Aggregate
	if len(lp.GroupByItems) > 0 {
		return "hash"
	}

	// 否则使用Stream Aggregate
	return "stream"
}

// hasEquiJoinCondition 检查是否有等值连接条件
func (e *XMySQLExecutor) hasEquiJoinCondition(conditions []plan.Expression) bool {
	for _, cond := range conditions {
		if e.hasEquiCondition(cond) {
			return true
		}
	}
	return false
}

func (e *XMySQLExecutor) hasEquiCondition(expr plan.Expression) bool {
	if expr == nil {
		return false
	}

	switch v := expr.(type) {
	case *plan.BinaryOperation:
		if v.Op == plan.OpEQ || v.Operator == "=" {
			return true
		}
		return e.hasEquiCondition(v.Left) || e.hasEquiCondition(v.Right)

	case *plan.Function:
		for _, arg := range v.Args() {
			if e.hasEquiCondition(arg) {
				return true
			}
		}
		return false

	case *plan.InExpression:
		return e.hasEquiCondition(v.Column)

	case *plan.BetweenExpression:
		return e.hasEquiCondition(v.Column)

	case *plan.LikeExpression:
		return e.hasEquiCondition(v.Column)

	case *plan.IsNullExpression:
		return e.hasEquiCondition(v.Column)

	default:
		return e.hasOrTraverseChildren(expr)
	}
}

func (e *XMySQLExecutor) hasOrTraverseChildren(expr plan.Expression) bool {
	if expr == nil {
		return false
	}
	for _, child := range expr.Children() {
		if e.hasEquiCondition(child) {
			return true
		}
	}
	return false
}
