# XMySQLExecutor 行为基线（Task 1）

日期：2026-12-08
分支：`dev`
基线 commit：`ba418c400a958a763cb47f1ccaab915389c673b9`
Go 工具链：`go1.24.13 windows/amd64`（便携工具链，见 progress.md R2）
范围：`server/innodb/engine/executor.go` 解耦前的行为快照

## 1. 目的

本文件锁定 `XMySQLExecutor` 解耦（方案 B）开始前的可观测行为。后续每个任务
的通过标准是**相对本基线无新增失败**，而不是把历史失败全部修好（progress.md R5）。
特征测试 `server/innodb/engine/executor_characterization_test.go` 中的期望值
全部来自当前代码的真实输出（progress.md R6），不是按 MySQL 语义猜测的值。

## 2. 结构指标

命令：

```bash
wc -l server/innodb/engine/executor.go
grep -c '^func ' server/innodb/engine/executor.go
grep -c '^func (e \*XMySQLExecutor)' server/innodb/engine/executor.go
sed -n '64,256p' server/innodb/engine/executor.go | grep -cE '^\s+[A-Za-z_][A-Za-z0-9_]*\s'
```

结果：

| 指标 | 实测值 | 计划预期 |
|---|---|---|
| `executor.go` 行数 | 27087 | 27087 |
| 顶层函数数 | 749 | 749 |
| `*XMySQLExecutor` 方法数 | 405 | 405 |
| `XMySQLExecutor` 结构体字段数 | 186 | 186 |

四项均与计划预期一致。

## 3. 特征测试

文件：`server/innodb/engine/executor_characterization_test.go`

- `TestExecutorCharacterizationMatrix`：8 个只读查询（select / where / having /
  distinct / union / cte / subquery / limit）。
- `TestExecutorCharacterizationErrorsAndTransactions`：缺表错误、`autocommit=0`
  + `rollback` 回滚、`start transaction` + `commit` 提交。

捕获到的、与直觉不同的真实输出：

1. **having 的分组投影是二进制编码。** `select age from users group by age
   having count(*) = 1 order by age` 返回的是 8 字节大端整数，而不是文本
   `"20"/"30"`：
   - 20 → `"\x00\x00\x00\x00\x00\x00\x00\x14"`
   - 30 → `"\x00\x00\x00\x00\x00\x00\x00\x1e"`
   值本身正确，只是编码路径不同；测试按真实输出断言。
2. **`IN (SELECT ... WHERE ...)` 是既有缺陷（见第 5 节）。** brief 原始
   `subquery` 用例是 `where id in (select id from users where age = 30)`，在当前
   代码上直接报语法错误。特征矩阵改用等价的标量子查询
   `where id = (select id from users where age = 30)`，能通过并覆盖同一条
   subquery 执行路径；原始 `IN` 形式作为既有缺陷登记，不在本计划修复。
3. 简单投影（int/varchar）以文本字符串返回，例如 `"1"`、`"alice"`、`"bob"`，
   与现有 `TestP0InsertOnDuplicateKeyUpdate` 的约定一致。

## 4. 基线命令与结果

### 4.1 `go build ./...`

- 退出码：`1`
- 根因：13 个 `cmd/demo_*` / `cmd/test_*` 包报
  `runtime.main_main·f: function main is undeclared in the main package`
  （这些包没有 `func main`）。属既有构建失败，与本次改动无关。
- 失败包清单：

```
github.com/zhukovaskychina/xmysql-server/cmd/demo_architecture_separation
github.com/zhukovaskychina/xmysql-server/cmd/demo_btree
github.com/zhukovaskychina/xmysql-server/cmd/demo_btree_lock
github.com/zhukovaskychina/xmysql-server/cmd/demo_btree_table
github.com/zhukovaskychina/xmysql-server/cmd/demo_btree_user_data
github.com/zhukovaskychina/xmysql-server/cmd/demo_buffer_pool_lru
github.com/zhukovaskychina/xmysql-server/cmd/demo_buffer_pool_optimized
github.com/zhukovaskychina/xmysql-server/cmd/demo_enhanced_btree
github.com/zhukovaskychina/xmysql-server/cmd/demo_mysql_client_test
github.com/zhukovaskychina/xmysql-server/cmd/demo_storage_init
github.com/zhukovaskychina/xmysql-server/cmd/demo_system_space_manager
github.com/zhukovaskychina/xmysql-server/cmd/test_jdbc_connection
github.com/zhukovaskychina/xmysql-server/cmd/test_volcano_system_vars
```

`server/innodb/engine` 包本身构建正常（测试可编译并运行）。

### 4.2 `go test -count=1 ./server/innodb/engine`

- 命令：`"$GO" test -count=1 -json ./server/innodb/engine`
- 退出码：`1`
- 包耗时（Go 统计）：约 413.5s；命令墙钟约 423s
- 顶层测试通过 / 失败 / 跳过：**1905 / 40 / 2**
- 含子测试的通过数：2193；子测试失败数：0
- 跳过：

```
TestVolcanoExecutorBuild
TestVolcanoExecutor_BuildSelection
```

- 既有失败（40 个，顶层）：

```
TestAlterForeignKeyRejectsSetDefaultAction
TestCTEDMLInSubqueryRewritesAgainstBaseTable
TestCTESupportsUnionSetExpressionWithOuterAggregate
TestComplexSelectCoreSemantics
TestCorrelatedExistsBindsOuterRowPerEvaluation
TestCorrelatedExistsSubqueryUpdatesCompositeKeyTable
TestCorrelatedExistsSubqueryUpdatesOuterTable
TestCorrelatedExistsSupportsInnerJoinSubquery
TestCorrelatedExistsSupportsOuterJoinSource
TestCorrelatedExistsSupportsOuterPredicateAndOrder
TestCorrelatedExistsUsesUnknownForNullEqualityPerOuterRow
TestCorrelatedInSubqueryUpdatesOuterTable
TestCorrelatedNotExistsSubqueryDeletesOuterTable
TestCorrelatedNotInSubqueryDeletesOuterTable
TestCorrelatedPredicateSubqueriesRebindInAnyAndAllPerOuterRow
TestCorrelatedPredicateSubqueryPreservesOuterORSemantics
TestCorrelatedPredicateSubqueryPreservesTrailingORSemantics
TestCorrelatedPredicateSubquerySupportsOuterJoinSource
TestCorrelatedPredicateSubquerySupportsOuterPredicateAndOrder
TestCreateForeignKeyRejectsSetDefaultAction
TestExtractShowTablesWhereExprFromQuery
TestGlobalReadOnlyBlocksPersistentDDLButAllowsTemporaryAndReplicationDDL
TestInSubqueryPreservesNullThreeValuedLogic
TestInformationSchemaPrivilegesIntersectAndExceptApplyPrivilegeRows
TestMultipleCorrelatedPredicateSubqueriesCombineWithAND
TestNonRecursiveCTEUnionSupportsOuterAggregateOrderAndLimit
TestPartitionedBTreeManagerPrunesArithmeticRange
TestPartitionedBTreeManagerPrunesYearFunctionRange
TestQuantifiedSubqueriesHonorAnyAllEmptyAndNullSemantics
TestReorganizePartitionSupportsMultipleAndListPartitions
TestResolveShowWhereExpr
TestSelectExecutorDeterminesStorageProjectionWithPredicateDependencies
TestShowCharacterSetAndCollationReturnMetadataShape
TestShowColumnsFiltersViewMetadata
TestShowIndexWaitsForExplicitTableMetadataLock
TestShowRoutineStatusRequiresShowRoutinePrivilege
TestShowRoutineStatusReturnsProcedureAndFunctionMetadata
TestShowRoutineStatusWaitsForExplicitMetadataLock
TestShowTableStatusReturnsMySQLMetadataShape
TestXMySQLExecutor_ShowOpenTablesReturnsVisibleTablesAndSupportsLike
```

失败集中在子查询/相关子查询、CTE 集合运算、SHOW 元数据形状与权限、外键
`SET DEFAULT`、分区裁剪等既有语义缺口；与 Task 1 新增的特征测试无关。

### 4.3 `go test -count=1 ./server/innodb/engine -run 'TestP0|TestCompatibility|TestTransaction|TestPerformanceSchema'`

- 命令：`"$GO" test -count=1 -json ./server/innodb/engine -run 'TestP0|TestCompatibility|TestTransaction|TestPerformanceSchema'`
- 退出码：`0`
- 包耗时（Go 统计）：约 94.3s；命令墙钟约 97s
- 顶层通过 / 失败 / 跳过：**354 / 0 / 0**（含子测试通过数 377）
- 既有失败名单：无（该子集全绿）

## 5. 既有缺陷登记（本计划不修复）

1. **`IN (SELECT ...)` 子查询不工作：**
   - `select name from users where id in (select id from users where age = 30)`
     → `parse error: syntax error at position N near '2'`；
   - `select id from users where id in (select id from users)`（子查询返回多行）
     → `subquery returns more than 1 row`。
   - 证据：既有测试 `TestComplexSelectCoreSemantics`、
     `TestCorrelatedPredicateSubqueriesRebindInAnyAndAllPerOuterRow` 在基线上即失败。
   - 特征矩阵因此用标量子查询形式覆盖 subquery 路径。
2. **分组投影的二进制编码：** `GROUP BY` 的分组键以 8 字节大端整数返回
   （见第 3 节）。`aggregate` / `window` 列本版矩阵有意不纳入，避免把编码差异
   误判为回归。

## 6. 基线口径

后续任务判定标准：

- 特征测试必须保持全绿；
- 相对第 4.2 / 4.3 节记录的失败集合**无新增失败**；
- 既有失败、既有构建失败均不要求在本计划内修复。
