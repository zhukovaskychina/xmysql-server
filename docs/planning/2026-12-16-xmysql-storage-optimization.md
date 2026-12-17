# XMySQL 存储与向量回表优化验证

> 本文记录第一阶段实验。内存键目录已由[持久化 B+Tree 内核](2026-12-16-xmysql-persistent-btree.md)替代。当前版本会在首次打开旧索引时转换页格式，请先阅读升级和回退说明。

对照代码为 `289e0de`。测试环境为 Windows、Go 1.27.2 windows/amd64、Intel Core i5-13500H。以下结果描述本次本地实验，不能外推到生产吞吐或百万行负载。

## 变更和边界

- 旧表的 XBTREC1 叶子按可用空间装入，页之间的键区间可能重叠。在首次索引查找或修改时，从叶子链重建有序的键、页和槽位目录，并按剩余字节维护可用页。两个目录使用 google/btree v1.1.3。热查询按键定位，批量命中按叶子顺序归并，删除压缩后重建该页的槽位。无需迁移表文件。冷启动需要读一次叶子链，目录的额外内存随键数和键长度增长。尚无持久化多层内部页、递归分裂或页级并发写入。
- 向量候选通过原始聚簇键批量取行。保留投影、溢出向量加载、WHERE 和事务可见性判断。存在待重建的事务视图、分区等不支持批量取行的管理器时保留扫描路径。较小的 WHERE 命中率仍可能导致多轮检索。
- 普通 INSERT 跳过只供 IGNORE、REPLACE 和 ON DUPLICATE KEY 使用的重复行收集。只有单整数主键且无其他唯一约束时才走快速唯一校验。多行普通 INSERT 一次保存自增高水位，先检查整批生成的键和显式键。失败的语句可能消耗序列值。自增状态使用同目录临时文件、Sync 和重命名。没有关闭日志同步。
- 叶子插入直接生成 XBTREC1 最终页，减少一次中间页刷写。写失败时不提前发布单页插入和压缩删除的结果。多页链调整尚无原子提交保证。
- 事务回滚和保存点回滚使用同一向量管理器执行逆操作。WAL 严格恢复逐条读取，缺失、断尾、CRC 错误、序号不连续或低于上次正常关闭时保存的日志序号时，索引进入 STALE，SQL 走精确路径。旧目录可读取。正常关闭时的日志序号只能作为下界，无法证明最后一次异常退出前的整条日志都已落盘。独立索引 WAL 与主表提交仍未形成跨文件原子事务。

## 基准

两个版本使用相同测试函数，顺序为旧、新、新、旧、旧、新。每个版本三次，表中取中位数。测试期间有其他回归测试运行，结果有波动。

| 指标 | 旧版 | 新版 | 口径 |
|---|---:|---:|---|
| 末页键查找 | 2,998 ns | 324.7 ns | 96 条记录，每条值 5,000 B，预热后重复命中末页 |
| 单条叶页写入 | 74.52 µs | 30.14 µs | 适配器循环插入，含存储提供者写页 |
| 单条叶页写入分配量 | 116,130 B | 34,197 B | 109 次降至 20 次分配 |
| 自增批量 INSERT | 82.14 行/秒 | 212.9 行/秒 | 单会话，每轮 5 条 SQL，每条 100 行，含解析、校验和持久化，不含 JDBC |
| HNSW LIMIT 1 查验行数 | 3 | 1 | 三行 SQL 回归用例，读取 performance_schema 的 rows_examined |

SQL 吞吐三次原始值分别为 76.86、82.14、103.8 和 212.9、197.8、213.0 行/秒。末页查找仅用于测量热路径，首次目录构建和大表常驻内存需要单独压测。

```powershell
go test ./server/innodb/manager -run '^$' -bench '^BenchmarkEnhanced(LastKey|InsertPage)$' -benchtime=1000x -benchmem -count=3
go test ./server/innodb/engine -run '^$' -bench '^BenchmarkSQLAutoIncrementBatch100$' -benchtime=5x -benchmem -count=3
go test ./server/innodb/manager ./server/innodb/vector ./server/innodb/vectorindex -count=1
go test ./server/innodb/engine -run '^Test(Vector|AutoIncrementBatch|PrimaryConstraintAvoids|TransactionRollback|RepeatableRead|ClientTransactionHides)' -count=1
```

## 回归验证

- `go build ./server/...` 通过。manager、vector、vectorindex 完整包测试通过，含 10 万条向量召回用例。
- 最终版本 147 个定向 Engine 测试通过，覆盖普通 DML、二级索引、向量候选、损坏日志、回滚、保存点和事务可见性。独立子进程在收到 COMMIT 成功后执行 os.Exit，跳过正常关闭，父进程重新打开同一数据目录，验证 SQL 最近邻和索引节点数量。未模拟断电或在提交各阶段随机终止。
- 未运行 race。当前 Windows 的 CGO_ENABLED 为 0，未找到 gcc 或 clang。

- 两个隔离目录分别运行了基线和优化版的 `go test ./...`。两次 Engine 均超过默认 10 分钟。基线在 TestInformationSchemaEventsReflectStartAndEndSchedule 超时，优化版在 TestStoredFunctionRowExpressionsEnforceExecutePrivilege 超时。单独补跑测试列表的后段，优化版后段 587 个通过、8 个失败。最后的删除失败保护和 WAL 高水位改动另用最终代码的包测试、定向测试和后段测试验证。
- 合并全量与后段日志，每版各有 44 个不同的顶层失败测试。两版共同失败 43 个。其余两个分别单独复测 5 次，TestShowIndexWaitsForExplicitTableMetadataLock 两版均 5 次失败，TestInformationSchemaEventsExposeLastExecutedAfterSchedulerRun 基线失败 1 次、优化版 0 次。未观察到只在新版可复现的失败。全量结果仍为失败。
- 新增的 8 个引擎测试打乱顺序重复 3 次通过。测试覆盖范围有限，不代表物理 MVCC、跨页事务或并发写入已全面验证。

### 回归失败明细

下表列出本次两个版本全部出现过的顶层失败测试，包含单独复测。其余失败以原有 SQL 兼容性问题为主。

| 测试 | 全量及后段对照 |
|---|---|
| TestAlterForeignKeyRejectsSetDefaultAction | 两版均失败 |
| TestCharsetManagerCatalogLegacyContract | 两版均失败 |
| TestComplexSelectCoreSemantics | 两版均失败 |
| TestCorrelatedExistsBindsOuterRowPerEvaluation | 两版均失败 |
| TestCorrelatedExistsSubqueryUpdatesCompositeKeyTable | 两版均失败 |
| TestCorrelatedExistsSubqueryUpdatesOuterTable | 两版均失败 |
| TestCorrelatedExistsSupportsInnerJoinSubquery | 两版均失败 |
| TestCorrelatedExistsSupportsOuterJoinSource | 两版均失败 |
| TestCorrelatedExistsSupportsOuterPredicateAndOrder | 两版均失败 |
| TestCorrelatedExistsUsesUnknownForNullEqualityPerOuterRow | 两版均失败 |
| TestCorrelatedInSubqueryUpdatesOuterTable | 两版均失败 |
| TestCorrelatedNotExistsSubqueryDeletesOuterTable | 两版均失败 |
| TestCorrelatedNotInSubqueryDeletesOuterTable | 两版均失败 |
| TestCorrelatedPredicateSubqueriesRebindInAnyAndAllPerOuterRow | 两版均失败 |
| TestCorrelatedPredicateSubqueryPreservesOuterORSemantics | 两版均失败 |
| TestCorrelatedPredicateSubqueryPreservesTrailingORSemantics | 两版均失败 |
| TestCorrelatedPredicateSubquerySupportsOuterJoinSource | 两版均失败 |
| TestCorrelatedPredicateSubquerySupportsOuterPredicateAndOrder | 两版均失败 |
| TestCreateForeignKeyRejectsSetDefaultAction | 两版均失败 |
| TestCTEDMLInSubqueryRewritesAgainstBaseTable | 两版均失败 |
| TestCTESupportsUnionSetExpressionWithOuterAggregate | 两版均失败 |
| TestExtractShowTablesWhereExprFromQuery | 两版均失败 |
| TestGlobalReadOnlyBlocksPersistentDDLButAllowsTemporaryAndReplicationDDL | 两版均失败 |
| TestInformationSchemaEventsExposeLastExecutedAfterSchedulerRun | 基线失败 |
| TestInformationSchemaPrivilegesIntersectAndExceptApplyPrivilegeRows | 两版均失败 |
| TestInformationSchemaProfilingAppliesHistoryFilters | 两版均失败 |
| TestInSubqueryPreservesNullThreeValuedLogic | 两版均失败 |
| TestMetadataLegacyContract | 两版均失败 |
| TestMetadataViewsLegacyContract | 两版均失败 |
| TestMultipleCorrelatedPredicateSubqueriesCombineWithAND | 两版均失败 |
| TestNonRecursiveCTEUnionSupportsOuterAggregateOrderAndLimit | 两版均失败 |
| TestPartitionedBTreeManagerPrunesArithmeticRange | 两版均失败 |
| TestPartitionedBTreeManagerPrunesYearFunctionRange | 两版均失败 |
| TestQuantifiedSubqueriesHonorAnyAllEmptyAndNullSemantics | 两版均失败 |
| TestReorganizePartitionSupportsMultipleAndListPartitions | 两版均失败 |
| TestResolveShowWhereExpr | 两版均失败 |
| TestSelectExecutorDeterminesStorageProjectionWithPredicateDependencies | 两版均失败 |
| TestShowCharacterSetAndCollationReturnMetadataShape | 两版均失败 |
| TestShowColumnsFiltersViewMetadata | 两版均失败 |
| TestShowIndexWaitsForExplicitTableMetadataLock | 优化版失败，基线单测复现 |
| TestShowRoutineStatusRequiresShowRoutinePrivilege | 两版均失败 |
| TestShowRoutineStatusReturnsProcedureAndFunctionMetadata | 两版均失败 |
| TestShowRoutineStatusWaitsForExplicitMetadataLock | 两版均失败 |
| TestShowTableStatusReturnsMySQLMetadataShape | 两版均失败 |
| TestXMySQLExecutor_ShowOpenTablesReturnsVisibleTablesAndSupportsLike | 两版均失败 |
