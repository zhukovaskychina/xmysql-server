# B+Tree 并发写入与双写恢复

2026-12-16。本轮基于[持久化 B+Tree](2026-12-16-xmysql-persistent-btree.md)的本地版本。XBP2 数据页和聚簇键编码保持不变，双写缓冲的槽位格式有变化。

## 并发规则

- 索引读写锁保护树结构。普通插入和删除在共享结构锁内定位叶页，按页号取得独占修改权，重新读取当前版本并检查容量。不同页可以并发准备并发布，同页等待者可以通过 context 取消。锁只跟踪正在修改或加载的页，不随页缓存淘汰而失效。
- 分裂、借位、合并及根收缩需要先释放叶页和共享结构锁，再持排他结构锁从根重新查找。根页和内部页不会在其他写者使用旧路径时换位。结构变更仍然串行，未实现父子页逐层锁耦合或 B-link 树。
- 写者私有复制记录，写页成功后在缓存互斥锁内发布替代节点、计数、时间戳和版本。缓存未命中和写入共用页号预约，防止旧磁盘镜像覆盖新版本。扫描在共享锁下检查前后版本，发现发布重叠时持排他结构锁重读一次。范围、全表和向量批量回表都采用该规则，迭代器跨调用没有快照保证。
- 表空间写入持分配表共享锁。文件句柄共享锁与 64 把分段读写锁配合，防止同一物理页发生重叠读写。不同页落在同一段时仍会串行。文件同步、截断、关闭持句柄排他锁。读写锁本身的等待没有取消接口。
- 稳定根页的普通插入和查询跳过重复发布表定义。根页或空间身份变化时使用现有临时文件发布路径，保留其他 JSON 字段的精度。Windows 遇到持续文件占用时，原有元数据替换工具仍有原地重写回退，不能提供所有场景下的文件级原子性。

## 双写恢复与升级

启用 innodb_doublewrite 后，32 个槽位依次保存完整页面。新记录的首个四字节为序号，0 表示空，1 表示旧格式，2 及以上是循环递增序号。新 CRC 覆盖序号、目标信息和页数据。旧格式只校验页数据。

- 写副本并同步后才能写表空间，目标页写入和同步期间保留该槽位。槽位绕回时等待旧写者完成。双写文件的写入和同步仍由互斥锁串行保护。
- 启动时校验槽位，按文件路径和页号选择最新镜像。旧格式有多份不同镜像时，保留匹配其中一份的完整目标页。若都不匹配则报错，避免猜测顺序。槽位校验出错也会阻止启动。删除文件、收缩文件前先持久化清除对应槽位。
- 恢复顺序为双写修复物理页，再由 B+Tree 按根页待重放标记完成结构变更。双写机制无法替代事务 redo、undo、跨索引原子提交或持久化 MVCC。测试覆盖受控中断、损坏文件与子进程强制终止，未模拟真实掉电。
- 升级前停写并备份完整数据目录，在副本上先验证恢复。旧程序不识别新槽位序号，回退要恢复成套备份。恢复文件内记录的是原始路径，切勿将双写文件单独复制到另一个实例或目录执行恢复。

## 可复现检查

```powershell
go build ./server/...
go test ./server/innodb/manager ./server/innodb/storage/store/ibd ./server/innodb/storage/wrapper/space ./server/innodb/buffer_pool -count=1
go test ./server/innodb/manager -run '^$' -bench '^BenchmarkPersistentTreeDisjointLeaves$' -benchmem -benchtime=10000x -count=3
```

在配置了 Go、GCC 和 CGO 的 Ubuntu 环境中运行以下命令。

```bash
go test -race ./server/innodb/manager ./server/innodb/storage/store/ibd ./server/innodb/storage/wrapper/space -run 'Test(PersistentTree|EnhancedBatch|IBD|Doublewrite)' -count=3 -timeout=5m
go test ./... -count=1 -p 5 -timeout=12m
```

## 同代码对照基准

每轮执行 10,000 组插入和删除，3 轮取中位数。每个工作协程在不同叶页反复插入、删除一个短键，保持页占用稳定。使用相同代码的两份测试二进制，对照组通过 Go 编译时 overlay 仅将 tryLeafEdit 的 treeMu.RLock/RUnlock 换成 Lock/Unlock。执行顺序为串行、并发、并发、串行、串行、并发。未开启双写，未测 SQL 解析、事务提交或真实掉电。下表是总耗时除以操作组数，不能解释为单个请求延迟。

| 环境 | 工作协程 | 强制串行 | 当前实现 | 每组耗时变化 |
|---|---:|---:|---:|---:|
| Windows amd64 Go 1.27.2 | 1 | 26.83 µs | 27.98 µs | +4.3% |
| Windows amd64 Go 1.27.2 | 8 | 44.02 µs | 52.75 µs | +19.8% |
| Ubuntu WSL Go 1.26.8 | 1 | 13.39 µs | 13.00 µs | −3.0% |
| Ubuntu WSL Go 1.26.8 | 8 | 14.33 µs | 11.38 µs | −20.6% |

Windows 用例中 CPU 采样约 34% 落在 os.File.WriteAt 调用路径，Go 1.27.2 的 Windows FD.Pwrite 通过 readWriteLock 串行化同一文件描述符上的定位写。该采样只说明热点，尚不能量化它对回退的独立贡献。两个环境的文件系统与 Go 版本均不同。不同页在索引层可以独立完成的证据来自暂停一个写者时另一个写者成功发布的测试。

另一次 Windows 快照对照中，8 个工作协程从 36.88 µs 变为 34.43 µs。该旧快照还包含重复的空白页分配，且早于上轮最终内存优化，因此未用它估计页锁带来的收益。

## 测试记录

- Windows Go 1.27.2 的 server 构建通过，manager、ibd、space 和 buffer_pool 包测试通过。分 5 组执行 2,048 个 Engine 顶层测试，通过 2,005 个，跳过 2 个，失败 41 个。
- 修复 .frm 直接截断后，元数据和 3 个曾间歇失败的事件及主从重连用例合计 5 项，单独重复 5 次全部通过。完整回归中曾出现的 TestEngineSourceReplicaReconnectsAfterSourceRestartWithoutDuplicateTransactions、TestSQLEventExecutesDoStatementWhenSchedulerIsEnabled、TestStoredObjectCreateIfNotExistsIsIdempotentAndEventRenameMovesRegistration 均在最终 Windows 分组回归通过。
- Ubuntu Go 1.26.8 全仓测试仍有 44 个顶层失败，来自 common、engine 和 protocol，全部出现在[原验证基线](2026-12-16-xmysql-storage-optimization.md)。两轮全量运行后另加的双写兼容、槽位保护和联合恢复测试包含在最终专项 race 检查中。
- Ubuntu 下 33 个定向顶层测试各执行 3 次，99 项次通过，未报告数据竞态。该检查覆盖页面并发写、同页取消、缓存淘汰、并发范围扫描、分裂重放、模拟根页损坏、双写环绕、旧槽位歧义、截断及同名重建。没有进行全仓 race 检查。

### 全量失败清单

Windows 列仅计 Engine 分组。Ubuntu 列含整个仓库。

| 测试 | Ubuntu | Windows Engine |
|---|---|---|
| TestAlterForeignKeyRejectsSetDefaultAction | 失败 | 失败 |
| TestCharsetManagerCatalogLegacyContract | 失败 | 未纳入 |
| TestComplexSelectCoreSemantics | 失败 | 失败 |
| TestCorrelatedExistsBindsOuterRowPerEvaluation | 失败 | 失败 |
| TestCorrelatedExistsSubqueryUpdatesCompositeKeyTable | 失败 | 失败 |
| TestCorrelatedExistsSubqueryUpdatesOuterTable | 失败 | 失败 |
| TestCorrelatedExistsSupportsInnerJoinSubquery | 失败 | 失败 |
| TestCorrelatedExistsSupportsOuterJoinSource | 失败 | 失败 |
| TestCorrelatedExistsSupportsOuterPredicateAndOrder | 失败 | 失败 |
| TestCorrelatedExistsUsesUnknownForNullEqualityPerOuterRow | 失败 | 失败 |
| TestCorrelatedInSubqueryUpdatesOuterTable | 失败 | 失败 |
| TestCorrelatedNotExistsSubqueryDeletesOuterTable | 失败 | 失败 |
| TestCorrelatedNotInSubqueryDeletesOuterTable | 失败 | 失败 |
| TestCorrelatedPredicateSubqueriesRebindInAnyAndAllPerOuterRow | 失败 | 失败 |
| TestCorrelatedPredicateSubqueryPreservesOuterORSemantics | 失败 | 失败 |
| TestCorrelatedPredicateSubqueryPreservesTrailingORSemantics | 失败 | 失败 |
| TestCorrelatedPredicateSubquerySupportsOuterJoinSource | 失败 | 失败 |
| TestCorrelatedPredicateSubquerySupportsOuterPredicateAndOrder | 失败 | 失败 |
| TestCreateForeignKeyRejectsSetDefaultAction | 失败 | 失败 |
| TestCTEDMLInSubqueryRewritesAgainstBaseTable | 失败 | 失败 |
| TestCTESupportsUnionSetExpressionWithOuterAggregate | 失败 | 失败 |
| TestExtractShowTablesWhereExprFromQuery | 失败 | 失败 |
| TestGlobalReadOnlyBlocksPersistentDDLButAllowsTemporaryAndReplicationDDL | 失败 | 失败 |
| TestInformationSchemaPrivilegesIntersectAndExceptApplyPrivilegeRows | 失败 | 失败 |
| TestInformationSchemaProfilingAppliesHistoryFilters | 失败 | 通过 |
| TestInSubqueryPreservesNullThreeValuedLogic | 失败 | 失败 |
| TestMetadataLegacyContract | 失败 | 未纳入 |
| TestMetadataViewsLegacyContract | 失败 | 失败 |
| TestMultipleCorrelatedPredicateSubqueriesCombineWithAND | 失败 | 失败 |
| TestNonRecursiveCTEUnionSupportsOuterAggregateOrderAndLimit | 失败 | 失败 |
| TestPartitionedBTreeManagerPrunesArithmeticRange | 失败 | 失败 |
| TestPartitionedBTreeManagerPrunesYearFunctionRange | 失败 | 失败 |
| TestQuantifiedSubqueriesHonorAnyAllEmptyAndNullSemantics | 失败 | 失败 |
| TestReorganizePartitionSupportsMultipleAndListPartitions | 失败 | 失败 |
| TestResolveShowWhereExpr | 失败 | 失败 |
| TestSelectExecutorDeterminesStorageProjectionWithPredicateDependencies | 失败 | 失败 |
| TestShowCharacterSetAndCollationReturnMetadataShape | 失败 | 失败 |
| TestShowColumnsFiltersViewMetadata | 失败 | 失败 |
| TestShowIndexWaitsForExplicitTableMetadataLock | 失败 | 失败 |
| TestShowRoutineStatusRequiresShowRoutinePrivilege | 失败 | 失败 |
| TestShowRoutineStatusReturnsProcedureAndFunctionMetadata | 失败 | 失败 |
| TestShowRoutineStatusWaitsForExplicitMetadataLock | 失败 | 失败 |
| TestShowTableStatusReturnsMySQLMetadataShape | 失败 | 失败 |
| TestXMySQLExecutor_ShowOpenTablesReturnsVisibleTablesAndSupportsLike | 失败 | 失败 |
