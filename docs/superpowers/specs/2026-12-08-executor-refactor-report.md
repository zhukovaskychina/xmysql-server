# XMySQLExecutor 解耦重构报告

日期：2026-12-08
分支：`dev`
重构基线：`ba418c400a958a763cb47f1ccaab915389c673b9`
完成提交：本报告所在的 `refactor(engine): complete executor decomposition` commit
设计：[executor-decomposition-design.md](2026-12-08-executor-decomposition-design.md)
计划：[executor-decomposition.md](../plans/2026-12-08-executor-decomposition.md)
账本：`.superpowers/sdd/2026-12-08-executor-decomposition/progress.md`

## 1. 前后指标

| 指标 | 重构前（`ba418c4`） | 重构后（本提交） | 设计目标 |
|---|---|---|---|
| `server/innodb/engine/executor.go` 行数 | 27,087 | 858 | ≤ 1,500 |
| `executor.go` 顶层函数数（`^func `） | 749 | 33 | — |
| `executor.go` 中 `*XMySQLExecutor` 方法数 | 405 | 23 | 接近 40（公开 API + 构造 + 装配） |
| `executeQuery` 行数 | 896（`executor.go:2760-3655`，44 个 `if handled` 块） | 8（转发到 `ExecutionPipeline.Run`） | ≤ 150 |
| 注册的语句 handler 数 | 0（顺序内联分支） | 86（73 compatibility + 13 structured） | 有显式注册表与顺序快照 |
| `XMySQLExecutor` 结构体字段数（近似） | 186 | 159 | — |

说明：`executor.go` 的剩余内容为 Facade、构造、依赖装配、`ExecuteWithQuery` /
`ExecuteParsedQuery` / `executeQuery` 转发，以及少量尚未搬迁的辅助函数。

新增/重构文件行数（只列生产文件，同目录的 `*_test.go` 不计入）：

| 文件 | 行数 |
|---|---|
| `executor_handlers.go` | 85 |
| `executor_handlers_compat.go` | 1,735 |
| `executor_handlers_compat_chain.go` | 1,532 |
| `executor_handlers_compat_show.go` | 2,532 |
| `executor_handlers_dml.go` | 654 |
| `executor_handlers_select.go` | 2,018 |
| `executor_handlers_select_information_schema.go` | 2,273 |
| `executor_handlers_select_information_schema_metadata.go` | 2,170 |
| `executor_handlers_structured_chain.go` | 386 |
| `executor_pipeline.go` | 207 |
| `executor_observability.go` | 130 |
| `executor_metadata.go` | 140 |
| `executor_replication_control.go` | 699 |
| `executor_session_transaction.go` | 176 |
| `executor_schema_commands.go` | 96 |

上表只列出新建/重构的文件。Task 2-4 机械搬迁的文件（`executor_ddl.go`、
`executor_ddl_create.go`、`executor_ddl_statements.go`、`executor_plan.go`、
`executor_transaction.go`、`executor_replication.go`、
`executor_active_statement.go`、`executor_performance_schema.go`）见 §2 的每任务
commit 与纯搬迁验证，因此逐文件行数上限标准可对照审计。搬迁校验输出与完整裁决账本
保存在 `docs/superpowers/specs/executor-refactor-evidence/`。

注：`executor_performance_schema.go` 为 6,497 行，超过设计软上限 ≤5,000；原因是
193 个 P_S view/settings 函数按 R42 有意延后搬迁。

## 2. 每任务 commit

`git log ba418c4..HEAD --reverse --oneline`（按时间顺序）：

| 任务 | commit | 说明 |
|---|---|---|
| 1 | `472752b` | 建立行为基线与特征测试 |
| 2 | `cd950fb`、`331fa3f` | 机械搬出 Performance Schema / 可观测性代码 |
| 3 | `7bb9c1f` | 机械搬出事务与复制代码 |
| 4 | `9743b22` | 机械搬出 DDL、compatibility、SELECT、DML 代码 |
| 5 | `3ea17b7`、`2f41686` | 抽出 `MetadataRepository` / `MetadataFS`；修复 nil 接收者访问 |
| 6 | `49480c6`、`8a4c27c` | 抽出 `ReplicationControl`（由仓库所有者并发提交，见账本 R23） |
| 7 | `df9678f` | 增加 `SessionTransactionState` 类型化视图 |
| 8 | `feb7b68` | 增加 `StatementHandler` 注册表与顺序快照 |
| 9 | `0f8dd6b`、`04307dd` | compatibility 段迁入责任链；保留旧错误发射语义 |
| 10 | `c796a72` | pre-parse 兼容块 A 迁入责任链 |
| 11 | `8e3e6b8`、`f2bbf43` | pre-parse 兼容块 B 迁入责任链；恢复 advanced-window 错误指标 |
| 11b | `60835e1` | 解析与结构化分派迁入责任链 |
| 12 | `505c3ba`、`3339dd4` | 抽出 `ExecutionPipeline`；测试直接驱动 pipeline |
| 13 | `926626a` | 抽出 `ObservabilityService` |
| 14 | `a2cdbea` | 抽出 DDL `TableCommand` 包装（ALTER/DROP/TRUNCATE） |
| 15 | 本提交 | 收尾、API 对比、全量验证、报告与文档入口 |

注：原计划 15 个任务，执行中按账本 R35 把 Task 10/11 拆成 10、11、11b 三段，
因此任务编号到 11b；Task 12-15 保持不变。`49480c6`、`8a4c27c` 是仓库所有者在
实现期间并发提交的无关改动，其中包含 Task 6 的产物（账本 R23 已豁免“一任务一
commit”约束）。

## 3. 抽出的协作对象

- **`MetadataRepository` / `MetadataFS`**（`executor_metadata.go`）：内容读写与
  原子写进入 repository；目录、`Stat`、`Remove`、`Rename`、`MkdirAll` 进入 FS。
  默认实现包装现有 helper 与 `os`，保持 Windows rename 语义不变。
- **`ReplicationControl`**（`executor_replication_control.go`）：把 33 个复制
  hook/provider 字段收敛为一个接口，覆盖状态快照、source/replica、commit/XA
  发布、START/STOP、CHANGE、RESET/PURGE，以及 `SHOW PROCESSLIST`/`KILL`
  所需的会话注册 provider。旧的 `SetReplication*` 方法保留为适配器。
- **`SessionTransactionState`**（`executor_session_transaction.go`）：对
  `transaction_dml_state` 会话参数的只读类型化视图，不缓存、不改 key/格式；
  现有直接字段访问继续共存（设计决议 4）。
- **Handler 责任链**（`executor_handlers*.go`）：86 个 `StatementHandler`，严格
  按注册顺序执行。前 73 个是从 `executeQuery` 兼容段按原顺序迁移的 handler，
  后 13 个是解析与结构化分派（parse / select / union / insert / update / delete /
  ddl / dbddl / show / explain / set / use / unsupported）。顺序由
  `TestStructuredHandlerOrderSnapshot` 硬编码锁定。
- **`ExecutionPipeline`**（`executor_pipeline.go`）：接管 `executeQuery` 的
  生命周期——charset 改写、active statement 指标、CPU/内存、journal、cleanup
  倒序执行、handler 分派、指标 defer 与结果 channel 关闭。defer 注册顺序保持
  “channel 最后关闭”。
- **`ObservabilityService`**（`executor_observability.go`）：接管 pipeline 实际
  依赖的 6 个观测生命周期方法；`XMySQLExecutor` 保留同名转发方法。
- **`TableCommand`**（`executor_schema_commands.go`）：ALTER / DROP / TRUNCATE
  的组织边界包装，`executeDDL` 按 `stmt.Action` 选择 Command；不移动校验、
  权限、锁或结果发射。

## 4. 架构说明：双路径现状（必读）

本次重构覆盖的是 **`XMySQLExecutor.executeQuery` 路径**（
`ExecuteWithQuery` → `executeQuery` → `ExecutionPipeline.Run` → Handler 链）。

协议分发实际使用的 `XMySQLEngine.ExecuteQuery`（`server/innodb/engine/enginx.go`）
仍是一套**并行的内联实现**。实测该函数位于 `enginx.go:742-1945`，共 1,204 行，
含 48 个 `if ... handled` 内联兼容块，直接调用 `e.QueryExecutor.execute*Compatibility`
等旧函数。它**没有**经过新的 Handler 链或 `ExecutionPipeline`。

任务说明中记录的 `enginx.go:742-1204`、约 460 行、约 40 个 `if handled` 与当前
代码不符（`1204` 是函数行数而非结束行号）；以本节实测数据为准。

**后果：** 同一条 SQL 从协议层进入时走内联路径，从 `XMySQLExecutor` 测试/嵌入式
入口进入时走 Handler 链。两条路径共享底层 `execute*` 实现，因此行为目前一致，
但兼容逻辑仍需在两处分别维护。统一双路径属于设计明确推迟的后续计划，不在本次
范围内。

## 5. 未完成项与已接受的裁决

设计/计划明确暂缓、本次未做：

- **regex/AST 双解析路径**：不改（设计非目标）。
- **`storage_integrated` 与 `manager` 双写路径**：不改（设计非目标；`StorageService`
  端口因此推迟）。
- **拆 Go 子包**（方案 C）：不拆，仍在 `package engine` 内稳定文件边界。
- **`SessionStateService`**：会话变量/临时表仍随 compatibility 文件存放。
- **`ExecutorDependencies` 全量字段收敛**：只收敛 metadata、replication、
  observability 三类；其余字段保留。
- **193 个 P_S 视图/设置函数**：按账本 R42 留在 `executor_performance_schema.go`，
  只迁移 pipeline 依赖的 6 个生命周期方法。
- **RENAME 未包装**：按账本 R44，RENAME 位于 `executeRawAlterCompatibility` 内部的
  解析 + 加锁 + 原子改名路径，抽出会移动锁/解析逻辑，违反“只做组织边界”。
  `TableCommand.Validate` 暂为无操作，因为现有校验嵌在执行路径中。
- **`ReplicationControl` 的过渡状态**：33 个字段移入嵌入 struct，完整 call-site
  迁移推迟；XA 直接 hook 读取通过字段提升保持行为（R24、R26）。

已接受的行为偏差 / 裁决（来自账本）：

- **R9**：构建使用 CI 的包选择，排除 13 个缺 `func main` 的 `cmd/*` 包。
- **R10**：`IN (SELECT ...)` 子查询是基线既有缺陷；特征矩阵改用等价标量子查询。
- **R13 / R17 / R21**：事件调度器、P_S history、source/replica 重连、Windows
  文件锁等失败为既有 flaky（全量负载下偶发，隔离可复现通过），不计新增失败。
- **R25**：测试注入点命名为 `SetReplicationControlForTesting`，因为
  `SetReplicationControl` 已被 START/STOP 适配器占用且禁止重命名；收尾时因它
  只在同包测试使用，改为非导出 `setReplicationControlForTesting`。
- **R31**：不引入 `Priority`；注册顺序是唯一排序依据。
- **R39**：结果发射契约升级为 `ExecutionContext.MetricError` +
  `ResultMessage *string`，以逐块保持旧的指标与消息语义。
- **R43**：`ExecutionPipeline.Run` 优先读取运行时 `executor.handlers`，以支持
  构造后替换注册表。
- **R44**：Task 14 只包装 alter/drop/truncate，create/default 保持原样。

## 6. 验证结果

### 6.1 公开 API diff

比较范围：`XMySQLExecutor` 的导出方法（`^func \(e \*XMySQLExecutor\) [A-Z]`）。

- 重构前（`ba418c4` 全包）：47 个。
- 重构后（`HEAD` 全包）：47 个。
- **删除：0；签名变更：0；新增：0。**

Task 6 曾新增 `SetReplicationControlForTesting`（`49480c6`，账本 R25）作为测试
注入点。收尾时确认它只被同包测试使用，已改为非导出
`setReplicationControlForTesting`，导出方法面恢复为零差异。

注：若只比较 `ba418c4:executor.go` 与 HEAD 全包，会出现 8 个“新增”名字；其中
7 个（`CleanupOrphanedTemporaryTables`、`CleanupTemporaryTables`、`EventScheduler`、
`RecoverOrphanedTransactions`、`SetEventScheduler`、`StartEventScheduler`、
`StopEventScheduler`）在 `ba418c4` 时已存在于 `sql_event_runtime.go`、
`temporary_table_compatibility.go`、`transaction_journal.go`，只是当时不在
`executor.go`。全包对比并经收尾的非导出化处理后，真实新增为 0。

### 6.2 包级测试结果

命令：`"$GO" test -count=1 ./server/innodb/engine ./server/dispatcher ./server/net ./server/protocol`
（Go 1.24.13，`-count=1`）

| 包 | 结果 | 通过（顶层） | 失败 | 跳过 |
|---|---|---|---|---|
| `server/innodb/engine` | fail（42 个失败 = 40 基线 + 2 已登记 flaky） | 1,970 | 42 | 2 |
| `server/dispatcher` | pass | 74 | 0 | 0 |
| `server/net` | pass | 118 | 0 | 0 |
| `server/protocol` | pass | 69 | 0 | 0 |

`server/dispatcher`、`server/net`、`server/protocol` 无历史基线；本次实测全部通过
（子测试：dispatcher 31、net 13、protocol 172，均 pass）。

### 6.3 engine 基线失败集合对比

基线（`docs/superpowers/specs/2026-12-08-executor-baseline.md` 第 108-148 行）
记录了 40 个顶层失败。本次全量实测 42 个失败：

- **基线 40 个名称全部仍然失败**（无缺失、无名称变化）。
- **额外 2 个**（均为账本已登记的已知 flaky）：
  - `TestInformationSchemaProfilingAppliesHistoryFilters`（P_S statement history，
    账本 Task 11 minor 已登记）；
  - `TestSQLEventExecutesDoStatementWhenSchedulerIsEnabled`（事件调度器，
    账本 R13/R17 已登记）。
- **隔离验证**：两者各用 `-count=1` 在独立进程中运行 3 次，均 3/3 通过。
  用 `-count=5` 在同一进程内重复运行会稳定失败，原因是事件调度器与 P_S history
  跨迭代共享状态（前者报 `table 'app.event_log' not found`，后者 history 行累积），
  与全量套件负载下的表现一致，判定为既有 flaky，不计新增失败。
  代价：若存在真实回归，该判定可能掩盖它；两者均未被本次重构改动
  （`sql_event_runtime.go` 未触碰，P_S 仅做文件级搬移）。
- 跳过：`TestVolcanoExecutorBuild`、`TestVolcanoExecutor_BuildSelection`（与基线一致）。
- 顶层通过数从基线 1,905 增至 1,970，增量来自本次新增的 handler 注册表、
  pipeline、command、元数据等测试。

### 6.4 构建

`"$GO" build $( "$GO" list ./... | grep -vE '/(cmd|client)(/|$)' )` 通过。

## 7. 回滚

每个任务一个独立 commit，可按逆序单独 revert，不依赖跨任务重命名：

```
c52e92b (Task 15) → a2cdbea (Task 14) → 926626a (Task 13)
→ 3339dd4/505c3ba (Task 12) → 60835e1 (Task 11b)
→ f2bbf43/8e3e6b8 (Task 11) → c796a72 (Task 10)
→ 04307dd/0f8dd6b (Task 9) → feb7b68 (Task 8) → df9678f (Task 7)
→ 8a4c27c/49480c6 (Task 6) → 2f41686/3ea17b7 (Task 5) → 9743b22 (Task 4)
→ 7bb9c1f (Task 3) → 331fa3f/cd950fb (Task 2) → 472752b (Task 1)
```

- 撤销全部：`git revert --no-commit ba418c4..HEAD`（或按上表逐个 revert）。
- 只回滚某个任务时，注意 Task 12 依赖 Task 8-11b 的 handler 链，Task 13/14
  依赖 Task 12 的 pipeline；逆序 revert 最安全。
- **修复提交**：`2f41686`（Task 5 nil 接收者）、`04307dd`（Task 9 错误发射）、
  `f2bbf43`（Task 11 advanced-window 指标）、`3339dd4`（Task 12 pipeline 测试）。
  任务说明提到“三个 fix commits”，实际账本记录了四个修复轮次；revert 时应把
  修复提交与其对应任务一起回滚。
- `49480c6`、`8a4c27c` 是仓库所有者并发提交的无关改动，revert 前需人工确认
  是否只取其中的 Task 6 文件。
