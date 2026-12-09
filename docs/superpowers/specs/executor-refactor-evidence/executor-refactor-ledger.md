# SDD ledger — plan: docs/superpowers/plans/2026-12-08-executor-decomposition.md

## Setup

- Plan: docs/superpowers/plans/2026-12-08-executor-decomposition.md
- Spec: docs/superpowers/specs/2026-12-08-executor-decomposition-design.md
- Repo: D:/workspaces/GolandProjects/xmysql-server
- Branch: dev
- Base commit: ba418c400a958a763cb47f1ccaab915389c673b9
- Worktree: current checkout (see Ruling R1)
- Go: C:/Users/zx187/.codex/visualizations/2026/11/25/01a211b2-8650-79a1-8947-8cdafb814cf9/work/parity_baseline/toolchain/go/bin/go.exe
  (go1.24.13 windows/amd64)

## Rulings

- R1: 在当前 `dev` 工作区执行，不新建 worktree。原因：工作区有 225 个未提交改动，
  其中 `server/innodb/engine/enginx.go`、`transaction_manager.go`、
  `sqlparser/sql.y` 等属于当前行为基线；新建 worktree 会静默丢弃它们，
  导致基线失真。代价：重构会与用户未提交工作共存；缓解：每个任务只
  `git add` 计划列出的文件，不 push、不切分支、不 reset。
- R2: 所有构建/测试使用 R1 记录的便携 Go 1.24.13。代价：若该工具链损坏，
  构建失败；回退方案是 `docker run --rm -v <repo>:/src -w /src golang:1.24`。
- R3: Task 9 的顺序快照先只覆盖已迁移的 compatibility 子集；Task 10/11
  每迁移一族追加名字，Task 11 结束时必须与旧顺序完整一致。代价：若忘记追加，
  顺序断言会漏掉后续 handler。
- R4: `ExecutionContext` 新增 `cleanups []func()`、`AddCleanup(f)`、`RunCleanups()`。
  Task 9 在 dispatch 前注册 `defer ctx.RunCleanups()`，保证 unlock 在指标 defer
  之前执行；Task 12 由 pipeline 接管。代价：注册位置错误会导致提前解锁。
- R5: 通过标准是“相对 Task 1 基线无新增失败”；既有失败只登记，不在本计划修复。
- R6: 特征测试的期望值必须从当前真实输出捕获，不能凭 MySQL 直觉猜；
  不得为了让测试通过而修改生产行为。
- R7: Task 13 的 P_S 服务保留在 `package engine`，不拆子包，保留测试对私有字段的访问。
- R8: 不执行 `git clean`、`git reset`、`git checkout --`、`git stash` 等可能丢弃
  用户未提交工作的命令。

## Pre-flight scan

### Task pairs sharing a file or interface

| Tasks | Produces → Consumes | Finding / ruling |
|---|---|---|
| 2 → 3 | 都改 `executor.go`；3 依赖 2 搬完后剩余函数 | 顺序执行，无冲突 |
| 2 → 4 | 4 依赖 2/3 后的 `executor.go` | 顺序执行，无冲突 |
| 3 → 6 | 6 修改 3 创建的 `executor_replication.go` | 顺序执行；6 只加 control 字段/适配器 |
| 3 → 7 | 7 修改 3 创建的 `executor_transaction.go` | 顺序执行；7 只加类型视图 |
| 4 → 5 | 5 修改 4 创建的 `executor_ddl.go`、`executor_handlers_compat.go` | 顺序执行；5 只替换 I/O 调用 |
| 4 → 9 | 9 修改 4 创建的 `executor_handlers_compat.go` | 顺序执行；9 只包适配器 |
| 4 → 14 | 14 修改 4 创建的 `executor_ddl.go` | 顺序执行；14 只加 Command 包装 |
| 8 → 9/10/11 | 8 定义接口，后续消费 | 接口已定稿：无 `Priority`，注册顺序即执行顺序 |
| 9 → 10/11 | 9 建立链，10/11 追加 handler | 顺序快照按 R3 递增 |
| 11 → 14 | 14 修改 11 创建的 `executor_handlers_ddl_chain.go` | 顺序执行；14 在 ddlHandler 内选 Command |
| 12 → 13 | 12 创建 pipeline，13 收窄依赖 | 顺序执行；13 不改 `Run` 签名 |
| 2 → 13 | 13 修改 2 创建的 `executor_performance_schema.go` | 顺序执行；13 把方法迁到服务 |
| 5 → 14 | 14 依赖 5 的 MetadataRepository | 顺序执行 |

### Per-task self-consistency

| Task | Check | Finding / ruling |
|---|---|---|
| 1 | 测试用到的 helper 是否存在 | `newTestStorageIntegratedExecutor`、`mustExecSQL`、`mustQuerySQL`、`newTestMySQLSession` 均存在 |
| 1 | 期望值是否可直接猜测 | 否；按 R6 从真实输出捕获 |
| 2 | 搬移函数是否改变签名 | 否；只搬位置 |
| 3 | 事务/复制函数是否与 Task 7/6 冲突 | 否；后续任务只加新类型 |
| 4 | 四类函数是否有同名跨文件 | 否；Go 同 package 不允许重复定义，搬移后编译会暴露 |
| 5 | `MetadataRepository` 是否覆盖目录操作 | 否；已增加 `MetadataFS` 接口 |
| 6 | `ReplicationControl` 类型是否存在 | `StatusSnapshot`/`XAIdentity`/`RowChange`/`Statement` 均为 struct |
| 7 | session 参数名是否正确 | `in_transaction`、`autocommit`；计划已修正 |
| 8 | 接口是否含未实现的 `Priority` | 已移除；注册顺序即执行顺序 |
| 9 | 锁 unlock 是否会提前执行 | 是风险；按 R4 用 `ctx.cleanups` + dispatch 前 defer |
| 9 | 同一函数多次出现 | 是；每次出现一个独立 handler |
| 10 | SELECT/DML handler 是否改变结果结构 | 否；handler 内部沿用现有转换 |
| 11 | `executeQuery` 是否能降到 ≤150 行 | 目标；若无法，报告 DONE_WITH_CONCERNS |
| 12 | 指标 recorder 是否为具体类型 | 是；测试读 `ErrorSummary()`，不新增接口 |
| 13 | P_S 测试是否依赖私有字段 | 是；按 R7 保持同 package |
| 14 | Command 是否改变 DDL 行为 | 否；只做包装 |
| 15 | API diff 范围是否过宽 | 已限定为 `XMySQLExecutor` 现有导出方法 |

### Conclusion

预检未发现需要修改计划文本的阻塞冲突。两处需要执行时特别注意：
Task 9 的锁清理顺序（R4）和顺序快照的递增（R3）。按计划顺序执行。

## Progress

- Task 1: implementer DONE_WITH_CONCERNS, commit 472752b (2 files).
- R9: 构建验证改用 CI 的包选择（排除 `cmd/`、`client/`），因为 13 个 `cmd/demo_*`、
  `cmd/test_*` 包在当前基线就缺 `func main`。代价：cmd 下的真实构建破坏不会被
  本计划捕获；CI 同样排除它们。
- R10: 特征测试中 `IN (SELECT ...)` 子查询用例在当前基线就失败
  （`TestComplexSelectCoreSemantics`），实现者改用等价标量形式并在基线文档登记。
  接受该替换；本任务目的是锁行为，不修既有缺陷。代价：`IN` 子查询形态未被新矩阵
  锁定，但有既有失败测试记录。
- Task 1: fix round 0/5 (no findings yet; review package ba418c4..472752b)
- Baseline note: 40 个既有失败集中在子查询/相关子查询、CTE 集合运算、SHOW 元数据
  形状与权限、外键——正好是 Task 4/5/9-11 会触碰的区域。后续任务必须比较
  **失败名称集合**，不能只比较失败数量。
- Task 1: complete (commits ba418c4..472752b, review clean; 3 minors deferred)
- Task 1: minor (deferred): IN-subquery path not snapshotted; add fixture in a later pass.
- Task 1: minor (deferred): baseline doc says scalar form "same path" — inaccurate; fix in final docs pass.
- Task 1: minor (deferred): add green CI build command to baseline doc §4.1.
- Green build command for later tasks:
  `"$GO" build $( "$GO" list ./... | grep -vE '/(cmd|client)(/|$)' )`
- R11: Task 2 的范围从“仅前缀匹配”扩展到“名字中包含 `performanceSchema`/`PerformanceSchema`
  的函数”，因为前缀列表只覆盖 5,029 行、达不到任务预期的搬移量，且任务目的就是
  搬走 P_S 代码。代价：搬移范围略大，但仍是机械移动。
- Task 2: implementer DONE_WITH_CONCERNS, commit cd950fb; 7 P_S helper types left behind,
  sending back to complete the move before review.
- Task 2: complete (commits 472752b..331fa3f, review clean; 1 minor deferred).
  Mechanical check: 784 func/type declarations identical; reviewer independently confirmed
  803 declarations including vars/consts, 0 missing/extra/changed.
- Task 2: minor (deferred): orphan doc comment for `performanceSchemaSessionAttributesWithLimit`
  remains in executor.go:8855-8861; move it next to the function in a docs pass.
- Task 3: implementer DONE, commit 7bb9c1f; executor.go 20349→18982; 573/573 declarations identical.
- R12: Task 3 范围包含相邻的 transaction-state/autocommit helper，虽然不完全匹配
  任务列出的名称模式；只要全部属于事务机制且无行为变化即接受。代价：搬移范围略大。
- R13: 首次全量测试额外失败的 `TestInformationSchemaEventsExposeLastExecutedAfterSchedulerRun`
  是事件调度器的时间敏感 flaky；隔离运行 10/10 通过、全量复跑未复现，且 Task 3
  未触碰调度器代码。记为既有 flaky，不计为新增失败。代价：若调度器真有回归，
  可能被这条裁决掩盖。
- Task 3: complete (commits 331fa3f..7bb9c1f, review clean; 3 minors deferred).
- Task 3: minor (deferred): transaction-named validators/accessors remain in executor.go;
  a later task could relocate them for a cleaner boundary.
- Task 3: minor (deferred): P_S file now depends on transaction helper functions in
  executor_transaction.go; pre-existing coupling surfaced by the move.
- Task 3: minor (deferred): untracked audit artifacts in the SDD workspace; harmless.
- R14: Task 4 允许把单个新文件按语句族继续拆分（例如 compat_ddl/compat_admin），
  避免出现新的 5,000 行 God 文件；目标仍是 `executor.go` ≤ 3,000 行。代价：文件名
  多于计划表，但职责边界更清晰。
- Task 4: implementer DONE_WITH_CONCERNS, commit 9743b22; 11 files, executor.go
  18982→1724; 502/502 declarations identical after parser fix.
- R15: R14 splits produced 6 extra files beyond the brief's four; accepted because each
  is <3,000 lines and the alternative was 5k+ line God files. Judgment calls accepted:
  processlist helpers with info-schema SELECT, `markServerStarted` in info-schema file,
  `executeDropTableStatement` in ddl_create. Cost: file names differ from plan.
- R16: 7 unrelated files are staged in the index (pre-existing user docs,
  `executor_ddl_test.go`, and our design/plan docs). Task 4 did not include them.
  Leave them staged; do not commit or unstage; report at finish. Cost: index state
  differs from session start and the user must review it.
- R17: event-scheduler failures (Alter/OnCompletion/ExecutesDoStatement) are
  intermittent and fail 3/15 in isolation; consistent with R13 pre-existing flakiness.
  Cost: a real scheduler regression could be masked; Task 4 did not touch scheduler code.
- Task 4: complete (commits 7bb9c1f..9743b22, review clean; 5 minors deferred).
  executor.go 18982→1724; 502/502 declarations byte-identical (reviewer used go/parser).
- Task 4: minors (deferred): `jdbcTableCatIdentifierPresent` and trigger-journal helpers
  still in executor.go though their callers moved; one blank line between two P_S consts;
  import grouping is gofmt-valid but not goimports-grouped; report misattributes two
  helper functions to executor_plan.go.
- R18: Task 5 的 MetadataRepository 替换范围扩大到 Task 4 拆分后所有含 metadata I/O 的
  文件（executor_ddl*.go、executor_handlers_compat*.go、executor_handlers_select*.go、
  executor_plan.go），不只 brief 点名的两个文件。代价：diff 更大。
- R19: `MetadataRepository` 增加 `WriteFile(path, data)` 用于非原子写，保留原有
  `os.WriteFile`/`ioutil.WriteFile` 的行为；原子写仍走 `WriteFileAtomic`。代价：接口略宽。
- R20: 部分测试直接构造 `&XMySQLExecutor{}`，因此 `metadata`/`metadataFS` 字段必须
  nil-safe（helper 返回字段或默认实现），不能假设构造器已初始化。代价：多一层 helper。
- Task 5: implementer DONE_WITH_CONCERNS, commit 3ea17b7; 12 files; full suite rerun
  = 40 baseline failures, 0 extra/missing.
- R21: 首次全量测试额外失败的
  `TestEngineSourceReplicaReconnectsAfterSourceRestartWithoutDuplicateTransactions`
  是未触碰代码 `select_executor.go:2600` 里的 Windows 文件共享竞态（replication apply
  写 `items.frm` 时 SELECT 在读）；复跑通过、隔离 4/8 通过、Task 3/4 历次全量也通过。
  记为既有 flaky，不计为新增失败。代价：若存在真实复制回归，可能被这条裁决掩盖。
- Task 5: review round 1/5 — 1 Important open: `metadataRepo()` panics on nil
  `*XMySQLExecutor` because the fallback dereferences `e.conf` after the `e != nil`
  guard. Sending back to implementer.
- Task 5: minor (deferred): shared `persistTableStorageIdentity*` helpers construct
  default repo/FS internally; report misattributes a line in the R21 evidence.
- Task 5: fix round 1/5 (1 addressed, 0 open; commit 2f41686).
- Task 5: complete (commits 9743b22..2f41686, review clean after 1 fix round).
- R22: Task 6 的 `ReplicationControl` 是最小接口，必须扩展到覆盖 `XMySQLExecutor` 的
  全部 replication hook/provider 字段和所有 `SetReplication*` 能力；方法可按职责分组。
  代价：接口比 brief 大，但 33 个字段才能真正收敛。
- Task 6: implementer DONE_WITH_CONCERNS; no commit by implementer.
- R23: 仓库所有者在测试期间并发提交：`49480c6 clean some files`（含 3 个修改文件及大量
  无关改动）和 `8a4c27c refractor executor`（2 个新文件）。不改写历史、不 revert；
  Task 6 的评审范围限定为这 5 个任务文件的定向 diff（2f41686..8a4c27c），"一任务一
  commit" 约束因所有者操作豁免。代价：历史不干净，最终报告必须注明。
- R24: 接受嵌入 `replicationControlState` 的过渡方案：33 个字段移入嵌入 struct，
  `replication` 接口覆盖全部操作；完整 call-site 迁移推迟。代价：字段仍可通过
  promotion 访问，God struct 只是减少了直接字段数。
- R25: 接受 `SetReplicationControlForTesting` 而非 brief 的 `SetReplicationControl`，
  因为后者已是 START/STOP 适配器且 R22 禁止重命名。代价：测试名称与 brief 不同。
- R26: XA 直接 hook 读取暂不迁移，靠嵌入字段 promotion 保持行为。代价：XA 路径仍不是
  通过 control 接口访问。
- Task 6: complete (commits 2f41686..8a4c27c, review clean; 5 minors deferred).
- Task 6: minors (deferred): `replicationRowsFromTransactionChanges` now evaluated
  unconditionally; injected test double may diverge from `SetReplication*` adapters;
  nil-receiver setters now no-op instead of panic; XA/admin/SHOW/recovery still read
  fields directly; lazy control allocation per call for zero-value fixtures.
- Task 7: complete (commits 8a4c27c..df9678f, review clean; 4 minors deferred).
  Reviewer confirmed the 3 implementer concerns are not behavior gaps: no callers,
  counters are executor-owned separate keys; live slice matches existing no-create
  reads; Isolation() correctly delegates to transactionIsolation (not state.IsolationLevel).
- Task 7: minors (deferred): Clear test seeds nil Statements so NIL assertion is vacuous;
  case-insensitive savepoint replace untested (add "SP1" re-add case); doc comments omit
  performance_schema counters and clientStorageTransactionContextKey; Clear-without-state
  path untested.
- Task 8: base df9678f.
- R27: Task 9 brief 的行号区间（executor.go:2760-3656）已失效：Task 4 拆分后
  `executeQuery` 位于 executor.go:682-1698。兼容段真实区间为 823-943，共 18 个
  call site（brief 说的 52 个分支是拆分前的总数）。顺序必须从当前代码用
  `awk 'NR>=682 && NR<=1698' | grep -oE "e\.(execute|try)[A-Za-z0-9_]+\("` 导出。
- R28: 兼容段内并非只有 `if handled` 分支，还夹着 3 个改写（临时表引用、
  extract-date、嵌套 CTE）、2 个锁获取、CTE 语法校验、warning 清理、
  用户变量赋值、3 个 parsed AST 分支、事务命令。为了只调用一次 Dispatch 且
  保持顺序，这些全部转成 handler（改写/锁/校验各自一个），不得跳过或重排。
  代价：Task 9 的 handler 数量（18）多于 brief 隐含的 4-5 个。
- R29: Dispatch 返回后 `executeQuery` 必须用 `ctx.RawQuery` 回写本地 `query`
  变量，否则链内改写对后续 944+ 的代码不可见（Dispatch 无法改调用方局部变量）。
- R30: 可能失败的 handler 返回 err 而不自行发错误结果，由调用方按
  brief Step 4 的片段设置 `metricStatus="error"` 并用 `ctx.ResultType` 发结果；
  自行发成功结果的 handler 保持自发并返回 `(true, nil)`。这样指标状态与
  错误结果都不变。
- Task 9 兼容段真实顺序（823-943）：
  raw-json-value → temporary-table → tablespace → handler-compat →
  temporary-table-rewrite → extract-date-rewrite → nested-cte-rewrite →
  statement-table-lock → global-read-lock → cte-validation → clear-warnings →
  user-variable-assignment → parsed-prepared → parsed-component →
  parsed-replication-admin → sql-prepared → transaction-command → xa-compat。
- Task 8: complete (commits df9678f..feb7b68, review clean; 3 minors deferred).
  Reviewer confirmed order/rewrite-propagation/first-handled/duplicate-panic semantics,
  nil-safe Dispatch, and field-only change to executor.go.
- Task 8: minors (deferred): order-snapshot test derives `want` from the same slice it
  registers (must hardcode names when Task 9 fills the list); rewrite detection is a
  before/after diff (a handler writing the value it already held while `query` arg differs
  won't propagate); `handlers` field and `defaultStatementHandlers` unused until Task 9.
- Task 9: base feb7b68. ExecutionContext currently lacks `ResultType` and `cleanups`;
  `Result.ResultType` is a `string` (`common.RESULT_TYPE_QUERY = "QUERY"`), so the new
  field must be `ResultType string`. All executeQuery call sites pass a non-nil ctx;
  unguarded `ctx.RawQuery` writes already assume non-nil — do not add nil paths.
- R31: Task 11 brief 的“每个 handler 的 `Priority` 按旧顺序赋值”与设计文档冲突
  （§4.4 明确没有 Priority，`Phase` 不参与排序，注册顺序即唯一排序依据）。
  以设计为准：不新增 Priority；Task 10/11 只按位置插入 `defaultStatementHandlers`。
- R32: Task 11 brief 说 `executeQuery` 只保留 `pipeline.Run`，但 pipeline 是 Task 12
  才创建。Task 11 结束时 `executeQuery` 应只调用 `e.handlers.Dispatch` 加既有
  生命周期代码；Task 12 再替换为 `pipeline.Run`。代价：Task 11 结束时行数目标可能
  略超 150 行，以实际为准并在报告中说明。
- R33: Task 10/11 的 `CanHandle` 依赖 `ctx.Parsed.Family`，但存在 `ctx.Parsed == nil`
  的路径（如未走 staged parser）。回退顺序：`ctx.Parsed.Family` →
  `sqlparser.ClassifyStatement(query)` → 原函数自身识别；不得新增解析器。
- R34: Task 10/11 迁移时，`executeQuery` 中位于 handler 之前/之间的非 handler 逻辑
  （`ensureParsedStatement`、`ctx.Cfg`/权限、metric 分支、`applyViewExecutionSecurity`
  等）保持原位；只有在旧顺序中等价于“下一个分支”的调用才进链。顺序快照必须继续
  与旧代码逐项一致（Task 9 的 18 项是前缀）。
- Task 9: implementer DONE, commit 0f8dd6b; 18 handlers in legacy order; full suite =
  40 baseline failure names exactly; CI build OK.
- Task 9: review round 1/5 — Approved with 2 Important open: (1) handlers 1-4 error paths
  now set metricStatus="error" where legacy recorded success; (2) CTE validation
  Result.Message now carries the wrapped ExecutionError text instead of the raw parse text.
  Fix dispatched: handlers 1-4 emit their own error results and return (true, nil);
  add `ctx.ResultMessage` override used by post-dispatch error emission.
- Task 9: minors (deferred): lazy per-statement registry build for literal `&XMySQLExecutor{}`
  fixtures; variadic `defaultStatementHandlers(...*XMySQLExecutor)` to keep Task 8's no-arg
  snapshot test compiling; order test hardcodes names instead of an awk-derived fixture.
- R35: Task 10/11 的原始边界不可执行。Task 9 只迁移了 executor.go:823-943 的 18 个
  调用点；在该 dispatch 与解析之间仍有 **34 个 `if handled` 块和 5 个改写**
  （executor.go:844-1239）。SELECT/DML handler 必须排在这些块之后才能保持优先级，
  因此必须先迁移它们。重定义：
  - Task 10 = pre-parse 兼容块 A：调用 1-26（parsed admin、admin compat、stored
    objects、alter/partition/tablespace/fulltext/spatial 等）及其间改写；
  - Task 11 = pre-parse 兼容块 B：调用 27-51（window/CTE/相关子查询/视图/P_S/
    information_schema/set-operation/In/quantified 改写）；
  - Task 11b = 解析 + 结构化 switch（Select/Union/Insert/Update/Delete/DDL/DBDDL/
    Show/Explain/Set/Use/default）；
  - Task 12-15 保持不变。代价：任务数从 15 增至 16，但每个任务的顺序更可验证。
- R36: 10/11/11b 每次都只在 `defaultStatementHandlers` 末尾按现有代码位置追加，
  顺序快照同步递增；Task 11b 完成后 `executeQuery` 只保留生命周期代码。
- R37: 实现者代理在修复轮 1 中因 API 402（余额不足）中断，改动已落盘但未提交、
  未运行全量。由控制端完成验证/提交，再按 fix-loop 做限定范围复审。代价：控制端
  触及代码，但复审仍是独立代理。
- Task 9: fix round 1/5 (2 addressed, 0 open; commits 0f8dd6b..04307dd).
- Task 9: complete (commits feb7b68..04307dd, review clean after 1 fix round).
- R38: Task 10 边界 = executor.go:848-1047（parsed admin → raw drop table），27 个
  handler，追加在现有 18 个之后。逐块保持 metric 语义：旧代码在错误分支设置
  `metricStatus="error"` 的块，handler 返回 err 由调用方发；旧代码不设置 metric 的块
  （raw standalone index），handler 自行发错误并返回 (true,nil)。不在本任务迁移
  1048 之后的内容。
- Task 10: complete (commits 04307dd..c796a72, review clean; 2 minors deferred).
- Task 10: minors (deferred): defensive `ctx != nil` guards where legacy dereferenced
  directly; `compat-show-full-tables-raw` predicate likely unreachable with the staged parser.
- R39: Task 11 前必须升级结果发射契约，因为新块中大多数 **不** 设置
  `metricStatus="error"`，部分要求空 Message（advanced/simple window、rewrite error
  分支）或自定义 Message（info-schema、derived、set-op、subquery 改写）。
  决定：
  - `ExecutionContext.MetricError bool` — handler 返回 err 时，仅当旧分支设置过
    `metricStatus="error"` 才置 true；
  - `ExecutionContext.ResultMessage *string`（由 string 改为指针）— nil 表示用
    `err.Error()`，非 nil 表示精确 Message（可为空串）；
  - 调用方发射：`if ctx.MetricError { metricStatus="error" }`；message 按上规则。
  - 现有 18 个返回 err 的 handler 必须补 `MetricError=true`（凡旧分支设置过 metric），
    CTE handler 的 ResultMessage 改为指针；现有测试同步更新。
  代价：Task 11 的 diff 包含这次契约升级，但它消除 R30 的以偏概全。
- R40: Task 11 边界 = 当前 executor.go:848-1068（general window → 第二个 XA 兼容），
  28 个 handler；顺序快照变为 73 项。解析代码（1072 起）留给 Task 11b。
- Task 11: implementer COMPLETE, commit 8e3e6b8; executor.go 1184 lines; full suite =
  40 baseline failure names exactly; CI build OK.
- Task 11: review round 1/5 — 1 Critical open: `advanced-window` handler missing
  `ctx.MetricError = true` (legacy set metricStatus="error"); the contract test pinned
  `wantMetric: false`, encoding the bug; empty-message test did not assert the flag.
  Fix dispatched. 27/28 blocks and the whole Part-1 contract otherwise verified.
- Task 11: minors (deferred): implementer-flagged pre-existing inert paths —
  `rewrite-simple-in` misses ordinary spaced IN (findPredicateCall requires adjacent
  operator); `correlated-subquery`'s `sqlHasQualifierDot` always false; advanced-window
  shadowed by general-window in the real order.
- Task 11: fix round 1/5 (1 addressed, 0 open; commits 8e3e6b8..f2bbf43).
- Task 11: complete (commits c796a72..f2bbf43, review clean after 1 fix round;
  executor.go 1184 lines).
- Task 11: minor (deferred): full-suite runs show event/P_S history flakes under load
  (TestInformationSchemaProfilingAppliesHistoryFilters, TestSQLEventProgramSummary*,
  TestStoredObjectCreateIfNotExists*, TestSQLEventOnCompletion*); all pass in isolation.
- R41: Task 11b 边界 = executor.go:850-1057（解析 + 结构化 switch），新增 13 个 handler
  （74-86），顺序快照 86 项。新增 `ctx.Statement sqlparser.Statement`。所有结构化
  handler 自行发结果并返回 (true,nil)；解析失败返回 err（MetricError=false，
  Message="Failed to parse SQL statement"）。完成后 executeQuery ≤ ~150 行。
- Task 11b: complete (commits f2bbf43..60835e1, review clean; 3 minors deferred).
  Reviewer confirmed production and snapshot both use `allStatementHandlers` (86);
  `defaultStatementHandlers` is the pinned 73-name compat segment; deletion exactly
  208 lines; DML/union/use/unsupported semantics identical.
- Task 11b: minors (deferred): unreachable post-dispatch RawQuery sync; executeQuery
  168 lines (excess is pre-existing metrics scaffolding); ctx.ResultType persists after
  parse error (cosmetic, per-query ctx).
- Task 12: base 60835e1. `TestExecutionContextCleanupsRunLIFO` already exists (Task 9) —
  do not duplicate it in the pipeline test file; assert the existing behavior instead.
- R42: Task 13 范围收窄。设计文档说搬 `PerformanceSchemaService`，计划说 `ObservabilityService`；
  两者都暗示搬 193 个 P_S 函数。裁决：只搬 pipeline 实际依赖的 6 个生命周期方法
  （`beginActiveStatement`、`recordQueryErrorCode`、`performanceSchemaConsumerEnabled`、
  `performanceSchemaInstrumentSetting`、`performanceSchemaMemoryInstrumentEnabled`、
  `performanceSchemaStatementSettingForSession`）到 `ObservabilityService`；
  `XMySQLExecutor` 保留同名转发方法（签名不变）。其余 P_S 视图/设置函数留在
  `executor_performance_schema.go`（Task 2 已完成文件级隔离）。
  理由：边界落在生命周期接缝上，避免 193 个方法批量改名的高回归风险且无行为收益。
  代价：未逐字满足计划的“其余 P_S 方法通过 e.observability 访问”，在最终报告注明。
- R43: 接受 Task 12 的 handler 解析偏差：`Run` 优先读 `p.executor.handlers`（运行时可变），
  而不是 brief 的 `p.handlers`。复审确认这是保持旧行为的**必要**改动
  （`TestCompatibilityChainEmptyMessageErrorEmission` 会在构造后替换 handler 注册表）。
  代价：字段略冗余，三路回退稍复杂。
- Task 12: implementer COMPLETE, commit 505c3ba; 复审确认逐语句搬移、defer 顺序与捕获语义
  完全一致，forwarder 与构造器接线正确，无新增数据竞争。
- Task 12: review round 1/5 — Approved with 1 Important: 两个 pipeline 测试驱动的是
  `XMySQLEngine.ExecuteQuery`（独立路径），对 `Run` 是空覆盖。已派发仅测试的修复轮。
- Task 12: minors (deferred): literal-executor 测试只断言 NotPanics；`pipeline.handlers`
  在生产路径与 `executor.handlers` 冗余，三路回退偏绕。
- Task 12: fix round 1/5 (1 addressed, 0 open; commits 505c3ba..3339dd4).
  复审确认两个测试现在驱动 `*XMySQLExecutor.executeQuery`，删除 metric defer 或
  close(results) 会失败；literal 测试补充了 dispatch 断言。
- Task 12: complete (commits 60835e1..3339dd4, review clean after 1 fix round).
- Task 13: base 3339dd4. 6 个方法中 `beginActiveStatement` 会调用
  `performanceSchemaStatementSettingForSession`/`performanceSchemaInstrumentSetting`；
  一起迁移后内部调用改为 `s.`，其余外部引用保留 facade。
- R44: Task 14 范围裁决。brief 引用的 `ddlHandler`/`Priority` 不存在；真实入口是
  `executeDDL`（executor_ddl_statements.go:545）的 action switch。Task 14 只包装
  alter/drop/truncate 三个 action，在 `executeDDL` 内按 `stmt.Action` 选择 Command；
  create 与 default 保持原样。RENAME 不包装：它位于 `executeRawAlterCompatibility`
  深处的解析+加锁+原子改名路径，抽出会移动锁/解析逻辑，违反“只做组织边界”。
  `Validate` 暂为纯空实现并注明：现有校验嵌在执行路径中，提前校验会改变错误
  顺序与文本。代价：rename 没有 Command；Validate 不是实际预检。
- Task 13: complete (commits 3339dd4..926626a, review clean; 3 minors deferred).
  Reviewer verified body equivalence, nil semantics on reachable paths, token/removal
  semantics, uncached non-mutating accessor, pipeline order/timing, and deletion-only
  P_S diff.
- Task 13: minors (deferred): one moved method lacks an `s == nil` guard (unreachable —
  accessor/constructor never return nil); facade-delegation test partly tautological;
  `beginActiveStatement` binds a local `executor` alias (behavior-identical).
- Task 14: complete (commits 926626a..a2cdbea, review clean; 2 minors).
  Reviewer verified selection/args/log ordering/emission/fall-through; only the single
  production caller of `executeDDL` is the structured handler chain.
- Task 14: minors: misleading comment in `TestDDLCommandsPreserveResults` (it uses the
  engine inline path) — fold the comment fix into Task 15; no direct test for
  `executeDDL` create/default fall-through (verified textually).
- R45: 最终报告必须写明双路径事实：`XMySQLEngine.ExecuteQuery`（enginx.go:742-1204，
  约 460 行、40 个 `if handled`）是协议分发实际使用的并行内联实现，本次重构只覆盖
  `XMySQLExecutor.executeQuery` 路径；统一双路径属于设计明确推迟的后续计划。
  （Task 15 实测修正：enginx.go:742-1945，1,204 行，48 个 `if handled`。）
- R46: Task 15 的 API diff 有 1 个新增（`SetReplicationControlForTesting`，R25 引入）。
  该符号只被同包测试使用，改为非导出 `setReplicationControlForTesting`，使
  `XMySQLExecutor` 导出方法面零差异，满足计划的“公开 API diff 为空”。
  代价：若外部包曾依赖该注入点会编译失败（grep 确认没有）。
- Task 15: complete (commits a2cdbea..ce62a1b, including c52e92b report, 38f60dc
  rollback-range doc fix, ce62a1b API-surface fix). Final report at
  docs/superpowers/specs/2026-12-08-executor-refactor-report.md.
- Final verification: engine 1970 pass / 42 fail / 2 skip; extras =
  TestEngineSourceReplicaReconnectsAfterSourceRestartWithoutDuplicateTransactions
  (R21) and TestInformationSchemaProfilingAppliesHistoryFilters; 0 baseline names missing.
- Final whole-branch review (opus): Ready to merge = Yes; 0 Critical, 0 Important,
  7 Minor. Triage: none must be fixed before merge; recommended cheap cleanups 1-4.
- Final fix wave dispatched to apply all 7 minors (stale comment, orphan doc comment,
  tautological order test, dead RawQuery sync, report table note, P_S 6,490-line note,
  observability nil-receiver comment correction).



