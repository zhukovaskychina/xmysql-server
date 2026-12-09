# XMySQLExecutor 解耦设计（方案 B）

日期：2026-12-08
状态：待评审
范围：`server/innodb/engine/executor.go` 及其协作对象
关联计划：[executor-decomposition plan](../plans/2026-12-08-executor-decomposition.md)

## 1. 背景

`server/innodb/engine/executor.go` 目前 27,087 行、749 个顶层函数，其中
`XMySQLExecutor` 有 405 个方法和 186 个字段。`executeQuery` 单函数约 900 行，
包含 52 处顺序 `if handled, err := e.executeXxx(...)` 分发。Performance Schema
相关函数 193 个，复制 hook 字段 33 个，直接 metadata 文件 I/O 调用 83 处。
仓库中有 109 个文件引用 `XMySQLExecutor`。

这不是“文件太大”的排版问题，而是 God Object 导致的：

- **Divergent Change**：P_S、DDL、事务、复制、权限各自都要改同一个类；
- **Shotgun Surgery**：一个行为变更要同时修改多个巨型函数；
- **测试困难**：无法单独构造一个职责的依赖，只能构造整个执行器。

## 2. 目标与非目标

### 2.1 目标

1. `XMySQLExecutor` 退化为稳定的 Facade，公开 API 不变。
2. 把职责拆成边界清晰的协作对象，每个对象可独立测试。
3. `executeQuery` 的顺序分发改为显式、可排序、可验证的 Handler 链。
4. 元数据读写、复制事件、事务状态、可观测性分别收敛到独立接口。
5. 每一步都可独立编译、独立运行测试、独立回滚。

### 2.2 非目标（本阶段不做）

- 不新增或修改任何 SQL 语义、错误码、结果集内容。
- 不解决 regex/AST 双解析路径。
- 不解决 `storage_integrated` 与 `manager` 双写路径。
- 不拆 Go 子包（`engine/execution` 等），先把同包文件边界稳定下来。
- 不做性能优化；重构前后应有相同的性能量级。
- 不删除任何现有公开方法；废弃只做标记，不做移除。

### 2.3 成功标准

| 指标 | 目标 |
|---|---|
| `executor.go` 行数 | ≤ 1,500（仅 Facade、构造、依赖装配） |
| 本次重构涉及的文件行数 | ≤ 3,000；不要求已有的 `select_executor.go`、`volcano_executor.go` 达标 |
| `executeQuery` 行数 | ≤ 150 |
| Handler 顺序 | 有显式注册表与顺序快照测试 |
| 公开 API | `XMySQLExecutor` 现有导出方法签名不变；新增协作类型允许 |
| 行为 | 相对基线无新增失败；特征测试（golden）全绿 |
| 单步回滚 | 每个任务一个 commit，可单独 revert |

**基线口径：** 任务 1 记录当前测试的通过/失败/跳过集合。后续任务的
通过标准是“不新增失败”，而不是“所有历史失败都修好”。修复既有失败
不属于本计划。

## 3. 现状结构

请求路径：

```
XMySQLEngine.ExecuteQuery
  → XMySQLExecutor.ExecuteWithQuery
    → executeQuery(ctx, session, query, db, results)   // ~900 行
      → 顺序 rewrite 钩子（charset、sysvar、JSON、date、CTE、user vars）
      → 顺序 compatibility handler（52 处 handled 分支）
      → executeSelectStatement / executeInsertStatement / ... / executeDDL
        → SelectExecutor / StorageIntegratedDMLExecutor / VolcanoExecutor
      → 结果写入 results channel
```

`XMySQLExecutor` 当前承担七类职责：

1. 查询生命周期与指标（statement、CPU、慢查询、P_S history）
2. Performance Schema / Information Schema 视图与 SET 修改
3. 事务命令、autocommit、savepoint、XA、事务日志
4. 复制命令与 33 个 hook/provider
5. DDL / ALTER / 外键 / CHECK / 视图 / 存储对象
6. 元数据文件读写
7. 会话级临时表、权限、系统变量、用户变量

## 4. 目标结构

### 4.1 总览

```
XMySQLExecutor (Facade，公开 API 不变)
├── pipeline        *ExecutionPipeline      // Template Method
├── handlers        *HandlerRegistry        // Chain of Responsibility
├── metadata        MetadataRepository      // Repository
├── transactions    *TransactionService     // State + Service
├── replication     ReplicationControl      // Mediator / Event Sink
├── observability   *ObservabilityService   // Observer
├── schema          *SchemaService          // Command
├── storage         *StorageService         // Port / Adapter
└── session         *SessionStateService    // State
```

Facade 只负责：接收调用、构造 `ExecutionContext`、把请求交给
`ExecutionPipeline`、保证结果 channel 关闭。所有具体逻辑在协作对象中。

### 4.2 文件布局（同 package，第一阶段）

| 文件 | 职责 | 目标行数 |
|---|---|---|
| `executor.go` | `XMySQLExecutor` 定义、构造、公开 API、依赖装配 | ≤ 1,500 |
| `executor_dependencies.go` | `ExecutorDependencies`、`Set*` 适配器 | ≤ 800 |
| `executor_pipeline.go` | `ExecutionPipeline`、阶段定义、指标/defer 顺序 | ≤ 800 |
| `executor_handlers.go` | `StatementHandler`、`HandlerRegistry`、阶段与排序 | ≤ 600 |
| `executor_handlers_compat.go` | 现有 compatibility handler 的链式适配 | ≤ 2,500 |
| `executor_handlers_select.go` | SELECT/集合运算/CTE/子查询/窗口 handler | ≤ 2,500 |
| `executor_handlers_dml.go` | INSERT/UPDATE/DELETE handler | ≤ 1,200 |
| `executor_handlers_ddl.go` | DDL/ALTER/视图/存储对象 handler | ≤ 3,000 |
| `executor_handlers_show.go` | SHOW/EXPLAIN/系统变量 handler | ≤ 1,500 |
| `executor_handlers_transaction.go` | 事务命令与 savepoint handler | ≤ 1,500 |
| `executor_handlers_replication.go` | 复制与 XA handler | ≤ 1,500 |
| `executor_metadata.go` | `MetadataRepository` 实现 | ≤ 1,500 |
| `executor_transaction.go` | `TransactionService`、`SessionTransactionState` | ≤ 1,500 |
| `executor_replication.go` | `ReplicationControl` 实现与适配器 | ≤ 1,500 |
| `executor_observability.go` | `ObservabilityService`、P_S 生命周期 | ≤ 3,000 |
| `executor_performance_schema.go` | P_S 视图/设置/修改 | ≤ 5,000（本阶段允许偏大） |
| `executor_schema.go` | `SchemaService`、DDL Command | ≤ 3,000 |
| `executor_session.go` | 会话变量、临时表、权限辅助 | ≤ 1,500 |

> 说明：Go 没有 partial class，但同 package 多文件是零风险的机械拆分。
> 本阶段不拆子包，避免 import cycle 和导出 API 变更。

**本阶段暂缓的文件**（见实施计划的“暂缓条目”）：

- `executor_dependencies.go`：`ExecutorDependencies` 全量字段收敛留到下一轮；
  本阶段只收敛 metadata、replication、observability 三类依赖。
- `executor_session.go`：会话变量与临时表先随 `executor_handlers_compat.go` 存放。
- `executor_schema.go`：实施计划命名为 `executor_schema_commands.go`，只做 Command 适配。
- `StorageService`：依赖双写路径的决策，本阶段不动。

### 4.3 关键接口

```go
// StatementHandler 是责任链中的一个节点。
// CanHandle 必须无副作用、可重复调用。
// Execute 自己负责写结果 channel 或返回 error；handler 可以改写
// ctx.RawQuery 并返回 handled=false，让链继续。
type StatementHandler interface {
    Name() string
    Phase() HandlerPhase // 仅用于文档/调试，不参与排序
    CanHandle(ctx *ExecutionContext, query string) bool
    Execute(ctx *ExecutionContext, query, databaseName string, results chan *Result) (handled bool, err error)
}

type HandlerPhase int

const (
    PhasePreRewrite HandlerPhase = iota
    PhaseSession
    PhaseTransaction
    PhaseCompatibility
    PhaseStructuredExecution
    PhaseFallback
)
```

**结果语义（builder check 决议 1）：**

- handler 若消费语句，必须自己把 `*Result` 写入 `results`，并把使用的
  `ResultType` 记录到 `ctx.ResultType`；随后返回 `handled=true`。
- handler 若只改写语句，设置 `ctx.RawQuery` 后返回 `handled=false`。
- pipeline 在每次 handler 返回后，若 `ctx.RawQuery` 与当前 `query` 不同，
  更新 `query` 再继续。
- handler 返回 `err != nil` 且 `handled=true` 时，pipeline 用
  `ctx.ResultType` 发出错误结果；若 handler 已自行发出错误结果，返回
  `handled=true, err=nil` 避免重复。
- 不要求把现有“返回 `*SelectResult`/`*DMLResult`”的分支改成统一结构；
  handler 内部保留原有转换。

```go
// ExecutionPipeline 固定阶段顺序，handler 只填充其中的 Dispatch 阶段。
type ExecutionPipeline struct {
    handlers *HandlerRegistry
    executor *XMySQLExecutor // 过渡期依赖；Task 13 后再逐步收窄
    metadata MetadataRepository
}

func (p *ExecutionPipeline) Run(ctx *ExecutionContext, session server.MySQLServerSession, query, databaseName string, results chan *Result)
```

```go
// MetadataRepository 只负责表元数据内容与原子写。
type MetadataRepository interface {
    DataDir() string
    ReadFile(path string) ([]byte, error)
    WriteFileAtomic(path string, data []byte) error
    ReadTableMetadata(path string) (map[string]interface{}, error)
    WriteTableMetadataAtomic(path string, metadata map[string]interface{}) error
}

// MetadataFS 负责目录与文件生命周期；与 MetadataRepository 分开，
// 避免把仓库接口膨胀成 os 包。
type MetadataFS interface {
    ReadDir(path string) ([]os.DirEntry, error)
    Stat(path string) (os.FileInfo, error)
    MkdirAll(path string, perm os.FileMode) error
    Remove(path string) error
    RemoveAll(path string) error
    Rename(oldPath, newPath string) error
    Create(path string) (*os.File, error)
}
```

builder check 决议 5：83 处 I/O 中，内容读写进 `MetadataRepository`，
目录/`Stat`/`Remove`/`Rename`/`MkdirAll` 进 `MetadataFS`。两者都由默认
实现包装 `os`，价值在于集中 Windows rename 语义和可注入故障，而不是
制造一层空转发。

```go
// ReplicationControl 收敛 33 个 hook/provider。
type ReplicationControl interface {
    Status() replication.StatusSnapshot
    StatusForChannel(channel string) (replication.StatusSnapshot, error)
    Source() *replication.Source
    Replica() *replication.Replica
    Commit(statements []replication.Statement) error
    CommitTransaction(changes []replication.RowChange, statements []replication.Statement) error
    XAPrepare(id string, identity replication.XAIdentity, changes []replication.RowChange, statements []replication.Statement) error
    XACommit(id string, identity replication.XAIdentity) error
    XARollback(id string, identity replication.XAIdentity) error
}
```

```go
// SessionTransactionState 包装现有 session 参数，不改变存储位置。
type SessionTransactionState struct {
    session server.MySQLServerSession
}

func (s *SessionTransactionState) Active() bool
func (s *SessionTransactionState) Autocommit() bool
func (s *SessionTransactionState) Isolation() string
func (s *SessionTransactionState) ReadOnly() bool
func (s *SessionTransactionState) HasDML() bool
func (s *SessionTransactionState) JournalActive() bool
func (s *SessionTransactionState) Savepoints() []sessionSavepoint
func (s *SessionTransactionState) AddSavepoint(name string)
func (s *SessionTransactionState) Clear()
```

builder check 决议 4：本阶段**不替换**现有的 112 处直接字段访问。
`SessionTransactionState` 是新增的类型化视图，先供 helper 和后续代码使用；
旧代码可以继续直接读 `transaction_dml_state` 参数。这样不会改变存储格式，
也不会产生“为了包装而包装”的贫血对象。等直接访问迁移完成后，再考虑
把它变成唯一入口。

### 4.4 Handler 注册与排序

现有 52 处顺序分支的顺序就是语义。迁移时把它显式化为：

```go
func defaultHandlers(e *XMySQLExecutor) []StatementHandler {
    return []StatementHandler{
        // PhasePreRewrite
        newCharsetRewriteHandler(e),
        newSystemVariableRewriteHandler(e),
        newJSONValueRewriteHandler(e),
        // PhaseSession
        newUseHandler(e),
        newSetHandler(e),
        newDirectSystemVariableSelectHandler(e),
        // PhaseTransaction
        newTransactionHandler(e),
        // PhaseCompatibility：顺序必须与旧 executeQuery 完全一致
        newJSONValueCompatHandler(e),
        newTemporaryTableCompatHandler(e),
        // ...
        // PhaseStructuredExecution
        newSelectHandler(e),
        newInsertHandler(e),
        newUpdateHandler(e),
        newDeleteHandler(e),
        newDDLHandler(e),
        newShowHandler(e),
        newAdminHandler(e),
    }
}
```

`HandlerRegistry` **严格按注册顺序执行**；`Phase` 只用于文档和调试，
不参与排序，也不提供 `Priority`。旧 `executeQuery` 的 52 个分支顺序就是
唯一排序依据（builder check 决议 2）。注册表测试要求：

1. 每个 handler 的 `Name()` 唯一；
2. 注册顺序与旧 `executeQuery` 的 52 个分支顺序逐项一致（快照测试锁定）；
3. 同一函数在旧代码中多次出现时，每次出现一个独立 handler，名称区分；
4. 每个 handler 至少有一个命中用例和一个不命中用例；
5. `CanHandle` 连续调用两次结果一致且无副作用。

## 5. 迁移策略

采用 Strangler Fig：先加新接缝，再逐步把实现搬进去，旧入口始终可用。

### 阶段 0：基线

- 固定 Go 工具链与 `-count=1`。
- 运行并记录现有测试基线。
- 为代表性 SQL 建立特征测试（结果集、错误码、影响行数、warning 数）。
- 记录 `executor.go` 的函数清单与行号，作为搬迁对照表。

### 阶段 1：机械拆分

- 按第 4.2 节把函数搬到新文件，不改变任何签名和逻辑。
- 只做 `git mv` 级别的移动；每搬一组编译一次。
- 完成后 `executor.go` 只剩 Facade、构造、装配。

### 阶段 2：MetadataRepository

- 新增接口与默认实现。
- 把 83 处文件 I/O 替换为 `e.metadata.*`。
- 不改调用顺序、不改错误包装文本。

### 阶段 3：ReplicationControl

- 新增接口与实现。
- 现有 `SetReplication*` 方法保留为适配器，内部写同一个 control。
- 33 个字段收敛为 `replication ReplicationControl` + 少量测试注入点。

### 阶段 4：SessionTransactionState

- 新增类型，包装现有 session 参数。
- 先提供方法，再把 helper 函数改为委托。
- 不改变 session 参数的 key 和值格式。

### 阶段 5：Handler 链

- 先实现 `StatementHandler`、`HandlerRegistry`、顺序快照测试。
- 按族迁移：compat → select → dml → ddl → show → transaction → replication。
- 每迁移一族，删除 `executeQuery` 中对应的 `if handled` 块。
- 迁移完成时 `executeQuery` 只调用 `pipeline.Run`。

### 阶段 6：ExecutionPipeline

- 把指标、CPU、statement history、journal、锁、权限等生命周期移入 pipeline。
- 保留 defer 顺序：结果 channel 关闭必须在指标记录之后。
- 为每个阶段加最小测试（成功、错误、提前返回、panic 恢复）。

### 阶段 7：Observability / P_S

- 把 P_S 相关方法搬到 `PerformanceSchemaService`。
- 先搬纯函数，再搬需要 executor 状态的方法。
- 保留 `PerformanceSchemaConsumerEnabled`、`RecordProtocolCommand` 等公开方法为 Facade 委托。

### 阶段 8：DDL Command

- 把 ALTER/DROP/RENAME/TRUNCATE 的“解析—校验—执行—持久化”包装为 Command。
- 先包装，不重写内部逻辑；Command 只是组织边界。
- 外键/CHECK 校验保持在原处，避免语义漂移。

### 阶段 9：收尾

- 删除 Facade 上不再使用的字段与私有方法。
- 更新架构文档与 `docs/README.md` 的模块入口。
- 做一次公开 API diff 与全量测试。

## 6. 风险与缓解

| 风险 | 影响 | 缓解 |
|---|---|---|
| Handler 顺序改变 | SQL 语义变化、隐藏回归 | 顺序快照测试；按旧代码逐条对照；每族单独迁移 |
| `CanHandle` 产生副作用 | 重复执行、锁重复获取 | 检测逻辑只做纯判断；需要执行才能判断的 handler 走 `Execute` 返回 handled |
| defer 顺序改变 | 指标丢失、channel 提前关闭 | Pipeline 内固定 defer 顺序；专项测试 |
| 错误文本/错误码变化 | 客户端兼容性回归 | 特征测试锁定 error message 与 code |
| 公开 API 变化 | 109 个引用文件编译失败 | 保留所有导出方法与签名；只加不改 |
| 会话状态存储位置改变 | 事务/预处理语句行为变化 | `SessionTransactionState` 只包装，不换存储 |
| 与进行中的文档/功能改动冲突 | 合并困难 | 阶段 1 机械拆分先落地；后续每步小 commit |
| 测试本身依赖私有方法 | 搬迁时编译失败 | 同 package 内搬迁，不改名；必要时加转发方法 |

## 7. 验证方式

每个任务完成时必须执行：

```bash
go build ./...
go test -count=1 ./server/innodb/engine ./server/dispatcher ./server/net ./server/protocol
```

阶段 1、5、6 额外执行：

```bash
go test -count=1 -run 'TestP0|TestCompatibility|TestTransaction' ./server/innodb/engine
```

特征测试至少覆盖：

- `SELECT`：单表、JOIN、聚合、HAVING、DISTINCT、UNION、CTE、窗口、子查询
- `INSERT/UPDATE/DELETE`：单行、多行、ON DUPLICATE KEY、事务内
- `DDL`：CREATE/ALTER/DROP/RENAME/TRUNCATE、外键、CHECK、视图
- `SHOW` / `EXPLAIN` / `SET` / `USE`
- 事务：BEGIN/COMMIT/ROLLBACK/SAVEPOINT/XA
- `INFORMATION_SCHEMA` / `PERFORMANCE_SCHEMA` 代表性查询
- 错误路径：语法错误、权限错误、锁冲突、只读拒绝

## 8. 回滚

- 每个任务一个独立 commit，提交信息带 `refactor(engine):` 前缀。
- 阶段 1 的机械拆分可整体 revert，不影响行为。
- 阶段 2 之后每个任务都保持旧入口可用；回滚单个任务即可恢复。
- 不进行跨任务的批量重命名，避免回滚牵连。

## 9. Builder check 决议（2026-12-08）

独立评审代理提出的 7 个问题及决议：

1. **Handler 结果契约**：handler 自己写 `results`，并把 `ResultType` 记录在
   `ctx.ResultType`；只做改写的 handler 修改 `ctx.RawQuery` 并返回
   `handled=false`。pipeline 不假设统一结果结构。
2. **顺序**：严格按注册顺序执行，`Phase` 只是标签，不排序。同一函数在旧代码
   出现多次则建多个 handler。
3. **锁与延迟清理**：`applyViewExecutionSecurity`、warning 清理、最终解析
   留在 pipeline 的 pre-dispatch 阶段；`acquireStatementTableLocks` 和
   `acquireGlobalReadLockForStatement` 作为原位置的 handler，把 unlock 函数
   追加到 `ExecutionContext.cleanups`。pipeline 在返回前按 LIFO 执行
   `cleanups`，因此 unlock 仍在 metrics/journal defer 之前运行。
4. **SessionTransactionState**：共存，不替换现有 112 处直接访问；新增类型
   化视图供 helper 使用。
5. **MetadataRepository 边界**：内容读写与原子写进 `MetadataRepository`；
   目录/`Stat`/`Remove`/`Rename`/`MkdirAll` 进 `MetadataFS`。
6. **基线口径**：通过标准是“相对任务 1 基线无新增失败”；修复既有失败不在
   范围内。P_S 测试依赖同 package 私有字段，因此相关服务必须留在
   `package engine`，不拆子包。
7. **成功标准范围**：公开 API 不变仅指 `XMySQLExecutor` 现有导出方法；
   新增协作类型允许。行数上限只针对本次重构涉及的文件，不要求已有的
   `select_executor.go`、`volcano_executor.go` 达标。

## 10. 明确留给实现者的决定

- Handler 的 `Priority` 具体数值。
- 各文件的最终行数分配（以职责边界为准，不强行凑数）。
- `MetadataRepository` 是否缓存目录列表。
- `ReplicationControl` 的测试注入点如何暴露。
- 是否在阶段 9 之后启动方案 C（拆子包 + 统一双路径）。

## 11. 批准条件

评审通过后，按关联计划逐任务执行。任何一步改变 SQL 语义、公开 API
或错误文本，都应停止并回到本设计文档更新，而不是在实现中临时决定。
