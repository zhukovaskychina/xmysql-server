# XMySQLExecutor 解耦实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在不改变任何 SQL 语义和公开 API 的前提下，把 `XMySQLExecutor` 从 27k 行 God Object 拆成 Facade + 可独立测试的协作对象。

**Architecture:** 采用 Strangler Fig。先做零风险的机械文件拆分，再依次抽出 MetadataRepository、ReplicationControl、SessionTransactionState，最后把 `executeQuery` 的 52 处顺序分支改为显式 Handler 链和固定阶段的 ExecutionPipeline。

**Tech Stack:** Go 1.24+、标准库、`github.com/stretchr/testify/require`、项目现有测试辅助函数。

**Spec:** `docs/superpowers/specs/2026-12-08-executor-decomposition-design.md`

## Global Constraints

- Go 1.24 或更高；所有测试使用 `-count=1`。
- 不新增第三方依赖。
- 不改变任何公开方法签名、错误文本、错误码、结果集内容。
- 重构期间保持所有代码在 `package engine` 内；不拆子包。
- 不重命名现有函数和方法；搬迁只移动位置。
- 每个任务一个 commit，提交信息以 `refactor(engine):` 开头。
- 不提交或回滚工作区中与本计划无关的已有修改。
- 每个任务结束时 `go build ./...` 与指定测试必须通过。
- 不修 regex/AST 双路径，不修 `storage_integrated`/`manager` 双写路径。

## Review Focus

1. **Handler 顺序**：同一语句命中多个 handler 时（如 `SET` 与 compatibility），必须与旧 `executeQuery` 的分支顺序一致。
2. **错误路径的指标**：任何提前 return 都必须仍记录 statement 错误码与 P_S 历史。
3. **事务状态**：`SET autocommit=0` + DML + `ROLLBACK` 的可见性结果不变。
4. **结果 channel 与 defer 顺序**：调用方 range 到 channel 关闭后，指标与 P_S 记录必须已经可见。
5. **Windows 原子写**：metadata 文件覆盖写必须保持临时文件 + rename 的原子性。

---

### Task 1: 建立行为基线

**Files:**
- Create: `server/innodb/engine/executor_characterization_test.go`
- Create: `docs/superpowers/specs/2026-12-08-executor-baseline.md`
- Test: `server/innodb/engine/executor_characterization_test.go`

**Interfaces:**
- Consumes: `newTestStorageIntegratedExecutor(t, dataDir) *XMySQLEngine`、`mustExecSQL`、`mustQuerySQL`、`newTestMySQLSession`（均在 `package engine` 的测试文件中已存在）。
- Produces: 一组固定的行为快照，后续每个任务都必须保持通过。

- [ ] **Step 1: 记录当前结构指标**

Run:
```bash
wc -l server/innodb/engine/executor.go
grep -c '^func ' server/innodb/engine/executor.go
grep -c '^func (e \*XMySQLExecutor)' server/innodb/engine/executor.go
sed -n '64,256p' server/innodb/engine/executor.go | grep -cE '^\s+[A-Za-z_][A-Za-z0-9_]*\s'
```
Expected: 分别为 27087、749、405、186（允许因当前工作区改动略有差异）。把实际值写入 baseline 文档。

- [ ] **Step 2: 写特征测试**

```go
func TestExecutorCharacterizationMatrix(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, executor, "", "create database app")
	mustExecSQL(t, executor, "app", "create table users (id int primary key, name varchar(20), age int)")
	mustExecSQL(t, executor, "app", "insert into users values (1, 'alice', 20), (2, 'bob', 30)")

	queries := []struct {
		name string
		sql  string
		want [][]interface{}
	}{
		{"select", "select id, name from users order by id", [][]interface{}{{"1", "alice"}, {"2", "bob"}}},
		{"where", "select name from users where age = 30", [][]interface{}{{"bob"}}},
		{"having", "select age from users group by age having count(*) = 1 order by age", [][]interface{}{{"20"}, {"30"}}},
		{"distinct", "select distinct age from users order by age", [][]interface{}{{"20"}, {"30"}}},
		{"union", "select id from users where id = 1 union select id from users where id = 2 order by id", [][]interface{}{{"1"}, {"2"}}},
		{"cte", "with young as (select id from users where age < 25) select id from young", [][]interface{}{{"1"}}},
		{"subquery", "select name from users where id in (select id from users where age = 30)", [][]interface{}{{"bob"}}},
		{"limit", "select id from users order by id limit 1", [][]interface{}{{"1"}}},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, mustQuerySQL(t, executor, "app", tc.sql))
		})
	}
}
```

**注意：** 上表的 `want` 必须以当前代码的真实输出为准。先跑一遍并在失败输出中读取实际值，
确认值本身正确后再写入；不要凭 MySQL 直觉猜格式。项目当前把部分数值/计数结果编码为
二进制字符串（例如现有 `TestP0InsertOnDuplicateKeyUpdate` 中的 `count(*)`），
`aggregate`、`window` 这类列有意不放进第一版矩阵，避免把编码差异误当成回归。

- [ ] **Step 3: 写错误路径与事务特征测试**

```go
func TestExecutorCharacterizationErrorsAndTransactions(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	session := newTestMySQLSession()
	mustExecSessionSQL(t, executor, session, "", "create database app")
	mustExecSessionSQL(t, executor, session, "app", "create table t (id int primary key, v int)")

	missing := <-executor.ExecuteQuery(session, "select * from app.missing", "app")
	require.Error(t, missing.Err)

	mustExecSessionSQL(t, executor, session, "app", "set autocommit=0")
	mustExecSessionSQL(t, executor, session, "app", "insert into t values (1, 10)")
	mustExecSessionSQL(t, executor, session, "app", "rollback")
	require.Empty(t, mustQuerySessionSQL(t, executor, session, "app", "select id from t"))

	mustExecSessionSQL(t, executor, session, "app", "start transaction")
	mustExecSessionSQL(t, executor, session, "app", "insert into t values (2, 20)")
	mustExecSessionSQL(t, executor, session, "app", "commit")
	require.Equal(t, [][]interface{}{{"2"}}, mustQuerySessionSQL(t, executor, session, "app", "select id from t"))
}
```

- [ ] **Step 4: 运行基线**

Run:
```bash
go build ./...
go test -count=1 ./server/innodb/engine
go test -count=1 ./server/innodb/engine -run 'TestP0|TestCompatibility|TestTransaction|TestPerformanceSchema'
```
把命令、耗时、通过/失败/跳过数以及**每一条既有失败的名字**写入 baseline 文档。
后续任务的通过标准是“相对这份基线无新增失败”，不是“历史失败全部修好”。
若基线本身有失败，先在报告里登记，不要在本计划中修复。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor_characterization_test.go docs/superpowers/specs/2026-12-08-executor-baseline.md
git commit -m "refactor(engine): add executor behavior baseline"
```

---

### Task 2: 机械拆分 Performance Schema 与可观测性代码

**Files:**
- Create: `server/innodb/engine/executor_performance_schema.go`
- Create: `server/innodb/engine/executor_active_statement.go`
- Modify: `server/innodb/engine/executor.go`

**Interfaces:**
- Consumes: Task 1 的特征测试。
- Produces: `executor.go` 中不再包含 P_S 方法；方法名与签名不变。

- [ ] **Step 1: 搬移函数**

把以下函数从 `executor.go` **原样**搬到 `executor_performance_schema.go`：

- 所有以 `performanceSchema` 或 `PerformanceSchema` 开头的方法与包级函数；
- `executePerformanceSchema*`、`resetPerformanceSchema*`、`defaultPerformanceSchema*`；
- 仅被上述函数使用的类型：`performanceSchemaSetupSetting`、`performanceSchemaInstrumentMetadata`、`performanceSchemaObjectKey`、`performanceSchemaActorSetting`、`performanceSchemaThreadSetting`、`performanceSchemaActorKey`。

把以下函数搬到 `executor_active_statement.go`：

- `beginActiveStatement`、`activeStatementEvents`、`beginActiveQuery`、`CancelActiveQuery`、`sessionConnectionID`、`recordStatementMetrics`、`recordQueryError*`。

不要改函数体。不要改 import；让 Go 编译器指出缺失或多余。

- [ ] **Step 2: 编译并修正 import**

Run:
```bash
go build ./server/innodb/engine
```
Expected: 通过。若报未定义，说明漏搬了函数；若报 import 未使用，删除该文件的对应 import。

- [ ] **Step 3: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestExecutorCharacterization|TestP0|TestPerformanceSchema'
```
Expected: 全部通过。

- [ ] **Step 4: 记录行数**

Run:
```bash
wc -l server/innodb/engine/executor.go server/innodb/engine/executor_performance_schema.go
```
Expected: `executor.go` 至少减少 6,000 行。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor.go server/innodb/engine/executor_performance_schema.go server/innodb/engine/executor_active_statement.go
git commit -m "refactor(engine): move performance schema code out of executor"
```

---

### Task 3: 机械拆分事务与复制代码

**Files:**
- Create: `server/innodb/engine/executor_transaction.go`
- Create: `server/innodb/engine/executor_replication.go`
- Modify: `server/innodb/engine/executor.go`

**Interfaces:**
- Consumes: Task 2 后的 `executor.go`。
- Produces: 事务与复制方法名、签名不变，位置改变。

- [ ] **Step 1: 搬移事务函数**

搬到 `executor_transaction.go`：

- `normalizedTransactionCommand`、`normalizeStartTransactionOptions`、`normalizedTransactionCompletionOptions`、`IsTransactionCommand`；
- `executeTransactionCommand`、`startChainedTransaction`、`beginImplicitTransactionIfNeeded`、`commitAutocommitTransaction`；
- `beginAutocommitDMLBoundary`、`finishAutocommitDMLBoundary`；
- 所有 `transaction*`、`session*Transaction*`、`*Savepoint*`、`clearSessionTransactionState`、`recordTransactionDMLChanges`、`rollbackSessionTransaction`；
- 类型 `sessionTransactionState`、`sessionSavepoint`。

- [ ] **Step 2: 搬移复制函数**

搬到 `executor_replication.go`：

- `recordReplicationStatement`、`appendReplicationStatement`、`commitReplicationStatements*`、`finishAutocommitReplicationState`、`replicationRowsFromTransactionChanges`；
- 所有 `SetReplication*` 方法；
- `SetReplicaRegistrationProvider`、`SetProcesslistProvider`、`SetSessionKillControl`、`SetSessionQueryKillControl`。

- [ ] **Step 3: 编译并运行测试**

Run:
```bash
go build ./server/innodb/engine
go test -count=1 ./server/innodb/engine -run 'TestExecutorCharacterization|TestTransaction|TestReplication'
```
Expected: 全部通过。

- [ ] **Step 4: Commit**

```bash
git add server/innodb/engine/executor.go server/innodb/engine/executor_transaction.go server/innodb/engine/executor_replication.go
git commit -m "refactor(engine): move transaction and replication code out of executor"
```

---

### Task 4: 机械拆分 DDL、SELECT 与 compatibility 代码

**Files:**
- Create: `server/innodb/engine/executor_ddl.go`
- Create: `server/innodb/engine/executor_handlers_compat.go`
- Create: `server/innodb/engine/executor_handlers_select.go`
- Create: `server/innodb/engine/executor_handlers_dml.go`
- Modify: `server/innodb/engine/executor.go`
- Modify: `server/innodb/engine/select_executor.go`（仅当需要接收搬来的函数）

**Interfaces:**
- Consumes: Task 3 后的 `executor.go`。
- Produces: `executor.go` 只剩 Facade、构造、装配与 `executeQuery` 主干。

- [ ] **Step 1: 搬移 DDL 函数**

搬到 `executor_ddl.go`：

- `parseAlterOptionAST`、`executeRawAlterCompatibility`、`executeCompoundAlterCompatibility`、`executeAlterTableStatement`、`alterTable*`、`persistAlterTable*`；
- 所有 `alter*Metadata`、`validate*ForeignKey*`、`validate*Check*`、`rename*`、`parseDrop*`、`parseRename*`、`renameTablesAtomically`、`executeTruncateTableStatement`、`executeDDL`、`executeDBDDL`。

- [ ] **Step 2: 搬移 compatibility handler**

搬到 `executor_handlers_compat.go`：

- `executeRaw*Compatibility`、`execute*Compatibility`（除 DDL 已搬走的）、`executeTablespaceCompatibility`、`executeHandlerCompatibility`、`executeViewDDL`、`executeStoredObject*`、`executeAccountStatement`、`executeAdmin*`、`executeXACompatibility`、`executeParsed*`、`executeSetStatement`、`executeDirectSystemVariableSelect`。

不要改任何分支顺序；本任务只是移动。

- [ ] **Step 3: 搬移 SELECT 与 DML 函数**

把 `executeSelectStatement` 及 SELECT 辅助函数（集合运算、CTE、子查询重写、窗口、用户变量、`splitUnionQuery` 等）搬到 `executor_handlers_select.go`；把 `executeInsertStatement`、`executeUpdateStatement`、`executeDeleteStatement` 及 DML 辅助函数搬到 `executor_handlers_dml.go`。以“哪个文件已有同类函数”为准，无法判断的辅助函数跟随第一个调用者。搬移后 `executor.go` 只保留 `executeQuery` 主干。

- [ ] **Step 4: 编译、测试、记录行数**

Run:
```bash
go build ./server/innodb/engine
go test -count=1 ./server/innodb/engine -run 'TestExecutorCharacterization|TestP0|TestCompatibility|TestDDL'
wc -l server/innodb/engine/executor.go
```
Expected: 全部通过；`executor.go` ≤ 3,000 行。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor.go server/innodb/engine/executor_ddl.go server/innodb/engine/executor_handlers_compat.go server/innodb/engine/executor_handlers_select.go server/innodb/engine/executor_handlers_dml.go server/innodb/engine/select_executor.go
git commit -m "refactor(engine): move ddl and compatibility handlers out of executor"
```

---

### Task 5: 抽出 MetadataRepository

**Files:**
- Create: `server/innodb/engine/executor_metadata.go`
- Create: `server/innodb/engine/executor_metadata_test.go`
- Modify: `server/innodb/engine/executor.go`
- Modify: 含 metadata 文件 I/O 的 `executor_ddl.go`、`executor_handlers_compat.go`

**Interfaces:**
- Consumes: 现有 `writeMetadataFileAtomic`、`readTableMetadataMap`、`writeTableMetadataMapAtomic`、`os.ReadFile`、`os.WriteFile` 调用点。
- Produces:

```go
type MetadataRepository interface {
	DataDir() string
	ReadFile(path string) ([]byte, error)
	WriteFileAtomic(path string, data []byte) error
	ReadTableMetadata(path string) (map[string]interface{}, error)
	WriteTableMetadataAtomic(path string, metadata map[string]interface{}) error
}

type MetadataFS interface {
	ReadDir(path string) ([]os.DirEntry, error)
	Stat(path string) (os.FileInfo, error)
	MkdirAll(path string, perm os.FileMode) error
	Remove(path string) error
	RemoveAll(path string) error
	Rename(oldPath, newPath string) error
	Create(path string) (*os.File, error)
}

func NewFileMetadataRepository(dataDir string) MetadataRepository
func NewFileMetadataFS() MetadataFS
```

`XMySQLExecutor` 新增字段 `metadata MetadataRepository` 和 `metadataFS MetadataFS`，
在 `NewXMySQLExecutor` 中用 `conf.DataDir` 初始化；若 `conf.DataDir` 为空，
回退到现有 `e.conf.DataDir` 逻辑。

- [ ] **Step 1: 写失败测试**

```go
func TestFileMetadataRepositoryWritesAtomically(t *testing.T) {
	dir := t.TempDir()
	repo := NewFileMetadataRepository(dir)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "db"), 0o755))
	path := filepath.Join(dir, "db", "t.frm")

	require.NoError(t, repo.WriteFileAtomic(path, []byte("first")))
	require.NoError(t, repo.WriteFileAtomic(path, []byte("second")))

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, []byte("second"), raw)
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Len(t, entries, 1, "atomic write must not leave temp files")
}

func TestFileMetadataRepositoryReadMissingFile(t *testing.T) {
	repo := NewFileMetadataRepository(t.TempDir())
	_, err := repo.ReadFile(filepath.Join("missing", "x"))
	require.Error(t, err)
}
```

- [ ] **Step 2: 运行测试确认失败**

Run:
```bash
go test -count=1 ./server/innodb/engine -run TestFileMetadataRepository -v
```
Expected: FAIL，`NewFileMetadataRepository` 未定义。

- [ ] **Step 3: 实现接口并替换调用点**

实现要点：
- `WriteFileAtomic` 保持现有“临时文件 + `Sync` + `Rename`”步骤；Windows 上 rename 前先删除目标文件的行为必须与现有实现一致。
- 内容读写替换为 `e.metadata.*`；`ReadDir`/`Stat`/`Remove`/`Rename`/`MkdirAll`
  替换为 `e.metadataFS.*`。两类分开替换，不要混在一个 commit 里。
- 先替换 `executor_ddl.go` 的调用点，再替换 `executor_handlers_compat.go`。
- 每次替换一组后编译，避免一次改动过大。
- 错误包装文本保持不变。

- [ ] **Step 4: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestFileMetadataRepository|TestExecutorCharacterization|TestP0|TestDDL'
go build ./...
```
Expected: 全部通过。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor_metadata.go server/innodb/engine/executor_metadata_test.go server/innodb/engine/executor.go server/innodb/engine/executor_ddl.go server/innodb/engine/executor_handlers_compat.go
git commit -m "refactor(engine): extract metadata repository"
```

---

### Task 6: 抽出 ReplicationControl

**Files:**
- Create: `server/innodb/engine/executor_replication_control.go`
- Create: `server/innodb/engine/executor_replication_control_test.go`
- Modify: `server/innodb/engine/executor_replication.go`
- Modify: `server/innodb/engine/executor.go`

**Interfaces:**
- Consumes: 现有 33 个 `replication*` 字段与 `SetReplication*` 方法。
- Produces:

```go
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

`XMySQLExecutor` 新增 `replication ReplicationControl`；所有 `SetReplication*` 方法保留，内部写同一个 control。测试注入点保留为 control 的字段或可选 hook。

- [ ] **Step 1: 写失败测试**

```go
type fakeReplicationControl struct {
	commits      int
	lastChanges  []replication.RowChange
	lastStmts    []replication.Statement
}

func (f *fakeReplicationControl) Status() replication.StatusSnapshot { return replication.StatusSnapshot{} }
func (f *fakeReplicationControl) StatusForChannel(string) (replication.StatusSnapshot, error) { return replication.StatusSnapshot{}, nil }
func (f *fakeReplicationControl) Source() *replication.Source { return nil }
func (f *fakeReplicationControl) Replica() *replication.Replica { return nil }
func (f *fakeReplicationControl) Commit(stmts []replication.Statement) error { f.commits++; f.lastStmts = stmts; return nil }
func (f *fakeReplicationControl) CommitTransaction(ch []replication.RowChange, st []replication.Statement) error {
	f.commits++; f.lastChanges = ch; f.lastStmts = st; return nil
}
func (f *fakeReplicationControl) XAPrepare(string, replication.XAIdentity, []replication.RowChange, []replication.Statement) error { return nil }
func (f *fakeReplicationControl) XACommit(string, replication.XAIdentity) error { return nil }
func (f *fakeReplicationControl) XARollback(string, replication.XAIdentity) error { return nil }

func TestReplicationControlReceivesCommit(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	control := &fakeReplicationControl{}
	executor.SetReplicationControl(control)
	require.NoError(t, executor.replication.CommitTransaction(nil, nil))
	require.Equal(t, 1, control.commits)
}
```

- [ ] **Step 2: 运行测试确认失败**

Run:
```bash
go test -count=1 ./server/innodb/engine -run TestReplicationControlReceivesCommit -v
```
Expected: FAIL，`SetReplicationControl` 或 `replication` 字段未定义。

- [ ] **Step 3: 实现并保持旧 setter 兼容**

实现要点：
- 默认实现委托给现有字段；未注入时行为与当前一致。
- `SetReplicationCommitHook` 等旧方法改为设置 control 的对应 hook。
- 复制执行路径只在 commit/XA 点调用 control，不改调用时机。

- [ ] **Step 4: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestReplicationControl|TestReplication|TestExecutorCharacterization'
go build ./...
```
Expected: 全部通过。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor_replication_control.go server/innodb/engine/executor_replication_control_test.go server/innodb/engine/executor_replication.go server/innodb/engine/executor.go
git commit -m "refactor(engine): extract replication control"
```

---

### Task 7: 抽出 SessionTransactionState

**Files:**
- Create: `server/innodb/engine/executor_session_transaction.go`
- Create: `server/innodb/engine/executor_session_transaction_test.go`
- Modify: `server/innodb/engine/executor_transaction.go`

**Interfaces:**
- Consumes: `server.MySQLServerSession`、现有 `sessionTransactionActive`、`sessionAutocommitEnabled`、`sessionTransactionState` 等辅助函数。
- Produces:

```go
type SessionTransactionState struct {
	session server.MySQLServerSession
}

func NewSessionTransactionState(session server.MySQLServerSession) *SessionTransactionState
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

**关键约束：** 不改变 session 参数的 key 和值格式。新类型只做委托访问，
本阶段**不替换**现有的 112 处直接字段访问；旧代码可以继续直接读
`transaction_dml_state` 参数。等直接访问迁移完成后，再考虑把它变成唯一入口。

- [ ] **Step 1: 写失败测试**

```go
func TestSessionTransactionStateWrapsSessionParams(t *testing.T) {
	session := newTestMySQLSession()
	session.SetParamByName("in_transaction", true)
	session.SetParamByName("autocommit", "1")

	state := NewSessionTransactionState(session)
	require.True(t, state.Active())
	require.True(t, state.Autocommit())
}
```

- [ ] **Step 2: 运行测试确认失败**

Run:
```bash
go test -count=1 ./server/innodb/engine -run TestSessionTransactionStateWrapsSessionParams -v
```
Expected: FAIL，类型未定义。

- [ ] **Step 3: 实现委托并替换 helper 内部**

实现要点：
- `sessionTransactionActive`、`sessionAutocommitEnabled` 改为调用 `NewSessionTransactionState(...)`。
- 不改这些 helper 的签名，避免大面积改动。
- 不在新类型里缓存状态；每次读取 session 参数。

- [ ] **Step 4: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestSessionTransactionState|TestTransaction|TestExecutorCharacterization'
go build ./...
```
Expected: 全部通过。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor_session_transaction.go server/innodb/engine/executor_session_transaction_test.go server/innodb/engine/executor_transaction.go
git commit -m "refactor(engine): add typed session transaction state"
```

---

### Task 8: 引入 Handler 框架与顺序快照

**Files:**
- Create: `server/innodb/engine/executor_handlers.go`
- Create: `server/innodb/engine/executor_handlers_test.go`
- Modify: `server/innodb/engine/executor.go`（仅新增字段，不改变执行路径）

**Interfaces:**
- Consumes: Task 4 后的 `executeQuery` 分支顺序。
- Produces:

```go
type HandlerPhase int

const (
	PhasePreRewrite HandlerPhase = iota
	PhaseSession
	PhaseTransaction
	PhaseCompatibility
	PhaseStructuredExecution
	PhaseFallback
)

type StatementHandler interface {
	Name() string
	Phase() HandlerPhase // 仅用于文档/调试，不参与排序
	CanHandle(ctx *ExecutionContext, query string) bool
	Execute(ctx *ExecutionContext, query, databaseName string, results chan *Result) (handled bool, err error)
}

type HandlerRegistry struct {
	handlers []StatementHandler
}

func NewHandlerRegistry(handlers ...StatementHandler) *HandlerRegistry
func (r *HandlerRegistry) Handlers() []StatementHandler
func (r *HandlerRegistry) Dispatch(ctx *ExecutionContext, query, databaseName string, results chan *Result) (handled bool, err error)
```

排序规则：**严格按注册顺序执行**。`Phase` 只是标签，不参与排序；
没有 `Priority`。`Dispatch` 跳过 `CanHandle` 为 false 的 handler；第一个
`Execute` 返回 `handled=true` 的 handler 终止链。若 handler 修改了
`ctx.RawQuery` 并返回 `handled=false`，`Dispatch` 用新 query 继续下一个
handler。

- [ ] **Step 1: 写失败测试**

```go
type stubHandler struct {
	name    string
	phase   HandlerPhase
	match   bool
	handled bool
	calls   int
}

func (s *stubHandler) Name() string { return s.name }
func (s *stubHandler) Phase() HandlerPhase { return s.phase }
func (s *stubHandler) CanHandle(*ExecutionContext, string) bool { return s.match }
func (s *stubHandler) Execute(*ExecutionContext, string, string, chan *Result) (bool, error) {
	s.calls++
	return s.handled, nil
}

func TestHandlerRegistryPreservesRegistrationOrder(t *testing.T) {
	a := &stubHandler{name: "a", phase: PhaseCompatibility}
	b := &stubHandler{name: "b", phase: PhaseSession}
	c := &stubHandler{name: "c", phase: PhasePreRewrite}
	r := NewHandlerRegistry(a, b, c)
	require.Equal(t, []string{"a", "b", "c"}, []string{r.Handlers()[0].Name(), r.Handlers()[1].Name(), r.Handlers()[2].Name()})
}

func TestHandlerRegistryAppliesRewriteAndContinues(t *testing.T) {
	rewrite := &rewriteStub{name: "rewrite"}
	terminal := &captureStub{name: "terminal"}
	r := NewHandlerRegistry(rewrite, terminal)
	ctx := &ExecutionContext{}
	handled, err := r.Dispatch(ctx, "old", "", nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, "new", terminal.gotQuery)
}

type rewriteStub struct{ name string }

func (s *rewriteStub) Name() string { return s.name }
func (s *rewriteStub) Phase() HandlerPhase { return PhasePreRewrite }
func (s *rewriteStub) CanHandle(*ExecutionContext, string) bool { return true }
func (s *rewriteStub) Execute(ctx *ExecutionContext, _ string, _ string, _ chan *Result) (bool, error) {
	ctx.RawQuery = "new"
	return false, nil
}

type captureStub struct{ name, gotQuery string }

func (s *captureStub) Name() string { return s.name }
func (s *captureStub) Phase() HandlerPhase { return PhaseCompatibility }
func (s *captureStub) CanHandle(*ExecutionContext, string) bool { return true }
func (s *captureStub) Execute(_ *ExecutionContext, query string, _ string, _ chan *Result) (bool, error) {
	s.gotQuery = query
	return true, nil
}

func TestHandlerRegistryStopsAtFirstHandled(t *testing.T) {
	first := &stubHandler{name: "first", match: true, handled: true}
	second := &stubHandler{name: "second", match: true, handled: true}
	r := NewHandlerRegistry(first, second)
	handled, err := r.Dispatch(nil, "x", "", nil)
	require.NoError(t, err)
	require.True(t, handled)
	require.Equal(t, 1, first.calls)
	require.Equal(t, 0, second.calls)
}

func TestHandlerRegistryRejectsDuplicateNames(t *testing.T) {
	require.Panics(t, func() {
		NewHandlerRegistry(
			&stubHandler{name: "dup"},
			&stubHandler{name: "dup"},
		)
	})
}
```

- [ ] **Step 2: 运行测试确认失败**

Run:
```bash
go test -count=1 ./server/innodb/engine -run TestHandlerRegistry -v
```
Expected: FAIL，类型未定义。

- [ ] **Step 3: 实现框架并加顺序快照**

实现要点：
- `NewHandlerRegistry` 对重复 `Name()` panic（开发期错误）。
- `Dispatch` 不捕获 panic；panic 处理留在现有执行路径。
- 新增 `handlerOrderSnapshot` 测试：构造真实的默认 handler 列表（此时可为空），断言后续迁移时顺序不变。真实列表在 Task 9 填充。

- [ ] **Step 4: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestHandlerRegistry|TestExecutorCharacterization'
go build ./...
```
Expected: 全部通过。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor_handlers.go server/innodb/engine/executor_handlers_test.go server/innodb/engine/executor.go
git commit -m "refactor(engine): add statement handler registry"
```

---

### Task 9: 迁移 compatibility handler 到责任链

**Files:**
- Create: `server/innodb/engine/executor_handlers_compat_chain.go`
- Modify: `server/innodb/engine/executor.go`（`executeQuery`）
- Modify: `server/innodb/engine/executor_handlers_compat.go`
- Test: `server/innodb/engine/executor_handlers_compat_chain_test.go`

**Interfaces:**
- Consumes: Task 8 的 `StatementHandler`、`HandlerRegistry`。
- Produces: 每个 compatibility handler 一个 `StatementHandler` 实现；`executeQuery` 的 PhaseCompatibility 段只调用 registry。

- [ ] **Step 1: 从旧代码导出顺序，再写顺序快照测试**

先读出旧 `executeQuery` 中所有 handler 调用的真实顺序：

```bash
awk 'NR>=2760 && NR<=3656' server/innodb/engine/executor.go \
  | grep -oE "e\.(execute|try)[A-Za-z0-9_]+\(" \
  | sed -E 's/^e\.//; s/\($//'
```

把输出按行改写成 handler 名称列表（每个名字加一个稳定后缀，例如
`executeRawJSONValueCompatibility` → `raw-json-value-compat`）。**不要凭记忆
手写顺序。** 同一函数在旧代码中出现多次时（例如 `executeXACompatibility`
可能出现在不同条件下），为每次出现建一个独立 handler，用
`xa-compat-1`、`xa-compat-2` 这类名称区分，并在 `CanHandle` 中保留原来的
条件差异。然后用这份真实列表写测试：

```go
func TestDefaultHandlerOrderMatchesLegacyDispatch(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	names := make([]string, 0)
	for _, h := range defaultStatementHandlers(executor) {
		names = append(names, h.Name())
	}
	require.Equal(t, legacyHandlerOrder(), names)
}

// legacyHandlerOrder 是 Step 1 从旧 executeQuery 导出的顺序。
// 本任务只迁移 compatibility 段，因此这里先只放已迁移 handler 的子集；
// Task 10/11 每迁移一族就把名字追加到对应位置，最终必须与完整旧顺序一致。
func legacyHandlerOrder() []string {
	return []string{
		// 按 Step 1 命令的真实输出逐行填写（本任务只填已迁移项）
	}
}
```

- [ ] **Step 2: 运行测试确认失败**

Run:
```bash
go test -count=1 ./server/innodb/engine -run TestDefaultHandlerOrderMatchesLegacyDispatch -v
```
Expected: FAIL，`defaultStatementHandlers` 未定义。

- [ ] **Step 3: 实现链式适配器**

实现要点：
- 每个现有 `executeXxxCompatibility(ctx, query, ...) (handled, err)` 包一层结构体，`CanHandle` 返回 true（由 `Execute` 决定是否消费），`Execute` 直接调用原函数。
- **结果由 handler 自己写 channel**，并设置 `ctx.ResultType`（`QUERY` 或 `DDL`），然后返回 `handled=true`。不要在 pipeline 里统一构造结果。
- 只做改写的 handler 修改 `ctx.RawQuery` 并返回 `handled=false`；`Dispatch` 会用新 query 继续下一个 handler。`query` 是值传递，不能只改局部变量。
- `acquireStatementTableLocks` 和 `acquireGlobalReadLockForStatement` 作为原位置的 handler，把 unlock 函数追加到 `ctx.cleanups`，返回 `handled=false`。不要在这两个 handler 里 `defer unlock()`，否则 handler 返回时就会解锁。
- 同一函数在旧代码中出现多次时，每次出现一个独立 handler（例如 `xa-compat-1`、`xa-compat-2`），各自保留原来的条件。
- PhaseCompatibility 之后的 PhaseStructuredExecution 本任务先不迁移。

- [ ] **Step 4: 改写 `executeQuery` 的 compatibility 段**

在 `XMySQLExecutor` 中新增 `handlers *HandlerRegistry` 字段，并在
`NewXMySQLExecutor` 中用 `NewHandlerRegistry(defaultStatementHandlers(e)...)` 初始化。
把 `executeRawJSONValueCompatibility` 到 `executeXACompatibility` 之间的 52 个
`if handled` 块替换为：

```go
if handled, err := e.handlers.Dispatch(ctx, query, databaseName, results); handled {
    if err != nil {
        metricStatus = "error"
        results <- &Result{Err: err, ResultType: ctx.ResultType, Message: err.Error()}
    }
    return
}
```

handler 已经自行发出正常结果；pipeline 只在 handler 返回 error 且未自行
发错时补发错误结果。若某个分支的 `ResultType` 无法记录到 `ctx`，保留该
分支的独立包装，不强行合并。

- [ ] **Step 5: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestDefaultHandlerOrder|TestExecutorCharacterization|TestP0|TestCompatibility'
go build ./...
```
Expected: 全部通过。

- [ ] **Step 6: Commit**

```bash
git add server/innodb/engine/executor_handlers_compat_chain.go server/innodb/engine/executor_handlers_compat_chain_test.go server/innodb/engine/executor_handlers_compat.go server/innodb/engine/executor.go
git commit -m "refactor(engine): route compatibility handlers through chain"
```

---

### Task 10: 迁移 SELECT 与 DML 到 Handler 链

**Files:**
- Create: `server/innodb/engine/executor_handlers_select_chain.go`
- Create: `server/innodb/engine/executor_handlers_dml_chain.go`
- Modify: `server/innodb/engine/executor.go`
- Test: `server/innodb/engine/executor_handlers_select_chain_test.go`

**Interfaces:**
- Consumes: Task 9 的链与 `defaultStatementHandlers`。
- Produces: SELECT/DML 不再出现在 `executeQuery` 的分支中。

- [ ] **Step 1: 写行为测试**

```go
func TestSelectHandlerRoutesByFamily(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, executor, "", "create database app")
	mustExecSQL(t, executor, "app", "create table t (id int primary key, v int)")
	mustExecSQL(t, executor, "app", "insert into t values (1, 10)")

	require.Equal(t, [][]interface{}{{"1", "10"}}, mustQuerySQL(t, executor, "app", "select id, v from t where id = 1"))
	require.Equal(t, [][]interface{}{{"1"}}, mustQuerySQL(t, executor, "app", "select id from t union select id from t"))
}
```

- [ ] **Step 2: 实现 SELECT handler**

实现要点：
- `selectHandler` 的 `CanHandle` 检查 `ctx.Parsed.Family == StatementFamilySelect`；无 AST 时回退到旧 `executeSelectStatement` 的识别逻辑，不新增解析。
- 集合运算、CTE、窗口、子查询仍调用现有函数；本任务只改入口，不改内部。
- `Execute` 负责把 `*SelectResult` 转成 `*Result` 并写入 channel，行为与旧分支一致。

- [ ] **Step 3: 实现 DML handler**

`insertHandler`、`updateHandler`、`deleteHandler` 分别匹配 `StatementFamilyInsert/Update/Delete`，调用现有 `executeInsertStatement` / `executeUpdateStatement` / `executeDeleteStatement`。

- [ ] **Step 4: 删除 `executeQuery` 中对应分支并运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestSelectHandlerRoutesByFamily|TestExecutorCharacterization|TestP0|TestTransaction'
go build ./...
```
Expected: 全部通过。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor_handlers_select_chain.go server/innodb/engine/executor_handlers_dml_chain.go server/innodb/engine/executor_handlers_select_chain_test.go server/innodb/engine/executor.go
git commit -m "refactor(engine): route select and dml through handlers"
```

---

### Task 11: 迁移 DDL、SHOW、Admin 与事务到 Handler 链

**Files:**
- Create: `server/innodb/engine/executor_handlers_ddl_chain.go`
- Create: `server/innodb/engine/executor_handlers_show_chain.go`
- Modify: `server/innodb/engine/executor.go`
- Test: `server/innodb/engine/executor_handlers_ddl_chain_test.go`

**Interfaces:**
- Consumes: Task 10 后的链。
- Produces: `executeQuery` 只保留 PhasePreRewrite 调用和 `pipeline.Run`。

- [ ] **Step 1: 写测试**

```go
func TestDDLAndShowHandlers(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, executor, "", "create database app")
	mustExecSQL(t, executor, "app", "create table t (id int primary key)")
	mustExecSQL(t, executor, "app", "alter table t add column v int")
	mustExecSQL(t, executor, "app", "insert into t values (1, 2)")

	rows := mustQuerySQL(t, executor, "app", "show create table t")
	require.Len(t, rows, 1)
}
```

- [ ] **Step 2: 实现 DDL handler**

`ddlHandler` 匹配 `StatementFamilyDDL` 与 `StatementFamilyAlter`，调用现有 `executeDDL` / `executeAlterTableStatement` / `executeRaw*Compatibility`。保持旧分支顺序：raw compatibility 先于结构化 DDL。

- [ ] **Step 3: 实现 SHOW/Admin/Transaction handler**

- `showHandler` 匹配 `StatementFamilyShow`、`StatementFamilyExplain`，调用现有 `executeShowStatementWithQuery` / `executeShow*` / `executeExplainQuery`。
- `adminHandler` 匹配 `StatementFamilyAdmin`、`StatementFamilyAccount`、`StatementFamilyComponent`，调用现有函数。
- `transactionHandler` 匹配 `StatementFamilyTransaction`，调用 `executeTransactionCommand`。
- 每个 handler 的 `Priority` 按旧顺序赋值。

- [ ] **Step 4: 删除 `executeQuery` 剩余分支并运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine
go build ./...
```
Expected: 全部通过；`executeQuery` ≤ 150 行。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor_handlers_ddl_chain.go server/innodb/engine/executor_handlers_show_chain.go server/innodb/engine/executor_handlers_ddl_chain_test.go server/innodb/engine/executor.go
git commit -m "refactor(engine): route ddl show admin and transaction through handlers"
```

---

### Task 12: 抽出 ExecutionPipeline

**Files:**
- Create: `server/innodb/engine/executor_pipeline.go`
- Create: `server/innodb/engine/executor_pipeline_test.go`
- Modify: `server/innodb/engine/executor.go`

**Interfaces:**
- Consumes: Task 11 的 `HandlerRegistry`。
- Produces:

```go
type ExecutionPipeline struct {
	handlers *HandlerRegistry
	executor *XMySQLExecutor // 过渡依赖；Task 13 再收窄为 ObservabilityService
}

func NewExecutionPipeline(handlers *HandlerRegistry, executor *XMySQLExecutor) *ExecutionPipeline
func (p *ExecutionPipeline) Run(ctx *ExecutionContext, session server.MySQLServerSession, query, databaseName string, results chan *Result)
```

本任务先只搬 `executeQuery` 的生命周期骨架；`ObservabilityService` 和
`TransactionService` 在 Task 13 才完整抽出，此阶段用 `XMySQLExecutor` 作为过渡依赖。
在 `NewXMySQLExecutor` 中初始化 `pipeline` 字段。

- [ ] **Step 1: 写失败测试：提前 return 仍记录指标**

```go
func executorErrorCount(recorder *observabilitymetrics.RuntimeRecorder) int64 {
	var total int64
	for _, row := range recorder.ErrorSummary() {
		total += row.ErrorCount
	}
	return total
}

func TestPipelineRecordsErrorMetricsOnEarlyReturn(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	before := executorErrorCount(executor.QueryExecutor.metricsRecorder)

	got := <-executor.ExecuteQuery(nil, "select * from app.missing", "app")
	require.Error(t, got.Err)

	after := executorErrorCount(executor.QueryExecutor.metricsRecorder)
	require.Greater(t, after, before, "early return must still record an error")
}

func TestPipelineClosesChannelAfterMetrics(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	results := executor.ExecuteQuery(nil, "select * from app.missing", "app")

	_, ok := <-results
	require.True(t, ok)
	_, open := <-results
	require.False(t, open, "channel must be closed")

	// channel 关闭后，指标必须已经可见
	require.Positive(t, executorErrorCount(executor.QueryExecutor.metricsRecorder))
}

func TestExecutionContextCleanupsRunLIFO(t *testing.T) {
	ctx := &ExecutionContext{}
	order := make([]int, 0)
	ctx.AddCleanup(func() { order = append(order, 1) })
	ctx.AddCleanup(func() { order = append(order, 2) })
	ctx.RunCleanups()
	require.Equal(t, []int{2, 1}, order)
}
```

`metricsRecorder` 是 `*observabilitymetrics.RuntimeRecorder` 具体类型，不要为测试新增接口。

- [ ] **Step 2: 实现 Pipeline**

实现要点：
- 固定顺序：`beginActiveStatement` → 解析/rewrite → dispatcher → 指标 defer → `close(results)`。
- `defer close(results)` 必须在指标 defer **之前**注册，保证执行顺序相反（指标先跑、channel 后关）。当前代码是 `defer close(results)` 在前，保持同样顺序。
- `ExecutionContext` 新增 `cleanups []func()`；pipeline 在返回前按 LIFO 执行。
  这样锁 handler 追加的 unlock 会在指标/journal defer 之前运行，与旧
  `defer unlock()` 的相对顺序一致。
- 错误路径统一设置 `metricStatus = "error"` 并发出 `Result`。
- 不改变 `ResultType` 的选择逻辑。

- [ ] **Step 3: `executeQuery` 改为一行转发**

```go
func (e *XMySQLExecutor) executeQuery(ctx *ExecutionContext, session server.MySQLServerSession, query, databaseName string, results chan *Result) {
	e.pipeline.Run(ctx, session, query, databaseName, results)
}
```

- [ ] **Step 4: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine
go build ./...
```
Expected: 全部通过。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor_pipeline.go server/innodb/engine/executor_pipeline_test.go server/innodb/engine/executor.go
git commit -m "refactor(engine): extract execution pipeline"
```

---

### Task 13: 抽出 ObservabilityService 与 PerformanceSchemaService

**Files:**
- Create: `server/innodb/engine/executor_observability.go`
- Modify: `server/innodb/engine/executor_performance_schema.go`
- Modify: `server/innodb/engine/executor.go`
- Test: `server/innodb/engine/executor_observability_test.go`

**Interfaces:**
- Consumes: Task 2 搬出的 P_S 代码。
- Produces:

```go
type ObservabilityService struct {
	executor *XMySQLExecutor
}

func NewObservabilityService(executor *XMySQLExecutor) *ObservabilityService
```

`XMySQLExecutor` 保留 `PerformanceSchemaConsumerEnabled`、`RecordProtocolCommand` 作为 Facade 委托；其余 P_S 方法通过 `e.observability` 访问。

**本任务允许文件偏大**（P_S 有 193 个函数），目标是边界清晰，不是行数。

- [ ] **Step 1: 写测试：P_S 开关仍然生效**

```go
func TestPerformanceSchemaConsumerFacadeStillWorks(t *testing.T) {
	executor := NewXMySQLExecutor(nil, &conf.Cfg{DataDir: t.TempDir()})
	// 默认 consumers 必须与重构前一致
	require.NotNil(t, executor.observability)
}
```

- [ ] **Step 2: 实现服务并委托**

实现要点：
- 先搬纯函数，再搬需要 executor 状态的方法。
- 方法名保持不变；服务方法是 `(*ObservabilityService)`，通过 `executor.observability.method(...)` 调用。
- 公开方法保留在 executor 上，内部转调服务。

- [ ] **Step 3: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestPerformanceSchema|TestExecutorCharacterization|TestP0'
go build ./...
```
Expected: 全部通过。

- [ ] **Step 4: Commit**

```bash
git add server/innodb/engine/executor_observability.go server/innodb/engine/executor_observability_test.go server/innodb/engine/executor_performance_schema.go server/innodb/engine/executor.go
git commit -m "refactor(engine): extract observability service"
```

---

### Task 14: 抽出 DDL Command

**Files:**
- Create: `server/innodb/engine/executor_schema_commands.go`
- Create: `server/innodb/engine/executor_schema_commands_test.go`
- Modify: `server/innodb/engine/executor_ddl.go`
- Modify: `server/innodb/engine/executor_handlers_ddl_chain.go`

**Interfaces:**
- Consumes: Task 11 的 `ddlHandler` 与 Task 5 的 `MetadataRepository`。
- Produces:

```go
type TableCommand interface {
	Name() string
	Validate(ctx *ExecutionContext, query, databaseName string) error
	Execute(ctx *ExecutionContext, query, databaseName string, results chan *Result) (bool, error)
}
```

本任务只做组织边界：Command 内部仍调用现有 `executeRawAlterCompatibility`、
`executeRawDropTableCompatibility`、`renameTablesAtomically`、
`executeTruncateTableStatement`。不重写 ALTER/FK/CHECK 逻辑。

- [ ] **Step 1: 写行为测试**

```go
func TestDDLCommandsPreserveResults(t *testing.T) {
	executor := newTestStorageIntegratedExecutor(t, t.TempDir())
	mustExecSQL(t, executor, "", "create database app")
	mustExecSQL(t, executor, "app", "create table t (id int primary key)")
	mustExecSQL(t, executor, "app", "alter table t add column v int")
	mustExecSQL(t, executor, "app", "insert into t values (1, 2)")
	mustExecSQL(t, executor, "app", "rename table t to t2")
	mustExecSQL(t, executor, "app", "truncate table t2")
	require.Empty(t, mustQuerySQL(t, executor, "app", "select id from t2"))
	mustExecSQL(t, executor, "app", "drop table t2")
}
```

- [ ] **Step 2: 实现 Command 适配器**

实现要点：
- `alterCommand`、`dropTableCommand`、`renameTableCommand`、`truncateTableCommand`，
  各自 `Validate` 调用现有校验函数，`Execute` 调用现有执行函数。
- `ddlHandler` 内按语句类型选择 Command；匹配不到时回退到现有 `ddlHandler` 逻辑。
- 不改变 `ddlHandler` 的 `Priority`。

- [ ] **Step 3: 运行测试**

Run:
```bash
go test -count=1 ./server/innodb/engine -run 'TestDDLCommands|TestDDL|TestExecutorCharacterization'
go build ./...
```
Expected: 全部通过。

- [ ] **Step 4: Commit**

```bash
git add server/innodb/engine/executor_schema_commands.go server/innodb/engine/executor_schema_commands_test.go server/innodb/engine/executor_ddl.go server/innodb/engine/executor_handlers_ddl_chain.go
git commit -m "refactor(engine): extract ddl commands"
```

---

### Task 15: 收尾、API 对比与文档

**Files:**
- Modify: `server/innodb/engine/executor.go`
- Modify: `docs/README.md`（模块入口）
- Create: `docs/superpowers/specs/2026-12-08-executor-refactor-report.md`

**Interfaces:**
- Consumes: 全部前置任务。
- Produces: 最终报告与可复核的指标。

- [ ] **Step 1: 生成公开 API 快照**

Run:
```bash
go doc github.com/zhukovaskychina/xmysql-server/server/innodb/engine.XMySQLExecutor > /tmp/executor-api-after.txt
```
与重构前保存的 `executor-api-before.txt` 做 diff。**比较范围仅限
`XMySQLExecutor` 现有导出方法**；新增的 `StatementHandler`、
`MetadataRepository` 等协作类型允许出现。若重构前未保存，从
`git show <baseline-commit>:server/innodb/engine/executor.go` 提取
`^func (e \*XMySQLExecutor) [A-Z]` 列表对比。

- [ ] **Step 2: 记录最终指标**

Run:
```bash
wc -l server/innodb/engine/executor.go
grep -c '^func (e \*XMySQLExecutor)' server/innodb/engine/executor.go
grep -c '^func ' server/innodb/engine/executor.go
```
Expected: `executor.go` ≤ 1,500 行；方法数接近 40（公开 API + 构造 + 装配），不再是 405。

- [ ] **Step 3: 运行全量测试**

Run:
```bash
go build ./...
go test -count=1 ./server/innodb/engine ./server/dispatcher ./server/net ./server/protocol
```
Expected: 相对 Task 1 基线**无新增失败**。把实际通过/失败/跳过数与基线对比，
写入报告。既有失败不算本任务失败，但必须列出。

- [ ] **Step 4: 写报告并更新文档入口**

报告至少包含：
- 重构前后指标表；
- 每个任务的 commit；
- 未完成项（regex/AST、双写路径、子包拆分）；
- 回滚方式。

在 `docs/README.md` 的架构与内核一节加入本设计与计划链接。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/executor.go docs/README.md docs/superpowers/specs/2026-12-08-executor-refactor-report.md
git commit -m "refactor(engine): complete executor decomposition"
```

---

## 任务依赖

```
Task 1
  └─ Task 2 ─ Task 3 ─ Task 4
                        ├─ Task 5
                        ├─ Task 6
                        ├─ Task 7
                        └─ Task 8 ─ Task 9 ─ Task 10 ─ Task 11 ─ Task 12
                                                              ├─ Task 13 ─┐
                                                              └─ Task 14 ─┴─ Task 15
```

Task 5、6、7 在 Task 4 之后可以并行；Task 8 之后必须串行；
Task 13 与 Task 14 在 Task 12 之后可以并行；Task 15 最后执行。

## 本计划暂缓的 Spec 条目

以下内容在设计中列出，但本计划明确推迟到后续计划，避免一次改动过大：

- **`StorageService` 端口**：依赖“是否统一 `storage_integrated` 与 `manager` 双写路径”的决定；本计划不动双路径。
- **`SessionStateService`**：会话变量与临时表逻辑目前在 `executor_handlers_compat.go`，Task 4 已按文件边界分开；独立服务留到下一轮。
- **拆 Go 子包**：设计中的方案 C；本计划只稳定同包文件边界。
- **`ExecutorDependencies` 全量字段收敛**：本计划只收敛 metadata、replication、observability 三类；剩余字段在 Task 15 报告里列出，作为后续输入。

## 完成后的验证清单

- [ ] `executor.go` ≤ 1,500 行。
- [ ] `executeQuery` ≤ 150 行。
- [ ] 公开 API diff 为空。
- [ ] Task 1 的特征测试全绿。
- [ ] Handler 顺序快照全绿。
- [ ] `go build ./...` 与四个包的全量测试通过。
- [ ] `docs/superpowers/specs/2026-12-08-executor-refactor-report.md` 记录前后指标、commit 列表与未完成项。
