# XMySQL Vector Track A Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 XMySQL 中交付 MySQL 9 兼容的 `VECTOR(N)` 类型、精确 KNN 检索，以及 sidecar 持久化的 HNSW 索引（崩溃后重建，不做页内事务索引与 Vacuum 修图）。

**Architecture:** 向量值按 `4*dim` 字节小端 float32 存储，作为行记录中的一个列类型；精确检索用并行扫描 + Top-K 堆；HNSW 以内存图构建，序列化为自包含的 16KB 索引页写入 sidecar 文件，并用独立 WAL 保证崩溃后可恢复或重建。聚簇 key 通过 LOCATOR 页保存，不假设 u64 rowid。

**Tech Stack:** Go 1.24、testify、现有 `EnhancedBTreeAdapter`/`BlobManager`/buffer pool、MySQL 协议、binlog。

**Spec:** `docs/planning/2026-12-14-xmysql-vector-technical-design.md`

## Global Constraints

- 模块路径 `github.com/zhukovaskychina/xmysql-server`；Go 1.24。
- 页大小 16384 字节；行内联阈值 8126 字节（半页）。
- `VECTOR(N)` 维度范围 1..16383；省略 N 时默认 2048。
- MySQL 协议类型码 `242`；binlog 维度元数据 type `13`。
- HNSW v1 只允许有主键的表；聚簇 key ≤ 1024 字节；拒绝 FLOAT/DOUBLE 主键。
- 不实现 `<=>` 运算符（与 MySQL NULL-safe equal 冲突）。
- Track A 不做页内事务索引、不做 Vacuum 修图、不做并行构建；删除只打 tombstone，超过阈值直接重建。
- 所有新增行为先写失败测试，再实现；并发路径跑 `-race`。
- 每个 commit 末尾加 `Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>`。
- 现有测试风格使用 `require`/`assert`（testify）；测试文件与被测代码同包。

## Test Helpers

计划里引用的测试 helper 在对应包内实现，避免每个任务重复构造：

- `newVectorTestExecutor(t)`（包 `engine`）：只返回 `newTestStorageIntegratedExecutor(t, t.TempDir())` 与 `newTestMySQLSession()`，不建表。
- `newVectorTableExecutor(t)`：在 `newVectorTestExecutor` 基础上创建 `app.t(id BIGINT PRIMARY KEY, v VECTOR(3), category VARCHAR(10))` 并插入若干行。
- `newVectorIndexedExecutor(t)`：在 `newVectorTableExecutor` 基础上通过内部 `VectorIndexManager`/`Build` 构建索引（不依赖 Task 21 的 DDL）。
- `randomRows(n, dim)` / `bruteForceTopK(rows, q, k, metric)`（包 `engine` 测试）：固定 seed，供 Task 11/12 使用。
- `execSessionSQLErr(e, s, db, sql) error`（包 `engine`）：`mustExecSessionSQL` 的返回错误版本，放在 `executor_ddl_test.go` 同文件。
- `sessionHasWarning(s, code)`（包 `engine`）：从测试 session 读取最近 warning；若 `testMySQLSession` 没有字段，增加 `warnings []string`。
- `markIndexStaleForTest(t, e, schema, table, index)`（包 `engine`）：直接更新 `mysql.xmysql_vector_indexes.state='STALE'`。
- `fakeAllocator` / `fakeBlobStore`（包 `blob` 测试）：实现 Task 6 的两个窄接口；顺序分配页号，内存 map 保存页字节。
- `fakeVectorLoader` / `vectorOfDim(t, dim)`（包 `engine` 测试）：按 `basic.OffPageRef` 返回固定向量，并记录调用次数。
- `newMemoryStore()`（包 `vectorindex` 测试）：实现 `Store`，`map[uint32][]byte`。
- `randomVectors` / `bruteForce` / `recallAtK` / `buildSyntheticIndex`（包 `vectorindex` 测试）：固定 seed，输出可复现。

## Milestones

| 里程碑 | 任务 | 产出 |
|---|---|---|
| M1 类型与存储 | Task 1–7 | 能建表、写入、读回向量 |
| M2 精确检索 | Task 8–13 | 协议、函数、ORDER BY、Top-K、复制 |
| M3 HNSW | Task 14–19 | 内存图、页格式、sidecar、构建、WAL |
| M4 集成 | Task 20–24 | DML、DDL、规划器、迭代扫描、监控 |
| M5 验收 | Task 25 | 召回/性能/验收清单 |

## Review Focus

1. **二进制字节被文本编码破坏**：向量里出现 `0x00`、`0xFB` 时，文本协议不能按字符串拼接；Task 8 的 `TestTextRowPacketPreservesVectorBytes` 固定这一点。
2. **过滤/可见性导致 ANN 结果不足或读到未提交行**：Task 23 的 `TestVectorScanSkipsInvisibleAndUnderReturn` 覆盖未提交、已删除、低选择性过滤三种情况。
3. **崩溃时 sidecar/WAL 半写**：Task 16 的 `TestSidecarPublishAtomic` 与 Task 19 的 `TestWALReplayAfterTruncatedTail` 覆盖。
4. **维度边界与不匹配**：Task 4 的 `TestVectorColumnValidation`、Task 9 的 `TestDistanceDimMismatch`、Task 22 的 `TestVectorQueryDimMismatch` 覆盖 0、16383、列/参数/索引不一致。
5. **大向量溢出**：Task 6 的 `TestBlobRoundTripVectorRef` 与 Task 11 的 `TestExactTopKWithOffPageVector` 覆盖 3072 维、`4*dim` 超过半页的情况。

---

### Task 1: B+tree 容量预判与 ErrRecordTooLarge

**Files:**
- Modify: `server/innodb/manager/enhanced_btree_index.go:599-618, 700-723, 1456`
- Modify: `server/innodb/manager/enhanced_btree_adapter.go:169-200`
- Test: `server/innodb/manager/enhanced_btree_index_test.go`

**Interfaces:**
- Consumes: 现有 `EnhancedBTreeAdapter.Insert(ctx, key interface{}, value []byte) error`。
- Produces: `var ErrRecordTooLarge = errors.New("record too large for page")`（package `manager`）；`findLeafPageForInsert` 在分配新叶子后重新校验容量。

- [ ] **Step 1: Write the failing test**

在 `enhanced_btree_index_test.go` 增加。复用该文件已有的 storage 构造方式（`NewEnhancedBTreeAdapter(storage, DefaultBTreeConfig)`），直接测试 `EnhancedBTreeIndex`：

```go
func TestEnhancedBTreeRejectsOversizedRecord(t *testing.T) {
    ctx := context.Background()
    dataDir := t.TempDir()
    storage := NewStorageManager(&conf.Cfg{
        DataDir: dataDir, InnodbDataDir: filepath.Join(dataDir, "innodb"),
        InnodbBufferPoolSize: 16 * 1024 * 1024, InnodbPageSize: 16384,
    })
    t.Cleanup(func() { _ = storage.Close() })
    handle, err := storage.CreateTablespace("app/oversize")
    require.NoError(t, err)
    adapter := NewEnhancedBTreeAdapter(storage, DefaultBTreeConfig)
    require.NoError(t, adapter.Init(ctx, handle.SpaceID, 3))

    err = adapter.Insert(ctx, "k1", bytes.Repeat([]byte{0xAA}, 20000))
    require.ErrorIs(t, err, ErrRecordTooLarge)
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/manager -run TestEnhancedBTreeRejectsOversizedRecord -v`
Expected: FAIL，`ErrRecordTooLarge` 未定义，或错误为 `index record block too large` 而非 `ErrRecordTooLarge`。

- [ ] **Step 3: Implement**

在 `enhanced_btree_index.go` 定义 `ErrRecordTooLarge`；在 `Insert` 进入 `findLeafPageForInsert` 前用 `indexRecordBlockSizeWith` 预判；`findLeafPageForInsert` 分配新叶子后再次调用 `canPersistRecordBlockWith`；`persistIndexRecords` 的超限分支返回 `ErrRecordTooLarge`。错误沿调用链用 `%w` 包装，保证 `errors.Is` 可用。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/manager -run TestEnhancedBTreeRejectsOversizedRecord -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/manager/enhanced_btree_index.go server/innodb/manager/enhanced_btree_adapter.go server/innodb/manager/enhanced_btree_index_test.go
git commit -m "fix(btree): reject records larger than page capacity" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 2: `vector` 值编解码与距离内核

**Files:**
- Create: `server/innodb/vector/value.go`
- Create: `server/innodb/vector/distance.go`
- Create: `server/innodb/vector/metric.go`
- Test: `server/innodb/vector/value_test.go`
- Test: `server/innodb/vector/distance_test.go`

**Interfaces:**
- Produces:
  - `type Metric uint8`；常量 `L2 Metric = 1`、`Cosine Metric = 2`、`Dot Metric = 3`、`L1 Metric = 4`。
  - `func ParseString(s string) ([]byte, error)`、`func FormatString(v []byte) (string, error)`、`func Dimension(v []byte) int`、`func Validate(v []byte) error`。
  - `func ParseMetric(s string) (Metric, error)`、`func Distance(a, b []byte, m Metric) (float64, error)`。
  - 错误：`ErrInvalidFormat`、`ErrDimMismatch`、`ErrZeroNorm`、`ErrDimOutOfRange`。

- [ ] **Step 1: Write the failing tests**

```go
func TestVectorStringRoundTrip(t *testing.T) {
    v, err := ParseString("[1.5, -2, 0]")
    require.NoError(t, err)
    require.Equal(t, 12, len(v))
    s, err := FormatString(v)
    require.NoError(t, err)
    require.Equal(t, "[1.5,-2,0]", s)
}

func TestVectorStringRejectsInvalid(t *testing.T) {
    for _, s := range []string{"", "1,2", "[1,]", "[NaN]", "[1e999]"} {
        _, err := ParseString(s)
        require.ErrorIs(t, err, ErrInvalidFormat, s)
    }
}

func TestDistanceMetrics(t *testing.T) {
    a, _ := ParseString("[1,0,0]")
    b, _ := ParseString("[0,1,0]")
    l2, _ := Distance(a, b, L2)
    require.InDelta(t, math.Sqrt2, l2, 1e-6)
    dot, _ := Distance(a, b, Dot)
    require.InDelta(t, 0, dot, 1e-6)
    cos, _ := Distance(a, b, Cosine)
    require.InDelta(t, 1, cos, 1e-6)
}

func TestCosineZeroNorm(t *testing.T) {
    z, _ := ParseString("[0,0,0]")
    _, err := Distance(z, z, Cosine)
    require.ErrorIs(t, err, ErrZeroNorm)
}

func TestDistanceDimMismatch(t *testing.T) {
    a, _ := ParseString("[1,2]")
    b, _ := ParseString("[1,2,3]")
    _, err := Distance(a, b, L2)
    require.ErrorIs(t, err, ErrDimMismatch)
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./server/innodb/vector/... -v`
Expected: FAIL，包/函数不存在。

- [ ] **Step 3: Implement**

`ParseString` 用 `encoding/json.Unmarshal` 到 `[]float64`，拒绝 NaN/Inf 与超范围；`Encode` 写小端 float32；`Distance` 按 §5.2 公式计算，Cosine 先检查两个范数都为 0；`Dot` 返回负点积（越小越相似）。

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./server/innodb/vector/... -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/vector
git commit -m "feat(vector): add value codec and distance kernels" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 3: 解析器支持 `VECTOR(N)`

**Files:**
- Modify: `server/innodb/sqlparser/token.go:186`（关键字表）
- Modify: `server/innodb/sqlparser/sql.y:171, 661`
- Regenerate: `server/innodb/sqlparser/sql.go`
- Modify: `server/innodb/sqlparser/ast.go:2093-2190`
- Test: `server/innodb/sqlparser/vector_parse_test.go`

**Interfaces:**
- Consumes: 无。
- Produces: `ColumnType{Type: "VECTOR", Length: <SQLVal dim>}`；`SQLType()` 暂映射 `sqltypes.Blob`（避免改 protobuf 生成物）。

- [ ] **Step 1: Write the failing test**

```go
func TestParseVectorColumn(t *testing.T) {
    stmt, err := Parse("CREATE TABLE t (v VECTOR(3))")
    require.NoError(t, err)
    ddl, ok := stmt.(*DDL)
    require.True(t, ok)
    ct := ddl.TableSpec.Columns[0].Type
    require.Equal(t, "VECTOR", ct.Type)
    require.NotNil(t, ct.Length)
    require.Equal(t, "3", String(ct.Length))
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/sqlparser -run TestParseVectorColumn -v`
Expected: FAIL，语法错误或 `VECTOR` 未识别。

- [ ] **Step 3: Implement**

`token.go` 注册 `"vector": VECTOR`；`sql.y` 增加 `%token <bytes> VECTOR`，在 `column_type` 增加 `| VECTOR length_opt { $$ = ColumnType{Type: string($1), Length: $2} }`；运行 `./scripts/generate_sqlparser.sh`；`ast.go` 的 `SQLType()` 增加 `case keywordStrings[VECTOR]: return sqltypes.Blob`。

- [ ] **Step 4: Run test to verify it passes**

Run: `bash scripts/generate_sqlparser.sh && go test ./server/innodb/sqlparser -run TestParseVectorColumn -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/sqlparser
git commit -m "feat(sqlparser): parse VECTOR(N) column type" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 4: 元数据与 basic 类型

**Files:**
- Modify: `server/innodb/metadata/column_def.go:32-65, 68-108, 151-202`
- Modify: `server/innodb/metadata/util.go:167-190, 193-260`
- Modify: `server/innodb/metadata/column.go:158-222`
- Modify: `server/innodb/metadata/utils.go:8-54`
- Modify: `server/innodb/basic/types.go:12-44, 47-194`
- Modify: `server/innodb/basic/value.go`（新增构造/类型分支）
- Test: `server/innodb/metadata/vector_type_test.go`
- Test: `server/innodb/basic/vector_value_test.go`

**Interfaces:**
- Produces: `metadata.TypeVector DataType = "VECTOR"`；`basic.ValueTypeVector`；`basic.NewVector([]byte) Value`；`ColumnMeta.Length` 表示维度。
- 约束：`Validate` 对 `TypeVector` 要求 `1 <= Length <= 16383`。

- [ ] **Step 1: Write the failing tests**

```go
func TestVectorColumnValidation(t *testing.T) {
    ok := &ColumnMeta{Name: "v", Type: TypeVector, Length: 3}
    require.NoError(t, ok.Validate())
    require.Equal(t, "VECTOR(3)", ok.SQLType())
    require.Error(t, (&ColumnMeta{Name: "v", Type: TypeVector, Length: 0}).Validate())
    require.Error(t, (&ColumnMeta{Name: "v", Type: TypeVector, Length: 16384}).Validate())
}

func TestVectorBasicValue(t *testing.T) {
    v := basic.NewVector([]byte{0, 0, 0x80, 0x3f})
    require.Equal(t, basic.ValueTypeVector, v.Type())
    require.True(t, v.Type().IsBinary())
    require.Equal(t, []byte{0, 0, 0x80, 0x3f}, v.Bytes())
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./server/innodb/metadata ./server/innodb/basic -run 'TestVector' -v`
Expected: FAIL，`TypeVector`/`NewVector` 未定义。

- [ ] **Step 3: Implement**

补 `TypeVector`、`ValueTypeVector` 常量与 `String()`/`IsBinary()`/`GetSize()`；`ColumnMeta.Validate`、`SQLType`、`Column.SQL`、`ConvertToBasicValue`、`ToBasicValue`/`FromBasicValue` 增加向量分支；`basicValue` 增加 `NewVector`，底层仍用 `data []byte`。

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./server/innodb/metadata ./server/innodb/basic -run 'TestVector' -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/metadata server/innodb/basic
git commit -m "feat(metadata): add VECTOR column type" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 5: 行记录 marker 7/8 与溢出指针

**Files:**
- Create: `server/innodb/basic/offpage.go`
- Test: `server/innodb/basic/offpage_test.go`
- Modify: `server/innodb/engine/record_codec.go:13-24, 57, 230-283`
- Test: `server/innodb/engine/record_codec_test.go`

**Interfaces:**
- Produces: `basic.OffPageRef{SpaceID, PageNo, Offset uint32; Length uint64}`；`func (r OffPageRef) Bytes() []byte`；`func OffPageRefFromBytes([]byte) (OffPageRef, error)`。
- 行记录：`clusteredRecordVector = 7`（长度 `4*dim`）、`clusteredRecordOffPageRef = 8`（长度 20）。
- `encodeClusteredRecordValue` 对 `basic.OffPageRef` 写 marker 8；`decodeClusteredRecordValue` 返回 `basic.OffPageRef`。

- [ ] **Step 1: Write the failing tests**

```go
func TestOffPageRefRoundTrip(t *testing.T) {
    ref := basic.OffPageRef{SpaceID: 7, PageNo: 42, Offset: 128, Length: 6144}
    got, err := basic.OffPageRefFromBytes(ref.Bytes())
    require.NoError(t, err)
    require.Equal(t, ref, got)
}

func TestClusteredRecordVectorRoundTrip(t *testing.T) {
    tableMeta := &metadata.TableMeta{Columns: []*metadata.ColumnMeta{{Name: "v", Type: metadata.TypeVector, Length: 3}}}
    row := &InsertRowData{ColumnValues: map[string]interface{}{"v": []byte{0, 0, 0x80, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0}}}
    data, err := EncodeClusteredRecord(row, tableMeta)
    require.NoError(t, err)
    decoded, err := DecodeClusteredRecord(data, tableMeta)
    require.NoError(t, err)
    require.Equal(t, row.ColumnValues["v"], decoded.ColumnValues["v"])
}

func TestClusteredRecordOffPageRef(t *testing.T) {
    tableMeta := &metadata.TableMeta{Columns: []*metadata.ColumnMeta{{Name: "v", Type: metadata.TypeVector, Length: 3}}}
    ref := basic.OffPageRef{SpaceID: 7, PageNo: 42, Offset: 0, Length: 6144}
    row := &InsertRowData{ColumnValues: map[string]interface{}{"v": ref}}
    data, err := EncodeClusteredRecord(row, tableMeta)
    require.NoError(t, err)
    decoded, err := DecodeClusteredRecord(data, tableMeta)
    require.NoError(t, err)
    require.Equal(t, ref, decoded.ColumnValues["v"])
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./server/innodb/basic ./server/innodb/engine -run 'TestOffPage|TestClusteredRecord' -v`
Expected: FAIL，`OffPageRef` 未定义或 marker 不支持。

- [ ] **Step 3: Implement**

`OffPageRef.Bytes()` 按 `[spaceID][pageNo][offset][length]` 小端编码；`encodeClusteredRecordValue` 增加 `case basic.OffPageRef` 返回 marker 8；`TypeVector` + `[]byte` 返回 marker 7，并校验 `len == 4*Length`；解码时 marker 8 校验长度 20。

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./server/innodb/basic ./server/innodb/engine -run 'TestOffPage|TestClusteredRecord' -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/basic server/innodb/engine/record_codec.go server/innodb/engine/record_codec_test.go
git commit -m "feat(storage): add vector record markers and off-page refs" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 6: BlobManager 生产化溢出 API

**Files:**
- Modify: `server/innodb/storage/wrapper/blob/blob_manager.go:114-303, 347-436`
- Test: `server/innodb/storage/wrapper/blob/blob_manager_vector_test.go`

**Interfaces:**
- Consumes: `basic.OffPageRef`（Task 5）。
- Produces:
  - `type SegmentPageAllocator interface { AllocatePage(segmentID uint32) (uint32, error); FreePage(segmentID uint32, pageNo uint32) error }`
  - `type BlobStore interface { ReadPage(spaceID, pageNo uint32) ([]byte, error); WritePage(spaceID, pageNo uint32, data []byte) error }`
  - `func NewBlobManager(alloc SegmentPageAllocator, store BlobStore) *BlobManager`
  - `func (bm *BlobManager) WriteBlob(spaceID, segmentID uint32, data []byte) (basic.OffPageRef, error)`
  - `func (bm *BlobManager) ReadBlobByPointer(ref basic.OffPageRef, offset, length uint32) ([]byte, error)`
  - `func (bm *BlobManager) FreeBlob(ref basic.OffPageRef) error`

- [ ] **Step 1: Write the failing test**

测试用两个窄接口的 fake：`fakeAllocator`（顺序分配页号）和 `fakeBlobStore`（`map[uint32][]byte` 保存页）：

```go
func TestBlobRoundTripVectorRef(t *testing.T) {
    alloc := &fakeAllocator{}
    store := &fakeBlobStore{pages: map[uint32][]byte{}}
    bm := NewBlobManager(alloc, store)
    data := bytes.Repeat([]byte{0xAB}, 20000)
    ref, err := bm.WriteBlob(7, 1, data)
    require.NoError(t, err)
    require.Equal(t, uint64(len(data)), ref.Length)
    got, err := bm.ReadBlobByPointer(ref, 0, 0)
    require.NoError(t, err)
    require.Equal(t, data, got)
    part, err := bm.ReadBlobByPointer(ref, 100, 50)
    require.NoError(t, err)
    require.Equal(t, data[100:150], part)
    require.NoError(t, bm.FreeBlob(ref))
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/storage/wrapper/blob -run TestBlobRoundTripVectorRef -v`
Expected: FAIL，方法不存在。

- [ ] **Step 3: Implement**

把 `BlobManager` 的依赖收窄为 `SegmentPageAllocator` + `BlobStore`（现有 `basic.SegmentManager`/`basic.SpaceManager` 可通过薄适配器满足；`*manager.SegmentManager` 已有 `AllocatePage(segID)`/`FreePage(segID,pageNo)`）。`WriteBlob` 不再拒绝 <8000B，直接按页链分配；`ReadBlobByPointer` 从 `ref.PageNo` 开始沿 `NextPage` 读到 `ref.Length`，支持 offset/length；`FreeBlob` 从首页 `BlobHeader.SegmentID` 取段号并遍历链释放。移除 `segmentSpaceID`/`blobMeta` 的读路径依赖。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/storage/wrapper/blob -run TestBlobRoundTripVectorRef -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/storage/wrapper/blob
git commit -m "feat(blob): add pointer-based vector overflow APIs" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 7: DDL、SHOW 与 INFORMATION_SCHEMA

**Files:**
- Modify: `server/innodb/engine/executor_ddl_create.go:1480-1545`
- Modify: `server/innodb/engine/executor_ddl.go`（`formatShowColumnType` / 类型校验）
- Modify: `server/innodb/manager/info_schema_manager.go:830-900`
- Test: `server/innodb/engine/vector_ddl_test.go`

**Interfaces:**
- Consumes: `metadata.TypeVector`（Task 4）、`VECTOR(N)` 解析（Task 3）。
- Produces: 建表后 `information_schema.columns` 的 `DATA_TYPE='vector'`、`COLUMN_TYPE='vector(N)'`。

- [ ] **Step 1: Write the failing test**

复用 `newTestStorageIntegratedExecutor` / `mustExecSessionSQL` / `mustQuerySessionSQL`：

```go
func TestCreateVectorTable(t *testing.T) {
    e := newTestStorageIntegratedExecutor(t, t.TempDir())
    s := newTestMySQLSession()
    mustExecSessionSQL(t, e, s, "app", "CREATE TABLE app.docs (id BIGINT PRIMARY KEY, v VECTOR(3))")
    rows := mustQuerySessionSQL(t, e, s, "app",
        "SELECT column_type FROM information_schema.columns WHERE table_schema='app' AND table_name='docs' AND column_name='v'")
    require.Equal(t, "vector(3)", strings.ToLower(fmt.Sprint(rows[0][0])))
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/engine -run TestCreateVectorTable -v`
Expected: FAIL，`vector(3)` 被当成未知类型或长度解析失败。

- [ ] **Step 3: Implement**

`parseTableColumns` 已把 `col.Type.Type`/`Length` 放入 map；在列转 `metadata.ColumnMeta` 时识别 `VECTOR`，把 `Length` 作为维度；`formatShowColumnType` 输出 `vector(N)`；`info_schema_manager` 的 `data_type`/`column_type` 分支补 `TypeVector`。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/engine -run TestCreateVectorTable -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine server/innodb/manager/info_schema_manager.go
git commit -m "feat(ddl): create and describe VECTOR columns" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 8: 协议类型码 242 与二进制安全行编码

**Files:**
- Modify: `server/common/type.go`
- Modify: `server/common/protocol_column_type.go:8-93`
- Modify: `server/protocol/resultset_encoder.go:275-288`
- Modify: `server/protocol/mysql_codec.go:176-205`
- Modify: `server/protocol/prepared_statement_manager.go`（二进制行）
- Test: `server/protocol/vector_protocol_test.go`

**Interfaces:**
- Produces: `common.COLUMN_TYPE_VECTOR byte = 242`；`GetProtocolColumnTypeInfo("VECTOR(3)")` 返回 `(242, 12, BinaryFlag, 0)`；文本/二进制行对 `[]byte` 使用长度编码原始字节。

- [ ] **Step 1: Write the failing tests**

```go
func TestProtocolColumnTypeVector(t *testing.T) {
    typ, length, flags, _ := common.GetProtocolColumnTypeInfo("VECTOR(3)")
    require.Equal(t, byte(242), typ)
    require.Equal(t, uint32(12), length)
    require.NotZero(t, flags&uint16(common.BinaryFlag))
}

func TestTextRowPacketPreservesVectorBytes(t *testing.T) {
    e := NewMySQLResultSetEncoder()
    raw := []byte{0x00, 0xFB, 0x01}
    packet := e.WriteRowDataPacket([]interface{}{raw})
    require.Contains(t, packet, raw)
    require.NotContains(t, packet, []byte(fmt.Sprintf("%v", raw)))
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./server/protocol -run 'TestProtocolColumnTypeVector|TestTextRowPacketPreservesVectorBytes' -v`
Expected: FAIL，242 未定义或字节被字符串化。

- [ ] **Step 3: Implement**

`common/type.go` 增加常量；`protocol_column_type.go` 增加 `strings.HasPrefix(columnType, "vector")` 分支，长度 = `4*dim`（从括号解析），flags 加 `BinaryFlag`；新增 `WriteLenEncBytes`，文本/二进制行对 `[]byte` 直接写原始字节，对 `string` 保留原行为。

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./server/protocol -run 'TestProtocolColumnTypeVector|TestTextRowPacketPreservesVectorBytes' -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/common server/protocol
git commit -m "feat(protocol): encode VECTOR as type 242 and raw bytes" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 9: 向量函数与距离表达式

**Files:**
- Modify: `server/innodb/plan/expression.go:900-1000`
- Test: `server/innodb/engine/vector_function_test.go`

**Interfaces:**
- Consumes: `vector.ParseString`/`FormatString`/`Distance`（Task 2）。
- Produces: `STRING_TO_VECTOR`/`TO_VECTOR`、`VECTOR_TO_STRING`/`FROM_VECTOR`、`VECTOR_DIM`、`DISTANCE`/`VECTOR_DISTANCE`。

- [ ] **Step 1: Write the failing test**

沿用 `type_function_compatibility_test.go` 的 `plan.Function` 构造方式：

```go
func TestVectorFunctions(t *testing.T) {
    ctx := &plan.EvalContext{Row: map[string]interface{}{}}
    toVec := &plan.Function{FuncName: "STRING_TO_VECTOR", FuncArgs: []plan.Expression{&plan.Constant{Value: "[1,0,0]"}}}
    v, err := toVec.Eval(ctx)
    require.NoError(t, err)
    require.Equal(t, 12, len(v.([]byte)))

    dimExpr := &plan.Function{FuncName: "VECTOR_DIM", FuncArgs: []plan.Expression{&plan.Constant{Value: v}}}
    dim, err := dimExpr.Eval(ctx)
    require.NoError(t, err)
    require.Equal(t, int64(3), dim)

    distExpr := &plan.Function{FuncName: "DISTANCE", FuncArgs: []plan.Expression{
        &plan.Constant{Value: v}, &plan.Constant{Value: v}, &plan.Constant{Value: "COSINE"},
    }}
    d, err := distExpr.Eval(ctx)
    require.NoError(t, err)
    require.InDelta(t, 0, d.(float64), 1e-6)
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/engine -run TestVectorFunctions -v`
Expected: FAIL，函数未注册。

- [ ] **Step 3: Implement**

在 `expression.go` 的函数分发增加 case，调用 `vector` 包；`DISTANCE` 第三参数解析 metric，维度不一致返回 `ErrDimMismatch`；`STRING_TO_VECTOR` 解析失败返回错误而不是 NULL。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/engine -run TestVectorFunctions -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/plan/expression.go server/innodb/engine/vector_function_test.go
git commit -m "feat(vector): add distance and conversion functions" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 10: ORDER BY 表达式与别名

**Files:**
- Modify: `server/innodb/engine/select_executor.go:297-309, 4206-4247`
- Test: `server/innodb/engine/vector_orderby_test.go`

**Interfaces:**
- Produces: `parseOrderBy` 保留 `sqlparser.OrderBy` 的表达式；排序时先按投影别名解析，否则对行求值表达式。`ORDER BY DISTANCE(...)` 与 `ORDER BY d` 都可用。

- [ ] **Step 1: Write the failing test**

```go
func TestOrderByVectorDistanceAndAlias(t *testing.T) {
    e, s := newVectorTableExecutor(t) // 建表并插入 [1,0,0]、[0,1,0]、[0,0,1]
    mustExecSessionSQL(t, e, s, "app",
        "SELECT id, DISTANCE(v, STRING_TO_VECTOR('[1,0,0]'), 'EUCLIDEAN') AS d FROM t ORDER BY d LIMIT 2")
    rows := mustQuerySessionSQL(t, e, s, "app",
        "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]'), 'EUCLIDEAN') LIMIT 2")
    require.Equal(t, int64(1), rows[0][0])
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/engine -run TestOrderByVectorDistanceAndAlias -v`
Expected: FAIL，`ORDER BY` 按列名找不到 `d`/`DISTANCE(...)`。

- [ ] **Step 3: Implement**

`parseOrderBy` 保存原始 `order.Expr`；排序比较器增加 `orderValue(record, order.Expr)`：若是 `ColName` 且命中投影别名，返回别名表达式值；否则调用现有表达式求值；保留原有列排序路径。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/engine -run TestOrderByVectorDistanceAndAlias -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/select_executor.go server/innodb/engine/vector_orderby_test.go
git commit -m "feat(executor): support ORDER BY distance expressions and aliases" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 11: 精确 Top-K 算子

**Files:**
- Create: `server/innodb/engine/vector_exact.go`
- Test: `server/innodb/engine/vector_exact_test.go`

**Interfaces:**
- Produces:
  - `type scoredRow struct { Row *InsertRowData; Distance float64 }`
  - `func newVectorTopK(k int, metric vector.Metric) *vectorTopK`
  - `func (t *vectorTopK) Offer(row *InsertRowData, distance float64)`
  - `func (t *vectorTopK) Rows() []*InsertRowData`（按距离升序）
  - `type vectorLoader interface { Load(basic.OffPageRef) ([]byte, error) }`
  - `func exactTopKWithLoader(rows []*InsertRowData, q []byte, k int, m vector.Metric, load vectorLoader) []*InsertRowData`

- [ ] **Step 1: Write the failing test**

```go
func TestExactTopKMatchesBruteForce(t *testing.T) {
    rows := randomRows(t, 10000, 16) // 固定 seed
    got := exactTopK(rows, queryVec, 10, vector.L2)
    want := bruteForceTopK(rows, queryVec, 10, vector.L2)
    require.Equal(t, want, got)
}

func TestExactTopKWithOffPageVector(t *testing.T) {
    ref := basic.OffPageRef{SpaceID: 1, PageNo: 2, Offset: 0, Length: 4 * 3072}
    row := &InsertRowData{ColumnValues: map[string]interface{}{"v": ref}}
    loader := &fakeVectorLoader{data: map[basic.OffPageRef][]byte{ref: vectorOfDim(t, 3072)}}
    got := exactTopKWithLoader([]*InsertRowData{row}, loader.data[ref], 1, vector.L2, loader)
    require.Len(t, got, 1)
    require.Equal(t, ref, got[0].ColumnValues["v"])
    require.Equal(t, 1, loader.calls)
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./server/innodb/engine -run 'TestExactTopK' -v`
Expected: FAIL，函数不存在。

- [ ] **Step 3: Implement**

用最大堆维护 k 个最近邻（堆顶最远）；`Offer` 在堆未满或距离更小时替换；`Rows` 反向输出。`k<=0` 返回空；`k>N` 返回全部。溢出向量通过回调读取，不在算子里直接读页。

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./server/innodb/engine -run 'TestExactTopK' -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/vector_exact.go server/innodb/engine/vector_exact_test.go
git commit -m "feat(executor): add exact vector top-k operator" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 12: 并行精确扫描

**Files:**
- Modify: `server/innodb/engine/vector_exact.go`
- Modify: `server/innodb/engine/select_executor.go`（扫描入口）
- Test: `server/innodb/engine/vector_exact_parallel_test.go`

**Interfaces:**
- Produces: `func exactTopKParallel(rows []*InsertRowData, q []byte, k int, metric vector.Metric, workers int) []*InsertRowData`，结果与串行一致。

- [ ] **Step 1: Write the failing test**

```go
func TestExactTopKParallelMatchesSerial(t *testing.T) {
    rows := randomRows(t, 20000, 32)
    serial := exactTopK(rows, q, 10, vector.L2)
    parallel := exactTopKParallel(rows, q, 10, vector.L2, 4)
    require.Equal(t, serial, parallel)
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/engine -run TestExactTopKParallelMatchesSerial -v`
Expected: FAIL，函数不存在。

- [ ] **Step 3: Implement**

按行切片分块，每个 worker 维护本地 Top-K，最后归并；`workers <= 0` 回退串行；小数据量（<10000）串行，避免调度开销。

- [ ] **Step 4: Run tests with race detector**

Run: `go test -race ./server/innodb/engine -run TestExactTopKParallelMatchesSerial -v`
Expected: PASS，无 race。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/vector_exact.go server/innodb/engine/vector_exact_parallel_test.go
git commit -m "feat(executor): parallelize exact vector scan" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 13: binlog VECTOR 往返

**Files:**
- Modify: `server/replication/binlog_writer.go:1990-2020, 2430-2450`
- Modify: `server/replication/native_decoder.go`
- Test: `server/replication/vector_replication_test.go`

**Interfaces:**
- Consumes: `basic.OffPageRef`（Task 5）、`metadata.TypeVector`（Task 4）。
- Produces: VECTOR(3) 的 RowChange 写出 type 242 + 维度元数据 13，解码回来字节一致。

- [ ] **Step 1: Write the failing test**

```go
func TestNativeVectorRoundTrip(t *testing.T) {
    change := RowChange{
        Columns:     []string{"v"},
        ColumnTypes: map[string]string{"v": "VECTOR(3)"},
        After:       map[string]interface{}{"v": []byte{0, 0, 0x80, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0}},
    }
    encoded := encodeRowChangeForTest(t, change)
    decoded := decodeRowChangeForTest(t, encoded)
    require.Equal(t, change.After["v"], decoded.After["v"])
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/replication -run TestNativeVectorRoundTrip -v`
Expected: FAIL，维度/长度不匹配或值被截断。

- [ ] **Step 3: Implement**

确保 writer 对 242 写 `4*dim` 字节，TABLE_MAP 携带 type 13 维度；decoder 按维度校验长度，返回原始 `[]byte`；`TYPED_ARRAY` 行为不变。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/replication -run TestNativeVectorRoundTrip -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/replication
git commit -m "test(replication): round-trip VECTOR binlog values" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 14: HNSW 内存核心

**Files:**
- Create: `server/innodb/vectorindex/params.go`
- Create: `server/innodb/vectorindex/hnsw.go`
- Test: `server/innodb/vectorindex/hnsw_test.go`

**Interfaces:**
- Produces:
  - `type Params struct { M, EfConstruction, MaxLevel int; Metric vector.Metric; Seed int64 }`
  - `type Hit struct { ID uint64; Distance float64 }`
  - `func New(p Params, dim int) *Index`
  - `func (idx *Index) Insert(id uint64, vec []byte) error`
  - `func (idx *Index) Search(q []byte, k, ef int) []Hit`
  - `func (idx *Index) Delete(id uint64)`
  - `func (idx *Index) Len() int`

- [ ] **Step 1: Write the failing tests**

```go
func TestHNSWRecall(t *testing.T) {
    idx := New(Params{M: 16, EfConstruction: 64, MaxLevel: 16, Metric: vector.L2, Seed: 1}, 32)
    rows := randomVectors(5000, 32, 1)
    for i, v := range rows { require.NoError(t, idx.Insert(uint64(i), v)) }
    hits := idx.Search(rows[0], 10, 100)
    require.GreaterOrEqual(t, recallAtK(hits, bruteForce(rows, rows[0], 10)), 0.95)
}

func TestHNSWDeleteSkips(t *testing.T) {
    idx := New(Params{M: 8, EfConstruction: 32, MaxLevel: 8, Metric: vector.L2, Seed: 2}, 8)
    for i := 0; i < 100; i++ { _ = idx.Insert(uint64(i), randVec(8)) }
    idx.Delete(0)
    for _, hit := range idx.Search(query, 100, 100) {
        require.NotEqual(t, uint64(0), hit.ID)
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./server/innodb/vectorindex -run 'TestHNSW' -v`
Expected: FAIL，包不存在。

- [ ] **Step 3: Implement**

层级采样 `floor(-ln(U)*1/ln(M))`（`rand.New(rand.NewSource(Seed))` 可注入）；插入逐层下降，`efConstruction` 最佳优先搜索；邻居选择用启发式（近且方向分散）；删除仅置 tombstone，查询跳过。

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./server/innodb/vectorindex -run 'TestHNSW' -v`
Expected: PASS（recall ≥ 0.95）。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/vectorindex
git commit -m "feat(hnsw): add in-memory HNSW core" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 15: HNSW 页格式

**Files:**
- Create: `server/innodb/vectorindex/page_format.go`
- Test: `server/innodb/vectorindex/page_format_test.go`

**Interfaces:**
- Produces:
  - `const VectorPageSize = 16384`
  - `type Meta struct { Dim uint16; Metric vector.Metric; M, M0, EfConstruction uint16; MaxLevel uint8; EntryNode uint64; EntryLevel uint8; NodeCount, TombstoneCount uint64; PageCount uint32; BuildLSN uint64; UUID [16]byte }`
  - `func EncodeMetaPage(m Meta) []byte` / `DecodeMetaPage([]byte) (Meta, error)`
  - `type Element struct { NodeID uint64; LocatorPage uint32; LocatorSlot uint16; KeyLen uint16; Level uint8; Flags uint8; Vector []byte; Level0 []uint32; UpperNeighborPage uint32 }`
  - `func EncodeElementPage(elements []Element) []byte` / `DecodeElementPage([]byte) ([]Element, error)`
  - `type Locator struct { Key []byte; Hash uint64 }`；`EncodeLocatorPage`/`DecodeLocatorPage`。
  - `type Neighbor struct { NodeID uint64; Levels [][]uint32 }`；`EncodeNeighborPage`/`DecodeNeighborPage`。

- [ ] **Step 1: Write the failing tests**

```go
func TestMetaPageRoundTrip(t *testing.T) {
    m := Meta{Dim: 3, Metric: vector.Cosine, M: 16, M0: 32, EfConstruction: 64, MaxLevel: 16, EntryNode: 7, EntryLevel: 3, NodeCount: 100}
    got, err := DecodeMetaPage(EncodeMetaPage(m))
    require.NoError(t, err)
    require.Equal(t, m, got)
}

func TestElementPageRoundTrip(t *testing.T) {
    e := Element{NodeID: 1, LocatorPage: 2, LocatorSlot: 3, KeyLen: 8, Level: 2, Vector: bytes.Repeat([]byte{1}, 12), Level0: []uint32{4, 5}}
    got, err := DecodeElementPage(EncodeElementPage([]Element{e}))
    require.NoError(t, err)
    require.Equal(t, []Element{e}, got)
}

func TestCorruptPageChecksum(t *testing.T) {
    page := EncodeMetaPage(Meta{Dim: 3, Metric: vector.L2, M: 16, M0: 32})
    page[100] ^= 0xFF
    _, err := DecodeMetaPage(page)
    require.Error(t, err)
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./server/innodb/vectorindex -run 'TestMetaPage|TestElementPage|TestCorruptPage' -v`
Expected: FAIL，类型/函数不存在。

- [ ] **Step 3: Implement**

按设计 §8.3：38B File Header + 16B VectorPageHeader + 页体 + 8B Trailer；`headerSize=16`；所有页用 File Header checksum（CRC32C），META 额外页体校验；ELEMENT 槽目录在页尾；LOCATOR 页存 key 字节；FREE 页链使用 File Header `Prev/Next`。

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./server/innodb/vectorindex -run 'TestMetaPage|TestElementPage|TestCorruptPage' -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/vectorindex/page_format.go server/innodb/vectorindex/page_format_test.go
git commit -m "feat(hnsw): define vector index page format" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 16: Sidecar store

**Files:**
- Create: `server/innodb/vectorindex/store.go`
- Create: `server/innodb/vectorindex/sidecar_store.go`
- Test: `server/innodb/vectorindex/sidecar_store_test.go`

**Interfaces:**
- Produces:
  - `type Store interface { ReadPage(uint32) ([]byte, error); WritePage(uint32, []byte) error; AllocatePage() (uint32, error); Sync() error; Close() error }`
  - `func CreateSidecar(path string) (*SidecarStore, error)`
  - `func OpenSidecar(path string) (*SidecarStore, error)`
  - `func PublishSidecar(tmpPath, finalPath string) error`（fsync + rename；正式文件不存在即失败）

- [ ] **Step 1: Write the failing test**

```go
func TestSidecarWriteReadReopen(t *testing.T) {
    dir := t.TempDir()
    path := filepath.Join(dir, "idx.vecidx")
    s, err := CreateSidecar(path)
    require.NoError(t, err)
    pageNo, err := s.AllocatePage()
    require.NoError(t, err)
    page := bytes.Repeat([]byte{0x5A}, VectorPageSize)
    require.NoError(t, s.WritePage(pageNo, page))
    require.NoError(t, s.Sync())
    require.NoError(t, s.Close())

    reopened, err := OpenSidecar(path)
    require.NoError(t, err)
    got, err := reopened.ReadPage(pageNo)
    require.NoError(t, err)
    require.Equal(t, page, got)
}

func TestSidecarPublishAtomic(t *testing.T) {
    dir := t.TempDir()
    tmp := filepath.Join(dir, "idx.tmp")
    final := filepath.Join(dir, "idx.vecidx")
    s, err := CreateSidecar(tmp)
    require.NoError(t, err)
    pageNo, err := s.AllocatePage()
    require.NoError(t, err)
    require.NoError(t, s.WritePage(pageNo, EncodeMetaPage(Meta{Dim: 3, Metric: vector.L2, M: 16, M0: 32})))
    require.NoError(t, s.Sync())
    require.NoError(t, s.Close())
    require.NoFileExists(t, final)

    require.NoError(t, PublishSidecar(tmp, final))
    require.FileExists(t, final)
    require.NoFileExists(t, tmp)
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/vectorindex -run TestSidecarWriteReadReopen -v`
Expected: FAIL，类型不存在。

- [ ] **Step 3: Implement**

文件按 `pageNo * VectorPageSize` 定位；`AllocatePage` 追加到末尾；`Sync` 调 `File.Sync`；`Publish` 在构建完成后把临时文件 rename 为正式文件；读页校验长度。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/vectorindex -run 'TestSidecarWriteReadReopen|TestSidecarPublishAtomic' -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/vectorindex/store.go server/innodb/vectorindex/sidecar_store.go server/innodb/vectorindex/sidecar_store_test.go
git commit -m "feat(hnsw): add sidecar page store" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 17: 两阶段构建器

**Files:**
- Create: `server/innodb/vectorindex/builder.go`
- Test: `server/innodb/vectorindex/builder_test.go`

**Interfaces:**
- Consumes: `New`/`Insert`（Task 14）、`Store`/`CreateSidecar`（Task 16）、`EncodeMetaPage`/`EncodeElementPage`/`EncodeLocatorPage`（Task 15）。
- Produces:
  - `type RowSource interface { ForEach(ctx context.Context, fn func(key []byte, vec []byte) error) error }`
  - `func Build(ctx context.Context, src RowSource, params Params, dim int, store Store) (*Index, error)`
  - `func Open(store Store) (*Index, error)`（从 META/ELEMENT/LOCATOR 页恢复内存图）
  - `func (idx *Index) Locator(nodeID uint64) (Locator, bool)`

- [ ] **Step 1: Write the failing test**

```go
func TestBuildAndReopen(t *testing.T) {
    src := newFakeRowSource(1000, 16, 7) // key = []byte(fmt.Sprintf("k%d", i))
    store := newMemoryStore()
    idx, err := Build(context.Background(), src, Params{M: 16, EfConstruction: 64, MaxLevel: 16, Metric: vector.L2, Seed: 1}, 16, store)
    require.NoError(t, err)
    hits := idx.Search(src.Vector(0), 5, 100)
    require.NotEmpty(t, hits)
    require.Equal(t, []byte("k0"), idx.Locator(hits[0].ID).Key)

    reopened, err := Open(store)
    require.NoError(t, err)
    require.Equal(t, idx.Len(), reopened.Len())
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/vectorindex -run TestBuildAndReopen -v`
Expected: FAIL，`Build`/`Open` 不存在。

- [ ] **Step 3: Implement**

`Build` 先调 `src.ForEach` 填充内存图，再按节点顺序写 ELEMENT 页、LOCATOR 页、NEIGHBOR 页，最后写 META 页并 `Store.Sync`；`Open` 读 META，再扫描 ELEMENT/LOCATOR 恢复节点与 locator，邻居数组从 ELEMENT/NEIGHBOR 页恢复。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/vectorindex -run TestBuildAndReopen -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/vectorindex/builder.go server/innodb/vectorindex/builder_test.go
git commit -m "feat(hnsw): build and reopen sidecar index" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 18: 扫描器与 LOCATOR 回表

**Files:**
- Create: `server/innodb/vectorindex/locator.go`
- Create: `server/innodb/vectorindex/scanner.go`
- Test: `server/innodb/vectorindex/scanner_test.go`

**Interfaces:**
- Produces:
  - `type Fetcher interface { Fetch(key []byte) (payload interface{}, ok bool, err error) }`
  - `func (idx *Index) SearchWithFetch(q []byte, k, ef int, f Fetcher) ([]FetchedHit, error)`
  - `type FetchedHit struct { Key []byte; Distance float64; Payload interface{} }`

- [ ] **Step 1: Write the failing test**

```go
func TestSearchWithFetchUsesLocatorKey(t *testing.T) {
    idx := buildTestIndex(t) // 10 个节点，key=k0..k9
    f := &fakeFetcher{rows: map[string]*Row{"k0": {ID: 0}}}
    hits, err := idx.SearchWithFetch(testQuery, 3, 50, f)
    require.NoError(t, err)
    require.NotEmpty(t, hits)
    require.Equal(t, []byte("k0"), hits[0].Key)
    require.Equal(t, &Row{ID: 0}, hits[0].Payload)
    require.Equal(t, 1, f.calls) // 只取命中项，不扫全表
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/vectorindex -run TestSearchWithFetchUsesLocatorKey -v`
Expected: FAIL，方法不存在。

- [ ] **Step 3: Implement**

`Locator(nodeID)` 从内存 locator 映射返回 key 副本；`SearchWithFetch` 先 `Search`，再对每个 hit 调 `Fetcher.Fetch(key)`；`Fetcher` 返回 `ok=false` 时跳过（不可见/已删除），继续直到凑够 k 或候选耗尽。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/vectorindex -run TestSearchWithFetchUsesLocatorKey -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/vectorindex/locator.go server/innodb/vectorindex/scanner.go server/innodb/vectorindex/scanner_test.go
git commit -m "feat(hnsw): fetch rows through locator keys" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 19: 索引 WAL 与恢复

**Files:**
- Create: `server/innodb/vectorindex/wal.go`
- Test: `server/innodb/vectorindex/wal_test.go`

**Interfaces:**
- Produces:
  - `type WALRecord struct { LSN uint64; Type uint8; Payload []byte }`
  - `func OpenWAL(path string) (*WAL, error)`
  - `func (w *WAL) Append(rec WALRecord) error`
  - `func (w *WAL) Sync() error`
  - `func (w *WAL) Replay(fn func(WALRecord) error) error`
  - `func (w *WAL) Checkpoint(lsn uint64) error`
  - `func (w *WAL) Close() error`
- 记录类型：`WALInsertNode=1`、`WALUpdateNeighbors=2`、`WALTombstone=3`、`WALMeta=4`、`WALCheckpoint=5`。

- [ ] **Step 1: Write the failing test**

```go
func TestWALReplayAfterTruncatedTail(t *testing.T) {
    path := filepath.Join(t.TempDir(), "idx.wal")
    w, err := OpenWAL(path)
    require.NoError(t, err)
    require.NoError(t, w.Append(WALRecord{LSN: 1, Type: WALInsertNode, Payload: []byte("a")}))
    require.NoError(t, w.Append(WALRecord{LSN: 2, Type: WALInsertNode, Payload: []byte("b")}))
    require.NoError(t, w.Sync())
    require.NoError(t, w.Close())

    data, _ := os.ReadFile(path)
    require.NoError(t, os.WriteFile(path, data[:len(data)-3], 0o644)) // 截断最后一条

    w2, _ := OpenWAL(path)
    var got []uint64
    require.NoError(t, w2.Replay(func(r WALRecord) error { got = append(got, r.LSN); return nil }))
    require.Equal(t, []uint64{1}, got) // 不完整尾部被忽略
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/vectorindex -run TestWALReplayAfterTruncatedTail -v`
Expected: FAIL，WAL 不存在。

- [ ] **Step 3: Implement**

定长头 `[LSN u64][type u8][len u32][crc32c u32]` + payload；`Append` 后可选 `Sync`；`Replay` 遇到长度不足或 CRC 失败时停在最后一条完整记录；`Checkpoint` 记录可截断前缀（v1 只记录，不截断文件）。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/vectorindex -run TestWALReplayAfterTruncatedTail -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/vectorindex/wal.go server/innodb/vectorindex/wal_test.go
git commit -m "feat(hnsw): add index WAL with truncated-tail recovery" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 20: DML 钩子（插入/更新/删除）

**Files:**
- Create: `server/innodb/engine/vector_index_manager.go`
- Modify: `server/innodb/engine/storage_adapter.go:77-140`
- Modify: `server/innodb/engine/dml_executor.go:615-700`
- Test: `server/innodb/engine/vector_dml_test.go`

**Interfaces:**
- Produces:
  - `type VectorIndexManager struct { ... }`
  - `func (m *VectorIndexManager) OnInsert(table, key []byte, row *InsertRowData) error`
  - `func (m *VectorIndexManager) OnUpdate(table string, oldKey, newKey []byte, oldRow, newRow *InsertRowData) error`
  - `func (m *VectorIndexManager) OnDelete(table string, key []byte, row *InsertRowData) error`
- 规则：向量或主键变化 = tombstone 旧节点 + 新节点；索引 STALE 时跳过并记录。

- [ ] **Step 1: Write the failing test**

```go
func TestVectorIndexMaintainsOnDML(t *testing.T) {
    e, s := newVectorIndexedExecutor(t) // 建表 + CREATE VECTOR INDEX
    mustExecSessionSQL(t, e, s, "app", "INSERT INTO t (id, v) VALUES (1, STRING_TO_VECTOR('[1,0,0]')), (2, STRING_TO_VECTOR('[0,1,0]'))")
    rows := mustQuerySessionSQL(t, e, s, "app", "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 1")
    require.Equal(t, int64(1), rows[0][0])

    mustExecSessionSQL(t, e, s, "app", "UPDATE t SET v = STRING_TO_VECTOR('[0,0,1]') WHERE id = 1")
    mustExecSessionSQL(t, e, s, "app", "DELETE FROM t WHERE id = 2")
    rows = mustQuerySessionSQL(t, e, s, "app", "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[0,1,0]')) LIMIT 1")
    require.Equal(t, int64(1), rows[0][0])
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/engine -run TestVectorIndexMaintainsOnDML -v`
Expected: FAIL，索引未随 DML 更新。

- [ ] **Step 3: Implement**

在 `StorageAdapter.InsertRecord`、更新/删除路径调用 `VectorIndexManager`；key 使用 `convertKeyToBytes` 后的字节；更新时比较向量字节与 key，未变化则不操作；写索引 WAL 后再改内存图；失败时把索引置 STALE，不影响主 DML 提交。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/engine -run TestVectorIndexMaintainsOnDML -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine/vector_index_manager.go server/innodb/engine/storage_adapter.go server/innodb/engine/dml_executor.go server/innodb/engine/vector_dml_test.go
git commit -m "feat(engine): maintain vector indexes on DML" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 21: `CREATE VECTOR INDEX` 与状态机

**Files:**
- Modify: `server/innodb/sqlparser/sql.y`（`create_vector_index` 规则）
- Regenerate: `server/innodb/sqlparser/sql.go`
- Modify: `server/innodb/sqlparser/token.go`（`HNSW` 关键字或 ID 规则）
- Modify: `server/innodb/sqlparser/ast_index_ddl.go`（`CreateVectorIndex` AST）
- Create: `server/innodb/engine/vector_ddl.go`
- Modify: `server/innodb/engine/executor_ddl.go`
- Modify: `server/innodb/engine/session_expression_compatibility.go`（注册 `vector_index_build_mem`，默认 4GB）
- Test: `server/innodb/engine/vector_index_ddl_test.go`

**Interfaces:**
- Produces:
  - `func (e *XMySQLExecutor) createVectorIndex(stmt *sqlparser.CreateVectorIndex) error`
  - 元数据表 `mysql.xmysql_vector_indexes` 字段：`schema_name`、`table_name`、`index_name`、`column_name`、`dim`、`metric`、`m`、`ef_construction`、`state`、`uuid`、`build_lsn`、`error_message`。
  - 状态：`PENDING`、`BUILDING`、`READY`、`FAILED`、`STALE`。

- [ ] **Step 1: Write the failing tests**

```go
func TestCreateVectorIndexOnPrimaryKeyTable(t *testing.T) {
    e, s := newVectorTestExecutor(t)
    mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
    mustExecSessionSQL(t, e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW WITH (metric='cosine', m=16, ef_construction=64)")
    rows := mustQuerySessionSQL(t, e, s, "app", "SELECT state FROM mysql.xmysql_vector_indexes WHERE table_name='t' AND index_name='idx_v'")
    require.Equal(t, "READY", rows[0][0])
}

func TestCreateVectorIndexRejectsNoPK(t *testing.T) {
    e, s := newVectorTestExecutor(t)
    mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (v VECTOR(3))")
    err := execSessionSQLErr(e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v)")
    require.ErrorContains(t, err, "primary key")
}

func TestCreateVectorIndexRejectsNonVectorColumn(t *testing.T) {
    e, s := newVectorTestExecutor(t)
    mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VARCHAR(10))")
    err := execSessionSQLErr(e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v)")
    require.ErrorContains(t, err, "vector")
}

func TestCreateIndexBuildFailureMarksFailed(t *testing.T) {
    e, s := newVectorTestExecutor(t)
    mustExecSessionSQL(t, e, s, "app", "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(3))")
    mustExecSessionSQL(t, e, s, "app", "SET GLOBAL vector_index_build_mem = 0")
    err := execSessionSQLErr(e, s, "app", "CREATE VECTOR INDEX idx_v ON t (v) USING HNSW")
    require.Error(t, err)
    rows := mustQuerySessionSQL(t, e, s, "app",
        "SELECT state FROM mysql.xmysql_vector_indexes WHERE index_name='idx_v'")
    require.Equal(t, "FAILED", rows[0][0])
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./server/innodb/engine -run 'TestCreateVectorIndex|TestCreateVectorIndexRejectsNonVectorColumn|TestCreateIndexBuildFailureMarksFailed' -v`
Expected: FAIL，语法/执行器不存在。

- [ ] **Step 3: Implement**

解析器增加 `CREATE VECTOR INDEX name ON table (col) USING HNSW WITH (...)`；执行器校验 PK、列类型、维度、metric；持有表级写锁，扫描表构建 sidecar 临时文件，成功后 `PublishSidecar` + 写元数据 READY；失败写 FAILED 并清理临时文件；无 PK/浮点 PK 直接报错；`vector_index_build_mem <= 0` 视为无效配置，构建前置失败；同时注册 `vector_index_build_mem` 变量。

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./server/innodb/engine -run 'TestCreateVectorIndex|TestCreateVectorIndexRejectsNonVectorColumn|TestCreateIndexBuildFailureMarksFailed' -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/sqlparser server/innodb/engine/vector_ddl.go server/innodb/engine/executor_ddl.go server/innodb/engine/vector_index_ddl_test.go
git commit -m "feat(ddl): create and publish HNSW vector indexes" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 22: 规划器接入与 EXPLAIN

**Files:**
- Modify: `server/innodb/engine/select_executor.go`
- Modify: `server/innodb/plan/physical_plan.go`
- Modify: `server/innodb/engine/session_expression_compatibility.go`（注册 `vector_ef_search`，默认 40）
- Test: `server/innodb/engine/vector_plan_test.go`

**Interfaces:**
- Consumes: `VectorIndexManager`（Task 20）、`SearchWithFetch`（Task 18）。
- Produces: `VectorIndexScan` 计划节点；`EXPLAIN` 输出 `Vector index scan`、metric、ef_search、limit。

- [ ] **Step 1: Write the failing test**

```go
func TestExplainUsesVectorIndexScan(t *testing.T) {
    e, s := newVectorIndexedExecutor(t)
    rows := mustQuerySessionSQL(t, e, s, "app",
        "EXPLAIN SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 5")
    require.Contains(t, strings.ToLower(fmt.Sprint(rows)), "vector index scan")
}

func TestStaleIndexFallsBackToExact(t *testing.T) {
    e, s := newVectorIndexedExecutor(t)
    markIndexStaleForTest(t, e, "app", "t", "idx_v")
    rows := mustQuerySessionSQL(t, e, s, "app",
        "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 1")
    require.Len(t, rows, 1)
}

func TestVectorQueryDimMismatch(t *testing.T) {
    e, s := newVectorIndexedExecutor(t) // 列是 VECTOR(3)
    err := execSessionSQLErr(e, s, "app",
        "SELECT id FROM t ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0]')) LIMIT 1")
    require.ErrorContains(t, err, "dimension")
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/engine -run 'TestExplainUsesVectorIndexScan|TestStaleIndexFallsBackToExact|TestVectorQueryDimMismatch' -v`
Expected: FAIL，计划未识别。

- [ ] **Step 3: Implement**

识别 `ORDER BY DISTANCE(...) LIMIT k` + READY 索引；把 `Limit(Sort(...))` 改写成 `VectorIndexScan`；执行时调 `SearchWithFetch`，Fetcher 用聚簇索引回表并按读侧可见性过滤；STALE/维度/metric 不匹配时回退精确扫描；`EXPLAIN` 输出节点信息；注册 `vector_ef_search`。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/engine -run 'TestExplainUsesVectorIndexScan|TestStaleIndexFallsBackToExact|TestVectorQueryDimMismatch' -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine server/innodb/plan/physical_plan.go
git commit -m "feat(planner): use vector index scans for distance ordering" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 23: 过滤与迭代扫描

**Files:**
- Modify: `server/innodb/engine/vector_index_manager.go`
- Modify: `server/innodb/engine/select_executor.go`
- Modify: `server/innodb/engine/session_expression_compatibility.go`（注册 `vector_iterative_scan`、`vector_max_scan_tuples`）
- Test: `server/innodb/engine/vector_iterative_test.go`

**Interfaces:**
- Produces:
  - `func (m *VectorIndexManager) SearchWithFilter(q []byte, k, ef int, filter func(*InsertRowData) bool) ([]FetchedHit, error)`
  - 变量 `vector_iterative_scan`（off/relaxed_order）、`vector_max_scan_tuples`（默认 20000）。
- 结果不足时返回已有结果并置 warning `ER_VECTOR_INDEX_SCAN_INSUFFICIENT`。

- [ ] **Step 1: Write the failing test**

```go
func TestVectorScanSkipsInvisibleAndUnderReturn(t *testing.T) {
    e, s := newVectorIndexedExecutor(t) // 1000 行，只有 3 行 category='rare'
    rows := mustQuerySessionSQL(t, e, s, "app",
        "SELECT id FROM t WHERE category='rare' ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 2")
    require.Len(t, rows, 2)

    // 预算设为 1，结果不足且必须出现 warning
    mustExecSessionSQL(t, e, s, "app", "SET vector_max_scan_tuples = 1")
    rows = mustQuerySessionSQL(t, e, s, "app",
        "SELECT id FROM t WHERE category='rare' ORDER BY DISTANCE(v, STRING_TO_VECTOR('[1,0,0]')) LIMIT 2")
    require.Less(t, len(rows), 2)
    require.True(t, sessionHasWarning(s, "ER_VECTOR_INDEX_SCAN_INSUFFICIENT"))
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/engine -run TestVectorScanSkipsInvisibleAndUnderReturn -v`
Expected: FAIL，过滤后结果不足或没有 warning。

- [ ] **Step 3: Implement**

`SearchWithFilter` 在 `SearchWithFetch` 基础上应用过滤；`off` 模式先取 k 再过滤，不足直接返回 + warning；`relaxed_order` 扩大 ef（×2）直到凑够 k 或达到 `vector_max_scan_tuples`；跳过 tombstone 与回表不可见的行；注册两个迭代扫描变量。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/engine -run TestVectorScanSkipsInvisibleAndUnderReturn -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine
git commit -m "feat(vector): iterate index scans under filters" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 24: 变量、SHOW 与信息模式

**Files:**
- Modify: `server/innodb/engine/session_expression_compatibility.go`（或现有变量注册处）
- Modify: `server/innodb/manager/info_schema_manager.go`
- Modify: `server/innodb/engine/executor_handlers_select_information_schema.go`
- Test: `server/innodb/engine/vector_observability_test.go`

**Interfaces:**
- Produces:
  - 变量：`vector_ef_search`（默认 40）、`vector_iterative_scan`（默认 off）、`vector_max_scan_tuples`（默认 20000）、`vector_index_build_mem`（默认 4GB）。
  - `SHOW INDEX`：`Index_type='HNSW'`，`Comment` 含 metric/m/ef_construction。
  - `information_schema.xmysql_vector_indexes`、`xmysql_vector_index_progress`。

- [ ] **Step 1: Write the failing test**

```go
func TestVectorVariablesAndShowIndex(t *testing.T) {
    e, s := newVectorIndexedExecutor(t)
    mustExecSessionSQL(t, e, s, "app", "SET vector_ef_search = 100")
    got := mustQuerySessionSQL(t, e, s, "app", "SELECT @@vector_ef_search")
    require.Equal(t, int64(100), got[0][0])

    rows := mustQuerySessionSQL(t, e, s, "app", "SHOW INDEX FROM t")
    require.Contains(t, strings.ToLower(fmt.Sprint(rows)), "hnsw")
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./server/innodb/engine -run TestVectorVariablesAndShowIndex -v`
Expected: FAIL，变量/索引类型未知。

- [ ] **Step 3: Implement**

确认 Task 21–23 注册的变量都能读写并返回当前值；`SHOW INDEX` 从 `mysql.xmysql_vector_indexes` 读取并填 `Index_type`/`Comment`；信息模式补两张表（进度表至少返回 state/phase/processed/total）。

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./server/innodb/engine -run TestVectorVariablesAndShowIndex -v`
Expected: PASS。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/engine server/innodb/manager/info_schema_manager.go
git commit -m "feat(vector): expose variables, SHOW INDEX and progress views" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

### Task 25: 基准、召回与验收

**Files:**
- Create: `server/innodb/vectorindex/bench_test.go`
- Create: `docs/planning/2026-12-14-xmysql-vector-track-a-acceptance.md`
- Test: 手动/基准运行

**Interfaces:**
- Consumes: 前 24 个任务的全部组件。
- Produces: `BenchmarkHNSWSearch`、`BenchmarkExactScan`、召回报告与验收记录。

- [ ] **Step 1: Write the failing benchmark/acceptance test**

```go
func TestRecallAt10Acceptance(t *testing.T) {
    if testing.Short() { t.Skip("short mode") }
    idx := buildSyntheticIndex(t, 100_000, 128) // 100k×128，CI 可跑
    require.GreaterOrEqual(t, measureRecall(t, idx, 200, 10, 100), 0.95)
}
```

- [ ] **Step 2: Run it to verify it fails (or is too slow)**

Run: `go test ./server/innodb/vectorindex -run TestRecallAt10Acceptance -v`
Expected: FAIL 或超过 5 分钟（说明需要优化/参数调整）。

- [ ] **Step 3: Implement**

补基准与召回统计；在 `-short` 下跳过；记录 100k 与手动 1M×768 的构建时间、索引大小、P50/P99、recall@10；把结果写入验收文档。

- [ ] **Step 4: Run acceptance**

Run: `go test ./server/innodb/vectorindex -run TestRecallAt10Acceptance -v`
Expected: PASS，recall@10 ≥ 0.95。

- [ ] **Step 5: Commit**

```bash
git add server/innodb/vectorindex/bench_test.go docs/planning/2026-12-14-xmysql-vector-track-a-acceptance.md
git commit -m "test(hnsw): add recall and performance acceptance" -m "Co-Authored-By: Claude Sonnet 5 <noreply@anthropic.com>"
```

---

## Not In This Plan

- 页内事务索引、页级 redo/undo、Vacuum 修图（Track B）。
- 并行构建、IVFFlat、量化（halfvec/int8）、表达式向量索引。
- 无主键表的 HNSW、FLOAT/DOUBLE 主键的向量索引。

## Self-Review Notes

- 规格覆盖：类型、DDL、存储、协议、函数、精确检索、HNSW、WAL、复制、DML、规划器、过滤、监控、验收均有对应任务。
- 类型一致性：`basic.OffPageRef` 在 Task 5 定义，Task 6/13/20 复用；`vector.Metric` 在 Task 2 定义，后续统一使用；`Store`/`RowSource`/`Fetcher` 接口只在 Task 16/17/18 定义一次。
- Review Focus 的五类输入均已在对应任务写了测试。
