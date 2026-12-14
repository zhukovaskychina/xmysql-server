# XMySQL Vector 能力技术方案

- 状态：草案 v1.0，待评审
- 日期：2026-12-14
- 基线：MySQL 9.x `VECTOR`、pgvector 0.8.x、MariaDB 11.7 vector index
- 关联文档：
  - [XMySQL 多模态 AI Agent 计划](2026-11-25-xmysql-multimodal-ai-agent-plan.md)
  - [数据访问与一致性契约](2026-11-25-xmysql-data-access-contract.md)
  - [MySQL AI 对位矩阵](2026-11-25-xmysql-mysql-ai-parity-matrix.md)

---

## 0. 决策摘要（ADR）

| ID | 决策 | 理由 |
|---|---|---|
| D1 | SQL 语义对齐 MySQL 9：`VECTOR(N)`、`STRING_TO_VECTOR`/`TO_VECTOR`、`VECTOR_TO_STRING`/`FROM_VECTOR`、`VECTOR_DIM`、`DISTANCE`/`VECTOR_DISTANCE` | 不创造私有类型语义；`DISTANCE` 在 MySQL 社区版不存在，XMySQL 作为超集提供 |
| D2 | 向量值 = `4 × N` 字节小端 IEEE-754 float32，无头部，维度存在列/索引元数据 | 与 MySQL VECTOR、binlog 类型码 242、协议字节完全一致 |
| D3 | 列数据不新增页类型；行内联，超过半页走 BLOB 页链 | 复用现有聚簇索引与 BlobPage，避免复制 InnoDB 行溢出机制 |
| D4 | HNSW 使用自包含的 16KB 索引页格式；v1 放 sidecar 文件，v2 迁入 tablespace 段 | 页格式从第一天按最终形态定义，落盘位置可替换 |
| D5 | 索引构建两阶段：内存构图 → 页化落盘；Track A 表锁、Track B `change_seq` + delta + 发布屏障 | 对齐 pgvector 的 build/flush 设计；仓库当前没有持久 TSN，不能假设快照 |
| D6 | 删除用 tombstone + Vacuum 修图；过滤查询用迭代扫描 | 对齐 pgvector 0.8 的 `iterative_scan` 与 vacuum 语义 |
| D7 | 分两条交付轨道：A（可用）sidecar + 崩溃重建；B（PG 级）页内事务索引 + WAL + vacuum | 先用 A 拿到端到端能力，再用 B 换事务级正确性 |
| D8 | 不支持 pgvector 的 `<=>` 余弦运算符 | MySQL 已把 `<=>` 定义为 NULL-safe equal，语法冲突；改用函数与 `<->`/`<#>`/`<+>` 扩展 |
| D9 | HNSW 节点不存 `rowID`，存「定位器」：LOCATOR 页里的聚簇 key 字节 | 聚簇 key 是 PK 值经 `convertKeyToBytes` 后的变长字节，不是 u64；页/槽位会因删除压缩而失效 |
| D10 | v1 的 HNSW 要求表有主键；无主键表只走精确扫描 | 无主键表的隐藏 key 是内容哈希，更新后会变化，不能作为稳定身份 |
| D11 | 索引维护自己的 WAL；不依赖数据页 redo | 当前 `StorageProviderAdapter.WritePage` 直接 `FlushToDisk`，绕过 redo（`storage_manager.go:1775`）；索引是派生结构，损坏/落后时回退精确扫描或重建 |

---

## 1. 背景与目标

### 1.1 现状

- SQL 解析器没有 `VECTOR` 关键字，`metadata.DataType`、`basic.ValueType` 没有向量类型。
- 执行器没有距离函数、向量扫描、ANN 索引。
- 复制层已经能识别 `MYSQL_TYPE_VECTOR = 242` 和 `TYPED_ARRAY = 20`，能在 binlog 中透传不透明字节，并在 TABLE_MAP 中携带 `VECTOR_DIMENSIONALITY` 元数据（见 `server/replication/binlog_writer.go:2002`、`native_decoder.go`）。
- 生产表索引走 `EnhancedBTreeAdapter` / `EnhancedBTreeIndex`（`table_storage_mapping.go:538`）；`DefaultBPlusTreeManager` 自己的注释标明它是 legacy，仅用于测试和旧 helper（`bplus_tree_manager.go:86`）。
- 聚簇 key 不是 u64 rowid：单列主键直接用列值，复合主键用长度前缀拼接（`storage_adapter.go:336-382`），最终由 `convertKeyToBytes` 转成字节（`enhanced_btree_adapter.go:294-317`）；无主键表用内容哈希生成 `__xmysql_hidden_pk_%016x`（`storage_integrated_index_helper.go:153-174`），该 key 会随行内容变化。
- 行存储是聚簇 B+tree：value = `XIR1` 编码的行字节；每列 `[1B 类型][4B 长度][值]`（`server/innodb/engine/record_codec.go:27`）。
- 大字段页 `FIL_PAGE_TYPE_BLOB = 0x000A`、`BlobManager`、`BlobPage` 已实现，但 `DynamicRowFormat` 没有生产调用方；`BlobManager` 的元数据只在内存，且没有 `WriteBlob`。
- 事务可见性是进程内 overlay：存储层是立即写页，读侧靠 `applyPendingClientTransactionVisibility` 重建已提交视图（`client_transaction_visibility.go:260-266`）；目前没有持久化的 TSN/commit sequence，页写入也不经过 redo。
- 对位矩阵明确标注向量能力“待实现”。

### 1.2 目标

1. **G1 类型与 SQL 兼容**：`VECTOR(N)` 的 DDL/DML/SHOW/INFORMATION_SCHEMA 语义对齐 MySQL 9。
2. **G2 精确检索**：`ORDER BY DISTANCE(...) LIMIT k` 正确、可用、可并行。
3. **G3 ANN 索引**：HNSW 在 100 万级、768/1536 维数据上 recall@10 ≥ 0.95，P99 延迟满足交互式检索。
4. **G4 数据正确性**：事务提交/回滚、当前读侧可见性语义、崩溃恢复、复制之后，索引与表数据最终一致。
5. **G5 可运维**：可观测、可重建、可在线建索引、可限制内存和扫描预算。
6. **G6 客户端可用**：文本协议、二进制协议、JDBC、mysqldump 都能正确读写。

### 1.3 非目标（v1）

- IVFFlat、DiskANN、GPU 索引。
- `halfvec`、`bit`、`sparsevec`、二值量化/乘积量化。
- 多向量列联合索引、表达式向量索引。
- 分布式/多副本一致性协议（依赖现有主从复制）。
- 跨节点全局索引、跨库 JOIN 下推。

### 1.4 成功标准

| 维度 | 指标 |
|---|---|
| 正确性 | 精确 KNN 与暴力计算逐值一致（浮点容差 1e-6） |
| 召回 | HNSW recall@10 ≥ 0.95（m=16, ef_construction=64, ef_search=100） |
| 延迟 | 100 万 × 768 维，单查询 P99 ≤ 50ms（本地 NVMe） |
| 构建 | 100 万 × 768 维 ≤ 15 分钟（单线程基线） |
| 构建内存 | 100 万 × 768 维在 4GB 上限内完成 |
| 恢复 | kill -9 后重启，索引可用或自动重建，无静默错误结果 |
| 兼容 | MySQL 9 导出的 VECTOR binlog 可正常回放；JDBC 可读写 |

---

## 2. 兼容性基线

### 2.1 MySQL 9 语义

- `VECTOR(N)`：每个元素 4 字节单精度浮点；`N` 省略时默认 2048，最大 16383。
- 仅 InnoDB 支持；不能作为主键、外键、唯一键、分区键；只允许等值比较。
- 函数：
  - `STRING_TO_VECTOR(str)` / `TO_VECTOR(str)`：`'[1.05, -17.8, 32]'` → 二进制向量。
  - `VECTOR_TO_STRING(vec)` / `FROM_VECTOR(vec)`：反向转换。
  - `VECTOR_DIM(vec)`：维度。
  - `DISTANCE(v1, v2, 'metric')` / `VECTOR_DISTANCE`：`EUCLIDEAN`、`COSINE`、`DOT`。
- 注意：`DISTANCE` 只在 HeatWave / MySQL AI 中提供，MySQL Community/Commercial 调用会报 `FUNCTION ... does not exist`；XMySQL 将其作为兼容超集实现。
- 不支持 `CAST(... AS VECTOR)`，必须用转换函数。

### 2.2 与 pgvector 能力对位

| 能力 | pgvector 0.8 | MySQL 9 | XMySQL v1 | XMySQL v2 |
|---|---|---|---|---|
| 类型 | `vector(n)` | `VECTOR(N)` | 对齐 MySQL | 同左 |
| 距离 | L2/IP/cosine/L1 | EUCLIDEAN/COSINE/DOT | 对齐 MySQL + `<->`/`<#>`/`<+>` | 同左 |
| 精确检索 | 顺序扫描 + 排序 | 全表扫描 | 并行 Top-K | 同左 |
| ANN | HNSW、IVFFlat | 社区版无；HeatWave 有 | HNSW | + IVFFlat |
| 构建 | 两阶段、`maintenance_work_mem`、并行 | 自动索引（HeatWave） | 两阶段、内存上限 | 并行构建 |
| 过滤 | 迭代扫描（0.8） | 无 | 迭代扫描 | 同左 |
| 删除 | tombstone + vacuum | 无 | tombstone + vacuum | 同左 |
| 持久化 | 页 + WAL | 内部实现 | sidecar + WAL（A）；页 + WAL（B） | 页 + WAL |
| 监控 | progress/view | 有限 | 变量 + 视图 + EXPLAIN | 同左 |

### 2.3 兼容策略

- **类型和函数**：严格对齐 MySQL 9；额外提供 HeatWave 才有的 `DISTANCE`。
- **索引语法**：MySQL 没有向量索引；XMySQL 扩展 `CREATE VECTOR INDEX` 与 `ALTER TABLE ... ADD VECTOR INDEX`，并支持 `USING HNSW WITH (...)`。
- **运算符**：不实现 `<=>`（与 NULL-safe equal 冲突）；实现 `<->`（L2）、`<#>`（负内积）、`<+>`（L1）作为可选语法糖。
- **限制**：v1 同样禁止 VECTOR 作为主键/外键/唯一键/分区键，避免语义分叉。

---

## 3. 总体架构

### 3.1 分层

```
┌────────────────────────────────────────────────────────────┐
│ SQL 层：parser / AST / 类型检查 / 函数 / 权限               │
├────────────────────────────────────────────────────────────┤
│ 计划与执行：VectorIndexScan / ExactVectorScan / TopK        │
│             过滤、迭代扫描、EXPLAIN                          │
├────────────────────────────────────────────────────────────┤
│ 索引子系统：HNSW 核心 / 构建器 / 扫描器 / Vacuum / WAL      │
│             页格式 / SidecarStore | TablespaceStore          │
├────────────────────────────────────────────────────────────┤
│ 存储引擎：聚簇 B+tree / BlobPage 链 / BufferPool / 段管理    │
├────────────────────────────────────────────────────────────┤
│ 协议与复制：242 类型码 / 文本与二进制行 / binlog / 客户端    │
└────────────────────────────────────────────────────────────┘
```

### 3.2 新增模块

| 包 | 职责 |
|---|---|
| `server/innodb/vector` | 值编解码、字符串解析、维度校验、距离内核（L2/COSINE/DOT/L1） |
| `server/innodb/vectorindex` | HNSW 图算法、页格式、构建、扫描、Vacuum、统计；ELEMENT/NEIGHBOR/LOCATOR 页 |
| `server/innodb/vectorindex/store` | `VectorIndexStore` 接口；`SidecarStore`、`TablespaceStore` |
| `server/innodb/vectorindex/wal` | 索引 WAL、checkpoint、replay |
| `server/innodb/engine/vector_*` | DDL/DML/查询/计划接入 |

### 3.3 数据流

**写入**：`INSERT/UPDATE` → 类型校验 → 编码行（内联或 Blob 链）→ 聚簇索引写入 → 若目标表有 READY 的 HNSW 索引，写索引 WAL 并更新图 → 提交。

**精确查询**：解析 → 识别 `ORDER BY DISTANCE(...) LIMIT k` → `ExactVectorScan`（并行扫描 + Top-K 堆）→ 可见性/过滤 → 返回。

**ANN 查询**：同一模式命中 READY 索引 → `VectorIndexScan`（入口点逐层下降 + 第 0 层 ef 搜索）→ LOCATOR 取聚簇 key 回表 → 可见性/过滤 → 不足则迭代扩展 → 返回。

---

## 4. 类型系统设计

### 4.1 值表示

```go
// 逻辑值：不可变字节切片
// 长度必须等于 4*dim；元素为小端 float32
type Vector []byte
```

- 不引入新的 Go 数值类型，避免全链路类型断言扩散；值在 `interface{}` 中以 `[]byte` 存在。
- 解码时按列元数据校验长度；长度不符返回 `ER_VECTOR_DIM_MISMATCH`。
- 不允许 NaN/Inf 写入（与 MySQL 行为保持一致；读取旧数据时遇到则保留原始位模式）。

### 4.2 SQL 类型与 DDL

```sql
CREATE TABLE docs (
  id BIGINT PRIMARY KEY,
  title VARCHAR(255),
  embedding VECTOR(1536)
);

-- 允许的索引扩展
CREATE VECTOR INDEX idx_docs_embedding ON docs (embedding)
  USING HNSW WITH (metric = 'cosine', m = 16, ef_construction = 64);
```

解析器改动（`server/innodb/sqlparser`）：

1. `token.go`：新增 `VECTOR` 关键字。
2. `sql.y`：新增 `VECTOR length_opt` 到 `column_type`；新增 `vector_index_option` 语法；用 `scripts/generate_sqlparser.ps1` 重新生成 `sql.go`。
3. `ast.go`：`ColumnType.SQLType()` 映射到新增的 `sqltypes.Vector`（或暂映射 `Blob`，避免改 protobuf 生成物）。
4. `Token`/`keywordStrings` 双向映射补齐。

元数据改动：

- `metadata/column_def.go`：新增 `TypeVector DataType = "VECTOR"`；`Validate` 校验维度 1..16383；`SQL()` 输出 `VECTOR(N)`；`IsBinary` 包含向量。
- `metadata/util.go`：`ColumnMeta.Validate`、`SQLType`、`formatShowColumnType`。
- `metadata/utils.go`：`ToBasicValue`/`FromBasicValue` 走 `[]byte`。
- `metadata/column.go`：`ConvertToBasicValue` 支持向量；`GetVarColumns` 将向量纳入变长列。
- `basic/types.go`：新增 `ValueTypeVector`；`String()`、`IsBinary()`、`GetSize()` 返回 `-1`。

### 4.3 类型转换规则

| 场景 | 规则 |
|---|---|
| `STRING_TO_VECTOR` | 解析 JSON 数组；允许前后空白；元素必须是有限浮点；维度与列定义不符时报错 |
| `VECTOR_TO_STRING` | 输出 `[v1,v2,...]`，使用最短可回读格式；不保证与原字符串字面量一致 |
| 字符串 → 向量隐式转换 | **禁止**；必须显式调用函数 |
| 向量 → 字符串隐式转换 | **禁止**；`CONCAT` 等函数遇到向量报错 |
| `NULL` | 所有函数传播 NULL；索引不收录 NULL 行 |
| 等值比较 | 允许（按字节）；MySQL 限制仅等值比较，v1 遵循 |

### 4.4 元数据与 INFORMATION_SCHEMA

`information_schema.columns` 期望值：

```
DATA_TYPE            = 'vector'
COLUMN_TYPE          = 'vector(1536)'
CHARACTER_MAXIMUM_LENGTH = NULL
NUMERIC_PRECISION    = NULL
```

`SHOW CREATE TABLE` 输出 `VECTOR(1536)`；`SHOW COLUMNS` 的 `Type` 输出 `vector(1536)`。

### 4.5 协议

- `MYSQL_TYPE_VECTOR = 242`；列长度 = `4*dim`；flags 设置 `BINARY_FLAG`；decimals = 0。
- 文本协议：列值按长度编码的**原始字节**发送，不能走 `fmt.Sprintf("%v")`。实际生效的编码路径是 `protocol/resultset_encoder.go:275-288`（`WriteRowDataPacket`）与 `protocol/mysql_codec.go:176-205`，两处都需要改成二进制安全；`protocol/encoder.go:174` 只是旧路径。
- 二进制协议：`prepared_statement_manager` 的行编码按长度编码字节处理；参数绑定接受 `[]byte` 和字符串（字符串需显式转换）。
- 客户端：JDBC 可能把 242 当未知类型；提供 `getBytes()`/`getObject()` 回退，并在文档中注明。必须用真实驱动做端到端验证。

### 4.6 复制

- Writer：`server/replication/binlog_writer.go` 已映射 242；确保数值长度写 `4*dim`，并在 TABLE_MAP 写 `VECTOR_DIMENSIONALITY`（type 13）。
- Decoder/Applier：按维度校验；应用行事件时写聚簇索引并维护 HNSW；索引不存在则跳过。
- 回放幂等：以聚簇 key + binlog position 去重；索引更新失败时标记 STALE，由后台重建。

---

## 5. 函数与距离语义

### 5.1 函数清单

| 函数 | 入参 | 返回 | 说明 |
|---|---|---|---|
| `STRING_TO_VECTOR` / `TO_VECTOR` | string | VECTOR | JSON 数组解析 |
| `VECTOR_TO_STRING` / `FROM_VECTOR` | VECTOR | string | 规范输出 |
| `VECTOR_DIM` | VECTOR | INT | 维度 |
| `DISTANCE` / `VECTOR_DISTANCE` | VECTOR, VECTOR, string | DOUBLE | metric ∈ `EUCLIDEAN`/`COSINE`/`DOT` |

### 5.2 距离定义

```
L2(a,b)      = sqrt(Σ (a_i - b_i)^2)
DOT(a,b)     = Σ a_i * b_i          -- DISTANCE 返回 -dot，越小越相似
COSINE(a,b)  = 1 - (a·b) / (||a|| * ||b||)
L1(a,b)      = Σ |a_i - b_i|        -- 扩展：<+>
```

边界：

- 维度不一致：`ER_VECTOR_DIM_MISMATCH`。
- cosine 遇到零向量：`ER_VECTOR_ZERO_NORM`，不返回 NaN。
- 非有限值：写入时拒绝；读取时按位保留，距离计算返回 NULL 并告警。

### 5.3 运算符（可选扩展）

| 运算符 | 含义 | 说明 |
|---|---|---|
| `<->` | L2 | 与 pgvector 一致 |
| `<#>` | 负内积 | 与 pgvector 一致 |
| `<+>` | L1 | 与 pgvector 一致 |
| `<=>` | **不实现** | MySQL NULL-safe equal 冲突 |

### 5.4 错误码

| 错误 | 场景 |
|---|---|
| `ER_VECTOR_DIM_MISMATCH` | 列定义/参数/索引维度不一致 |
| `ER_VECTOR_INVALID_FORMAT` | 字符串不是合法数组 |
| `ER_VECTOR_DIM_OUT_OF_RANGE` | 维度 <1 或 >16383 |
| `ER_VECTOR_ZERO_NORM` | cosine 零向量 |
| `ER_VECTOR_INDEX_METRIC_MISMATCH` | 查询 metric 与索引不一致 |
| `ER_VECTOR_INDEX_BUILD_MEMORY` | 构建超内存上限 |
| `ER_VECTOR_INDEX_SCAN_INSUFFICIENT` | 迭代扫描预算耗尽仍未凑够 K |
| `ER_VECTOR_INDEX_STALE` | 索引落后于表，需要重建 |

---

## 6. 行存储与页设计

### 6.1 现有页模型

- 固定 16KB 页；页 = 38B File Header + 页体 + 8B File Trailer。
- 页类型：`FIL_PAGE_INDEX=0x0000`、`FIL_PAGE_UNDO_LOG=0x0002`、`FIL_PAGE_INODE=0x0003`、`FIL_PAGE_TYPE_BLOB=0x000A`、`FIL_PAGE_TYPE_ALLOCATED=0x000F`。
- 索引页：56B Index Header + 26B infimum/supremum + 用户记录 + page directory。
- BLOB 页：20B Blob Header（Length/NextPage/Offset/SegmentID）+ 16318B 数据。

### 6.2 行记录扩展

`XIR1` 记录在每列前使用 1B 类型标记。新增：

```
clusteredRecordVector     = 7  // 内联：[7][4B 长度 = 4*dim][向量字节]
clusteredRecordOffPageRef = 8  // 溢出：[8][4B 长度 = 20][20B 指针]
```

- 解码时若列元数据是 VECTOR：marker 7 校验 `长度 == 4*dim`；marker 8 校验 `长度 == 20` 并读 Blob 链。
- 两个 marker 必须分开，否则解码器无法区分「内联向量」和「20B 溢出指针」。
- 不改变行版本号：新标记只出现在新写入的数据中；旧数据不含 7/8。
- 行记录格式升级到 `XIR2` 的触发条件：需要支持列级压缩/编码时再议，v1 不动。

### 6.3 内联阈值

- 取 **8126 字节**（16KB 的半页），与 InnoDB 行为对齐。
- 计算整行编码后大小；若超过阈值，按“最大向量优先”依次溢出，直到整行 ≤ 阈值。
- 单个向量本身 ≤ 8126B 时优先内联；多个向量或超大维度时至少一个走溢出。
- 超过 16383 维直接拒绝（MySQL 上限）。

### 6.4 溢出页（BLOB 链）

复用现有 `BlobPage` 与 `BlobManager`，补齐缺口：

现有 BLOB 指针是 20B（`dynamic_format.go:25-26`）：

```
[spaceID u32][firstPageNo u32][offset u32][totalLen u64]
```

行内 marker 8 的值就是这个 20B 指针，和未来 BLOB/TEXT 溢出共用一种格式；列元数据区分子类型。

需要补齐的能力（不是现有代码的简单复用）：

1. `BlobManager` 增加 `WriteBlob(segmentID, data)` 与 `ReadBlobByPointer(spaceID, firstPage, totalLen, offset, length)`；现有 `ReadBlobPartial` 以内存 `blobID` 为键，生产路径不能用。
2. 去掉对内存 `blobMeta` 的依赖：行内指针 + 链头 `BlobHeader.Length` 就是持久元数据；重启后仍可读。
3. 修正 `AllocateBlob` 对 `< 8000B` 直接报错的占位逻辑：是否内联由调用方（行编码器）决定，管理器只负责分配。
4. 分配事务化：在事务对象上维护“已分配页”列表，回滚时释放；崩溃后孤儿页由 GC 回收。
5. 当前 `BlobManager.writeBlobData` 直接 `space.FlushToDisk`，绕过 buffer pool；v1 接受这一现状并把 BLOB 页视为“不可 redo 恢复”，由行可见性兜底；Track B 再接入 buffer pool/redo。
6. 读取：`ReadBlobByPointer` 按需加载；扫描时若投影不含向量则不解码溢出页。
7. 去重：暂不做；相同向量重复存储，后续可加内容哈希。

### 6.5 页容量与 split 修复（前置项）

生产路径是 `EnhancedBTreeIndex`，不是 `DefaultBPlusTreeManager`（后者注释里明确标为 legacy，见 `bplus_tree_manager.go:86`；生产接线在 `table_storage_mapping.go:538`）。

现状与缺口：

- `EnhancedBTreeIndex` 已经有容量计算：`canPersistRecordBlockWith` / `indexRecordBlockSizeWith`（`enhanced_btree_index.go:700-723`）。
- `findLeafPageForInsert`（`:599-618`）在找不到合适叶子时会直接返回一个新分配的叶子，没有重新校验容量；超大记录要到 `persistIndexRecords`（`:1456`）才报 “block too large”。
- 记录块是整页覆盖写（`persistIndexRecords` 构造 block 后 `SetContent`），没有按页截断保护。

修复要求：

1. 插入前用 `indexRecordBlockSizeWith(candidateLeaf, key, value)` 预判；页满走 split，单条记录本身超容量则返回专用 `ErrRecordTooLarge`，由行层改走溢出。
2. `findLeafPageForInsert` 在分配新叶子后重新校验容量，不能假设新页一定能放下。
3. 刷盘前校验 block ≤ `indexRecordBlockCapacity()`；禁止无检查的 `SetContent` 覆盖。
4. `DefaultBPlusTreeManager` 不再作为生产目标，避免修错地方。

该项是向量落地的**前置修复**，建议单独提交并补回归测试（1–2 人日）。

### 6.6 崩溃与回滚

- 行数据：沿用现有聚簇索引与 buffer pool 刷盘路径；向量字节与普通 BLOB 相同。
- Blob 页：分配后立即记录到事务的 undo 列表；崩溃恢复时扫描孤儿页并回收。
- 行内指针与 Blob 链的发布顺序：先写 Blob 页并 fsync，再写行；崩溃后行不存在则 Blob 成为孤儿，由 GC 回收。

---

## 7. 精确检索执行

### 7.1 逻辑计划

识别模式：

```sql
SELECT id, title
FROM docs
WHERE category = 'ai'
ORDER BY DISTANCE(embedding, STRING_TO_VECTOR('[...]'), 'COSINE')
LIMIT 10;
```

逻辑计划：

```
Limit(k)
  Sort(distance ASC)
    Filter(category = 'ai')
      TableScan(docs)
```

优化后：

```
Limit(k)
  VectorTopK(distance, k)
    Filter(category = 'ai')
      ClusteredIndexScan(docs)
```

当前 `parseOrderBy` 只把表达式存成字符串，`recordValueByColumnName` 只解析真实列（`select_executor.go:297-309`、`4219-4247`），所以 `ORDER BY DISTANCE(...)` 和 `ORDER BY dist` 都不能直接工作。P2 需要：

- ORDER BY 支持表达式求值，或先把投影别名物化再排序；
- 识别 `DISTANCE`/`VECTOR_DISTANCE` 调用并生成 `VectorTopK`；
- 保持现有列排序路径不变，新增表达式与别名排序的回归测试。

### 7.2 物理算子

`ExactVectorScan`：

- 顺序扫描聚簇索引叶子页；批量解码行；只解码投影列 + 向量列。
- 每行计算距离；维护大小为 k 的最大堆（O(N log k)）。
- 过滤条件下推：标量条件在距离计算前执行；无法下推的条件在 Top-K 后执行（可能 under-return，需要继续扫描直到凑够 k 或扫描完）。
- 支持 `OFFSET`：内部取 k+offset，再丢弃前 offset。

`VectorTopK` 可独立复用，供 ANN 回表后的重排使用。

### 7.3 距离内核与并行

- float32 累加，最后转 float64；L2 用平方距离排序，最后开方（仅投影时）。
- 4 路展开；Go 编译器自动向量化有限，热点路径可用 build tag 提供 amd64 AVX2 汇编（v1.5）。
- 并行：按叶子页区间切分扫描任务；每个 worker 维护本地 Top-K，最后归并。
- 预算：`vector_exact_scan_workers` 默认 `min(GOMAXPROCS, 8)`；小表（< 10 万行）串行，避免调度开销。

### 7.4 成本与规则

- 精确扫描成本：`N * d * c_dist`。
- HNSW 成本：`ef_search * log(N) * d * c_dist + k * c_fetch`。
- 规则：有 READY 索引且 `LIMIT k` 存在、metric 匹配、无跨表/聚合阻断时优先 ANN；否则精确扫描。
- `EXPLAIN` 输出实际选择与估算行数；`EXPLAIN ANALYZE` 输出访问节点数、距离计算次数、回表次数。

---

## 8. HNSW 索引设计

### 8.1 选型与参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `m` | 16 | 每层邻居数；第 0 层为 `2m` |
| `ef_construction` | 64 | 构建候选宽度 |
| `ef_search` | 40 | 查询候选宽度，运行时 `max(ef_search, k)` |
| `max_level` | 32 | 层数上限 |
| `mL` | `1/ln(m)` | 层级采样参数 |
| `metric` | `EUCLIDEAN` | 索引级固定，查询必须匹配 |

层级采样：`level = floor(-ln(U) * mL)`，`U ∈ (0,1]`。

### 8.2 核心算法

**插入**：

1. 从入口点开始，逐层贪心下降到 `level+1`。
2. 在 `level..0` 每层执行宽度 `ef_construction` 的最佳优先搜索。
3. 用启发式选邻居（优先距离近且方向分散），双向连边。
4. 邻居数超限时按距离裁剪；被裁剪节点的边不主动回补（与 hnswlib 一致）。

**查询**：

1. 从入口点逐层贪心下降（`ef=1`）。
2. 第 0 层用 `ef_search` 宽度的候选堆 + 结果堆搜索。
3. 返回距离最小的 k 个 nodeID；后续按 LOCATOR 回表。

**删除**：tombstone 标记，查询跳过；Vacuum 时修图。

### 8.3 磁盘格式（16KB 页）

新增页类型：

```
FIL_PAGE_TYPE_VECTOR_INDEX = 0x0010
```

所有页共用 38B File Header + 8B Trailer；页体起始为向量页头：

```
VectorPageHeader (16B)
  magic        u32   "XVIP"
  version      u16   1
  headerSize   u16   16
  pageKind     u8    1=META, 2=ELEMENT, 3=NEIGHBOR, 4=LOCATOR, 5=FREE
  flags        u8
  entryCount   u16
  freeOffset   u16
  reserved     u16
```

**META 页（page 0）**：

```
magic            u32    0x58484E53 ("XHNS")
version          u16
dim              u16
metric           u8     1=L2, 2=COSINE, 3=DOT, 4=L1
m                u16
m0               u16    2*m
efConstruction   u16
maxLevel         u8
entryNodeID      u64
entryLevel       u8
nodeCount        u64
tombstoneCount   u64
pageCount        u32
buildLSN         u64
indexUUID        [16]byte
checksum         u32
```

**主键要求**：v1 只允许在含主键（单列或复合）的表上建 HNSW；无主键表回退精确扫描。原因见 §1.1：隐藏 key 是内容哈希，行更新后会变化。聚簇 key 最大长度定为 1024B，超限拒绝建索引。

主键为 FLOAT/DOUBLE 时，现有 `convertKeyToBytes` 使用 `%f`（6 位小数），可能把不同值转成同一个 key；v1 拒绝在此类表上建 HNSW，或先修复转换函数。

**ELEMENT 页**：槽位连续分配，页尾槽目录（u16 offset）。元素元组：

```
nodeID            u64
locatorPage       u32
locatorSlot       u16
keyLen            u16     LOCATOR 里的 key 长度
level             u8
flags             u8      bit0=deleted, bit1=building
vectorLen         u32     = 4*dim
level0Count       u16
level0Neighbors   [m0]u32
upperNeighborPage u32     0=无
vector            [4*dim]byte
```

**LOCATOR 页**：存放聚簇 key 字节，和 ELEMENT 分开，避免变长 key 撑大元素元组：

```
keyLen   u32
keyHash  u64
key      [keyLen]byte   // convertKeyToBytes 后的聚簇 key
```

- 回表：`nodeID → locatorPage/slot → key bytes → 聚簇 B+tree`。
- keyHash 用于校验，不参与查找。
- locator 可做 LRU 缓存；1M 节点、8B 主键约增加 8MB 页数据。

尺寸估算（m=16，m0=32）：

| 维度 | 元素元组 | 每页元素数 |
|---|---|---|
| 384 | ~1.7KB | ~9 |
| 768 | ~3.2KB | ~5 |
| 1536 | ~6.3KB | ~2 |
| 3072 | ~12.5KB | 1 |

**NEIGHBOR 页**：存放 level ≥ 1 的邻居：

```
nodeID       u64
levelCount   u8
for each level:
  count      u16
  ids        [count]u32
```

**FREE 页**：Vacuum 后回收；`pageKind=FREE`，空闲链使用 File Header 的 `PrevPage/NextPage`，不额外占用页体，避免与共享页头冲突。

**校验**：所有页使用 File Header 的 checksum 字段；META 页额外在页体尾部存 CRC32C，加载时双重校验。

**定位**：内存维护 `nodeID -> (elementPage, elementSlot)` 与 `nodeID -> (locatorPage, keyLen)`；加载时扫描 ELEMENT/LOCATOR 页构建。1M 节点约 24–32MB 映射表，可接受。

### 8.4 构建流程（两阶段）

**阶段一：扫描与内存图**

- 顺序扫描聚簇索引；Track A 在表级写锁下扫描（阻塞 DML、允许读），Track B 记录 `delta_start_seq` 后无锁扫描并回放 delta。
- 对每行：解码向量、校验维度、采样 level、插入内存图。
- 内存占用按“总量”计算：`N*4*dim`（向量）+ `N*(m0*4 + 上层邻居 + 映射)`（图与索引）。1M×768 约 3.1GB 向量 + 300–600MB 图，总计约 3.5–4GB；1M×1536 仅向量就约 6.1GB，需要相应提高上限或启用向量 mmap。
- `vector_index_build_mem` 默认 **4GB**，是总上限；建索引前先做 preflight 估算，超限时报 `ER_VECTOR_INDEX_BUILD_MEMORY` 并给出估算值与建议。
- 降内存手段（按优先级）：只在内存保留图、向量写入临时 mmap 文件按需读取；降低 m/ef_construction；最后才是分块外部构建。外部构建是 Track B/P5 的工作项，不推迟到 v1.5。

**阶段二：页化与发布**

1. 写 META 页占位。
2. 按节点插入顺序写 ELEMENT 页（保持局部性：同一父邻居的子节点尽量同页）。
3. 写 NEIGHBOR 页；回填 ELEMENT 的 `upperNeighborPage`。
4. fsync 所有页；写 WAL `BUILD_COMPLETE`；更新 META 计数。
5. 原子发布：sidecar 模式写 `.tmp` 后 rename；tablespace 模式更新系统表中的状态为 READY。

**并发变更**：

- Track A：建索引期间持有表级写锁（阻塞 DML、允许读，与 MySQL 非 ONLINE 建索引一致），不处理并发 DML；构建完成后发布。简单、正确，代价是写入暂停。
- Track B：在 DML 提交路径引入单调递增的 `change_seq`（持久化），并把向量表变更写入 `mysql.xmysql_vector_index_delta`；扫描前记录 `delta_start_seq`，扫描结束后回放 `seq > delta_start_seq` 的变更，直到追平当前 seq 再发布。当前仓库没有持久 TSN/commit sequence，这部分是新增基础设施，不能假设已有。
- delta 超过阈值（如节点数 10%）放弃增量，直接重建。
- 发布前查询走精确扫描；发布后走索引。

### 8.5 查询流程

```
输入：query vector q, k, ef_search, filters
1. 检查索引状态 READY、metric 匹配、维度匹配
2. entry = meta.entryNode
3. for level = entryLevel .. 1: greedy descend
4. layer0: best-first search(width=ef)
5. 对每个候选 nodeID:
     key = readLocator(nodeID)
     row = clusteredLookup(key)
     if !visible(row, currentVisibilityFence): continue
     if !filters(row): continue
     emit(row)
6. 若结果 < k 且允许迭代扫描：扩大 ef，继续
7. 返回
```

- 可见性：沿用当前引擎的 `applyPendingClientTransactionVisibility` 语义；索引不存 trx_id，命中后回表，再按读侧 overlay 过滤未提交/已删除行。不要假设存在持久 TSN。
- 回表：locator key → 聚簇 B+tree；批量预取；locator 可做 LRU 缓存。
- 距离重算：索引存的是原始 float32 向量，与表内一致；默认不重算；若启用量化，则必须回表重算。

### 8.6 过滤与迭代扫描

对齐 pgvector 0.8：

| 变量 | 默认 | 说明 |
|---|---|---|
| `vector_iterative_scan` | `off` | `off` / `relaxed_order` / `strict_order` |
| `vector_max_scan_tuples` | 20000 | 单次查询最多访问节点 |
| `vector_scan_mem_multiplier` | 1 | 结果集内存放大倍数 |

策略：

- `off`：先 ANN 取 k，再过滤；不足返回少于 k，并置 warning。
- `relaxed_order`：允许近似距离顺序；过滤不足时继续扩展 ef。
- `strict_order`：维护距离上界，按精确顺序输出；内存更大。
- 预算耗尽：返回已有结果 + `ER_VECTOR_INDEX_SCAN_INSUFFICIENT` warning，不静默补全。

### 8.7 更新、删除与 Vacuum

- `UPDATE` 向量列：插入新节点 → tombstone 旧节点；同一事务内完成。
- `DELETE`：tombstone。
- Vacuum 触发：
  - tombstone 比例 > 20%；或
  - 手动 `VACUUM VECTOR INDEX idx`；或
  - `OPTIMIZE TABLE` / `ALTER TABLE ... FORCE`。
- Vacuum 步骤：
  1. 扫描 ELEMENT 页，收集 tombstone 节点。
  2. 对每个 tombstone，从邻居列表中移除；对受影响的邻居重新执行局部搜索补边。
  3. 回收空页；更新 META 计数；写 WAL。
  4. 比例过高时直接重建（更快）。
- 崩溃中断：Vacuum 可重入；页头 `flags` 标记进行中，恢复后继续或回滚。

### 8.8 事务、WAL 与恢复

**Track A（sidecar）**：

- 图更新写 WAL 后返回；WAL 记录：`INSERT_NODE`、`UPDATE_NEIGHBORS`、`TOMBSTONE`、`META`、`CHECKPOINT`。
- WAL 格式：

```
[LSN u64][type u8][len u32][payload][crc32c u32]
```

- 事务提交时 group commit；回滚写补偿记录（删除节点/恢复邻居）。
- 崩溃恢复：加载最近 checkpoint 页 + 回放 WAL；若 WAL 损坏或版本不符，标记索引 STALE，后台从表重建。
- 查询在恢复完成前不使用索引。

**Track B（tablespace）**：

- 索引页进入 buffer pool；但当前 `StorageProviderAdapter.WritePage` 直接 `FlushToDisk`、不经过 redo（`storage_manager.go:1775`），所以**不能假设复用数据页 redo**。
- 索引继续使用自己的 WAL（与 Track A 相同），只是页的落盘位置从 sidecar 换成 tablespace 段；checkpoint 时把索引页 LSN 与 META 一起持久化。
- 事务回滚恢复旧邻居数组：记录反向边操作（逻辑 undo）；页级 undo 作为后续优化。
- 崩溃后校验 META 的 UUID/LSN 与表状态；落后则回放索引 WAL，WAL 不可用则标记 STALE 并重建。

### 8.9 并发

- Track A：索引级 `RWMutex`；查询读锁，写入/构建/Vacuum 写锁。写入吞吐有限，但实现简单；后续按节点分片。
- Track B：页 latch + 节点级轻量锁；查询无全局锁；插入时只锁受影响节点及其邻居。
- 访问标记（visited）：每索引维护 `[]uint32` epoch 数组；查询取唯一 epoch，避免每次分配大 map。
- 构建与查询并发：构建期间索引不可见；发布屏障保证不出现半成品。

### 8.10 规划器集成

- 新增逻辑/物理节点：`VectorIndexScan(index, q, k, ef, metric, filters)`。
- 触发条件：
  - `ORDER BY DISTANCE(col, const, metric) ASC LIMIT k`；
  - 索引 READY、metric 匹配、列匹配；
  - 无聚合/窗口/跨表阻断。
- 代价比较：ANN 估算 vs 精确扫描；小表（< 5 万行）可强制精确。
- `EXPLAIN`：

```
-> Vector index scan on idx_docs_embedding
   metric=cosine  ef_search=100  limit=10
   -> Filter: (category = 'ai')
```

### 8.11 与 pgvector 的差异

| 点 | pgvector | XMySQL |
|---|---|---|
| 页管理 | PostgreSQL buffer manager | 自建 buffer pool / sidecar LRU |
| 元组 | `HnswElementTuple` + `HnswNeighborTuple` | 同构的 ELEMENT/NEIGHBOR 页 |
| 构建 | 内存图 → `FlushPages` → WAL | 同构两阶段 |
| 事务 | MVCC + WAL | Track A 逻辑补偿；Track B 页级 redo/undo |
| 过滤 | `hnsw.iterative_scan` | `vector_iterative_scan` |
| 监控 | `pg_stat_progress_create_index` | `information_schema.xmysql_vector_index_progress` |

### 8.12 索引维护写入路径

所有会改变“被索引列/主键”的路径都必须经过同一个 hook，否则索引会静默落后：

| 写入路径 | 入口 | 维护动作 |
|---|---|---|
| INSERT | `StorageAdapter.InsertRecord` / DML operator | 新增节点（先写 locator） |
| UPDATE | `StorageAdapter.UpdateRecord` | 向量或 PK 变化：tombstone 旧节点 + 新节点 |
| DELETE | `StorageAdapter.DeleteRecord` | tombstone |
| 复制 apply | replication applier → storage adapter | 同上；索引不存在则跳过 |
| ALTER/CTAS/分区重写 | executor DDL / partitioned btree | 按新行重建或批量更新 |
| 二级索引回填 | index sync | 不涉及向量列不动；涉及则重建 |
| LOAD DATA / 批量导入 | bulk load path | 批量构建；完成后发布 |

任何路径无法维护时，把 `mysql.xmysql_vector_indexes` 中的状态置 STALE；查询检测到 STALE 回退精确扫描，后台任务重建。索引是派生结构，正确性不依赖它。

---

## 9. 生命周期管理

### 9.1 DDL

```sql
CREATE VECTOR INDEX name ON t (col) USING HNSW WITH (...);
ALTER TABLE t ADD VECTOR INDEX name (col) USING HNSW WITH (...);
DROP INDEX name ON t;
ALTER TABLE t RENAME INDEX old TO new;
TRUNCATE TABLE t;          -- 级联清空索引
DROP TABLE t;              -- 级联删除索引文件/段
ALTER TABLE t MODIFY col VECTOR(N);  -- 维度变更需重建
```

- 同一列只允许一个 HNSW 索引（v1）。
- v1 要求目标表有主键（单列或复合）；无主键表报错并建议使用精确扫描。
- 索引名遵循 MySQL 索引命名规则；大小写不敏感。
- `CREATE VECTOR INDEX` 是 XMySQL 扩展；MySQL 客户端工具可能不识别，需在文档注明。

### 9.2 状态机与发布

```
PENDING -> BUILDING -> READY
                    -> FAILED
READY -> STALE -> BUILDING -> READY
```

- 元数据表：`mysql.xmysql_vector_indexes`（库、表、索引、列、dim、metric、m、ef_construction、状态、UUID、build_lsn、错误信息）。
- 状态更新与文件发布在同一事务/原子 rename 后完成。
- 查询只使用 READY；STALE 时回退精确扫描。

### 9.3 重建与迁移

- `ALTER TABLE ... REBUILD VECTOR INDEX idx` 或 `VACUUM VECTOR INDEX idx REBUILD`。
- 格式版本升级：META 页 `version` 不兼容时自动重建。
- 从 MySQL 9 导入：binlog 回放或 `INSERT` 导入后建索引。

### 9.4 备份恢复

- 逻辑备份：`mysqldump` 使用 `--hex-blob`；恢复后重建索引。
- 物理备份：sidecar 文件与表空间一起复制；恢复后校验 UUID/LSN，不一致则重建。
- 副本：索引文件不参与复制，由副本本地构建；或复制系统表状态并延迟构建。

---

## 10. 观测与运维

### 10.1 元数据与 SHOW

- `SHOW INDEX FROM t`：`Index_type = HNSW`，`Comment = metric=cosine,m=16,ef_construction=64`。
- `SHOW CREATE TABLE` 输出 `VECTOR INDEX` 定义（扩展语法）。
- `information_schema.columns`：`DATA_TYPE=vector`、`COLUMN_TYPE=vector(N)`。
- 新增 `information_schema.xmysql_vector_indexes`、`xmysql_vector_index_progress`。

### 10.2 变量

| 变量 | 作用域 | 默认 |
|---|---|---|
| `vector_ef_search` | session/global | 40 |
| `vector_iterative_scan` | session/global | off |
| `vector_max_scan_tuples` | session/global | 20000 |
| `vector_scan_mem_multiplier` | session/global | 1 |
| `vector_index_build_mem` | global | 4GB（总量上限） |
| `vector_exact_scan_workers` | global | min(GOMAXPROCS, 8) |
| `vector_index_auto_vacuum` | global | on |

### 10.3 指标

- 构建：耗时、节点数、页数、峰值内存、WAL 大小。
- 查询：访问节点数、距离计算次数、回表次数、迭代次数、under-return 次数。
- 索引：tombstone 比例、页利用率、缓存命中率。
- 质量：定期抽样精确对比，输出 recall@k。

### 10.4 EXPLAIN

```
EXPLAIN ANALYZE
SELECT id FROM docs
ORDER BY DISTANCE(embedding, STRING_TO_VECTOR('[...]'), 'COSINE')
LIMIT 10;
```

输出：索引名、metric、ef_search、实际访问节点数、过滤后命中数、回表数、总耗时。

---

## 11. 测试与验收

### 11.1 单元与属性测试

- 编码/解码往返：随机维度、随机值、边界值（0、±max float、次正规数）。
- 字符串解析：合法/非法数组、空白、科学计数法、超长输入。
- 距离：与 float64 参考实现对比（容差 1e-6）；对称性；L2 三角不等式抽样。
- 页格式：序列化/反序列化往返；损坏页校验（magic/checksum/长度）。
- 解析器：`VECTOR(1)`、`VECTOR(16383)`、`VECTOR(0)`、`VECTOR()`、大小写混用。

### 11.2 兼容性

- MySQL 9.7：`VECTOR` 类型、函数、`SHOW`/`INFORMATION_SCHEMA` 输出对比。
- 注意 `DISTANCE` 只在 HeatWave/MySQL AI 可用；社区版对比只覆盖类型与转换函数。
- 复制：MySQL 9 → XMySQL 的 binlog 回放；XMySQL → XMySQL 主从。
- JDBC：`ResultSet.getBytes()`、`getObject()`、`PreparedStatement.setBytes()`。

### 11.3 端到端

- DDL → INSERT → SELECT（精确/ANN）→ UPDATE → DELETE → VACUUM → 重启 → 再查询。
- 事务：回滚后行与索引都不可见；读侧 overlay 不看到未提交节点。
- 过滤：高选择性/低选择性、under-return、迭代扫描三种模式。
- 分区表、临时表、视图：v1 明确不支持向量索引，回退精确扫描。

### 11.4 ANN 质量与性能

- 数据集：SIFT1M/GIST1M 或合成 1M×768 正态分布。
- 指标：recall@10、P50/P99 延迟、构建时间、索引大小、内存峰值。
- 参数矩阵：m ∈ {8,16,32}，ef_construction ∈ {64,128,200}，ef_search ∈ {40,100,200}。
- 门禁：recall@10 ≥ 0.95 才允许发布。

### 11.5 故障与并发

- 注入点：构建中、flush 中、发布前、插入中、Vacuum 中。
- 恢复断言：索引 READY 且结果正确，或 STALE 且回退精确扫描；不得返回错误结果。
- 并发：N 写 + M 读 + Vacuum；`-race` 全绿；死锁检测。
- 页损坏：随机翻转字节，校验和应拒绝并触发重建。

### 11.6 回归门禁

- 现有测试全绿。
- 新增测试覆盖：类型、函数、协议、复制、索引、恢复。
- 性能基线：精确扫描吞吐、ANN 延迟不劣化超过 10%。

---

## 12. 实施计划

### 12.1 两条交付轨道

**Track A：可用版（先拿端到端能力）**

- 精确检索 + sidecar HNSW + 崩溃重建。
- 不做页级 WAL、Vacuum 修图、并行构建。
- 适合演示、内部试用、简历项目。

**Track B：PG 级（目标形态）**

- 页内 HNSW + WAL/redo + Vacuum + 迭代扫描 + 并行构建 + 完整监控。
- 适合对外承诺“向量数据库级”能力。

建议：先 A 后 B，页格式从第一天按 B 定义，A 只替换存储位置与恢复策略，避免二次迁移。

### 12.2 里程碑与工期（单人，人日）

| 阶段 | 内容 | Track A | Track B |
|---|---|---|---|
| P0 | 格式冻结、测试语料、兼容性验证 | 2–3 | 2–3 |
| P1 | 类型/DDL/存储/协议；B+tree 容量修复；Blob 生产化 | 9–12 | 9–12 |
| P2 | 函数/精确扫描/并行 Top-K；ORDER BY 表达式 | 5–7 | 5–7 |
| P3 | 客户端/复制/INFORMATION_SCHEMA | 4–6 | 4–6 |
| P4 | HNSW 核心（内存图、查询） | 5–7 | 5–7 |
| P5 | 页格式/构建/扫描；LOCATOR；构建内存/mmap | 6–8 | 9–13 |
| P6 | DML/事务/WAL/恢复/Vacuum；change_seq（B） | 5–7 | 12–17 |
| P7 | 迭代扫描/规划器/监控/压测 | 4–6 | 6–9 |
| 合计 | | **40–56** | **52–74** |

日历估算：Track A 约 8–11 周；Track B 约 11–15 周（单人、含测试与缓冲）。多人并行可压缩 P1/P2/P4，但 P5/P6 的存储与恢复工作高度耦合，不建议超过 2 人并行。

### 12.3 人员与依赖

- 1 名熟悉存储引擎的工程师主导 P1/P5/P6。
- 1 名 SQL/执行器工程师负责 P2/P7。
- 测试由同一团队承担；需要一台可跑 MySQL 9.7/HeatWave 的兼容性环境。
- 前置项：修复 B+tree 页容量检查与 split（见 6.5），约 1–2 人日。

---

## 13. 风险与取舍

| 风险 | 影响 | 缓解 |
|---|---|---|
| 协议/客户端不认 242 | 服务端能查、客户端读不出 | P0 用真实驱动验证；提供 bytes 回退；文档注明 |
| 页容量未校验 | 大向量写坏相邻页 | 前置修复 6.5；内联阈值 + 溢出 |
| WAL/恢复不完整 | 崩溃后索引损坏 | Track A 重建兜底；Track B 引入页级 redo/undo |
| 构建内存超限 | 大表无法建索引 | 内存上限 + 明确错误；后续外部构建 |
| 过滤召回差 | 有 WHERE 时结果不足 | 迭代扫描 + under-return warning |
| 并发写入图退化 | 召回下降 | 节点级锁 + Vacuum + 定期重建 |
| MySQL `DISTANCE` 社区版缺失 | 兼容测试无法对拍 | 以 HeatWave/MySQL AI 为基准；单测覆盖语义 |
| 格式锁死 | 后续升级困难 | META version + UUID + 自动重建 |
| 索引与表不一致 | 错误结果 | 可见性检查 + 状态机 + 抽样对拍 |
| 没有持久 TSN/commit seq | Track B 的在线构建/可见性无法落地 | 新增 `change_seq` 与 delta 表；Track A 用表锁绕过 |
| 无主键表身份不稳定 | 索引指向错误行 | v1 要求主键；无主键回退精确扫描 |
| 聚簇 key 变长且可能很长 | LOCATOR 页膨胀/无法索引 | 上限 1024B；超限拒绝建索引并提示 |
| ORDER BY 只解析列名 | `ORDER BY DISTANCE(...)` 无法执行 | P2 增加表达式/别名排序 |
| BlobManager 生产化不足 | 溢出写入不可靠 | P1 补 API、持久元数据、事务回收 |
| 索引页头/校验设计错误 | 加载即损坏 | P0 冻结格式；16B 头、统一 checksum、FREE 用 File Header 链 |

### 取舍说明

- **不先做 IVFFlat**：HNSW 在召回/延迟上更稳，且 pgvector 的 HNSW 设计可直接借鉴；IVFFlat 留到 v2。
- **不把 HNSW 放进隐藏表**：查询要走 B+tree，随机访问代价高；MariaDB 方案适合事务复用，但性能不占优。
- **不实现 `<=>`**：MySQL 语义冲突，收益低。
- **v1 不做量化**：先保证正确性与格式稳定；量化会引入重排与召回损失，放到 v2。

---

## 14. 待确认问题

1. **目标规模**：单表行数、维度、QPS、写入比例？这决定构建内存上限、是否需要并行构建、sidecar 还是页内。
2. **兼容目标**：是否必须与 MySQL 9 社区版逐字节/逐函数一致，还是允许 XMySQL 超集（`DISTANCE`、`<->` 等扩展）？
3. **事务要求**：索引是否必须与表在同一事务中原子可见？如果是，直接走 Track B；如果可接受“最终一致 + 重建”，Track A 足够。
4. **首个场景**：内部 RAG/知识库、对外产品、还是简历项目？这决定优先做精确检索还是先做 HNSW 演示。
5. **部署形态**：单机嵌入式、单机服务、还是主从？影响 sidecar 文件的生命周期与备份策略。

---

## 15. 参考

- MySQL 9.7 Reference Manual, Vector Functions: <https://dev.mysql.com/doc/refman/9.7/en/vector-functions.html>
- MySQL 9.0.0 Release Notes（VECTOR 类型引入）: <https://docs.oracle.com/cd/E17952_01/mysql-9.7-relnotes-en/news-9-0-0.html>
- pgvector 源码（HNSW build/scan）: <https://github.com/pgvector/pgvector>
- pgvector HNSW 源码解析（metapage / element / neighbor tuple，2025-11）: <https://github.com/digoal/blog/blob/master/202511/20251104_11.md>
- VLDB 2025, Turbocharging Vector Databases using Modern SSDs: <https://www.vldb.org/pvldb/vol18/p4710-do.pdf>
- MariaDB Vector 实现说明: <https://mariadb.org/mariadb-vector-how-it-works/>

---

## 附录 A：距离计算伪代码

```go
func L2(a, b []float32) float64 {
    var sum float64
    for i := range a {
        d := float64(a[i]) - float64(b[i])
        sum += d * d
    }
    return math.Sqrt(sum)
}

func Dot(a, b []float32) float64 {
    var sum float64
    for i := range a {
        sum += float64(a[i]) * float64(b[i])
    }
    return -sum // DISTANCE 语义：越小越相似
}

func Cosine(a, b []float32) (float64, error) {
    var dot, na, nb float64
    for i := range a {
        av, bv := float64(a[i]), float64(b[i])
        dot += av * bv
        na += av * av
        nb += bv * bv
    }
    if na == 0 || nb == 0 {
        return 0, ErrZeroNorm
    }
    return 1 - dot/(math.Sqrt(na)*math.Sqrt(nb)), nil
}
```

## 附录 B：SQL 示例

```sql
-- 建表
CREATE TABLE kb_chunks (
  id BIGINT PRIMARY KEY,
  doc_id BIGINT NOT NULL,
  content TEXT,
  embedding VECTOR(1536) NOT NULL
);

-- 写入
INSERT INTO kb_chunks (id, doc_id, content, embedding)
VALUES (1, 100, 'hello', STRING_TO_VECTOR('[0.1, 0.2, 0.3]'));

-- 精确检索
SELECT id, content,
       DISTANCE(embedding, STRING_TO_VECTOR('[0.1, 0.2, 0.3]'), 'COSINE') AS dist
FROM kb_chunks
ORDER BY dist
LIMIT 10;

-- 建索引（XMySQL 扩展）
CREATE VECTOR INDEX idx_kb_embedding ON kb_chunks (embedding)
  USING HNSW WITH (metric = 'cosine', m = 16, ef_construction = 64);

-- ANN 检索
SET vector_ef_search = 100;
SELECT id
FROM kb_chunks
ORDER BY DISTANCE(embedding, STRING_TO_VECTOR('[0.1, 0.2, 0.3]'), 'COSINE')
LIMIT 10;

-- 带过滤的 ANN
SET vector_iterative_scan = 'relaxed_order';
SELECT id
FROM kb_chunks
WHERE doc_id = 100
ORDER BY DISTANCE(embedding, STRING_TO_VECTOR('[0.1, 0.2, 0.3]'), 'COSINE')
LIMIT 10;

-- 维护
VACUUM VECTOR INDEX idx_kb_embedding;
```

## 附录 C：改动点清单

| 模块 | 文件 | 改动 |
|---|---|---|
| 解析器 | `server/innodb/sqlparser/token.go` | 新增 `VECTOR` 关键字 |
| 解析器 | `server/innodb/sqlparser/sql.y`、`sql.go` | 类型规则、索引语法、重新生成 |
| 解析器 | `server/innodb/sqlparser/ast.go` | `SQLType()` 映射 |
| 元数据 | `server/innodb/metadata/column_def.go` | `TypeVector`、校验、SQL 输出 |
| 元数据 | `server/innodb/metadata/column.go`、`util.go`、`utils.go` | 类型分支、校验、转换 |
| 基础类型 | `server/innodb/basic/types.go`、`value.go` | `ValueTypeVector`、构造/比较 |
| 存储 | `server/innodb/engine/record_codec.go` | 记录标记 7/8、编解码 |
| 存储 | `server/innodb/manager/enhanced_btree_index.go`、`enhanced_btree_adapter.go` | 容量预判、split、`ErrRecordTooLarge` |
| 存储 | `server/innodb/storage/wrapper/blob/blob_manager.go` | `WriteBlob`、指针读、事务回收、去内存元数据 |
| 执行 | `server/innodb/plan/expression.go` | 函数分发、距离计算 |
| 执行 | `server/innodb/engine/select_executor.go` | 计划识别、Top-K、回表、ORDER BY 表达式/别名 |
| 执行 | `server/innodb/engine/executor_ddl_create.go`、`executor_ddl_statements.go` | DDL |
| 事务 | `server/innodb/engine/client_transaction_visibility.go`、DML 提交路径 | Track B：`change_seq`、delta、可见性对接 |
| 协议 | `server/common/type.go`、`protocol_column_type.go` | 242 常量、列元数据 |
| 协议 | `server/protocol/resultset_encoder.go`、`mysql_codec.go` | 二进制安全行编码（实际生效路径） |
| 协议 | `server/protocol/prepared_statement_manager.go` | 参数/二进制行 |
| 复制 | `server/replication/binlog_writer.go`、`native_decoder.go` | 维度元数据、校验 |
| 索引 | 新增 `server/innodb/vectorindex/**` | HNSW、ELEMENT/NEIGHBOR/LOCATOR 页、WAL、Vacuum |
| 监控 | `server/innodb/manager/info_schema_manager.go` | 视图与统计 |
| 测试 | `server/innodb/engine/*_test.go` 等 | 兼容/恢复/性能 |

## 附录 D：验收清单

- [ ] `CREATE TABLE ... VECTOR(N)`、`SHOW CREATE TABLE`、`INFORMATION_SCHEMA` 正确
- [ ] `STRING_TO_VECTOR`/`VECTOR_TO_STRING`/`VECTOR_DIM`/`DISTANCE` 语义正确
- [ ] 精确 KNN 与暴力结果一致
- [ ] `ORDER BY DISTANCE(...)` 与 `ORDER BY 别名` 可执行
- [ ] 文本/二进制协议、JDBC 读写正确
- [ ] binlog 242 回放正确
- [ ] HNSW 仅在有主键表上创建；无主键表回退精确扫描
- [ ] HNSW 构建/查询/更新/删除/Vacuum 正确，LOCATOR 回表正确
- [ ] 1M×768 构建在 4GB 内存上限内完成
- [ ] 崩溃恢复后索引可用或自动重建
- [ ] recall@10 ≥ 0.95，P99 延迟达标
- [ ] EXPLAIN、变量、指标、错误码齐全
- [ ] 现有回归测试全绿
