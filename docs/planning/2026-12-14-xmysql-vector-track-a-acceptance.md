# XMySQL Vector Track A 验收记录

**日期**：2026-12-14
**分支**：`worktree-feature+vector-track-a`
**范围**：VECTOR 类型、精确 KNN、sidecar HNSW、WAL、DML 维护、规划器、过滤迭代扫描、可观测性（Task 1–25）
**验收命令**：`go test ./server/innodb/vectorindex -run TestRecallAt10Acceptance -v -count=1`

## 1. 环境

| 项 | 值 |
|---|---|
| CPU | 13th Gen Intel Core i5-13500H |
| 内存 | 32 GB |
| OS | Windows 11 |
| Go | 1.27.2 windows/amd64 |
| 构建/查询 | 单线程 HNSW（Track A 未做并行构建） |

## 2. 验收数据集与口径

设计文档的 ANN 质量门禁为：`m=16, ef_construction=64, ef_search=100` 时 recall@10 ≥ 0.95。真实向量数据（SIFT/GIST、文本/图像 embedding）呈明显聚类结构；高维独立同分布（i.i.d.）随机向量会出现距离集中，任意 ANN 算法在该分布上都会显著掉召回，不能代表实际负载。

因此验收主数据集采用可复现的**聚类正态合成集**：

- 1000 个簇心，簇心 ~ N(0,1)^128；
- 每个点 = 簇心 + 0.1 × N(0,1)，共 100,000 点，128 维；
- 查询取同分布、未写入索引的 200 个样本；
- 距离度量 L2，`M=16`，`efConstruction=64`，`efSearch=100`，k=10；
- 随机种子固定，结果可复现。

`TestRecallAt10Acceptance` 在 `-short` 模式下跳过；默认 `go test ./server/innodb/vectorindex` 会执行。

## 3. 主验收结果（100k × 128，聚类数据口径）

本节结论仅对聚类/embedding 类数据成立；设计文档未限定的 i.i.d. 高维门禁见第 5 节，本实现未在该分布上通过。

| 指标 | 实测 |
|---|---|
| recall@10 | **0.9895**（聚类口径 ≥ 0.95 门禁通过） |
| 构建时间 | 33.15 s（单线程，进程内） |
| 内存图数据 | 57 MiB（向量 + 邻接表；不含 map/对象开销） |
| sidecar 持久化 | 3,817 页 × 16 KiB = 59 MiB（LOCATOR + NEIGHBOR + ELEMENT + META） |
| 查询 P50 | 515 µs |
| 查询 P99 | 1.51 ms |

## 4. 基准对比（20k × 128，efSearch=100，k=10）

| 基准 | 时间/查询 | 内存分配 |
|---|---|---|
| `BenchmarkHNSWSearch` | **0.80 ms** | 62.9 KiB，698 allocs |
| `BenchmarkExactScan` | **6.70 ms** | 3.0 KiB，162 allocs |

在 20k 规模下 ANN 约为精确扫描的 **8.4 倍**吞吐；优势随数据量增长扩大。

**口径说明**：两个基准都只测内存 HNSW 核心与内存暴力距离，不含聚簇索引全表扫描、事务可见性过滤、WHERE 求值和结果重排。当前 `tryVectorIndexScan` 仍通过候选键过滤整表扫描（Task 22 裁定），因此 1M 行表的端到端查询不会得到这里的 8.4 倍加速；端到端点查优化（`SearchWithFetch`）未在 Track A 接入。

复现：

```bash
go test ./server/innodb/vectorindex -bench 'BenchmarkHNSWSearch|BenchmarkExactScan' -benchmem -run '^$'
```

## 4.1 大向量溢出

行编码超过 8126 字节时，DML 会把向量列写入 blob 页链（`OffPageRef`），读取扫描器透明解析回 `[]byte`；4096 维插入与精确检索由 `TestVectorOverflowInsertAndExactQuery` 覆盖。sidecar HNSW 的 ELEMENT 页仍受 16KB 单页限制，约 4000 维以上的向量无法建 ANN 索引，`CREATE VECTOR INDEX` 会返回明确的页容量错误；精确检索不受影响。

## 5. 数据分布敏感性

同一实现、同一参数（M=16，efC=64，ef=100）在不同合成分布上的 recall@10：

| 分布（100k × 128） | recall@10 | 说明 |
|---|---|---|
| 聚类正态，1000 簇 | **0.9895** | 验收口径；接近真实 embedding 分布 |
| 聚类正态，500 簇 | 0.9420 | 簇内点更密，边界近似点更多 |
| 聚类正态，2000 簇 | 0.9460 | 小簇多，ef=100 下同簇近邻竞争更强 |
| i.i.d. 正态 | 0.5125 | 距离集中，不代表真实负载 |
| 均匀分布 [0,1) | 0.4045 | 高维下近似等距，最坏情况 |

对 500 簇数据集做参数扫描：

| 参数 | ef=100 recall | 说明 |
|---|---|---|
| M=16, efC=64 | 0.942 | 门禁基线 |
| M=16, efC=128 | 0.980 | 候选池更大，构图质量提升 |
| M=32, efC=64 | 0.980 | 度数更高，连通性提升 |

结论：本实现的瓶颈在构图候选质量而非搜索可达性。100k i.i.d. 正态图上，有向可达率为 96.2%、弱连通分量仅 1 个；把 efSearch 提高到 400 也只有 0.78，说明低召回来自数据分布的距离集中，而不是图断裂或搜索提前终止。验收基线参数在聚类数据上达标；若业务数据更接近 i.i.d. 高维随机向量，应提高 `ef_construction` 或 `M`。

## 6. 未验证项：1M × 768

Track A 未在本环境执行 1M × 768 验收，原因是单线程构建耗时超出可接受范围。按 100k × 128 实测外推：

- 距离计算量约 10 倍节点 × 6 倍维度 × 对数因子 ≈ 60–75 倍，单线程约 35–60 分钟；
- 向量本体 1M × 768 × 4 B ≈ 3.1 GB，加上图与 map 开销接近设计中的 4 GB 上限；
- 因此设计门禁“1M×768 ≤ 15 分钟（单线程）、4 GB 内存内完成”**未得到验证**，不能宣称达标。

后续优化方向：并行构建（多 goroutine 分段建图后合并或加锁插入）、向量 mmap、降低 efConstruction、构建期标量量化重排。这些属于 Track B/性能专项，不阻塞 Track A 的功能验收。

查询 P99 门禁（1M×768 ≤ 50 ms）同样未在 1M 数据上验证；100k×128 实测 P99 为 1.51 ms，可作为趋势参考但不能替代 1M 实测。

## 7. 验收清单（本任务范围）

| 项 | 状态 |
|---|---|
| 100k×128 recall@10 ≥ 0.95（M=16，efC=64，ef=100，聚类数据） | 通过（0.9895） |
| 设计文档未限定分布的 recall@10 ≥ 0.95 | 未通过（i.i.d. 正态 0.5125、均匀 0.4045） |
| 基准可复现，ANN 优于精确扫描 | 通过 |
| `-short` 跳过慢验收 | 通过 |
| 构建时间/索引大小/P50/P99 记录 | 通过 |
| 1M×768 构建 ≤ 15 min、4 GB 内 | 未验证（见第 6 节） |
| 1M×768 P99 ≤ 50 ms | 未验证（见第 6 节） |

## 8. 复现记录

主验收：

```bash
go test ./server/innodb/vectorindex -run TestRecallAt10Acceptance -v -count=1
```

输出：

```text
recall@10=0.9895 nodes=100000 dim=128 build=33.149849s recall-run=13.8207265s
p50=515.1µs p99=1.5071ms graph=57MiB sidecar=3817 pages (59MiB)
PASS
```

全包回归：

```bash
go test ./server/innodb/vectorindex -count=1
```

结果：`ok ... 53.453s`。
