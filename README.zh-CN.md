<div align="center">
  <img src="xmysql-logo.png" width="300" alt="XMySQL Server logo">

  # XMySQL Server

  **一个用 Go 编写的实验性单机关系型数据库** —— 对客户端提供 MySQL 兼容的网络协议，底层是受 InnoDB 启发的存储与执行引擎。

  [English](README.md) · [简体中文](README.zh-CN.md)

  main [![Go CI (main)](https://github.com/zhukovaskychina/xmysql-server/actions/workflows/go.yml/badge.svg?branch=main)](https://github.com/zhukovaskychina/xmysql-server/actions/workflows/go.yml?query=branch%3Amain)
  dev [![Go CI (dev)](https://github.com/zhukovaskychina/xmysql-server/actions/workflows/go.yml/badge.svg?branch=dev)](https://github.com/zhukovaskychina/xmysql-server/actions/workflows/go.yml?query=branch%3Adev)
  [![Go Version](https://img.shields.io/badge/go-1.24%2B-00ADD8?logo=go)](https://go.dev/dl/)
  [![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
  [![Latest Release](https://img.shields.io/github/v/release/zhukovaskychina/xmysql-server?sort=semver)](https://github.com/zhukovaskychina/xmysql-server/releases)
</div>

> [!WARNING]
> XMySQL Server 仍在活跃开发中，**尚未达到生产可用状态**。请勿用于生产负载，也不要存放无法恢复的数据。对 MySQL 与 InnoDB 的兼容是部分的，具体范围以[兼容性文档](docs/compatibility/mysql84_compatibility_matrix.md)为准。

## 项目概览

XMySQL Server 是一个数据库系统工程项目：它实现了 MySQL 客户端/服务端协议，客户端可以用标准的 MySQL 驱动或工具连上来；后端则是受 InnoDB 启发的存储引擎与执行栈。项目用于研究、教学和工程实践——在一个可以完整读懂的代码库里，实现并验证关于存储布局、并发控制、崩溃恢复和查询执行的想法。

它**不是** MySQL 的即插即用替代品。已支持的 SQL、协议命令和已知缺口都被明确记录，以免预期落空。

## 当前可用能力

以下能力已在聚焦路径上跑通，并有对应的 Go 测试或 JDBC 集成测试：

| 能力 | 状态 | 说明 |
| --- | --- | --- |
| **客户端连接** | ✅ 可用 | 实现 MySQL 握手；可用 mysql CLI、JDBC 驱动、DataGrip 等 MySQL 兼容客户端连接 |
| **JDBC** | ✅ 可用 | 提供 Maven 测试套件，覆盖连接、系统变量、预处理语句、元数据、DML/DDL 与事务 |
| **增删改查** | ✅ 可用 | `INSERT` / `SELECT` / `UPDATE` / `DELETE`，含批量插入与预处理语句绑定 |
| **预处理语句** | ✅ 可用 | `PREPARE` / `EXECUTE` / `FETCH` / `RESET` / `CLOSE`，支持服务端游标与 `SEND_LONG_DATA` |
| **事务** | ✅ 可用 | 显式事务、提交、回滚、Savepoint |
| **常用 DDL** | ✅ 可用 | 建库建表、索引、主键/外键约束、`SHOW` 元数据查询 |
| **复制 / 备份** | 🚧 部分 | 逻辑复制与备份工具已实现，尚未与 MySQL 全量事件/插件语义对齐 |

逐条命令的支持状态见 [MySQL 8.4 命令支持基线](docs/compatibility/mysql84_command_support.md)。

> 能力状态按聚焦路径判定；`partial` 表示命令路径存在且有测试，但不宣称与 MySQL 在所有能力协商细节上完全一致。

## 性能说明

### 单行热点更新 · 1,000 万行 · 512 并发

本轮使用本地开发版本，提前停止后保留 85 个完整分钟，平均每秒成功 599.52 次，失败 3,216 次。两条曲线均取前 85 分钟。未取得全程 P99，未做重启校验。

![热点更新 P99、失败次数、吞吐和服务端 RSS 分钟曲线](docs/planning/2026-12-17-xmysql-10m-commit-pipeline.zh-CN.svg)

[压测记录](docs/planning/2026-12-17-xmysql-10m-commit-pipeline.md) · [分钟数据](docs/planning/2026-12-17-xmysql-10m-commit-pipeline.csv)

### 单连接 JDBC 测试

下表为 2026-12-09 的单连接基准数据。

| 场景 | 数据量 | 耗时 | 吞吐 |
| --- | ---: | ---: | ---: |
| 预处理 `INSERT`（每批 100） | 1,000 行 | 15.1–20.0 s | ~50–66 行/s |
| 全表 `SELECT` | 5,000 行 | 43 ms | ~11.6 万行/s |
| 带 `WHERE` 的 `SELECT`（扫描） | 10,000 行 | 179 ms | ~5.6 万行/s |
| 按主键 `UPDATE`（每批 100） | 1,000 行 | 40.4 s | ~25 行/s |
| `DELETE` | 1,000 行 | 1.86 s | ~540 行/s |

测试于 2026-12-09：Windows 11 客户端 + WSL2 Ubuntu 服务端，Intel Core i5-13500H，JDK 17 + MySQL Connector/J，单连接，本地虚拟网络，默认 `jdbc_local.ini`（`flush_log_at_trx_commit=1`）。每个场景只跑一次，作为量级参考，不是与 MySQL 的横评。

在该基准版本中，每次分配自增主键都会重写并刷盘 `_xmysql_auto_increment.json`，每条语句也会同步刷 redo 日志。写入延迟主要来自这两项持久化开销。

### 架构层面的性能特征

- **连接与协议**：每个连接独立会话，协议层做批量读写；预处理语句复用执行计划与服务端游标状态，避免重复解析。
- **执行**：Volcano 模型执行器，算子按批次拉取；哈希连接与哈希聚合在中小规模数据集上有专门基准覆盖。
- **存储**：Buffer Pool 采用 LRU 淘汰；B+Tree 索引支持范围查询；页面在内存中以统一页结构管理，减少序列化开销。
- **事务与持久化**：MVCC 读取不加锁；redo 日志按 `flush_log_at_trx_commit` 控制刷盘；崩溃恢复基于 redo/undo 重放。
- **热点更新**在 512 并发下仍出现锁等待超时。上图展示了每分钟的热点更新 P99 延迟。

### 复现方式

```bash
# Go 微基准（哈希连接、聚合、并发插入、范围查询、MVCC、DML 编解码）
go test ./server/innodb/engine ./server/innodb/manager -run '^$' \
  -bench '^(Benchmark(HashJoin_.*|HashAgg_.*|ConcurrentInsert|RangeQuery|MVCC_.*)|BenchmarkTableScanOperator|BenchmarkStorageIntegratedDMLExecutor_.*)$' \
  -benchmem

# 端到端 JDBC 性能用例（需要服务端运行在 3309）
cd jdbc_client
mvn test -Dtest=PerformanceTest
```

## 快速开始

### 环境要求

- Go 1.24 或更高版本
- Git
- 可选：JDBC 测试需要 Java 17+ 与 Maven

### 构建

```bash
go build -o xmysql-server .
```

仓库还提供 [`build.sh`](build.sh) / [`build.bat`](build.bat)，会把服务端和 CLI 客户端构建到 `dist/` 并复制默认配置。

### 运行

`conf/jdbc_local.ini` 是本地开发配置，绑定 `127.0.0.1:3309`，数据与日志写在当前工作区内：

```bash
go run . -configPath=conf/jdbc_local.ini
```

启动前请确认配置中的路径，尤其是在不同操作系统上运行时。服务在前台运行，`Ctrl+C` 停止。

### 连接

用任意 MySQL 兼容客户端连接 `127.0.0.1:3309`，账号需存在于本地数据目录：

```bash
mysql -h 127.0.0.1 -P 3309 -u root
```

JDBC 连接串示例：

```text
jdbc:mysql://127.0.0.1:3309/<database>?useSSL=false&serverTimezone=UTC
```

### 增删改查示例

```sql
CREATE DATABASE IF NOT EXISTS demo;
USE demo;
CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(64), v INT);

INSERT INTO t (name, v) VALUES ('alpha', 1), ('beta', 2);
SELECT * FROM t WHERE v >= 1 ORDER BY id;
UPDATE t SET v = v + 10 WHERE name = 'alpha';
DELETE FROM t WHERE name = 'beta';
```

### 测试

```bash
# Go 包（CI 排除 cmd/ 与 client/）
go test ./...

# JDBC 兼容性套件，需服务端运行在 3309
cd jdbc_client
mvn test -Pjdbc-connectivity
```

服务不可用或未启用口令校验时，部分连接测试会被跳过；判断结果时请看 Surefire 报告中的执行数与跳过数。完整说明见 [JDBC 测试指南](jdbc_client/TEST_README.md)。

## 架构

一次请求经过以下层次：

```text
MySQL 客户端
    │  MySQL 网络协议
    ▼
server/net ──────────► server/session ──► server/dispatcher
    │                                          │
    │                              SQL 解析 / 计划 / 执行
    ▼                                          ▼
server/protocol                         server/innodb/engine
                                               │
                                     存储 · 事务 · 恢复
                                               ▼
                                    server/innodb/storage
```

| 包 | 职责 |
| --- | --- |
| [`server/net`](server/net) | 连接处理与 MySQL 网络协议 |
| [`server/protocol`](server/protocol) | 数据包编解码与协议原语 |
| [`server/session`](server/session) | 会话状态、变量与事务上下文 |
| [`server/dispatcher`](server/dispatcher) | 语句分发与执行入口 |
| [`server/innodb/sqlparser`](server/innodb/sqlparser) | SQL 词法、语法分析与 AST |
| [`server/innodb/plan`](server/innodb/plan) | 查询计划 |
| [`server/innodb/engine`](server/innodb/engine) | 执行引擎与语句处理器 |
| [`server/innodb/storage`](server/innodb/storage) | 页面、Buffer Pool、B+Tree、记录、表空间 |
| [`server/replication`](server/replication) | 逻辑复制 |
| [`server/backup`](server/backup) | 备份与恢复工具 |
| [`server/observability`](server/observability) | 指标、日志与兼容性观测 |

更详细的架构说明见[文档中心](docs/README.md)与[架构图索引](docs/architecture-diagrams/README.md)。

## 项目结构

```text
.
├── main.go              # 服务端入口
├── conf/                # 示例配置（my.ini、jdbc_local.ini 等）
├── server/              # 数据库服务、引擎与存储
├── client/              # 独立的 Go CLI 客户端（独立模块）
├── jdbc_client/         # Maven JDBC 兼容性测试
├── cmd/                 # 演示与运维工具
├── docs/                # 文档中心
├── scripts/             # 辅助脚本
└── build.sh / build.bat # 跨平台构建到 dist/
```

## 文档

从[文档中心](docs/README.md)开始，它是仓库唯一的导航入口。

| 主题 | 入口 |
| --- | --- |
| 能力优先级与路线图 | [能力优先级索引](docs/planning/CAPABILITY_PRIORITY_INDEX_20260715.md) |
| MySQL 兼容性剩余边界 | [剩余边界记录](docs/planning/COMPATIBILITY_REMAINING_BOUNDARIES_20260928.md) |
| MySQL 8.4 兼容矩阵 | [兼容性矩阵](docs/compatibility/mysql84_compatibility_matrix.md) |
| 命令支持基线 | [命令支持](docs/compatibility/mysql84_command_support.md) |
| 架构与内核 | [架构说明](docs/architecture/architecture_responsibility_separation.md) |
| 编码与评审 | [编码规范](docs/CODING_STANDARDS.md) · [评审清单](docs/CODE_REVIEW_CHECKLIST.md) |

历史计划和报告可能描述的是早期代码或测试结果。使用其中的结论前，请核对当前源码与可访问的测试证据。

## 项目状态

- **阶段**：实验性，pre-1.0；首个 tag 为 `v0.1.0`。
- **兼容性**：核心 CRUD、预处理语句、事务与常用 DDL 已在聚焦路径跑通；不宣称完整 MySQL 8.4 兼容。
- **已知缺口**：见[剩余兼容能力边界](docs/planning/COMPATIBILITY_REMAINING_BOUNDARIES_20260928.md)。

## 参与贡献

欢迎提交 issue 和代码贡献。提交 PR 前请：

1. 较大的改动先开 issue，明确范围与预期行为。
2. 保持改动聚焦；行为变更要带测试。
3. 运行相关 Go 测试；行为或支持范围变化时同步更新文档。
4. 在 PR 中列出执行过的命令及结果。

请遵循[编码规范](docs/CODING_STANDARDS.md)和[代码评审清单](docs/CODE_REVIEW_CHECKLIST.md)。

## 许可证

本项目采用 [Apache License 2.0](LICENSE) 发布。
