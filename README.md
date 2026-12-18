<div align="center">
  <img src="xmysql-logo.png" width="300" alt="XMySQL Server logo">

  # XMySQL Server

  **An experimental, single-node relational database written in Go** — MySQL-compatible wire protocol on top of an InnoDB-inspired storage and execution engine.

  [English](README.md) · [简体中文](README.zh-CN.md)

  main [![Go CI (main)](https://github.com/zhukovaskychina/xmysql-server/actions/workflows/go.yml/badge.svg?branch=main)](https://github.com/zhukovaskychina/xmysql-server/actions/workflows/go.yml?query=branch%3Amain)
  dev [![Go CI (dev)](https://github.com/zhukovaskychina/xmysql-server/actions/workflows/go.yml/badge.svg?branch=dev)](https://github.com/zhukovaskychina/xmysql-server/actions/workflows/go.yml?query=branch%3Adev)
  [![Go Version](https://img.shields.io/badge/go-1.24%2B-00ADD8?logo=go)](https://go.dev/dl/)
  [![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
  [![Latest Release](https://img.shields.io/github/v/release/zhukovaskychina/xmysql-server?sort=semver)](https://github.com/zhukovaskychina/xmysql-server/releases)
</div>

> [!WARNING]
> XMySQL Server is under active development and **not production-ready**. Do not use it for production workloads or for data you cannot afford to lose. Compatibility with MySQL and InnoDB is partial and tracked in the [compatibility documents](docs/compatibility/mysql84_compatibility_matrix.md).

## Overview

XMySQL Server is a database systems project: a MySQL-compatible server that speaks the client/server protocol over the wire, backed by a storage engine and execution stack inspired by InnoDB. It is built for research, teaching, and engineering practice — a place to implement and verify ideas about storage layouts, concurrency control, recovery, and query execution in a codebase you can read end to end.

It is **not** a drop-in replacement for MySQL. The supported SQL surface, protocol commands, and known gaps are documented explicitly so that expectations stay honest.

## What works today

These capabilities run on focused paths and are covered by Go or JDBC integration tests:

| Capability | Status | Notes |
| --- | --- | --- |
| **Client connections** | ✅ Works | MySQL handshake; connect with the mysql CLI, a JDBC driver, DataGrip, or any MySQL-compatible client |
| **JDBC** | ✅ Works | Maven suite covering connections, system variables, prepared statements, metadata, DML/DDL, and transactions |
| **CRUD** | ✅ Works | `INSERT` / `SELECT` / `UPDATE` / `DELETE`, including batch inserts and prepared-statement binding |
| **Prepared statements** | ✅ Works | `PREPARE` / `EXECUTE` / `FETCH` / `RESET` / `CLOSE`, server-side cursors, `SEND_LONG_DATA` |
| **Transactions** | ✅ Works | Explicit transactions, commit, rollback, savepoints |
| **Common DDL** | ✅ Works | Databases, tables, indexes, primary/foreign keys, `SHOW` metadata queries |
| **Replication / backup** | 🚧 Partial | Logical replication and backup tooling exist; not yet aligned with every MySQL event/plugin semantic |

Per-command status is tracked in the [MySQL 8.4 command support baseline](docs/compatibility/mysql84_command_support.md).

## Features

| Area | What is implemented |
| --- | --- |
| **Protocol** | MySQL handshake, `COM_QUERY`, `COM_INIT_DB`, `COM_PING`, prepared statements (`PREPARE`/`EXECUTE`/`FETCH`/`RESET`/`CLOSE`), server-side cursors, `COM_RESET_CONNECTION`, partial binlog dump |
| **SQL** | Parser and AST for DDL, DML and administrative statements; Volcano-model execution pipeline; query planning |
| **Storage** | InnoDB-inspired pages, buffer pool with LRU eviction, B+Tree indexes, records and table spaces |
| **Transactions** | Explicit transactions, commit/rollback, savepoints, MVCC visibility and locking |
| **Durability** | Redo/undo logs, crash recovery, doublewrite handling |
| **Operations** | Logical replication, backup tooling, structured logging, metrics and observability hooks |
| **Testing** | Go unit and integration tests plus a Maven-based JDBC compatibility suite |

Exact support status per command is tracked in [MySQL 8.4 command support](docs/compatibility/mysql84_command_support.md).

## Performance

### Single-row contention · 10M rows · 512 clients

The test used a local development build and stopped early after 85 complete minutes. It recorded 599.52 successful operations/s and 3,216 failures. Both curves cover the same first 85 minutes. The full-run P99 and restart checks are unavailable.

![Minute-by-minute hot update P99, errors, throughput and server RSS](docs/planning/2026-12-17-xmysql-10m-commit-pipeline.svg)

[Run report](docs/planning/2026-12-17-xmysql-10m-commit-pipeline.md) · [Minute samples](docs/planning/2026-12-17-xmysql-10m-commit-pipeline.csv)

### Single-connection JDBC measurements

The table shows the single-connection baseline from 2026-12-09.

| Workload | Rows | Time | Throughput |
| --- | ---: | ---: | ---: |
| Prepared `INSERT` (batches of 100) | 1,000 | 15.1–20.0 s | ~50–66 rows/s |
| Full-table `SELECT` | 5,000 | 43 ms | ~116k rows/s |
| `SELECT` with `WHERE` (scan) | 10,000 | 179 ms | ~56k rows/s |
| `UPDATE` by primary key (batches of 100) | 1,000 | 40.4 s | ~25 rows/s |
| `DELETE` | 1,000 | 1.86 s | ~540 rows/s |

Measured on 2026-12-09 with a Windows 11 client and a WSL2 Ubuntu server on an Intel Core i5-13500H, JDK 17 with MySQL Connector/J, one connection over the local virtual network, and the default `jdbc_local.ini` (`flush_log_at_trx_commit=1`). One run per workload: treat these as an order-of-magnitude baseline, not a competitive benchmark.

In the baseline build, every auto-increment allocation rewrote and flushed `_xmysql_auto_increment.json`, and each statement flushed redo synchronously. These durability costs dominated write latency.

### Where the time goes

- **Connections and protocol:** one session per connection with batched packet reads and writes; prepared statements reuse parsed plans and server-side cursor state instead of re-parsing.
- **Execution:** a Volcano-model pipeline with batch-at-a-time operators; hash joins and hash aggregation have dedicated benchmarks on small and medium inputs.
- **Storage:** an LRU buffer pool, B+Tree range scans, and a unified in-memory page layout that avoids extra serialization.
- **Transactions and durability:** MVCC reads do not take locks; redo flushing follows `flush_log_at_trx_commit`; crash recovery replays redo/undo.
- **Hot updates** under 512 concurrent clients still encountered lock wait timeouts. The chart above shows the P99 latency for each minute.

### Reproduce

```bash
# Go microbenchmarks (hash join, aggregation, concurrent insert, range scan, MVCC, DML codec)
go test ./server/innodb/engine ./server/innodb/manager -run '^$' \
  -bench '^(Benchmark(HashJoin_.*|HashAgg_.*|ConcurrentInsert|RangeQuery|MVCC_.*)|BenchmarkTableScanOperator|BenchmarkStorageIntegratedDMLExecutor_.*)$' \
  -benchmem

# End-to-end JDBC performance cases (server must be running on 3309)
cd jdbc_client
mvn test -Dtest=PerformanceTest
```

## Quick start

### Requirements

- Go 1.24 or later
- Git
- Optional: Java 17+ and Maven for the JDBC test suite

### Build

```bash
go build -o xmysql-server .
```

The repository also ships [`build.sh`](build.sh) / [`build.bat`](build.bat), which build the server and the CLI client into `dist/` and copy the default configuration files alongside them.

### Run

The `conf/jdbc_local.ini` profile is intended for local development. It binds the server to `127.0.0.1:3309` and writes data and logs inside the workspace:

```bash
go run . -configPath=conf/jdbc_local.ini
```

Check the paths in the profile before starting, especially on a different operating system. The server stays in the foreground; stop it with `Ctrl+C`.

### Connect

Connect any MySQL-compatible client to `127.0.0.1:3309` using an account that exists in the local data directory:

```bash
mysql -h 127.0.0.1 -P 3309 -u root
```

### Test

```bash
# Go packages (CI excludes cmd/ and client/)
go test ./...

# JDBC compatibility suite, with the server running on port 3309
cd jdbc_client
mvn test -Pjdbc-connectivity
```

Some JDBC connection tests are skipped when the server is unavailable or does not enforce password authentication; check the executed and skipped counts in the Surefire report. See the [JDBC test guide](jdbc_client/TEST_README.md) for full-suite details.

## Architecture

A request travels through the following layers:

```text
MySQL client
    │  MySQL wire protocol
    ▼
server/net ──────────► server/session ──► server/dispatcher
    │                                          │
    │                            SQL parse / plan / execute
    ▼                                          ▼
server/protocol                         server/innodb/engine
                                               │
                                   storage · transactions · recovery
                                               ▼
                                    server/innodb/storage
```

| Package | Responsibility |
| --- | --- |
| [`server/net`](server/net) | Connection handling and MySQL wire protocol |
| [`server/protocol`](server/protocol) | Packet encoding/decoding and protocol primitives |
| [`server/session`](server/session) | Session state, variables, and transaction context |
| [`server/dispatcher`](server/dispatcher) | Statement dispatch and execution entry point |
| [`server/innodb/sqlparser`](server/innodb/sqlparser) | SQL lexer, parser, and AST |
| [`server/innodb/plan`](server/innodb/plan) | Query planning |
| [`server/innodb/engine`](server/innodb/engine) | Execution engine and statement handlers |
| [`server/innodb/storage`](server/innodb/storage) | Pages, buffer pool, B+Tree, records, tablespaces |
| [`server/replication`](server/replication) | Logical replication |
| [`server/backup`](server/backup) | Backup and restore tooling |
| [`server/observability`](server/observability) | Metrics, logging, compatibility instrumentation |

Deeper architecture notes live in the [docs center](docs/README.md) and the [architecture diagram index](docs/architecture-diagrams/README.md).

## Project layout

```text
.
├── main.go              # Server entry point
├── conf/                # Example configurations (my.ini, jdbc_local.ini, ...)
├── server/              # Database server, engine, and storage
├── client/              # Standalone Go CLI client (separate module)
├── jdbc_client/         # Maven JDBC compatibility tests
├── cmd/                 # Demos and operational tools
├── docs/                # Documentation center
├── scripts/             # Helper scripts
└── build.sh / build.bat # Cross-platform build into dist/
```

## Documentation

Start with the [documentation center](docs/README.md), the single navigation entry point for the repository.

| Topic | Entry point |
| --- | --- |
| Capability priorities and roadmap | [Capability priority index](docs/planning/CAPABILITY_PRIORITY_INDEX_20260715.md) |
| MySQL compatibility boundaries | [Remaining boundaries](docs/planning/COMPATIBILITY_REMAINING_BOUNDARIES_20260928.md) |
| MySQL 8.4 compatibility matrix | [Compatibility matrix](docs/compatibility/mysql84_compatibility_matrix.md) |
| Command support baseline | [Command support](docs/compatibility/mysql84_command_support.md) |
| Architecture and internals | [Architecture notes](docs/architecture/architecture_responsibility_separation.md) |
| Coding standards | [Coding standards](docs/CODING_STANDARDS.md) · [Review checklist](docs/CODE_REVIEW_CHECKLIST.md) |

Historical plans and reports may describe earlier code or test results. Verify their conclusions against current source and accessible test artifacts before relying on them.

## Project status

- **Stage:** experimental, pre-1.0. The first tagged release is `v0.1.0`.
- **Compatibility:** core CRUD, prepared statements, transactions, and common DDL run on focused paths; full MySQL 8.4 parity is not claimed.
- **Known gaps:** tracked in [remaining compatibility boundaries](docs/planning/COMPATIBILITY_REMAINING_BOUNDARIES_20260928.md).

## Contributing

Contributions and issue reports are welcome. Before opening a pull request:

1. For larger changes, open an issue first to agree on scope and expected behavior.
2. Keep changes focused, and include tests for behavior changes.
3. Run the relevant Go tests and update documentation when behavior or supported scope changes.
4. List the commands you ran and their results in the pull request.

Please follow the [coding standards](docs/CODING_STANDARDS.md) and the [code review checklist](docs/CODE_REVIEW_CHECKLIST.md).

## License

Released under the [Apache License 2.0](LICENSE).
