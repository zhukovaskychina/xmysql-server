# XMySQL 核心 AI 追平的首轮执行基线

2026 年 11 月 25 日。状态：构建及聚焦检查通过；完整 P0 和核心 GenAI 追平尚未完成。

## 一 环境与隔离

代码为 HEAD `ba418c400a958a763cb47f1ccaab915389c673b9` 加当前已跟踪修改，共 1777 个文件，复制到任务目录的隔离快照。未在用户原工作区运行可能写数据的测试；未修改生产代码。未跟踪的临时文件、既有程序和运行数据库未并入快照。逐文件摘要固定本次读取内容，不能只凭 HEAD 重现当前修改。

使用 Go 1.24.13 windows/amd64 官方便携包，下载 SHA256 为 `40b16bc8f00540a2cb02dff4de72b73e966fdd8d65f95e33d8e4080b48a2459a`，已核对。工具链、模块及构建缓存仅在任务目录，未改全局 PATH。命令使用 `-mod=readonly`，测试使用 `-count=1`，测试 JSON 用来确认实际匹配的用例数量。

## 二 实际结果

| 检查 | 退出码 | 顶层测试通过数 | 历时 秒 |
| --- | --- | --- | --- |
| build | 0 | 构建 | 0.78 |
| protocol_long_data | 0 | 1 | 5.5 |
| replication_vector_bytes | 0 | 3 | 1.91 |
| engine_fulltext | 0 | 2 | 3.89 |
| engine_privileges | 0 | 2 | 3.44 |
| recovery_closure | 0 | 1 | 4.08 |

共 9 个顶层测试通过，子测试不重复计入。构建为独立一次 `go build`，不是测试数。以下为本次确实运行的测试：

- `TestPreparedStatementLongDataAccumulatesAndResets`。
- `TestNativeRowValuesPreserveOpaqueVectorBytes`。
- `TestNativeVectorMetadataCarriesDimensionality`。
- `TestNativeDecoderConsumesVectorAndTypedArrayValues`。
- `TestFullTextCompatibilityPersistsIndexAndFiltersRows`。
- `TestFullTextIndexStateFollowsTransactionCommitAndRollback`。
- `TestAccountColumnGrantsRolesAndPluginAreDurable`。
- `TestInformationSchemaPrivilegeViewsHonorAccountVisibilityAndEffectiveRolePrivileges`。
- `TestCrashRecoveryRedoUndoAndPageChecksumClosure`。

长参数检查只证明现有累积和重置行为，不证明大文件链路内存有界；VECTOR 检查只证明复制编码相关字节和维度，不证明 SQL 向量、嵌入或 ANN。全文与权限检查覆盖给定场景，恢复检查为既有单项用例，均不能推广为完整数据库一致性或生产恢复通过。

## 三 证据与未完成项

- [源码逐文件快照清单](C:/Users/zx187/.codex/visualizations/2026/11/25/01a211b2-8650-79a1-8947-8cdafb814cf9/work/parity_baseline/snapshot_manifest.json)。
- [已核验测试结果与完整命令](C:/Users/zx187/.codex/visualizations/2026/11/25/01a211b2-8650-79a1-8947-8cdafb814cf9/work/parity_baseline/verified_results.json)。
- [构建日志](C:/Users/zx187/.codex/visualizations/2026/11/25/01a211b2-8650-79a1-8947-8cdafb814cf9/work/parity_baseline/logs/build.log)。
- [全文事务日志](C:/Users/zx187/.codex/visualizations/2026/11/25/01a211b2-8650-79a1-8947-8cdafb814cf9/work/parity_baseline/logs/engine_fulltext.log)。
- [权限日志](C:/Users/zx187/.codex/visualizations/2026/11/25/01a211b2-8650-79a1-8947-8cdafb814cf9/work/parity_baseline/logs/engine_privileges.log)。
- [恢复日志](C:/Users/zx187/.codex/visualizations/2026/11/25/01a211b2-8650-79a1-8947-8cdafb814cf9/work/parity_baseline/logs/recovery_closure.log)。

尚未验证：完整 engine 回归、真实服务器启动与 JDBC/Python 端到端、连接事务及大对象长参数的有界内存、并发与故障矩阵、模型实际调用、OCR 与抽取质量、ANN 和 RAG 引用、MySQL AI 对照运行。模型服务、对照产品、样本与硬件条件也需固定，不能以本轮基线代替。

下一依赖顺序为：补齐完整 P0 的协议/运行/事务证据，冻结 CONTENT 物理编码和来源绑定，再完成 CONTENT 原件事务读写的纵向路径。之后按[追平矩阵](2026-11-25-xmysql-mysql-ai-parity-matrix.md)的 E1 到 E4 实现和验收，不以文档或已有函数名宣布追平。
