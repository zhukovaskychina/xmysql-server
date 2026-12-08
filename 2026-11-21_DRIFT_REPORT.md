# xmysql-server 文档审阅报告（2026-11-21）

审阅结论：需要调整。主要问题是当前状态口径冲突、验证证据不可追溯、示例与源码迁移不同步，以及历史执行日志混入当前计划。

审阅基线：HEAD `1f8d784` 加当前工作区内容。工作区原有 10 个已跟踪文件存在修改，本次未修改这些文件。

范围：对 214 份 Markdown（95,131 行）做文件、篇幅及链接扫描；重点审阅 README、文档导航、能力优先级、兼容边界、快速参考、安全说明、JDBC 配置与发布入口，并抽查对应源码。未对全部历史设计逐行做实现验收，也未校验外部网站及图片中的架构细节。

验证边界：当前 PowerShell 无法找到 `go`，`go build ./...` 因命令不存在退出，未进入编译。没有安装依赖、启动数据库、运行 JDBC、执行发布门禁或修改既有文档。以下“高/中”是文档调整优先级，不代表发现了同等级的运行时缺陷。

## docs/README.md

- **高；高置信度：权威入口之间存在状态冲突。** 第 33–35 行将 P2/P4 描述为 `partial`；但其明确列为权威来源的 `planning/COMPATIBILITY_REMAINING_BOUNDARIES_20260928.md` 第 18、27–34 行写的是 24 项 implemented、P2 已实现、P4 官方 fixture 矩阵通过。读者无法用两个权威文件得到唯一结论。
- 调整：先核实对应测试范围和证据，再维护一份带版本、环境、日期与残余边界的当前能力表；导航页只引用该表。不要只按文档日期选一个状态，也不要在缺少报告时直接将任何一方升级为已完成。

## docs/planning/CAPABILITY_PRIORITY_INDEX_20260715.md

- **高；高置信度：优先级名称混用了能力开发和发布准入两套含义。** 第 68–74 行把 live metrics、crash drill、rollback 与 owner approval 归为 P1 release gates；`P0_CAPABILITY_BACKLOG_20260715.md` 第 39–41 行仍保留 P0-OBS/REL/GOV，Scope 又称 P0 全部是生产阻塞项。P1 backlog 第 5 行则称 P1 在 P0 关闭且限制已记录时不应阻塞首个生产路径。
- 调整：每项分别记录“开发优先级”和“是否阻塞发布”；明确“聚焦 P0 能力关闭”与“生产准入通过”的关系，避免把必须执行的发布验收当作可后置功能。

## docs/planning/COMPATIBILITY_REMAINING_BOUNDARIES_20260928.md

- **高；高置信度：同一文件同时保留不同阶段的当前结论。** 开头第 27–34 行称 P2/P3/P4 当前矩阵通过，第 39 行以及第 2373–2375 行又保留这些聚合项为 partial 的表述。后者可作为历史记录，但没有明确的历史区边界和被取代说明，容易被当成当前待办。
- **高；高置信度：最新证据在当前检出中不可复核。** 第 5–11 行列出的矩阵和运行报告均位于 `reports/compatibility/`；当前工作区没有 `reports/`，Git 跟踪文件中也没有该目录。这只证明当前检出缺证据，不证明历史测试没有执行。
- 调整：开头保留一页当前边界；将 Continuation 记录放入标注日期的历史日志。通过结论应链接可访问的 CI artifact、发布归档，或写明缺失状态及精确复跑命令。

## docs/planning/P1_CAPABILITY_BACKLOG_20260715.md

- **中；高置信度：当前 backlog 被大量执行日志淹没。** 文件达 3,228 行，能力表中的部分单元格同时包含实现路径、测试结果和多轮边界变更；同一主题反复追加。
- **高；高置信度：157 处相对链接在当前检出没有目标。** 例如第 186 行的 cluster/release-candidate JSON 链接。缺少这些报告后，无法从文档判断结论针对哪个实际代码与运行环境。
- 调整：当前表只保留状态、剩余验收条件、责任人和最新可访问证据。具体切片放到运行日志或变更记录；将“已有测试实现”“历史通过”“当前验证通过”分开标注。

## docs/QUICK_REFERENCE.md

- **高；高置信度：入门代码已不匹配当前包和类型。** 第 8–26 行使用 `net.NewMySQLProtocolEncoder()` 与 `net.ResultSetData`；当前 ResultSet 编码器是 `server/protocol/resultset_encoder.go:20` 的 `protocol.NewMySQLResultSetEncoder()`，`ResultSetData` 也在该包。`protocol.NewMySQLProtocolEncoder()` 是消息编码器，不能仅替换 import 就修好示例。
- **中；高置信度：专项测试命令指向错误包。** 第 200 行在 `./server/net` 运行 `TestSendResultSetPackets_TxReadOnly`，该测试实际位于 `server/protocol/resultset_encoder_test.go:259`。没有匹配用例的 `-run` 命令可能产生退出成功却未执行目标测试的结果。
- **中；高置信度：第 314 行“生产就绪”缺少限定。** 若仅指历史编码器专项，应明确组件、版本、日期和验证范围，避免与主 README 的项目尚未生产批准混淆。
- 调整：按现有 `MySQLResultSetEncoder` 重写完整可编译示例，测试命令改到实际包，并注明消息编码器与结果集编码器的职责。

## docs/planning/GAP_06_SECURITY_DEFAULT_POSTURE.md

- **高；高置信度：声明的启动行为与代码相反。** 第 16、33 行写非本地监听开启免密会“启动直接退出”；`server/conf/config.go:274–277` 实际记录警告并将 `DevBypassPasswordAuth` 置 false，没有在这条分支退出。
- 调整：文档应准确描述“关闭免密并继续加载配置”，或另立需求讨论是否改变代码策略；本次不能把文档描述当作当前 fail-fast 保证。验收步骤也要核查最后生效的配置与认证行为。

## docs/bugfix/TEMPORARY_PASSWORD_BYPASS.md

- **中；高置信度：历史安全说明仍以当前生效状态呈现。** 第 5、11、64–68 行称所有认证和权限检查均被绕过，并提供按旧行号取消注释的恢复步骤。当前 `server/conf/config.go:148` 默认关闭免密；`server/net/decoupled_handler.go:2065` 根据配置进入免密分支；`server/dispatcher/enhanced_message_handler.go:467–475` 实际执行权限检查。
- 调整：保留为标注“历史、已被当前配置机制替代”的缺陷记录，并链接现行安全配置；移除面向当前版本的旧代码恢复指引。这不构成对当前认证系统全部安全属性的验收。

## jdbc_client/TEST_README.md

- **中；高置信度：连接配置修改方法过时。** 第 36–44 行仍要求编辑 `BaseIntegrationTest.java` 的连接常量。该类现在委托 `JdbcTestConfig`，后者支持 Java system property、环境变量和默认值三层配置。
- 调整：说明 `xmysql.jdbc.url/user/password` 与 `XMYSQL_JDBC_URL/USER/PASSWORD`，注明 property 优先于环境变量，再回退默认值；分别给出本地 3309 与隔离门禁默认 3311 的运行示例。
- **中；高置信度：推荐门禁需要明确跳过语义。** 第 111 行已提示服务未运行时连接用例跳过；源码 `JdbcConnectionTest.java:79` 还会在服务接受错误密码时跳过负向认证用例。应明确“构建成功”不等于认证验收通过，并要求查验执行数和 skipped 数。

## README.md

- **中；高置信度：新手入口缺少完整可复制的启动闭环。** 第 212–214 行只要求参考配置和脚本；虽有 JDBC 专项启动命令，却没有统一说明初次初始化、数据/redo/undo 目录、默认账户、端口和成功检查。仓库配置中同时存在 3309、33090 等端口，不能默认混用。
- 调整：提供一个指定配置的最小开发流程，依次写清构建、路径与初始化行为、启动、客户端登录和一次建表读写验证；明确操作系统与 shell，增加 PowerShell 示例。
- **中；高置信度：JDBC 的当前说明仍链接旧失败基线。** 第 209 行把 `JDBC_INTEGRATION_TEST_FIX_PLAN.md` 标为“全量当前缺口”；后者以 102 测试、1 失败、79 错误为基线，其他权威文档又记录 77 项聚焦结果和后续 139 项门禁。不同矩阵本可共存，但须标明日期、套件、环境与是否已被后续结果取代。
- 调整：将历史故障计划从当前操作路径移出；使用统一测试矩阵表解释各套件的差别，当前结果必须绑定代码版本和运行证据。

## docs/未实现功能梳理.md

- **中；高置信度：历史估算不适合作为当前缺口入口。** 文件开头已说明历史快照，但第 38、55–56 行仍以“未实现”列出 long data、窗口函数和 CTE。当前 `mysql84_command_support.md:14`、P* backlog 及源码中的 long-data handler、CTE/window compatibility 实现与测试均表明这些至少存在实现路径，不能继续按完全未实现排期。这里只是静态核实，未断言这些功能全部兼容或测试今天通过。
- 调整：将整份清单归档为明确日期的历史材料，从当前能力导航中移除；如果继续保留当前缺口表，应逐项迁移到能力矩阵，仅记录实际剩余边界，避免沿用原人天估算。

## docs/operations/mysql84-release-gate.md

- **高；高置信度：技术门禁 GO 与最终发布批准需要明确映射。** 第 21 行把该 JSON GO 作为本轮可发布核心能力的判定；但 `scripts/compatibility/release_candidate_gate.ps1` 第 307 行的 GO 基于技术 checks，不接收 owner sign-off。另一条 P0 交付链还存在风险登记、签署和 READY/NOT_READY 状态。
- 调整：说明两套门禁各自的责任与执行顺序，使用“技术候选通过”描述 GO，最终生产批准单独给出责任人、风险处理和证据条件。不要让读者仅凭技术脚本 GO 推断治理批准完成。

## 全仓链接与文档组织

- **中；高置信度：相对路径目标缺失。** 以 Markdown inline link/image 的非远程、非锚点路径为扫描对象，共扫描 1,348 处，426 处目标不存在，分布在 8 个文件。未校验 reference-style links、标题锚点或外部 URL。
- 缺失分布：P1 backlog 157；`docs/superpowers/plans/2026-08-22-mysql-compatibility-development-plan.md` 259；`docs/ENCODER_OPTIMIZATION.md` 2；`server/innodb/storage/store/mvcc/README_TESTS.md` 1；`server/innodb/storage/format/mvcc/README.md` 2；`docs/btree/BTREE_DOCUMENTATION_INDEX.md` 1；`docs/btree-reports/BTREE_FIXES_VERIFICATION_REPORT.md` 2；`docs/volcano/VOLCANO_MODEL_IMPLEMENTATION.md` 2。
- **中；高置信度：34 处 `file:///` 出现在 3 个文件中。** 例如 `docs/planning/P0_PRODUCTION_CHECKLIST.md:17–18` 链接旧作者机器的 `/Users/zhukovasky/...`。应改为仓库相对链接或可访问的归档地址；这 34 处未计入上述相对链接缺失数。
- **中；高置信度：当前信息量与历史日志没有清晰分层。** 全局计划两份分别长 8,043 和 7,849 行，范围说明 5,281 行，剩余边界 2,375 行。建议按“开发使用指南 / 当前能力与验收 / 架构参考 / 历史计划和执行日志”分层，导航页只收当前入口，并为保留的历史文件写明日期、状态及替代入口。
- 建议实施顺序：先统一权威状态及门禁含义；再修正 API、安全与 JDBC 操作说明；随后修复证据归档和链接；最后压缩当前计划、归档历史记录。新增检查应优先做链接与示例有效性检查，避免为每份历史快照再生成一份重复摘要。
