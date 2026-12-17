# 表空间恢复、事务范围锁、Undo 回收与 Buffer Pool

## 数据目录升级

物理备份、恢复、移动和还原必须包含 .ibd.epoch、.ibd.freehint、xb_doublewrite、mtr.wal、Undo 文件和 XA 清单。先停服并完整备份。旧程序无法识别新版日志和双写槽，回退时恢复升级前的整套备份。不要混用不同时间点的单文件副本。

新建表空间使用 16 字节的 .ibd.epoch 文件。文件由 XID1、非零 64 位随机代号和 CRC32 组成。代号跟随物理文件重命名。已有无代号的表空间继续走旧格式。SQL TRUNCATE 在原表空间分配新根页，行级校验同时使用根页号。创建新物理文件时重新生成代号。

| 位置 | 恢复规则 |
| --- | --- |
| Doublewrite | 保留 32 槽环形文件。在路径长度高位标识新格式，路径区末尾存 8 字节代号。新路径最多 248 字节。跳过已经替换的表空间，校验错误会阻止恢复 |
| 页级 Redo | 表名后加零分隔符和代号，纳入组校验。相同名称与空间号指向新代时跳过旧镜像 |
| 聚簇 Undo | 表名长度高位标识扩展头，追加 8 字节代号。版本目录按表、空间、根页、代号和完整主键区分记录。恢复时拒绝错误目标，快照和 Purge 忽略旧代记录 |

物理文件与代号的多文件重命名没有跨文件原子性保证。进程在重命名中途退出时需核对文件集合。旧文件没有身份记录，外部手工替换表空间时不能保留原代号。

## 锁和快照

显式事务内，单表 SELECT FOR UPDATE 使用排他锁，LOCK IN SHARE MODE 和 SERIALIZABLE 普通读使用共享锁。锁定读在等待后读当前行，普通快照读沿原版本链读取。INSERT 对目标键申请排他锁，UPDATE 和 DELETE 先保护扫描范围，再对实际写键加锁。锁在提交或完整回滚时释放。

### 索引范围和记录锁

- 单列整数主键、整数联合主键和二级索引的前导整数列支持等值、不等式、BETWEEN 和 AND 交集。联合键按最左等值前缀和紧随其后的范围列构造边界。整数使用 64 位带符号数翻转符号位后按大端字节比较，避免把 10 排到 2 前面。索引名和表名一起标识锁资源。
- 当查询条件为 tenant = 7 AND score >= 10 AND score < 20，索引为 (tenant, score) 时，租户 7 的 10 到 19 被保护，租户 8 或分数 20 不在范围内。写入路径在修改聚簇树之前检查主键和二级键。UPDATE 同时检查修改前后的键，避免记录从区间外移入或从区间内移出。非唯一索引上相同键值的写入意向可以共存。
- 锁定读在执行聚簇扫描或二级索引回表时保留实际存储键，用 WHERE 表达式过滤再获取记录锁。二级索引中的单列主键可能带有长度前缀，锁定读和聚簇查找统一用 primaryKeyLookupValue 解码，避免将整数键误当成任意字节串而扩大冲突范围。即使结果没有投影主键，经不同索引访问同一行仍会发生锁冲突。获取锁时不持有 B+Tree 页锁。
- REPEATABLE READ 与 SERIALIZABLE 的扫描范围随事务保留，空区间也受保护。READ COMMITTED 和 READ UNCOMMITTED 的锁定扫描用语句级范围保护查找过程，语句结束后只保留已获取的记录锁及写入意向。临时范围拥有独立编号，释放时不会移除先前相同端点的事务锁。

默认范围由 SQL 谓词导出。字符串排序规则、超出有符号 64 位的整数、空值、复杂表达式等可能扩大锁范围。未单独处理 JOIN、自动提交下的锁定读和 LIMIT 提前终止。READ COMMITTED 的范围在语句执行期间仍可能短暂阻塞插入。

### 冲突排队与死锁检测

同一事务管理器按表和索引维护等待队列。新的读请求需要等待前面范围重叠的写请求，互不冲突的范围仍可并行。若持锁事务已经阻塞了排在前面的请求，它可以继续申请完成本次写入所需的锁。已持有的锁可以重入。每个事务同时最多有一个等待请求，等待期间不能提交。

等待图同时记录持锁者和前方不兼容的请求。新请求闭合等待环时，管理器沿闭环路径选择撤销成本最低的事务。普通客户端会话沿现有 SQL 回滚路径撤销被选中的事务。会话超时、取消、回滚和停机清理等待请求。释放锁后仅重新检查相关队列，一轮内可放行多个兼容读者。XA 恢复在发布任何锁之前检查整组锁，遇到冲突立即返回错误。

```sql
SELECT name, count FROM information_schema.innodb_metrics
WHERE name LIKE 'xmysql_range_lock_%';
SELECT * FROM information_schema.innodb_lock_waits;
```

`pending` 按当前等待事务计数，一个事务可能有多个阻塞方。`waits`、`deadlocks`、`timeouts` 和 `canceled` 分别累计实际入队、检测到死锁、排队后超时以及其他取消次数，随事务管理器重启清零。同一条 SQL 可能多次入队。
#### 锁表分片与区间查找

事务管理器按小写表名散列到 32 个分片。同一表的各个索引在同一分片内各自维护队列和区间树。无冲突申请先拿事务管理器读锁，再拿单个分片互斥锁。不同分片可以同时授权。同表和散列到同一分片的表仍会串行检查。遇到冲突时释放这两把锁，获取事务管理器写锁后重新确认事务状态和阻塞者，只有仍需等待的请求才入队。

跨表死锁检测使用统一等待图。提交、回滚、释放语句锁、队列调度以及 XA 清单快照和恢复仍需事务管理器写锁。在线索引发布检查目标表所在分片的索引集合，避免逐条检查所有事务持有的锁。

每个索引用 AVL 树按左端点和授权序号排序，节点缓存子树最大的右端点。查询可以跳过最大右端点小于查询下界的整棵子树。左右端点均包含在范围内。命中候选仍按记录、间隙、插入意向和 Next-Key 的兼容规则判断，同一事务最多产生一条阻塞边。整数及编码元组按范围检索，字符串和含文本列的复合主键按聚簇键字节区间单独检索。遇到整数和不透明主键混用时，对另一类键保守地全量检查。大范围重叠和混合等待队列仍可能需要线性扫描。

`TestRangeQueueIndexMatchesScan` 用固定种子生成 3,000 步申请、升级和释放，逐步与全量扫描的阻塞事务集合比较。`TestRangeQueueIndexOrderedDeletes` 检查有序插入后的树高以及逆序删除时的区间边界。`TestRangeQueueShardIsolationAndCycle` 覆盖分片隔离和跨表等待环。

下面的微基准分别测量固定锁集合中查询未占用区间的时间，以及空表上单个锁的授权与释放。其耗时不含 SQL、磁盘 I/O 和等待调度。

```sh
go test ./server/innodb/manager -run '^$' -bench '^BenchmarkRange(Lookup|GrantRelease)$' -benchmem -benchtime=250ms -count=3
```

引入位图之前，在 WSL Ubuntu、Go 1.26.8、i5-13500H 环境下，三轮单次操作耗时的中位数如下。基线为引入区间树和分片前的同一等待队列实现。

| 内存操作 | 优化前 | 优化后 |
| --- | ---: | ---: |
| 4,096 把锁归一个事务，查找未占用区间 | 62,000 ns | 64.91 ns |
| 4,096 个事务各持一把锁，查找未占用区间 | 335,754 ns | 67.47 ns |
| 空表上授权再释放一把锁 | 561.5 ns | 607.7 ns |

两组查找都没有额外堆分配。单锁授权和释放的分配次数从 5 次降到 4 次，分配字节数均为 1,424，耗时增加约 8%。事务结束时仍需检查各分片。区间树需要为每把锁保留节点，以上数据不能用于推算大事务的总内存或 SQL 吞吐量。

用两个会话复现热点主键竞争时，可同时对同一条记录执行 `UPDATE counter SET n=n+1 WHERE id=1`。以下测试用 8 个会话各执行 10 次独立事务，在默认设置和启用邻键保护时都校验最终值为 80，并覆盖等待期间删除记录、锁升级死锁、取消和 XA 恢复。

```sh
go test -race ./server/innodb/manager ./server/innodb/engine -run '^Test(RangeQueue|SQLRangeQueue|UndoRange|SQLUndoLockNext)' -count=5
```

#### 记录锁位图与热点队列

每个事务按表、锁模式和写入意向分组。持久到事务结束的整数主键等值锁，每 64 个相邻键共用一个 AVL 节点。两个 64 位掩码分别记录已占用位置和排他位置，先筛查区间再检查对应位。空洞仍可被其他事务写入，共享锁升级只改变指定位置。字符串、序列化复合主键和 PRIMARY 整数元组的点锁，按完整前缀与末字节的高两位分组。语句级租约、普通范围和二级索引元组保留原表示。XA 按单键导出位图，恢复时重建。字节区间使用清单的 Opaque 和 End 字段，旧版本可能无法加载新的区间。详见[锁管理器与数据库并发压测](2026-12-17-xmysql-lock-concurrency.md)。

位图按逻辑键定位。一个物理页可能有多个位图，一个位图也可能覆盖多个物理页。页分裂、合并、根收缩和记录槽重排时锁身份不变。物理页号和槽号不参与锁冲突检查。

同一整数、字符串或复合主键已有一个排他持锁者，且后续请求均为同一个排他记录锁时，第一个等待者指向持锁者，其他等待者各自指向前驱。释放时只复核队首。64 个连续等待者的依赖边从 127 条减到 64 条。取消、中途加入共享读者或其他混合请求时重新计算队列。没有已授予锁的新事务无法成为阻塞者，入队时跳过环检测。

死锁检测只比较闭环上的事务，读取未撤销的 Undo 条目长度，页外数据取槽长度，每条另计一个成本单位。与事务显式记录的 UndoLogSize 取较大值，成本相同时保留申请方为受害者。受害者只能回滚，不能提交，锁一直保留到回滚完成。排队中的受害者由其原会话接收死锁错误。受协调器保护的 XA 分支不参与普通锁申请和受害者选择。

以下微基准在同一 WSL 环境运行三轮，比较引入位图前后单个事务授权并释放整数主键锁的中位耗时和累计分配字节数，不包含 SQL 执行及磁盘写入。

| 锁数量 | 原耗时 | 位图耗时 | 原分配 | 位图分配 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 579.9 ns | 622.5 ns | 1,424 B | 1,440 B |
| 4,096 个连续键 | 2.513 ms | 0.400 ms | 2,896,158 B | 47,737 B |

密集键分配量减少约 98.4%，单键耗时增加约 7.3%。离散键可能无法复用同一位图。分配量不代表常驻内存或数据库吞吐量。

```sh
go test ./server/innodb/manager -run '^$' -bench '^BenchmarkRangePolicyDense$' -benchmem -benchtime=200ms -count=3
```

### 按相邻记录扩大间隙保护

`xmysql_next_key_locking` 是 XMySQL 的会话选项，默认 0，保留基于谓词的范围锁。启用后，在 REPEATABLE READ 和 SERIALIZABLE 下，前述锁定读、UPDATE 和 DELETE 使用相邻记录确定插入保护范围。写入方无须开启选项。下面的示例假定表中只有主键 2 和 30 两行。

```sql
-- 会话 A
SET SESSION xmysql_next_key_locking = 1;
BEGIN;
SELECT id FROM t WHERE id = 10 FOR UPDATE;

-- 会话 B 插入 29 会等待，插入 31 可执行
INSERT INTO t(id) VALUES (29);

-- 会话 A
COMMIT;
```

1. 主键等值探测命中时直接排记录锁，拿到锁后复查。若等待期间记录被删除，则保护新形成的间隙。首次探测未命中时，在临时谓词锁下复查，避免将 UPDATE 删除旧键、重插新键之间的短暂缺失当作空隙。其他扫描先保护 SQL 条件。完整唯一键命中时跳过邻键扫描。
2. 其余查找从 B+Tree 叶子取出严格小于下界和严格大于上界的最近有效键。两个边界本身不属于间隙，索引两端延伸到有符号整数域的边界。复合键按列比较。已有记录通过聚簇键加锁，间隙锁之间兼容。
3. INSERT 和移动到新键的 UPDATE 会申请插入意向。不同记录可以共享同一空隙中的插入意向。相同主键仍然互斥。等待在释放树锁后进行。通过 `information_schema.innodb_locks` 的 LOCK_INDEX 和 LOCK_MODE 可识别等待中的索引、插入意向及阻塞方的间隙锁。
4. XA 清单持久化记录、间隙、插入意向及扫描模式。逐分支校验全部锁和已恢复分支的冲突，再在同一个事务管理器临界区发布事务和锁。无效模式或冲突会终止该分支恢复，不遗留部分锁。

此选项支持非分区表的有符号整数主键、联合主键和二级索引。分区表、非完整整数索引等沿用原谓词策略。READ COMMITTED 和 READ UNCOMMITTED 仍只在扫描期间持有临时范围。现有索引中的文本数值没有按数值排序，未命中或范围查找需要遍历相关索引叶子，耗时随索引条目数线性增长。边界按查询时有效键计算，非唯一键尚未按主键后缀细分间隙。

#### 删除边界后的间隙继承

Purge 在树拓扑锁内确认删除标记和原事务号，按锁定扫描的数值顺序查找仍存活的严格前驱和后继。删除主键 10 后，若相邻记录为 2 和 30，持有 (2,10) 或 (10,30) 的事务继承 (2,30)，边界本身仍允许访问。主键已经复用、删除标记不匹配或二级索引仍有相同键值时不会扩展。合并后保留原有保护，并重新检查有关的插入等待。

旧快照仍可见的版本继续由 MVCC 保留。已准备的 XA 分支、冲突的在途插入、正在等待的间隙持锁者，或树锁内无法立即取得事务管理器锁时，保留 Undo 代并安排后续重试，避免在树锁内等待事务。重试可能延后同一轮中的其他回收。普通 RR 事务会固定旧快照，因此集成测试另外使用不固定快照的事务直接持有间隙锁，再走 SQL 删除、真实 Purge 和 SQL 插入路径。

等待使用会话 innodb_lock_wait_timeout 和上下文取消。等待图中出现环时，普通客户端事务沿现有回滚路径撤销选中的受害者，唤醒其他事务。可查询 information_schema.innodb_lock_waits。检测范围限于本事务管理器中的键区间等待，不包含与元数据锁交叉形成的环。

带存储事务号的 XA PREPARE 和 SUSPEND 在清单中保存锁范围。恢复时先恢复所有权和锁，再对外服务。清单使用二进制边界记录索引名、键范围和写入意向。没有写行但仍持有事务锁的分支显式记录 lock_only。恢复时只有具备该标记和有效锁范围的分支可以没有行 Undo，写事务缺失 Undo 仍会报错。旧清单只能从 Undo 推导已写入的聚簇键，升级前应先结束未决 XA 分支。

## 在线创建二级索引

非分区表上单独添加普通或唯一 B+Tree 二级索引时，指定 `LOCK=NONE` 会进入在线构建路径。可以省略算法或指定 `ALGORITHM=INPLACE` 和 `ALGORITHM=DEFAULT`。显式指定 COPY 或 INSTANT 会返回错误。

```sql
ALTER TABLE orders ADD INDEX ix_tenant_created (tenant_id, created_at),
  ALGORITHM=INPLACE, LOCK=NONE;
ALTER TABLE orders ADD UNIQUE INDEX ux_ref (external_ref), LOCK=NONE;
```

| 阶段 | 读写和恢复行为 |
| --- | --- |
| 预备 | 检查权限、列和索引名。每棵表树只允许一个在线构建。持有共享元数据租约，允许查询和 DML |
| 回填 | 在表的 B+Tree 中使用新索引的 XSI1 前缀写入影子条目，暂不登记到索引管理器和 .frm。复用原有物理页和 Redo 路径 |
| 捕获变更 | 写入和删除成功后记录实际存储键。更新主键会涉及新旧两个键。Undo 补偿也经过该路径。同一键在一批中只记录一次 |
| 追赶 | 普通索引在允许并发写入时先追赶一轮。按存储键批量去掉旧索引项，再从聚簇树读取最终值。唯一索引等到切换时回放，避免交换两个键值时发生临时重复 |
| 切换 | 尝试取得读写两道独占屏障，检查是否仍有未释放的事务范围锁，重读表定义以保留自增等更新。回放最后一批，原子替换 .frm，发布内存索引。未通过检查时返回错误，清理未发布的条目 |
| 重试 | 存在旧快照或未决 XA 分支等情况时可能返回 metadata busy。旧事务结束后重试。唯一键冲突应先修复数据。进程在发布前中断可能留下不可见条目，下次用相同定义重建时清理该前缀 |

增量日志按存储键长度加每项 32 字节估算，每批预算 64 MiB。超限会中止 DDL，保留独立的业务写入。日志只保存在内存中，崩溃后需要重新发起未完成的 ALTER。回填使用当前全表扫描接口，并在构建期间保存主键到索引键的映射，整体内存开销仍随表规模增长。切换时间受最后一批变更量和元数据刷盘耗时影响。

这个路径不涵盖分区表、全文、空间、向量索引、组合 ALTER 和独立 CREATE INDEX。其他 ALTER 的 LOCK=NONE 仍按原元数据锁策略执行。未验证进程强杀或整机掉电场景。

### 复测在线建索引

```sh
go test -race ./server/innodb/engine ./server/innodb/manager -run '^TestOnlineIndex' -count=3
```

| 测试 | 验证内容 |
| --- | --- |
| TestOnlineIndexConcurrentDML | 构建期间插入、重复更新、删除、主键迁移、回滚、切换后继续写入及重启查询 |
| TestOnlineIndexAbortAndRetry | 变更引入唯一键冲突、旧读事务占用、清理后重试 |
| TestOnlineIndexPublicationFailure | 注入字典写失败，检查物理清理，模拟发布前遗留条目 |
| TestOnlineIndexEmptyAndConcurrentBuilders | 空表、错误列名、冲突算法和同表并发构建 |
| TestOnlineIndexDeltaBudget、TestOnlineIndexCancellation | 变更去重、预算溢出、取消构建 |
| TestOnlineIndexParallelLeafChanges | 回填期间并行修改叶子，发布后校验每个索引条目 |

Windows 服务端构建和专项测试通过。Linux 的 manager 包全量通过，engine 包仍有 42 个失败，失败测试名与上一轮一致。Linux 在开启竞态检测时，在线索引、事务锁及 XA 专项通过三轮。随后补充的并发叶子修改用例与其他 manager 在线索引用例一同通过五轮竞态检测。

## 自适应 Purge 和空间归还

每轮先按提交时间和读视图筛选事务。默认保留期仍为 5 分钟。活跃事务、未结束的 XA 分支和快照仍需要的版本不参加回收。积压只统计已到期且不再被读视图保护的 Undo 记录。相同逻辑表按 Undo LSN 顺序处理，不同表可并行。并发数还要受实际表数和 `SetPurgeWorkers` 上限约束，默认上限为 4，可设置 1 至 16。

### 调度和节流

在每次前台 Undo 组提交成功后，记录从页文件同步开始至控制日志写入并同步完成的耗时。使用权重为 1/8 的指数移动平均，积累 3 个样本后生效，15 秒没有样本则失效。另一个信号是采样时排队等待组提交的请求数。二者反映本实例的写入压力，不能代表整个磁盘的利用率。

| 条件，按顺序匹配 | 目标协程数 | 每批记录数 | 每批请求暂停 |
| --- | ---: | ---: | ---: |
| 平均耗时至少 20 ms 或等待至少 32 个请求 | 1 | 32 | 4 ms |
| 平均耗时至少 5 ms 或等待至少 8 个请求 | 2 | 64 | 2 ms |
| 其余情况下可回收记录至少 256 条 | 4 起，每满 1024 条再增加 4，最多 16 | 512 | 0.25 ms |
| 其他情况 | 2 | 128 | 1 ms |

每轮开始时确定策略，批次大小用于决定让出执行时间的频率，不限制一轮可以完成的事务数。复制保留版本时按数据长度向上折算页数节流。BLOB 回收仍串行确认，每批最多 128 项。主动暂停期间不持有 Undo 目录、B+Tree 或 WAL 锁。停止服务时跳过剩余的主动延迟，等待正在进行的回收安全结束。

后台保留每分钟一次的兜底扫描。短保留期到期、缩短保留期、相关快照释放和空间需要再次整理时，允许提前唤醒。请求按最早截止时间合并，最小合并窗口为 50 ms。显式 `Purge()` 不等待后台定时器。回收失败会记录错误并安排重试。

### 快照和文件切换

只有各组成功后才发布新目录。发布前再次检查快照。如果前台事务在复制期间回滚，已经复制却没有被新目录引用的槽位会触发后续整理，避免无引用页一直占用磁盘。收缩仍需复制保留的版本，新旧文件会短暂共存。重启时确认日志完整后再截断未发布尾页和删除无引用旧代。页数指标只统计 Undo 页文件。

```sql
SELECT name, count
FROM information_schema.innodb_metrics
WHERE name IN (
    'trx_rseg_history_len', 'purge_snapshot_pinned', 'purge_eligible_records',
    'purge_worker_limit', 'purge_worker_count', 'purge_batch_size',
    'purge_pause_us', 'purge_io_pressure', 'purge_group_queue',
    'purge_sync_latency_us', 'purge_throttle_count', 'trx_undo_pages',
    'purge_undo_pages_released', 'purge_blob_pending', 'purge_blob_completed'
);
```

`purge_snapshot_pinned` 按事务计数，`purge_eligible_records` 按记录计数。压力等级 0、1、2 分别表示正常、繁忙和高压。协程数、压力、批次、暂停时长和等待请求数反映最近一轮选择时的状态。节流次数及归还页数是本次进程启动以来的累计值。

### 自适应回收复测

```sh
go test -race ./server/innodb/manager -run '^TestUndoAdaptive' -count=10
go test -race ./server/innodb/engine -run '^TestSQLUndoAdaptive' -count=3
```

- 8 张表共 256 条历史记录，配置上限 3，实测 3 个工作协程同时进入回收。注入持续 30 ms 的刷盘耗时样本时，计划降到单协程和 32 条一批。
- 双快照逐个释放时仍保护需要的旧版本。SQL 用例在同一行连续更新 4 次后删除，旧事务仍能读到原值，提交后自动回收记录、二级索引和 Undo 页。
- 在文件复制期间回滚，确认后台后续整理会保留另一笔活跃事务的 1 页数据，重启后仍能读取。没有进行生产磁盘限速或吞吐量基准测试。
- Windows 服务端构建和相关专项测试通过。Linux 完整 manager 包通过，engine 包的 42 个失败与前一轮逐项一致。Linux 相关专项竞态测试通过 3 轮，包含新增并发上限与重启检查的 manager 自适应用例另通过 10 轮。

## 范围锁复测

```sh
go test ./server/innodb/manager ./server/innodb/engine -run '^Test(SQLUndoLock|UndoRange)' -count=1
```

| 用例 | 断言 |
| --- | --- |
| TestSQLUndoLockIndex | 联合二级索引隔离租户及区间端点，更新跨越区间时等待 |
| TestSQLUndoLockComposite | 联合主键按整数比较，区间外的插入可并发 |
| TestSQLUndoLockCrossIndex | 通过两个不同二级索引找到同一行时发生冲突 |
| TestSQLUndoLockRC | 已读行仍受保护，扫描结束后间隙可插入，空范围 UPDATE 不保留范围锁 |
| TestSQLUndoLockIsolation | SERIALIZABLE 普通读允许共享空区间但拦截插入，READ UNCOMMITTED 锁定读保留记录锁并允许同值插入 |
| TestSQLUndoLockProjectedResidual | 投影不含主键时，附加条件排除的同值行仍可删除 |
| TestSQLUndoLockXAIndex | 二级索引范围跨重启保留，等待图标出索引名，XA 回滚后继续执行 |
| TestSQLUndoLockReadOnlyXA | 没有写入的 PREPARE 分支可恢复空区间保护，XA 提交后释放 |
| TestSQLUndoLockNextGap | 空隙共享、双重阻塞、等待视图、唯一主键点查 |
| TestSQLUndoLockNextSecondaryXA | XA 恢复后阻止 UPDATE 移入联合二级索引间隙 |
| TestSQLUndoLockNextEnds | 首尾间隙、唯一二级索引命中和未命中、READ COMMITTED |
| TestSQLUndoLockNextComposite | 联合主键、负数、跨租户插入 |
| TestUndoRangeNextCompatibility | 检查锁兼容矩阵及对称性 |
| TestUndoRangeNextNeighborScan | 跨叶页边界查找、主键命中不扫描叶链 |
| TestUndoRangeNextInvalidRecovery | XA 无效模式及多个分支冲突时不发布部分状态 |

## 回归验证

```sh
go test ./server/innodb/manager ./server/innodb/engine ./server/innodb/storage/store/ibd -run 'Test(Doublewrite|PageWAL|SQLUndo|Undo|XA)' -count=1
```

关键场景包括同名表重建后旧槽恢复、地址相同的旧 WAL 和 Undo、跨段目录顺序、未发布尾页、不同表并发回收、锁定空区间、死锁受害方回滚、XA 重启后锁冲突以及旧快照阻止表定义变更。

### 2026-12-16 本地验证结果

Windows 上 go build ./server/... 通过。存储管理、SQL 引擎、表空间、BLOB、IBD 五个包的专项测试通过，Linux 下对应专项竞态检测各通过三轮。Linux 全量测试有 44 个失败，失败名称与 [B+Tree 并发改造基线](2026-12-16-xmysql-btree-concurrency.md) 一致。此后增加了 XA 清单区间锁的持久化，在 Windows 重新构建，并在 Windows 和 Linux 上单独复测 XA、范围锁、表空间代号与 Undo 段尾。Linux 附加测试使用竞态检测连续执行三轮。上述全仓结果早于最终的 XA 和索引范围锁改动。

完成锁定读单次扫描和主键解码修复后，在 Windows 重新执行 go build ./server/... 和范围锁、XA、复制、分区移动、快照及二级索引专项测试，均通过。Linux 下使用 -race 对范围锁、XA 和二级索引专项测试执行三轮，全部通过。单独追加的 TestSQLUndoLockIsolation 在 Windows 执行两轮，在 Linux 使用 -race 执行三轮，全部通过。

主键解码修复后在 Linux 复跑完整 engine 包，仍有 42 项失败。逐项比较测试名，与原基线中的 engine 失败集合一致。另两个基线失败属于 common 和 protocol 包。本轮未再次执行全仓测试。

### 相邻键与 XA 恢复复测

加入相邻记录间隙保护后，Linux 完整 manager 包通过，完整 engine 包的 42 个失败名称与已有基线一致。随后调整了 XA 分支的整组恢复。最终代码通过 Windows 的服务端构建及锁、XA、复制、分区、快照、持久树专项测试。Linux 重点复测锁、XA、间隙边界、恢复失败和锁等待视图，以下竞态测试通过三轮。最后一次 XA 调整后未再复跑完整 engine 包。

```sh
go test -race ./server/innodb/manager ./server/innodb/engine -count=3 -run '^Test(SQLUndoLock|UndoRange|XA|SQLUndoXA|SQLUndoInterruptedXA|InformationSchemaInnoDBLock)' -timeout=5m
```

## 分片 Buffer Pool 与后台刷盘

### 页的归属与淘汰

生产 B+Tree 使用的 `OptimizedBufferPoolManager` 按表空间和页号定位 LRU 实例。每个实例有独立的锁、页目录和 Young、Old 队列。默认实例数为页数整除 256 后限制在 1 到 8 之间。构造时可以通过 `BufferPoolConfig.Instances` 指定 1 到 64 个实例，最多与缓存页数相同。总容量按商和余数分配，实例之间暂时不能借用空闲页。每个实例在自己的锁内记录命中、未命中和晋升次数，读取统计时逐个汇总。脏页登记表、预读和后台写回线程由各实例共享。

新页进入 Old。首次访问满 `OldBlockTime` 毫秒后再次命中，或含首次加载在内累计访问四次时，页进入 Young。Young 满时把队尾降回 Old。缓存满时优先淘汰 Old 队尾，跳过固定页。实例内全被固定时返回 `ErrAllFramesPinned`，刚申请的物理页会尝试归还。缓存中的 B+Tree 写穿镜像允许跳过此次入池。

前台缺页和预读按地址共用加载锁。预读请求去重，B+Tree 写入已提交页镜像时也使用该锁。显式设置 `SetReadAheadPages(n)` 且 n 大于零后，`EnhancedBTreeAdapter.FullScan` 按叶子链预读下一页，避免把物理相邻页当作同一棵树的叶子。默认关闭该扫描预读，直接调用 `PrefetchPage` 仍可预取指定页。

### 脏页与检查点

- 淘汰时先登记脏页。写盘期间重新访问同一地址会复用登记的页。写盘使用快照，成功后仅在版本一致时清除脏标记。调用方需在修改后调用 `MarkDirty`，并自行同步对原始字节切片的读写。
- 淘汰队列满时唤醒清理线程。通过管理器登记的脏页数达到 `PoolSize + max(MaxQueueSize, 100)` 后，申请新的脏页需先在锁外刷出一页。写失败向调用方返回错误，保留已有脏页。这个阈值约束管理器的脏页登记，不包括直接操作页对象和树上层的解码缓存。
- `ClearCache` 可丢弃未记入物理日志的脏页，调用方应先暂停业务写入。已提交到 WAL 的树页仍由脏页表持有。恢复物理快照前须停服并还原一致的数据与日志。正常关闭使用 `Close` 刷盘。
- 后台线程在低压力下按队列轮转。后台清理和显式批量刷盘共用有界队列及工作协程。关闭时等待后台工作结束。

### 多线程 Page Cleaner 与异步批量 I/O

后台清理、`FlushAllPages` 和 `FlushCheckpointBatch` 共用缓冲池内的 FIFO 队列。一个调度协程按提交顺序处理批次，在批内并发派发独立的写请求。工作协程按需创建并复用。每批开始时读取 `innodb_page_cleaners`，默认 4，范围 1–8。调低时已启动的空闲协程继续待命。未绑定存储管理器的独立缓冲池使用默认并发度。LRU 淘汰和单页显式刷盘仍用独立路径，遵守相同的地址锁和 WAL 检查。

```sql
SET GLOBAL innodb_page_cleaners = 4;
SELECT name, count FROM information_schema.innodb_metrics
WHERE name LIKE 'xmysql_buffer_cleaner_%';
```

- `FlushCheckpointBatchAsync(limit)` 按最早修改 LSN 选择 1–100 页，返回带一个缓冲位的结果通道。队列可容纳 8 批等待任务，满时返回 `ErrCleanerQueueFull`，关闭后返回 `os.ErrClosed`。调用方可以稍后等结果，放弃接收也不会阻塞工作线程。选页和排序发生在提交端，磁盘 I/O 由工作协程执行。
- `FlushBatchResult.Written` 只包含已成功写回的页，跳过的旧镜像不计数。发生错误时保留首个错误，已派发的请求全部结束才交付结果。显式同步接口会等待队列空间和批次结果。关闭时停止新的异步提交，处理已接收的请求，执行最终刷盘并等待工作协程退出。
- 自适应预算在整个缓冲池内共享。并发度增加不会把预算乘以线程数。100 ms 时间片到期后，调度器停止追加请求，允许已开始的请求完成。预算按页扣减，实际写回速率按本批成功页数和耗时估算。后台线程在批次结束后尝试推进检查点。
- 保持既有选页顺序。同一表空间内连续的已记日志树页最多合并 8 页，即 128 KiB。普通 IBD 文件使用一次 `WriteAt`。按固定顺序获取页锁，避免跨锁分片回绕时互相等待。加密、压缩或自定义提供者未声明连续写能力时，保持逐页经过原提供者。普通非树页最多 8 页共用一次 RAW1 组提交，目标页写入仍通过原有存储路径。
- 开启双写时，先给每页分配独立的序列号、校验和与槽位。跨越环形末尾时拆成两段写双写文件，然后统一同步一次。目标文件写入和同步完成后才释放这一组槽位。文件格式和启动恢复逻辑不变。
- 树页写入期间持有 WAL 共享屏障，写入前核对镜像和持久 LSN。失败的连续写保留整段脏页，避免把部分写入误报为完成。并发替换后仅清除身份和版本都匹配的页。批次结果表示写回结果，表空间持久化和 WAL 回收仍以检查点为准。

该实现使用 Go 工作协程和文件定位写入，未接入平台专用的 io_uring 或 IOCP 接口。异步调用示例中的错误需要由上层决定何时重试。

```go
done, err := pool.FlushCheckpointBatchAsync(64)
if err != nil {
    return err
}
// 可以先执行其他独立工作，再取结果。
result := <-done
return result.Err
```

#### 双写开启时的刷盘对比

WSL Ubuntu，Go 1.26.8，i5-13500H。首轮使用默认临时目录 `/tmp`（tmpfs），随后将 `TMPDIR` 指向 ext4 虚拟磁盘并设置 GOMAXPROCS 为 8 复测。每轮先插入 160 行，每行值 5,000 字节，产生 81 个待刷页。暂停周期清理，启用双写。只计异步选页、提交和等待完成的耗时。计时结束后执行检查点、重新加载并检查树。每种模式五轮，表中耗时取中位数。

| 模式 | 数据文件写入次数 | 81 页耗时（tmpfs） | 81 页耗时（ext4） |
| --- | ---: | ---: | ---: |
| 单工作协程，逐页写 | 81 | 2.381 ms | 265.623 ms |
| 单工作协程，连续页合并 | 11 | 2.150 ms | 36.445 ms |
| 4 个工作协程，连续页合并 | 11 | 1.196 ms | 18.964 ms |

数据写入次数按成功页数和合并段数计算，不包含双写文件和 WAL。该负载页号集中，写入次数减少 86.4%。各列只能在本列内比较。两组测试只测刷盘阶段，不能推断随机更新的端到端吞吐。另有阻塞写入时替换叶子页、部分写失败重试、队列满、关停排空、双写回绕修复与重开恢复测试。

```sh
# ext4 复测时按[事务日志基准](2026-12-16-xmysql-mtr-redo-wal.md)设置 TMPDIR。
go test ./server/innodb/manager -run '^TestBufferPoolAsync' -bench '^BenchmarkBufferPoolPageCleaner$' -benchtime=1x -count=5 -cpu=8
go test -race ./server/innodb/manager ./server/innodb/storage/store/ibd -run '^Test(BufferPoolAsync|PageWAL|IBD|Doublewrite)' -count=3
```

### 自适应刷脏

绑定物理 WAL 后，树页通过 [MTR 延迟刷盘](2026-12-16-xmysql-mtr-redo-wal.md)发布，默认开启 Adaptive Flushing。控制器直接使用缓冲池的脏页表和物理日志，不增加写盘线程。未绑定时保留原写穿路径。

| 全局变量 | 默认值 | 范围与含义 |
| --- | ---: | --- |
| `innodb_page_cleaners` | 4 | 1–8，单个缓冲池同时派发的写请求上限，批次之间生效 |
| `innodb_adaptive_flushing` | ON | ON 或 OFF，支持 1 和 0 |
| `innodb_io_capacity` | 200 | 1–1000 页/秒，常规预算，实际取值不超过峰值 |
| `innodb_io_capacity_max` | 1000 | 1–1000 页/秒，峰值预算 |
| `innodb_max_dirty_pages_pct_lwm` | 10 | 0–99，脏页比例低水位，实际值至少比高水位低 1 个百分点 |
| `innodb_max_dirty_pages_pct` | 75 | 1–100，达到该占比时请求峰值预算 |
| `innodb_adaptive_flushing_lwm` | 10 | 0–74，按 64 MiB 物理 WAL 前台阈值计算的低水位百分比 |

使用整数百分比。调整全局变量后，后台线程在下一次采样时读取新值。`SET PERSIST` 同时修改当前值和重启配置，`SET PERSIST_ONLY` 仅修改重启配置。两种方式都会在写入配置文件前验证取值范围，非法值不会覆盖上次保存的配置。以下示例适合在测试库里降低后台预算并观察变化。

```sql
SET GLOBAL innodb_io_capacity = 100;
SET GLOBAL innodb_io_capacity_max = 300;
SET GLOBAL innodb_adaptive_flushing = ON;
SELECT name, count FROM information_schema.innodb_metrics
WHERE name LIKE 'xmysql_buffer_cleaner_%';
```

1. 默认每 100 ms 采样。对新登记的脏页数和实际追加的物理 WAL 字节数做指数平滑，时间常数为 1 秒。同一个脏页替换镜像只增加日志量。事务流也分配 LSN，因此日志压力按未回收帧字节计算。检查点回收不会降低累计追加量。
2. 脏页压力从低水位到高水位线性上升。物理日志达到低水位后，用当前有效字节数加上按当前速率预测的 2 秒新增量估计压力，到 48 MiB 达到峰值。两者取大值 P，限制在 0 到 1 之间。
3. 低压力下按常规周期轮转，默认每秒一页。有压力时，在新脏页速率上加上 `2 × P × 常规预算`，上限为常规预算。P 超过 0.5 后线性追加常规预算和峰值之间的差额。按最早修改 LSN 优先处理树页。每批最多 100 页，定时器和额外唤醒按同一目标速率补充额度。
4. 批次吞吐下降时立即下调 I/O 能力估计，恢复时平滑上调。采到有效写入后，以估计能力的 80% 约束目标，最低保持每秒一页。压力批次耗时超过 100 ms 后停止发起下一次写入，已开始的 I/O 继续完成。预算仅适用于后台清理线程。LRU 淘汰、前台空间压力、显式刷盘、备份和关闭仍有各自的同步要求。
5. 日志达到低水位且至少 4 MiB 时，后台尝试推进[增量检查点](2026-12-16-xmysql-mtr-redo-wal.md#按最早修改-lsn-推进物理检查点)。部分回收至少积累 4 MiB，完整日志可回收时直接重置。屏障繁忙时留待下轮。表空间同步失败后保留日志，即使已无脏页也可重试。保留[差量 Redo](2026-12-16-xmysql-mtr-redo-wal.md#单页差量-redo)依赖的基页和前驱版本。64 MiB 前台保护仍然有效。

关闭自适应或未绑定物理 WAL 时，按下表确定常规预算。关闭自适应且物理 WAL 达到 48 MiB 时，仍按最早修改顺序每轮最多写回 100 页并尝试推进检查点。

| 脏页数占总容量 | 单轮最多写回页数 |
| --- | ---: |
| 低于 25% | 1 |
| 25% 至不足 50% | 8 |
| 50% 至不足 75% | 32 |
| 75% 及以上 | 100 |

### 观测与复测

`information_schema.innodb_metrics` 提供以下指标。速率取整数，预算是本轮计划值。实际完成的写入量可结合 `INNODB_BUFFER_POOL_STATS` 判断。

| 指标 | 含义 |
| --- | --- |
| xmysql_buffer_pool_instances | 活跃 LRU 实例数 |
| xmysql_buffer_cleaner_workers | 配置的清理并发度 |
| xmysql_buffer_cleaner_queued | 等待调度的批次数 |
| xmysql_buffer_cleaner_inflight | 工作协程当前正在处理的写请求数 |
| xmysql_buffer_cleaner_batches | 已处理的批次数，含部分失败的批次 |
| xmysql_buffer_cleaner_runs | 成功合并写入的连续树页段数 |
| xmysql_buffer_cleaner_run_pages | 已合并写入的树页数 |
| xmysql_buffer_cleaner_queue_full | 异步提交因队列满被拒绝的次数 |
| xmysql_buffer_cleaner_adaptive | 上一轮是否启用自适应，1 表示启用 |
| xmysql_buffer_cleaner_age_bytes | 采样时未回收的物理 WAL 帧字节数，排除 16 字节文件头 |
| xmysql_buffer_cleaner_redo_rate | 平滑后的物理日志追加字节数/秒 |
| xmysql_buffer_cleaner_dirty_rate | 平滑后的新增脏页数/秒 |
| xmysql_buffer_cleaner_io_rate | 按本批实际成功写回页数和耗时估算的页数/秒，不包含并发淘汰写入 |
| xmysql_buffer_cleaner_target_rate | 自适应目标页数/秒，关闭时为 0 |
| xmysql_buffer_cleaner_budget | 最近一轮计划写回的页数 |
| xmysql_buffer_cleaner_errors | 后台清理轮次或淘汰写回的失败次数 |
| xmysql_buffer_cleaner_checkpoints | 后台完成的物理日志检查点数 |

```sh
go test -race ./server/innodb/buffer_pool ./server/innodb/manager ./server/innodb/engine -count=3 -run '^Test(BufferPool|OptimizedBuffer|OptimizedLRU|PageWAL|PersistentTree|EnhancedRouting|InformationSchemaInnoDBBuffer|InformationSchemaInnoDBMetrics|SQLUndoAdaptive)' -timeout=6m
go test -c ./server/innodb/buffer_pool -o /tmp/bp-hits.test
for n in 1 8 8 1 1 8 8 1 1 8
do
  /tmp/bp-hits.test -test.run='^$' -test.bench="^BenchmarkOptimizedLRUParallelHits$/^instances=$n$" -test.cpu=8 -test.benchmem -test.benchtime=1s
done
```

### 自适应刷脏对比（引入多线程前）

WSL Ubuntu，Go 1.26.8，i5-13500H，临时目录使用 tmpfs。每轮新建 16 MiB 缓冲池和物理日志，使用默认差量 Redo，按顺序插入 64,000 行，每行值 128 字节。保持真实后台定时器。计时截止于最后一次插入，等正在执行的清理轮次结束后采样。每种模式各三轮，下表按列取中位数。

| 模式 | 插入耗时 | 待刷页 | 有效 WAL | 已写页 | 后台检查点 |
| --- | ---: | ---: | ---: | ---: | ---: |
| OFF | 3.237 s | 673 | 55.86 MiB | 473 | 1 |
| ON | 3.717 s | 34 | 3.833 MiB | 1130 | 7 |

开启后写入期间承担了更多数据页 I/O，待刷页中位数减少约 95%，插入耗时中位数增加约 15%。这里的已写页数不含停机时排空的积压。每轮在计时外关闭并重开 Redo，重新绑定存储管理器、加载树、全扫描核对行数并检查结构，六轮均通过。该结果仅覆盖本机顺序插入，不代表并发吞吐或断电恢复耗时。

```sh
go test ./server/innodb/manager -run '^TestBufferPoolAdaptive' -bench '^BenchmarkBufferPoolAdaptiveFlushing$' -benchtime=1x -count=3 -timeout=8m
```

Windows 的服务端构建和专项测试通过。WSL 下备份、缓冲池、管理器和执行引擎的相关用例通过三轮竞态检测，覆盖慢盘限速、日志压力、检查点失败重试、SQL 热更新和持久化重启。完整回归中，执行引擎的 42 个失败名称与上轮一致。管理器的 `TestUndoPagesGroupRestart` 首次出现 48 次请求分成 48 组，单测连续复跑 50 次及管理器整包复跑均通过。未改动 Undo 组提交逻辑。最后补充的持久化校验单独跑了上述专项测试及管理器整包。

### 2026-12-16 分片验证结果

Windows 上 `go build ./server/...` 与 Buffer Pool、Page WAL、持久树和指标专项测试通过。WSL Ubuntu 的三个包通过三轮专项竞态测试，分片计数测试另跑五轮。完整 `buffer_pool` 和 `manager` 测试通过。`engine` 仍有 42 个失败，逐项对照上轮自适应 Purge 的日志，失败名称无增减。检查点测试降低了触发阈值以验证写入屏障、同步失败和重试，另有[真实 64 MiB 阈值复测](2026-12-16-xmysql-mtr-redo-wal.md#增量检查点复测)，未做持续高负载压测。

在 WSL Ubuntu、Go 1.26.8、i5-13500H 上，使用 8 个并发执行单元，对 4096 页容量中预热的 2048 页做随机查询。整包测试结束后交替运行两种配置，各五次。

| LRU 实例 | 五次结果（ns/op） | 中位数（ns/op） | 每次操作分配 |
| --- | --- | ---: | ---: |
| 1 | 179.2、134.2、160.7、142.2、252.0 | 160.7 | 0 B |
| 8 | 200.5、124.7、95.20、87.07、385.7 | 124.7 | 0 B |

本次 8 实例中位耗时降低约 22.4%，但两组结果有重叠，8 实例的最大值更高。该基准仅测新版 LRU 的内存命中路径，未覆盖解码缓存、SQL 执行、磁盘 I/O 或写入尾延迟。
