# Rust archiver 性能优化记录

- 状态：首轮实现完成，继续优化中
- 日期：2026-07-16
- 目标：端到端最快，同时保持无损、删除前强校验、本机持久化、幂等恢复，并依据主机/cgroup 实时内存压力自适应，而不是固定 RSS 上限。

## 固定基准语料

实时 `history.db` 会持续写入且 session 会被归档删除，不能作为可重复基准。新增 `archiver/scripts/prepare_benchmark_corpus.py`，从生产前一致性备份以 SQLite `mode=ro` 打开源库，抽取固定 top-3 session 到仓库外 corpus，并生成包含 SHA-256、schema、行数和压缩源字节的 JSON manifest。

当前权威 corpus 位于 `~/archiver-bench/top3-corpus-v3.db`。它保留源表主键、外键结构和显式索引，避免早期 CTAS 语料因丢失 `entries_v2.id` 主键而把逐 entry 点查询退化为全表扫描。当前 corpus：2810 entry、11240 stage、726066 `req_msg`，大小 3,106,320,384 bytes，SHA-256 为 `51907205ec06aca00f6ebdd909e232149f3566eea239e7c295fff026b2812bf2`。

基准测试可通过 `ARCHIVER_BENCHMARK_DB` 显式选择 corpus，不再依赖在线库路径。

## 首轮实现

1. 强校验直接逐字段比较源 `Entry` 与冷重建 `AssembledEntry`，正常成功路径不再把两侧大型 payload 深克隆成新的 canonical JSON 树；只有失败诊断才构造截断值。
2. 冷单元 reader 打开时一次预载 entry、object、manifest、SSE locator 和 SSE type dictionary，消除百万级 ref 重建中的逐引用 SQLite 点查询；block 内容仍使用有界缓存，不把逻辑 session 全量物化。
3. HOT 读取新增连接级 `HotEntryReader`，每个连接只探测一次 `entries_v2` 列集合，并通过 `prepare_cached` 复用固定查询；未知列仍完整进入 `Entry.scalars`。
4. HOT 写入直接从源库统计压缩 blob 物理字节，用作磁盘压缩比口径，跳过仅为观测而再次 canonicalize 整个逻辑 session 的 pass。通用 `write_cold_unit()` 仍保留原有逻辑字节统计语义，避免破坏其它调用方。
5. `archive --confirm` 保留每 session 独立四闸门和删除事务，但把全表 `msg_blob` 孤儿 GC 与 `wal_checkpoint(TRUNCATE)` 移到批次末统一执行；中断只会暂留可幂等回收的孤儿和 WAL。
6. prepare-only 与 confirm 路径均恰好执行一次强校验：prepare-only 在写后校验，confirm 在删除紧前校验。ledger 只在校验真正通过后写 `verify_passed=true`。
7. `archive-legacy --confirm` 删除了同一实现连续校验两次的浪费，仍保留删除紧前强校验和部分层重入语义。
8. `SessionObservability` 分离写入耗时和删除校验耗时，批次报告单独记录 GC/checkpoint 耗时，修正文档此前把 delete 前计时误称为端到端耗时的问题。
9. 强校验使用容量为 1 的有界生产者线程流水线：冷单元重建与源 entry 读取/比较并行，最多额外保留一个完整 entry，继续满足内存上限。
10. 修正 `ac5_e2e_benchmark` 的临时数据库构造：复制源表 DDL 和显式索引，禁止 CTAS 丢失主键后把逐 entry 查询放大为全表扫描。
11. 冷 reader 增加 64MB canonical 原始字节预算的 decoded-object cache。高重复 ref 不再反复 MsgPack decode 同一个 object；cache 只缓存预算内对象，block cache 和当前 entry 仍保持有界。

## 实测

在 16 vCPU AMD EPYC 7763、31GiB RAM 环境上，使用带完整索引的固定 top-3 corpus，decoded-object cache 加入后，完整 `select → write → verify → delete → ledger → batch GC/checkpoint` 批次耗时为 189.33 秒，含 23.82 秒安全抽取的测试进程总耗时为 214.01 秒。`VmHWM` 观测增量约 448.11MB，`/usr/bin/time` 最大 RSS 为 482,712KB。三个 session 的写入阶段分别为 35.45 秒、38.36 秒、39.58 秒；删除紧前强校验加删除事务分别为 22.22 秒、26.18 秒、27.27 秒；批次 GC/checkpoint 仅 108ms。磁盘口径压缩比分别为 17.93×、30.61×、39.26×。

decoded-object cache 之前、但其余首轮优化已完成时，同一可信 harness 的完整批次为 341.78 秒，证明反复解码同一 object 是强校验的主导热点。cache 使完整批次再下降 44.6%，代价是最大 RSS 从 382,652KB 增至 482,712KB；该数字保留为观测，不再与固定 4GB 阈值比较。

早期对照使用缺失主键/索引的 CTAS corpus，完整批次为 503.43 秒；后续在保留索引的 corpus 上、但仍使用 CTAS 构造临时测试库时为 462.27 秒。这些数据只证明 corpus 与 harness schema 会显著影响测量，不能作为代码前后收益结论。

可信优化前基线使用提交 `21fc35a` 的独立 worktree，只把同一个“复制原始 DDL 和显式索引”的测试 harness 修正应用到测试文件，不修改生产源码；同一 v3 corpus 的完整批次为 526.73 秒，含 25.72 秒安全抽取的测试进程总耗时为 553.35 秒，最大 RSS 为 376,280KB。与最终首轮结果相比，完整批次从 526.73 秒降至 189.33 秒，下降 64.1%；含抽取的进程总耗时从 553.35 秒降至 214.01 秒，下降 61.3%。最大 RSS 从 376,280KB 增至 482,712KB，增加 28.3%。两边冷单元内容算法未变；压缩比显示口径从旧逻辑字节改为真实压缩源物理字节，所以不能直接用显示值比较产物体积，实际 cold unit bytes 由固定 corpus 回归门另行核对。

## 运行时内存压力策略

固定 4GB RSS 验收已被替换。归档器现在每 250ms 最多采样一次主机 `MemAvailable/MemTotal`、当前 cgroup v2 的 `memory.current` 与有限 `memory.max`/`memory.high`、以及 cgroup 或系统 memory PSI。有效可用比例取主机与 cgroup 两者较低值。默认 available ratio ≤20% 或 PSI elevated 进入 elevated，跨 session 新并发减半并清空可重建 reader/writer cache；available ratio ≤10%、PSI critical、或 cgroup `max/oom` 事件增长进入 critical，停止新派发，writer/reader/merge/seal 在流式边界显式返回错误。ledger 和四闸门保证此时源数据不删除，可稍后 `resume`。

## 仍未达到极致的部分

- 写入仍是单核串行，`extract_units → strip_volatile → canonical_msgpack → hash` 存在多趟树遍历和中间分配。
- reader 仍按固定 8 block FIFO 缓存，尚未用 hit/miss 和解压字节计数驱动字节预算或 LRU 决策。
- legacy merge 仍先物化完整 `Vec<Entry>`，大型跨层 session 有内存回归风险。
- 多轮 median/P95/MAD 基准和 1/2/4/8 worker 有界并行 PoC 尚未完成。
- 普通 `archive` 的批次 checkpoint 已优化，legacy 多层删除仍各层自行 checkpoint，后续需要在不破坏分层重入的前提下统一维护。

## 验证

- 完整 release test suite 通过。
- `cargo clippy --all-targets -- -D warnings` 通过。
- 独立 reviewer 首轮发现 SSE type dictionary 缺失错误被弱化，已恢复为 `ReadError::MissingSseType` 并加回归测试。
- 独立 verifier 要求 prepare-only ledger 必须有真实校验证据，现已加 integration assertions；批次 GC 二次执行返回 0，证明幂等收敛。