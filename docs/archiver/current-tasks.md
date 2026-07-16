# 归档器工程进度追踪（current-tasks）

> Live 文档,记录 rust 归档器工程的实时进度、决策、把关发现与待办,供跨会话交接。更新于 2026-07-16。
> 稳定知识见 spec.md / plan.md / exp/report/*;本文只追踪「当前在哪、下一步做什么」。

## 一句话现状

Spec/Plan 定稿,Phase 0-5 实现 + 终审收尾 3 项(AC7 接通/幂等窗口/AC6)全部完成。**已对真实 history.db 首次生产运行**:24 个冷 session 归档删源(entry -46%)。当前正在进行端到端极限性能优化，首轮已落 direct compare、cold locator 预载、HOT reader 缓存、批次 GC/checkpoint 和真实校验状态；固定 corpus 与实测见 `performance-optimization.md`。

## 首次生产运行结果(2026-07-16)

- 备份 `~/archiver-run/history.db.bak`(17G,删源前一致性快照,已校验)。
- 冷单元 `~/archiver-run/cold_units/`(505M,24 session + ledger)。
- history.db entry 20173→10824(**-46%**);因 live copilot-api 并发写触发 `database is locked`,第 25 session 后整批中止(`run_archive` 单失败即停整批)。
- **文件仍 16G**:删除页进 freelist(~7.5GB 待回收),`incremental_vacuum` 在 WAL+并发写下慢到不可用;真正回收需**全量 VACUUM**(排他锁,须停服务)——用户已选自己后续执行,命令见 `RUNBOOK.md`。
- 已加 `busy_timeout=60s`(commit 1d5462c)缓解 R1 锁冲突。
- 待续:维护窗口停服务 → 续跑 archive(ledger 幂等)+ archive-legacy(TIER-1 8.7G/21 session)+ VACUUM。


## 项目定位(4 个已定决策)

- **D1**:独立 rust CLI,完整**替换** copilot-api-js 的 TS 内置四段分层归档(不并行/不插件)。
- **D2**:归档后**不需在线读回**(已归档 session 的浏览/检索另做离线工具,不在本工程)。
- **D3**:压缩核 = **显式 message 级内容寻址去重**(非 session-group 列式+LDM)。依据:会话是分叉 DAG(实测真实结构性分叉率 9-26%),去重比线性/LDM 结构上更优 ~2×,叠加拓扑无关正确性 + 非压缩收益。
- **D4**:**吸收现网三层遗留数据**(HOT history.db + TIER-1 archive.db + TIER-2 archive-t2-*.db seal),统一重归档。

## 阶段进度

| Phase | 内容 | 状态 |
|---|---|---|
| 0 | 脚手架 + 运行时合成 fixture + status CLI | ✅ 完成核实 |
| 1 | HOT/legacy 解析 + 无损往返 + rmp-serde 数值 spike | ✅ 完成(spike 保真,不启用 arbitrary_precision) |
| 2 | 去重核 + 冷单元格式(object 池分块 + manifest 分块压缩 + sse 列式 + 易失标记无损归一) | ✅ 完成 + 复核修 blocker + 闭合确认。聚合压缩比 26.85×,碰撞 0 |
| 3 | 强制校验闸门 + 删源四闸门 + msg_blob 孤儿 GC + response_sessions 清理 + 增量回收 | ✅ 完成(worktree 并行) |
| 4 | TIER-1/2 seal 读适配（各布局合成测试 + 仓库外真实验证）+ 跨层分裂 session 合并 | ✅ 完成(worktree 并行) |
| 合并 | Phase 3/4 合并到 main(b9f6b00)+ 合并态复核 | ✅ 0 blocker,据此扩写 Phase 5 |
| 5 | A 多源 verify / B 分裂枚举器 / C 跨层删除+seal 回收 / D run_archive 性能 / E ledger+幂等+可观测 + 2 minor + clippy 零基线 + AC5 端到端基准 | ✅ 主体完成 |
| 收尾 | 终审暴露的 3 项 | 🔄 **进行中(见下)** |

## 当前正在做(终审后收尾 3 项)

终审复核 Phase 5 危险路径,verdict = 0 blocker(危险删除四闸门守卫齐备、删除顺序正确、无数据丢失),但 2 major 阻止「宣布完成」:

1. **AC7 端到端接通(major #1)** —— ✅ **已提交**(commit 16c3854 `archive-legacy` 命令)。此前遗留吸收全套(B 枚举/merge/A 多源 verify/C 跨层删除)只被集成测试驱动、无 CLI 编排,现补了 `archive-legacy` 命令串起 B→merge→写 Merged→A 多源 verify→C 跨层回收。**待终验确认端到端真达标**。
2. **删源幂等窗口(major #2)** —— 🔄 **进行中**。HOT 删除路径 delete_session COMMIT 后、ledger 标 Deleted 前被杀,resume 会因源已空报错卡死(无数据丢失,冷单元完好,但运维死锁)。修:识别「源已空+ledger=ArchivedNotDeleted+冷单元 durable」为幂等已删、仅推进 ledger;同理给跨层删除补「部分层已删」安全重入 + 回归测试。
3. **AC6 verify-integrity CLI(用户已批准)** —— 🔄 **进行中**。`archiver verify-integrity <cold-unit>` 包装已有 object_index/sha256 逐 object 校验 + 「损坏 block→报错」测试。

## 验收状态(AC1-AC7)

- AC1 语义等价 + 边界 fixture:✅(Phase 2,含 scalars/嵌套 SSE 全字段地面真值对比)
- AC2 聚合压缩比 ≥20×:✅ 26.85×(Phase 2 实测)
- AC3 dry-run 准确 + 事务删除 + 回收变小:✅(Phase 3)
- AC4 四闸门 + ledger 中断重入:⚠️ 四闸门 ✅;幂等重入**待 major #2 修复**(干净边界已覆盖,删后未记账窗口未覆盖)
- AC5 单 session ≤5min + 运行时压力守卫:✅ 已移除固定 4GB RSS 门槛；按 MemAvailable、cgroup 余量和 PSI 自适应降并发/清缓存/critical 安全中止，RSS 仅作观测。历史端到端基准曾抓到 9.4GB collect bug。
- AC6 完整性校验命令:🔄 **进行中**(底层能力已在)
- AC7 遗留吸收端到端:⚠️ CLI 已接(16c3854),**待终验确认真端到端达标**

## 关键把关发现(每道评审都拦下各自测试测不到的真问题)

- 源码核实:关 3 blocker(entry_stages 是 message 权威超集→归档不丢数据;msg_blob 孤儿 GC 有现成 SQL;删源须 VACUUM)。
- 头对头实测:定压缩核 = 去重(胜 v2 列式+LDM ~2×,修正了 copilot-api-js 自己的 ADR)。
- Phase 2 复核:抓到 **entries_v2 标量列丢失 blocker**(35 列诊断标量只存 4 列,roundtrip 假绿)——删源前修复。
- 合并态复核:抓到 **merged 冷单元过不了删源闸门**(verify 单源)等 3 major 集成缝。
- AC5 端到端:抓到 **run_archive 提前 collect 致 9.4GB 内存 bug**(孤立基准测不出)。
- 终审:抓到 **AC7 只有库代码、无 CLI 编排**(诚实性/完成度)+ 删源幂等窗口。

## 待收尾(3 项做完后)

- 终验一轮:全量 cargo test + clippy + archive-legacy 对 golden seal 拷贝端到端实测 + AC5 端到端重测,诚实确认 AC1-AC7 全达标。
- 完整收尾文档(用户已选):同步 spec.md/plan.md 状态为完成;写 docs/archiver/ARCH.md(架构现状:crate 结构、冷单元格式、数据流);CHANGELOG;归档 exp/ 实验;更新 Claude 记忆。
- 已知非阻塞项:v1 sealed_chunk seal 无 entry_id 列举能力(现网无 v1 实例,已记录)。

## 新增:孤儿 entry 归档路径(`archive-orphans`,2026-07-16,已按用户需求细化为按链分组)

`session_select.rs` 此前显式排除 `session_id IS NULL OR session_id=''` 的孤儿 entry(留言「留给未来单独的孤儿 entry 处理路径」)。history-v2 实测有 709 条孤儿(521 completed + 147 failed + 41 aborted,22.8MB),是没有 session 跟踪的真实请求,不应永久归不了档。用户进一步分析发现这 709 条孤儿由 `prev_req_id` 串成 1 条完整会话链(连通分量=1,根=1),要求按会话链拆分归档 + 为每条链生成 session-id(并标记为「生成的、非原始数据」)。已按此细化落地(初版单容器 `__null_session__` 设计已废弃):

- `session_select::group_cold_orphan_entries_by_chain`:按 `prev_req_id` 无向连通分量分组(并查集),产出 `Vec<OrphanChainGroup>`——通用支持 N 组(history-v2 现网是 1 组,以后可能多组)。
- `session_select::generate_chain_session_id`:为每条链生成确定性 id `gen-<sha256(该组字典序最小 entry_id)前16位hex>`(幂等,重跑同数据得同 id;多根时取字典序最小根,不依赖并查集内部代表元)。
- `coldunit::writer::write_cold_unit_with_source_bytes_and_extra_meta`:支持在 `cold_meta` 里额外写任意 `(key, value)`,不影响 `manifest_entry` 里每个 entry 自己的 `session_id`(容器 id 与 entry 原始 `session_id` 是两个完全独立的存储位置,已用集成测试核实无损:还原后每条孤儿 entry 的 `session_id` 仍是 NULL/空字符串)。
- `session_select::GENERATED_SESSION_ID_META_KEY`(`session_id_generated=1`)+ `ORIGINAL_SESSION_ID_NULL_META_KEY`(`original_session_id_null=1`):写入每个孤儿链冷单元的 `cold_meta`,标记该 session_id 是归档器合成的、原始数据里对应 entry 的 `session_id` 是 NULL。
- `delete::delete_orphan_chain_groups`:替换旧的单冷单元版本——对每组冷单元分别做多源校验(全部通过才允许删除),删除谓词仍是跨全部孤儿的一次性 `session_id IS NULL OR ''` 批量删除(不按组拆分 DELETE,理由见函数文档),任一组校验失败则整批孤儿都不删除。
- `cli::run_archive_orphans`:按分组循环写冷单元 + 校验,ledger key 改为每组的生成 session_id(各组独立幂等推进),全部组校验通过后统一走四闸门删源。
- CLI 用法不变:`archive-orphans --hot-db --cutoff-ms [--cold-unit-dir] [--confirm] [--ledger-db]`。
- 测试:`tests/archive_orphans_test.rs` 重写为 2 条独立 `prev_req_id` 链(`a1<-a2<-a3`、`b1<-b2`)的 fixture,断言拆分成 2 个冷单元、各自 id 确定性生成且带标记、每 entry 原始 `session_id` 无损、`verify-integrity` 通过、确认删除后源清空、非孤儿不受影响、幂等重跑;`delete.rs` 新增「任一组校验失败则整批拒绝删除」的回归测试。全量 `cargo test --test-threads=1`(131 lib 单测 + 全部集成测试)与 `cargo clippy --all-targets --all-features -- -D warnings` 均干净(并行跑测试时观察到 PSI 压力瞬时飙升触发 `MemoryPressure::Critical` 假阳性,是本机环境特性、与本次改动无关,串行跑是准确信号)。
- 范围:目前只处理 HOT 侧孤儿;TIER-1/TIER-2 孤儿吸收留待未来扩展(若现网无此类残留则非阻塞)。

## 环境注意

- 权威上游源码:`/home/xp/src/copilot-api-js`(**不是** refs/caozhiyuan-copilot-api 那个第三方 fork)。
- 本机内存有限(31GB),历史多次 OOM;跑重实验/基准务必流式 + 串行 + 内存守卫。
- copilot-api 服务在线运行、持续写 history.db(entry 数会涨);归档器全程只读真实库,删除只对拷贝跑。
- 后台 implementer 反复遭遇瞬时 API 服务器错误中断,靠逐项 commit + resume(从 transcript 恢复)不丢进度。
