# copilot-api History V3 重写交接方案

- 状态：**Proposed**
- 日期：2026-07-16
- 接收方：`copilot-api-js` history/history.archive 维护者
- 目标：立即停止历史库失控增长，并以可渐进迁移、可回滚的方式，从根因上消除当前 history/archive 的写放大、分层分裂、内存风险和运维复杂度。
- 上游权威源码：`/home/xp/src/copilot-api-js/src/lib/history/`
- 实验与实现依据：本仓库 `exp/`、`archiver/`、`docs/archiver/`

> 本文区分两件事：**立即止血**复用已经实现的 Rust archiver；**长期终态**重写为 CAS-native History V3。外部批处理能迅速解决当前磁盘危机，但不应被误当成最佳长期架构。

## 1. 执行摘要

当前 history 实现存在结构性问题，而不是参数调优问题：Claude Code 每轮会重发完整且不断增长的对话，copilot-api 又在同一个 entry 的多个 request leg 中保存近似完整的 message 数组。即使 finalize 阶段把这些 leg 放进一个 `request_group` zstd frame，跨 entry 的 $O(N^2)$ 对话副本仍然存在；后续 HOT→TIER-1→TIER-1 columnar→TIER-2 只是搬运、重排和窗口压缩，没有消除副本的稳定身份。

2026-07-16 05:35 UTC 左右的真实环境快照如下。copilot-api 当时仍在线写入，因此这些是带测量时刻的容量基线，不是静态常量。

| 指标 | 当前值 | 口径 |
|---|---:|---|
| `history.db` | 17,756,463,104 bytes，约 17.76 GB | 当时 `stat` 得到的主文件物理字节，不含 `-wal`/`-shm` |
| `archive.db` | 9,235,099,648 bytes，约 9.24 GB | 当时 `stat` 得到的主文件物理字节，不含 `-wal`/`-shm` |
| HOT entry | 20,128 | `entries_v2` 行数 |
| HOT 有效 session | 46 | 非空 `session_id` 去重数 |
| 无 session 孤儿 entry | 709 | `session_id IS NULL OR session_id=''` |
| 闲置至少 1 小时、HOT-only | 32 session、11,663 entry、约 6.11 GiB | `blob_gz + entry_stages.blob_gz` 压缩源字节 |
| 闲置至少 1 小时、跨层分裂 | 13 session、5,814 entry、约 4.46 GiB | 同上 |
| Rust CAS 冷单元聚合压缩比 | 26.85× | 分母为真实 top-3 最大 session 的 `entries_v2.blob_gz + entry_stages.blob_gz` 长度之和，不含 SQLite overhead；这是保守重型样本，不是全库外推值 |
| Rust 单 session 写入阶段 | 历史 top-3 基准最慢 67.3 秒；冷启首个 session 的 VmHWM 增量约 359 MB | 旧 `SessionObservability.elapsed_ms` 在 delete 前记录，只覆盖源读取、写冷单元和 ledger 的 pre-delete 部分，不能再称为端到端耗时 |
| Rust top-3 完整端到端批次 | 2026-07-16 首轮优化后 189.33 秒；VmHWM 观测增量约 448.11 MB | 固定、保留原始索引的 top-3 corpus；覆盖 select、写、删除前强校验、删除、ledger、批次 GC/checkpoint；相对同 corpus 的 `21fc35a` 基线 526.73 秒下降 64.1% |

PoC 对真实样本的进一步结论：message 出现中约 99.8% 是副本；剥离 `cache_control`/`ephemeral` 漂移后，会话仍有约 9%～26% 的真实结构性分叉，因此会话是 DAG，不是线性 append-only 日志。显式内容寻址去重相对当前 16 MB window 的 TS v2 seal 胜约 2～4×；即使把窗口扩大到 128 MB，CAS 仍胜约 1.67～2.05×，且不会受跨列流、分叉距离和窗口上限影响。

**推荐结论：**

1. 立即禁用 TS 内置四段分层，使用现有 Rust archiver 在维护窗口释放空间。
2. 长期建设 **History V3 CAS-native store**：写入时就把 message/tool/system block 变成稳定对象，把干净有序消息序列变成可共享的 prefix DAG，从根因上消除 payload 和 manifest 的 $O(N^2)$ 写放大。
3. 废除 HOT→TIER-1→TIER-1 compact→TIER-2，改为 session generation 的 **HOT→sealed cold unit 单跳生命周期**。
4. TS/Bun 继续持有在线 API 和短 SQLite 事务；Rust 复用为迁移、seal、verify、repair 引擎。默认不引入在线 IPC daemon，避免 history 子系统故障阻断代理请求。

## 2. 当前实现为何失控

### 2.1 写入模型放大了无状态对话协议

Claude Code 请求天然包含完整 conversation prefix。对一个包含 $N$ 轮、每轮近似追加的会话，逐轮保存完整 messages 会产生近似 $O(N^2)$ 的逻辑存储量。

当前 `src/lib/history/sqlite/serialize.ts` 又把 request 侧数据投影到多个 stage：

- `client_request`
- `effective_source`
- `upstream_request`
- 迁移期遗留的 `inbound_request`、`effective_request`、`outbound_request`

其中 `client_request` 是 leg-independent stage，保持独立存储。`REQUEST_GROUP_STAGES` 在 finalize 时只把其余五种 legacy/new request-side stage 放入同一 zstd frame。这是有效的局部修补，但只能折叠**同一个 entry 内、同一压缩窗口内**的重复，不能给独立 `client_request` 或跨 entry message 提供稳定身份。in-flight 阶段仍逐 stage 持久化，finalize 前的写放大和峰值也没有消失。

### 2.2 现有搜索 CAS 不是权威存储

`msg_blob`/`req_msg` 已经说明项目意识到了 message-level CAS 的价值，但它们是派生搜索索引，不是权威 message source：normalize 会剥离或改写部分内容，无法承担完整诊断还原。当前系统因此同时维护：

- 权威但高度重复的 `entry_stages`。
- 有损且需要单独 GC 的 `msg_blob`/`req_msg`。
- `req_aux` 和多个标量投影。

结果是搜索、权威存储和归档各有一套表示，任何删除路径遗漏 `msg_blob` GC 都会泄漏空间。

### 2.3 四段分层没有稳定数据身份

当前流程包含：

1. HOT `history.db`。
2. TIER-1 `archive.db`。
3. TIER-1 per-session columnar 文件与 `tier1_locator`。
4. TIER-2 seal 文件与 `tier2_manifest`。

它带来以下问题。

- HOT→TIER-1 按 entry 搬运，同一 session 可以同时存在于多层。早期全层统计约 24% session 分裂；2026-07-16 当前“闲置至少 1 小时”队列中则有 13/45，约 29%。两者分母不同，均说明这不是偶发边界情形。
- TIER-1 compact 和 TIER-2 seal 都要重新 assemble 整个 session；大 session 容易被同时物化，历史上已多次出现 OOM。
- v2 columnar 把同一 message 投影到多个独立 zstd 流，跨流重复无法折叠。
- `archive-000N.db` 与 `archive-t2-*.db` 出现了同属 v2 家族但列布局不同的真实子变体，文件名不能可靠代表格式。
- 在线进程同时负责代理、history 写入、reaper、迁移、compact、seal、WAL checkpoint 和 VACUUM，故障域过大。
- archive view 的读取要在主库、`archive.db`、locator 和 seal 文件间分派，长期维护成本持续上升。

### 2.4 Reaper 的安全语义依赖 archive 开关

`src/lib/history/sqlite/reaper.ts` 当前有两种完全不同的行为。

- `historyArchiveEnabled=true` 且 `archive.db` 已 ATTACH：overflow 被迁移到 TIER-1。
- 归档关闭或 ATTACH 失败：overflow 被永久 `DELETE`。

默认 `historySuccessLimit=50`、`historyFailureLimit=200`。如果只把 `history.archive.enabled` 改为 `false` 而不调整 limits，几十个成功请求后就会开始静默删除未归档历史。因此，关闭 TS 分层时必须同时把 count eviction 设为 unlimited，或先重写 reaper 的压力策略。

### 2.5 SQLite 回收与用户目标脱节

DELETE 只产生 freelist，不保证 `history.db` 文件立即变小。当前 Rust archiver 已实现 `incremental_reclaim()` 和带磁盘检查的 full VACUUM，但截至本文核实时，普通 `archive --confirm` 编排没有调用这两个函数；CLI 帮助中的“空间回收”描述与实际编排不一致。生产操作必须把 checkpoint 和回收作为批次后的显式步骤，后续应修正 CLI 接线。

## 3. 设计目标与不变量

History V3 必须同时满足以下要求。

### 3.1 功能不变量

- 保留完整 `HistoryEntry` 外部语义，包括 client/effective/upstream legs、attempt、headers、usage、stop reason、raw response、SSE 事件边界和 keepalive 时序。
- object key 顺序不构成语义，array 顺序构成语义；数值类型和边界值不能被错误折叠。
- 不做 Unicode normalization，不清洗诊断文本。
- `cache_control`、`ephemeral` 等逐轮漂移字段可以从内容 hash 中剥离，但必须存为 overlay 并无损贴回。
- 未知 entry 标量、未知 stage 字段和未来新增字段必须透传，schema 漂移不能静默丢数据。
- hash 相同只是候选相等，最终判等必须比较完整 canonical bytes。

### 3.2 生命周期不变量

- session 是迁移、seal、删除和恢复的逻辑原子，不再按 entry 跨层搬运。
- active 或 pinned session 永远不进入 seal 删除阶段。
- 冷单元完成 fsync、重新打开、语义校验和 catalog commit 之前，不得删除 HOT 权威数据。
- 所有状态转换持久化、单向、幂等；进程可在任意边界崩溃并安全重入。
- 不允许以“磁盘压力”为理由默认静默删除尚未归档的数据。

### 3.3 性能不变量

- 内存随当前 entry、当前 block 和唯一对象元数据增长，不随整个 session 解压逻辑字节线性增长。
- 不允许 flat `entry_ref` 把已消除的 message 副本重新变成百万行 manifest。
- hash、canonicalize 和压缩在 SQLite 写事务之外完成；事务回调保持同步且短小，不能跨 `await`。
- HOT 和 cold 都有明确的物理字节 budget、可观测指标和回收策略。

## 4. 推荐目标架构

### 4.1 组件边界

| 组件 | 职责 | 推荐实现 |
|---|---|---|
| History API facade | 保持现有 routes/store/types contract | TypeScript/Bun |
| In-flight journal | 增量记录请求状态、stream events、crash recovery | `history-v3.db` 中独立表 |
| V3 writer | decomposition、CAS、prefix sequence DAG、短事务提交 | TypeScript/Bun |
| V3 reader | summary 查询、按需重建 `HistoryEntry`、冷热统一读取 | TypeScript/Bun |
| Search projection | 从唯一对象构建 FTS，派生且可重建 | TypeScript/Bun 或后台 worker |
| Catalog/lifecycle | session generation、lease、job ledger、cold unit 索引 | `history-v3.db` |
| Seal/migrate/verify/repair | 流式写冷单元、三层遗留迁移、强校验、故障修复 | Rust，复用现有 archiver |

不推荐把全部在线 history 读写交给 Rust daemon：它确实能复用 Rust CAS 代码，但会引入 IPC protocol、双进程生命周期、健康检查、backpressure 和 daemon 不可用时的降级路径。History 不是代理请求成功的必要条件，不应让 sidecar 故障扩大为在线请求故障。若未来需要跨语言共享 history engine，可以在 V3 稳定后另做 ADR。

### 4.2 物理布局

- `history-v3.db`：HOT catalog、entry scalars、session-scoped CAS、prefix sequence DAG、in-flight journal、统一搜索投影和 lifecycle jobs。
- `cold/<session-id>-g<generation>.db`：不可变 cold unit。
- `history-v3.db` 不 ATTACH cold unit，不依赖跨文件 SQLite 事务；catalog 只记录路径、generation、digest、bytes 和状态。
- Rust migration ledger 与 V3 lifecycle ledger 最终合并为同一状态模型，避免两套权威状态。

## 5. History V3 数据模型

以下为概念 schema。字段可以在 PoC 后细化，但边界和不变量不应改变。

### 5.1 Session 与 generation

#### `history_sessions`

| 字段 | 含义 |
|---|---|
| `session_id` | 逻辑 session 主键 |
| `current_generation` | 当前可写 generation |
| `created_at` / `last_active_at` | 生命周期选择依据 |
| `active_entry_count` | active 保护 |
| `pinned` | 任一 entry pinned 时提升为 session 级保护，或由 policy 明确定义 |
| `logical_bytes` / `physical_bytes` | budget 与观测 |
| `catalog_version` | 乐观并发控制 |

#### `history_session_generations`

| 字段 | 含义 |
|---|---|
| `(session_id, generation)` | 复合主键 |
| `state` | `active`、`cooling`、`sealed-not-reclaimed`、`sealed`、`failed` |
| `lease_owner` / `lease_expires_at` | 单实例 seal lease |
| `entry_count` | 独立校验 |
| `semantic_digest` | generation 内容摘要 |
| `cold_unit_path` / `cold_unit_bytes` | seal 产物 |
| `archived_at` / `reclaimed_at` | 审计 |

### 5.2 Entry 标量

#### `history_entries`

保留当前 summary/filter 所需的显式列：id、session、generation、时间、model、endpoint、transport、status、usage、stop reason、error、preview、process identity、byte metrics、timing、pinned 等。

额外提供 `extra_scalars` msgpack/json envelope，保存当前代码未识别或未来新增的标量。迁移器和 reader 对未知列必须透传，不能只复制白名单后丢弃其它值。

### 5.3 Session-scoped CAS object

#### `history_objects`

| 字段 | 含义 |
|---|---|
| `object_id` | 整数代理键 |
| `session_id` | 去重边界，保证 session 可独立移动 |
| `kind` | message、tool、system-block、skeleton、headers、aux、sse-raw 等 |
| `hash` | domain-separated SHA-256 |
| `encoding` | raw、msgpack、zstd 等 |
| `payload` | canonical bytes 或其压缩值 |
| `raw_length` | 解压守卫与观测 |

推荐 hash 输入为 `format_version || kind || canonical_bytes`。数据库不能只凭 `UNIQUE(hash)` 判断语义相等：命中同一 hash 后必须读取原 bytes 完整比较。SHA-256 相同但 bytes 不同视为 fatal integrity error，本次 entry/finalize/seal 立即失败并保留源数据，不尝试用 `collision_ordinal` 扩展线上读协议。测试必须使用可注入 hasher 强制命中该分支。

不采用跨 session 全局 CAS。跨 session 去重会让一个 session 的复制、删除、备份和完整性依赖全局对象池；这与 session 自包含和故障隔离冲突。跨 session 样板收益可通过可选只读字典取得。

### 5.4 持久化 prefix sequence DAG，而不是 flat refs

#### `history_seq_nodes`

每个 messages/tools/system blocks 的**剥离易失字段后的干净序列**编码为内容寻址 prefix DAG。一个 node 表示“父序列再追加一个 object”，任一完整序列只保存 root node id。

| 字段 | 含义 |
|---|---|
| `node_id` | 整数代理键 |
| `session_id` | session 去重边界 |
| `parent_node_id` | 上一个干净序列前缀；空表示序列起点 |
| `object_id` | 本节点追加的干净 object |
| `depth` | 序列长度，用于校验和有界读取 |
| `hash` | `version || parent_hash || object_hash` 的 domain-separated hash |

同一 clean prefix 无论出现在哪个 entry/stage 都对应同一 node；append 只增加一个 node，fork 共享分叉点以前的所有 node，rewind 后从已有 prefix 继续。任意中间插入或修改只重建变化位置之后的 suffix，不会改变变化位置之前的节点边界。读取按 parent chain 迭代并反转，禁止每个 node 单独发一条 SQL；使用 recursive CTE、批量 id 读取或有界 LRU 展开缓存。若实际最长链使读取过慢，可增加每固定深度的 skip pointer，但 skip metadata 不参与序列语义。

prefix DAG 的 identity **不包含 volatile overlay**，否则 `cache_control` 移位会让分叉点之后所有 prefix node 失去共享。Phase 2 PoC 仍须对照测试 prefix DAG、content-defined chunked rope 和现有 compressed `manifest_block`，以真实分叉率最高 session 的总字节、node 数、重建延迟和写延迟决胜；若 prefix DAG 未胜，不得仅凭设计直觉冻结格式。

中间插入或修改的成本是从首个变化位置 $k$ 重建长度为 $N-k$ 的 suffix，不宣称为 $O(1)$。Phase 2 必须从真实 tool-use 回填、system reminder 插入和 rewind 样本测 suffix rebuild node 数及 finalize p95；若超过在线预算，比较 content-defined rope 或批量 suffix builder，而不是把成本隐藏在事务中。

必须避免每 entry 保存完整 `object_id[]`。Rust 冷单元 v1 已验证这种 flat manifest 会产生约 128.8 万行引用并占约 135 MB，使本来正确的对象去重总压缩比从目标量级跌到 2.35×。单纯把 flat refs 换成较小整数仍不能改变 $O(N^2)$ 数量级。

### 5.5 Stage manifest 与 volatile overlay

#### `history_stage_manifests`

| 字段 | 含义 |
|---|---|
| `(entry_id, stage, attempt_index)` | 主键 |
| `skeleton_object_id` | 挖走大型数组后的结构骨架 |
| `sequence_roots` | JSON pointer → seq root 的小型映射 |
| `skeleton_overlay` | skeleton 内 pointer → 原始 volatile 值 |
| `sequence_overlay` | sequence slot + object-relative pointer → 原始 volatile 值 |
| `semantic_digest` | 独立校验 stage 重建结果 |

decomposer 的固定顺序如下：先定位并抽取 messages/tools/system arrays；再对每个数组元素单独 strip volatile，干净 object 和干净 sequence 参与 CAS，剥离值按“array 所在 stage pointer + element position + object-relative pointer”存在 `sequence_overlay`；最后对剩余 skeleton strip volatile，存在 `skeleton_overlay`。重建时先展开干净 sequence，对每个 occurrence 的副本应用 sequence overlay，再写回 skeleton，最后应用 skeleton overlay。overlay 永远不修改共享 object 本体。pointer 必须持久化，不能假设 SSE 或数组位于固定根路径。

### 5.6 SSE 与 stream 事件

#### `history_sse_chunks`

- 每 entry/stage/attempt 分块保存 `offset_ms`、type id 和 raw object ref。
- array 顺序和事件边界不变。
- keepalive/ping 的 raw frame 进入 CAS object，时刻仍逐事件保存。
- chunk 有明确未压缩上限和最大解压尺寸，reader 按 chunk 惰性读取。

### 5.7 搜索索引

搜索必须是**派生数据**，损坏后可从 objects、sequence DAG 和 manifests 重建。

推荐：

1. FTS 只索引唯一 normalized message/tool/system object，避免重复索引相同文本。权威 object 与 normalized search text 分开，搜索归一不能污染还原。
2. 为保持现有 `searchInbound()` 语义，每个匹配 object 返回满足结构过滤条件的最早 owner entry；`searchContains()` 仍可展开全部包含它的 entry。
3. 不在在线查询中递归遍历 sequence DAG。为每个 `(session_id, generation, object_id, facet)` 保存**派生的压缩 entry-ordinal membership**，优先用 roaring bitmap 或 run/range encoding。增长对话的重复前缀通常压成少量连续区间，避免一 occurrence 一行的 $O(N^2)$ 关系表。单 membership blob 设硬上限，PoC 初值 4 KiB；超限时按 ordinal range 分片，不允许单行无界增长。
4. 结构过滤先生成或查询候选 entry ordinal 集，再与 membership bitmap 相交；owner 是交集中的最小 `started_at/id`，contains 按分页展开交集。
5. HOT 和 sealed generation 的统一搜索投影保留在 `history-v3.db`；cold unit 不参与跨文件搜索，只在 detail 展开时打开。投影有版本、byte budget，可从 cold unit/catalog 重建。
6. Phase 2 必须对高频 system prompt、常见短词和全 session 命中的最坏查询做基准；若 bitmap 总字节或 p95 不达标，再比较 compressed interval list。不得退回递归 fan-in 查询。

## 6. 在线写入与 crash recovery

### 6.1 In-flight journal

当前 eager persistence 会反复 upsert head 和 stage。V3 改为独立增量 journal：

- 请求开始时保存 entry identity、session/generation、最初 client request 和必要标量一次。
- 状态变化保存小型 state event，不重写完整 payload。
- SSE 按有界 chunk 追加，而不是每次覆盖完整事件数组。
- attempt 新增或结束时追加 attempt event。
- journal row 带单调 sequence、checksum 和 committed marker。

启动恢复时 replay 未完成 journal：能完成 finalize 的继续完成；无法确认完成的标记为 `interrupted`，但保留已经记录的诊断数据。journal compact 只能发生在 V3 entry 事务提交之后。

### 6.2 Finalize 两阶段提交

Phase 1 在事务外执行：

1. 从 in-memory entry/journal 构建完整语义对象。
2. decomposition。
3. canonicalize。
4. volatile strip。
5. hash、完整字节比较、压缩。
6. 构建 prefix sequence nodes、stage manifests、SSE chunks 和 search projection delta。

Phase 2 使用一个短、同步的 SQLite transaction：

1. insert-or-get objects，并在 hash 命中时完整比较。
2. insert-or-get sequence nodes。
3. upsert entry scalars。
4. replace stage manifests/SSE locators/aux。
5. 更新 session generation、logical/physical bytes。
6. 写 finalize idempotency token。
7. 标记 journal 已提交。

保持当前 `insertCompletedEntry()` 的关键纪律：所有 `await` 都发生在 transaction 之前。Bun SQLite transaction callback 不能跨异步边界。

### 6.3 幂等语义

- 同一 `entry_id + finalize_revision` 重放必须得到相同 semantic digest。
- digest 相同直接确认已完成。
- digest 不同视为 conflict，不允许静默覆盖；保留两份诊断并发出高优先级告警。
- search projection 失败不应丢权威 entry，但必须记录 backlog 并可重建，不能只写 debug 日志后永久缺失。

### 6.4 V2/V3 影子写事务和 backlog

影子阶段不做跨版本大事务。V2 finalize 先按现有独立 transaction 成功提交，V3 再使用自己的短 transaction；因此 V2 始终是这一阶段的读权威，V3 缺失由异步补写收敛，而不是拖长 V2 写锁。

durable retry 表只存 `entry_id`、V2 finalize revision/digest、attempt、next retry、last error，不复制 giant payload；重放从仍受保护的 V2 权威行读取。影子期必须把 V2 retention 设为 unlimited，只有 V3 backlog 为 0 且该 entry 已比对通过后才能允许迁移或删除对应 V2 数据。backlog 有 entry/byte/oldest-age hard limit；系统性失败超过阈值时 circuit breaker 停止新的 V3 shadow work、保留 V2 正常服务并发出告警，不能无限堆积或 OOM。

## 7. 单跳归档生命周期

### 7.1 状态机

推荐 generation 状态：

`active → cooling → sealed-not-reclaimed → sealed`

失败进入 `failed`，只能显式 retry 回到 `cooling`；不能跳过状态。

### 7.2 Seal 协议

1. selector 按 `last_active_at`、active count、pinned 和 byte budget 选择完整 generation。
2. 在 catalog transaction 中获取 lease，并把 state 改为 `cooling`。
3. writer 对该 generation 建立一致 snapshot；新请求若恢复同一 session，写入下一 generation，不修改正在 cooling 的 generation。
4. Rust 流式写 `<target>.tmp`，完成 object/sequence/manifest/SSE blocks。
5. fsync 文件，atomic rename，再 fsync 父目录。
6. 使用全新 reader 重新打开，逐 object 校验 hash，逐 entry 比对 semantic digest，运行 SQLite `quick_check`。
7. catalog transaction 写入 cold path、bytes、digest，状态变为 `sealed-not-reclaimed`。
8. 删除 HOT generation rows，运行可幂等重跑的无引用 object/sequence GC。GC 中断后再次执行同一 generation 的 `NOT EXISTS`/mark-sweep pass 必须收敛，不能依赖一次性 cursor。
9. checkpoint + incremental vacuum 独立于删除事务执行。
10. 确认 HOT 已清理后状态变为 `sealed`。

如果进程在步骤 7 与 10 之间崩溃，重入根据 catalog、cold unit 和 HOT 是否存在决定继续删除或确认已删，不重新生成不同产物。

### 7.3 已归档 session 恢复

冷却窗口不能证明 session 永远不会恢复。若客户端继续使用相同 `x-claude-code-session-id`：

1. 保留旧 sealed generation 不变。
2. 创建新的 active tail generation。
3. 在线查询按 generation 顺序组合 summary/detail。
4. tail 再次冷却后，后台把旧 cold unit 与 tail 合并为新的完整 self-contained unit。
5. 新 unit 全量验证、catalog 原子切换后，才能删除旧 unit。

tail generation 是临时自包含写域，不直接引用旧 cold unit 的 object；客户端重发的旧 prefix 因此可能在 tail 中短期重复。这是为避免永久跨文件依赖而接受的有界代价。达到任一条件即触发合并：tail 冷却、generation 数超过 2、tail physical bytes 超阈值，或 session 再次进入 storage pressure 队列。合并器流式读取旧 unit 和 tail，按 clean object/sequence 重新去重，不整 session 物化；合并 SLO 与普通 seal 相同。这样既不要求在线热路径 rehydrate 数 GB 旧数据，也不会长期积累跨层分裂。

## 8. 查询和 API 兼容

### 8.1 保持外部 contract

现有 routes、`HistoryEntry`、summary/filter/pagination contract 尽量保持。V3 reader 在内部完成：

- summary/list 只读 `history_entries` 和 session catalog，不解压 payload。
- detail 按 stage manifest 惰性展开 sequence DAG。
- HOT 与 cold 使用同一 logical reader interface。
- API response 继续输出现有 JSON shape，不向调用方暴露 object/ref 内部结构。
- cold summary/session/search 所需元数据和统一搜索投影留在 catalog；detail 才打开具体 cold unit。reader 使用有上限的 cold-unit connection LRU，避免每次 open/close，也避免无界文件描述符。

### 8.2 冷数据可见性必须显式配置

本地 Rust archiver 的既定范围允许归档后不在线读回，但上游产品不应让数据移动偶然改变 API 语义。建议提供：

- `history.archive.visibility: searchable`：cold summary/search/detail 可用，按需打开 cold unit。
- `history.archive.visibility: summary-only`：列表和统计可见，detail 返回显式 archived 状态。
- `history.archive.visibility: hidden`：与当前独立 archiver 行为一致。

默认建议 `summary-only`；如果已有 archive view 用户依赖 detail，则默认 `searchable`。任何模式都应在 API metadata 中返回 archive 状态，不能用普通 404 混淆“从未存在”和“已归档”。

### 8.3 Pin 语义

当前 pin 是 entry 级。session-atomic seal 需要明确 policy：

- 推荐：session 内任一 entry pinned，则整个 session generation 不 seal。
- 可选：把 pinned entry 拆到独立 debug bundle，但这会破坏 session 自包含，除非产品明确需要，否则不采用。

## 9. 容量控制和回收

### 9.1 从 count limit 改为 byte budget

50 个小 entry 与 50 个大型 Claude Code entry 的大小可相差几个数量级。V3 使用：

- `hot_physical_budget_bytes`
- `hot_logical_budget_bytes`
- `cold_total_budget_bytes`
- `seal_target_free_bytes`
- `min_inactive_age`

selector 按完整 session generation、last activity、physical bytes 和 pinned 排序。压力分三级：soft limit 提前调度正常 seal；hard limit 允许对任何“无 active entry 且非 pinned”的 generation 执行 emergency seal，即使未达到 `min_inactive_age`；critical limit 在 emergency seal 已无候选时先暂停 finalize、继续写有独立小型 budget 的增量 journal，并持续告警。代理请求本身不得因此失败。只有 journal 自身也达到显式 hard limit 时，才执行配置的 `on_storage_pressure` policy；若 policy 暂停 capture，API response/header、health 和日志必须显式标记，不能静默丢诊断历史。

若产品确实需要有损 retention，必须是独立、显式命名的 policy，例如 `on_storage_pressure: drop-oldest-unpinned`，并在 UI/API/日志中报告丢弃数量和范围。

### 9.2 SQLite 回收

- 每个 seal 批次删除多个 generation 后统一 checkpoint 和 incremental vacuum。
- 删除事务只做行级变更，不在事务内 VACUUM。
- full VACUUM 只在维护窗口执行，执行前要求可用空间至少覆盖数据库文件大小和安全余量。
- 记录 `page_count`、`freelist_count`、WAL bytes、checkpoint duration 和实际文件变化。

### 9.3 单实例约束

当前 Rust archiver **没有**实现文件锁；`fs4` 目前只用于 `available_space()` 检查。投入 cron/systemd 前必须：

- 在 lifecycle job 表中使用 lease 防逻辑并发。
- 对 standalone CLI 使用已有 `fs4::FileExt::try_lock()` 非阻塞锁定 `<cold_unit_dir>/.archiver.lock`，不锁 SQLite 数据文件本身；`TryLockError::WouldBlock` 立即退出。
- 获取失败立即退出，不等待两个实例互相竞争删除。
- 测试 lease 过期、进程被杀和锁文件残留。

## 10. 立即止血方案

本节用于当前生产数据，不代表 V3 终态。

### 10.1 正确关闭 TS 内置分层

YAML 配置键是 `history.archive.enabled`，内部 state 字段是 `historyArchiveEnabled`。不要误改 `history.enabled`/`historyEnabled`，后者会关闭整个 history 子系统。

关闭分层时同时禁用有损 count eviction：

```yaml
history:
  success_limit: 0
  failure_limit: 0
  archive:
    enabled: false
```

`0` 在当前 `evictBucket()` 中表示 unlimited。配置后重启 copilot-api，并确认不再出现 HOT→TIER-1、compact 或 seal 日志。

### 10.2 维护窗口顺序

1. 停止 copilot-api，确认没有进程持有 `history.db`、`archive.db` 或 seal 文件。
2. 在服务停止后备份 `history.db*`、`archive.db*`（包括 WAL/SHM sidecar）和所有 `archive-*.db`。首次真实迁移不得以“已有四闸门”为由省略可恢复快照。
3. 使用 `archiver dry-run` 检查 HOT-only 候选。
4. 先归档 HOT-only session，验证 cold units 与 ledger。
5. 在生产实跑前先完成 §10.3 的 reclaim CLI/编排接线；当前没有可执行该步骤的 archiver 子命令，不应要求操作者临时绕过四闸门手工改库。接线完成后执行 batch checkpoint + incremental vacuum，并核对文件物理尺寸下降。
6. 再处理跨层/legacy session。当前真实行为是：不传 `--confirm` 仍会**写冷单元并做多源校验，只是不删源**；help 却称“不写不删”的 dry-run。未统一前只应在可丢弃副本上演练。
7. 每批后运行 `verify-integrity`，核对源 entry、cold entry、ledger state 和文件大小。

当前 CLI 的真实参数形状如下，执行时应以部署二进制的 `--help` 为准。

```bash
archiver dry-run \
  --hot-db "$HOME/.local/share/copilot-api/history.db" \
  --tier1-db "$HOME/.local/share/copilot-api/archive.db" \
  --cutoff-ms "$CUTOFF_MS"

archiver archive \
  --hot-db "$HOME/.local/share/copilot-api/history.db" \
  --tier1-db "$HOME/.local/share/copilot-api/archive.db" \
  --cutoff-ms "$CUTOFF_MS" \
  --cold-unit-dir "$HOME/.local/share/copilot-api/cold" \
  --ledger-db "$HOME/.local/share/copilot-api/cold/archiver-ledger.db" \
  --confirm

archiver archive-legacy \
  --hot-db "$HOME/.local/share/copilot-api/history.db" \
  --tier1-db "$HOME/.local/share/copilot-api/archive.db" \
  --tier2-dir "$HOME/.local/share/copilot-api" \
  --cold-unit-dir "$HOME/.local/share/copilot-api/cold" \
  --ledger-db "$HOME/.local/share/copilot-api/cold/archiver-ledger.db" \
  --confirm

archiver verify-integrity \
  --cold-unit "$HOME/.local/share/copilot-api/cold/<session-id>.db"
```

不要把 `$CUTOFF_MS` 写死在长期 cron 中。由调度器根据明确的 retention policy 计算 Unix 毫秒时间戳，并记录本次 cutoff。

### 10.3 当前 archiver 必须补的最小缺口

这些缺口不应阻塞 V3 设计，但会影响当前清理操作。

1. 把 `incremental_reclaim()` 接到 HOT 和 merged 批次结束位置，或提供独立 `reclaim` 子命令。
2. 修正 `archive` help 中“空间回收”与实际编排不一致。
3. ✅ 已完成：`archive-legacy` 默认行为统一为 write+verify/no-delete，CLI help 已同步；`--confirm` 才跨层删除。
4. 使用已有 `fs4` 实现单实例 advisory lock。
5. 为 `cutoff-ms` 增加 `--hot-days` 或 duration 配置糖衣，减少运维时间戳错误。
6. ✅ 已完成：普通 `archive` 不带 `--confirm` 时真正执行 source-vs-cold verify 后才把 ledger `verify_passed` 写为 true；`--confirm` 时由删除紧前校验通过后写 true。

## 11. 分阶段实施路线

### Phase 0：立即止血

- 正确关闭 TS archive，并把 success/failure limits 设为 unlimited。
- 修正上述 archiver 最小 CLI/回收缺口。
- 在真实库副本演练 HOT-only 和 legacy 全链路。
- 维护窗口执行首轮清理并核对物理文件下降。

**退出条件：**无 TS 分层写入；无 silent eviction；HOT-only 清理可重入；checkpoint/reclaim 后文件真实变小。

### Phase 1：冻结 V3 规格与 conformance oracle

- 写 ADR：CAS 边界、prefix sequence DAG、generation、冷可见性、pressure policy。
- 定义 canonical bytes、domain-separated hash、overlay 和 semantic digest。entry/stage/generation digest 分别使用不同 domain separator 并带 digest version；格式升级不能隐式改变旧 digest 解释。
- 定义 Rust ledger 到 V3 lifecycle 的映射：`Archiving≈cooling`、`ArchivedNotDeleted≈sealed-not-reclaimed`、`Deleted≈sealed`。物理表可在迁移期共存，但 catalog 只能有一个当前权威状态。
- 在 `tempfile` 中合成 HOT、TIER-1、两种 v2 seal 子变体和 v1 fixtures；真实库只允许仓库外只读 conformance 验证，任何 SQLite 数据库均不得进入 Git。
- 由 TS reference decoder 和 Rust decoder 分别读取同一 fixture，避免自编解码器互证。

**退出条件：**格式、状态机和 API contract 经独立评审；cross-language golden 全绿。

### Phase 2：V3 PoC

- 实现 objects、prefix DAG、overlay、manifest 和 reader 的最小闭环。
- 对真实 top-3 和分叉率最高 session 比较 prefix DAG、content-defined rope、compressed manifest block、raw/zstd object 和不同 block threshold。
- 验证 storage reduction、node amplification、read amplification、bitmap/search 查询和内存峰值。
- 注入 hash collision、unknown fields、nested SSE、`-0`、大整数、NFC/NFD。

**退出条件：**V3 物理字节相对现状至少下降 20×；semantic mismatch 为 0；manifest 未重新出现 $O(N^2)$。

### Phase 3：影子双写

- 旧 V2 仍是读权威。
- V2 独立 transaction 成功后再影子写 V3；V3 失败不得阻断代理响应，但必须进入有界 durable retry backlog，并受 circuit breaker 保护。
- 影子期 V2 retention unlimited；backlog 非空或 mismatch 未清零的 entry 不得被 V2 reaper/迁移删除。
- 每个 entry 计算 V2/V3 semantic digest；抽样完整重建差分。
- 加 feature flags：`history_v3_write`、`history_v3_compare`。

**退出条件：**真实流量持续观察期 mismatch=0；retry backlog 可恢复；在线延迟和内存满足预算。

### Phase 4：影子读与切读

- summary、detail、session、search 分别做 V2/V3 differential read。
- 先切 summary，再切 detail，再切 search；每一步独立开关和回滚。
- V2 保持写入作为限时回退，不立即删除旧数据。切读自动回滚条件至少包括 mismatch 超阈值、V3 read error rate 超阈值和 p95 超预算；回滚只切 reader，V3 数据保留并继续按 revision 补齐，重新前滚不清库重来。

**退出条件：**API contract 差分为 0，或所有差异均有批准的产品变更记录；回滚演练通过。

### Phase 5：遗留迁移

- Rust migrator 按 session 收集 HOT、TIER-1、locator seal、TIER-2 的并集。
- entry id 重复但内容不同必须报 conflict，不得 last-write-wins。
- 先写 V3/cold unit、校验、catalog commit，再按源逐层删除。
- 旧文件保留一个明确观察期；首次迁移必须有独立备份。

**退出条件：**三层并集无重无漏；所有 session 都有 semantic digest；旧源删除可重入。

### Phase 6：退役 V2 与旧分层

在 V3 稳定观察期后：

- 停止 `tier1-migrate.ts`、`tier1-compact.ts`、`tier2-seal.ts` 调度。
- 退役 `archive-db.ts` ATTACH 路径。
- 将 `tier2-archive.ts` 保留为 legacy migration codec，直到支持窗口结束，再移入 migration-only 包。
- 移除 V2 write/read/search projection。
- 删除旧库必须是独立运维动作，不绑定普通版本启动。

## 12. 上游代码改造地图

| 现有文件/模块 | V3 动作 |
|---|---|
| `src/lib/history/sqlite/schema.ts` | 新增版本化 V3 schema，不在启动时做不可逆重写 |
| `src/lib/history/sqlite/write.ts` | 拆分为 journal writer、V3 finalize builder、短事务 committer |
| `src/lib/history/sqlite/serialize.ts` | 演进为 decomposition/canonical/overlay 层；保留 legacy decoder |
| `src/lib/history/sqlite/read.ts` | 增加 V3 reader adapter 和冷热统一接口 |
| `src/lib/history/sqlite/search-index-write.ts` | 改为 unique-object FTS + compressed membership projection |
| `src/lib/history/sqlite/reaper.ts` | 改为 lifecycle/budget controller；删除默认 silent count eviction |
| `src/lib/history/sqlite/tier1-migrate.ts` | 退役，legacy migration 由 Rust 接管 |
| `src/lib/history/sqlite/tier1-compact.ts` | 退役 |
| `src/lib/history/sqlite/tier2-seal.ts` | 退役，替换为单跳 seal scheduler |
| `src/lib/history/sqlite/tier2-archive.ts` | 观察期内只作为 legacy codec |
| `src/lib/history/sqlite/archive-db.ts` | 退役 ATTACH 与 archive view 分派 |
| `src/lib/history/state.ts` | 移除三层启动链，接 V3 lifecycle worker |
| `src/lib/state.ts` | 新增 V3 mode、budgets、visibility、pressure policy |
| `src/lib/config/schema.ts` | 版本化并校验新配置，废弃字段给出迁移告警 |
| `src/routes/history/*` | 保持 contract，通过 facade 切换 V2/V3 reader |

Rust 侧优先复用：

- `archiver/src/normalize.rs` 的无损 volatile overlay 思路。
- `archiver/src/dedup/` 的 hash + full-byte compare。
- `archiver/src/coldunit/` 的有界 block、原子写和流式 reader。
- `archiver/src/verify.rs` 的全字段 canonical compare。
- `archiver/src/ledger.rs` 的持久状态机。
- `archiver/src/merge.rs` 和 `db/seal_reader.rs` 的遗留三层吸收语义。当前 `collect_session_entries()` 返回 `Vec<Entry>`；V3 tail merge 必须重写为流式 iterator/merge 接口，不能直接复用全量物化签名。

现有 cold format v2 是迁移基础，不应不经 PoC 直接冻结为 V3 在线格式。特别是 V3 应把 manifest 的重复结构提升为显式 prefix sequence DAG，或由 PoC 证明更优的 content-defined rope，而不只是依赖 zstd 在 `manifest_block` 内事后折叠。

## 13. 可观测性与运维契约

必须输出以下 metrics。

### 在线写入

- journal append latency。
- finalize queue depth、retry backlog、oldest retry age。
- decomposition/hash/compress/transaction latency。
- object insert/dedup/collision counts。
- V2/V3 semantic mismatch。
- shadow retry backlog entries/bytes/oldest age 和 circuit-breaker state。

### 存储

- logical bytes、HOT physical bytes、cold physical bytes。
- objects、sequence nodes、manifest、SSE、search projection 分项字节。
- per-session dedup ratio 和 manifest amplification。
- page count、freelist、WAL bytes。

### 生命周期

- active/cooling/sealed-not-reclaimed/sealed/failed generation 数。
- lease age、seal duration、verify duration、reclaim duration。
- cold integrity failure、orphan file、dangling catalog record。
- storage pressure level 和采取的 policy。
- cold-unit connection LRU hit rate/open count/fd count。

提供 `history doctor`：检查 SQLite quick/integrity、catalog↔cold file、object hash、sequence DAG、manifest refs、journal backlog、search projection version，并给出只读报告；修复动作必须使用独立显式子命令。

## 14. 测试与验收门槛

### 14.1 正确性

- 全字段 V2→V3→HistoryEntry semantic roundtrip。
- object key 排序无关、array 顺序敏感。
- `1`、`1.0`、大整数、`-0`、NFC/NFD、原始 header bytes 边界。
- volatile overlay 嵌套、多位置和空 overlay。
- 强制 hash collision 分支，确认不同 bytes 不合并。
- nested SSE pointer、多个 attempt、leg-independent `attempt_index=-1` 冲突。
- unknown scalar/stage 字段透传。
- 搜索 projection 删除后可重建且结果一致。
- `extra_scalars` 中的字段升级为显式列时，使用版本化 lazy read + bounded backfill；迁移完成前 reader 显式列优先、envelope 兜底，完成后才删除 envelope 副本。

### 14.2 Crash 与并发

对 seal 和 finalize 每个持久状态边界做 failpoint：

- journal 写后、V3 transaction 前。
- object 写入中、entry commit 前。
- cold temp 写中、fsync 前后、rename 前后。
- catalog 指向 cold unit 前后。
- HOT 删除 commit 后、ledger 推进前。
- incremental vacuum 前后。
- 同一 session 在 cooling 时恢复。
- 两个 lifecycle worker 同时竞争 lease。

所有场景必须满足：无语义丢失、无悬空 catalog、重跑能收敛到单一合法状态。

### 14.3 性能与容量 SLO

| 指标 | 最低门槛 |
|---|---:|
| V3 HOT 物理写入量相对 V2 | 最低下降 10×，目标 20×；PoC 后冻结最终门槛 |
| Cold unit 相对现有压缩源 | 基准集聚合至少 20×；单 session 不低于 15× |
| V2/V3 semantic mismatch | 0 |
| hash collision 错误合并 | 0 |
| 单 session seal | 不超过 5 分钟 |
| Seal 内存压力 | 不设跨机器固定 RSS 上限；必须探测主机/cgroup 可用比例与 memory PSI，elevated 降载并释放缓存，critical 在删源前安全中止；RSS 作为观测指标，当前 top-3 约 483 MB |
| 在线请求 p95 回归 | 不超过冻结基线的 5% |
| finalize transaction p95 | 通过真实流量基线确定，且不得随 session 总历史线性增长 |
| HOT hard byte budget | 不得被无声突破；必须告警并执行显式 policy |
| inbound search p95 | 真实全库上不超过冻结基线的 10%，高频词查询必须有独立上限 |

HOT 门槛和 cold 门槛分开：HOT 强调在线 CAS、prefix sharing 和短事务，不强迫每个小 object 逐对象 zstd；cold 才要求 block zstd 后聚合至少 20×。基准必须包含当前 top-3、最长 session、分叉率最高 session、SSE 最大 session、大量小 session和真实全库只读副本。只测 isolated writer 不足以验收；现有 Rust 实现曾因调用方提前 `collect` 导致端到端 VmHWM 达 9.4 GB，而 writer 孤立基准仍是绿色。

## 15. 方案比较与未采纳方案

| 方案 | 定位 | 结论 |
|---|---|---|
| 保持 V2 HOT + 定时 Rust archiver | 最快止血 | 立即采用，但不是终态；两次归档之间仍高速写放大 |
| CAS-native History V3 | 长期终态 | **推荐**；从源头消除对象和 clean prefix 重复 |
| Rust daemon 全托管 history | 可选远期架构 | 当前不采用；IPC 和双进程故障域超过收益 |
| Rust WAL 尾随 daemon | 过渡优化 | 不优先；仍先产生重复，再准实时清理 |
| 继续四层分级，只增大 zstd window | 参数修补 | 不采用；跨流、DAG 和生命周期问题仍在 |
| 只和上一 entry 做线性 prefix diff | 错误数据模型 | 不采用；真实会话有 9%～26% 结构性分叉；V3 prefix DAG 是全 session 内容寻址前缀图，不依赖上一条 entry |
| Flat entry refs | manifest 写放大 | 不采用；已被真实实现证伪 |
| 跨 session 全局 CAS | 破坏 session 独立 | 不采用；可用只读字典获取部分跨 session 收益 |
| 默认 count-based DELETE | 隐式数据丢失 | 不采用；有损 retention 必须显式配置 |
| 默认 full VACUUM | 高锁和磁盘峰值 | 不采用；默认 batch incremental reclaim |

## 16. 交付优先级

### P0：立即处理

1. 修正 TS archive 关闭后的 silent eviction 风险。
2. 修正 Rust archiver reclaim 接线、legacy 默认语义和单实例锁。
3. 在真实副本跑完整止血演练。

### P1：History V3 基础

1. ADR 与格式 oracle。
2. CAS objects + prefix sequence DAG PoC。
3. Journal/finalize transaction PoC。
4. V3 reader 和 semantic differential harness。

### P2：迁移与切换

1. 影子双写。
2. 影子读。
3. 遗留三层迁移。
4. 分阶段切流与回滚演练。

### P3：旧系统退役

1. 停止 tier1/tier2 调度。
2. 结束 V2 双写。
3. 观察期后移除 legacy online read。
4. 最后才删除旧数据库和 migration codec。

## 17. 证据索引

| 主题 | 本仓库依据 |
|---|---|
| 归档需求与验收 | `docs/archiver/spec.md` |
| Rust 实施、性能缺陷和修复 | `docs/archiver/plan.md` |
| CAS vs TS v2/LDM | `exp/report/head2head-findings.md` |
| 会话 DAG 与 volatile 漂移 | `exp/report/fork-structure-findings.md` |
| PoC 分项空间 | `exp/report/report.md`、`exp/report/conclusion.md` |
| 冷单元格式 | `archiver/src/coldunit/format.rs` |
| 无损 overlay | `archiver/src/normalize.rs` |
| 强制语义校验 | `archiver/src/verify.rs` |
| 删除与空间回收 | `archiver/src/delete.rs` |
| 状态机 | `archiver/src/ledger.rs` |
| 跨层合并 | `archiver/src/merge.rs` |
| seal 格式兼容 | `archiver/src/db/seal_reader.rs` |

上游实施者应直接核对 `/home/xp/src/copilot-api-js/src/lib/history/`；本交接文档中的上游符号以 2026-07-16 工作树为准。任何 doc/code 不一致都必须先判断“文档过时、规格未实现、还是代码回归”，不能直接把一方覆盖成另一方。