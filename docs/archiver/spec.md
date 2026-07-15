# copilot-api history.db 归档压缩器 — 规格说明（Spec）

- 状态：草案 v2（基于源码核实 + 用户两项决策 + 头对头实测重写；待评审 → 待用户确认）
- 关联：`exp/`（PoC 与三轴量化）、`exp/report/head2head-findings.md`（压缩核实测）、`spec-review-disposition.md`（评审处置）
- 上游源码事实：`/home/xp/src/copilot-api-js`（copilot-api 权威实现）
- 口径：本文只谈 **what & why**（问题、意图、验收），实现细节（how）留给 plan。

## 0. 前置决策（已定，driving 本 spec）

- **D1 定位**：本工具是一个**独立 rust CLI**，**完整替换** copilot-api-js 内置的 TS 四段降温归档（HOT→TIER-1→TIER-1列式→TIER-2 seal 全部下线）。不是与之并行或插件化。
- **D2 读回**：归档后**不需要在线读回**。接受已归档 session 对会话续接（conversation-rebuild）、archive 视图 list/search 失效。已归档数据的浏览/检索由**另一独立离线工具**承担，不在本 spec 范围。
- **D3 压缩核**：**显式 message 级内容寻址去重**（非 session-group 列式+LDM）。实测依据：见 §7。

## 1. 背景与问题

`~/.local/share/copilot-api/history.db` 记录 copilot-api 的请求/响应历史，2 天即膨胀到 15 GB（17583 entry）。根因（PoC + 源码双证）：Claude Code 每轮重发整段增长的对话，且单 entry 内 `clientRequest`/`effectiveSource`/`upstream_request` 三处各带完整消息体 —— message 逻辑量 14.4 GB，去重后仅 ~9500 条唯一（99.8% 是副本）。

copilot-api-js 已有一套 TS 内置降温归档（默认启用，`historyArchiveHotDays=3`），但：
- 现有 TIER-2 采用 session-group 列式 + zstd-LDM（16MB 窗口），**实测在超大 agent 会话上被 16MB 窗口天花板限制，压缩率显著劣于显式去重 2–4×**（§7）。
- 现有分层是**在线、in-process**运行，与写入路径耦合，且 15GB 主体是未过冷却窗口的热数据，短期内不缩。

因此用户决定：用一个**独立 rust 工具替换**整套分层，采用更优的显式去重压缩核，专注「离线、高压、安全移除」。

## 2. 目标 / 非目标

### 目标
- G1 **按 session 归档**：将满足冷却条件（或显式指定）的 session 从 history.db 移出，落成高压、语义无损的自包含冷单元。
- G2 **语义无损**：归档可还原语义等价的请求/响应/事件流；允许 JSON→二进制往返的**类型等价**（如 `1.0`/`1` 边界、key 重排、去空白），**不做** Unicode/文本规范化（保真诊断字节）。
- G3 **保留诊断语义**：时序（含 keepalive 心跳存在与时刻）、SSE delta 事件边界、上游原始值（`encrypted_content`/`id`）、HTTP 头、usage/stopReason 等标量，全部保留。
- G4 **安全移除并回收空间**：校验通过后从主库删除源数据（含 msg_blob 孤儿 GC + VACUUM 回收文件空间），使 history.db 实际变小。
- G5 **session 独立**：每个冷单元自包含、可单独移走/迁移/删除，不与其他 session 硬耦合。
- G6 **替换 TS 分层**：接管 copilot-api-js 的归档职责；TS 侧内置分层触发（reaper 的 migrate/compact/seal）下线，避免双写竞态。

### 非目标
- N1 不改变 copilot-api 的**在线写入**路径与 history.db 写入 schema。
- N2 **不提供在线读回**（D2）。已归档 session 的浏览/检索归属另一离线工具。
- N3 不追求逐字节还原原始 HTTP wire 字节（库内 JSON 本为二手重序列化）。
- N4 不做跨 session 全局去重（破坏 G5）。跨 session 样板红利改由**可选**全局字典获取（§9）。
- N5 不做实时/在线归档；离线批处理（定时或手动）。

## 3. 术语

- **entry**：一次客户端请求（`entries_v2` 一行，`req_id`）。
- **stage**：一个 entry 的一份 blob（`entry_stages.blob_gz`，zstd 压缩；`client_request`/`request_group`/`upstream_response`/`client_response` 等；`request_group` 内含 inbound/effective/upstream/attempts 多 leg，读时透明展开）。
- **attempt**：一个 entry 对上游的一次重试（`request_group` 内 `attempt_index`≥0）。
- **legacy 行**：无 stage 行的老 entry，messages 在 `entries_v2.blob_gz`（head blob）里。归档器须无条件带上 head blob。
- **aux**：`req_aux` 的 rewrites/headers（4 facet），是可从多 leg diff 重算的派生物，但归档时直接保留其源。
- **unit（语义单元）**：去重最小单位，粒度 = message-level（含 tool / system_block）。
- **skeleton**：单元被挖走后剩余的结构骨架 + 标量（含响应正文等每 entry 唯一内容）。
- **冷单元**：每 session 一个自包含高压归档（object 池 + manifest）。

## 4. 功能需求

### FR1 归档源与无损边界（G2/G3）
- 归档器**只读 `entry_stages`（全 stage 行，透明展开 request_group）+ legacy head `blob_gz` + `entries_v2` 标量 + `req_aux`**。
- **明确不读** `msg_blob`/`req_msg`：源码核实它们是**有损派生搜索索引**（`normalize-message.ts` 剥离 cache_control / system-reminder、canonical 去噪），非 message 权威源。权威源是 `entry_stages`（`serialize.ts`），为其严格超集。忽略 msg_blob/req_msg 可无损重建全部 message 原文。

### FR2 冷单元（G2/G5/D3）
- 显式内容寻址 object 池：唯一 unit（message/tool/system_block/skeleton）各存一份（sha256 + 完整字节比对判等，杜绝碰撞误去重），entry 通过**有序** ref 列表重建 message 序列。
- SSE 事件转**列式**（offsetMs 时序 + type 字典 + raw），保诊断语义。
- skeleton 保留以无损重建每 stage 结构；attempt/aux 作为一等结构保留。
- 二进制编码（msgpack 或等价）+ zstd。按 session 分片，自包含。
- 冷单元自带 `format_version`。

### FR3 session 选择（G1/G6）
- 输入：显式 session id 列表 / **冷却谓词**（早于 `hotDays` 且近期无活动/已冻结）/ 库大小阈值挑最老。
- session-atomic：整 session 一起归档（对齐现有 `coldSessionAtomicIds` 语义），不跨归档切分同一 session（超大 session 的有界拆分策略见 §9 O2）。

### FR4 无损校验（G2，强制、不可关闭）
- 归档流程对每个处理的 stage 内置强制校验：`重建(skeleton, units) ≡语义 源`（canonical 比对：object key 排序、array 顺序保留、类型等价）。不满足即中止该 session、**不删除源**。
- 这是删除的前置闸门，非可选模式。

### FR5 安全移除 + 空间回收（G4）
- 校验通过后，在事务内删除 `entries_v2`（级联 `entry_stages`/`req_msg`/`req_aux`，均 `ON DELETE CASCADE`）。
- **msg_blob 孤儿 GC**：msg_blob 无 FK，删 req_msg 不级联它。删除后须显式跑 `DELETE FROM msg_blob WHERE NOT EXISTS(SELECT 1 FROM req_msg WHERE hash=msg_blob.hash)`（复用 TS `GC_ORPHAN_MSG_BLOB_SQL` 口径）。
- **VACUUM**：DELETE 不收缩文件；须 VACUUM（或依赖 `auto_vacuum=INCREMENTAL` 的增量回收）使 history.db 实际变小。调度需排他锁，见 R1。
- **dry-run**：默认。准确预告将删除的 entry/session 范围 + 预计回收空间（**含** msg_blob 孤儿行，否则系统性偏小）。
- 删除三闸门：dry-run 预告 → 强制校验通过 → 显式确认标志。

### FR6 替换 TS 分层（G6）
- 归档运行要求 TS 侧分层已禁用（`historyArchiveEnabled=false` 或等价），避免 rust 删行与 TS reaper migrate/seal 并发竞态。
- 记录需下线/改造的 TS 模块清单（tier1-migrate / tier1-compact / tier2-seal / reaper 的分层触发）。

## 5. 非功能需求

- **NFR1 无损**：见 FR4。去重判等 sha256 + 完整字节比对（PoC 实测碰撞 0）。
- **NFR2 性能与内存**：离线批处理，GB 级库。去重表增量维护（避免 PoC 的 O(N²) 退化）；**内存有界**（object 池与列式缓冲流式/分块，单机内存有限，历史多次 OOM，须严格控峰值）。目标：单 session 归档分钟级。
- **NFR3 归档持久性**：删源后冷单元成唯一副本。提供 object 级 + 分片级完整性校验命令（sha256 内容寻址，校验近乎免费）。**删源闸门升级**：校验通过 **且** 冷单元已落持久/已备份存储，方可删源（第四闸门）。
- **NFR4 格式版本化**：冷单元自带 `format_version`；读取路径兼容至少上一大版本。
- **NFR5 可观测**：每 session 输出压缩比、去重率、碰撞数、耗时、内存峰值；总账汇总 + 审计 ledger（session→冷单元位置/大小/校验结果/是否已删源）。
- **NFR6 幂等/可恢复**：中断可重跑；已归档 session 可识别、不重复归档。删源跨主库+冷单元两处，无单一事务 → 持久状态机（`archiving→archived-not-deleted→deleted`）+ ledger 支撑重入。
- **NFR7 并发安全**：归档为离线操作，要求 TS 分层禁用（FR6）；与在线写入并发时只碰冷却窗口外、无活动 session；删除走短事务、分批读取避免长事务拖住 WAL checkpoint。

## 6. 数据模型（概念级实体-关系）

- **冷单元（每 session，自包含）**：
  - `object pool`：hash → 二进制 unit（message/tool/system_block/skeleton）。
  - `entry manifest`：entry →（有序）{ stage → skeleton, ordered message-ref 列表, attempt 结构, aux }。ref 有序性是语义。
  - `sse column`：offsetMs / type(字典) / raw，per-entry 关联。
  - `format_version`。
- **审计 ledger（全局）**：session → { 冷单元路径, 字节, 校验结果, 状态机状态, 删源时间 }。用于幂等、审计、定位。
- 关系：manifest → object ref（有序）→ 惰性解压得原文；ledger → 冷单元。

> 具体容器（单文件 vs 目录、SQLite vs 自建 + 索引库）由 plan 定。

## 7. 关键决策依据（实测）

| 决策 | 选择 | 依据 |
|---|---|---|
| 压缩核 | **显式 message 级内容寻址去重** | 头对头实测胜 v2 列式+LDM 2–4×，优势随 session 增大（1445 条 4.07×）。根因：16MB LDM 窗口天花板，超大会话跨请求重复相距超窗口，LDM 折不到；去重与距离无关。修正 ADR 否决 dedup（其 150 条样本未触天花板）。见 `exp/report/head2head-findings.md` |
| 去重粒度 | message-level | PoC 已达 99.8%，block 级边际收益极小 |
| 去重范围 | session 内 | 保 session 独立可移走（G5） |
| 归档源 | entry_stages(+head)，忽略 msg_blob | 源码证 entry_stages 是 message 权威超集，msg_blob 有损派生 |
| SSE | 列式二进制 | 保诊断时序 + 可诊断查询 |
| 无损级别 | 语义无损（类型等价，无文本归一） | 库内 JSON 二手重序列化；文本归一会损诊断保真 |

## 8. 验收标准

- AC1 抽样 session 归档后还原**语义等价**（canonical 比对通过），碰撞数 0；含边界 fixture（大整数、`-0`、组合 Unicode 字符）验证「类型等价但不做文本归一」。
- AC2 对 exp/ 采样 top-3 session（含 1445 条超大会话），整体压缩比 **≥ 20×**（对照 PoC 45.6× 留安全边际），且优于 v2 列式+LDM。
- AC3 dry-run 准确预告删除范围 + 回收空间（**含** msg_blob 孤儿）；实删在事务内完成，校验未过不删，VACUUM 后 history.db 文件实际变小。
- AC4 删源四闸门齐备（dry-run / 强制校验 / 显式确认 / 冷单元已落持久存储）；ledger 状态机可从中断点重入。
- AC5 单 session（≤ ~2GB，取 exp 最大档）归档 **≤ 5 分钟**，内存峰值有界（不 OOM）。
- AC6 冷单元完整性校验命令能检出人为损坏；格式版本读取兼容。

## 9. 可选 / 未决（不阻塞主线）

- **O1 全局共享字典**（用户已定后置）：跨 session 样板红利。以只读 sidecar 字典获取。**前置约束**：若采纳，须满足单 session 冷单元可独立复制/删除、不因此破坏其它 session 可解压性（守 G5）。冷单元格式**预留可选字典引用字段**（配合 NFR4，避免事后改格式）。是否训练待实测。
- O2 超大 session 有界拆分（单冷单元上限，超则同 session 拆多子单元，manifest 仍按 session 分组）——对齐现有 tier-2 的 50MB/100 条上限思路，待定阈值。
- O3 相似度排序（minhash/simhash 簇内排序）精化——收益待测。
- O4 冷却窗口默认值（hotDays 等）与保留策略——待用户定默认（机制已入 FR3）。
- O5 已归档数据的浏览/检索离线工具（D2 划出的范围）——独立 spec，另论。

## 10. 风险

- **R1 在线库并发 + WAL**：copilot-api 运行时归档器读删同库。缓解：FR6 要求 TS 分层禁用；只碰冷却窗口外无活动 session；删除短事务、分批读避免长事务拖住 WAL checkpoint 致 `-wal` 膨胀；VACUUM 需排他锁，建议维护窗口执行。
- **R2 大库内存**：单 session 去重表/object 池/列式缓冲须流式增量，严控峰值（已多次 OOM 教训）。见 NFR2。
- **R3 schema 漂移**：`entries_v2` 多次加列；归档器对未知列鲁棒（透传进 skeleton），勿丢字段。
- **R4 误删（唯一副本）**：删除不可逆，四闸门（含冷单元已落持久存储）+ ledger 状态机把关。
- **R5 替换切换期**：TS 分层下线与 rust 接管之间的过渡，已产出的 `archive.db`/`archive-t2-*.db` 旧格式数据如何处置（迁移/保留/重归档）——切换方案待 plan 覆盖。
