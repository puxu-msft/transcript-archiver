# copilot-api history.db 归档压缩器 — 规格说明（Spec）

- 状态：草案（待评审 → 待用户确认）
- 关联：`exp/`（PoC 与量化结论）、`exp/report/conclusion.md`
- 口径：本文只谈 **what & why**（问题、意图、验收），实现细节（how）留给 plan。

## 1. 背景与问题

`~/.local/share/copilot-api/history.db` 记录 copilot-api 的请求/响应历史。实测 2 天数据即膨胀到 **15 GB**（16799 entry / 41 session）。根因（PoC 已证）：

- **message 副本爆炸**：每次请求把整段对话历史全量重存；同一 entry 内跨 stage（`client_request` / `request_group` 的 effective+wire）又存约 6 份。message 逻辑量 14.4 GB，去重后仅 9507 条唯一（**99.8% 是副本**）。
- 现有 zstd-per-blob 压缩只治标：跨 entry / 跨 stage 的语义级重复它够不着（窗口有限、非语义）。

PoC 量化：按 **session 内 message 级内容寻址去重 + 二进制编码 + sseEvents 列式 + zstd**，13.1 GB（覆盖 87%）→ **293 MB，45.6×，零碰撞无损**。

因此需要一个 **rust 归档压缩器**，把冷数据按 `session-id` 从主库**移走并语义无损地高压缩归档**，同时保留完整诊断语义与可查询、可还原能力。

## 2. 目标 / 非目标

### 目标
- G1 **按 session 归档**：将指定（或满足条件的）session 的全部数据从主库移走，落成高压缩、语义无损的归档。
- G2 **语义无损**：归档可还原出语义等价的请求/响应/事件流；允许 JSON 等价变换（重排 key、去空白、数值/文本归一），不要求逐字节复现（库内 JSON 本为二手重序列化）。
- G3 **保留诊断语义**：时序（含 keepalive 心跳的存在与时刻）、delta 事件边界、上游原始值（`encrypted_content`、`id` 等）、HTTP 头、usage/stopReason 等标量，一律保留。
- G4 **可查询**：无需解压即可按 model/时间/token/session/status/tool 名/sse 事件类型等筛选，并对 message 正文全文检索；命中后按需惰性解出原文。
- G5 **session 独立**：每个 session 的冷层归档自包含、可单独移走/迁移/删除，不与其他 session 硬耦合。
- G6 **安全移除**：仅在归档校验通过后才从主库删除源数据；具备 dry-run、事务、可回滚。

### 非目标
- N1 不改变 copilot-api 的**在线写入**路径与 schema（归档器是旁路离线工具）。
- N2 不追求逐字节还原原始 HTTP wire 字节。
- N3 不做跨 session 的全局内容寻址去重（会破坏 G5 session 独立性）。跨 session 样板的红利改由**可选**全局共享字典获取（见 §9）。
- N4 不承担实时/在线归档；以离线批处理为主（定时或手动触发）。

## 3. 术语

- **entry**：一次客户端请求（`entries_v2` 一行，`req_id`）。
- **stage**：一个 entry 的一份 blob（`client_request` / `request_group` / `upstream_response` / `client_response`）。
- **unit（语义单元）**：去重的最小单位，粒度 = message-level（含 tool / system_block / headers）。
- **skeleton**：单元被挖走后剩余的结构骨架 + 标量（含响应正文等每 entry 唯一内容）。
- **冷层 / 热层**：冷层存高压原文（内容寻址 object 池）；热层存派生索引供查询。

## 4. 功能需求

### FR1 归档（G1/G2/G3）
- 输入：主库路径 + session 选择条件（显式 id 列表 / 早于某时间 / 超过库大小阈值时挑最老）。
- 处理：解压各 stage/aux → 语义抽取 units + skeleton → **session 内**内容寻址去重 → 二进制编码（msgpack/rkyv）→ sseEvents 转列式 → 睿智 zstd（同型聚簇为主）。
- 输出：每 session 一个自包含冷层归档 + 写入热层索引。

### FR2 冷层归档（G2/G5）
- 内容寻址 object 池：唯一 unit 各存一份，entry 通过 ref 列表重建 message 序列。
- 保留 skeleton 以无损重建每个 stage 的语义结构。
- 按 session 分片，单元自包含。

### FR3 热层索引（G4）
- 关系/标量：entry/session/attempt 元数据（时间、model、token、status、endpoint、duration…）。
- 筛选索引 + message 正文全文索引（如 sqlite FTS5）。
- sseEvents 列式（parquet/duckdb），保 offsetMs 时序 + type 字典 + raw，本身即可 SQL 查询（keepalive 存在性、事件间隔分布）。
- 索引项指向冷层 object ref，供惰性解出原文。

### FR4 还原（G2）
- 按 session / entry / req 还原出语义等价的请求、响应、事件流。
- 提供校验模式：归档后立即重建并与源做**语义等价比对**（见 §5 无损保证）。

### FR5 从主库安全移除（G6）
- 仅当该 session 的归档校验通过后，才在一个事务内删除 `entries_v2` 及级联的 `entry_stages`/`req_msg`/`req_aux`（外键 `ON DELETE CASCADE`）。
- 支持 dry-run（只报将删除什么、预计回收多少）。
- 删除后可选 `VACUUM` 回收空间（注意需排他锁，见风险）。

## 5. 非功能需求

- **NFR1 无损保证**：归档流程对每个处理的 stage 做 `重建(skeleton, units) ≡语义 源`（canonical 比对：object key 排序、array 顺序保留）；不满足即中止该 session、不删除源。去重判等用 sha256 分桶 + 完整字节比对，杜绝碰撞误去重（PoC 实测碰撞 0）。
- **NFR2 性能**：归档为离线批处理，须能处理 GB 级库；去重表增量维护（避免 PoC 里 O(N²) 的重复序列化）。目标：单 session 归档在分钟级。
- **NFR3 可观测**：输出每 session 的压缩比、去重率、碰撞数、耗时；总账汇总。
- **NFR4 安全**：默认 dry-run；删除源需显式确认标志；与 copilot-api 写入并发时避免破坏在线库（见风险 R1）。
- **NFR5 幂等/可恢复**：归档中断可重跑；已归档 session 可识别、不重复归档。

## 6. 数据模型（概念级）

- **冷层**（每 session）：`object pool`（hash → 二进制 unit）+ `entry manifest`（entry → {stage → skeleton, message-ref 列表}）。整体睿智 zstd。
- **热层**（全局或分片）：`entries` 表（标量元数据 + 指向冷层的定位符）、`messages_fts`（全文）、`sse_events` 列式表。
- 关系：热层行 → 冷层 object ref → 惰性解压得原文。

> 具体容器格式（单文件 vs 目录、sqlite vs duckdb vs parquet 的取舍）由 plan 决定。

## 7. 关键架构决策摘要（PoC 依据，详见 exp/README.md）

| 决策 | 选择 | 依据 |
|---|---|---|
| 去重粒度 | message-level | 已达 99.8%，block 级边际收益极小 |
| 去重范围 | session 内 | 保 session 独立可移走（G5） |
| 去重方式 | 显式内容寻址（非靠 zstd 窗口） | 跨距重复 zstd 够不着；且需 object 级惰性解压 |
| zstd 定位 | 去重后局部熵编码，**同型聚簇为主** | 编码轴/窗口红利有限，聚簇最有效 |
| sseEvents | 列式二进制（非 JSON 无损压缩） | 保诊断时序 + 可 SQL 查询 |
| 无损级别 | 语义无损 | 库内 JSON 为二手重序列化，字节保真无意义 |

## 8. 验收标准

- AC1 对样本库归档后，抽样 session 还原结果与源**语义等价**（canonical 比对通过），碰撞数 0。
- AC2 归档 + 索引后，能不解压完成 §4 FR3 列举的筛选/全文/sse 诊断查询，并能据结果惰性解出指定 entry 原文。
- AC3 整体压缩比与 PoC 同量级（大库 ≥ 数十倍；随 session 重复度波动）。
- AC4 dry-run 准确预告删除范围与回收空间；实删在事务内完成、校验未过不删。
- AC5 单 session 归档耗时在分钟级（增量去重，无 O(N²) 退化）。

## 9. 可选 / 未决（不阻塞主线）

- **O1 全局共享字典**（可选，用户已定后置）：跨 session 样板（system-reminder / tool schema）红利。以只读 sidecar 字典形式获取，不破坏 session 独立性。收益待 rust 阶段实测再定是否纳入。
- O2 相似度排序（minhash/simhash 簇内排序）——聚簇精化，收益待测。
- O3 字段级结构分解（message 正文/结构分列）——可能过度设计，待测。
- O4 归档触发策略（手动 / 定时 / 库大小阈值）与保留窗口（近 N 天不归档）——待用户定默认。
- O5 是否 `VACUUM` 及其调度（需排他锁，影响在线服务）——待定。

## 10. 风险

- **R1 在线库并发**：copilot-api 运行时归档器读、删同一库，可能锁冲突或读到写入中数据。缓解：只归档「已完成且早于保留窗口」的 session；删除走短事务；必要时要求维护窗口。
- R2 大库内存：单 session 去重表与 object 池须流式/增量，避免峰值内存。
- R3 schema 漂移：`entries_v2` 已多次加列；归档器须对未知列鲁棒（透传进 skeleton），避免丢字段。
- R4 误删：删除是不可逆操作，必须 dry-run + 校验通过 + 显式确认三重闸门。
