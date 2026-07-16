# copilot-api-js history/archive 重写 — 架构交接提案

- 状态：**Draft**（待主会话/用户确认后升级为 Accepted）
- 作者：architect-advisor（架构顾问 agent）
- 日期：2026-07-16
- 上下文：Rust archiver（本仓库 `archiver/`）Phase 0–5 主体完成，AC1–AC5 已达标；TS 侧需配合重写 `history/history.archive` 模块以完成 G6（替换 TS 分层）。本文是交给实施者的架构决策与分阶段计划。
- 依据源码：`/home/xp/src/copilot-api-js/src/lib/history/`（全部文件）、本仓库 `docs/archiver/spec.md`（Accepted）、`docs/archiver/plan.md`（Accepted）、`exp/report/`（实测数据）

---

## 0. 核心问题回顾

| 指标 | 现状 | 根因 |
|---|---|---|
| `history.db` 体积 | 2 天 → 15–18 GB | Claude Code 每轮重发整段对话；单 entry 内 clientRequest/effectiveSource/upstream_request 三处各存完整 messages（99.8% 副本） |
| `archive.db` 体积 | 9.2 GB | TS 四段分层将热数据搬到此处但未压缩根因 |
| 已有 Rust archiver 证明 | 聚合压缩比 26.85×；单 session ≤67s/359MB RSS | message 级 CAS 去重是正确方案 |
| 已有 TS 分层问题 | 跨层 session 分裂（~24%）；v2 seal 被 16MB 窗口天花板限制；in-process 耦合写入路径 | 架构复杂度已失控 |

---

## 1. 目标架构（长期稳态）

```
┌─────────────────────────────────────────────────────────────────┐
│  copilot-api-js (在线进程)                                       │
│                                                                 │
│  [write path]  insertEntry/finalizeEntry                        │
│       │                                                         │
│       ▼                                                         │
│  history.db (HOT)                                               │
│    entries_v2 + entry_stages + req_msg/req_aux/msg_blob         │
│    (schema 不变；reaper 改为纯 count-based eviction)             │
│                                                                 │
│  [background]  无 tier-1/compact/seal 逻辑                      │
│                (全部下线)                                        │
└────────────────────────────────┬────────────────────────────────┘
                                 │ 离线、按需/定时触发
                                 ▼
┌─────────────────────────────────────────────────────────────────┐
│  rust archiver (独立进程)                                        │
│                                                                 │
│  读 HOT history.db (只读/冷却窗口外)                             │
│  + 一次性吸收遗留 archive.db / archive-t2-*.db                   │
│       │                                                         │
│       ▼                                                         │
│  冷单元 (per-session .db，CAS object pool + manifest)            │
│  审计 ledger                                                    │
│       │                                                         │
│       ▼                                                         │
│  四闸门删源 → history.db 瘦身 + VACUUM                           │
└─────────────────────────────────────────────────────────────────┘
```

**核心原则**：
- **写入路径零侵入**（N1 延续）：TS 在线写入逻辑保持不变，不做 write-path dedup。理由见 §11「不采纳方案」。
- **归档职责完全外移**：TS 进程不再做任何 HOT→cold 迁移/压缩/seal，只做 count-based reaper（安全阀）。
- **Rust archiver 是唯一归档权威**：时机、策略、生命周期全由它控制。

---

## 2. 即时止血（Phase A — TS 侧配置 + 代码下线）

**目标**：在不改 write path 的情况下，立即停止 TS 内置分层，为 Rust archiver 接管创造前提（FR6）。

### 2.1 配置层

将 `historynEnabled` 默认值改为 `false`（或引入新开关 `historyArchiveMode: "external" | "internal" | "disabled"`，默认 `"external"`）。

关键配置位于 `/home/xp/src/copilot-api-js/src/lib/state.ts`：
```
historynEnabled: true,         // ← 改为 false
historynHotDays: 3,
historynTier1SizeCap: 2 * 1024 * 1024 * 1024,
```

### 2.2 需下线的 TS 模块

| 模块 | 文件 | 下线方式 |
|---|---|---|
| HOT→TIER-1 迁移 | `sqlite/tier1-migrate.ts` | 不再被调用（已由 `historyArchiveEnabled` 门控） |
| TIER-1 列式 compact | `sqlite/tier1-compact.ts` | 同上 |
| TIER-2 seal | `sqlite/tier2-archive.ts` | 同上 |
| archive.db 管理 | `sqlite/archive-db.ts` | ATTACH 逻辑不再需要 |
| reaper 的 `migrateOverflowToTier1` 分支 | `sqlite/reaper.ts:88-97` | `isArchiveAttached` 返回 false → 回落到纯 DELETE eviction |
| `startHistoryBackfills` 内的 tier 启动代码 | `state.ts:282-289` | 被 `historyArchiveEnabled=false` 门控 |

**不下线**（保留）：
- `reaper.ts` 的 count-based eviction（`evictBucket`）：作为安全阀防止 Rust archiver 未运行时 HOT 无限膨胀。
- `reclaimStaleActiveRows`：活跃行回收与归档无关。
- 全部 backfill（usage-normalize、legacy-stage、search-index、response-preview、calibration、cache-write）：正常维护性迁移，与归档逻辑无关。
- write path（`write.ts`、`serialize.ts`、`entries.ts`）：完全不动。

### 2.3 可选清理（非阻塞）

- 把 `startTier1Compact()`、`startTier2Seal()`、`drainTier1Backlog()` 的 import + 调用注释/删除（dead code elimination）。
- 把 `TIER2_MANIFEST_DDL`、`TIER1_LOCATOR_DDL` 从 `schema.ts` 中标记为 deprecated（但不删除——archive.db 里已有这些表，删 DDL 不会删表）。
- `archive-db.ts` 的 `ensureArchiveAttachedToMain` 可改为 no-op 或移除对 main connection 的 ATTACH。

### 2.4 回滚策略

仅改配置开关 → 回滚 = 把 `historynEnabled` 改回 `true`，TS 分层自动恢复（幂等：会继续从上次 cursor 迁移）。**零风险**。

---

## 3. 目标数据模型

### 3.1 HOT（history.db）— 无变更

保持当前 schema（`entries_v2` + `entry_stages` + `req_msg`/`req_aux`/`msg_blob`/`response_sessions`）。写入路径不变。

**安全阀 reaper 调整建议**：
- `state.historySuccessLimit` / `state.historyFailureLimit` 是 count-based 上限。推荐保留但调高（如 20000→50000），给 Rust archiver 更宽裕的冷却窗口。
- 当 reaper evict 触发（= Rust archiver 长时间未运行），evict 的行确实会丢失（非 archive 模式下是 DELETE）。这是有意的安全阀行为——用户已接受在极端情况下的有损降级（优于磁盘撑爆 OOM）。

### 3.2 冷单元 — Rust archiver 产出

每 session 一个 SQLite 文件（`cold-<session_id>.db`），内部表：
- `cold_meta` — 元数据（format_version, session_id, created_at, ...）
- `object_block` — zstd 分块的 CAS 对象池
- `object_index` — hash → block_id/offset/length
- `manifest_entry` — 轻量标量索引
- `manifest_block` — entry 结构的 msgpack+zstd 分块
- `sse_block` / `sse_locator` — SSE 事件列式
- `sse_type_dict` — 事件类型字典

详见 `docs/archiver/plan.md` §5.1。

### 3.3 审计 ledger

全局 SQLite（`ledger.db`）：
- `session_state(session_id PK, state TEXT, cold_unit_path, bytes, verify_result, deleted_at, ...)`
- 状态机：`archiving → archived-not-deleted → deleted`

---

## 4. 写路径去重 vs 异步归档 — 决策

**决策：异步归档（Rust archiver），不做写路径去重。**

### 理由

| 维度 | 写路径去重 | 异步归档（选定） |
|---|---|---|
| HOT 常态体积 | 小（去重后仅存唯一 messages） | 大（2天15GB，依赖 archiver 定期清理） |
| TS 改动量 | **巨大**（重写 serialize/write/read 全链路 + 新 schema + 迁移） | **极小**（关配置开关 + 删 dead code） |
| 风险 | 极高（在线热路径改动，影响所有请求） | 极低（离线进程，错了不影响服务） |
| 已验证程度 | 零（纯设想） | 高（Rust archiver Phase 0–5 完成，26.85× 实测） |
| 解决根因 | 是（从源头阻止副本生成） | 否（事后清理，但在合理窗口内） |
| 复杂度迁移 | 写入路径变复杂 | 写入路径保持简单 |

**关键考量**：15GB/2天 看起来吓人，但 Rust archiver 以 ≤67s/session 的速度处理，每天跑一次 cron（或每 hotDays=3 跑一次）即可把 HOT 维持在 3 天数据量以内。对于 31GB 内存的开发机，3 天数据 ~22GB 是可接受的（可配合 reaper count 上限进一步兜底）。

**record-not-adopted**：写路径去重方案（在 `serialize.ts` 引入 `msg_cas` 表做 content-addressed write）——不采纳，理由：改动面巨大（write + read + search + entry-view 全链路）、风险高、已有可工作的离线方案、且离线方案还额外提供了遗留数据吸收能力。若未来 HOT 膨胀速度进一步加剧（如日增 50GB+），可重新评估此方案。

---

## 5. 会话 DAG 与 session 模型

### 5.1 会话结构事实（已验证）

- 会话是**分叉 DAG**，非线性链（`exp/report/fork-structure-findings.md`）。
- 真实结构性分叉率 9%–26%（剥离 cache_control 漂移后）。
- CAS 比线性前缀 diff 少存 3–27×。

### 5.2 session 在 TS 侧的定义

- `session_id` 由客户端 header `x-session-id` 决定（`sessions.ts::getSessionIdFromHeaders`）。
- 一个 session = 同一 `session_id` 下的全部 entry，按 `started_at` 排序。
- `response_sessions` 映射 `response_id → session_id`（会话续接用途）。

### 5.3 对 Rust archiver 的含义

- 归档以 session 为原子单位（FR3/G5）。
- 跨 HOT/TIER-1 分裂的 session（~24%）由 `merge.rs` 合并后再归档。
- 归档后 `response_sessions` 中指向已归档 session 的行被清理（Phase 3 `delete.rs` 已实现）。

### 5.4 TS 侧需配合

无。TS 的 session 模型不变，`getCurrentSession`/`getSessionEntries` 正常工作于 HOT 中的存活 session。已归档 session 在 HOT 中被删除后，自然从 API 列表消失（符合 D2：不提供在线读回）。

---

## 6. SSE / 诊断数据无损性

### 6.1 TS 侧写入的诊断数据

`entry_stages` 中的 `sse_events` stage 保存了：
- 每个 SSE 事件的 `offsetMs`（相对 started_at）
- `type`（event type）
- `raw`（上游原始帧字节）
- keepalive 心跳（存在与时刻）

### 6.2 Rust archiver 的保留策略（已实现）

- SSE 走列式编码：`sse_block`（offsetMs + type_id + raw obj_id）+ `sse_type_dict`。
- `raw` 去重进 object pool（`kind="sse_raw"`），keepalive 帧高度重复，近乎免费去重。
- `offsetMs` 时序完整保留（G3）。

### 6.3 TS 侧需配合

无。SSE 写入路径不变（`serialize.ts::extractStagePayloads` 正常产出 `sse_events` stage）。

---

## 7. 生命周期管理

### 7.1 新的生命周期模型

```
entry 写入 → HOT (history.db)
                │
                ├── 活跃中: pending/executing/streaming
                │           (reaper 不碰)
                │
                ├── 终态: completed/failed/aborted/interrupted
                │         (reaper count 上限兜底；Rust archiver 冷却选择)
                │
                ├── Rust archiver 选中 → 冷却窗口外 + 无活动 session
                │         archiving → archived-not-deleted → deleted
                │
                └── pinned: 永不 evict/归档
```

### 7.2 冷却谓词（Rust archiver 侧，`session_select.rs`）

- `MAX(started_at) < now - hotDays` 且 session 内无活跃 entry。
- 排除 pinned entry 所在的 session。
- 排除跨层分裂 session（Phase 3 的共享不变量——交给 merge 处理）。

### 7.3 TS 侧调整

- Reaper 的 `historyArchiveEnabled` 检查决定行为：
  - `true`（旧模式）：overflow → 迁移到 archive.db。
  - `false`（新模式）：overflow → DELETE evict（安全阀）。
- 建议：**保持 reaper 为纯安全阀**，其 count limit 应高于 Rust archiver 通常能覆盖的量（如 50000），让 Rust archiver 做精细的 session-atomic 归档，reaper 只在极端情况（archiver 长时间未跑）兜底。

---

## 8. 并发与锁

### 8.1 Rust archiver 与 TS 进程的并发模型

| 操作 | 锁模型 | 安全保障 |
|---|---|---|
| Archiver 读 HOT | WAL 读取（不阻塞 TS 写入） | 只碰冷却窗口外的冻结 session |
| Archiver 删 HOT entry | 短事务 EXCLUSIVE（单 session 粒度） | 分批短事务；不拖住 WAL checkpoint |
| Archiver VACUUM | 排他锁（整库） | 建议维护窗口执行；增量回收(`PRAGMA incremental_vacuum`)为默认 |
| TS 写入 | WAL 模式下正常写 | 与 archiver 读不冲突；删除事务极短 |

### 8.2 前置条件（FR6）

Rust archiver 运行时，TS 侧分层**必须已禁用**（`historynEnabled=false`）。否则：
- reaper 的 `migrateOverflowToTier1` 会竞态移动 entry → archiver 读到不完整 session。
- tier1-compact/tier2-seal 会改变遗留文件结构 → archiver 的 seal reader 踩到变化中的文件。

**强制机制建议**：Rust archiver 启动时读 `history_meta` 表检查是否有 TS 分层活跃标记（如 `tier1_last_run` 时间戳）；若太近（< archiver 运行间隔），发出警告或拒绝执行。

### 8.3 `fs2` 进程锁

Rust archiver 使用 `fs2` 对 `history.db.archiver.lock` 做建议锁，防止多实例同跑。

---

## 9. 迁移与回滚

### 9.1 迁移路径

```
Phase A (即时): 关闭 TS 分层 → Rust archiver 可安全运行
Phase B (一次性): Rust archiver `archive-legacy` 吸收现有 archive.db + archive-t2-*.db
Phase C (常态): Rust archiver 按 cron/手动定期归档 HOT
```

### 9.2 Phase A 迁移步骤

1. 配置 `historynEnabled: false`（或 `historyArchiveMode: "external"`）。
2. 重启 copilot-api。
3. 验证：reaper tick 日志显示 `evicted`（非 `moved`）；无 `[history/archive]` 日志。

### 9.3 Phase B 遗留吸收

```bash
archiver archive-legacy \
  --hot-db ~/.local/share/copilot-api/history.db \
  --tier1-db ~/.local/share/copilot-api/archive.db \
  --tier2-dir ~/.local/share/copilot-api/ \
  --output-dir ~/.local/share/copilot-api/cold/ \
  --confirm
```

已实现（Phase 4 + Phase 5 Block A/B/C）。吸收后：
- 遗留 `archive.db` 中已重归档行被删除，VACUUM 瘦身。
- `archive-t2-*.db` 文件被删除。
- 跨层分裂 session 被合并为完整冷单元。

### 9.4 Phase C 常态归档

```bash
archiver archive \
  --db ~/.local/share/copilot-api/history.db \
  --output-dir ~/.local/share/copilot-api/cold/ \
  --hot-days 3 \
  --confirm
```

可由 cron/systemd timer 触发。

### 9.5 回滚

- **Phase A 回滚**：改回 `historynEnabled: true`，TS 分层自动恢复。无数据丢失（archiver 只对已归档+校验通过的 session 删源）。
- **Phase B 回滚**：遗留文件已被吸收+删除，但冷单元存在。若需回到 TS 分层，需把冷单元内容反向导出回 archive.db 格式（当前不做工具，因回滚概率极低且 D2 已接受归档数据不在线可见）。
- **Phase C 回滚**：停止 cron。已归档 session 保持在冷单元中，新 session 继续写 HOT。

---

## 10. API 兼容性

### 10.1 受影响 API

| API | 影响 | 处理 |
|---|---|---|
| `GET /history/api/entries` | 已归档 session 不再出现 | **符合 D2**（用户已接受） |
| `GET /history/api/sessions` | 同上 | 符合 D2 |
| `GET /history/api/entry/:id` | 已归档 entry 返回 404 | 符合 D2 |
| `POST /history/api/archive-cooldown` | 不再触发 TS 分层；可改为触发 Rust archiver | 见下 |
| `GET /history/api/stats` | 统计不含已归档数据 | 可选：stats 里加 `archived_sessions` 字段（从 ledger 读） |
| `DELETE /history/api/entries` | 正常工作于 HOT 中的 entry | 无影响 |
| `POST /history/api/pin/:id` | pinned entry 不被归档 | 无影响（archiver 尊重 `pinned=1`） |
| WebSocket `history.*` 事件 | 只广播 HOT 中的 entry 变化 | 无影响 |

### 10.2 `archive-cooldown` endpoint 改造建议

现有 `runArchiveCooldownNow()` 调用 `drainTier1Backlog`。新模式下，可选方案：
1. **No-op**（最简）：返回 `{cooledDown: 0, mode: "external"}`，提示用户跑 `archiver` CLI。
2. **Proxy to archiver**：spawn `archiver archive --hot-days 0 --confirm` 子进程。

建议选方案 1（最简、无额外依赖），除非用户明确需要 API 触发。

---

## 11. 不采纳方案汇总

| 方案 | 理由 |
|---|---|
| **写路径 CAS 去重**（在 serialize.ts 引入 msg_cas 表） | 改动面巨大（write+read+search 全链路）；风险高；已有可工作的离线方案；离线方案额外提供遗留吸收能力 |
| **保留 TS 分层 + Rust archiver 并行** | 双写竞态；分裂 session 问题无法解决；复杂度翻倍 |
| **TS 内置分层改用大窗口 zstd（windowLog=27）** | 只解决压缩比不解决架构问题（in-process 耦合、session 分裂、内存）；对 Rust archiver 仍差 ~2×；不解决遗留吸收 |
| **增量/流式在线归档（TS 侧边写边压缩）** | N5 已定不做实时归档；在线压缩占用服务进程 CPU/内存；内存风险(OOM 历史) |
| **跨 session 全局 CAS** | 破坏 G5（session 独立可移走）；实现复杂度高；跨 session 样板红利由可选全局字典(O1)获取 |
| **默认全量 VACUUM** | 需整库排他重写 + 临时空间 ≥ 源库大小（16GB → 需 16GB 空闲盘）；增量回收(`incremental_vacuum`)无此风险 |

---

## 12. 可观测性

### 12.1 Rust archiver 侧（已实现/进行中）

- 每 session：压缩比、去重率、碰撞数、耗时、内存峰值（`tracing` 结构化日志）。
- 总账：审计 ledger + 全局状态机。
- CLI `status` 子命令：HOT 统计 + 冷单元概览。

### 12.2 TS 侧（建议新增）

- 在 reaper tick 日志中输出当前 HOT 条目数 + 文件大小（已有 `consola.info`）。
- `GET /history/api/stats` 新增字段：
  - `archiveMode: "external" | "internal" | "disabled"`
  - `archivedSessions: number`（可选，从 ledger.db 读——需 Rust archiver 暴露一个轻量查询接口或 TS 直接读 ledger SQLite）

---

## 13. 测试与验收

### 13.1 TS 侧测试（Phase A）

- **单元测试**：验证 `historynEnabled=false` 时 `startHistoryBackfills` 不触发任何 tier 逻辑。
- **集成测试**：启动 copilot-api，确认 reaper 走 DELETE eviction 路径（非 migrate-to-tier1）。
- **回归测试**：write path（`insertCompletedEntry`、`upsertHeadRow`）行为不变。
- **配置回滚测试**：改回 `historynEnabled=true` 后 TS 分层正常恢复。

### 13.2 Rust archiver 验收（已完成/收尾中）

| AC | 描述 | 状态 |
|---|---|---|
| AC1 | 抽样 session 归档后语义等价，碰撞数 0 | ✅ |
| AC2 | 整体压缩比 ≥ 20× | ✅ 26.85× |
| AC3 | dry-run 准确；事务删除；VACUUM 后变小 | ✅ |
| AC4 | 四闸门 + ledger 中断重入 | ⚠️ 幂等窗口修复中 |
| AC5 | 单 session ≤5min / ≤4GB | ✅ ≤67s / 359MB |
| AC6 | 完整性校验命令 | 🔄 进行中 |
| AC7 | 遗留吸收端到端 | ⚠️ CLI 已接，待终验 |

### 13.3 端到端验收（Phase A + B + C 全链路）

1. 启动 copilot-api（`historynEnabled=false`），正常使用产生 history。
2. 运行 `archiver archive --dry-run` 确认选择正确的 session。
3. 运行 `archiver archive --confirm` 归档 + 删源。
4. 验证 `history.db` 文件大小下降。
5. 验证 copilot-api API 正常（已归档 session 不再列出，新请求正常写入）。
6. 运行 `archiver verify-integrity <cold-unit>` 验证冷单元完整性。

---

## 14. 分阶段实施计划

| 阶段 | 范围 | 人/角色 | 依赖 | 风险 |
|---|---|---|---|---|
| **A1 — 配置切换** | 改 `historynEnabled` 默认值 + 文档 | TS 侧实施者 | 无 | 极低（一行配置） |
| **A2 — Dead code 清理** | 删除/注释 tier1-migrate/compact/seal 的调用 | TS 侧实施者 | A1 | 低（门控已保证不执行，清理只是卫生） |
| **A3 — Reaper 调优** | 调高 count limit；验证纯 DELETE 路径 | TS 侧实施者 | A1 | 低 |
| **B — 遗留吸收** | 运行 `archiver archive-legacy` | 运维/用户 | Rust archiver AC7 终验 | 中（一次性操作，4 闸门保护） |
| **C — 常态归档** | 配置 cron/timer | 运维/用户 | A1 + Rust archiver AC4/AC6 收尾 | 低 |
| **D — API 适配（可选）** | `archive-cooldown` no-op + `stats` 新增字段 | TS 侧实施者 | A1 | 低 |
| **E — 完整 dead code 移除（可选）** | 删除 tier1-migrate.ts / tier1-compact.ts / tier2-archive.ts / archive-db.ts 文件 | TS 侧实施者 | A1 + B 完成（确认不再需要回退到 TS 分层） | 中（不可逆；建议在 B 成功运行一段时间后再执行） |

---

## 15. 待用户/主会话确认的决策点

1. **Phase A1 的实现方式**：改 `historynEnabled` 默认值 vs 引入新枚举 `historyArchiveMode`？
   - 推荐：直接改默认值（最简），后续如需更精细控制再引入枚举。
2. **Reaper count limit 调高到多少**？当前 `historySuccessLimit`/`historyFailureLimit` 的生效值是什么（需检查 config.yaml）？
3. **`archive-cooldown` API 是 no-op 还是 proxy**？推荐 no-op。
4. **Phase E（完整删文件）的时机**：遗留吸收成功运行多久后才删除 TS 分层代码？建议 ≥ 1 周。
5. **cron 频率**：每天？每 `hotDays`？事件触发（如磁盘用量超阈值）？

---

## 附录 A：关键文件路径速查

### copilot-api-js (TS 侧)

| 文件 | 职责 |
|---|---|
| `src/lib/history/state.ts` | history 初始化 + 分层启动入口 |
| `src/lib/history/sqlite/reaper.ts` | 定时 eviction/migration |
| `src/lib/history/sqlite/tier1-migrate.ts` | HOT→TIER-1 迁移 |
| `src/lib/history/sqlite/tier1-compact.ts` | TIER-1 列式 compact |
| `src/lib/history/sqlite/tier2-archive.ts` | TIER-2 seal |
| `src/lib/history/sqlite/archive-db.ts` | archive.db 管理 |
| `src/lib/history/sqlite/write.ts` | 写入路径（**不动**） |
| `src/lib/history/sqlite/serialize.ts` | 序列化（**不动**） |
| `src/lib/history/sqlite/schema.ts` | DDL（**不动**） |
| `src/lib/state.ts` | 全局配置（`historynEnabled` 等） |

### zip-copilot-api (Rust archiver)

| 路径 | 职责 |
|---|---|
| `archiver/src/cli.rs` | CLI 入口（archive / archive-legacy / dry-run / verify / status） |
| `archiver/src/session_select.rs` | 冷却谓词 + session 选择 |
| `archiver/src/coldunit/writer.rs` | 冷单元写入 |
| `archiver/src/coldunit/reader.rs` | 冷单元读取（流式） |
| `archiver/src/verify.rs` | 强制校验闸门 |
| `archiver/src/delete.rs` | 四闸门删源 |
| `archiver/src/merge.rs` | 跨层分裂 session 合并 |
| `archiver/src/db/seal_reader.rs` | 遗留 seal v1/v2 读适配 |
| `archiver/src/ledger.rs` | 审计 ledger + 状态机 |

---

## 附录 B：配置参考

```yaml
# ~/.local/share/copilot-api/config.yaml
history:
  # 新模式：关闭 TS 内置分层
  archiveEnabled: false   # 或新增 archiveMode: external
  
  # 安全阀 reaper (保留)
  successLimit: 50000     # 建议调高
  failureLimit: 10000
  reaperInterval: 60000   # ms

  # Rust archiver 配置 (archiver CLI 自己读，TS 侧无需知道)
  # hotDays: 3
  # outputDir: ~/.local/share/copilot-api/cold/
```
