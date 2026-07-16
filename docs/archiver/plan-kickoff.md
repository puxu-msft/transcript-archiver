# Kick-off 提示词 — copilot-api history.db 归档压缩器（rust 实施）

供另开会话 / 派给 subagent（如 `gpt-souls:implementer`）时直接复制使用。每个 Phase 一份提示词；Phase 0/1/2 建议串行（同一会话延续或依次派发），Phase 3/4 完成 Phase 2 后可分别派给两个独立 subagent 并行执行，Phase 5 等两者都完成后再串行收尾。

> 编排说明（写给主会话自己，非提示词内容）：由谁执行（本会话 inline / 新会话 / subagent）是主会话的编排决策，以下提示词按「假设执行者拿到一个干净上下文」的方式撰写，可原样复制给任意执行主体。

---

## 通用背景（每份提示词都应包含，以下为可直接复制的背景块）

```
项目：zip-copilot-api 归档压缩器（rust CLI，独立于 copilot-api-js 运行）。

必读文档（按顺序）：
1. /home/xp/src/zip-copilot-api/docs/archiver/spec.md —— 已定稿（Accepted）规格，回答 what/why，是最高权威。
2. /home/xp/src/zip-copilot-api/docs/archiver/spec-review-disposition.md —— 评审处置记录，解释部分决策的来龙去脉。
3. /home/xp/src/zip-copilot-api/docs/archiver/plan.md —— 本次实施计划（how），你正在执行其中一个 Phase。
4. /home/xp/src/zip-copilot-api/exp/report/head2head-findings.md 与 fork-structure-findings.md —— 压缩核选型的实测依据。
5. /home/xp/src/zip-copilot-api/exp/analyze.py / head2head.py / fork_structure.py / probe_msgblob.py —— Python PoC，口径可借鉴（不是权威实现，是量化验证脚本）。
6. 上游权威源码 /home/xp/src/copilot-api-js/src/lib/history/（尤其 sqlite/schema.ts、sqlite/serialize.ts、sqlite/tier2-archive.ts、sqlite/tier1-migrate.ts、sqlite/tier1-compact.ts、sqlite/write.ts、normalize-message.ts）—— rust 要读它的库/格式时以此为准，不要凭空猜测 schema 或算法。

硬约束（贯穿全部 Phase，不可违反）：
- 语言 Rust，独立 CLI，离线运行，完整替换 TS 内置分层（不是并行/插件）。
- 压缩核 = 显式 message 级内容寻址去重（sha256 + 完整字节比对判等），不是列式+LDM。
- 语义无损：允许 JSON→二进制往返的类型等价（如 1.0/1 边界、key 重排、array 顺序保留），不做 Unicode/文本归一化。
- 内存严格受限：所有涉及大数据的步骤必须流式/增量/内存有界（部署机内存有限，本项目历史多次 OOM）。
- 无损校验强制、不可关闭：任何删除源数据的操作前必须先过 canonical 比对校验。
- 删除是危险操作：只在拷贝/fixture 上测试删除路径，绝不对真实 history.db 跑删除测试；任何 rm/DROP/DELETE 语句涉及真实数据文件时，先跟用户确认。
- TDD：先写失败测试，再实现，测试转绿。测试要覆盖 plan.md 对应 Phase 章节里列出的每一条 TDD 步骤，不要自行减项。
- 严禁凭记忆锁定 crate 版本号，用 cargo add 拉取最新稳定版。
- 完成 Phase 后：更新 plan.md 对应 Phase 的状态（若 plan.md 有状态字段则勾选/标注完成），commit 时用 Conventional Commits 格式（如 feat(archiver): phase 1 hot entry parsing + lossless roundtrip）。
- 若在执行中发现 plan.md 或 spec.md 有遗漏/矛盾/需要新架构决策的情况，停下来向主会话报告，不要自行扩大或缩小范围。
```

---

## Phase 0 kick-off：Crate 脚手架 + 只读探测 CLI

```
[通用背景块，见上]

本次任务：执行 plan.md §3「Phase 0」。

具体交付：
1. 在 /home/xp/src/zip-copilot-api/archiver/ 下用 `cargo init --lib`（或 lib+bin 双 target）建立 crate，Cargo.toml 按 plan.md §1 的依赖清单用 `cargo add` 逐个拉取最新稳定版（不要手写版本号）。
2. 实现 src/db/connection.rs（只读 rusqlite 连接封装）+ src/cli.rs 的 `status` 子命令 + src/main.rs 入口。
3. 写一次性、不进 crate 的 fixture 抽取脚本（Python 或 shell + sqlite3 CLI 均可），从以下真实文件只读抽取小型 fixture：
   - ~/.local/share/copilot-api/history.db → tests/fixtures/hot_small.db（2-3 个中小 session，含至少一个 legacy 无 stage 行的 entry）
   - ~/.local/share/copilot-api/archive.db → tests/fixtures/tier1_small.db（若存在未 compact 的 tier-1 session）
   - ~/.local/share/copilot-api/archive-t2-*.db（3 个真实文件）→ tests/golden/ 直接只读拷贝
   - ~/.local/share/copilot-api/archive-000{1..7}.db（v1 遗留格式真实实例）→ tests/golden/ 直接只读拷贝
   所有抽取脚本必须用 `mode=ro` URI 打开源库，不做任何写操作。抽取后请再三确认没有修改任何源文件（可用 mtime/hash 核对）。
4. 先写失败测试 tests/scaffold_test.rs，再实现让它转绿；补损坏文件/不存在文件的错误处理测试。

验收：cargo test 全绿；CLI 能对 fixture 跑通 status；源库文件未被修改（这是本任务最需要小心的一点，涉及真实数据文件的只读操作，宁可多确认几遍）。

完成后向主会话汇报：fixture 文件清单（路径+大小）、CLI 用法、任何遇到的 schema 版本差异（R3 schema 漂移）。
```

---

## Phase 1 kick-off：HOT + legacy 解析 → Entry 模型 + 无损往返验证

```
[通用背景块，见上]

前置：Phase 0 已完成，tests/fixtures/hot_small.db 等已就绪。

本次任务：执行 plan.md §4「Phase 1」。

具体交付：
1. src/db/hot.rs：读 entry_stages（含 request_group 透明展开，镜像 copilot-api-js serialize.ts 的 isRequestGroupStage/REQUEST_GROUP_STAGES 逻辑）+ legacy head blob_gz（无 stage 行时）+ req_aux（4 facet）。
2. src/model/entry.rs + src/model/message.rs：定义 Entry/StagePayload 等内部表示，未识别字段一律透传进 extra 字段，不硬编码丢弃任何列。
3. src/normalize.rs：先只做 JSON canonicalize（用 serde_json::Value 天然的 BTreeMap 排序 + array 顺序保留特性，不必手写 canon 函数）。
4. src/verify.rs：先写最小版——两个 serde_json::Value 的 canonical 比较。
5. 严格按 TDD：先写 tests/hot_roundtrip_test.rs（对 fixture 每个 entry 做「解析→再序列化」vs「原始 blob 直接解析」的 canonical 比较），此时必然失败，再实现到转绿。
6. 边界 fixture 测试：tests/fixtures/edge_cases.json（大整数、-0、组合 Unicode NFC/NFD），断言往返后类型/形式保持不变、不做归一化。
7. **关键 spike**：写 tests/msgpack_numeric_spike_test.rs，验证 rmp-serde 对 serde_json::Value 的 transcode 在数值边界上是否保真（1 vs 1.0、超大整数）。若发现精度退化，必须在本阶段内确定缓解方案（例如换用 rmpv 手工控制 int 变体，或大整数走字符串包装）并记录结论，不要把已知 bug 带进 Phase 2。

验收：cargo test 全绿；边界 fixture 全部通过；spike 结论明确（无问题，或已给出缓解方案）。

完成后向主会话汇报：spike 结论（是否需要缓解方案）、Entry 模型的字段设计要点、任何在真实 fixture 里发现的 schema 意外（未预料到的字段/stage 类型）。
```

---

## Phase 2 kick-off：去重核 + 冷单元格式（核心，建议不再拆分给多个 subagent）

```
[通用背景块，见上]

前置：Phase 1 已完成，Entry 模型与数值 transcode 结论已就绪。

本次任务：执行 plan.md §5「Phase 2」，这是全项目最核心、内部耦合最紧的一个 Phase，请一次性完整执行，不要中途把子任务拆给另一个 subagent（模块间强耦合，拆分返工成本高于收益）。

具体交付（严格按 plan.md §5 的 TDD 步骤顺序，每步先写测试再实现）：
1. src/dedup/hasher.rs — sha256 分桶 + 完整字节比对判等。
2. src/normalize.rs — 补齐易失标记（cache_control/ephemeral，沿用 copilot-api-js normalize-message.ts 的 VOLATILE_KEYS 键集合）剥离，但做成**无损**版本：剥离出的 (json_pointer_path, value) 记入 overlay，不丢弃，可无损贴回。
3. src/dedup/object_pool.rs — 增量去重表（O(1) 插入/查找，不要 O(N²)退化）。
4. src/coldunit/{format,writer,reader,blocks}.rs — 按 plan.md §5.1 的容器设计（SQLite 单文件/session，object_block 分块 8MB 阈值默认值、object_index 索引、manifest_entry/stage/ref、sse_type_dict/sse_event）实现写入与读取。
5. src/sse.rs — sse 事件列式编解码（offsetMs + type 字典 + raw，raw 走同一套 object pool，除非小于内联阈值）。
6. src/verify.rs — 升级为「冷单元重建 vs 源」的完整 canonical 比较。

内存策略必须落实：object pool 元数据不常驻大对象内容；object_block 缓冲有界（默认 8MB）；解压侧用 zstd 流式 Decoder + 显式最大输出尺寸守卫。写一个 tests/blocks_bounded_memory_test.rs 用 /proc/self/status 的 VmHWM 采样做回归护栏。

阶段收尾（必须做，不要跳过）：
- 对真实 exp/ 采样 top-3 session（1a1428a4/e6ffc6de/aca9db5c，与 head2head-findings.md 表格一致；只读访问 ~/.local/share/copilot-api/history.db 或其安全拷贝）跑一次真实集成测试，产出实际压缩比数字，核对是否 ≥ 20×（AC2）。
- 对同一批大 session 做一次 AC5 基准（单 session ≤5 分钟；组合 MemAvailable、cgroup v2 余量和 PSI，运行期间不得进入 critical 压力；RSS 仅记录），保存结果。
- 对 object_block 阈值做 4MB/8MB/16MB 三档敏感性粗测，把结论和最终选定阈值记入代码注释。
- 冻结 Phase 2 出口接口：coldunit::writer::write_cold_unit / coldunit::reader::read_cold_unit 的函数签名，以及 LedgerRecord 结构体定义（哪怕 Phase 5 才真正实现存储）——这是 Phase 3/4 并行开工的前提，请明确在汇报里给出这两个签名/类型定义的最终形态。

验收：cargo test 全绿；AC1（含边界 fixture）、AC2（真实压缩比数字）达标；出口接口已冻结并汇报。

完成后向主会话汇报：真实压缩比数字、AC5 基准结果、阈值敏感性结论、冻结的接口签名（供后续两个 Phase 3/4 subagent 直接参照）。
```

---

## Phase 3 kick-off：强制校验闸门 + 删源四闸门 + GC + VACUUM（危险操作，只对拷贝测试）

```
[通用背景块，见上]

前置：Phase 2 已完成并冻结接口（coldunit::writer/reader 签名、LedgerRecord 类型）。本 Phase 可与 Phase 4 并行执行（互不依赖，仅共同依赖 Phase 2）。

本次任务：执行 plan.md §6「Phase 3」。

**安全红线（务必遵守）**：所有删除相关测试只对 tests/fixtures 里的拷贝跑，绝不对 ~/.local/share/copilot-api/history.db 等真实文件执行任何 DELETE/DROP/VACUUM。如需真实数据验证 dry-run 之类的只读操作，可以对真实文件跑，但任何写/删操作前必须先复制到临时目录。

具体交付（严格按 plan.md §6 的 TDD 步骤）：
1. src/session_select.rs — 冷却谓词 + session-atomic 批选择，镜像 copilot-api-js tier1-migrate.ts 的 coldSessionAtomicIds 语义。**关键不变量（blocker，务必实现）**：session 选择域**必须排除任何在 TIER-1（archive.db 的 entries_v2/tier1_locator）或 TIER-2（archive-t2-*.db）仍有该 session_id 记录的分裂 session**（约 24% session 属此类），用一次 NOT EXISTS 跨库查询排除，把它们完全让渡给 Phase 4 的合并管线。否则：Phase 3 会把分裂 session 的 HOT 半部当「完整 session」选中，canonical 校验只验这半必然通过，然后不可逆删除 HOT 源，导致该 session 永久不完整（静默数据损坏，违反 G5/FR7）。必须写 tests/session_select_exclude_split_test.rs 断言分裂 session 不被选中。
2. src/verify.rs — 升级为「删除前必过」的强制闸门，不提供绕过开关（连测试模式都不应该有一个「跳过校验」的后门）。
3. src/delete.rs — 四闸门删除流水线：dry-run → 强制校验 → 显式确认 → 冷单元已落持久存储，事务内级联删除 entries_v2、msg_blob 孤儿 GC（复用 GC_ORPHAN_MSG_BLOB_SQL 同款 SQL 语义）、response_sessions 孤儿清理（本计划已决定「直接清理」而非「记录不清理」，若有异议在汇报里提出）、PRAGMA wal_checkpoint(TRUNCATE)、空间回收。**空间回收默认用增量**（PRAGMA incremental_vacuum，HOT 库已启用 auto_vacuum=INCREMENTAL，见 connection.ts:64，无需整库排他重写、开销小）;全量 VACUUM 仅作运维手动兜底子命令,执行前须做磁盘余量前置检查（剩余 ≥ 源库 × 1.2 才允许,否则报错——真实库 16GB,全量 VACUUM 需约等大小临时空间）。
4. 按 plan.md 列出的测试逐一实现：session_select_test / session_select_exclude_split_test / dry_run_test / verify_gate_test / delete_pipeline_test（核心，对拷贝跑完整流水线）/ vacuum_lock_test（非条件性最小版：第二连接持写锁时删除/回收须报错而非静默继续）。
5. delete_pipeline_test 必须覆盖「三种半途状态」（只 dry-run；校验通过但未确认；确认了但冷单元未完全落盘）下真实数据都还在的断言。流水线顺序：select → 写冷单元（含内部校验）→ 强制 verify 闸门（冷单元已存在才能校验）→ 显式确认 → 删除。

内存/事务策略：按 session 分批短事务，不要长事务拖住 WAL checkpoint。

验收：AC3（dry-run 准确、含 msg_blob 孤儿估算；事务内删除；VACUUM 后变小）、AC4 的「四闸门齐备」部分（ledger 重入部分留给 Phase 5）。

完成后向主会话汇报：四闸门的具体触发条件设计、response_sessions 处置的最终实现方式、任何在真实 fixture 上发现的意外（如级联删除范围与预期不符）。
```

---

## Phase 4 kick-off：遗留三层吸收（TIER-1/TIER-2 seal 读适配 + session 合并）

```
[通用背景块，见上]

前置：Phase 2 已完成并冻结接口。本 Phase 可与 Phase 3 并行执行（互不依赖，仅共同依赖 Phase 2）。**协调约束**：Phase 3 的 session 选择已被约定排除所有「在 TIER-1/TIER-2 有残留的分裂 session」，把它们让渡给你（Phase 4）的合并管线——即跨层分裂 session 由本 Phase 独占负责合并归档，Phase 3 只处理仅存于 HOT 的完整 session。

本次任务：执行 plan.md §7「Phase 4」。

关键提醒：TIER-1 并非总是「同 HOT schema 直读」——copilot-api-js 的 tier1-compact.ts 会把 tier-1 session 的 heavy entry_stages 进一步搬到独立列式 seal 文件 archive-t1-<session>.db（与 tier-2 同一套 sealed_column/sealed_meta 格式），并在 archive.db 落一张 tier1_locator 表做定位。请先读 tier1-compact.ts、tier1-migrate.ts、tier2-archive.ts、archive-db.ts 确认这个分支逻辑，不要假设 TIER-1 只有「直读」一条路径。

具体交付：
1. src/db/tier1.rs — TIER-1 直读分支（复用 Phase 1 的 HOT 读逻辑，schema 相同，不要重复实现）+ tier1_locator 分支判断。
2. src/db/seal_reader.rs — TIER-1/TIER-2 共用的列式 seal 读适配层，需同时支持 v1（100-entry chunk，sealed_chunk 表）与 v2（columnar，sealed_column/sealed_meta 表）两种真实格式。
3. src/merge.rs — 跨 HOT/TIER-1 分裂 session 合并，合并发生在去重之前（不要先分别去重两半再拼接，那样会丢失跨边界去重机会）。
4. 用 Phase 0 抽取的真实 golden fixture（tests/golden/archive-t2-*.db 为 v2、tests/golden/archive-000{1..7}.db 为 v1）做 golden 测试。v2 若无法与 HOT 侧数据强比对（HOT 侧已被 TS 级联删除），退化为「结构完整、类型正确、无 panic + 人工抽查」的弱校验，并在代码注释/汇报里明确记录这一限制（呼应 spec R5 与 head2head-findings 的已知方法学局限）。
5. tests/session_merge_test.rs — 构造人为分裂 session fixture，断言合并后 entry 集合=并集、无重无漏、经去重管线产出的冷单元回读语义正确。
6. 吸收后回收：断言原遗留文件在校验通过后可复用 Phase 3 同一套四闸门回收（不要另起一套删除逻辑）。

内存策略：seal 读适配层解压时**注意上游 TS 的 zstdDecompressSync 其实是把整列一次性解压进 Buffer（非流式）**——你要做真正的改进：用 zstd::stream::Decoder 增量读取，边解压边扫 NDJSON 行边界，定位到目标行即提前 break，不缓冲整列（当前真实 seal 文件仅 ≤21MB 风险小，但 history.db 已 16GB，须防未来 GB 级 seal 列爆内存）。写一条对大 column 的内存峰值断言测试。

验收：AC7（TIER-1/TIER-2 无损重归档；跨层分裂 session 合并正确；吸收后遗留文件可回收）。

完成后向主会话汇报：v1/v2 golden 测试的具体覆盖情况与局限、session 合并的实现方式、是否发现现网真实 archive-t2-*.db 里有本计划未预料到的字段/结构。
```

---

## Phase 5 kick-off：Ledger、幂等/可恢复、可观测收尾

```
[通用背景块，见上]

前置：Phase 3 与 Phase 4 均已完成。本 Phase 必须串行执行（收尾整合，依赖两者的最终实现）。

本次任务：执行 plan.md §8「Phase 5」。

具体交付：
1. src/ledger.rs — 独立 sqlite 文件持久化审计 ledger（session_id/冷单元路径/字节/校验结果/状态机状态/删源时间等字段，具体 schema 参照 Phase 2 冻结的 LedgerRecord 类型），状态机 archiving → archived-not-deleted → deleted，非法转移应被拒绝。
2. 把 Phase 3 的 src/delete.rs 与 Phase 4 的 src/merge.rs 每一步改为「先查 ledger 当前状态，跳过已完成步骤」，实现幂等重入。
3. src/cli.rs 补 status/resume 子命令。
4. 可观测输出：每 session 归档报告包含压缩比、去重率、碰撞数、耗时、内存峰值字段。

测试重点：tests/idempotent_resume_test.rs 必须覆盖「归档流程在 archived-not-deleted 状态后进程被杀，重跑后不重复写冷单元、能继续走到 deleted」这一核心场景，对 Phase 3 delete 路径与 Phase 4 吸收路径各测一次。此外补一次 **AC5 端到端基准**：对真实 top-3 session 跑完整流水线（select→写→双重 verify→删除→ledger），--release 下计时，采集 MemAvailable/cgroup/PSI 与 VmHWM，验证 ≤5min 且不进入 critical 压力（Phase 2 只测了孤立压缩核，须在集成双重校验+ledger 开销后复核，避免回归）。

验收：AC4（ledger 状态机重入部分）、NFR5（可观测）、NFR6（幂等/可恢复）。

完成后向主会话汇报：ledger schema 最终形态、CLI 完整子命令列表、幂等重入测试覆盖的具体中断点、整体项目当前状态（哪些 spec AC 已完全达标、是否还有 §10「待确认小缺口」需要用户拍板）。
```
