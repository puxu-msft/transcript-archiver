# copilot-api history.db 归档压缩器 — 实施计划（Plan）

- 状态：**Accepted**（2026-07-15 用户定稿；经 GPT reviewer 对抗性复核修订 blocker+4major+minor；NFR3「已落持久存储」定为本机 fsync+可重读校验、不含异地备份）
- 依据规格：`docs/archiver/spec.md`（Accepted）
- 依据实测：`exp/report/head2head-findings.md`、`exp/report/fork-structure-findings.md`、`exp/analyze.py`/`head2head.py`/`fork_structure.py`/`probe_msgblob.py`
- 依据源码：`copilot-api-js/src/lib/history/`（尤其 `sqlite/schema.ts`、`sqlite/serialize.ts`、`sqlite/tier2-archive.ts`、`sqlite/tier1-migrate.ts`、`sqlite/tier1-compact.ts`、`sqlite/write.ts`、`normalize-message.ts`）
- 口径：本文只谈 **how**（文件、步骤、依赖、测试、风险、验收）。目标/验收标准的权威定义在 spec；本文的验收判据均以 `AC#`/`FR#`/`NFR#` 编号引用 spec，不重复造词。

> **2026-07-16 内存验收修订**：本文历史段落中的“≤4GB RSS”是旧 AC5 口径，已由 spec 的运行时压力守卫取代。现行标准组合 MemAvailable、cgroup v2 余量和 memory PSI，elevated 自动降载/清缓存，critical 安全中止且不删源；RSS 仅记录，不设跨机器固定 GiB 上限。

## 0. 阅读现状后的关键澄清（非 gating，仅记录供实现参考）

在读 `copilot-api-js` 源码后发现两处 spec 未展开的实现细节，记录在此，均**不改变 spec 的目标/验收边界**，只是 FR7「TIER-1 读取」的具体子情形：

1. **TIER-1 并非总是「同 HOT schema 直读」**：`tier1-compact.ts` 会把 tier-1 session 的 heavy `entry_stages` 进一步搬到独立的**列式 seal 文件** `archive-t1-<session>.db`（与 tier-2 **同一套** `sealed_column`/`sealed_meta` 格式，只是文件名前缀 `t1` 而非 `t2`），并在 `archive.db` 里落一张 `tier1_locator(entry_id, session_id, seal_file, index_in_session)` 表做定位。因此归档器读 TIER-1 时要先查 `entry_stages` 是否还在（未 compact），若无则走 `tier1_locator` → seal 读适配层。注意：seal 读入口按格式（表存在性）**分派到 v1/v2 两套独立解码路径**（镜像 TS `readSealedEntry` → `readV1Entry`/`readV2Entry`，非「同一份解码逻辑」，v1=100-entry chunk、v2=列式稀疏列，两者格式差异必须各自实现）。
2. **`response_sessions` 无 FK**，`entries_v2`/`entry_stages`/`req_msg`/`req_aux` 都有 `ON DELETE CASCADE`（`schema.ts:142-190`），但 `msg_blob`（`schema.ts:162`）和 `response_sessions`（`schema.ts:122`）都没有，需分别处置（FR5、spec 已定）。

这两点已经在下面按 FR7/FR5 的既有条款展开为实现步骤，不是新决策，无需回主会话确认。

## 1. Rust 项目脚手架（建议，供主会话/用户裁定）

- **位置建议**：`./archiver/`（本仓库内，与 `docs/`、`exp/` 同级），单一 Rust crate（lib + bin），不建 workspace（体量目前不需要多 crate 拆分；lib.rs 暴露可测试内部 API，`main.rs` 只做 CLI 组装）。
  - 备选：独立仓库。**不采纳**：本项目 docs/exp/plan 已在此仓库追踪，归档器与规格文档同生命周期，拆仓库增加评审/发布协调成本，收益不明显。record-not-adopted：若未来要独立发布/多语言消费，再拆分不迟。
- **建议目录结构**：

```
archiver/
  Cargo.toml
  src/
    main.rs                 # CLI 入口，薄封装
    cli.rs                   # clap 子命令：dry-run / archive / verify / gc / vacuum / status
    config.rs                # 冷却谓词阈值、内存上限、路径等配置
    db/
      hot.rs                 # HOT history.db 读（entry_stages + legacy head + req_aux）
      tier1.rs                # TIER-1 archive.db 读（同 schema 直读 + tier1_locator 分支）
      seal_reader.rs          # TIER-1/TIER-2 列式 seal 读适配层（v1 chunk + v2 columnar，复用同一份解码器）
      connection.rs           # rusqlite 连接封装、PRAGMA、只读/读写模式
    model/
      entry.rs                # Entry / Stage / Attempt / Aux 内部表示（镜像 HistoryEntry 但只取归档需要的字段）
      message.rs               # message/tool/system_block 语义单元类型
    normalize.rs              # 易失标记（cache_control/ephemeral）剥离 + canonicalize（可复用/参照 normalize-message.ts 但做无损版）
    dedup/
      hasher.rs                # sha256 分桶 + 完整字节比对判等
      object_pool.rs           # session 内去重表（增量维护，避免 O(N²)）
    coldunit/
      format.rs                # 冷单元容器格式定义 + format_version
      writer.rs                # 写：分块 zstd + manifest + sse 列式
      reader.rs                # 读：object 惰性解块 + manifest 重建
      blocks.rs                # object pool 分块策略（见 Phase 2 设计）
    sse.rs                     # sse 事件列式编解码
    verify.rs                  # 无损校验（canonical 比对，FR4/NFR1 强制机制）
    ledger.rs                  # 审计 ledger + 状态机（NFR6）
    session_select.rs          # 冷却谓词 + session-atomic 批选择（FR3，镜像 coldSessionAtomicIds 语义）
    merge.rs                   # 跨 HOT/TIER-1 分裂 session 合并（FR7）
    delete.rs                  # 四闸门删除 + msg_blob 孤儿 GC + response_sessions 处置 + VACUUM（FR5）
  tests/
    fixtures/                  # 从真实库安全抽取的小型只读 sqlite 拷贝 + 边界 fixture
    golden/                    # 真实 archive-t2-*.db / archive.db 的只读拷贝，供 seal 读适配层做 golden 测试
    integration_*.rs
  benches/                     # 可选：内存峰值/耗时基准（NFR2/AC5）
```

- **依赖清单**（均取 **最新稳定版**，勿凭记忆锁定版本号，用 `cargo add` 拉取）：

| crate | 用途 | 备注 |
|---|---|---|
| `rusqlite`（features `bundled`, `blob`） | 读写 HOT/TIER-1/seal sqlite 文件 | `bundled` 避免系统 libsqlite3 版本漂移风险 |
| `serde` + `serde_json`（**不启用** `preserve_order`） | JSON 解析与 canonical 化 | `serde_json::Value` 默认用 `BTreeMap` 存对象键，天然「key 排序」，`PartialEq` 天然是「array 顺序敏感、object 顺序不敏感」的 canonical 比较——直接对应 spec 的 canonical 语义，省一层手写 canon() |
| `rmp-serde` | msgpack 编码去重单元 | 经 serde 通用数据模型 transcode `serde_json::Value`；Phase 1 需一个早期 spike 验证「1 vs 1.0」等数值边界在 transcode 后仍可辨（见 Phase 1 风险） |
| `zstd`（crate，非 `zstd-safe`/`zstd-sys` 直用） | 分块压缩/解压 | 支持流式 `Encoder`/`Decoder`，用于 Phase 2 的分块写 + 解压守卫（限制最大解压尺寸，防解压炸弹/OOM） |
| `sha2` | sha256 内容寻址 | |
| `clap`（derive） | CLI | 子命令 dry-run/archive/verify/gc/vacuum/status |
| `anyhow` + `thiserror` | 错误传播 | never-swallow-errors：库内用 `thiserror` 定义类型化错误，二进制层用 `anyhow` 加上下文 |
| `tracing` + `tracing-subscriber` | 结构化日志 + 可观测 | NFR5：每 session 压缩比/去重率/碰撞数/耗时/内存峰值 |
| `tempfile` | 原子写 | temp→fsync→rename，冷单元文件与 ledger 更新都要求崩溃安全 |
| `fs2` | 进程级建议锁 | 防止归档器并发多实例同跑同一 history.db（NFR7 的应用层补充） |
| `indicatif`（可选） | dry-run/进度展示 | 非核心，可延后 |
| `proptest`（dev-dep） | 属性测试 | 配合 canonical 化/去重正确性做 fuzz 式往返测试，弥补 golden fixture 覆盖不到的数值/Unicode 边界 |
| `assert_cmd` + `predicates`（dev-dep） | CLI 集成测试 | |

未采纳：`duckdb-rs`/`arrow-rs`（PoC README 曾设想列式查询库）——**不采纳**，因 D2 已定不做在线读回/查询，sse 列式只需自定义紧凑二进制（offsetMs + 字典 + raw），不需要 parquet/duckdb 全套查询引擎，避免过度依赖（against 手搓的反面：这里反而是「战术性去掉不需要的重库」）。

## 2. 阶段总览

| Phase | 目标 | 是否触碰删源 | 可否 subagent 并行 | 依赖 |
|---|---|---|---|---|
| 0 | crate 脚手架 + 只读探测 CLI | 否 | 串行（第一个） | — |
| 1 | HOT + legacy head 解析 → Entry 模型 + 无损往返验证（不去重、不删源） | 否 | 串行 | Phase 0 |
| 2 | 去重核 + 冷单元格式（object pool 分块 + manifest + sse 列式 + 易失标记归一） | 否 | 串行（核心，建议不拆） | Phase 1 |
| 3 | 强制校验闸门 + 删源四闸门 + msg_blob/response_sessions GC + VACUUM | 是 | 可与 Phase 4 并行（均依赖 Phase 2，互不依赖） | Phase 2 |
| 4 | 遗留三层吸收（TIER-1 直读+seal 分支、TIER-2 seal v1/v2、跨层 session 合并） | 否（吸收本身不删源；吸收后回收复用 Phase 3 的删除闸门） | 可与 Phase 3 并行 | Phase 2 |
| 5 | 审计 ledger + 幂等/可恢复 + 可观测收尾 + CLI 整合 | 触碰（调用 Phase 3 的删除路径） | 串行（收尾，依赖 3、4 都完成） | Phase 3, 4 |

为何这样分：
- Phase 0/1 先把「读」和「无损模型」打牢——这是后面一切正确性的地基，且完全无风险（不写、不删），可以快速迭代验证。
- Phase 2 是压缩核心（FR2/D3），复杂度最高、内部强耦合（object pool、manifest、易失标记归一、sse 列式互相引用同一批数据结构），**不建议拆分给多个 subagent 并行**，避免接口漂移导致的返工成本（`41-subagent-economics`：清空上下文的双刃剑，核心模块拆太细返工代价更高）。
- Phase 3（删源，危险操作）与 Phase 4（遗留吸收，只读到写冷单元，同样不碰删源直到复用 Phase 3 闸门）都只依赖 Phase 2 产出的「Entry 模型 → 冷单元」管线，代码层面彼此不相关，可并行分给两个 subagent。**但存在一条必须先落地的共享不变量（见 §6 blocker 修复）**：Phase 3 的 session 选择域**必须排除任何在 TIER-1/TIER-2 仍有残留数据的分裂 session**（约 24% session 属此类），把它们让渡给 Phase 4 的合并管线；否则 Phase 3 会对分裂 session 的 HOT 半部做不可逆删除、产生永久不完整归档。这条排除逻辑须在 Phase 2 出口冻结接口时一并定义为共享约束，并写进 Phase 3/4 两份 kickoff，才可安全并行派发。
- Phase 5 把 ledger 接到 3/4 已完成的删除/吸收路径上，必须等两者都完成后串行收尾；但 ledger 的**接口/schema**建议在 Phase 2 收尾时就冻结（见 §3 Phase 2 出口条件），这样 Phase 3/4 并行开发时可以各自对着冻结接口写、不必等 Phase 5。

## 3. Phase 0 — Crate 脚手架 + 只读探测 CLI

**状态：已完成**（2026-07-15）。crate 位于 `archiver/`；`cargo build`/`cargo test` 全绿；CLI `archiver status --db <path>` 已对 `tests/fixtures/{hot_small,tier1_small}.db` 跑通；真实源库（`archive.db`、`archive-t2-*.db`、`archive-000{1..7}.db`）抽取前后 mtime/size 逐一核对一致（`history.db` 因服务进程持续在线写入而 mtime/size 变化，与本次只读抽取操作无关，已用只读连接 + 抽取前后快照方式确认脚本本身未写入）。**发现一处 R3 schema 认知偏差**：kick-off 假设 `archive-0001..0007.db` 是「v1 chunk 格式」（`sealed_chunk` 表），但实测这 7 个文件的表结构与 `archive-t2-*.db` 完全相同（`sealed_meta`+`sealed_column`，`meta.format=2`），即现网**没有真正的 v1 `sealed_chunk` 格式实例**——v1 读适配层（Phase 4）无法用现网数据做 golden 测试，需人工合成 fixture 覆盖，已记入下方风险供 Phase 4 执行者知悉。详见 Phase 0 交付报告（commit message + 本节）。

**目标**：建立可编译、可测试的项目骨架；提供一个只读 CLI 子命令，能安全地对着 HOT/TIER-1/TIER-2 文件的**只读拷贝**跑基本统计（session 数、entry 数、各 stage 字节数），验证 rusqlite 连接、PRAGMA、依赖打通。

**涉及文件**：`archiver/Cargo.toml`、`src/main.rs`、`src/cli.rs`、`src/config.rs`、`src/db/connection.rs`、`tests/fixtures/`（准备小型只读拷贝的脚本，见下）。

**准备安全 fixture 的前置步骤**（必须先做，且是**只读**操作）：
- 写一个一次性脚本（Python 或 sqlite3 CLI 均可，不进 crate）：用 `ATTACH DATABASE ... AS src`（只读 URI `mode=ro`）+ 按 `session_id` 选 2–3 个中小 session，把相关行 `INSERT INTO`（新建的空 sqlite 文件）导出，生成 `tests/fixtures/hot_small.db`、`tests/fixtures/hot_legacy.db`（含至少一个 legacy 无 stage 行的 entry）。
- 同法对现网 `archive.db` 抽取一个小 TIER-1 session（含 `tier1_locator` 命中与未命中两种）到 `tests/fixtures/tier1_small.db` + 对应的 `archive-t1-*.db`（如果现网有已 compact 的 session；若没有，Phase 4 再补）。
- 现网已存在 3 个真实 `archive-t2-*.db`（`~/.local/share/copilot-api/archive-t2-{16e7d83e,62bb32d1,7a99eb70}*.db`），**直接只读拷贝**（不缩减，体积可控，1.3–21MB）进 `tests/golden/`，作为 Phase 4 的 seal 读适配层 golden 测试输入（R5 要求的「真实 seal 文件」）。
- 所有生成脚本必须显式 `mode=ro` 打开源库，不做任何写操作；产物用 `git add`（若不算太大）或至少记录生成命令，便于复现。

**TDD 步骤**：
1. 先写失败测试：`tests/scaffold_test.rs` 断言 CLI `archiver status --db tests/fixtures/hot_small.db` 能跑通并输出「session 数 ≥ 1」。
2. 实现 `db/connection.rs`（只读打开 + PRAGMA `query_only=1`）+ `cli.rs` 的 `status` 子命令，跑通测试。
3. 补内存/panic 安全测试：对一个**不存在的文件**、一个**损坏的 sqlite 文件**跑 `status`，断言返回可读错误而非 panic（never-swallow-errors 从第一行代码开始守）。

**内存策略**：本阶段不涉及大数据处理，无特殊策略；但要在 `config.rs` 里落好「内存上限」配置项占位（Phase 2 才真正用到），避免后续改公共 CLI 参数形状。

**风险**：fixture 抽取脚本若不小心写反 `ATTACH` 方向可能误写源库——用 `mode=ro` URI 强制只读连接从根本上堵住这个风险（sqlite 只读 URI 下任何写语句会直接报错，而不是静默失败）。

**验收**：CLI 可对 fixture 跑通 `status`；损坏/不存在文件给出明确错误；`cargo test` 全绿。不对应任何 spec AC（纯基础设施），但是后续 AC 的前提。

## 4. Phase 1 — HOT + legacy 解析 → Entry 模型 + 无损往返验证

**状态：已完成**（2026-07-15）。`cargo build`/`cargo test` 全绿（38 个测试：18 单元 + 20 集成）。`src/db/hot.rs` 实现了 `entries_v2`（动态列读取，R3 未知字段透传进 `Entry::scalars`）+ `entry_stages`（含 `request_group` 容器帧透明展开，镜像 `decodeStageRows`）+ `req_aux` 的读取；`src/model/entry.rs` 定义 `Entry`/`StagePayload`/`AuxFacet`；`src/db/codec.rs` 提供 HOT/TIER-1 共享的 gzip/zstd 自动分派解压（供 Phase 4 `db/tier1.rs` 直接复用，避免重复实现）；`src/verify.rs` 提供 canonical 比较（直接委托 `serde_json::Value::eq`，天然满足 spec 的 key 排序无关/array 顺序敏感/类型不归一语义）。真实 fixture（`tests/fixtures/hot_small.db`/`tier1_small.db`）全部 entry 无损往返验证通过（独立实现的地面真值解压器 vs 被测代码结果 canonical 相等）；人工合成的 legacy head-only fixture（现网无此类样本，见 Phase 0 发现）已覆盖；`tests/fixtures/edge_cases.json` 边界（i64::MAX/MIN、u64::MAX、-0 整数/浮点、NFC/NFD Unicode）往返保型验证通过；`tests/msgpack_numeric_spike_test.rs` 验证 rmp-serde 在不启用 `arbitrary_precision` 时对 `serde_json::Value` 的 msgpack transcode 完全保真，无需缓解方案（结论详见该测试文件头注释）。详见 Phase 1 交付报告。

**目标**：镜像 `serialize.ts::assembleFullEntry`/`deserializeEntry` 的读法，把 HOT `entry_stages`（含 `request_group` 透明展开）+ legacy head `blob_gz` + `entries_v2` 标量 + `req_aux` 组装成内部 `Entry` 结构；**不做去重、不做冷单元、不删源**，只验证「解析后再序列化 = 语义等价于源」。这是 FR1 的落地 + AC1 的前置骨架。

**涉及文件**：`src/model/entry.rs`、`src/model/message.rs`、`src/db/hot.rs`、`src/normalize.rs`（先只做 canonicalize，不做易失标记剥离——那是 Phase 2）、`src/verify.rs`（先写最小版：两个 `serde_json::Value` 的 canonical 比较）。

**TDD 步骤**：
1. **先写失败测试**（`tests/hot_roundtrip_test.rs`）：对 `tests/fixtures/hot_small.db` 里的每个 entry，读出全部 stage + legacy head + req_aux 原始 blob，解压 → `serde_json::Value`；用「解析到 Entry → 再转回 `serde_json::Value`」的结果与「原始 blob 直接解析」的结果做 canonical 比较（即 `serde_json::Value::eq`，因为 `Value` 默认 `BTreeMap` 已经是 canonical 语义），期望相等。先写这个测试（此时 `model/entry.rs` 还是空实现，测试必然失败）。
2. 实现 `db/hot.rs`：按 `entry_id` 拉 `entry_stages`（展开 `request_group` 里的 member stages，镜像 `isRequestGroupStage`/`REQUEST_GROUP_STAGES` 逻辑）+ legacy head blob（无 stage 行时）+ `req_aux`（4 facet）。
3. 实现 `model/entry.rs`：定义 `Entry { id, session_id, scalar 字段..., stages: Vec<StagePayload>, aux: Vec<AuxFacet> }`，`StagePayload` 保留原始 JSON 结构（不拆 message，Phase 1 阶段整份 stage 当一个不透明 JSON 树），支持「解析进来的字段 = 序列化出去时原样透传」（对齐 R3：未知列/未知字段透传不丢）。
4. 跑通测试，迭代到全绿。
5. 补边界 fixture 测试（对应 AC1 的边界要求，即使 Phase 1 还没做去重，也要在这里先确认「类型等价」这条底线在最基础的 JSON↔内部模型往返里成立）：大整数（超 i64 范围的整数字符串）、`-0`、组合 Unicode 字符（NFC/NFD 不同形式，确认我们**不**做归一化，往返后两种形式保持各自原样、不互相坍缩）。这些 fixture 手工构造成最小 JSON 片段放进 `tests/fixtures/edge_cases.json`，直接单元测试 `serde_json` 解析/序列化行为（不依赖 sqlite）。
6. **spike（非独立任务，作为本阶段一个明确子步骤）**：验证 `rmp-serde` 对 `serde_json::Value` 的 transcode 在上述边界 fixture 上是否保真（尤其数值类型：`1` vs `1.0`、超大整数）。写一个独立单元测试 `tests/msgpack_numeric_spike_test.rs`：JSON→`Value`→msgpack→`Value`→JSON，比对。若发现 rmp-serde 对某类数值退化（例如统一转成 f64 丢精度），必须在 Phase 2 开工前定下缓解方案（例如大整数走字符串包装，或换用 `rmpv` 手工控制 int 变体）——这是 Phase 2 的输入条件，若测试失败，先在本阶段解决，不要带着已知精度 bug 进 Phase 2。

**内存策略**：Phase 1 仍是「读单个 entry → 立即验证 → 丢弃」的流式模式，不缓存整个 session；`db/hot.rs` 按 entry 逐条查询而非一次性 `SELECT *`。真正的「session 级增量去重表」内存设计在 Phase 2。

**依赖**：Phase 0（CLI/连接骨架、fixture）。

**风险**：
- `request_group` 展开逻辑理解有误 → 用 golden 往返测试兜底（若展开错，往返比较必然不等）。
- schema 漂移（R3）：`entries_v2` 多次 `ALTER TABLE` 加列，若 fixture 只覆盖某个历史版本的列集合，可能漏测某些列。缓解：fixture 抽取时用 `PRAGMA table_info` 记录列全集，`model/entry.rs` 对未识别字段一律放进 `extra: serde_json::Map` 透传，而不是硬编码字段名逐一映射（宁可多包一层，不可丢字段）。

**验收**（对应 spec）：为 AC1「语义等价」打地基（此阶段先验证「解析未去重」情形下的语义等价，AC1 真正验收在 Phase 2 完成去重后一起收口）；不对应可独立验收的 AC 编号，是 Phase 2 AC1 的必要前置。

## 5. Phase 2 — 去重核 + 冷单元格式（核心）

**状态：已完成（v2 架构 + 复核修复，2026-07-15）**。cargo test 97 个非基准测试全绿。真实 top-3 session 基准（`1a1428a4`/`e6ffc6de`/`aca9db5c`，只读访问 `~/.local/share/copilot-api/history.db`）：

| session | entries | 耗时 | 冷单元字节 | 压缩比(vs 现状磁盘 zstd blob) | 压缩比(vs 解压后逻辑字节) | VmHWM 增量 |
|---|---|---|---|---|---|---|
| 1a1428a4 | 1445 | 43.2s | 38.50MB | 17.94× | 117.63× | ~278MB |
| e6ffc6de | 750 | 48.9s | 20.84MB | 39.16× | 229.09× | ~0MB（复用同进程） |
| aca9db5c | 615 | 45.3s | 23.51MB | 30.54× | 185.32× | ~0MB |

**整体（aggregate）压缩比 = 26.85×**（三 session 冷单元总字节 / 三 session 现状磁盘 zstd blob 总字节），达标 AC2 的 ≥20×（spec 已注明「对照 PoC 45.6× 留安全边际」）。AC5 历史实测：单 session 耗时最长 48.9s，内存峰值增量最高 ~278MB；当时据此通过旧 4GB 口径，现只保留为 RSS 观测数据。碰撞数全部为 0（NFR1）。易失标记归一 A/B 定量对照：`1a1428a4` message kind 剥离前唯一对象数 4927 → 剥离后 3546，收益 **28.0%**，与 `fork-structure-findings.md` 剥离前后 cas 4765→3385（理论收益 ~29.0%）高度吻合。

> **Phase 2 复核（2026-07-15，第二轮）：1 blocker + 2 major + 3 minor，已全部修复**：
> 1. **BLOCKER — `entries_v2` 标量列永久丢失**（违反 G3/FR1/NFR1）：v2 初版只把 `started_at`/`ended_at`/`model`/`status` 4 个标量镜像进 `manifest_entry` 索引列（供审计），`Entry.scalars` 的其余 ~31 列（input_tokens/output_tokens/cache_read/cache_creation/reasoning_tokens/usage_normalized/stop_reason/duration_ms/client_stream_open_ms/prev_req_id 等诊断标量 + DAG 父指针）从未持久化到任何可重建位置，`AssembledEntry` 也没有对应字段接住——删源后这些标量会永久丢失，且旧版 roundtrip 测试恰好没有比较 `scalars` 字段，构成"假绿"。**修复**：新增 `UnitKind::Scalars`，把 `Entry.scalars` 整体（canonical化后）作为一个去重单元持久化，`EntryManifest.scalars_obj_id` 记录其 obj_id；`AssembledEntry` 新增 `scalars: Map<String, Value>` 字段，reader 读回时回填；roundtrip 测试升级为全字段独立地面真值对比（见下）。
> 2. **MAJOR 1 — `read_cold_unit` 无界物化整 session**（NFR2 读侧 OOM 根因）：v2 初版 `read_cold_unit` 一次性把整个 session 的全部 `AssembledEntry` 建进 `Vec`，且 `BlockCaches` 三个 `HashMap` 无容量上限，对真实大 session（1445-entry 去重前逻辑内容约 4.5GB）会让 Phase 3 的强制校验闸门 OOM。**修复**：新增 `read_cold_unit_entries(path) -> ColdUnitEntryReader`（实现 `Iterator<Item = Result<AssembledEntry, ReadError>>`）流式 API，逐 entry 读取、处理完立即丢弃；`BlockCaches` 改为容量有界（`BoundedBlockCache`，FIFO 淘汰，容量 8，与写侧 `FlushedBlockCache` 同一设计）。`read_cold_unit`（一次性物化版本）保留，内部委托给流式 API 实现，供小 session/测试场景使用。
> 3. **MAJOR 2 — SSE 出现位置 pointer 写侧丢弃、读侧硬编码 `"/sseEvents"`**：`extract_units` 正确抽取了 `SseOccurrence.pointer`（如 `/attempts/0/sseEvents`），但 v2 初版 writer 从未持久化它，reader 硬编码根路径 `"/sseEvents"`——嵌套 sseEvents 读回时因为 `rebuild_from_skeleton` 按错误路径查找而查无结果，静默落到空数组分支，等于悄悄丢弃事件（现网 fixture 的 SSE 都在根路径，掩盖了这个问题）。**修复**：`EntrySseEvents` 新增 `pointer` 字段持久化，reader 按存储的 pointer 重建；补了一个人工构造的嵌套 sseEvents（`/attempts/0/sseEvents`）回归测试。
> 4. **minor 1 — `sse_locator` 主键冲突风险**：原主键 `(entry_id, attempt_index)` 忽略了 `stage`，`__head__` 伪 stage 与 leg-independent 真实 stage（如 `client_response`）都用 `attempt_index=-1`，若两者都带 SSE 会撞主键导致整个 session 写入失败。**修复**：主键加 `stage`，变为 `(entry_id, stage, attempt_index)`。
> 5. **minor 2 — `decompress_block` 超限静默截断**：`.take(MAX).read_to_end()` 在解压内容超过上限时不报错，只是悄悄返回被截断的残缺数据。**修复**：多读 1 字节，若确实超限则显式返回 `BlockCodecError::DecompressedTooLarge`。
> 6. **minor 3 — 版本解析/已落盘对象读取静默降级**：`format.rs` 的 `version.parse().unwrap_or(0)` 把解析失败的损坏版本值当作 v0 处理；`writer.rs` 的 `FlushedBlockCache`/`ObjectPool::insert` 路径用 `.expect()` 处理「block 查不到」「解压失败」，会直接 panic。**修复**：`read_format_version` 显式返回 `FormatError::InvalidVersionValue`；`FlushedReader::read_flushed_bytes` 签名改为返回 `Result`，`WriteError` 新增 `FlushedRead` 变体透传。
>
> **系统性修复（防假绿根本对策）**：`tests/coldunit_roundtrip_test.rs` 升级为「独立地面真值对比」——不再只比较 `head_payload`/`stages`/`aux` 三个字段（v1/v2 初版测试的盲区恰好和 blocker 的盲区重叠，构成假绿），而是把源 `Entry` 的**全部字段**（scalars + head_payload + stages + aux）与冷单元读回的 `AssembledEntry` 的**全部字段**各自独立序列化成 canonical `Value` 做整体比较，任何字段的搬运缺陷都会体现为顶层比较失败。
>
> 复核后重新验证：AC2 聚合压缩比从 27.14× 微降到 **26.85×**（新增 scalars 数据的体积影响 <1%，仍远超 ≥20× 门槛）；AC5 最长单 session 耗时从 47.1s 变为 48.9s（仍远低于 300s 预算）；内存峰值不变；cargo test 从 92 个非基准测试增至 **97 个**（新增 scalars 持久化验证、流式读取 API 验证、嵌套 SSE pointer 验证、版本/解压错误处理验证等测试）。

详见本节下方「关键修正」记录的 v1→v2 演进过程与根因；下面的目标/设计描述已按 v2 更新。

**目标**：实现 FR2 全部内容——message 级内容寻址去重（sha256 + 完整字节比对）、易失标记（cache_control/ephemeral）从哈希中剥离并无损归一、sse 列式、冷单元二进制容器（msgpack + zstd 分块）+ `format_version`。产出可独立解压验证的冷单元文件，但**尚不删源**。这是 D3/FR2/NFR1/NFR2 的核心落地，直接支撑 AC1（语义等价+边界 fixture）与 AC2（压缩比）。

### 5.1 冷单元容器格式设计（§6 明确「由 plan 定」的部分）

采用**单 SQLite 文件（每 session 一个）**而非自建二进制容器 + 索引库，理由：
- 与 TS 既有 tier-1/tier-2 seal 精神一致（复用「SQLite 做壳、blob 列做重payload」的成熟模式），拿到事务性、崩溃安全（fsync 语义）、随手可查（`sqlite3` CLI 直接能看 meta/索引表）等免费能力，符合 battle-tested-over-hand-rolled。
- 已经在依赖 `rusqlite`（读源库），复用同一套连接代码降低维护面。

冷单元内部表设计（**v2,Phase 2 实测修正——见下方「关键修正」**）：

```
cold_meta(k TEXT PRIMARY KEY, v TEXT)          -- format_version、session_id、created_at、source_tier、object_count、block_count 等
object_block(block_id INTEGER PRIMARY KEY, kind TEXT, zstd_blob BLOB)   -- 唯一对象池,zstd 分块,见分块策略
object_index(obj_id INTEGER PRIMARY KEY, hash BLOB UNIQUE, kind TEXT, block_id INTEGER, offset INTEGER, length INTEGER)
                                               -- obj_id 整数代理键；ref/sse 用它而非 32 字节 hash
manifest_entry(entry_id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, ended_at INTEGER, model TEXT, status TEXT, source_tier TEXT, ...)
                                               -- 轻量标量关系表(~session entry 数行),供审计/人工核对,保留
manifest_block(block_id INTEGER PRIMARY KEY, zstd_blob BLOB)   -- entry 的 ref/stage 结构编码成 msgpack+zstd 分块
manifest_locator(entry_id TEXT PRIMARY KEY, block_id INTEGER, offset INTEGER, length INTEGER)  -- entry → manifest_block 内偏移
sse_block(block_id INTEGER PRIMARY KEY, zstd_blob BLOB)        -- sse 事件列(offset_ms/type_id/raw obj_id)编码成 msgpack+zstd 分块
sse_locator(entry_id TEXT, attempt_index INTEGER, block_id INTEGER, offset INTEGER, length INTEGER, PRIMARY KEY(entry_id, attempt_index))
sse_type_dict(type_id INTEGER PRIMARY KEY, type_name TEXT UNIQUE)
```

> **关键修正（Phase 2 实测发现,2026-07-15）**:初版设计把 `manifest_ref`（每条 message/tool 引用一行）与 `sse_event`（每个 sse 事件一行）存成**未压缩关系行**。真实 1445-entry session 实测:对象池(去重后)仅 13.9MB（**326× 坍缩,去重核完全正确**）,但 `manifest_ref` 膨胀到 **128.8 万行**、`sse_event` 34.6 万行,两表未压缩、且每行存 32 字节原始 hash,合计 ~135MB,吃掉 294MB 冷单元的 95%,整体压缩比只有 **2.35×**（AC2 要 ≥20×,严重不达标）。
>
> **根因**:引用列表本身就是高度重复的 DAG——entry N 的 ref 列表 ≈ entry N−1 的列表 + 少量增量。把它平铺成 128 万行,等于把去重核刚消除的 O(N²) 副本以「引用行」形式又存了回来。**故引用/事件结构必须像对象池一样分块压缩,不能平铺关系行。**
>
> **决策（用户 2026-07-15 拍板,选项 1+3 组合）**:(a) `object_index` 加整数代理键 `obj_id`,ref/sse 用 4-8 字节整数而非 32 字节 hash;(b) 每个 entry 的 ref/stage 结构编码成 msgpack,累积分块 zstd 落 `manifest_block`(像 object_block 一样,DAG 重复被 zstd 折叠),`manifest_locator` 记 entry→块内偏移;(c) sse 事件列同法压进 `sse_block`;(d) 保留轻量 `manifest_entry` 标量表供审计。预估 294MB → ~20-25MB(≥20× 达标),且写入量骤减 AC5 耗时同步下降。

**record-not-adopted（初版 flat manifest）**:`manifest_ref`/`sse_event` 未压缩关系行 + 每行存原始 hash——**不采纳**,理由如上(2.35×,95% 空间被引用行吃掉)。初版曾以「manifest 保持关系表形态供 sqlite3 CLI 直接审计」为由,但 D2 已定不需在线查询,可审计性让位 AC2 硬指标;未来 O5 离线浏览工具按需解压 manifest 块即可(与对象池同等待遇)。

> **v2 落地后发现并修复的两处性能缺陷（2026-07-15，实现阶段）**：
> 1. **flush 时机的 O(N²) 全表扫描**：`flush_kind()`/`flush_object_kind()` 最初在每次 flush 时扫描整个 `DedupTable`（含 session 至今全部唯一对象）来找「这批缓冲区里有哪些对象」，flush 会随数据增长反复发生，导致总体退化为 O(唯一对象数²)（与 v1/v2 架构无关，是分块策略本身实现上的一个 bug）。修复：`KindBuffer`/`EntryBlockBuffer` 自己按追加顺序记录「这批次内出现过的哈希/键」，flush 时直接消费这个列表（O(本批次对象数)）。
> 2. **flush 后已落盘对象的完整字节比对缓存设计缺陷（v2 新增，两轮修复）**：第一轮只缓存「最近一次」单个已解压 block，但一个 entry 内部会依次处理多种 `kind`（message/tool/headers/sse_raw/aux……），kind 切换时单槽缓存必然失效，导致同一批几个 block 被反复解压（真实数据上 700+ 条 entry 时单 session 慢了几分钟）；改为多槽缓存（按 `block_id` 缓存多个已解压 block，容量 8 槽，覆盖 `UnitKind` 全部变体，NFR2 内存有界）。第二轮发现多槽缓存的 `get_or_load` 返回 `Vec<u8>`（拥有所有权）导致**每次缓存命中都要 clone 一整个已解压 block**（最大 8MB）——调用方其实只需要其中几十到几百字节的切片，真实 entry 的 `client_request`/`effective_source`/`upstream_request` 三个 stage 各含上千个 message 引用、反复命中同一个已落盘 block，单 entry 仅这一处开销就到了 140ms+；改为返回借用（`&Vec<u8>`），调用方在返回值生命周期内直接切片，不产生额外分配。两轮修复后，真实 top-3 session 基准从 v2 初版的 529s（单 session）降到 33.5s。
> 
> 这两处修复均已落地并通过 92 个非基准测试 + 真实数据基准验证，不改变 v2 的表结构/接口设计，只是分块/缓存的内部实现细节。

要点：
- **`object_index`/`object_block` 的分块策略**：唯一单元先按 `kind`（message/tool/system_block/skeleton/aux）分组（同型聚簇，最大化 zstd 窗口内同构命中——README 里验证过的「首要手法」），组内按首次出现顺序追加进一个累积缓冲，缓冲达到阈值（默认 **8 MB** 未压缩，可配置）就整体 zstd 压缩落一个 `object_block` 行，缓冲清空重新累积。`object_index` 记录每个 hash 落在哪个 block、block 内的字节偏移与长度（block 内用 msgpack framing，逐条前缀长度或者顺序追加+记录 offset/length 均可，选**顺序追加 + offset/length 索引**，因为不需要块内再解析定位、避免自定义分隔符转义问题）。
  - 为什么不是「每 session 全体唯一对象拼一起整体一次 zstd」（PoC `analyze.py` 的 `units_msgpack_zstd` 做法，压缩比最高）：那样任何单个对象的读取都要解压整个池，对 AC6「完整性校验命令」和未来 O5 离线浏览工具不友好；D2 虽然不要求在线读回，但**审计/校验/未来离线工具**仍需要「按需只读一部分」的能力，不能为了多挤 1 位压缩比牺牲这个。
  - 为什么不是「每对象单独 zstd」（最大惰性粒度）：小对象（消息体常几 KB）单独压缩会因为 zstd 帧头开销 + 失去跨对象重复匹配，显著拉低压缩比（这正是 README 里否定的「一把 JSON 压到底」反面——这里是反面的反面：压太细）。
  - 分块（block）策略是两者之间的折中：同型聚簇 + 有界分块（默认 8MB，NFR2 内存有界的直接体现——单 block 内存峰值 = 未压缩阈值 + zstd 编码器状态，与 session 总大小无关）。**已记录 record-not-adopted**：「全池整体一次性 zstd」和「逐对象 zstd」两个方案，理由如上。
- **易失标记归一的 overlay 机制**（FR2 要点,现随 ref 结构一起进 `manifest_block`）：去重判等前，先对 message/tool/system_block 递归剥离 `cache_control`/`ephemeral`（镜像 `normalize-message.ts::VOLATILE_KEYS` 的键集合，但我们的版本是**无损**的——剥离下来的 `(json_pointer_path, value)` 列表不丢弃，而是作为该 ref 的 overlay 随 ref（`obj_id` + overlay）一起编码进 entry 的 `manifest_block`，未含易失字段时 overlay 为空节省空间）。重建时：按 `obj_id` 从 object pool 取「干净」单元，再按 overlay 把剥离字段按路径贴回，得到与源字节 canonical 等价的原始单元。
  - 剥离键集合：**沿用** `normalize-message.ts` 的 `VOLATILE_KEYS = {cache_control, ephemeral}`（有源码依据、有实测 30% 收益佐证），Phase 2 实现前需要在真实 fixture 上跑一遍确认没有遗漏的同类易失字段（若发现新的漂移字段，在实现里加一条注释说明依据，不要无根据扩大剥离集合）。
  - **不对 aux（`req_aux` 的 rewrites/headers）做易失标记剥离**（spec 未提及 aux 有类似漂移问题，PoC 也未观测到）；但 aux 内容本身可能跨请求重复（同一份 rewrite 快照），**决定纳入同一套内容寻址去重**（作为 `kind="aux"` 的一等去重单元），因为 spec §FR2「aux 作为一等结构保留」没有明确排除去重，且 against-YAGNI 要求不要因为 spec 没写全就假设「不值得」。这是本计划的一个实现级扩展，记录在此供 reviewer 核对是否与 spec 意图一致（**非 gating**，如与用户理解有出入，请在评审时提出，成本是多一个 `kind`，风险很低）。
- **sse 事件**：`type` 走字典表 `sse_type_dict`；`raw`（上游原始值，可能重复，如 keepalive 心跳的 raw 帧近乎恒定）走**同一套 object pool**（`raw_hash` 指向 object_index，`kind="sse_raw"`），而不是内联在 `sse_event` 行里——因为 README 已指出 keepalive/ping 等高频同型 raw 帧字典化/去重近乎免费，直接复用已有去重设施优于另建一套列式编码。极小 raw（如空/null）可以走 `raw_inline` 跳过 object pool 的索引开销（阈值可配置，如 <32 字节直接内联）。
- **format_version**：`cold_meta` 存整数版本号；`coldunit/reader.rs` 读取时先查版本号分派对应的解码路径（NFR4 要求至少兼容上一大版本，Phase 2 只需定义好版本号字段和分派骨架，真正出现 v2 格式是未来的事，届时按此骨架加分支）。

**涉及文件**：`src/dedup/hasher.rs`、`src/dedup/object_pool.rs`、`src/coldunit/{format,writer,reader,blocks}.rs`、`src/sse.rs`、`src/normalize.rs`（补齐易失标记剥离）、`src/verify.rs`（升级为「冷单元重建 vs 源」的完整 canonical 比较）。

**TDD 步骤**（严格先写测试）：
1. `tests/dedup_hasher_test.rs`：sha256 分桶 + 完整字节比对，构造两个不同内容但刻意选的（不追求真碰撞，只测「同 hash 分桶但字节不同」这一分支的正确统计），断言 collisions 计数正确、桶内比对逻辑正确。
2. `tests/normalize_volatile_test.rs`：构造含 `cache_control` 在不同位置的两条「本质相同」消息，断言（a）剥离后两者 canonical 相等（哈希应相同）、（b）剥离出的 overlay 能把干净单元还原回各自原始字节。覆盖「消息里没有易失字段」（overlay 应为空）与「嵌套多层」两种情形。
3. `tests/object_pool_incremental_test.rs`：断言去重表是增量维护（插入 N 个对象，内存/时间复杂度不因为已插入对象数增长而对新插入产生 O(N) 全表扫描——用 `HashMap<[u8;32], BlockLocator>` 实现，O(1) 插入/查找，测试断言用大 N（如 10 万条含 5 万重复）跑在合理时间内，而非真的做复杂度证明，作为回归护栏）。
4. `tests/coldunit_roundtrip_test.rs`（核心）：对 `tests/fixtures/hot_small.db` 的每个 session，走「Phase 1 Entry 解析 → Phase 2 去重 → 写冷单元 → 读冷单元重建 → 与源 canonical 比较」全链路，断言逐 stage canonical 相等、碰撞数为 0。
5. 边界 fixture（承接 Phase 1 的 `edge_cases.json`）：把边界 case 塞进一个假 session 走一遍完整冷单元往返，断言类型等价保持、不做文本/数值归一化（AC1 的边界 fixture 要求）。
6. `tests/blocks_bounded_memory_test.rs`：构造一个人工大 session（例如生成 5000 条含大量重复内容的合成 message，总原始 JSON 若干十 MB），跑 dedup+写冷单元，用 `/proc/self/status` 的 `VmHWM` 断言峰值不随总量线性暴涨到「全量加载」量级；这是趋势护栏，真实大 session 由 MemAvailable/cgroup/PSI 压力基准验收。
7. 用 `analyze.py` 的口径在 `tests/fixtures` 或抽样真实大 session 上跑对照，人工核对压缩比量级与 PoC 报告接近（非自动化断言，作为阶段收尾的人工核查项，AC2 的真正自动化验收留到 Phase 2 收尾对真实 top-3 session 跑一次集成检查，见下）。

**内存策略**（NFR2/R2，本阶段最关键的非功能约束）：
- object pool 的去重表本身只存 `hash → (kind, block_id, offset, length)`，**不**在内存里常驻已压缩或未压缩的完整对象内容（那些数据落盘在 block 里）；因此去重表内存 ≈ `唯一对象数 × 定长元数据`，PoC 实测 1445 条 entry 的 session 唯一对象数千级，元数据几十字节，内存量级可忽略。
  - **完整字节比对的性能路径（minor 修复）**：sha256 桶命中时需拿旧对象原字节做完整比对;若旧对象已压进某 `object_block`,反复解压整块(≤8MB)在高重复度 session(心跳/keepalive 帧)下会造成同块反复解压。缓解：对**当前未 flush 的累积缓冲区**额外保留一份未压缩镜像用于同批次内字节比对(缓冲区本身已有界,不违反内存策略);已 flush 落盘的旧对象命中时才解压对应块。Phase 2 收尾的阈值敏感性测试顺带测「高重复度 session 的解压重放次数」。
- object_block 缓冲区有界（默认 8MB 阈值，可配置），达到阈值立即落盘压缩、清空缓冲，不随 session 总大小增长。
- sse 列式同理：按 block 累积落盘，不整 session 缓存全部 sse 事件。
- 解压侧（`verify.rs`/`reader.rs`）用 zstd 流式 `Decoder` + 显式最大输出尺寸守卫（镜像 Python PoC 的 `max_output_size=512MB` 思路，防解压炸弹/意外的巨大 legacy blob 拖爆内存）。

**依赖**：Phase 1（Entry 模型、Phase 1 spike 结论——若数值 transcode 有精度问题，本阶段落地前必须已有缓解方案）。

**风险**：
- 易失标记剥离集合不全（还有别的逐轮漂移字段未被发现）→ 缓解：Phase 2 收尾对真实大 session 跑一次「剥离前后唯一对象数变化」的量化检查，对照 `fork-structure-findings.md` 的 ~30% 数字，若差距过大（比如剥离后收益远低于 30%），说明可能还有别的漂移字段没抓到，需要回头排查（非阻塞，先记录，可在 Phase 2 收尾时决定是否需要额外一轮源码核实）。
- 分块阈值（8MB）是本计划的经验默认值，不是实测最优值——收尾时应在 Phase 2 出口用真实 top-3 session 跑一次「阈值敏感性」粗测（试 4MB/8MB/16MB 三档看压缩比差异），把结论和最终选定阈值记入代码注释，避免这个数字变成没有依据的魔法数。

**Phase 2 出口条件（供 Phase 3/4 并行开工的冻结接口，复核修复后最终形态）**：
- `coldunit::writer::write_cold_unit<I>(path: impl AsRef<Path>, session_id: &str, entries: I, source_tier: SourceTier) -> Result<ColdUnitHandle, WriteError> where I: IntoIterator<Item = Entry>` 签名冻结（流式消费，NFR2 内存有界）。
- `coldunit::reader::read_cold_unit(path: impl AsRef<Path>) -> Result<AssembledSession, ReadError>` 签名冻结，**但 Phase 3 强制校验闸门应优先使用新增的流式 API**：`coldunit::reader::read_cold_unit_entries(path: impl AsRef<Path>) -> Result<ColdUnitEntryReader, ReadError>`，`ColdUnitEntryReader` 实现 `Iterator<Item = Result<AssembledEntry, ReadError>>`，逐 entry 读取、内存有界（`BlockCaches` 容量上限 8）。`read_cold_unit` 保留供小 session/测试场景使用，内部委托流式 API 实现。
- `AssembledEntry` 字段集合（Phase 2 复核修复后冻结）：`entry_id: String`、`session_id: Option<String>`、`scalars: Map<String, Value>`（**新增**，回填源 `Entry.scalars` 全部标量）、`head_payload: Value`、`stages: Vec<AssembledStage>`、`aux: Vec<AuxFacet>`。
- `ledger` 模块需要的字段集合（session_id、冷单元路径、字节数、校验结果、状态机状态、删源时间）作为一个 `LedgerRecord` 结构体在本阶段末尾定义（哪怕 Phase 5 才实现存储），供 Phase 3/4 依赖同一类型不必等 Phase 5。

**验收**（对应 spec）：
- **AC1**（部分）：抽样 session 归档后语义等价（canonical 比对通过，碰撞数 0），含边界 fixture。**复核后**：roundtrip 测试升级为 `Entry`/`AssembledEntry` 全字段独立地面真值对比（不再只比较 head_payload/stages/aux 三个字段），覆盖 scalars/嵌套 SSE/多 -1 stage 场景。
- **AC2**：对 exp/ 采样 top-3 session（含 1445 条超大会话）整体压缩比 ≥ 20×，且优于 v2 列式+LDM——本阶段收尾必须实际拿真实 top-3 session（`exp/analyze.py --sample 3` 定位到的那几个 session id，与 `head2head-findings.md` 表格一致）跑一次真实集成测试（不是 fixture，是**只读**指向真实 history.db 或其安全拷贝），产出压缩比数字，写入测试输出或一份小结，作为可复现的验收证据。复核修复 blocker（scalars 持久化）后重跑，聚合压缩比 26.85×（原 27.14×，新增数据体积影响 <1%），仍达标。

## 6. Phase 3 — 强制校验闸门 + 删源四闸门 + GC + VACUUM

**状态：已完成**（2026-07-15，实现见 `archiver/src/{session_select,verify,delete,cli}.rs` + `archiver/tests/{session_select_test,session_select_exclude_split_test,dry_run_test,verify_gate_test,delete_pipeline_test,vacuum_lock_test}.rs`；全部测试通过 `cargo test`，共 101 个测试全绿）。

**目标**：落地 FR4（强制无损校验，不可关闭）+ FR5（安全移除+空间回收）的完整删除流水线：dry-run → 强制校验 → 显式确认 → 冷单元已持久化，四闸门俱全才真正删源；删源后处理 `msg_blob` 孤儿 GC、`response_sessions` 处置、事务内级联删除、VACUUM。

**涉及文件**：`src/verify.rs`（补齐为「删除前必过」的强制闸门，不提供绕过开关）、`src/delete.rs`、`src/session_select.rs`（FR3 冷却谓词 + session-atomic 选择，镜像 `coldSessionAtomicIds` 语义）、`src/cli.rs`（接入 `dry-run`/`archive --confirm` 子命令）。

**实现要点（供 Phase 4/5 参照）**：
- `session_select.rs` 的跨层排除用一次 SQL（`GROUP BY ... HAVING ...` + 三个 `NOT EXISTS`）在 HOT 侧一次性排除任何在 ATTACH 的 TIER-1 `archive.db` 的 `entries_v2`/`tier1_locator`/`tier2_manifest` 三张表仍有残留的 session；`tier2_manifest` 是 TIER-2 的权威索引表（`tier2-seal.ts` 写入 `archive-t2-*.db` 时会在同一 `archive.db` 事务内写这张索引），因此排除判定不需要直接扫描/打开 TIER-2 seal 文件本身，只需 ATTACH 一次 `archive.db`。
- `verify.rs` 把原先散落在 `tests/coldunit_roundtrip_test.rs` 里的地面真值组装函数（`entry_to_canonical_value`/`assembled_to_canonical_value`）收编为生产代码的公开函数，新增 `verify_cold_unit_against_source` 做**流式**逐 entry 全字段比对（用 `read_cold_unit_entries` 迭代器，内存有界），供 `delete_session` 内部无条件调用，不提供任何绕过参数。
- `delete.rs` 的四闸门顺序：显式确认（最先，最便宜）→ 强制校验（重新跑一遍，不信任「之前跑过」的声明）→ 冷单元持久化可重读校验（`assert_cold_unit_durable`：用全新连接重新打开冷单元、重新计数）→ 事务内级联删除 + msg_blob 孤儿 GC（复用 `GC_ORPHAN_MSG_BLOB_SQL` 同款「全库 NOT EXISTS 扫描」语义）+ `response_sessions` 清理（采纳「直接清理」而非「记录不清理」）。空间回收拆成独立函数：`incremental_reclaim`（默认路径）与 `full_vacuum_with_disk_check`（运维兜底，含磁盘余量前置检查，用新增依赖 `fs4` 查询可用空间）。R1 并发写锁检测通过识别 `rusqlite::ffi::ErrorCode::DatabaseBusy/DatabaseLocked` 实现，不依赖任何 OS 级 flock（评估过 `nix`/`fs4` 的文件锁 API 后，选择更贴合 SQLite 语义的连接级错误识别，减少依赖面）。
- 新增依赖：`fs4 = "1.1.0"`（磁盘空间查询，供全量 VACUUM 前置检查）。

**TDD 步骤**：
1. `tests/session_select_test.rs`：构造含「部分冷却+部分未冷却」的 fixture session，断言冷却谓词只挑 `MAX(started_at) < cutoff` 且无活动的 session，且是 **session-atomic**（一个 session 的 entry 要么全选要么全不选，镜像 `coldSessionAtomicIds` 的「一个 session 集齐再判断是否够 batch」逻辑）。
2. **`tests/session_select_exclude_split_test.rs`（blocker 修复，共享不变量）**：构造一个「HOT 侧已冷却、但同 `session_id` 在 TIER-1(`archive.db` 的 `entries_v2`/`tier1_locator`)或 TIER-2(`archive-t2-*.db`)仍有残留」的分裂 session fixture，断言 Phase 3 选择器**不会选中它**（用一次 `NOT EXISTS` 跨库查询排除）。理由：若选中，Phase 3 只读到 HOT 部分、canonical 校验只验这半，会通过并不可逆删除 HOT 源，而 TIER-1 残留使该 session 永久不完整（违反 G5/FR7、静默数据损坏）。**分裂 session 完全让渡给 Phase 4 的合并管线处理，Phase 3 只处理三层中仅存于 HOT 的完整 session。** 这条排除是 Phase 3/Phase 4 的**共享不变量**（见 §2），必须在 Phase 2 出口冻结接口时一并明确，否则两个 subagent 各自「干净上下文」独立实现都不会主动想到这个跨表检查。
2. `tests/dry_run_test.rs`：对 fixture 跑 `dry-run`，断言报告的「将删除 entry/session 范围 + 预计回收空间」**包含** msg_blob 孤儿行的预估字节（FR5 明确要求，否则系统性偏小）；断言 dry-run 不改变任何文件（跑完后源库与冷单元目录字节不变，用文件 hash 或 mtime 断言）。
3. `tests/verify_gate_test.rs`：人为构造一个「验证会失败」的场景（篡改冷单元内容或注入一个 Entry 解析 bug），断言：校验失败 → 不删除源 → 返回明确错误（不是静默跳过）。
4. `tests/delete_pipeline_test.rs`（核心，危险操作，只对**拷贝**跑）：
   - 复制 `tests/fixtures/hot_small.db` 到临时目录；跑完整流水线（select → 写冷单元（含内部校验）→ **强制 verify 闸门**（重建 ≡ 源，此时冷单元已存在，才可校验）→ 显式确认 → 事务删除 `entries_v2`（级联验证 `entry_stages`/`req_msg`/`req_aux` 确实被级联清掉）→ `GC_ORPHAN_MSG_BLOB_SQL` 等价 SQL → `response_sessions` 孤儿处置 → `PRAGMA wal_checkpoint(TRUNCATE)` → 空间回收）。
   - **空间回收策略（major 修复）**：HOT `history.db` 已启用 `auto_vacuum=INCREMENTAL`（核实 `connection.ts:64`），上游 `tier1-compact.ts` 收尾也只跑 `PRAGMA incremental_vacuum`。**默认复用增量回收**（`PRAGMA incremental_vacuum`，无需整库排他重写、磁盘/内存开销远小于全量 VACUUM，贴合资源受限硬约束）;全量 `VACUUM` 仅作运维手动兜底子命令,且执行前**必须做磁盘余量前置检查**（剩余磁盘 ≥ 源库大小 × 1.2 才允许,否则报错而非硬跑到 ENOSPC——真实 history.db 16GB,全量 VACUUM 需约等大小临时空间）。record-not-adopted：默认全量 VACUUM——不采纳,理由如上。
   - 断言：删除前后 `msg_blob` 孤儿计数下降到 0（对该 session 相关的 hash）；`response_sessions` 中指向已删 session 的行被清理（或者若选择「不清理，理由无害」则改为断言这条路径被显式记录而非默默留着——**决定**：直接清理更彻底且与 msg_blob 孤儿处置同构，采用「删除已归档 session 对应的 response_sessions 行」而非「记录不清理」，因为清理成本等同 GC 一行 SQL，不采纳「不清理」选项，理由：既然要做，做干净的更符合 long-term-wins，不因为「无害」就不做该做的清理）；VACUUM 后文件实际字节数变小（断言新文件大小 < 删除前，非空判断即可，不要求精确数值）。
   - 断言四闸门缺一不可：分别只做「dry-run」「校验通过但未显式确认」「确认了但冷单元还没落盘完成（模拟半途中断）」三种半途状态，断言这三种情况下真实 `entries_v2` 行都还在（未被删除）。
5. `tests/vacuum_lock_test.rs`（**非条件性最小版**，major/minor 修复）：用 rusqlite 开第二连接持有写锁，断言增量回收/删除在检测到并发写锁时返回明确错误而非静默继续或损坏（R1 的代码级最小防线；「维护窗口执行」是运维流程,代码强制不了,但至少不能在冲突时装作没事）。更极端的并发场景可条件性跳过,但这个最小版必测。

**内存策略**：删除路径本身操作的是行级 DELETE/GC 语句，不涉及大对象加载；批量删除按 session 分批（镜像 `evictBucket`/`migrateEntriesToTier1` 的「分批处理避免长事务」思路），单事务只处理一个 session 的删除，不会因超大 session 而拉长事务持锁时间过久（R1）。

**依赖**：Phase 2（`coldunit::writer`/`reader`、`LedgerRecord` 类型定义）。

**风险**：
- **R1 WAL 长事务**：分 session 短事务缓解；FR6 要求 TS 分层已禁用（运行前置条件检查——`archiver` 启动时可选做一次「探测 history_meta 是否还有 TS 侧活跃标记」的软检查，若检测不到则只能靠文档提醒运维先禁用 TS 分层，不强行阻断，因为「TS 是否禁用」不是本库能可靠探测的运行时状态）。
- **R4 误删（唯一副本）**：四闸门 + 前述半途中断测试是主要防线；此外测试库全部用**拷贝**跑，绝不对开发者机器上的真实 `history.db` 跑删除测试。
- VACUUM 需要整库排他访问，测试环境要注意不要与其它测试并发跑同一临时文件。

**验收**（对应 spec）：
- **AC3**：dry-run 准确预告删除范围+回收空间（含 msg_blob 孤儿）；实删事务内完成；校验未过不删；VACUUM 后文件实际变小。
- **AC4**：删源四闸门齐备；ledger 状态机可从中断点重入（本阶段先验证「四闸门缺一不可」，真正的「ledger 状态机重入」留到 Phase 5，因为 ledger 存储实现在 Phase 5，本阶段只需保证 delete 流程的每一步都是幂等可重跑的原语，不依赖还不存在的 ledger 存储）。

## 7. Phase 4 — 遗留三层吸收

**状态：已完成**（2026-07-16）。cargo test 全绿（`archiver` lib 86 个单测 + 全部 integration 测试文件的非 ignore 用例；两个真实大 seal 文件的重型结构校验按 Phase 2 同款惯例标 `#[ignore]`，release 模式手动跑通验证）。

`src/db/seal_reader.rs` 实现 v1（`sealed_chunk`，人工合成 fixture 覆盖，现网无真实实例）+ v2 两套独立解码路径（v2 又细分两个真实子变体：`archive-t2-*.db` 的「独立 idx 列 + NDJSON 流」与 `archive-0001..0007.db` 的「idx/vals 内嵌单个 JSON 对象」——Phase 0 假设的"v1 遗留格式真实实例"经 Phase 4 复核，实测其表结构与 v2 完全相同，只是 `sealed_column` 缺少独立 `idx` 列，属于 v2 家族的历史子变体，不是教科书 v1；真正的 `sealed_chunk` 格式现网确无样本）；单 entry 读取路径（`stream_ndjson_line_at`）用 `zstd::stream::Decoder` 增量读取 + `memchr` 批量扫描换行符，找到目标行即提前 break，不缓冲整列——相对上游 `zstdDecompressSync` 整列一次性解压是真正的流式改进；批量读取整个 session（`read_all_v2_entries_json`，供 `read_all_sealed_entries`/`merge.rs` 用）改用"每列只解压一次、按行分发给全部 entry"的策略（若循环调用单 entry 读取会导致 O(entries×columns) 重复解压，真实 1381-entry session 上实测会直接卡死）。

`src/db/tier1.rs` 实现 TIER-1 直读分支（复用 `db::hot::read_entry`，两条路径通过集成测试断言产生完全一致结果）+ `tier1_locator` 命中分支（转发到 `seal_reader`，读 `archive-t1-<session>.db`）。

`src/merge.rs` 实现跨 HOT/TIER-1/TIER-2 分裂 session 合并：`collect_session_entries` 收集三层全部 entry、按 `entry_id` 去重（含跨层内容冲突显式报错，而非静默覆盖）、按 `started_at` 排序（需同时兼容 HOT/TIER-1 的 snake_case 与 seal 的 camelCase 字段名——已被集成测试捕获过一次遗漏）。**核心不变量**"合并发生在去重之前"由专门的 A/B 量化对照测试验证（`session_merge_test.rs`：跨层共享内容合并场景 vs 跨层不共享内容场景，比较 `unique_object_count`，前者应严格更小）。

**真实数据发现（Phase 4 实测，供后续维护参考）**：
1. 现网 3 个真实 `archive-t2-*.db` 对应的 session 在 HOT/TIER-1 侧均已被 TS 级联删除（tier2-seal.ts 的正常语义），v2 golden 测试确认无法做"seal vs HOT/TIER-1"强 canonical 比对，按 spec R5 记录的预期退化为结构完整性+类型正确性+无 panic+人工抽查已知字段值的弱校验。
2. 真实 seal 列的压缩/解压比可以极端悬殊：`attempts` 列压缩后仅 8.75MB，解压后达 2.9GB（LDM windowLog=24 高度折叠）——最初按"压缩后文件≤21MB"估算的 1GB 解压上限误伤了合法真实数据，已修正为 8GB（在实测最坏值基础上留安全余量）；这类大文件的完整结构测试按 Phase 2 同款惯例标记 `#[ignore]`（release 模式下数十秒可跑完，已验证），避免拖慢常规 `cargo test` 反馈循环。
3. 现网 `archive.db` 的 `tier1_locator` 表存在但 0 行（尚未触发过 `tier1-compact.ts`），`tier1_locator_branch_test.rs` 用人工合成 fixture 覆盖该分支。

**与 Phase 3 的集成点（本 worktree 未包含 Phase 3 代码）**：`merge.rs` 模块文档详细记录了"吸收后回收"的设想集成方式——合并产出的冷单元（`source_tier=Merged`）走 Phase 3 同一套四闸门删源，**唯一**需要新增（而非复用）的是"删除已吸收的 `archive-t2-*.db` 文件 + 清理对应 `tier2_manifest` 行"这一步（Phase 3 现有行级 SQL 删除机制覆盖不到独立文件），已在 `merge_post_absorption_reclaim_placeholder_test.rs` 里验证了 Phase 4 侧已具备的前置条件（`MergeStats` 携带跨层分布信息、冷单元 `manifest_entry.source_tier` 持久化为 `"merged"`，供 Phase 3/5 识别）。

---

**以下为原始计划内容（保留供参照）**

**目标**：落地 FR7——读 TIER-1 `archive.db`（含 `tier1_locator` 分支到 `archive-t1-*.db` 列式 seal）+ TIER-2 `archive-t2-*.db`（`sealed_column`/`sealed_meta` v1/v2）+ 跨 HOT/TIER-1 分裂 session 合并，统一进 Phase 2 的去重管线重归档。

**涉及文件**：`src/db/tier1.rs`、`src/db/seal_reader.rs`、`src/merge.rs`。

**TDD 步骤**：
1. `tests/seal_reader_v2_golden_test.rs`：对 `tests/golden/archive-t2-*.db`（真实文件的只读拷贝）跑读适配层，反序列化出若干 entry，与——**关键**——同一批 session 若仍存在于 HOT（`1a1428a4`/`e6ffc6de` 两个大 session 目前还在 HOT，尚未被 TS seal，可用它们手动触发一次 TS 侧 seal 生成新鲜 golden，或直接找现网已 seal 的 3 个 session 反查其 HOT 侧是否还有残留数据）比对，若 HOT 侧数据已被 TS 级联删除（`spec.md` §R1 标注的已知情况），退化为「读出来的字段类型正确、结构完整、无 panic」的弱校验 + 人工抽查几条消息内容是否合理（非自动化强校验，记录这一限制，与 head2head-findings 里「未做的铁证对照」呼应，风险已知且已在 spec R5 记录）。
2. `tests/seal_reader_v1_test.rs`：v1 chunk 格式目前现网未必有实例（`SEAL_FILE_RE` 同时兼容 `archive-NNNN.db` 老格式；现网确实存在 `archive-0001..0007.db`，这批就是 v1 遗留！可直接作为 v1 golden fixture 只读拷贝）。断言按 `sessionId` + `indexInSession` 能正确定位到 `V1_CHUNK_SIZE=100` 的分块并解出 entry。
3. `tests/tier1_direct_read_test.rs`：对 fixture `archive.db`（未 compact 的 session）直接读 `entry_stages`，复用 Phase 1 的 HOT 读逻辑（应该是同一份代码路径，因为 schema 相同——这里的 TDD 重点是断言「TIER-1 直读」和「HOT 读」共享同一个函数，不要重复实现）。
4. `tests/tier1_locator_branch_test.rs`：对已 compact 的 session（`tier1_locator` 命中），断言正确跳转到对应 `archive-t1-<session>.db` 走 seal 读适配层（复用第 1 步同一份解码器，只是文件名前缀不同）。
5. `tests/session_merge_test.rs`（核心）：构造一个人为「同一 session_id 部分 entry 在 HOT、部分在 TIER-1」的 fixture，断言合并后的 entry 集合 = 两侧并集、无重无漏（对应 AC7 的合并正确性要求），且合并后走 Phase 2 去重管线产出的冷单元回读等于两侧原始数据的语义并集。
6. 吸收后回收：断言吸收完成、校验通过后，原遗留文件（`archive.db` 中已重归档的行、`archive-t2-*.db` 文件）可以按 Phase 3 的删除闸门回收（复用同一套四闸门，不是另起一套删除逻辑）。

**内存策略（major 修复——不要误读上游为「流式」）**：核实上游 `tier2-archive.ts::readV2Entry` 实为 `zstdDecompressSync(...)` **一次性把整列解压进一个 Buffer**（只是不再把整列 `.toString()`，仅在目标行处切片），**并非流式、非内存有界**。当前真实 seal 文件最大仅 20.9MB，风险小；但 history.db 已 16GB，不能排除未来某 session 的 seal 列长到 GB 级。故 Rust 侧**要做真正的改进而非镜像**：用 `zstd::stream::Decoder` **增量读取**，边解压边扫 NDJSON 行边界，定位到目标行即提前 `break`，不缓冲整列。列为 Phase 4 一条独立 TDD：对人工构造的大 column 做内存峰值断言（峰值 ≪ 整列解压尺寸）。

**依赖**：Phase 2（复用去重管线与冷单元写入）。可与 Phase 3 并行（两者都只依赖 Phase 2，互不依赖）。

**风险**：
- **R5**（已在 spec 标注）：TIER-2 seal 读适配层必须用真实 seal 文件做 golden 测试——本计划已把现网真实文件纳入 fixture 来源，覆盖 v1（`archive-000N.db`）与 v2（`archive-t2-*.db`）两种真实格式，风险缓解到位。
- 跨层合并的「去重范围」问题：FR2/N4 强调「session 内去重、不做跨 session 全局去重」，合并后的完整 session 在去重时应视为**一个** session（HOT 那部分 + TIER-1 那部分的 entry 合到一起去重），这是 D5 修复分裂 session 的本意，不是新决策，只是实现时要注意「合并」发生在「去重」之前，不要先分别对两半各自去重再拼接（那样会丢失跨 HOT/TIER-1 边界的重复消除机会，违背 FR7 的「消除旧格式技术债」目标）。

**验收**（对应 spec）：
- **AC7**：能读取 TIER-1/TIER-2 并无损重归档；跨 HOT/TIER-1 分裂 session 合并为完整 session（entry 集合=并集，无重无漏）；吸收后遗留文件校验通过后回收。

## 8. Phase 5 — 集成收尾（多源 verify + 分裂枚举 + 跨层回收 + 性能 + Ledger）

**状态：已完成**（2026-07-16）。5 块 A-E + 2 minor + clippy 全部落地，`cargo test`（102 个 lib 测试 + 全部 integration 测试非 `#[ignore]` 项）全绿，`cargo clippy --all-targets` 零 warning。实现见 `archiver/src/{verify,session_select,delete,merge,ledger,cli}.rs` + `archiver/tests/{multi_source_verify_test,split_session_enumerator_test,cross_tier_reclaim_test,run_archive_perf_test,idempotent_resume_test,ac5_e2e_benchmark}.rs`。

**A 多源 verify**：`verify::verify_cold_unit_against_sources`（新增 `VerifySources { hot, tier1, tier2_seal_files }`）泛化了原单源 `verify_cold_unit_against_source`——期望集改为三层 `entries_v2`/`tier2_manifest`（经 `seal_reader::read_v2_entry_ids`）的并集，逐 entry 先探测其实际所在层（HOT `entries_v2` 命中 / TIER-1 `entries_v2` 命中 / 遍历 `tier2_seal_files` 找 `entryIds` 命中），再分派到对应读取器（`hot::read_entry`/`tier1::read_tier1_entry`/`seal_reader::read_sealed_entry`）。原单源函数保留为委托实现（hot-only 快捷方式），`delete::delete_session` 无需改动。`tests/multi_source_verify_test.rs` 直接证明修复前的单源调用在 merged 冷单元上必然失败，修复后多源调用通过；并覆盖"某层缺一条 entry"的失败路径。

**B 分裂 session 枚举器**：新增 `session_select::enumerate_tier_only_split_sessions(hot_db_path, tier1_db_path)`，以 TIER-1 `archive.db` 为锚（而非 HOT），对 `entries_v2`/`tier1_locator`/`tier2_manifest` 三张表的 `session_id` 取并集，排除任何在 HOT `entries_v2` 里仍有残留行的 session。与 `select_cold_sessions` 的 `excluded_split_session_ids`（HOT 锚定）互补、不重叠，两者合并才是完整的 merge worklist。

**C 跨层删除 + seal 文件回收**：新增 `delete::delete_merged_or_legacy_session`（`MergedDeleteSources { hot: Option, tier1: Option<(Connection, seal_dir)>, tier2_seal_files: Vec<PathBuf> }` → `MergedDeleteReport`）。复用四闸门（校验用 A 块的多源 verify），删除面覆盖：(a) HOT/TIER-1 各自的行级级联删除（新增 `delete_one_layer_in_transaction`/`run_delete_transaction_optional_tables`，对 `req_msg`/`msg_blob`/`response_sessions` 做存在性探测以兼容精简 TIER-1 库）+ TIER-1 侧额外的 `tier1_locator` 索引行清理；(b) TIER-2 `tier2_manifest` 索引行清理 + seal 独立文件的物理删除（顺序：先清索引再删文件，失败时宁留孤儿文件不留悬空索引）。支持 `hot: None`（B 块枚举出的 tier-only 分裂 session）。

**D run_archive 性能修复**：`cli::run_archive` 改用 `db::hot::list_entry_ids_for_session`（`WHERE session_id = ?`，命中 `idx_entries_v2_session`）替代原先的全库 `list_entry_ids` + 逐条按 session 过滤，复杂度从 O(sessions × total_entries) 降为 O(sessions × 本 session entry 数)。

**E Ledger 持久化 + 幂等 + 可观测**：新增 `ledger::LedgerStore`（独立 sqlite `archiver-ledger.db`，写穿设计：状态转移合法性校验 + 落盘在同一次调用内完成）。`cli::run_archive` 每个 selected session 先查 `LedgerStore::has_reached`（幂等判据：是否已完成到或超过本次运行的目标状态），已完成则跳过；否则走 `Archiving → ArchivedNotDeleted`（写冷单元+校验后）→（若 `confirm`）`Deleted`（删源后）。每个实际执行归档写入的 session 产出 `SessionObservability`（压缩比/去重率/唯一对象数/碰撞数/耗时/内存峰值增量）。新增 CLI 子命令 `ledger-status`（列出全部记录）、`resume`（推进中间态，直接复用 `run_archive` 的幂等判据）。

**2 minor**：(1) `merge.rs` 的 TIER-2 分支 append 前断言 `entry.session_id == 目标 session_id`，不等则报 `MergeError::SealEntrySessionMismatch`（G5 自包含守卫，TIER-2 seal「一个文件一个 session」只是约定不是数据库约束）。(2) `session_select::attach_tier1`/`enumerate_tier_only_split_sessions` 的 ATTACH URI 对含 `?`/`#`/`%`/空格 的路径做百分号转义（`encode_path_for_sqlite_uri`），修复前这类路径会被误解析为 query/fragment 边界。

**clippy 清零**：`cargo clippy --all-targets` 从约 32 条降到 0（useless_conversion/collapsible_if/doc_lazy_continuation/doc_overindented_list_items/should_implement_trait，其中 `UnitKind::from_str` 改名为 `parse_str` 避免与 `std::str::FromStr` 语义混淆）。

**AC5 端到端基准（本 Phase 实测发现并修复一个真实 bug）**：`tests/ac5_e2e_benchmark.rs` 对真实 top-3 跑完整流水线。首次运行发现调用方先把整个 session `collect` 进 `Vec`，把 VmHWM 顶到 9.4GB 并导致 OOM；孤立 writer 基准仍是绿色。改用惰性 iterator 后，历史实测总耗时 540.8s、VmHWM 增量 359.2MB。9.4GB 与 359.2MB 均保留为回归证据；现行验收按运行时压力和 workload-scaled amplification，不使用固定 4GB 门槛。

**AC 达标情况汇总（终审复核修复前的历史初版评估，已被下方章节和本文顶部的内存验收修订覆盖）**：AC1（语义等价，Phase 2）、AC2（压缩比≥20×，Phase 2）、AC3（dry-run/VACUUM，Phase 3）、AC4（四闸门+ledger可从中断点重入，Phase 3+5）当时评估达标；AC5 当时仍使用现已废止的固定 4GB 口径。AC7 当时的评估**有误**（见下）；AC6 当时确实未落地（见下）。

---

## 8.1 终审复核修复（2026-07-16，三项）

项目终审复核发现 2 个 major（非数据丢失，但阻止「宣布完成」）+ 用户批准补 AC6，三项均已完成：

**major #1 —— 接通 AC7 端到端**：终审发现遗留吸收全套（B 枚举器 `enumerate_tier_only_split_sessions`/`merge::collect_session_entries`/A 多源 verify `verify_cold_unit_against_sources`/C 跨层删除 `delete_merged_or_legacy_session`）**只被集成测试驱动，没有任何 CLI 命令串起来**——`run_archive` 只处理 HOT-only session。这意味着现网真实存在的 3 个「只存于 TIER-2 seal、HOT 已删」的 session 根本不会被吸收，落空了 D4/FR7/AC7「吸收三层遗留数据」的硬需求。

**修复**：新增 `cli::run_archive_legacy` + CLI 子命令 `archive-legacy`，串起完整流水线：worklist = `enumerate_tier_only_split_sessions`（只存于 TIER 的 session）∪ `select_cold_sessions::excluded_split_session_ids`（HOT 也有残留的分裂 session）两类枚举去重合并 → `merge::collect_session_entries` 合并三层 → `write_cold_unit(SourceTier::Merged)` → `verify::verify_cold_unit_against_sources` 多源强制校验 →（若 `--confirm`）`delete::delete_merged_or_legacy_session` 跨层回收（含删 seal 文件）。危险红线：默认 dry-run，仅 `--confirm` 才删源；幂等重入复用 `ledger.has_reached`。

修复过程中发现并修复一处真实 bug：判断「是否需要打开 TIER-1 可写连接」原来只看 `entries_v2`/`tier1_locator` 是否有残留，漏了 `tier2_manifest` 索引本身也存在 TIER-1 `archive.db` 里的场景（现网真实案例：`entries_v2`/`tier1_locator` 均无残留，只有 `tier2_manifest` 索引）——已补 `tier1_manifest_has_rows` 判据修复。

**验证**：`tests/archive_legacy_e2e_test.rs` 用 `tests/golden/` 里**真实**的 TIER-2 seal 文件（`archive-t2-16e7d83e-...db`，14 个真实 entry，现网真实密封数据）驱动端到端测试——dry-run 写冷单元不动源、`--confirm` 跨层回收（seal 文件被删 + `tier2_manifest` 清理 + 冷单元完好）、resume 幂等跳过已完成 session。全程只操作 tempdir 里的拷贝，测试断言 `tests/golden` 原始文件 sha256 前后不变（已交叉核实）。

**major #2 —— 删源幂等窗口**：HOT 删除路径 `delete_session` 的 `COMMIT`（源已删）后、调用方把 `ledger` 转移到 `Deleted` 前存在真实的中断窗口——若进程在此时被杀，resume 重跑会因为源已空而报强制校验失败，导致整批 resume 卡死在该 session 上（非数据丢失，冷单元完好、源也确实删干净了，只是流程卡住需要人工干预）。`delete_merged_or_legacy_session` 的跨层删除同理：HOT/TIER-1 各自独立事务、seal 文件独立于数据库行，某一层已删完但其它层未删时被杀，resume 只为"仍有残留"的层构造 `sources`，严格 verify 会因为"冷单元里原属于已删层的 entry 现在哪个 source 都找不到"而报错。

**修复**：(a) `delete_session` 强制校验前新增幂等短路——若「源已完全没有残留行」+「冷单元仍可重新打开且非空」，直接判定为「已完成，本次调用无需重复删除」，返回全零 `DeleteReport`；仍要求冷单元本身可用，防止「源空了就无条件放行」掩盖冷单元丢失这个更严重的问题。(b) 新增 `verify::verify_cold_unit_against_sources_allow_partial`，`delete_merged_or_legacy_session` 改用它——只验证"仍可从当前 `sources` 追溯到的 entry"，跳过已经在之前一次成功调用里验证+删除过的部分，同时仍严格要求当前 `sources` 能追溯到的每一个 entry 必须存在且 canonical 相等（不是绕开校验，只是承认这部分校验已经做过了）。第四闸门 `assert_cold_unit_durable` 的比对基准同步从"本次校验覆盖的子集数量"改为"冷单元自身 `manifest_entry` 总行数"，避免部分重入场景下的假失败。

**验证**：`tests/delete_idempotency_window_test.rs` 覆盖：`delete_session` 源已空时幂等成功（不重复删除）；冷单元缺失时即使源也为空仍报错（防止掩盖冷单元丢失）；跨层删除在"HOT 层已删完、TIER-1/seal 层待删"的部分重入场景下能安全推进剩余层；部分重入场景下仍严格校验"当前 sources 能追溯到"的内容（篡改测试验证不会被宽松校验放过）。

**AC6 补齐（用户已批准）**：新增 `verify::verify_cold_unit_integrity` + CLI 子命令 `verify-integrity`——独立于「与源比对」，只检查冷单元自身的结构完整性（`object_index` 逐条 sha256 校验 + `object_block`/`manifest_block`/`sse_block` 各分块能否解压），不需要任何源连接，可在源已删除之后单独对归档产物运行。sha256 内容寻址天然提供「切片被篡改就必然导致 hash 不匹配」的完整性校验能力（复用 `dedup::hasher::content_hash`）。`tests/verify_integrity_test.rs` 覆盖：正常冷单元通过；人为损坏 `object_block` 报 `ObjectBlockDecompress`；篡改 `object_index.hash` 报 `ObjectHashMismatch`（AC6 核心断言）；`length` 越界报 `ObjectSliceOutOfRange`；CLI 子命令端到端验证。

**三项完成后的 cargo test/clippy 结果**：`cargo test` 全绿（102 个 lib 测试 + 全部 integration 测试非 `#[ignore]` 项，含新增的 `archive_legacy_e2e_test`/`delete_idempotency_window_test`/`verify_integrity_test` 三个文件）；`cargo clippy --all-targets` 零 warning。

**AC1-AC7 最终达标情况（诚实评估）**：
- **AC1**（语义等价）：达标，Phase 2 落地，`coldunit_roundtrip_test.rs` 全字段独立地面真值对比验证。
- **AC2**（压缩比≥20×）：达标，Phase 2 落地，聚合压缩比 26.85×。
- **AC3**（dry-run/VACUUM）：达标，Phase 3 落地。
- **AC4**（四闸门+ledger可从中断点重入）：达标——Phase 3 落地四闸门，Phase 5 E 块落地 ledger 持久化，本轮 major #2 修复补齐了"删源提交与 ledger 推进之间的中断窗口"这个此前未覆盖的具体重入场景，`delete_idempotency_window_test.rs` 端到端验证。
- **AC5**（端到端≤5min + 运行时内存压力守卫）：达标；固定 4GB RSS 标准已废止，真实数据基准继续记录 VmHWM，并断言未进入 critical 压力。
- **AC6**（完整性校验命令）：达标（本轮补齐），`verify-integrity` CLI + `verify_integrity_test.rs` 验证「损坏一个 block→报错」。
- **AC7**（遗留吸收+跨层合并+吸收后回收）：**达标（本轮修复前实际不达标，只是集成测试层面看似覆盖，真正的 CLI 端到端入口此前缺失）**——`archive-legacy` 命令 + `archive_legacy_e2e_test.rs` 用真实 golden seal 文件验证了从枚举到回收的完整链路，这是本次终审复核最重要的发现：**AC 达标不能只看"底层机制是否被集成测试覆盖"，必须确认存在真实可调用的端到端入口**。

---



**以下为原始计划内容（保留供参照）**

> **范围扩写（2026-07-16 合并态复核发现）**：Phase 3/4 并行分支合并后,merged-state review 用「假装 Phase 5 编排器走完整链路」的第一人称模拟,暴露出 3 个 major + 2 minor 级**集成缝**——它们不是合并缺陷,而是两个并行分支各自按「HOT 单源」假设写、而 Phase 4 产出「Merged 多层」单元所致的真实接合工作。**Phase 5 不是「只接 ledger」,而是 5 块工作**(A-E)。若按「只接 ledger」估算会严重不足,且 merged 冷单元会永远过不了删源闸门。

**目标**：把 Phase 3(删源)与 Phase 4(吸收)在合并态真正闭合,再接 ledger 状态机、幂等、可观测。落地 FR5/FR7/NFR5/NFR6 + AC4/AC7 端到端。

### A. 多源 verify(major,阻断 merged 回收)
- 现状 `verify::verify_cold_unit_against_source` 是**单源**签名(只查一个 conn 的 `entries_v2 WHERE session_id`,逐 entry 走 `hot::read_entry`)。Merged 冷单元的 entry 是 HOT+TIER-1+TIER-2 并集,单源 verify 必然 `EntryCountMismatch`/`SourceEntryRead` 失败 → merged 单元**永远过不了删源第二闸门** → 「吸收进冷单元但源永不回收」。
- **改**:泛化为多源 verify——期望集 = 三层 `entries_v2 WHERE session_id` 并集(TIER-2 走 tier2_manifest);逐 entry 按其来源 tier 分派到 `tier1::read_tier1_entry`/`seal_reader::read_sealed_entry` 而非只 `hot::read_entry`。Hot-only session 退化为现有单源路径。
- 测试:对一个 merged 冷单元的多源 verify 通过;人为让某层缺一条 entry → verify 失败不放行。

### B. 分裂 session 枚举器(major,漏无 HOT 残留的分裂 session)
- 现状 `session_select::select_cold_sessions` 只枚举 HOT `entries_v2`;`excluded_split_session_ids` 是 HOT 锚定、仅诊断用。**只存在于 TIER-1/TIER-2、HOT 已被 TS 级联删的分裂 session**(现网 3 个真实 t2 seal 正是此类)既不在 selected 也不在 excluded → **没有任何枚举器**把它交给 merge。
- **加**:独立的分裂/遗留 session 枚举器,以 archive.db 的 `entries_v2`/`tier1_locator`/`tier2_manifest` 为锚(而非 HOT),产出 merge 的 worklist。明确 merge worklist ≠ `excluded_split_session_ids`。
- 测试:构造只存于 TIER 的 session,断言被枚举器捕获并交给 merge。

### C. 跨层删除 + seal 文件回收(minor→需骨架)
- 现状 `delete::delete_session` 是**单库单 session 行级删除**,覆盖不到 TIER-1 的 entries_v2/entry_stages/tier1_locator 行、以及 TIER-2 seal **独立文件**。merge.rs 自述「唯一需新增」的「删 archive-t2-*.db 文件 + 清 tier2_manifest 行」在合并态只有文档+占位测试、无接口骨架。
- **加**:merged/遗留 session 吸收校验通过后,回收面 = (a) TIER-1 archive.db 内该 session 的级联行 + tier1_locator;(b) TIER-2 seal 独立文件删除 + tier2_manifest 行清理;(c) archive-t1-*.db 列式文件(若有)。复用四闸门(dry-run/校验/确认/持久化),但删除动作扩到多库+文件系统。危险红线同 Phase 3(只对拷贝测)。
- 测试:merged session 吸收+回收全链路(拷贝),断言三层源都清干净、seal 文件被删、冷单元完好。

### D. run_archive 性能修复(major perf)
- 现状 `cli.rs::run_archive` 对每个 selected session 都 `list_entry_ids`(全库)+ 对全库每 entry `read_entry` 再按 session 过滤 → O(sessions × total_entries),真实 16GB 库上不可用。合并态已有 Phase 4 的 `hot::list_entry_ids_for_session`(按 session 取 id)未被复用。
- **改**:run_archive 改用 `list_entry_ids_for_session(conn, session_id)`。D 的收益直接影响 E 的 AC5 端到端基准能否达标。

### E. Ledger + 幂等 + 可观测(原 Phase 5)
- `src/ledger.rs`:独立 sqlite(`archiver-ledger.db`),表 `ledger(session_id PK, cold_unit_path, bytes, verify_result, state, archived_at, deleted_at, source_tiers)`,状态机 `archiving→archived-not-deleted→deleted`,非法转移拒绝。
- 把 delete.rs/merge.rs 每步改为「先查 ledger 状态,跳过已完成」实现幂等重入。
- CLI `status`/`resume` 子命令。可观测:每 session 报告含压缩比/去重率/碰撞数/耗时/内存峰值。

### 收尾:2 个 minor + clippy
- merge 的 TIER-2 分支 append 前断言 `entry.session_id == 目标 session_id`(不等报错,守 G5 自包含,never-swallow)。
- `session_select::attach_tier1` 的 ATTACH URI 对含特殊字符路径做编码/参数化(健壮性)。
- 统一清 clippy warning(约 20 条风格类),保持零 warning 基线。

**TDD 步骤**：
1. A 多源 verify 测试(merged 通过 / 缺 entry 不放行)。
2. B 分裂枚举器测试(只存于 TIER 的 session 被捕获)。
3. C 跨层删除+seal 回收全链路测试(拷贝,三层清干净)。
4. D run_archive 改 per-session 取 id(小 fixture 行为不变 + 复杂度回归护栏)。
5. `tests/ledger_state_machine_test.rs`：合法/非法状态转移。
6. `tests/idempotent_resume_test.rs`（核心）：`archived-not-deleted` 后进程被杀,重跑不重复写、继续走到 `deleted`、与一次性跑完等价。对 delete 与吸收两条路径各测。
7. `tests/observability_test.rs`：报告含压缩比/去重率/碰撞数/耗时/内存峰值字段。
8. CLI 收尾:`status` 列状态、`resume` 推进中间态。
9. **`tests/e2e_ac5_benchmark`（AC5 端到端复核）**：对真实 top-3 session 跑一次**完整流水线**(select→写冷单元→强制 verify→确认→删除→ledger)的端到端计时+压力基准(`--release`，VmHWM 仅记录；MemAvailable/cgroup/PSI 判级)，AC5 ≤5min 且不得进入 critical 压力。含 D 性能修复后复测。此为一次性基准+记录,不进 CI 单测。

**依赖**：Phase 3、Phase 4（都需完成，串行收尾）。

**风险**：
- Phase 3/4 并行开发时，若各自对「什么算完成」的判断标准没有对齐 ledger 的状态定义，接入时可能出现语义缝隙（例如 Phase 4 的「吸收完成」是否等同 Phase 3 语境下的「archived-not-deleted」）——缓解：Phase 2 出口条件里已冻结 `LedgerRecord` 类型，Phase 3/4 在各自阶段内部就应该按这个类型的字段命名思考「我这一步对应哪个状态」，减少 Phase 5 集成时的返工。
- 幂等重入的测试覆盖面：中断点可能出现在任意步骤之间（写冷单元中途、删源事务中途、GC 中途），不可能穷举所有中断点；缓解：优先覆盖「两个阶段边界」（写完冷单元但未删源、删完主库但未 GC、GC 完但未 VACUUM）这几个业务上有意义的中断点，而不是随机字节级中断。

**验收**（对应 spec）：
- **AC4**（补完 Phase 3 未覆盖的部分）：ledger 状态机可从中断点重入。
- **NFR5**：可观测输出齐备。
- **NFR6**：幂等/可恢复。

## 9. 跨阶段的非功能验收落点（避免遗漏）

| 非功能需求 | 落点 |
|---|---|
| NFR1 无损（sha256+完整字节比对） | Phase 2 §5 TDD 步骤 1 |
| NFR2 性能与内存有界 | Phase 2 §5「内存策略」+ Phase 2 出口的阈值敏感性粗测；AC5 的「单 session ≤5min、运行时不进入 critical 压力」需要对 exp 最大档 session 跑完整基准，组合 MemAvailable、cgroup v2、PSI，并保留 `/usr/bin/time -v`/VmHWM 作为观测 |
| AC5 具体数值 | Phase 2 收尾先测「压缩核」孤立路径；**AC5 的最终验收在 Phase 5 的端到端基准**（select→写→双重 verify→删除→ledger 完整流水线，见 Phase 5 步骤 5），避免只信孤立路径数字漏掉集成开销回归。均为一次性基准+记录到 `docs/archiver/` 下，不进 CI 单测（跑分钟级、几百 MB～GB 级数据）。**已完成**：`tests/ac5_e2e_benchmark.rs` 实测发现并修复了 `run_archive` 提前物化 `Vec<Entry>` 的真实内存 bug（孤立路径基准测不出集成层 bug 的活例子），修复后 540.8s/359.2MB 达标。 |
| NFR3 归档持久性+第四闸门（冷单元已落持久存储） | Phase 3 delete pipeline 的「确认」之后、「删源」之前插入一步显式检查（例如 fsync 后的文件存在性+可重新读出校验一次，作为「已落持久存储」的操作化定义——这是本计划对 spec「已落持久存储」的具体化解释，若与用户理解的「持久存储」不同（例如用户设想的是「已同步到异地备份」），需要在评审时确认；本计划默认解释为「本机文件系统 fsync 落盘且可重读校验」，**未包含**异地备份，因为 spec 未提及备份目标位置，这是一个待确认的小缺口，非阻塞，先按最小合理解释实现） |
| AC6 完整性校验命令 + 格式版本兼容 | Phase 2 的 `object_index`/`sha256` 天然支持逐 object 校验；`format_version` 分派骨架已在 Phase 2 建好；Phase 5 的 CLI 收尾补一个 `archiver verify-integrity <cold-unit>` 子命令 + 一个「人为损坏一个 block 再跑校验」的测试。**未完成**：Phase 5 A-E 五块清单未包含这条 CLI 收尾（原 TDD 步骤 8 只列了 `status`/`resume`），底层机制已具备且 `verify_gate_test.rs` 已验证「篡改→校验失败」核心逻辑，但缺一个独立的 `verify-integrity` CLI 入口——已记录为已知缺口，非阻塞，供后续补齐。 |
| NFR7 并发安全 | Phase 0 的 `fs2` 建议锁 + Phase 3 的短事务分批 + FR6 的运行前置检查 |

## 10. 待确认的小缺口（非阻塞，供评审/用户确认）

以下几点是实现细节层面的假设，均不改变 spec 的目标/验收边界，按`deliver-something-when-blocked`原则先给出最小合理假设继续推进，评审时请重点看这几条是否与预期一致：

1. **aux 是否纳入内容寻址去重**（本计划 §5 决定「纳入」）——spec FR2 未明确排除，本计划按 against-YAGNI 精神纳入，成本低（多一个 `kind`）。
2. **response_sessions 处置策略**（本计划 §6 决定「直接清理」而非「记录不清理」）——spec FR5 原文列了两个选项「删除…或明确记录不清理」，本计划选了更彻底的一个。
3. **NFR3「已落持久存储」的操作化定义**（本计划 §9 解释为「本机 fsync+可重读校验」，不含异地备份）——spec 未指定备份目标，按最小合理范围实现。
4. **object block 阈值 8MB** 是经验默认值，Phase 2 收尾会用真实数据做敏感性粗测但不是穷举最优化，最终数字会记入代码注释供后续调优。

## 11. 未采纳方案记录（record-not-adopted 补充，本计划新增的，spec 已有的不重复）

- **独立仓库存放 rust crate**：不采纳，理由见 §1。
- **冷单元容器用自建二进制框架而非 SQLite**：不采纳，理由见 §5.1。
- **object pool 用「全池整体一次性 zstd」或「逐对象 zstd」**：均不采纳，理由见 §5.1（分块折中）。
- **duckdb-rs/arrow-rs 做 sse 列式**：不采纳，D2 不需要在线查询，自定义紧凑格式已足够，见 §1 依赖清单说明。

## 12. merge-archive（增量合并冷单元归档,2026-07-16 新增）

**状态：已完成**（2026-07-16）。实现见 `archiver/src/{merge_archive,cli,main}.rs`；测试见 `archiver/src/merge_archive.rs`（6 个单测）+ `archiver/tests/merge_archive_cli_test.rs`（2 个 CLI 端到端测试）；`cargo test`（126 个非 ignore 测试，含新增 8 个）全绿，`cargo clippy --all-targets` 零 warning。

**动机**:同一 session 可能被多次归档(如从 history.db 首跑 + 从移走的 history-v2 再跑),产生多份冷单元。实测同一 session_id 的两份冷单元 **entry_id 完全不相交**(322 vs 1445,是同一 session 历史的不同片段)、**对象 hash 有大量共享**(9006 个)。因内容寻址,合并是**无损且省空间**的并集,不该用「分两目录」这种防覆盖 hack。

**实现要点**:
- 新增 `AssembledEntry → Entry`（及 `AssembledStage → StagePayload`）的 `From` 转换（`coldunit/reader.rs`）。字段逐一核对：`entry_id→id`/`session_id`/`scalars`/`head_payload` 直接搬运，`stages: Vec<AssembledStage>` 逐条转换（`stage`/`attempt_index`/`payload` 三字段完全对齐），`aux` 两侧类型相同直接搬运——**无字段丢失**，属于纯粹的表示层转换。往返无损单测 `coldunit::reader::tests::assembled_entry_to_entry_roundtrip_is_lossless`：构造含 scalars/stage/sse/aux 的 Entry → 写冷单元 → 读回 → 转回 Entry → 与源 `entries_canonical_eq` 比较。
- 新增 `src/merge_archive.rs`：`run_merge_archive(sources, dest, jobs)` 枚举全部 source 目录的 `<session_id>.db`（排除 `archiver-ledger.db`），跨 session 用 rayon 线程池并行（复用 `cli::run_archive_parallel` 的单 session 失败不中止整批模式，失败汇总进 `Vec<SessionFailure>`）；单 session 内用 `read_cold_unit_entries` 流式读每份冷单元 → 转 `Entry` → 按 `entry_id` 去重（**直接复用** `merge::entries_content_equal`，改为 `pub(crate)` 导出，不重新实现 canonical 比较；冲突显式报 `ConflictingDuplicateEntry`）→ 按 `merge::started_at_of`（同样 `pub(crate)` 导出复用）排序 → `write_cold_unit` 写 dest（内容寻址去重自动坍缩共享对象）。
- **dest 已存在同名冷单元的处理（kick-off §4 的开放问题，本实现选择"幂等纳入"）**：若 dest 已有该 session 的冷单元，先把旧文件 rename 为临时名、连同其它 source 一起参与本次合并（旧内容视为一个额外的"冷单元来源"），成功后删除临时文件；失败则把旧文件 rename 回原位，不丢失数据。这样重复合并同一批 source 幂等（不产生重复 entry），追加新 source 目录再合并也能正确并入已有 dest 内容。
- ledger 合并：`merge_ledgers(sources, dest_ledger_path)` 把各 source 的 `archiver-ledger.db` 记录写入 dest ledger，按 `ledger::state_rank`（同样改为 `pub(crate)` 复用）取状态更完整的一份；这是独立于冷单元合并的辅助步骤（冷单元合并不依赖 ledger 内容判断幂等，只看 dest 是否已有同名文件 + ledger `has_reached(ArchivedNotDeleted)` 短路优化）。
- **内存有界**：单 session 内只需记住"已见 entry_id → merged 下标"的 `HashMap`（千级 entry、几十字节/条，可忽略）；不同 session 完全独立，不跨 session 累积状态；不把所有 session 的所有 entry 一次性物化。
- CLI 子命令 `merge-archive --source <dir>（可多次）--dest <dir> [--jobs N]`（`cli.rs`/`main.rs`），`--ledger-db` 未单独暴露——ledger 路径固定为 `<dest>/archiver-ledger.db`（与 `archive`/`archive-legacy` 子命令的默认约定一致），如需自定义可在后续迭代按需求补充。
- **危险性**：只读 source（含 dest 里已有的旧冷单元）+ 只写 dest；**不删除任何 source 文件**——合并后是否删除 source 由用户手动决定，代码不做任何删除。

**TDD 覆盖**：往返无损（1）；`merges_disjoint_entry_id_cold_units_into_union`（并集 + 对象共享去重 + verify-integrity 通过）；`conflicting_content_across_sources_is_rejected_not_silently_overwritten`；`merging_same_source_twice_is_idempotent`；`multiple_sessions_are_merged_independently`；`ledgers_merge_keeps_more_advanced_state`；CLI 端到端 `merge_archive_cli_merges_two_sources_into_dest`/`merge_archive_cli_rerun_is_idempotent`。

**未采纳/已知限制**：`--ledger-db` 自定义路径未暴露为 CLI 参数（record-not-adopted：非本次 kick-off 硬性要求，dest 固定路径已覆盖当前用例，若后续需要自定义可平移复用 `archive` 子命令的同款 `Option<PathBuf>` 参数模式）。

**用途**:合并现有 `~/.local/share/copilot-api/{cold_units,cold_units_v2}` 为单一归档目录（**未执行**——按 kick-off 要求，真实目录留给用户自行运行 `archiver merge-archive --source ~/.local/share/copilot-api/cold_units --source ~/.local/share/copilot-api/cold_units_v2 --dest <新目录>`）。

---

**以下为原始设计（保留供参照）**

**设计**:新子命令 `merge-archive --source <dir>... --dest <dir> [--jobs N]`,增量内容寻址合并:
- 枚举所有 source 目录里的 session_id(每目录 `<session_id>.db` + `archiver-ledger.db`)。
- 每个 session_id:跨 source 收集其全部冷单元 → `read_cold_unit_entries` 流式读 AssembledEntry → 转 Entry → 按 entry_id 并集去重(**复用 merge.rs 的 entry_id 去重 + 内容冲突报错语义 `ConflictingDuplicateEntry`**)→ `write_cold_unit` 写到 dest(内容寻址去重自动坍缩共享对象)。
- 合并各 source 的 ledger 到 dest ledger。
- 无损:合并后 entry 集合 = 各 source 并集;`verify-integrity` 通过。
- 需新增 `AssembledEntry → Entry` 转换(字段近同:entry_id→id,AssembledStage→StagePayload)。
- 内存有界(流式);`--jobs` 复用并行编排。
- 幂等:重复合并同一 source 结果不变。

**用途**:合并现有 `~/.local/share/copilot-api/{cold_units,cold_units_v2}` 为单一归档目录。
