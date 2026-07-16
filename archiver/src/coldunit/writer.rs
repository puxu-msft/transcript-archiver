//! 冷单元写入：把一个 session 的全部 [`crate::model::Entry`] 通过去重核
//! （`crate::dedup`）+ 单元抽取（`crate::model::message`）+ sse 列式
//! （`crate::sse`）落盘成一个自包含的 SQLite 冷单元文件。
//!
//! **v2 架构（plan.md §5.1 v2 决策）**：manifest（entry 的 ref 结构）与 sse 事件列不再平铺成未压缩关系行（v1 的问题：128 万行 `manifest_ref` + 34.6 万行 `sse_event`，把去重核已坍缩的重复又以「引用行」形式存回来，AC2 压缩比只有 2.35×），而是像 `object_block` 一样——每个 entry 的 ref 结构/sse 事件列编码成 msgpack 帧，累积到阈值再整体 zstd 压缩落 `manifest_block`/`sse_block`，用 `manifest_locator`/`sse_locator` 记录 `entry_id → (block_id, offset, length)`。
//!
//! **Phase 2 出口接口**（冻结，供 Phase 3/4 依赖，见 `write_cold_unit`/`crate::coldunit::reader::read_cold_unit` 的函数签名）。

use std::collections::HashMap;
use std::path::Path;

use rusqlite::Connection;
use thiserror::Error;

use crate::coldunit::blocks::BlockLocator;
use crate::coldunit::codec::{BlockCodecError, compress_block, decompress_block};
use crate::coldunit::entry_block_buffer::EntryBlockBuffer;
use crate::coldunit::format::{self, DEFAULT_BLOCK_THRESHOLD_BYTES, FormatError};
use crate::coldunit::manifest_model::{
    EntryManifest, EntrySseEvents, ManifestAuxEntry, ManifestRefEntry, ManifestStageEntry,
    SseEventEntry,
};
use crate::dedup::hasher::canonical_msgpack;
use crate::dedup::object_pool::{FlushedReader, InsertOutcome, ObjectPool};
use crate::ledger::SourceTier;
use crate::memory_pressure::{
    MemoryPressureConfig, MemoryPressureError, MemoryPressureLevel, MemoryPressureMonitor,
};
use crate::model::Entry;
use crate::model::message::{UnitKind, extract_units};
use crate::normalize::strip_volatile;
use crate::sse::{extract_sse_columns, should_inline_raw};

/// 写入相关的错误。
#[derive(Debug, Error)]
pub enum WriteError {
    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error(transparent)]
    Format(#[from] FormatError),

    #[error(transparent)]
    Codec(#[from] BlockCodecError),

    #[error(
        "去重核检测到 sha256 哈希碰撞（哈希相同但字节不同）：kind={kind:?}，这是 NFR1 明确要求上报而非静默处理的严重异常"
    )]
    HashCollisionDetected { kind: UnitKind },

    #[error(
        "单个 stage 内出现了多处 sseEvents（当前实现假设每个 (entry, attempt) 至多一处，见 writer.rs 模块文档已知限制）：entry_id={entry_id}, stage={stage}"
    )]
    MultipleSseOccurrencesUnsupported { entry_id: String, stage: String },

    #[error("manifest/sse msgpack 编码失败: {0}")]
    ManifestEncode(#[source] rmp_serde::encode::Error),

    #[error("读取已落盘对象字节失败（冷单元内部一致性异常，可能已损坏）: {0}")]
    FlushedRead(#[from] crate::dedup::object_pool::FlushedReadError),

    #[error("内存压力守卫中止冷单元写入: {0}")]
    MemoryPressure(#[from] MemoryPressureError),

    #[error("冷单元写入失败后清理未完成文件也失败（原错误: {original}；清理错误: {cleanup}）")]
    CleanupAfterFailure {
        original: Box<WriteError>,
        #[source]
        cleanup: std::io::Error,
    },
}

/// 一个 session 的归档统计（NFR5 可观测字段的一部分，供调用方汇总进
/// [`crate::ledger::LedgerRecord`]）。
#[derive(Debug, Clone, Default)]
pub struct WriteStats {
    pub entry_count: usize,
    pub unique_object_count: usize,
    pub collisions: u64,
    pub source_bytes: u64,
    pub cold_unit_bytes: u64,
}

impl WriteStats {
    pub fn compression_ratio(&self) -> Option<f64> {
        if self.cold_unit_bytes == 0 {
            None
        } else {
            Some(self.source_bytes as f64 / self.cold_unit_bytes as f64)
        }
    }
}

/// 冷单元写入句柄：一次 [`write_cold_unit`] 调用的结果。
///
/// **Phase 2 出口接口（冻结）**：Phase 3（删源）/ Phase 4（遗留吸收）
/// 依赖此类型判断归档是否成功、拿到统计数据写入 ledger，不依赖内部实现
/// 细节。
#[derive(Debug, Clone)]
pub struct ColdUnitHandle {
    pub path: std::path::PathBuf,
    pub stats: WriteStats,
}

/// 从 sqlite 连接读取已 flush 对象字节的实现，供 [`ObjectPool`] 在完整
/// 字节比对时调用。带一个**多槽**「最近解压的 block」缓存（见
/// [`FlushedBlockCache`]），避免高重复度 session（心跳/keepalive 帧）
/// 反复解压同一个 block（plan.md §5 minor 修复的落地）。
///
/// **性能修复历史**：最初只缓存「最近一次」单个 block（假设命中大多落在
/// 同一个块），但真实数据里一个 entry 内会依次处理多种 `kind`
/// （message/tool/headers/sse_raw/aux……），每种 kind 各自的已落盘对象
/// 分布在不同 block 里——单槽缓存在 kind 切换时必然失效，导致同一批
/// 几个 block 被反复解压。实测：写到 700+ 条 entry 后，仅这一处 cache
/// miss 就在几百个 entry 上产生超过 15 万次 block 解压（`object_block`
/// 每块 ≤8MB，解压耗时几毫秒到十几毫秒不等，累积起来单 session 慢了几
/// 分钟）。改为多槽（按 `block_id` 缓存多个已解压 block，容量有界）后，
/// 同一批 kind 交替出现时各自的最近块都能被缓存命中。
struct SqliteFlushedReader<'a> {
    conn: &'a Connection,
    cache: &'a mut FlushedBlockCache,
}

impl<'a> FlushedReader for SqliteFlushedReader<'a> {
    fn read_flushed_bytes(
        &mut self,
        locator: BlockLocator,
    ) -> Result<Vec<u8>, crate::dedup::object_pool::FlushedReadError> {
        let block_bytes = self.cache.get_or_load(locator.block_id, self.conn)?;
        let start = locator.offset as usize;
        let end = start + locator.length as usize;
        Ok(block_bytes[start..end].to_vec())
    }
}

/// 已落盘 `object_block` 的解压结果缓存：容量有界的多槽缓存（FIFO 淘汰，
/// 而非严格 LRU——足够应对「几种 kind 循环往复」的访问模式，实现简单，
/// 复杂度换来的边际收益不明显）。
///
/// 内存有界（NFR2）：`object_block` 本身受 8MB 累积阈值约束，
/// `MAX_CACHED_BLOCKS` 个槽 × 8MB ≈ 数十 MB 上限，与 session 总大小无关。
pub struct FlushedBlockCache {
    slots: std::collections::VecDeque<(i64, Vec<u8>)>,
    capacity: usize,
}

/// 缓存槽数：覆盖 `UnitKind` 的全部变体（message/tool/system_block/
/// headers/sse_raw/aux/skeleton/scalars，共 8 种），每种 kind 在同一时刻
/// 最多只有一个「当前正在被命中」的已落盘 block，8 个槽足以让一个 entry
/// 内部按 kind 轮转时全部命中缓存，不需要为了极端场景过度加大容量
/// （容量越大，最坏情况内存占用越高，见上）。
const MAX_CACHED_BLOCKS: usize = 8;

impl FlushedBlockCache {
    pub fn new() -> Self {
        Self {
            slots: std::collections::VecDeque::with_capacity(MAX_CACHED_BLOCKS),
            capacity: MAX_CACHED_BLOCKS,
        }
    }

    fn clear(&mut self) {
        self.slots.clear();
    }

    /// 返回指向缓存内已解压字节的**借用**，不做任何拷贝（性能关键——见
    /// 下方「性能修复」说明）。
    ///
    /// **性能修复（第二轮）**：多槽缓存本身在「命中哪个块」上是对的，
    /// 但最初的 `get_or_load` 签名返回 `Vec<u8>`（拥有所有权），意味着
    /// **每次命中都要 clone 一整个已解压 block**（最大 8MB）——调用方
    /// 其实只需要其中几十到几百字节的一个切片。真实数据里一个 entry 的
    /// `client_request`/`effective_source`/`upstream_request` 三个 stage
    /// 各含上千个 message 引用，命中同一个已落盘 `message` kind block
    /// 上千次，每次都克隆整块 → 单 entry 仅这一处开销就到了 140ms+ 量级，
    /// 是真正的瓶颈（比最初的「缓存未命中导致重复解压」问题更隐蔽，但
    /// 数量级相当）。改为返回借用，调用方在返回值生命周期内直接切片，
    /// 不产生任何额外分配。
    ///
    /// **never-swallow-errors 修复（Phase 2 复核 minor 3）**：此前用
    /// `.expect()` 处理「block 行查不到」/「解压失败」——这两种情形在
    /// 冷单元文件损坏时是可预见的，必须以 `Result` 传播给调用方（最终
    /// 传到 `WriteError::FlushedRead`），而不是让整个进程 panic。
    fn get_or_load(
        &mut self,
        block_id: i64,
        conn: &Connection,
    ) -> Result<&Vec<u8>, crate::dedup::object_pool::FlushedReadError> {
        if let Some(pos) = self.slots.iter().position(|(id, _)| *id == block_id) {
            // 命中：不改变其在队列中的位置（FIFO 淘汰，简单起见不做
            // 严格 LRU 的“命中后提到最新”，见结构体文档）。
            return Ok(&self.slots[pos].1);
        }

        let compressed: Vec<u8> = conn
            .query_row(
                "SELECT zstd_blob FROM object_block WHERE block_id = ?1",
                [block_id],
                |row| row.get(0),
            )
            .map_err(|e| {
                crate::dedup::object_pool::FlushedReadError(format!(
                    "object_block 行不存在（block_id={block_id}）：{e}"
                ))
            })?;
        let decompressed = decompress_block(&compressed).map_err(|e| {
            crate::dedup::object_pool::FlushedReadError(format!(
                "已落盘 block 解压失败（block_id={block_id}）：{e}"
            ))
        })?;

        if self.slots.len() >= self.capacity {
            self.slots.pop_front();
        }
        self.slots.push_back((block_id, decompressed));
        Ok(&self.slots.back().unwrap().1)
    }
}

impl Default for FlushedBlockCache {
    fn default() -> Self {
        Self::new()
    }
}

/// `manifest_buffer`/`sse_buffer` 内部定位键。`manifest_locator` 目前只用
/// `entry_id`（一个 entry 一条 manifest 记录，含其全部 stage）；
/// `sse_locator` 用 `(entry_id, stage, attempt_index)` 三元组——**Phase 2
/// 复核 minor 1 修复**：`__head__` 伪 stage 与 leg-independent 真实
/// stage（如 `client_response`）都用 `attempt_index = -1`，若定位键只有
/// `(entry_id, attempt_index)` 二元组，两者同时携带 sseEvents 时会在
/// `sse_locator` 主键上冲突（同一个 entry 的两条记录抢同一个主键，第二次
/// INSERT 直接失败，整个 session 写入中断）。加入 `stage` 消除这个冲突，
/// 与真实数据里 `client_response`/`upstream_response` 等多个 stage 各自
/// 独立携带 sseEvents 的场景一致。
type LocatorKey = (String, String, i64);

/// 一个 session 的写入会话：持有 sqlite 连接 + object pool 状态 + v2 的
/// manifest/sse 分块缓冲。
pub struct SessionWriter {
    conn: Connection,
    object_pool: ObjectPool,
    next_block_id: i64,
    next_manifest_block_id: i64,
    next_sse_block_id: i64,
    sse_type_ids: HashMap<String, i64>,
    next_sse_type_id: i64,
    flushed_block_cache: FlushedBlockCache,
    source_bytes: u64,
    estimate_source_bytes: bool,
    manifest_buffer: EntryBlockBuffer<String>,
    sse_buffer: EntryBlockBuffer<LocatorKey>,
    pressure_monitor: MemoryPressureMonitor,
}

impl SessionWriter {
    /// 在 `path` 处新建一个空冷单元文件并初始化 schema。若文件已存在会
    /// 报错（避免误覆盖已归档的冷单元——归档流程的幂等重入是 Phase 5
    /// ledger 的职责，Phase 2 这里保持「新建失败即失败」的保守行为）。
    pub fn create(path: impl AsRef<Path>, session_id: &str) -> Result<Self, WriteError> {
        Self::create_with_threshold(path, session_id, DEFAULT_BLOCK_THRESHOLD_BYTES)
    }

    /// 供阈值敏感性测试等场景自定义 block 阈值（同时应用于 object_block
    /// 与 manifest_block/sse_block，v2 三者共用同一套分块策略）。
    pub fn create_with_threshold(
        path: impl AsRef<Path>,
        session_id: &str,
        threshold_bytes: usize,
    ) -> Result<Self, WriteError> {
        Self::create_with_options(path, session_id, threshold_bytes, None, &[])
    }

    fn create_with_source_bytes(
        path: impl AsRef<Path>,
        session_id: &str,
        source_bytes: u64,
    ) -> Result<Self, WriteError> {
        Self::create_with_options(
            path,
            session_id,
            DEFAULT_BLOCK_THRESHOLD_BYTES,
            Some(source_bytes),
            &[],
        )
    }

    /// 与 [`Self::create_with_source_bytes`] 相同，但额外接受一批
    /// `(key, value)` 键值对，原样写进 `cold_meta`（`INSERT INTO cold_meta
    /// (k, v) VALUES (?, ?)`，一 key 一行）——供
    /// `archive-orphans` 子命令标记「这个 session_id 是归档器合成的、
    /// 原始数据里对应 entry 的 `session_id` 全部是 NULL/空字符串」，见
    /// `crate::session_select::GENERATED_SESSION_ID_META_KEY`/
    /// `crate::session_select::ORIGINAL_SESSION_ID_NULL_META_KEY` 的文档。
    ///
    /// **不影响任何 entry 的 `session_id`**：本函数只在冷单元级别的
    /// `cold_meta` 表追加行，`write_entry` 写入 `manifest_entry` 时仍然
    /// 使用调用方传入的每个 `Entry.session_id` 原样值——容器
    /// session_id（含是否标记为"生成的"）与每个 entry 自己的
    /// session_id 是两个完全独立的存储位置，互不覆盖（无损性核心）。
    fn create_with_source_bytes_and_extra_meta(
        path: impl AsRef<Path>,
        session_id: &str,
        source_bytes: u64,
        extra_meta: &[(&str, &str)],
    ) -> Result<Self, WriteError> {
        Self::create_with_options(
            path,
            session_id,
            DEFAULT_BLOCK_THRESHOLD_BYTES,
            Some(source_bytes),
            extra_meta,
        )
    }

    fn create_with_options(
        path: impl AsRef<Path>,
        session_id: &str,
        threshold_bytes: usize,
        source_bytes: Option<u64>,
        extra_meta: &[(&str, &str)],
    ) -> Result<Self, WriteError> {
        let path = path.as_ref();
        if path.exists() {
            return Err(WriteError::Sqlite(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("冷单元文件已存在，拒绝覆盖: {}", path.display())),
            )));
        }
        let conn = Connection::open(path)?;
        format::create_schema(&conn)?;
        conn.execute(
            "INSERT INTO cold_meta (k, v) VALUES ('session_id', ?1)",
            [session_id],
        )?;
        for (key, value) in extra_meta {
            conn.execute(
                "INSERT INTO cold_meta (k, v) VALUES (?1, ?2)",
                rusqlite::params![key, value],
            )?;
        }
        // 整个 session 的写入在一个事务内完成：单条 INSERT 默认各自
        // autocommit，逐条 fsync 会让哪怕几十条记录的 session 也慢到
        // 分钟级；批量写入用单一事务，收尾统一提交 + 一次性
        // wal_checkpoint（NFR2 性能要求；Phase 2 收尾真实数据基准发现，
        // 这一处从「逐条 autocommit」改为「单事务」把 1445-entry 级
        // session 的写入耗时从分钟级降到秒级）。
        conn.execute("BEGIN IMMEDIATE", [])?;
        Ok(Self {
            conn,
            object_pool: ObjectPool::new(threshold_bytes),
            next_block_id: 1,
            next_manifest_block_id: 1,
            next_sse_block_id: 1,
            sse_type_ids: HashMap::new(),
            next_sse_type_id: 1,
            flushed_block_cache: FlushedBlockCache::new(),
            source_bytes: source_bytes.unwrap_or(0),
            estimate_source_bytes: source_bytes.is_none(),
            manifest_buffer: EntryBlockBuffer::new(threshold_bytes),
            sse_buffer: EntryBlockBuffer::new(threshold_bytes),
            pressure_monitor: MemoryPressureMonitor::system(MemoryPressureConfig::default()),
        })
    }

    /// 写入一个 entry（含其 head_payload 作为一个伪 stage `__head__` +
    /// 全部真实 stage + aux facet + `scalars` 整体标量）。
    pub fn write_entry(
        &mut self,
        entry: &Entry,
        source_tier: SourceTier,
    ) -> Result<(), WriteError> {
        match self.pressure_monitor.ensure_not_critical()? {
            MemoryPressureLevel::Elevated | MemoryPressureLevel::Unknown => {
                self.flushed_block_cache.clear();
            }
            MemoryPressureLevel::Normal => {}
            MemoryPressureLevel::Critical => unreachable!("critical 必须返回错误"),
        }
        if self.estimate_source_bytes {
            self.source_bytes += estimate_entry_source_bytes(entry);
        }
        let started_at = entry.scalars.get("started_at").and_then(|v| v.as_i64());
        let ended_at = entry.scalars.get("ended_at").and_then(|v| v.as_i64());
        let model = entry
            .scalars
            .get("model")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let status = entry
            .scalars
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();

        self.conn.execute(
            "INSERT INTO manifest_entry (entry_id, session_id, started_at, ended_at, model, status, source_tier) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                entry.id,
                entry.session_id,
                started_at,
                ended_at,
                model,
                status,
                source_tier_str(source_tier),
            ],
        )?;

        // **Phase 2 复核 blocker 修复**：`Entry.scalars`（`entries_v2` 除
        // id/session_id 外的全部标量列，含 input_tokens/output_tokens/
        // cache_read/cache_creation/reasoning_tokens/usage_normalized/
        // stop_reason/duration_ms/client_stream_open_ms/prev_req_id 等
        // 诊断标量 + DAG 父指针）此前只挑了 4 个字段写进 `manifest_entry`
        // 的索引列（供审计/人工核对），其余 ~31 列从未持久化到任何可
        // 重建位置——v2 初版误以为「manifest_entry 的几个索引列 = 标量
        // 的全部」，实则 `manifest_entry` 只是**派生的审计视图**，不是
        // 标量的权威副本。现在把 `scalars` 整体（canonical msgpack）作为
        // 一个 `kind=scalars` 去重单元持久化，`scalars_obj_id` 记入
        // `EntryManifest`，reader 读回后回填 `AssembledEntry.scalars`，
        // 与源 `Entry.scalars` 做 canonical 比较（见
        // `tests/coldunit_roundtrip_test.rs` 的全字段独立地面真值对比）。
        let scalars_value = serde_json::Value::Object(entry.scalars.clone());
        let scalars_obj_id = self.insert_unit(UnitKind::Scalars, &scalars_value)?;

        let mut manifest_stages = Vec::with_capacity(entry.stages.len() + 1);
        let mut pending_sse: Vec<EntrySseEvents> = Vec::new();

        // head_payload 统一当作伪 stage `__head__`（attempt_index -1）
        // 处理——legacy 行的完整 entry 本体、新行的 head-meta 摘要都走
        // 同一条流水线，不特殊化（见 writer.rs 模块文档）。
        let (head_manifest_stage, head_sse) =
            self.process_stage_payload(&entry.id, "__head__", -1, &entry.head_payload)?;
        manifest_stages.push(head_manifest_stage);
        if let Some(sse) = head_sse {
            pending_sse.push(sse);
        }

        for stage in &entry.stages {
            let (manifest_stage, sse) = self.process_stage_payload(
                &entry.id,
                &stage.stage,
                stage.attempt_index,
                &stage.payload,
            )?;
            manifest_stages.push(manifest_stage);
            if let Some(sse) = sse {
                pending_sse.push(sse);
            }
        }

        let mut manifest_aux = Vec::with_capacity(entry.aux.len());
        for aux in &entry.aux {
            let obj_id =
                self.insert_unit(UnitKind::Aux, &serde_json::Value::String(aux.text.clone()))?;
            manifest_aux.push(ManifestAuxEntry {
                source: aux.source.clone(),
                obj_id,
            });
        }

        let entry_manifest = EntryManifest {
            entry_id: entry.id.clone(),
            scalars_obj_id,
            stages: manifest_stages,
            aux: manifest_aux,
        };
        self.append_entry_manifest(&entry.id, &entry_manifest)?;

        for sse in pending_sse {
            self.append_sse_events(sse)?;
        }

        Ok(())
    }

    /// 处理一个 stage payload：抽取单元 → 去重 → 剥离易失标记 → 组装成
    /// [`ManifestStageEntry`]；若含 sseEvents，额外返回待写入的
    /// [`EntrySseEvents`]（调用方决定何时 append）。
    fn process_stage_payload(
        &mut self,
        entry_id: &str,
        stage: &str,
        attempt_index: i64,
        payload: &serde_json::Value,
    ) -> Result<(ManifestStageEntry, Option<EntrySseEvents>), WriteError> {
        let result = extract_units(payload);

        if result.sse_occurrences.len() > 1 {
            return Err(WriteError::MultipleSseOccurrencesUnsupported {
                entry_id: entry_id.to_string(),
                stage: stage.to_string(),
            });
        }

        let skeleton_obj_id = self.insert_unit(UnitKind::Skeleton, &result.skeleton)?;

        let mut refs = Vec::with_capacity(result.units.len());
        for unit in &result.units {
            let (clean_value, overlay) = strip_volatile(&unit.value);
            let obj_id = self.insert_unit(unit.kind, &clean_value)?;
            refs.push(ManifestRefEntry {
                array_key: unit.array_key.clone(),
                ref_index: unit.ref_index as i64,
                obj_id,
                overlay: if overlay.is_empty() {
                    None
                } else {
                    Some(overlay)
                },
            });
        }

        let manifest_stage = ManifestStageEntry {
            stage: stage.to_string(),
            attempt_index,
            skeleton_obj_id,
            refs,
        };

        let sse_events = if let Some(occurrence) = result.sse_occurrences.first() {
            let columns = extract_sse_columns(&occurrence.events);
            let mut events = Vec::with_capacity(columns.len());
            for col in &columns {
                let type_id = col
                    .type_name
                    .as_ref()
                    .map(|name| self.get_or_create_sse_type_id(name))
                    .transpose()?;

                let (raw_obj_id, raw_inline): (Option<i64>, Option<Vec<u8>>) = match &col.raw {
                    None => (None, None),
                    Some(raw) if should_inline_raw(raw) => (None, Some(raw.as_bytes().to_vec())),
                    Some(raw) => {
                        let obj_id = self.insert_unit(
                            UnitKind::SseRaw,
                            &serde_json::Value::String(raw.clone()),
                        )?;
                        (Some(obj_id), None)
                    }
                };

                let extra_json = if col.extra.is_empty() {
                    None
                } else {
                    Some(serde_json::to_string(&col.extra).expect("serde_json::Map 序列化不应失败"))
                };

                events.push(SseEventEntry {
                    seq: col.seq,
                    offset_ms: col.offset_ms,
                    type_id,
                    raw_obj_id,
                    raw_inline,
                    extra_json,
                });
            }
            Some(EntrySseEvents {
                entry_id: entry_id.to_string(),
                stage: stage.to_string(),
                attempt_index,
                pointer: occurrence.pointer.clone(),
                events,
            })
        } else {
            None
        };

        Ok((manifest_stage, sse_events))
    }

    fn get_or_create_sse_type_id(&mut self, type_name: &str) -> Result<i64, WriteError> {
        if let Some(id) = self.sse_type_ids.get(type_name) {
            return Ok(*id);
        }
        let id = self.next_sse_type_id;
        self.next_sse_type_id += 1;
        self.conn.execute(
            "INSERT INTO sse_type_dict (type_id, type_name) VALUES (?1, ?2)",
            rusqlite::params![id, type_name],
        )?;
        self.sse_type_ids.insert(type_name.to_string(), id);
        Ok(id)
    }

    /// 插入一个去重单元：canonical 化 → 哈希 → 查重（含完整字节比对）→
    /// 若是新内容则追加进对应 kind 的累积缓冲区；若缓冲区达到 flush
    /// 阈值则立即压缩落盘。返回 `obj_id`（v2 整数代理键）。
    fn insert_unit(
        &mut self,
        kind: UnitKind,
        value: &serde_json::Value,
    ) -> Result<i64, WriteError> {
        let outcome = {
            let mut reader = SqliteFlushedReader {
                conn: &self.conn,
                cache: &mut self.flushed_block_cache,
            };
            self.object_pool.insert(kind, value, &mut reader)?
        };

        let obj_id = match outcome {
            InsertOutcome::Inserted { obj_id, .. } | InsertOutcome::Deduplicated { obj_id, .. } => {
                obj_id
            }
            InsertOutcome::HashCollision { .. } => {
                return Err(WriteError::HashCollisionDetected { kind });
            }
        };

        if self
            .object_pool
            .buffers_mut()
            .buffer_mut(kind)
            .should_flush()
        {
            self.flush_object_kind(kind)?;
        }

        Ok(obj_id)
    }

    /// 把某个 kind 当前累积的缓冲区整体压缩落盘为一个新 `object_block`，
    /// 并把该批次内全部对象的定位写入 `object_index`（含 `obj_id`）、
    /// 更新 object pool 的去重表状态（Buffered → Flushed）。
    ///
    /// **性能关键（Phase 2 收尾真实数据基准发现并修复的根因之一）**：
    /// `to_flush` 直接来自 `KindBuffer::take_buffer()` 返回的「本批次
    /// 追加过的哈希列表」（O(本批次对象数)），而不是扫描整个
    /// `DedupTable`（O(session 至今全部唯一对象数)）。
    fn flush_object_kind(&mut self, kind: UnitKind) -> Result<(), WriteError> {
        self.pressure_monitor.ensure_not_critical()?;
        let (raw_bytes, to_flush) = self
            .object_pool
            .buffers_mut()
            .buffer_mut(kind)
            .take_buffer();
        if raw_bytes.is_empty() {
            return Ok(());
        }

        let block_id = self.next_block_id;
        self.next_block_id += 1;

        let compressed = compress_block(&raw_bytes)?;
        self.conn.execute(
            "INSERT INTO object_block (block_id, kind, zstd_blob) VALUES (?1, ?2, ?3)",
            rusqlite::params![block_id, kind.as_str(), compressed],
        )?;

        for (hash, offset, length) in &to_flush {
            let obj_id = self
                .object_pool
                .dedup_table()
                .get(hash)
                .map(|(id, _)| id)
                .expect("刚插入的 hash 必须存在于 dedup_table");
            self.conn.execute(
                "INSERT INTO object_index (obj_id, hash, kind, block_id, offset, length) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![obj_id, hash.to_vec(), kind.as_str(), block_id, *offset as i64, *length as i64],
            )?;
        }
        for (hash, offset, length) in to_flush {
            self.object_pool.mark_flushed(
                &hash,
                BlockLocator {
                    block_id,
                    offset,
                    length,
                },
            );
        }

        Ok(())
    }

    /// 把一个 entry 的 [`EntryManifest`] 编码成 msgpack 帧，追加进
    /// `manifest_buffer`；达到阈值则立即 flush。
    fn append_entry_manifest(
        &mut self,
        entry_id: &str,
        manifest: &EntryManifest,
    ) -> Result<(), WriteError> {
        let bytes = rmp_serde::to_vec(manifest).map_err(WriteError::ManifestEncode)?;
        self.manifest_buffer.append(entry_id.to_string(), &bytes);
        if self.manifest_buffer.should_flush() {
            self.flush_manifest_buffer()?;
        }
        Ok(())
    }

    /// 把一个 entry+attempt 的 [`EntrySseEvents`] 编码成 msgpack 帧，追加
    /// 进 `sse_buffer`；达到阈值则立即 flush。
    fn append_sse_events(&mut self, sse: EntrySseEvents) -> Result<(), WriteError> {
        let key: LocatorKey = (sse.entry_id.clone(), sse.stage.clone(), sse.attempt_index);
        let bytes = rmp_serde::to_vec(&sse).map_err(WriteError::ManifestEncode)?;
        self.sse_buffer.append(key, &bytes);
        if self.sse_buffer.should_flush() {
            self.flush_sse_buffer()?;
        }
        Ok(())
    }

    fn flush_manifest_buffer(&mut self) -> Result<(), WriteError> {
        self.pressure_monitor.ensure_not_critical()?;
        let (raw_bytes, batch) = self.manifest_buffer.take_buffer();
        if raw_bytes.is_empty() {
            return Ok(());
        }
        let block_id = self.next_manifest_block_id;
        self.next_manifest_block_id += 1;

        let compressed = compress_block(&raw_bytes)?;
        self.conn.execute(
            "INSERT INTO manifest_block (block_id, zstd_blob) VALUES (?1, ?2)",
            rusqlite::params![block_id, compressed],
        )?;
        for (entry_id, offset, length) in batch {
            self.conn.execute(
                "INSERT INTO manifest_locator (entry_id, block_id, offset, length) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![entry_id, block_id, offset as i64, length as i64],
            )?;
        }
        Ok(())
    }

    fn flush_sse_buffer(&mut self) -> Result<(), WriteError> {
        self.pressure_monitor.ensure_not_critical()?;
        let (raw_bytes, batch) = self.sse_buffer.take_buffer();
        if raw_bytes.is_empty() {
            return Ok(());
        }
        let block_id = self.next_sse_block_id;
        self.next_sse_block_id += 1;

        let compressed = compress_block(&raw_bytes)?;
        self.conn.execute(
            "INSERT INTO sse_block (block_id, zstd_blob) VALUES (?1, ?2)",
            rusqlite::params![block_id, compressed],
        )?;
        for ((entry_id, stage, attempt_index), offset, length) in batch {
            self.conn.execute(
                "INSERT INTO sse_locator (entry_id, stage, attempt_index, block_id, offset, length) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![entry_id, stage, attempt_index, block_id, offset as i64, length as i64],
            )?;
        }
        Ok(())
    }

    /// 收尾：flush 全部剩余（未达阈值）缓冲区，记录统计信息，返回冷单元
    /// 句柄。消费 `self`（写入会话一次性使用，收尾后连接关闭）。
    pub fn finish(mut self, path: std::path::PathBuf) -> Result<ColdUnitHandle, WriteError> {
        let remaining_kinds = self.object_pool.buffers_mut().kinds_non_empty();
        for kind in remaining_kinds {
            self.flush_object_kind(kind)?;
        }
        self.flush_manifest_buffer()?;
        self.flush_sse_buffer()?;

        self.conn.execute(
            "INSERT INTO cold_meta (k, v) VALUES ('object_count', ?1)",
            [self.object_pool.unique_count().to_string()],
        )?;
        self.conn.execute(
            "INSERT INTO cold_meta (k, v) VALUES ('collisions', ?1)",
            [self.object_pool.total_collisions().to_string()],
        )?;

        let unique_object_count = self.object_pool.unique_count();
        let collisions = self.object_pool.total_collisions();
        let source_bytes = self.source_bytes;

        // 提交整个 session 的写入事务（见 `create_with_threshold()` 的
        // BEGIN IMMEDIATE 注释），随后做一次 fsync 落盘：显式 checkpoint
        // + 关闭连接，确保数据真正写入磁盘（NFR3「已落持久存储」的
        // 一部分；完整的「可重读校验」由调用方在 finish 返回后另行执行
        // 一次只读打开+读取，见 Phase 3 的第四闸门实现，Phase 2 只保证
        // 这里的写入路径本身是 fsync 过的）。`PRAGMA wal_checkpoint`
        // 返回一行结果（busy/log/checkpointed 三个整数），必须用
        // query_row 而非 execute。
        self.pressure_monitor.ensure_not_critical()?;
        self.conn.execute("COMMIT", [])?;
        self.conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))?;
        drop(self.conn);

        let cold_unit_bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);

        Ok(ColdUnitHandle {
            path,
            stats: WriteStats {
                entry_count: 0, // 由调用方（write_cold_unit）填充真实值
                unique_object_count,
                collisions,
                source_bytes,
                cold_unit_bytes,
            },
        })
    }
}

fn source_tier_str(tier: SourceTier) -> &'static str {
    match tier {
        SourceTier::Hot => "hot",
        SourceTier::Tier1 => "tier1",
        SourceTier::Tier2 => "tier2",
        SourceTier::Merged => "merged",
    }
}

/// 粗略估算一个 entry 的源字节数（用于压缩比统计分母）：head blob 的 canonical msgpack 长度 + 全部 stage payload 的 canonical msgpack 长度 + 全部 aux 文本长度。这是一个近似值（不是原始 zstd blob 的精确字节数，那个数字调用方——若需要——可从 `entries_v2.blob_gz`/`entry_stages.blob_gz` 的 `LENGTH()` 直接查库获得，更贴近"现状磁盘占用"口径；这里的口径是"解压后的逻辑字节数"，用于观察去重前后的逻辑膨胀比，两者含义不同，Phase 2 收尾的真实压缩比验收采用查库口径，见集成测试）。
fn estimate_entry_source_bytes(entry: &Entry) -> u64 {
    let mut total = canonical_msgpack(&entry.head_payload).len() as u64;
    for stage in &entry.stages {
        total += canonical_msgpack(&stage.payload).len() as u64;
    }
    for aux in &entry.aux {
        total += aux.text.len() as u64;
    }
    total
}

/// **Phase 2 出口接口（冻结）**：把一个 session 的全部 entry 写成一个
/// 自包含的冷单元 SQLite 文件。
///
/// **接口设计要点（NFR2 内存有界，Phase 2 收尾真实数据基准发现并修复的
/// 问题）**：`entries` 是 `IntoIterator<Item = Entry>`（**流式消费**，逐个
/// 取出立即写入并丢弃），而不是 `&[Entry]`。原因：真实超大 session
/// （如 exp 采样的 1445-entry session）每个 entry 的 `messages`/`system`
/// 等字段包含几乎整段增长的对话历史（Claude Code 每轮重发整段对话），
/// 若调用方先把整个 session 的全部 `Entry` collect 进一个 `Vec`，内存
/// 占用会随 entry 数近似平方增长。把接口改成流式消费后，任意时刻只有
/// 「当前正在处理的一个 entry」常驻内存。
///
/// 冻结签名（v2 未改变）：
/// ```ignore
/// pub fn write_cold_unit<I>(
///     path: impl AsRef<Path>,
///     session_id: &str,
///     entries: I,
///     source_tier: SourceTier,
/// ) -> Result<ColdUnitHandle, WriteError>
/// where
///     I: IntoIterator<Item = Entry>;
/// ```
pub fn write_cold_unit<I>(
    path: impl AsRef<Path>,
    session_id: &str,
    entries: I,
    source_tier: SourceTier,
) -> Result<ColdUnitHandle, WriteError>
where
    I: IntoIterator<Item = Entry>,
{
    let path = path.as_ref().to_path_buf();
    let mut writer = SessionWriter::create(&path, session_id)?;
    let mut entry_count = 0usize;
    for entry in entries {
        if let Err(error) = writer.write_entry(&entry, source_tier) {
            drop(writer);
            return cleanup_incomplete_cold_unit(&path, error);
        }
        entry_count += 1;
        // `entry` 在此处作用域结束时被 drop，其内部的 messages/stages
        // 等大字段不会累积到下一次循环——这是流式接口内存有界的关键。
    }
    let mut handle = match writer.finish(path.clone()) {
        Ok(handle) => handle,
        Err(error) => return cleanup_incomplete_cold_unit(&path, error),
    };
    handle.stats.entry_count = entry_count;
    Ok(handle)
}

/// 与 [`write_cold_unit`] 相同，但 `source_bytes` 使用调用方从源库直接
/// 统计的压缩 blob 物理字节，`compression_ratio()` 因此表示冷单元相对
/// 现有磁盘 payload 的压缩比；同时跳过对每个完整 payload 的额外
/// canonical MsgPack pass。
pub fn write_cold_unit_with_source_bytes<I>(
    path: impl AsRef<Path>,
    session_id: &str,
    entries: I,
    source_tier: SourceTier,
    source_bytes: u64,
) -> Result<ColdUnitHandle, WriteError>
where
    I: IntoIterator<Item = Entry>,
{
    let path = path.as_ref().to_path_buf();
    let mut writer = SessionWriter::create_with_source_bytes(&path, session_id, source_bytes)?;
    let mut entry_count = 0usize;
    for entry in entries {
        if let Err(error) = writer.write_entry(&entry, source_tier) {
            drop(writer);
            return cleanup_incomplete_cold_unit(&path, error);
        }
        entry_count += 1;
    }
    let mut handle = match writer.finish(path.clone()) {
        Ok(handle) => handle,
        Err(error) => return cleanup_incomplete_cold_unit(&path, error),
    };
    handle.stats.entry_count = entry_count;
    Ok(handle)
}

/// 与 [`write_cold_unit_with_source_bytes`] 相同，但额外接受一批
/// `extra_meta`（`(key, value)`），原样写入 `cold_meta`——供
/// `archive-orphans` 子命令标记「本冷单元的容器 session_id 是归档器
/// 合成的，不是原始遥测数据里存在过的值」（见
/// `crate::session_select::GENERATED_SESSION_ID_META_KEY`/
/// `crate::session_select::ORIGINAL_SESSION_ID_NULL_META_KEY`）。
///
/// **无损性不受影响**：`extra_meta` 只追加进 `cold_meta`（容器级元数据
/// 表），`write_entry` 写入 `manifest_entry` 时仍然使用每个
/// `Entry.session_id` 的原始值——生成的容器 id 与标记不会覆盖任何一个
/// entry 自己的 `session_id`（与 [`write_cold_unit_with_source_bytes`]
/// 的无损性保证完全一致，只是多存了两行审计元数据）。
pub fn write_cold_unit_with_source_bytes_and_extra_meta<I>(
    path: impl AsRef<Path>,
    session_id: &str,
    entries: I,
    source_tier: SourceTier,
    source_bytes: u64,
    extra_meta: &[(&str, &str)],
) -> Result<ColdUnitHandle, WriteError>
where
    I: IntoIterator<Item = Entry>,
{
    let path = path.as_ref().to_path_buf();
    let mut writer = SessionWriter::create_with_source_bytes_and_extra_meta(
        &path,
        session_id,
        source_bytes,
        extra_meta,
    )?;
    let mut entry_count = 0usize;
    for entry in entries {
        if let Err(error) = writer.write_entry(&entry, source_tier) {
            drop(writer);
            return cleanup_incomplete_cold_unit(&path, error);
        }
        entry_count += 1;
    }
    let mut handle = match writer.finish(path.clone()) {
        Ok(handle) => handle,
        Err(error) => return cleanup_incomplete_cold_unit(&path, error),
    };
    handle.stats.entry_count = entry_count;
    Ok(handle)
}

fn cleanup_incomplete_cold_unit(
    path: &Path,
    original: WriteError,
) -> Result<ColdUnitHandle, WriteError> {
    match std::fs::remove_file(path) {
        Ok(()) => Err(original),
        Err(cleanup) if cleanup.kind() == std::io::ErrorKind::NotFound => Err(original),
        Err(cleanup) => Err(WriteError::CleanupAfterFailure {
            original: Box::new(original),
            cleanup,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn minimal_entry(id: &str) -> Entry {
        Entry {
            id: id.to_string(),
            session_id: Some("s1".to_string()),
            scalars: serde_json::Map::new(),
            head_payload: json!({"messages": [{"role": "user", "content": id}]}),
            stages: Vec::new(),
            aux: Vec::new(),
        }
    }

    #[test]
    fn create_rejects_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cold.db");
        std::fs::write(&path, b"existing").unwrap();
        let result = SessionWriter::create(&path, "s1");
        assert!(result.is_err());
    }

    #[test]
    fn critical_pressure_mid_write_rolls_back_and_cleanup_removes_partial_unit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cold.db");
        let mut writer = SessionWriter::create(&path, "s1").unwrap();
        writer
            .write_entry(&minimal_entry("e1"), SourceTier::Hot)
            .unwrap();
        writer.pressure_monitor = MemoryPressureMonitor::system(MemoryPressureConfig {
            critical_available_ratio: 1.0,
            critical_psi_some_avg10: f64::INFINITY,
            critical_psi_full_avg10: f64::INFINITY,
            ..MemoryPressureConfig::default()
        });

        let error = writer
            .write_entry(&minimal_entry("e2"), SourceTier::Hot)
            .unwrap_err();
        assert!(matches!(error, WriteError::MemoryPressure(_)));
        drop(writer);
        let cleanup = cleanup_incomplete_cold_unit(&path, error).unwrap_err();
        assert!(matches!(cleanup, WriteError::MemoryPressure(_)));
        assert!(!path.exists());
    }
}
