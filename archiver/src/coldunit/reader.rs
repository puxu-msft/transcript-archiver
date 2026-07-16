//! 冷单元读取：把一个冷单元 SQLite 文件重建回可与源 [`crate::model::Entry`]
//! 做 canonical 比较的结构（供 [`crate::verify`] 驱动 FR4 强制无损校验）。
//!
//! **v2 架构**（plan.md §5.1 v2 决策）：每个 entry 的 ref 结构/sse 事件列
//! 不再是 `manifest_ref`/`sse_event` 平铺关系行，而是 msgpack 帧压在
//! `manifest_block`/`sse_block` 里，先按 `manifest_locator`/`sse_locator`
//! 定位到 `(block_id, offset, length)`，惰性解压对应 block、切片出该
//! entry 的帧、再 msgpack 解码。对象本身（message/tool/skeleton/scalars/…）
//! 通过 `obj_id`（整数代理键）经 `object_index` 定位到 `object_block`，
//! 与 v1 相同的模式，只是引用从 32 字节 hash 变成 4-8 字节整数。
//!
//! **Phase 2 出口接口（冻结）**：`read_cold_unit`/`read_cold_unit_entries`
//! 的函数签名 + `AssembledEntry`/`AssembledSession` 的字段集合，供
//! Phase 3/4 依赖（见模块级文档）。

use std::collections::{HashMap, VecDeque};
use std::path::Path;

use rusqlite::Connection;
use serde_json::{Map, Value};
use thiserror::Error;

use crate::coldunit::blocks::BlockLocator;
use crate::coldunit::codec::{BlockCodecError, decompress_block};
use crate::coldunit::format::{self, FormatError};
use crate::coldunit::manifest_model::EntryManifest;
use crate::memory_pressure::{
    MemoryPressureConfig, MemoryPressureError, MemoryPressureLevel, MemoryPressureMonitor,
};
use crate::model::message::rebuild_from_skeleton;
use crate::model::{Entry, StagePayload};
use crate::normalize::{ApplyOverlayError, apply_overlay};
use crate::sse::{SseEventColumnar, rebuild_sse_events};

#[derive(Debug, Error)]
pub enum ReadError {
    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error(transparent)]
    Format(#[from] FormatError),

    #[error(transparent)]
    Codec(#[from] BlockCodecError),

    #[error("object_index 引用了不存在的 obj_id（冷单元可能已损坏）: {obj_id}")]
    MissingObject { obj_id: i64 },

    #[error("manifest_locator 引用了不存在的 entry_id（冷单元可能已损坏）: {entry_id}")]
    MissingManifestLocator { entry_id: String },

    #[error("overlay 贴回失败（entry_id={entry_id}, stage={stage}）: {source}")]
    OverlayApply {
        entry_id: String,
        stage: String,
        #[source]
        source: ApplyOverlayError,
    },

    #[error("scalars 不是 JSON object（冷单元可能已损坏）: entry_id={entry_id}")]
    ScalarsNotObject { entry_id: String },

    #[error("sse_type_dict 缺少被事件引用的 type_id（冷单元可能已损坏）: {type_id}")]
    MissingSseType { type_id: i64 },

    #[error("manifest msgpack 解码失败: {0}")]
    ManifestDecode(#[source] rmp_serde::decode::Error),

    #[error("unit msgpack 解码失败: {0}")]
    UnitDecode(#[source] rmp_serde::decode::Error),

    #[error("内存压力守卫中止冷单元读取: {0}")]
    MemoryPressure(#[from] MemoryPressureError),
}

/// 重建出的一个 stage payload。
#[derive(Debug, Clone, PartialEq)]
pub struct AssembledStage {
    pub stage: String,
    pub attempt_index: i64,
    pub payload: Value,
}

/// 重建出的一个 entry（供与源 [`crate::model::Entry`] 做 canonical 比较）。
///
/// **Phase 2 复核 blocker 修复**：新增 `scalars` 字段，回填源
/// `Entry.scalars`（`entries_v2` 除 id/session_id 外的全部标量列）——
/// v2 初版只把 4 个标量镜像进 `manifest_entry` 的索引列，其余标量从未
/// 持久化，`AssembledEntry` 也没有对应字段接住，导致这些标量在
/// canonical 校验里「结构上不可见」、删源后永久丢失。
#[derive(Debug, Clone, PartialEq)]
pub struct AssembledEntry {
    pub entry_id: String,
    pub session_id: Option<String>,
    /// 回填的 `Entry.scalars`（见 [`crate::model::Entry::scalars`]）。
    pub scalars: Map<String, Value>,
    /// 重建出的 head_payload（对应写入时的伪 stage `__head__`）。
    pub head_payload: Value,
    pub stages: Vec<AssembledStage>,
    pub aux: Vec<crate::model::AuxFacet>,
}

/// 重建出的整个 session。
#[derive(Debug, Clone, PartialEq)]
pub struct AssembledSession {
    pub session_id: String,
    pub entries: Vec<AssembledEntry>,
}

impl From<AssembledStage> for StagePayload {
    /// `AssembledStage → StagePayload`：字段一一对应（`stage`/
    /// `attempt_index`/`payload`），无损（§12 merge-archive 需要把
    /// 冷单元读回的 `AssembledEntry` 转回可再次喂给
    /// `coldunit::writer::write_cold_unit` 的 [`Entry`]）。
    fn from(stage: AssembledStage) -> Self {
        StagePayload {
            stage: stage.stage,
            attempt_index: stage.attempt_index,
            payload: stage.payload,
        }
    }
}

impl From<AssembledEntry> for Entry {
    /// `AssembledEntry → Entry`：往返无损转换（供 §12 merge-archive
    /// 增量合并——把 `read_cold_unit_entries` 流式读出的 `AssembledEntry`
    /// 转回 `Entry`，再喂给 `write_cold_unit` 写入 dest 冷单元）。
    ///
    /// **字段对齐**（`AssembledEntry` vs `Entry`，逐一核对无字段丢失）：
    /// - `entry_id` → `id`：直接搬运。
    /// - `session_id` → `session_id`：直接搬运。
    /// - `scalars` → `scalars`：直接搬运（`Entry.scalars` 本就是
    ///   `AssembledEntry.scalars` 写入时的原始来源，见
    ///   `coldunit::writer::SessionWriter::write_entry` 的
    ///   `UnitKind::Scalars` 持久化）。
    /// - `head_payload` → `head_payload`：直接搬运。
    /// - `stages: Vec<AssembledStage>` → `stages: Vec<StagePayload>`：
    ///   逐条 `.into()`（见上方 `From<AssembledStage> for StagePayload`），
    ///   两者字段集合完全一致（`stage`/`attempt_index`/`payload`），无
    ///   信息丢失。
    /// - `aux` → `aux`：两者都是 `Vec<crate::model::AuxFacet>`，直接
    ///   搬运（无需转换）。
    ///
    /// 结论：`AssembledEntry` 与 `Entry` 的字段集合完全对齐，
    /// 本转换是**无损往返**——`tests::assembled_entry_to_entry_roundtrip_is_lossless`
    /// 覆盖 `Entry → write_cold_unit → read_cold_unit_entries →
    /// AssembledEntry → (本转换) → Entry` 全链路，断言 canonical 相等。
    fn from(assembled: AssembledEntry) -> Self {
        Entry {
            id: assembled.entry_id,
            session_id: assembled.session_id,
            scalars: assembled.scalars,
            head_payload: assembled.head_payload,
            stages: assembled.stages.into_iter().map(StagePayload::from).collect(),
            aux: assembled.aux,
        }
    }
}

/// 惰性解压 block 的容量有界缓存：`block_id -> 解压后字节`，FIFO 淘汰
/// （与 `coldunit::writer::FlushedBlockCache` 同一设计取舍——简单、内存
/// 有界，足够应对「同一批 block 短期内被多次引用」的访问模式）。
///
/// **Phase 2 复核 major 1 修复**：v2 初版的 `BlockCaches` 用无上限
/// `HashMap`，一次 `read_cold_unit` 调用会把 session 里全部
/// `object_block`/`manifest_block`/`sse_block` 都缓存住，对真实大 session
/// （如 1445-entry 的 `1a1428a4`，全部 block 解压后逻辑内容约 4.5GB）会
/// 把整个 session 解压结果都驻留内存，是 Phase 3 强制校验闸门（逐 session
/// 调用 `read_cold_unit`/未来的逐 entry 校验）潜在的 OOM 根因。加容量
/// 上限后，读取路径的内存占用 ≈ 容量 × 单 block 最大未压缩尺寸（8MB
/// 累积阈值），与 session 总大小无关。
struct BoundedBlockCache {
    entries: HashMap<i64, Vec<u8>>,
    order: VecDeque<i64>,
    capacity: usize,
}

/// 读侧缓存容量：与 `coldunit::writer::MAX_CACHED_BLOCKS` 同一量级（覆盖
/// `UnitKind` 全部变体在一个 entry 内轮转访问的模式），三类缓存
/// （object/manifest/sse）各自独立配额。
const READ_CACHE_CAPACITY: usize = 8;

impl BoundedBlockCache {
    fn new(capacity: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    fn get_or_decompress(
        &mut self,
        conn: &Connection,
        table: &str,
        block_id: i64,
    ) -> Result<&Vec<u8>, ReadError> {
        if !self.entries.contains_key(&block_id) {
            let compressed: Vec<u8> = conn.query_row(
                &format!("SELECT zstd_blob FROM {table} WHERE block_id = ?1"),
                [block_id],
                |row| row.get(0),
            )?;
            let decompressed = decompress_block(&compressed)?;

            if self.entries.len() >= self.capacity
                && let Some(evicted) = self.order.pop_front()
            {
                self.entries.remove(&evicted);
            }
            self.entries.insert(block_id, decompressed);
            self.order.push_back(block_id);
        }
        Ok(self.entries.get(&block_id).unwrap())
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }
}

/// 惰性解压缓存集合：`object_block`/`manifest_block`/`sse_block` 各自
/// 独立的容量有界缓存（各自的 `block_id` 从 1 自增、互不相干，不能共用
/// 同一张表）。
struct BlockCaches {
    object_blocks: BoundedBlockCache,
    manifest_blocks: BoundedBlockCache,
    sse_blocks: BoundedBlockCache,
    decoded_objects: HashMap<i64, Value>,
    decoded_object_raw_bytes: usize,
    decoded_object_hits: u64,
    decoded_object_misses: u64,
}

/// decoded `Value` cache 的 canonical 原始字节预算。实际 `Value` 堆内存会
/// 高于 canonical bytes，但仍被这个固定预算间接限制；64MB 可覆盖大量
/// 高频小 message/SSE/headers，又不会回到整 session 无界物化。
const DECODED_OBJECT_RAW_BUDGET_BYTES: usize = 64 * 1024 * 1024;

impl BlockCaches {
    fn new() -> Self {
        Self {
            object_blocks: BoundedBlockCache::new(READ_CACHE_CAPACITY),
            manifest_blocks: BoundedBlockCache::new(READ_CACHE_CAPACITY),
            sse_blocks: BoundedBlockCache::new(READ_CACHE_CAPACITY),
            decoded_objects: HashMap::new(),
            decoded_object_raw_bytes: 0,
            decoded_object_hits: 0,
            decoded_object_misses: 0,
        }
    }

    fn relieve_memory_pressure(&mut self) {
        self.object_blocks.clear();
        self.manifest_blocks.clear();
        self.sse_blocks.clear();
        self.decoded_objects.clear();
        self.decoded_object_raw_bytes = 0;
    }
}

/// **两遍流式合并（merge-archive OOM 修复）第一遍所需的元数据**：只从
/// `manifest_entry` 表读 `(entry_id, session_id, started_at)`，**不展开
/// 任何内容**（不碰 `object_index`/`object_block`/`manifest_block`/
/// `sse_block`）——真实大 session 展开后内容可达 GB 级，若第一遍就物化
/// 内容，两遍流式设计毫无意义。见 [`read_cold_unit_entry_metadata`]。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryMetadata {
    pub entry_id: String,
    pub session_id: Option<String>,
    /// `entries_v2.started_at`（snake_case，HOT/TIER-1 命名）或
    /// `startedAt`（camelCase，TIER-2 seal 命名）——`manifest_entry.
    /// started_at` 列本身在写入时已经统一取自 `Entry.scalars` 的两种
    /// 命名之一（见 `coldunit::writer::SessionWriter::write_entry`），
    /// 这里读出来的就是该统一后的单一整数值，不需要调用方再处理命名
    /// 差异。
    pub started_at: Option<i64>,
}

/// **merge-archive 两遍流式合并第一遍**：只读一个冷单元的 `manifest_entry`
/// 元数据（entry_id/session_id/started_at），**不展开任何 stage/object
/// 内容**——这是本函数与 [`read_cold_unit_entries`] 的关键区别：后者
/// 逐条产出完全展开的 `AssembledEntry`（去重被逆转，单个大 entry 展开
/// 后可达数十到数百 MB），前者只碰 `manifest_entry` 这张轻量标量表
/// （每行几十字节），代价与 session 大小基本无关。
///
/// 调用方（`merge_archive`）用这一遍构建"按 entry_id 去重、按
/// started_at 排序"的调度计划（只含元数据，内存占用 ≈ entry 数量 ×
/// 几十字节，千级 entry 可忽略），再用第二遍
/// [`ColdUnitEntryReader::read_entry_by_id`] 按需逐条展开内容、立即
/// 喂给 `write_cold_unit` 消费后丢弃，从而让峰值内存与 session 展开
/// 后的总大小无关。
pub fn read_cold_unit_entry_metadata(
    path: impl AsRef<Path>,
) -> Result<Vec<EntryMetadata>, ReadError> {
    let conn = Connection::open_with_flags(path.as_ref(), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    format::read_format_version(&conn)?;

    let mut stmt = conn.prepare(
        "SELECT entry_id, session_id, started_at FROM manifest_entry ORDER BY entry_id",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok(EntryMetadata {
                entry_id: row.get(0)?,
                session_id: row.get(1)?,
                started_at: row.get(2)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

/// 只读打开一个冷单元文件并重建整个 session（**一次性物化全部 entry**，
/// 见 [`read_cold_unit_entries`] 的流式版本，用于内存敏感场景如 Phase 3
/// 校验闸门）。
///
/// 冻结签名：
/// ```ignore
/// pub fn read_cold_unit(path: impl AsRef<Path>) -> Result<AssembledSession, ReadError>;
/// ```
pub fn read_cold_unit(path: impl AsRef<Path>) -> Result<AssembledSession, ReadError> {
    let mut reader = ColdUnitEntryReader::open(path)?;
    let session_id = reader.session_id.clone();
    let mut entries = Vec::new();
    for entry in &mut reader {
        entries.push(entry?);
    }
    Ok(AssembledSession {
        session_id,
        entries,
    })
}

/// **Phase 2 复核 major 1 修复**：逐 entry 流式重建的迭代器，任意时刻只有
/// 「当前正在处理的一个 entry」+ 容量有界的 block 缓存常驻内存，不会像
/// [`read_cold_unit`] 那样一次性把整个 session 的全部 entry 都建进内存
/// （真实 1445-entry session 去重前逻辑内容约 4.5GB，一次性物化是 Phase 3
/// 强制校验闸门的 OOM 根因）。Phase 3 的 verify 应改用本 API，逐 entry
/// 比对完立即丢弃。
///
/// 冻结签名：
/// ```ignore
/// pub fn read_cold_unit_entries(path: impl AsRef<Path>) -> Result<ColdUnitEntryReader, ReadError>;
/// impl Iterator for ColdUnitEntryReader { type Item = Result<AssembledEntry, ReadError>; }
/// ```
pub fn read_cold_unit_entries(path: impl AsRef<Path>) -> Result<ColdUnitEntryReader, ReadError> {
    ColdUnitEntryReader::open(path)
}

/// [`read_cold_unit_entries`] 返回的流式读取器。持有 sqlite 连接 + 容量
/// 有界的 block 缓存 + 待读取的 entry_id 列表，`Iterator::next` 每次只
/// 重建一个 entry。
pub struct ColdUnitEntryReader {
    conn: Connection,
    caches: BlockCaches,
    session_id: String,
    entry_rows: std::vec::IntoIter<(String, Option<String>)>,
    object_locators: HashMap<i64, BlockLocator>,
    manifest_locators: HashMap<String, BlockLocator>,
    sse_locators: HashMap<String, HashMap<(String, i64), BlockLocator>>,
    sse_type_names: HashMap<i64, String>,
    pressure_monitor: MemoryPressureMonitor,
}

impl ColdUnitEntryReader {
    fn open(path: impl AsRef<Path>) -> Result<Self, ReadError> {
        let conn = Connection::open(path.as_ref())?;
        format::read_format_version(&conn)?;

        let session_id: String = conn
            .query_row(
                "SELECT v FROM cold_meta WHERE k = 'session_id'",
                [],
                |row| row.get(0),
            )
            .unwrap_or_default();

        let entry_rows: Vec<(String, Option<String>)> = {
            let mut stmt =
                conn.prepare("SELECT entry_id, session_id FROM manifest_entry ORDER BY entry_id")?;
            stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<Result<Vec<_>, _>>()?
        };
        let object_locators = {
            let mut stmt =
                conn.prepare("SELECT obj_id, block_id, offset, length FROM object_index")?;
            stmt.query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    BlockLocator {
                        block_id: row.get(1)?,
                        offset: row.get::<_, i64>(2)? as u64,
                        length: row.get::<_, i64>(3)? as u64,
                    },
                ))
            })?
            .collect::<Result<HashMap<_, _>, _>>()?
        };
        let manifest_locators = {
            let mut stmt =
                conn.prepare("SELECT entry_id, block_id, offset, length FROM manifest_locator")?;
            stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    BlockLocator {
                        block_id: row.get(1)?,
                        offset: row.get::<_, i64>(2)? as u64,
                        length: row.get::<_, i64>(3)? as u64,
                    },
                ))
            })?
            .collect::<Result<HashMap<_, _>, _>>()?
        };
        let sse_locators = {
            let mut stmt = conn.prepare(
                "SELECT entry_id, stage, attempt_index, block_id, offset, length FROM sse_locator",
            )?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        BlockLocator {
                            block_id: row.get(3)?,
                            offset: row.get::<_, i64>(4)? as u64,
                            length: row.get::<_, i64>(5)? as u64,
                        },
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut locators: HashMap<String, HashMap<(String, i64), BlockLocator>> =
                HashMap::new();
            for (entry_id, stage, attempt_index, locator) in rows {
                locators
                    .entry(entry_id)
                    .or_default()
                    .insert((stage, attempt_index), locator);
            }
            locators
        };
        let sse_type_names = {
            let mut stmt = conn.prepare("SELECT type_id, type_name FROM sse_type_dict")?;
            stmt.query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<HashMap<_, _>, _>>()?
        };

        Ok(Self {
            conn,
            caches: BlockCaches::new(),
            session_id,
            entry_rows: entry_rows.into_iter(),
            object_locators,
            manifest_locators,
            sse_locators,
            sse_type_names,
            pressure_monitor: MemoryPressureMonitor::system(MemoryPressureConfig::default()),
        })
    }

    /// 该冷单元的 session_id（`cold_meta` 记录的值）。
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    /// **merge-archive 两遍流式合并**公开构造函数：与
    /// [`read_cold_unit_entries`] 打开的是同一种读取器，命名区分是为了
    /// 让调用方（`merge_archive`）的调用点明确表达"我打算用
    /// `read_entry_by_id` 做随机访问，不是顺序 `Iterator` 消费"这个
    /// 意图——两者行为完全等价（`open` 本身不区分用途，只是建好定位表
    /// 后交给调用方决定怎么访问）。
    pub fn open_for_random_access(path: impl AsRef<Path>) -> Result<Self, ReadError> {
        Self::open(path)
    }

    /// **merge-archive 两遍流式合并第二遍**：按 `entry_id` 随机访问、
    /// 展开重建**单个** `AssembledEntry`（不消耗内部的顺序迭代游标
    /// `entry_rows`，与 `Iterator::next` 互不干扰，可交替调用）。
    ///
    /// 调用方应在第一遍（[`read_cold_unit_entry_metadata`]）构建的
    /// 「entry_id → 排序位置」调度计划驱动下，按需逐条调用本方法、
    /// 读一条转换一条立即丢弃——绝不应该反过来对同一个 `entry_id` 收集
    /// 一整批 `AssembledEntry` 再统一处理（那样峰值内存又回到"整 session
    /// 展开内容"的量级，等于没修）。
    ///
    /// `session_id_hint` 是调用方从元数据阶段已知的该 entry 的
    /// `session_id`（[`EntryMetadata::session_id`]）；本方法不重新查询
    /// `manifest_entry` 表拿 session_id（避免多一次往返），直接把
    /// hint 原样回填进 `AssembledEntry::session_id`。
    pub fn read_entry_by_id(
        &mut self,
        entry_id: &str,
        session_id_hint: Option<String>,
    ) -> Result<AssembledEntry, ReadError> {
        self.read_one(entry_id.to_string(), session_id_hint)
    }

    fn read_one(
        &mut self,
        entry_id: String,
        session_id_col: Option<String>,
    ) -> Result<AssembledEntry, ReadError> {
        let manifest = read_entry_manifest(
            &self.conn,
            &entry_id,
            &self.manifest_locators,
            &mut self.caches,
        )?;

        let scalars_value = read_object_value(
            &self.conn,
            manifest.scalars_obj_id,
            &self.object_locators,
            &mut self.caches,
        )?;
        let scalars = match scalars_value {
            Value::Object(map) => map,
            _ => {
                return Err(ReadError::ScalarsNotObject {
                    entry_id: entry_id.clone(),
                });
            }
        };

        let mut head_payload = Value::Null;
        let mut stages = Vec::new();

        for manifest_stage in &manifest.stages {
            let payload = rebuild_stage_payload(
                &self.conn,
                &entry_id,
                manifest_stage,
                &self.object_locators,
                &self.sse_locators,
                &self.sse_type_names,
                &mut self.caches,
            )?;
            if manifest_stage.stage == "__head__" {
                head_payload = payload;
            } else {
                stages.push(AssembledStage {
                    stage: manifest_stage.stage.clone(),
                    attempt_index: manifest_stage.attempt_index,
                    payload,
                });
            }
        }

        let mut aux = Vec::with_capacity(manifest.aux.len());
        for aux_entry in &manifest.aux {
            let value = read_object_value(
                &self.conn,
                aux_entry.obj_id,
                &self.object_locators,
                &mut self.caches,
            )?;
            let text = value.as_str().unwrap_or_default().to_string();
            aux.push(crate::model::AuxFacet {
                source: aux_entry.source.clone(),
                text,
            });
        }

        Ok(AssembledEntry {
            entry_id,
            session_id: session_id_col,
            scalars,
            head_payload,
            stages,
            aux,
        })
    }
}

impl Iterator for ColdUnitEntryReader {
    type Item = Result<AssembledEntry, ReadError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.pressure_monitor.ensure_not_critical() {
            Ok(MemoryPressureLevel::Elevated | MemoryPressureLevel::Unknown) => {
                self.caches.relieve_memory_pressure();
            }
            Ok(MemoryPressureLevel::Normal) => {}
            Ok(MemoryPressureLevel::Critical) => unreachable!("critical 必须返回错误"),
            Err(error) => return Some(Err(ReadError::MemoryPressure(error))),
        }
        let (entry_id, session_id) = self.entry_rows.next()?;
        Some(self.read_one(entry_id, session_id))
    }
}

/// 读取一个 entry 的 [`EntryManifest`]：按 `manifest_locator` 定位到
/// `manifest_block` 内的偏移，惰性解压该 block、切片、msgpack 解码。
fn read_entry_manifest(
    conn: &Connection,
    entry_id: &str,
    manifest_locators: &HashMap<String, BlockLocator>,
    caches: &mut BlockCaches,
) -> Result<EntryManifest, ReadError> {
    let locator = manifest_locators.get(entry_id).copied().ok_or_else(|| {
        ReadError::MissingManifestLocator {
            entry_id: entry_id.to_string(),
        }
    })?;

    let block_bytes =
        caches
            .manifest_blocks
            .get_or_decompress(conn, "manifest_block", locator.block_id)?;
    let start = locator.offset as usize;
    let end = start + locator.length as usize;
    let slice = &block_bytes[start..end];
    rmp_serde::from_slice(slice).map_err(ReadError::ManifestDecode)
}

/// 把一个 [`crate::coldunit::manifest_model::ManifestStageEntry`] 重建回
/// 完整 stage payload：按 skeleton_obj_id 取干净骨架，按每个 ref 的
/// obj_id 取干净单元 + overlay 贴回，再按 array_key 分组喂给
/// `rebuild_from_skeleton`；若该 (entry, stage, attempt_index) 有
/// `sse_locator` 记录，一并解出 sse 事件列（按持久化的 `pointer` 定位，
/// 见 `read_sse_events_for_stage`）。
fn rebuild_stage_payload(
    conn: &Connection,
    entry_id: &str,
    manifest_stage: &crate::coldunit::manifest_model::ManifestStageEntry,
    object_locators: &HashMap<i64, BlockLocator>,
    sse_locators: &HashMap<String, HashMap<(String, i64), BlockLocator>>,
    sse_type_names: &HashMap<i64, String>,
    caches: &mut BlockCaches,
) -> Result<Value, ReadError> {
    let skeleton = read_object_value(
        conn,
        manifest_stage.skeleton_obj_id,
        object_locators,
        caches,
    )?;

    let mut units_by_key: HashMap<String, Vec<(i64, Value)>> = HashMap::new();
    for r in &manifest_stage.refs {
        let clean_value = read_object_value(conn, r.obj_id, object_locators, caches)?;
        let value = match &r.overlay {
            None => clean_value,
            Some(overlay) => {
                apply_overlay(&clean_value, overlay).map_err(|source| ReadError::OverlayApply {
                    entry_id: entry_id.to_string(),
                    stage: manifest_stage.stage.clone(),
                    source,
                })?
            }
        };
        units_by_key
            .entry(r.array_key.clone())
            .or_default()
            .push((r.ref_index, value));
    }
    let units_by_key: HashMap<String, Vec<Value>> = units_by_key
        .into_iter()
        .map(|(k, mut v)| {
            v.sort_by_key(|(idx, _)| *idx);
            (k, v.into_iter().map(|(_, val)| val).collect())
        })
        .collect();

    let sse_context = SseReadContext {
        object_locators,
        sse_locators,
        sse_type_names,
    };
    let sse_by_pointer = read_sse_events_for_stage(
        conn,
        entry_id,
        &manifest_stage.stage,
        manifest_stage.attempt_index,
        &sse_context,
        caches,
    )?;

    Ok(rebuild_from_skeleton(
        &skeleton,
        &units_by_key,
        &sse_by_pointer,
    ))
}

struct SseReadContext<'a> {
    object_locators: &'a HashMap<i64, BlockLocator>,
    sse_locators: &'a HashMap<String, HashMap<(String, i64), BlockLocator>>,
    sse_type_names: &'a HashMap<i64, String>,
}

/// 读取一个 (entry_id, stage, attempt_index) 对应的 sse 事件列（若存在）：
/// 按 `sse_locator` 定位到 `sse_block` 内的偏移，惰性解压、切片、msgpack
/// 解码，再把 obj_id/内联字节形式的 raw 还原成字符串。
///
/// **Phase 2 复核 major 2 修复**：返回的 map 键用**持久化的
/// `EntrySseEvents.pointer`**（如 `/sseEvents`、`/attempts/0/sseEvents`），
/// 而不是硬编码的 `"/sseEvents"`——v2 初版硬编码根路径，嵌套 sseEvents
/// （出现在 `/attempts/N/sseEvents` 等非根位置）读回时会因为
/// `rebuild_from_skeleton` 按（错误的）根路径查找而查无结果，静默落到
/// `unwrap_or_default` 的空数组分支，等于悄悄丢弃了这些事件。
fn read_sse_events_for_stage(
    conn: &Connection,
    entry_id: &str,
    stage: &str,
    attempt_index: i64,
    context: &SseReadContext<'_>,
    caches: &mut BlockCaches,
) -> Result<HashMap<String, Vec<Value>>, ReadError> {
    let locator = context
        .sse_locators
        .get(entry_id)
        .and_then(|entry_locators| entry_locators.get(&(stage.to_string(), attempt_index)))
        .copied();

    let Some(locator) = locator else {
        return Ok(HashMap::new());
    };

    let block_bytes = caches
        .sse_blocks
        .get_or_decompress(conn, "sse_block", locator.block_id)?;
    let start = locator.offset as usize;
    let end = start + locator.length as usize;
    let slice = &block_bytes[start..end];
    let entry_sse: crate::coldunit::manifest_model::EntrySseEvents =
        rmp_serde::from_slice(slice).map_err(ReadError::ManifestDecode)?;

    let mut columns = Vec::with_capacity(entry_sse.events.len());
    for event in &entry_sse.events {
        let type_name = match event.type_id {
            None => None,
            Some(id) => Some(
                context
                    .sse_type_names
                    .get(&id)
                    .cloned()
                    .ok_or(ReadError::MissingSseType { type_id: id })?,
            ),
        };
        let raw = if let Some(inline) = &event.raw_inline {
            Some(String::from_utf8_lossy(inline).into_owned())
        } else if let Some(obj_id) = event.raw_obj_id {
            let value = read_object_value(conn, obj_id, context.object_locators, caches)?;
            value.as_str().map(|s| s.to_string())
        } else {
            None
        };
        let extra = match &event.extra_json {
            None => serde_json::Map::new(),
            Some(json_str) => serde_json::from_str(json_str).unwrap_or_default(),
        };
        columns.push(SseEventColumnar {
            seq: event.seq,
            offset_ms: event.offset_ms,
            type_name,
            raw,
            extra,
        });
    }

    let events = rebuild_sse_events(&columns);
    let mut map = HashMap::new();
    map.insert(entry_sse.pointer.clone(), events);
    Ok(map)
}

/// 按 `obj_id` 从 `object_index` 定位、从对应 `object_block` 惰性解压出
/// 该对象的 canonical msgpack 字节，再解码回 `serde_json::Value`。
fn read_object_value(
    conn: &Connection,
    obj_id: i64,
    object_locators: &HashMap<i64, BlockLocator>,
    caches: &mut BlockCaches,
) -> Result<Value, ReadError> {
    if let Some(value) = caches.decoded_objects.get(&obj_id) {
        caches.decoded_object_hits += 1;
        return Ok(value.clone());
    }
    caches.decoded_object_misses += 1;

    let locator = object_locators
        .get(&obj_id)
        .copied()
        .ok_or(ReadError::MissingObject { obj_id })?;

    let block_bytes =
        caches
            .object_blocks
            .get_or_decompress(conn, "object_block", locator.block_id)?;
    let start = locator.offset as usize;
    let end = start + locator.length as usize;
    let slice = &block_bytes[start..end];
    let value: Value = rmp_serde::from_slice(slice).map_err(ReadError::UnitDecode)?;
    let raw_length = locator.length as usize;
    if raw_length <= DECODED_OBJECT_RAW_BUDGET_BYTES
        && caches.decoded_object_raw_bytes
            <= DECODED_OBJECT_RAW_BUDGET_BYTES.saturating_sub(raw_length)
    {
        caches.decoded_object_raw_bytes += raw_length;
        caches.decoded_objects.insert(obj_id, value.clone());
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coldunit::writer::write_cold_unit;
    use crate::ledger::SourceTier;
    use crate::model::Entry;
    use serde_json::json;

    /// **§12 merge-archive TDD 步骤 1**：`AssembledEntry → Entry` 转换
    /// 往返无损——构造一个含 scalars/多 stage/aux/sse 的 `Entry`，写冷
    /// 单元、读回 `AssembledEntry`、转回 `Entry`，与源 `Entry` 做
    /// canonical 比较（`entries_canonical_eq` 期望的语义比较，而非
    /// `PartialEq` 派生的严格字段序比较，因为 stage/aux 顺序本身不是
    /// 语义——见 `verify::entries_canonical_eq` 文档）。
    #[test]
    fn assembled_entry_to_entry_roundtrip_is_lossless() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cold.db");
        let mut scalars = serde_json::Map::new();
        scalars.insert("started_at".to_string(), json!(1000));
        scalars.insert("input_tokens".to_string(), json!(42));
        scalars.insert("stop_reason".to_string(), json!("end_turn"));
        let entry = Entry {
            id: "e1".to_string(),
            session_id: Some("s1".to_string()),
            scalars,
            head_payload: json!({"messages": [{"role": "user", "content": "hello"}]}),
            stages: vec![crate::model::StagePayload {
                stage: "client_request".to_string(),
                attempt_index: 0,
                payload: json!({
                    "messages": [{"role": "assistant", "content": "hi"}],
                    "sseEvents": [{"offsetMs": 1, "type": "message", "raw": "a sufficiently long raw event"}]
                }),
            }],
            aux: vec![crate::model::AuxFacet {
                source: "req-headers".to_string(),
                text: "{\"x\":1}".to_string(),
            }],
        };

        let _handle = write_cold_unit(&path, "s1", [entry.clone()], SourceTier::Hot).unwrap();
        let mut reader = ColdUnitEntryReader::open(&path).unwrap();
        let assembled = reader.next().unwrap().unwrap();
        let roundtripped: Entry = assembled.into();

        assert!(
            crate::verify::entries_canonical_eq(
                &entry,
                &crate::coldunit::reader::AssembledEntry {
                    entry_id: roundtripped.id.clone(),
                    session_id: roundtripped.session_id.clone(),
                    scalars: roundtripped.scalars.clone(),
                    head_payload: roundtripped.head_payload.clone(),
                    stages: roundtripped
                        .stages
                        .iter()
                        .map(|s| AssembledStage {
                            stage: s.stage.clone(),
                            attempt_index: s.attempt_index,
                            payload: s.payload.clone(),
                        })
                        .collect(),
                    aux: roundtripped.aux.clone(),
                }
            ),
            "AssembledEntry -> Entry 转换应无损往返"
        );
    }

    #[test]
    fn entry_reader_preloads_all_locator_tables_and_sse_dictionary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cold.db");
        let entry = Entry {
            id: "e1".to_string(),
            session_id: Some("s1".to_string()),
            scalars: serde_json::Map::new(),
            head_payload: json!({
                "messages": [{"role": "user", "content": "hello"}],
                "sseEvents": [{"offsetMs": 1, "type": "message", "raw": "a sufficiently long raw event"}]
            }),
            stages: Vec::new(),
            aux: Vec::new(),
        };
        let handle = write_cold_unit(&path, "s1", [entry], SourceTier::Hot).unwrap();
        assert!(handle.stats.unique_object_count > 0);

        let reader = ColdUnitEntryReader::open(&path).unwrap();
        assert_eq!(reader.entry_rows.len(), 1);
        assert_eq!(reader.manifest_locators.len(), 1);
        assert_eq!(
            reader.object_locators.len(),
            handle.stats.unique_object_count
        );
        assert_eq!(reader.sse_locators.len(), 1);
        assert_eq!(reader.sse_type_names.len(), 1);
    }

    #[test]
    fn entry_reader_rejects_missing_sse_type_dictionary_row() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cold.db");
        let entry = Entry {
            id: "e1".to_string(),
            session_id: Some("s1".to_string()),
            scalars: serde_json::Map::new(),
            head_payload: json!({
                "sseEvents": [{"offsetMs": 1, "type": "message", "raw": "event"}]
            }),
            stages: Vec::new(),
            aux: Vec::new(),
        };
        write_cold_unit(&path, "s1", [entry], SourceTier::Hot).unwrap();
        let conn = Connection::open(&path).unwrap();
        conn.execute("DELETE FROM sse_type_dict", []).unwrap();
        drop(conn);

        let mut reader = ColdUnitEntryReader::open(&path).unwrap();
        assert!(matches!(
            reader.next().unwrap(),
            Err(ReadError::MissingSseType { .. })
        ));
    }

    #[test]
    fn entry_reader_caches_decoded_objects_across_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cold.db");
        let make_entry = |id: &str| Entry {
            id: id.to_string(),
            session_id: Some("s1".to_string()),
            scalars: serde_json::Map::new(),
            head_payload: json!({
                "messages": [{"role": "user", "content": "shared message"}]
            }),
            stages: Vec::new(),
            aux: Vec::new(),
        };
        write_cold_unit(
            &path,
            "s1",
            [make_entry("e1"), make_entry("e2")],
            SourceTier::Hot,
        )
        .unwrap();

        let mut reader = ColdUnitEntryReader::open(&path).unwrap();
        reader.next().unwrap().unwrap();
        let misses_after_first = reader.caches.decoded_object_misses;
        reader.next().unwrap().unwrap();
        assert!(reader.caches.decoded_object_hits > 0);
        assert!(
            reader.caches.decoded_object_misses <= misses_after_first + 1,
            "第二个高度重复 entry 不应重新解码全部对象"
        );
    }

    #[test]
    fn entry_reader_stops_at_next_boundary_when_pressure_becomes_critical() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cold.db");
        let make_entry = |id: &str| Entry {
            id: id.to_string(),
            session_id: Some("s1".to_string()),
            scalars: serde_json::Map::new(),
            head_payload: json!({"messages": [{"role": "user", "content": id}]}),
            stages: Vec::new(),
            aux: Vec::new(),
        };
        write_cold_unit(
            &path,
            "s1",
            [make_entry("e1"), make_entry("e2")],
            SourceTier::Hot,
        )
        .unwrap();

        let mut reader = ColdUnitEntryReader::open(&path).unwrap();
        reader.next().unwrap().unwrap();
        reader.pressure_monitor = MemoryPressureMonitor::system(MemoryPressureConfig {
            critical_available_ratio: 1.0,
            critical_psi_some_avg10: f64::INFINITY,
            critical_psi_full_avg10: f64::INFINITY,
            ..MemoryPressureConfig::default()
        });
        assert!(matches!(
            reader.next().unwrap(),
            Err(ReadError::MemoryPressure(_))
        ));
    }
}
