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

use crate::coldunit::codec::{BlockCodecError, decompress_block};
use crate::coldunit::format::{self, FormatError};
use crate::coldunit::manifest_model::EntryManifest;
use crate::model::message::rebuild_from_skeleton;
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

    #[error("manifest msgpack 解码失败: {0}")]
    ManifestDecode(#[source] rmp_serde::decode::Error),

    #[error("unit msgpack 解码失败: {0}")]
    UnitDecode(#[source] rmp_serde::decode::Error),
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
}

/// 惰性解压缓存集合：`object_block`/`manifest_block`/`sse_block` 各自
/// 独立的容量有界缓存（各自的 `block_id` 从 1 自增、互不相干，不能共用
/// 同一张表）。
struct BlockCaches {
    object_blocks: BoundedBlockCache,
    manifest_blocks: BoundedBlockCache,
    sse_blocks: BoundedBlockCache,
}

impl BlockCaches {
    fn new() -> Self {
        Self {
            object_blocks: BoundedBlockCache::new(READ_CACHE_CAPACITY),
            manifest_blocks: BoundedBlockCache::new(READ_CACHE_CAPACITY),
            sse_blocks: BoundedBlockCache::new(READ_CACHE_CAPACITY),
        }
    }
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
    entry_ids: std::vec::IntoIter<String>,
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

        let entry_ids: Vec<String> = {
            let mut stmt = conn.prepare("SELECT entry_id FROM manifest_entry ORDER BY entry_id")?;
            stmt.query_map([], |row| row.get(0))?
                .collect::<Result<Vec<_>, _>>()?
        };

        Ok(Self {
            conn,
            caches: BlockCaches::new(),
            session_id,
            entry_ids: entry_ids.into_iter(),
        })
    }

    /// 该冷单元的 session_id（`cold_meta` 记录的值）。
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    fn read_one(&mut self, entry_id: String) -> Result<AssembledEntry, ReadError> {
        let session_id_col: Option<String> = self.conn.query_row(
            "SELECT session_id FROM manifest_entry WHERE entry_id = ?1",
            [&entry_id],
            |row| row.get(0),
        )?;

        let manifest = read_entry_manifest(&self.conn, &entry_id, &mut self.caches)?;

        let scalars_value =
            read_object_value(&self.conn, manifest.scalars_obj_id, &mut self.caches)?;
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
            let payload =
                rebuild_stage_payload(&self.conn, &entry_id, manifest_stage, &mut self.caches)?;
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
            let value = read_object_value(&self.conn, aux_entry.obj_id, &mut self.caches)?;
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
        let entry_id = self.entry_ids.next()?;
        Some(self.read_one(entry_id))
    }
}

/// 读取一个 entry 的 [`EntryManifest`]：按 `manifest_locator` 定位到
/// `manifest_block` 内的偏移，惰性解压该 block、切片、msgpack 解码。
fn read_entry_manifest(
    conn: &Connection,
    entry_id: &str,
    caches: &mut BlockCaches,
) -> Result<EntryManifest, ReadError> {
    let (block_id, offset, length): (i64, i64, i64) = conn
        .query_row(
            "SELECT block_id, offset, length FROM manifest_locator WHERE entry_id = ?1",
            [entry_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|_| ReadError::MissingManifestLocator {
            entry_id: entry_id.to_string(),
        })?;

    let block_bytes = caches
        .manifest_blocks
        .get_or_decompress(conn, "manifest_block", block_id)?;
    let start = offset as usize;
    let end = start + length as usize;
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
    caches: &mut BlockCaches,
) -> Result<Value, ReadError> {
    let skeleton = read_object_value(conn, manifest_stage.skeleton_obj_id, caches)?;

    let mut units_by_key: HashMap<String, Vec<(i64, Value)>> = HashMap::new();
    for r in &manifest_stage.refs {
        let clean_value = read_object_value(conn, r.obj_id, caches)?;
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

    let sse_by_pointer = read_sse_events_for_stage(
        conn,
        entry_id,
        &manifest_stage.stage,
        manifest_stage.attempt_index,
        caches,
    )?;

    Ok(rebuild_from_skeleton(
        &skeleton,
        &units_by_key,
        &sse_by_pointer,
    ))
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
    caches: &mut BlockCaches,
) -> Result<HashMap<String, Vec<Value>>, ReadError> {
    let locator: Option<(i64, i64, i64)> = conn
        .query_row(
            "SELECT block_id, offset, length FROM sse_locator WHERE entry_id = ?1 AND stage = ?2 AND attempt_index = ?3",
            rusqlite::params![entry_id, stage, attempt_index],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .ok();

    let Some((block_id, offset, length)) = locator else {
        return Ok(HashMap::new());
    };

    let block_bytes = caches
        .sse_blocks
        .get_or_decompress(conn, "sse_block", block_id)?;
    let start = offset as usize;
    let end = start + length as usize;
    let slice = &block_bytes[start..end];
    let entry_sse: crate::coldunit::manifest_model::EntrySseEvents =
        rmp_serde::from_slice(slice).map_err(ReadError::ManifestDecode)?;

    let mut columns = Vec::with_capacity(entry_sse.events.len());
    for event in &entry_sse.events {
        let type_name = match event.type_id {
            None => None,
            Some(id) => {
                let name: String = conn.query_row(
                    "SELECT type_name FROM sse_type_dict WHERE type_id = ?1",
                    [id],
                    |row| row.get(0),
                )?;
                Some(name)
            }
        };
        let raw = if let Some(inline) = &event.raw_inline {
            Some(String::from_utf8_lossy(inline).into_owned())
        } else if let Some(obj_id) = event.raw_obj_id {
            let value = read_object_value(conn, obj_id, caches)?;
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
    caches: &mut BlockCaches,
) -> Result<Value, ReadError> {
    let (block_id, offset, length): (i64, i64, i64) = conn
        .query_row(
            "SELECT block_id, offset, length FROM object_index WHERE obj_id = ?1",
            [obj_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|_| ReadError::MissingObject { obj_id })?;

    let block_bytes = caches
        .object_blocks
        .get_or_decompress(conn, "object_block", block_id)?;
    let start = offset as usize;
    let end = start + length as usize;
    let slice = &block_bytes[start..end];
    rmp_serde::from_slice(slice).map_err(ReadError::UnitDecode)
}
