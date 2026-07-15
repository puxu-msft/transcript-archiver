//! 冷单元读取：把一个冷单元 SQLite 文件重建回可与源 [`crate::model::Entry`]
//! 做 canonical 比较的结构（供 [`crate::verify`] 驱动 FR4 强制无损校验）。
//!
//! **v2 架构**（plan.md §5.1 v2 决策）：每个 entry 的 ref 结构/sse 事件列
//! 不再是 `manifest_ref`/`sse_event` 平铺关系行，而是 msgpack 帧压在
//! `manifest_block`/`sse_block` 里，先按 `manifest_locator`/`sse_locator`
//! 定位到 `(block_id, offset, length)`，惰性解压对应 block、切片出该
//! entry 的帧、再 msgpack 解码。对象本身（message/tool/skeleton/…）通过
//! `obj_id`（整数代理键）经 `object_index` 定位到 `object_block`，与 v1
//! 相同的模式，只是引用从 32 字节 hash 变成 4-8 字节整数。
//!
//! **Phase 2 出口接口（冻结）**：`read_cold_unit` 的函数签名，供 Phase 3/4
//! 依赖（见模块级文档）。

use std::collections::HashMap;
use std::path::Path;

use rusqlite::Connection;
use serde_json::Value;
use thiserror::Error;

use crate::coldunit::codec::{decompress_block, BlockCodecError};
use crate::coldunit::format::{self, FormatError};
use crate::coldunit::manifest_model::EntryManifest;
use crate::model::message::rebuild_from_skeleton;
use crate::normalize::{apply_overlay, ApplyOverlayError};
use crate::sse::{rebuild_sse_events, SseEventColumnar};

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
#[derive(Debug, Clone, PartialEq)]
pub struct AssembledEntry {
    pub entry_id: String,
    pub session_id: Option<String>,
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

/// 惰性解压缓存：`object_block`/`manifest_block`/`sse_block` 各自的
/// `block_id -> 解压后字节` 缓存，避免同一个 block 被多个 entry/对象
/// 反复解压（校验/读取场景下同一 block 常被多次引用）。
struct BlockCaches {
    object_blocks: HashMap<i64, Vec<u8>>,
    manifest_blocks: HashMap<i64, Vec<u8>>,
    sse_blocks: HashMap<i64, Vec<u8>>,
}

impl BlockCaches {
    fn new() -> Self {
        Self {
            object_blocks: HashMap::new(),
            manifest_blocks: HashMap::new(),
            sse_blocks: HashMap::new(),
        }
    }
}

/// 只读打开一个冷单元文件并重建整个 session。
///
/// 冻结签名：
/// ```ignore
/// pub fn read_cold_unit(path: impl AsRef<Path>) -> Result<AssembledSession, ReadError>;
/// ```
pub fn read_cold_unit(path: impl AsRef<Path>) -> Result<AssembledSession, ReadError> {
    let conn = Connection::open(path.as_ref())?;
    format::read_format_version(&conn)?;

    let session_id: String = conn
        .query_row(
            "SELECT v FROM cold_meta WHERE k = 'session_id'",
            [],
            |row| row.get(0),
        )
        .unwrap_or_default();

    let mut caches = BlockCaches::new();

    let entry_ids: Vec<String> = {
        let mut stmt = conn.prepare("SELECT entry_id FROM manifest_entry ORDER BY entry_id")?;
        stmt.query_map([], |row| row.get(0))?
            .collect::<Result<Vec<_>, _>>()?
    };

    let mut entries = Vec::new();
    for entry_id in entry_ids {
        let session_id_col: Option<String> = conn.query_row(
            "SELECT session_id FROM manifest_entry WHERE entry_id = ?1",
            [&entry_id],
            |row| row.get(0),
        )?;

        let manifest = read_entry_manifest(&conn, &entry_id, &mut caches)?;

        let mut head_payload = Value::Null;
        let mut stages = Vec::new();

        for manifest_stage in &manifest.stages {
            let payload = rebuild_stage_payload(&conn, &entry_id, manifest_stage, &mut caches)?;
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
            let value = read_object_value(&conn, aux_entry.obj_id, &mut caches)?;
            let text = value.as_str().unwrap_or_default().to_string();
            aux.push(crate::model::AuxFacet {
                source: aux_entry.source.clone(),
                text,
            });
        }

        entries.push(AssembledEntry {
            entry_id,
            session_id: session_id_col,
            head_payload,
            stages,
            aux,
        });
    }

    Ok(AssembledSession { session_id, entries })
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

    let block_bytes = get_or_decompress(
        &mut caches.manifest_blocks,
        conn,
        "manifest_block",
        block_id,
    )?;
    let start = offset as usize;
    let end = start + length as usize;
    let slice = &block_bytes[start..end];
    rmp_serde::from_slice(slice).map_err(ReadError::ManifestDecode)
}

/// 把一个 [`crate::coldunit::manifest_model::ManifestStageEntry`] 重建回
/// 完整 stage payload：按 skeleton_obj_id 取干净骨架，按每个 ref 的
/// obj_id 取干净单元 + overlay 贴回，再按 array_key 分组喂给
/// `rebuild_from_skeleton`；若该 (entry, attempt_index) 有 sse_locator
/// 记录，一并解出 sse 事件列。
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

    let sse_by_pointer =
        read_sse_events_for_stage(conn, entry_id, manifest_stage.attempt_index, caches)?;

    Ok(rebuild_from_skeleton(&skeleton, &units_by_key, &sse_by_pointer))
}

/// 读取一个 (entry_id, attempt_index) 对应的 sse 事件列（若存在）：按
/// `sse_locator` 定位到 `sse_block` 内的偏移，惰性解压、切片、msgpack
/// 解码，再把 obj_id/内联字节形式的 raw 还原成字符串。
fn read_sse_events_for_stage(
    conn: &Connection,
    entry_id: &str,
    attempt_index: i64,
    caches: &mut BlockCaches,
) -> Result<HashMap<String, Vec<Value>>, ReadError> {
    let locator: Option<(i64, i64, i64)> = conn
        .query_row(
            "SELECT block_id, offset, length FROM sse_locator WHERE entry_id = ?1 AND attempt_index = ?2",
            rusqlite::params![entry_id, attempt_index],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .ok();

    let Some((block_id, offset, length)) = locator else {
        return Ok(HashMap::new());
    };

    let block_bytes = get_or_decompress(&mut caches.sse_blocks, conn, "sse_block", block_id)?;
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
    map.insert("/sseEvents".to_string(), events);
    Ok(map)
}

/// 按 `obj_id` 从 `object_index` 定位、从对应 `object_block` 惰性解压出
/// 该对象的 canonical msgpack 字节，再解码回 `serde_json::Value`。
fn read_object_value(conn: &Connection, obj_id: i64, caches: &mut BlockCaches) -> Result<Value, ReadError> {
    let (block_id, offset, length): (i64, i64, i64) = conn
        .query_row(
            "SELECT block_id, offset, length FROM object_index WHERE obj_id = ?1",
            [obj_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|_| ReadError::MissingObject { obj_id })?;

    let block_bytes = get_or_decompress(&mut caches.object_blocks, conn, "object_block", block_id)?;
    let start = offset as usize;
    let end = start + length as usize;
    let slice = &block_bytes[start..end];
    rmp_serde::from_slice(slice).map_err(ReadError::UnitDecode)
}

/// 通用「按 block_id 惰性解压 + 缓存」辅助函数，供
/// `object_block`/`manifest_block`/`sse_block` 三类块共用同一套缓存逻辑
/// （各自独立的 cache map，因为三者的 block_id 各自从 1 自增、互不相干）。
fn get_or_decompress<'a>(
    cache: &'a mut HashMap<i64, Vec<u8>>,
    conn: &Connection,
    table: &str,
    block_id: i64,
) -> Result<&'a Vec<u8>, ReadError> {
    if !cache.contains_key(&block_id) {
        let compressed: Vec<u8> = conn.query_row(
            &format!("SELECT zstd_blob FROM {table} WHERE block_id = ?1"),
            [block_id],
            |row| row.get(0),
        )?;
        let decompressed = decompress_block(&compressed)?;
        cache.insert(block_id, decompressed);
    }
    Ok(cache.get(&block_id).unwrap())
}
