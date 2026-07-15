//! 冷单元读取：把一个冷单元 SQLite 文件重建回可与源 [`crate::model::Entry`]
//! 做 canonical 比较的结构（供 [`crate::verify`] 驱动 FR4 强制无损校验）。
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
use crate::dedup::hasher::ContentHash;
use crate::model::message::{rebuild_from_skeleton, UnitKind};
use crate::normalize::{apply_overlay, ApplyOverlayError, VolatileOverlay};
use crate::sse::rebuild_sse_events;

#[derive(Debug, Error)]
pub enum ReadError {
    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error(transparent)]
    Format(#[from] FormatError),

    #[error(transparent)]
    Codec(#[from] BlockCodecError),

    #[error("object_index 引用了不存在的 hash（冷单元可能已损坏）: {hash}")]
    MissingObject { hash: String },

    #[error("overlay 贴回失败（entry_id={entry_id}, stage={stage}）: {source}")]
    OverlayApply {
        entry_id: String,
        stage: String,
        #[source]
        source: ApplyOverlayError,
    },

    #[error("overlay msgpack 解码失败: {0}")]
    OverlayDecode(#[source] rmp_serde::decode::Error),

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

    let mut block_cache: HashMap<i64, Vec<u8>> = HashMap::new();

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

        let stage_rows: Vec<(String, i64)> = {
            let mut stmt = conn.prepare(
                "SELECT stage, attempt_index FROM manifest_stage WHERE entry_id = ?1 ORDER BY stage, attempt_index",
            )?;
            stmt.query_map([&entry_id], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<Result<Vec<_>, _>>()?
        };

        let mut head_payload = Value::Null;
        let mut stages = Vec::new();

        for (stage, attempt_index) in stage_rows {
            let assembled = read_stage(&conn, &entry_id, &stage, attempt_index, &mut block_cache)?;
            if stage == "__head__" {
                head_payload = assembled;
            } else {
                stages.push(AssembledStage {
                    stage,
                    attempt_index,
                    payload: assembled,
                });
            }
        }

        let aux = read_aux(&conn, &entry_id, &mut block_cache)?;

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

fn read_stage(
    conn: &Connection,
    entry_id: &str,
    stage: &str,
    attempt_index: i64,
    block_cache: &mut HashMap<i64, Vec<u8>>,
) -> Result<Value, ReadError> {
    let skeleton_hash: Vec<u8> = conn.query_row(
        "SELECT skeleton_hash FROM manifest_stage WHERE entry_id = ?1 AND stage = ?2 AND attempt_index = ?3",
        rusqlite::params![entry_id, stage, attempt_index],
        |row| row.get(0),
    )?;
    let skeleton = read_unit_value(conn, &skeleton_hash, block_cache)?;

    let ref_rows: Vec<(String, i64, Vec<u8>, Option<Vec<u8>>)> = {
        let mut stmt = conn.prepare(
            "SELECT array_key, ref_index, unit_hash, overlay_msgpack FROM manifest_ref WHERE entry_id = ?1 AND stage = ?2 AND attempt_index = ?3 ORDER BY array_key, ref_index",
        )?;
        stmt.query_map(
            rusqlite::params![entry_id, stage, attempt_index],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?
    };

    let mut units_by_key: HashMap<String, Vec<(i64, Value)>> = HashMap::new();
    for (array_key, ref_index, unit_hash, overlay_bytes) in ref_rows {
        let clean_value = read_unit_value(conn, &unit_hash, block_cache)?;
        let value = match overlay_bytes {
            None => clean_value,
            Some(bytes) => {
                let overlay: VolatileOverlay =
                    rmp_serde::from_slice(&bytes).map_err(ReadError::OverlayDecode)?;
                apply_overlay(&clean_value, &overlay).map_err(|source| ReadError::OverlayApply {
                    entry_id: entry_id.to_string(),
                    stage: stage.to_string(),
                    source,
                })?
            }
        };
        units_by_key
            .entry(array_key)
            .or_default()
            .push((ref_index, value));
    }
    let units_by_key: HashMap<String, Vec<Value>> = units_by_key
        .into_iter()
        .map(|(k, mut v)| {
            v.sort_by_key(|(idx, _)| *idx);
            (k, v.into_iter().map(|(_, val)| val).collect())
        })
        .collect();

    // sse 事件：查 sse_event 表按 pointer（约定固定为 "/sseEvents"，因为
    // Phase 2 目前只支持每个 (entry, attempt) 至多一处 sseEvents，见
    // writer.rs `MultipleSseOccurrencesUnsupported`）重建。
    let sse_by_pointer = read_sse_events_for_stage(conn, entry_id, attempt_index, block_cache)?;

    Ok(rebuild_from_skeleton(&skeleton, &units_by_key, &sse_by_pointer))
}

fn read_sse_events_for_stage(
    conn: &Connection,
    entry_id: &str,
    attempt_index: i64,
    block_cache: &mut HashMap<i64, Vec<u8>>,
) -> Result<HashMap<String, Vec<Value>>, ReadError> {
    let rows: Vec<(i64, Option<i64>, Option<i64>, Option<Vec<u8>>, Option<Vec<u8>>, Option<String>)> = {
        let mut stmt = conn.prepare(
            "SELECT seq, offset_ms, type_id, raw_hash, raw_inline, extra_json FROM sse_event WHERE entry_id = ?1 AND attempt_index = ?2 ORDER BY seq",
        )?;
        stmt.query_map(rusqlite::params![entry_id, attempt_index], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };

    if rows.is_empty() {
        return Ok(HashMap::new());
    }

    let mut columns = Vec::new();
    for (seq, offset_ms, type_id, raw_hash, raw_inline, extra_json) in rows {
        let type_name = match type_id {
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
        let raw = if let Some(inline) = raw_inline {
            Some(String::from_utf8_lossy(&inline).into_owned())
        } else if let Some(hash) = raw_hash {
            let value = read_unit_value(conn, &hash, block_cache)?;
            value.as_str().map(|s| s.to_string())
        } else {
            None
        };
        let extra = match extra_json {
            None => serde_json::Map::new(),
            Some(json_str) => serde_json::from_str(&json_str).unwrap_or_default(),
        };
        columns.push(crate::sse::SseEventColumnar {
            seq,
            offset_ms,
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

fn read_aux(
    conn: &Connection,
    entry_id: &str,
    block_cache: &mut HashMap<i64, Vec<u8>>,
) -> Result<Vec<crate::model::AuxFacet>, ReadError> {
    let rows: Vec<(String, Vec<u8>)> = {
        let mut stmt =
            conn.prepare("SELECT source, aux_hash FROM manifest_aux WHERE entry_id = ?1 ORDER BY source")?;
        stmt.query_map([entry_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut out = Vec::new();
    for (source, hash) in rows {
        let value = read_unit_value(conn, &hash, block_cache)?;
        let text = value.as_str().unwrap_or_default().to_string();
        out.push(crate::model::AuxFacet { source, text });
    }
    Ok(out)
}

/// 按哈希从 `object_index` 定位、从对应 `object_block` 惰性解压出该对象
/// 的 canonical msgpack 字节，再解码回 `serde_json::Value`。`block_cache`
/// 避免同一 block 被反复解压（校验/读取场景下同一 block 常被多个对象
/// 引用）。
fn read_unit_value(
    conn: &Connection,
    hash: &[u8],
    block_cache: &mut HashMap<i64, Vec<u8>>,
) -> Result<Value, ReadError> {
    let (block_id, offset, length): (i64, i64, i64) = conn
        .query_row(
            "SELECT block_id, offset, length FROM object_index WHERE hash = ?1",
            [hash],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|_| ReadError::MissingObject {
            hash: hex::encode(hash),
        })?;

    let block_bytes = if let Some(cached) = block_cache.get(&block_id) {
        cached
    } else {
        let compressed: Vec<u8> = conn.query_row(
            "SELECT zstd_blob FROM object_block WHERE block_id = ?1",
            [block_id],
            |row| row.get(0),
        )?;
        let decompressed = decompress_block(&compressed)?;
        block_cache.insert(block_id, decompressed);
        block_cache.get(&block_id).unwrap()
    };

    let start = offset as usize;
    let end = start + length as usize;
    let slice = &block_bytes[start..end];
    rmp_serde::from_slice(slice).map_err(ReadError::UnitDecode)
}

/// 与 [`ContentHash`] 的关联：本模块内部用 `Vec<u8>` 传递哈希（sqlite BLOB
/// 列的自然类型），这里保留一个类型别名式的说明，避免误以为哈希类型不
/// 匹配——两者字节内容完全一致，只是所有权形式不同。
#[allow(dead_code)]
fn _type_hint(_: ContentHash) {}

/// 极简 hex 编码（供错误信息展示哈希，不引入额外依赖——`sha2`/`rusqlite`
/// 均未提供现成 hex 工具，标准库手写足够）。
mod hex {
    pub fn encode(bytes: &[u8]) -> String {
        use std::fmt::Write;
        let mut s = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            let _ = write!(s, "{b:02x}");
        }
        s
    }
}

// UnitKind 在本模块虽未直接使用，但保留 import 供文档链接/未来扩展引用，
// 若编译器告警未使用，视告警结果决定是否移除（Phase 2 首次实现阶段先保留）。
#[allow(unused_imports)]
use UnitKind as _UnitKindReExportForDocs;
