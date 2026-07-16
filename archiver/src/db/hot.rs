//! HOT `history.db`（以及 schema 相同的 TIER-1 `archive.db` 未 compact
//! 分支，Phase 4 会复用本模块，见模块级文档）读取逻辑。
//!
//! 读法镜像 `copilot-api-js` 的 `sqlite/serialize.ts`：
//! - `entries_v2`：动态读取 `PRAGMA table_info` 得到的全部列（R3 schema
//!   漂移防御——不硬编码列名列表），已知的 `id`/`session_id` 映射进具名
//!   字段，其余全部原样放进 [`Entry::scalars`]。
//! - `entry_stages`：镜像 `decodeStageRows`——`request_group` 容器帧（B3
//!   dedup 容器）在读取时**透明展开**成其内部的多个 member stage，其余
//!   stage 行原样 1:1 保留。
//! - `req_aux`：4 facet 原样读出，不做派生重算。
//! - **legacy 判定**：镜像 `assembleFullEntry` 的
//!   `stageRows.length === 0` 分支——若某 entry 没有任何 `entry_stages`
//!   行，则其 head blob 就是完整 entry 本体（[`Entry::stages`] 为空、
//!   [`Entry::is_legacy`] 为 true）。

use rusqlite::Connection;
use serde_json::{Map, Value};
use thiserror::Error;

use crate::db::codec::{self, CodecError};
use crate::model::{AuxFacet, Entry, StagePayload};

/// `entry_stages.stage` 里 request_group 容器帧的 stage 名（镜像
/// `schema.ts` 的 `STAGE.requestGroup`）。
const STAGE_REQUEST_GROUP: &str = "request_group";

/// HOT/TIER-1 读取相关的错误。
#[derive(Debug, Error)]
pub enum HotReadError {
    #[error("sqlite 查询失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("解压/解析 blob 失败（entry_id={entry_id:?}, 上下文={context}）: {source}")]
    Codec {
        entry_id: Option<String>,
        context: &'static str,
        #[source]
        source: CodecError,
    },

    #[error("request_group 容器帧解压出的内容不是 JSON 数组（entry_id={entry_id}）")]
    RequestGroupNotArray { entry_id: String },

    #[error("request_group 成员缺少必需字段 {field}（entry_id={entry_id}）")]
    RequestGroupMemberMissingField {
        entry_id: String,
        field: &'static str,
    },
}

/// 列出一个数据库里全部 `entries_v2.id`（按插入顺序，供逐 entry 流式处理，
/// 不一次性把整表内容都拉进内存——Phase 1 仍是「读单个 entry → 立即验证 →
/// 丢弃」的流式模式，真正的 session 级批处理在 Phase 2/3）。
pub fn list_entry_ids(conn: &Connection) -> Result<Vec<String>, HotReadError> {
    let mut stmt = conn.prepare("SELECT id FROM entries_v2 ORDER BY id")?;
    let ids = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ids)
}

/// 列出一个数据库里属于指定 `session_id` 的全部 `entries_v2.id`，按
/// `started_at` 升序（早的在前）——供 Phase 4 `merge.rs` 收集跨层分裂
/// session 的全部 entry 用（HOT/TIER-1 共用同一 schema，本函数对两者
/// 都适用，避免各自重复实现一份"按 session 查询"的 SQL）。
pub fn list_entry_ids_for_session(
    conn: &Connection,
    session_id: &str,
) -> Result<Vec<String>, HotReadError> {
    let mut stmt = conn.prepare(
        "SELECT id FROM entries_v2 WHERE session_id = ?1 ORDER BY started_at ASC, id ASC",
    )?;
    let ids = stmt
        .query_map([session_id], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ids)
}

/// 读取 `entries_v2` 表当前的全部列名（`PRAGMA table_info` 顺序）。
///
/// 供调用方按需感知列集合（例如 fixture 抽取脚本记录列全集），也是本模块
/// 「未知字段透传」实现的基础：不管列集合如何变化，都按运行时探测到的
/// 名字读取，不假设固定顺序或固定个数。
pub fn entries_v2_columns(conn: &Connection) -> Result<Vec<String>, HotReadError> {
    let mut stmt = conn.prepare("PRAGMA table_info(entries_v2)")?;
    let cols = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(cols)
}

/// 在同一连接上重复读取 entry 时复用一次 `entries_v2` schema 探测结果。
/// SQL statement 由 rusqlite 的连接缓存复用，避免每 entry 重跑
/// `PRAGMA table_info` 和重复编译固定查询。
pub struct HotEntryReader<'conn> {
    conn: &'conn Connection,
    columns: Vec<String>,
}

impl<'conn> HotEntryReader<'conn> {
    pub fn new(conn: &'conn Connection) -> Result<Self, HotReadError> {
        Ok(Self {
            conn,
            columns: entries_v2_columns(conn)?,
        })
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    pub fn read_entry(&self, entry_id: &str) -> Result<Entry, HotReadError> {
        read_entry_with_columns(self.conn, &self.columns, entry_id)
    }
}

/// 读取单个 entry：`entries_v2` 一行 + 其全部 `entry_stages`（已展开
/// `request_group`）+ `req_aux`（4 facet），组装成内部 [`Entry`]。
pub fn read_entry(conn: &Connection, entry_id: &str) -> Result<Entry, HotReadError> {
    let columns = entries_v2_columns(conn)?;
    read_entry_with_columns(conn, &columns, entry_id)
}

fn read_entry_with_columns(
    conn: &Connection,
    columns: &[String],
    entry_id: &str,
) -> Result<Entry, HotReadError> {
    let (scalars, blob_gz) = read_entries_v2_row(conn, columns, entry_id)?;

    let head_payload = codec::decompress_json(&blob_gz).map_err(|source| HotReadError::Codec {
        entry_id: Some(entry_id.to_string()),
        context: "entries_v2.blob_gz (head blob)",
        source,
    })?;

    let stages = read_stage_payloads(conn, entry_id)?;
    let aux = read_aux_facets(conn, entry_id)?;

    let (id_value, session_id_value) = (
        scalars_get_string(&scalars, "id"),
        scalars_get_optional_string(&scalars, "session_id"),
    );

    let mut remaining_scalars = scalars;
    remaining_scalars.remove("id");
    remaining_scalars.remove("session_id");
    remaining_scalars.remove("blob_gz"); // blob_gz 本身已解压进 head_payload，不重复保留原始字节

    Ok(Entry {
        id: id_value.unwrap_or_else(|| entry_id.to_string()),
        session_id: session_id_value,
        scalars: remaining_scalars,
        head_payload,
        stages,
        aux,
    })
}

/// 读取 `entries_v2` 一行的全部列（按运行时探测到的列集合），返回
/// `(scalars 映射, blob_gz 原始字节)`。
fn read_entries_v2_row(
    conn: &Connection,
    columns: &[String],
    entry_id: &str,
) -> Result<(Map<String, Value>, Vec<u8>), HotReadError> {
    let column_list = columns
        .iter()
        .map(|c| format!("\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {column_list} FROM entries_v2 WHERE id = ?1");
    let mut stmt = conn.prepare_cached(&sql)?;

    let mut map = Map::new();
    let mut blob_gz: Option<Vec<u8>> = None;

    stmt.query_row([entry_id], |row| {
        for (idx, col) in columns.iter().enumerate() {
            if col == "blob_gz" {
                let bytes: Vec<u8> = row.get(idx)?;
                blob_gz = Some(bytes);
                continue;
            }
            let value = sqlite_value_to_json(row, idx)?;
            map.insert(col.clone(), value);
        }
        Ok(())
    })?;

    let blob_gz = blob_gz.unwrap_or_default();
    Ok((map, blob_gz))
}

/// 把一个 sqlite 行的某一列转换成 [`serde_json::Value`]，覆盖
/// NULL/整数/浮点/文本/二进制（二进制列在本函数只用于非 `blob_gz` 的场景，
/// 目前 `entries_v2` 除 `blob_gz` 外没有其它 BLOB 列，遇到时退化为
/// base64 字符串，保证不 panic、不丢信息）。
fn sqlite_value_to_json(row: &rusqlite::Row<'_>, idx: usize) -> rusqlite::Result<Value> {
    use rusqlite::types::ValueRef;
    let value_ref = row.get_ref(idx)?;
    Ok(match value_ref {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Number(i.into()),
        ValueRef::Real(f) => serde_json::Number::from_f64(f)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        ValueRef::Text(t) => Value::String(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => {
            use std::fmt::Write;
            let mut hex = String::with_capacity(b.len() * 2);
            for byte in b {
                let _ = write!(hex, "{byte:02x}");
            }
            Value::String(format!("__blob_hex__:{hex}"))
        }
    })
}

fn scalars_get_string(map: &Map<String, Value>, key: &str) -> Option<String> {
    map.get(key).and_then(|v| v.as_str()).map(|s| s.to_string())
}

fn scalars_get_optional_string(map: &Map<String, Value>, key: &str) -> Option<String> {
    match map.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    }
}

/// 读取一个 entry 的全部 `entry_stages` 行，展开 `request_group` 容器帧，
/// 镜像 `decodeStageRows` 的行为：容器帧内的每个 member 变成一条独立的
/// [`StagePayload`]，其余 stage 行原样 1:1 转换。
fn read_stage_payloads(
    conn: &Connection,
    entry_id: &str,
) -> Result<Vec<StagePayload>, HotReadError> {
    let mut stmt = conn.prepare_cached(
        "SELECT stage, attempt_index, blob_gz FROM entry_stages WHERE entry_id = ?1 ORDER BY stage, attempt_index",
    )?;
    let rows = stmt
        .query_map([entry_id], |row| {
            let stage: String = row.get(0)?;
            let attempt_index: i64 = row.get(1)?;
            let blob_gz: Vec<u8> = row.get(2)?;
            Ok((stage, attempt_index, blob_gz))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut out = Vec::new();
    for (stage, attempt_index, blob_gz) in rows {
        if stage == STAGE_REQUEST_GROUP {
            let decoded =
                codec::decompress_json(&blob_gz).map_err(|source| HotReadError::Codec {
                    entry_id: Some(entry_id.to_string()),
                    context: "entry_stages.blob_gz (request_group container)",
                    source,
                })?;
            let members = decoded
                .as_array()
                .ok_or_else(|| HotReadError::RequestGroupNotArray {
                    entry_id: entry_id.to_string(),
                })?;
            for member in members {
                let member_stage = member
                    .get("stage")
                    .and_then(Value::as_str)
                    .ok_or_else(|| HotReadError::RequestGroupMemberMissingField {
                        entry_id: entry_id.to_string(),
                        field: "stage",
                    })?
                    .to_string();
                let member_attempt_index = member
                    .get("attemptIndex")
                    .and_then(Value::as_i64)
                    .ok_or_else(|| HotReadError::RequestGroupMemberMissingField {
                        entry_id: entry_id.to_string(),
                        field: "attemptIndex",
                    })?;
                let member_payload = member.get("payload").cloned().ok_or_else(|| {
                    HotReadError::RequestGroupMemberMissingField {
                        entry_id: entry_id.to_string(),
                        field: "payload",
                    }
                })?;
                out.push(StagePayload {
                    stage: member_stage,
                    attempt_index: member_attempt_index,
                    payload: member_payload,
                });
            }
        } else {
            let payload =
                codec::decompress_json(&blob_gz).map_err(|source| HotReadError::Codec {
                    entry_id: Some(entry_id.to_string()),
                    context: "entry_stages.blob_gz",
                    source,
                })?;
            out.push(StagePayload {
                stage,
                attempt_index,
                payload,
            });
        }
    }
    Ok(out)
}

/// 读取一个 entry 的全部 `req_aux` facet 行（原样保留，不做派生重算）。
fn read_aux_facets(conn: &Connection, entry_id: &str) -> Result<Vec<AuxFacet>, HotReadError> {
    let mut stmt =
        conn.prepare_cached("SELECT source, text FROM req_aux WHERE req_id = ?1 ORDER BY source")?;
    let rows = stmt
        .query_map([entry_id], |row| {
            Ok(AuxFacet {
                source: row.get(0)?,
                text: row.get(1)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_db_with_request_group(dir: &std::path::Path) -> std::path::PathBuf {
        let path = dir.join("rg.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB, prev_req_id TEXT);
             CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
             CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);",
        )
        .unwrap();

        let head = serde_json::json!({"foo": "bar"});
        let head_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, blob_gz, prev_req_id) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params!["e1", "s1", head_bytes, "e0"],
        )
        .unwrap();

        let rg_members = serde_json::json!([
            {"stage": "inbound_request", "attemptIndex": -1, "payload": {"a": 1}},
            {"stage": "effective_request", "attemptIndex": 0, "payload": {"b": 2}},
        ]);
        let rg_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&rg_members).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entry_stages (entry_id, stage, attempt_index, created_at, blob_gz) VALUES (?1, 'request_group', -1, 0, ?2)",
            rusqlite::params!["e1", rg_bytes],
        )
        .unwrap();

        let plain_payload = serde_json::json!({"c": 3});
        let plain_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&plain_payload).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entry_stages (entry_id, stage, attempt_index, created_at, blob_gz) VALUES (?1, 'client_request', -1, 0, ?2)",
            rusqlite::params!["e1", plain_bytes],
        )
        .unwrap();

        conn.execute(
            "INSERT INTO req_aux (req_id, source, text) VALUES ('e1', 'req-headers', 'X-Foo: bar')",
            [],
        )
        .unwrap();

        path
    }

    #[test]
    fn read_entry_expands_request_group_and_preserves_unknown_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_db_with_request_group(dir.path());
        let conn = Connection::open(&path).unwrap();

        let entry = read_entry(&conn, "e1").unwrap();
        assert_eq!(entry.id, "e1");
        assert_eq!(entry.session_id.as_deref(), Some("s1"));
        assert_eq!(entry.head_payload, serde_json::json!({"foo": "bar"}));

        // request_group 展开出 2 个 member + 1 个普通 stage = 3 条。
        assert_eq!(entry.stages.len(), 3);
        let inbound = entry
            .stages
            .iter()
            .find(|s| s.stage == "inbound_request")
            .unwrap();
        assert_eq!(inbound.attempt_index, -1);
        assert_eq!(inbound.payload, serde_json::json!({"a": 1}));

        let effective = entry
            .stages
            .iter()
            .find(|s| s.stage == "effective_request")
            .unwrap();
        assert_eq!(effective.attempt_index, 0);
        assert_eq!(effective.payload, serde_json::json!({"b": 2}));

        let client_request = entry
            .stages
            .iter()
            .find(|s| s.stage == "client_request")
            .unwrap();
        assert_eq!(client_request.payload, serde_json::json!({"c": 3}));

        assert!(!entry.is_legacy());

        // R3：未知列（prev_req_id，本 fixture 里模拟 schema 漂移新增列）
        // 必须原样透传进 scalars，不能丢。
        assert_eq!(
            entry.scalars.get("prev_req_id"),
            Some(&Value::String("e0".to_string()))
        );

        assert_eq!(entry.aux.len(), 1);
        assert_eq!(entry.aux[0].source, "req-headers");
        assert_eq!(entry.aux[0].text, "X-Foo: bar");
    }

    #[test]
    fn read_entry_without_stages_is_legacy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB);
             CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
             CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);",
        )
        .unwrap();
        let head =
            serde_json::json!({"legacy": true, "messages": [{"role": "user", "content": "hi"}]});
        let head_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, blob_gz) VALUES ('e2', 's1', ?1)",
            rusqlite::params![head_bytes],
        )
        .unwrap();

        let entry = read_entry(&conn, "e2").unwrap();
        assert!(entry.is_legacy());
        assert_eq!(entry.head_payload, head);
        assert!(entry.stages.is_empty());
    }

    #[test]
    fn hot_entry_reader_reuses_one_schema_snapshot_for_multiple_reads() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_db_with_request_group(dir.path());
        let conn = Connection::open(path).unwrap();
        let reader = HotEntryReader::new(&conn).unwrap();
        assert_eq!(reader.columns(), entries_v2_columns(&conn).unwrap());
        assert_eq!(reader.read_entry("e1").unwrap().id, "e1");

        conn.execute("ALTER TABLE entries_v2 ADD COLUMN added_later TEXT", [])
            .unwrap();
        assert!(
            !reader
                .columns()
                .iter()
                .any(|column| column == "added_later"),
            "reader 生命周期内应复用创建时的 schema 快照"
        );
        assert_eq!(reader.read_entry("e1").unwrap().id, "e1");
    }

    #[test]
    fn list_entry_ids_and_columns_work() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_db_with_request_group(dir.path());
        let conn = Connection::open(&path).unwrap();

        let ids = list_entry_ids(&conn).unwrap();
        assert_eq!(ids, vec!["e1".to_string()]);

        let cols = entries_v2_columns(&conn).unwrap();
        assert!(cols.contains(&"prev_req_id".to_string()));
        assert!(cols.contains(&"blob_gz".to_string()));
    }
}
