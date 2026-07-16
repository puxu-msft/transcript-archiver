//! TIER-1 `archive.db` 读取入口。
//!
//! plan.md §0（Phase 4 kick-off 关键提醒）：TIER-1 **并非总是**「同 HOT
//! schema 直读」——上游 `tier1-compact.ts` 会把 tier-1 session 的 heavy
//! `entry_stages` 进一步搬到独立的列式 seal 文件
//! `archive-t1-<session>.db`（与 tier-2 **同一套** `sealed_column`/
//! `sealed_meta` 格式，只是文件名前缀 `t1` 而非 `t2`），并在 `archive.db`
//! 里落一张 `tier1_locator(entry_id, session_id, seal_file,
//! index_in_session)` 表做定位（`schema.ts::TIER1_LOCATOR_DDL`）。
//!
//! 因此读一个 TIER-1 entry 分两支：
//! 1. **直读分支**：`entry_stages` 里还有该 entry 的 stage 行（未
//!    compact）——直接复用 [`crate::db::hot::read_entry`]（schema 与 HOT
//!    相同，`db::codec` 已在 Phase 1 文档明确"供 Phase 4 `db/tier1.rs`
//!    直接复用，避免重复实现"）。
//! 2. **locator 分支**：`entry_stages` 已被 compact 搬走，`tier1_locator`
//!    命中——转发到 [`crate::db::seal_reader`] 读取
//!    `archive-t1-<session>.db`（复用与 tier-2 相同的解码器）。
//!
//! 判断走哪支的依据镜像上游 `read.ts::getEntryById` 的 `tier==="archive"`
//! 分支：先查 `tier1_locator`，命中则走 seal 读适配层（若 seal 文件里也
//! 查不到，上游会退回 assembleFullEntry；本模块的策略更严格——locator
//! 命中但 seal 读不到视为数据不一致，显式报错，而不是静默退回 stages，
//! 因为 compact 操作本身已经把 entry_stages 行删除了，退回 stages 只会
//! 读到空结果，掩盖真实的不一致）。

use rusqlite::{Connection, OptionalExtension};
use thiserror::Error;

use crate::db::hot::{self, HotReadError};
use crate::db::seal_reader::{self, SealReadError};
use crate::model::Entry;

#[derive(Debug, Error)]
pub enum Tier1ReadError {
    #[error("sqlite 查询失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error(transparent)]
    Hot(#[from] HotReadError),

    #[error(transparent)]
    Seal(#[from] SealReadError),

    #[error(
        "tier1_locator 命中（entry_id={entry_id}, seal_file={seal_file}），但对应 seal 文件不存在或读不到该 entry（数据不一致，可能是 compact 半途中断）"
    )]
    LocatorTargetMissing { entry_id: String, seal_file: String },
}

/// `tier1_locator` 命中记录：定位到哪个 seal 文件的第几个 entry。
#[derive(Debug, Clone, PartialEq)]
pub struct Tier1Locator {
    pub session_id: String,
    pub seal_file: String,
    pub index_in_session: i64,
}

/// 查询 `tier1_locator` 表，看该 entry 是否已被 compact 搬到独立 seal
/// 文件里。返回 `None` 表示未 compact（应走 `entry_stages` 直读分支）。
///
/// **表不存在时的处理**：某些 TIER-1 `archive.db`（尤其是尚未跑过
/// `tier1-compact` 的实例，如 Phase 0 抽取的 `tests/fixtures/
/// tier1_small.db`）可能压根没有 `tier1_locator` 表——这不是错误，而是
/// "从未 compact 过"的正常状态，一律按"未命中"处理（走直读分支）。
pub fn lookup_locator(
    conn: &Connection,
    entry_id: &str,
) -> Result<Option<Tier1Locator>, Tier1ReadError> {
    let has_table: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tier1_locator'",
            [],
            |_row| Ok(()),
        )
        .optional()?
        .is_some();
    if !has_table {
        return Ok(None);
    }

    let row: Option<(String, String, i64)> = conn
        .query_row(
            "SELECT session_id, seal_file, index_in_session FROM tier1_locator WHERE entry_id = ?1",
            [entry_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    Ok(
        row.map(|(session_id, seal_file, index_in_session)| Tier1Locator {
            session_id,
            seal_file,
            index_in_session,
        }),
    )
}

/// 读取一个 TIER-1 entry：先查 `tier1_locator`，命中则转发到 seal 读
/// 适配层（`seal_dir` 是 `archive-t1-*.db` 所在目录，通常与 `archive.db`
/// 同目录，镜像上游 `resolveArchiveDir`）；未命中则复用
/// [`crate::db::hot::read_entry`] 直读 `entry_stages`。
pub fn read_tier1_entry(
    conn: &Connection,
    seal_dir: &std::path::Path,
    entry_id: &str,
) -> Result<Entry, Tier1ReadError> {
    if let Some(locator) = lookup_locator(conn, entry_id)? {
        let seal_path = seal_dir.join(&locator.seal_file);
        let seal_conn =
            Connection::open_with_flags(&seal_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(|_| Tier1ReadError::LocatorTargetMissing {
                    entry_id: entry_id.to_string(),
                    seal_file: locator.seal_file.clone(),
                })?;
        let entry = seal_reader::read_sealed_entry(
            &seal_conn,
            seal_path.to_str().unwrap_or_default(),
            locator.index_in_session as usize,
            Some(&locator.session_id),
        )?;
        return entry.ok_or_else(|| Tier1ReadError::LocatorTargetMissing {
            entry_id: entry_id.to_string(),
            seal_file: locator.seal_file,
        });
    }

    Ok(hot::read_entry(conn, entry_id)?)
}

/// 列出一个 TIER-1 `archive.db` 里全部 `entries_v2.id`（复用
/// [`crate::db::hot::list_entry_ids`]——TIER-1 索引表 `entries_v2` 与
/// HOT 同 schema，即使某些 entry 的 heavy 数据已被 compact 搬走，索引行
/// 本身仍留在 `entries_v2` 里，见 `tier1-compact.ts` 模块文档："archive.db
/// shrinks to a compact index"）。
pub fn list_tier1_entry_ids(conn: &Connection) -> Result<Vec<String>, Tier1ReadError> {
    Ok(hot::list_entry_ids(conn)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::connection::open_readonly;

    /// 构造一个"混合"TIER-1 archive.db：一个 entry 未 compact（直读
    /// 分支），另一个 entry 已 compact（tier1_locator 命中，需转发到
    /// 独立 seal 文件）。
    fn make_mixed_tier1_db(dir: &std::path::Path) -> std::path::PathBuf {
        let path = dir.join("archive.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB);
             CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
             CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
             CREATE TABLE tier1_locator (entry_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, seal_file TEXT NOT NULL, index_in_session INTEGER NOT NULL);",
        )
        .unwrap();

        // entry "direct1"：未 compact，entry_stages 里还有数据。
        let head1 = serde_json::json!({"foo": "bar"});
        let head1_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&head1).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, blob_gz) VALUES ('direct1', 'sess-a', ?1)",
            rusqlite::params![head1_bytes],
        )
        .unwrap();
        let stage_payload = serde_json::json!({"c": 3});
        let stage_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&stage_payload).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entry_stages (entry_id, stage, attempt_index, created_at, blob_gz) VALUES ('direct1', 'client_request', -1, 0, ?1)",
            rusqlite::params![stage_bytes],
        )
        .unwrap();

        // entry "compacted1"：已 compact，entry_stages 里没有数据了，
        // tier1_locator 指向 archive-t1-sess-b.db。
        let head2 = serde_json::json!({"meta_only": true});
        let head2_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&head2).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, blob_gz) VALUES ('compacted1', 'sess-b', ?1)",
            rusqlite::params![head2_bytes],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO tier1_locator (entry_id, session_id, seal_file, index_in_session) VALUES ('compacted1', 'sess-b', 'archive-t1-sess-b.db', 0)",
            [],
        )
        .unwrap();

        // 对应的 archive-t1-sess-b.db seal 文件（v2 家族，独立 idx 列）。
        let seal_path = dir.join("archive-t1-sess-b.db");
        let seal_conn = Connection::open(&seal_path).unwrap();
        seal_conn
            .execute_batch(
                "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                 CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
            )
            .unwrap();
        let meta = serde_json::json!({
            "format": 2, "count": 1, "windowLog": 24,
            "columns": ["[\"id\"]", "[\"sessionId\"]", "[\"clientRequest\"]"],
            "entryIds": ["compacted1"],
        });
        seal_conn
            .execute(
                "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
                [meta.to_string()],
            )
            .unwrap();
        for (name, val) in [
            ("[\"id\"]", serde_json::json!("compacted1")),
            ("[\"sessionId\"]", serde_json::json!("sess-b")),
            (
                "[\"clientRequest\"]",
                serde_json::json!({"messages": [{"role": "user", "content": "hi"}]}),
            ),
        ] {
            let ndjson = format!("{}\n", val);
            let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
            let idx_bytes = serde_json::to_vec(&[0i64]).unwrap();
            seal_conn
                .execute(
                    "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
                    rusqlite::params![name, idx_bytes, compressed],
                )
                .unwrap();
        }

        path
    }

    #[test]
    fn read_tier1_entry_direct_branch_reuses_hot_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_mixed_tier1_db(dir.path());
        let conn = open_readonly(&path).unwrap();

        let entry = read_tier1_entry(&conn, dir.path(), "direct1").unwrap();
        assert_eq!(entry.id, "direct1");
        assert_eq!(entry.session_id.as_deref(), Some("sess-a"));
        assert_eq!(entry.head_payload, serde_json::json!({"foo": "bar"}));
        assert_eq!(entry.stages.len(), 1);
        assert_eq!(entry.stages[0].stage, "client_request");
    }

    #[test]
    fn read_tier1_entry_locator_branch_forwards_to_seal_reader() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_mixed_tier1_db(dir.path());
        let conn = open_readonly(&path).unwrap();

        let entry = read_tier1_entry(&conn, dir.path(), "compacted1").unwrap();
        assert_eq!(entry.id, "compacted1");
        assert_eq!(entry.session_id.as_deref(), Some("sess-b"));
        // seal 里没有 head_payload 概念，应为 Null（见 seal_reader 模块文档）。
        assert_eq!(entry.head_payload, serde_json::Value::Null);
        let stage_names: Vec<&str> = entry.stages.iter().map(|s| s.stage.as_str()).collect();
        assert!(stage_names.contains(&"client_request"));
    }

    #[test]
    fn lookup_locator_returns_none_when_table_absent() {
        // 未跑过 compact 的 archive.db（如 Phase 0 抽取的 tier1_small.db）
        // 压根没有 tier1_locator 表——应正常返回 None，而非报错。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("no_locator.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB);
             CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);",
        )
        .unwrap();
        let conn = open_readonly(&path).unwrap();
        let result = lookup_locator(&conn, "whatever").unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn list_tier1_entry_ids_reuses_hot_logic() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_mixed_tier1_db(dir.path());
        let conn = open_readonly(&path).unwrap();
        let mut ids = list_tier1_entry_ids(&conn).unwrap();
        ids.sort();
        assert_eq!(ids, vec!["compacted1".to_string(), "direct1".to_string()]);
    }
}
