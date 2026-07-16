//! **终审复核 major #2 修复**：删源幂等窗口回归测试。
//!
//! `delete_session`（HOT）：`COMMIT`（源已删）后、调用方把 `ledger`
//! 转移到 `Deleted` 前被杀，resume 重跑 `delete_session` 时源已空——
//! 修复前会走强制校验、因为「冷单元有 entry 但源查不到」而报错，导致
//! 整批 resume 卡死在这个 session 上（不是数据丢失，冷单元完好，但
//! 运维死锁）。修复后应识别为「已完成，仅需推进 ledger」。
//!
//! `delete_merged_or_legacy_session`（跨层）：模拟"部分层已删、部分层
//! 未删"的窗口——HOT 层已经删完但 TIER-1/seal 还没删时进程被杀，
//! resume 时调用方只为"仍有残留"的层构造 `sources`（HOT 层因为已经
//! 真的空了会传 `None`）。修复前的严格 verify 会因为"冷单元里那些原
//! 属于 HOT 的 entry 现在哪个 source 都找不到"而报错；修复后的宽松
//! verify 只验证"仍可从当前 sources 追溯到的 entry"，跳过已经不需要
//! 重新验证的部分。
//!
//! 全部测试只对**拷贝**跑（危险操作红线）。

use std::path::Path;

use archiver::coldunit::writer::write_cold_unit;
use archiver::delete::{DeleteError, MergedDeleteSources, delete_merged_or_legacy_session, delete_session};
use archiver::ledger::SourceTier;
use archiver::merge::{MergeSources, collect_session_entries};
use rusqlite::Connection;

fn make_full_schema_hot_db(dir: &Path, name: &str, session_id: &str, entry_ids: &[&str]) -> std::path::PathBuf {
    let path = dir.join(name);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, status TEXT, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
         CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
         CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT NOT NULL);",
    )
    .unwrap();
    let head = serde_json::json!({"k": "v"});
    let head_bytes = zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();
    for (i, id) in entry_ids.iter().enumerate() {
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, status, blob_gz) VALUES (?1, ?2, ?3, 'completed', ?4)",
            rusqlite::params![id, session_id, 1000 + i as i64, head_bytes],
        )
        .unwrap();
    }
    path
}

fn make_tier1_db_with_tier2_manifest(
    dir: &Path,
    name: &str,
    session_id: &str,
    seal_file: &str,
    entry_ids: &[&str],
) -> std::path::PathBuf {
    let path = dir.join(name);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, status TEXT, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
         CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
         CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT NOT NULL);
         CREATE TABLE tier1_locator (entry_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, seal_file TEXT NOT NULL, index_in_session INTEGER NOT NULL);
         CREATE TABLE tier2_manifest (entry_id TEXT PRIMARY KEY, session_id TEXT, seal_file TEXT, index_in_session INTEGER);",
    )
    .unwrap();
    for (idx, id) in entry_ids.iter().enumerate() {
        conn.execute(
            "INSERT INTO tier2_manifest (entry_id, session_id, seal_file, index_in_session) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![id, session_id, seal_file, idx as i64],
        )
        .unwrap();
    }
    path
}

fn make_tier2_seal_db(dir: &Path, filename: &str, session_id: &str, entries: &[(&str, i64, serde_json::Value)]) -> std::path::PathBuf {
    let path = dir.join(filename);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
         CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
    )
    .unwrap();
    let entry_ids: Vec<&str> = entries.iter().map(|(id, _, _)| *id).collect();
    let meta = serde_json::json!({
        "format": 2, "count": entries.len(), "windowLog": 24,
        "columns": ["[\"id\"]", "[\"sessionId\"]", "[\"startedAt\"]", "[\"clientRequest\",\"messages\"]"],
        "entryIds": entry_ids,
    });
    conn.execute("INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)", [meta.to_string()])
        .unwrap();
    let idx: Vec<i64> = (0..entries.len() as i64).collect();
    let insert_column = |name: &str, vals: Vec<serde_json::Value>| {
        let mut ndjson = String::new();
        for v in &vals {
            ndjson.push_str(&v.to_string());
            ndjson.push('\n');
        }
        let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
        let idx_bytes = serde_json::to_vec(&idx).unwrap();
        conn.execute(
            "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
            rusqlite::params![name, idx_bytes, compressed],
        )
        .unwrap();
    };
    insert_column("[\"id\"]", entries.iter().map(|(id, _, _)| serde_json::json!(id)).collect());
    insert_column("[\"sessionId\"]", entries.iter().map(|_| serde_json::json!(session_id)).collect());
    insert_column("[\"startedAt\"]", entries.iter().map(|(_, started_at, _)| serde_json::json!(started_at)).collect());
    insert_column(
        "[\"clientRequest\",\"messages\"]",
        entries.iter().map(|(_, _, head)| head.get("messages").cloned().unwrap_or(serde_json::Value::Null)).collect(),
    );
    path
}

#[test]
fn delete_session_is_idempotent_when_source_already_deleted_but_ledger_not_advanced() {
    let dir = tempfile::tempdir().unwrap();
    let session_id = "sess-idem-hot";
    let hot_path = make_full_schema_hot_db(dir.path(), "hot.db", session_id, &["e1", "e2"]);

    let entries = {
        let conn = Connection::open(&hot_path).unwrap();
        let ids: Vec<String> = {
            let mut stmt = conn.prepare("SELECT id FROM entries_v2 WHERE session_id = ?1").unwrap();
            stmt.query_map([session_id], |row| row.get::<_, String>(0)).unwrap().collect::<Result<Vec<_>, _>>().unwrap()
        };
        ids.iter().map(|id| archiver::db::hot::read_entry(&conn, id).unwrap()).collect::<Vec<_>>()
    };

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, session_id, entries, SourceTier::Hot).unwrap();

    let conn = Connection::open(&hot_path).unwrap();

    // 第一次删除：正常路径，源非空，走完整强制校验 + 真正删除。
    let first_report = delete_session(&conn, &cold_path, session_id, true).unwrap();
    assert_eq!(first_report.deleted_entry_count, 2);

    // 模拟"COMMIT 后、ledger 转移到 Deleted 前被杀，resume 重跑"——
    // 源已经空了，第二次调用不应报错，应识别为幂等短路。
    let second_report = delete_session(&conn, &cold_path, session_id, true);
    assert!(
        second_report.is_ok(),
        "源已空时重跑 delete_session 应幂等成功，而非报校验失败: {second_report:?}"
    );
    let second_report = second_report.unwrap();
    assert_eq!(
        second_report.deleted_entry_count, 0,
        "幂等短路不应报告删除了任何行（本次调用没有实际删除动作）"
    );
}

#[test]
fn delete_session_still_fails_when_cold_unit_missing_even_if_source_empty() {
    // 幂等短路不能变成"源空了就无条件放行"——若冷单元本身缺失/损坏，
    // 即使源恰好也是空的，也必须报错，不能掩盖冷单元丢失这个更严重的
    // 问题。
    let dir = tempfile::tempdir().unwrap();
    let session_id = "sess-empty-no-cold-unit";
    let hot_path = make_full_schema_hot_db(dir.path(), "hot.db", session_id, &[]);
    let conn = Connection::open(&hot_path).unwrap();

    let missing_cold_path = dir.path().join("does_not_exist.db");
    let result = delete_session(&conn, &missing_cold_path, session_id, true);
    assert!(matches!(result, Err(DeleteError::NotDurable { .. })));
}

#[test]
fn cross_tier_delete_is_reentrant_after_hot_layer_already_deleted() {
    // 模拟"HOT 层已删完、TIER-1/seal 层还没删"时进程被杀，resume 时
    // 调用方只为"仍有残留"的层构造 sources（HOT 层因为已经真的空了会
    // 传 None）——断言此时跨层删除仍能安全推进 TIER-1/seal 层，而不是
    // 因为"冷单元里原属于 HOT 的 entry 现在哪个 source 都找不到"而报错。
    let dir = tempfile::tempdir().unwrap();
    let session_id = "sess-partial-reentry";

    let hot_path = make_full_schema_hot_db(dir.path(), "history.db", session_id, &["e-hot"]);
    let seal_file_name = "archive-t2-sess-partial-reentry.db";
    let tier1_path =
        make_tier1_db_with_tier2_manifest(dir.path(), "archive.db", session_id, seal_file_name, &["e-seal"]);
    let seal_path = make_tier2_seal_db(
        dir.path(),
        seal_file_name,
        session_id,
        &[("e-seal", 100, serde_json::json!({"messages": [{"role": "user", "content": "seal-content"}]}))],
    );

    // 合并 + 写冷单元（一次性，模拟归档已经完成，只是删源被打断）。
    let (merged, stats) = {
        let hot_conn = archiver::db::connection::open_readonly(&hot_path).unwrap();
        let sources = MergeSources {
            hot: Some(&hot_conn),
            tier1: None,
            tier2_seal_files: vec![seal_path.clone()],
        };
        collect_session_entries(session_id, &sources).unwrap()
    };
    assert_eq!(stats.total_count(), 2);
    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, session_id, merged, SourceTier::Merged).unwrap();

    // 第一步：先只删 HOT 层（模拟"部分层已完成"的中断点——调用方在真实
    // 场景里会分别对每层调用一次跨层删除，这里直接构造"HOT 已经真的
    // 被删掉了"的状态来模拟这个中断点，而不依赖 delete_merged_or_
    // legacy_session 内部的分层提交顺序）。
    {
        let hot_conn = Connection::open(&hot_path).unwrap();
        hot_conn.execute("DELETE FROM entries_v2 WHERE session_id = ?1", [session_id]).unwrap();
    }

    // 第二步：resume——重新查询残留状态，HOT 已空所以 sources.hot=None，
    // TIER-1/seal 仍有残留所以提供 tier1+seal。这正是 `cli::run_archive_
    // legacy` 每次调用前的真实行为。
    let tier1_conn = Connection::open(&tier1_path).unwrap();
    let delete_sources = MergedDeleteSources {
        hot: None,
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };

    let report = delete_merged_or_legacy_session(&cold_path, &delete_sources, session_id, true);
    assert!(
        report.is_ok(),
        "部分层已删除后重入应能安全推进剩余层，而非因宽松校验缺失而报错: {report:?}"
    );
    let report = report.unwrap();
    assert!(report.hot.is_none(), "本次调用未提供 HOT 连接，报告里 hot 应为 None");
    assert_eq!(report.tier2_manifest_row_count, 1, "TIER-1 侧 tier2_manifest 索引应被清理");
    assert!(!seal_path.exists(), "TIER-2 seal 文件应被物理删除");

    // 冷单元应完好（仍含 2 个 entry，跨层删除不影响已写入的冷单元）。
    let assembled = archiver::coldunit::reader::read_cold_unit(&cold_path).unwrap();
    assert_eq!(assembled.entries.len(), 2);
}

#[test]
fn cross_tier_delete_still_validates_remaining_layers_strictly() {
    // 宽松校验不能变成"只要有一层是 None 就什么都不验"——仍需严格验证
    // 当前 sources 里能追溯到的每一个 entry。构造一个"TIER-1 侧的
    // entry 内容被篡改"场景，断言跨层删除仍然显式失败。
    let dir = tempfile::tempdir().unwrap();
    let session_id = "sess-partial-strict";

    let hot_path = make_full_schema_hot_db(dir.path(), "history.db", session_id, &["e-hot"]);
    let seal_file_name = "archive-t2-sess-partial-strict.db";
    let tier1_path =
        make_tier1_db_with_tier2_manifest(dir.path(), "archive.db", session_id, seal_file_name, &["e-seal"]);
    let seal_path = make_tier2_seal_db(
        dir.path(),
        seal_file_name,
        session_id,
        &[("e-seal", 100, serde_json::json!({"messages": [{"role": "user", "content": "original-content"}]}))],
    );

    let (merged, _stats) = {
        let hot_conn = archiver::db::connection::open_readonly(&hot_path).unwrap();
        let sources = MergeSources {
            hot: Some(&hot_conn),
            tier1: None,
            tier2_seal_files: vec![seal_path.clone()],
        };
        collect_session_entries(session_id, &sources).unwrap()
    };
    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, session_id, merged, SourceTier::Merged).unwrap();

    // HOT 已删（模拟部分层完成）。
    {
        let hot_conn = Connection::open(&hot_path).unwrap();
        hot_conn.execute("DELETE FROM entries_v2 WHERE session_id = ?1", [session_id]).unwrap();
    }

    // 篡改 TIER-1/seal 侧仍待删除的内容——重写 seal 文件的 messages 列。
    {
        let seal_conn = Connection::open(&seal_path).unwrap();
        let tampered = serde_json::json!([{"role": "user", "content": "TAMPERED"}]);
        let ndjson = format!("{}\n", tampered);
        let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
        seal_conn
            .execute(
                "UPDATE sealed_column SET blob = ?1 WHERE name = '[\"clientRequest\",\"messages\"]'",
                [compressed],
            )
            .unwrap();
    }

    let tier1_conn = Connection::open(&tier1_path).unwrap();
    let delete_sources = MergedDeleteSources {
        hot: None,
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };

    let result = delete_merged_or_legacy_session(&cold_path, &delete_sources, session_id, true);
    assert!(
        result.is_err(),
        "篡改了仍待删除层的内容应显式校验失败，宽松校验不应放行这种情形"
    );
    assert!(seal_path.exists(), "校验失败时不应删除 seal 文件");
}
