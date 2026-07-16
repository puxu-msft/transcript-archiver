//! `archive-orphans` 子命令端到端集成测试（session_id 为 NULL/空字符串
//! 的孤儿 entry 归档路径）。
//!
//! **危险操作红线**：全程只操作 `tempfile::tempdir()` 里的合成拷贝，绝不
//! 触碰真实 `~/.local/share/copilot-api/history.db`/`history-v2`。

use std::path::Path;

use archiver::cli::run_archive_orphans;
use archiver::coldunit::reader::read_cold_unit;
use archiver::ledger::{LedgerState, LedgerStore};
use archiver::session_select::NULL_SESSION_CONTAINER_ID;
use rusqlite::Connection;

fn zstd_json(value: &serde_json::Value) -> Vec<u8> {
    zstd::stream::encode_all(serde_json::to_vec(value).unwrap().as_slice(), 3).unwrap()
}

/// 构造一个混合了孤儿 entry（`session_id` 为 NULL/空字符串）与正常
/// session entry 的 HOT `history.db` fixture。
fn make_hot_db_with_orphans(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("history.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
         CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
         CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT NOT NULL);",
    )
    .unwrap();

    let rows: [(&str, Option<&str>, i64); 4] = [
        ("orphan-null", None, 1000),
        ("orphan-empty", Some(""), 1100),
        ("normal-1", Some("real-session"), 1000),
        ("normal-2", Some("real-session"), 1100),
    ];
    for (id, session_id, started_at) in rows {
        let head = serde_json::json!({"messages": [{"role": "user", "content": id}]});
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![id, session_id, started_at, zstd_json(&head)],
        )
        .unwrap();
    }
    path
}

fn make_empty_hot_db(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("history.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
         CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
         CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT NOT NULL);
         INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES ('normal-1', 'real-session', 1000, x'00');",
    )
    .unwrap();
    path
}

#[test]
fn archive_orphans_dry_run_reports_correctly_and_does_not_touch_source() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db_with_orphans(dir.path());
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let before_hash = sha256_of(&hot_db);

    let report = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, false, &ledger_db).unwrap();

    assert_eq!(report.orphan_entry_count, 2, "只应选中 2 个孤儿 entry");
    assert!(!report.skipped_already_done);
    assert!(!report.deleted, "未 confirm 时不应删除任何源数据");

    let after_hash = sha256_of(&hot_db);
    assert_eq!(before_hash, after_hash, "未 confirm 时不得修改源库任何字节");

    // 冷单元已写入，容器 session_id 是合成值，且每个 entry 自己的
    // session_id 原样保留（无损性核心断言）。
    let cold_path = cold_unit_dir.join(format!("{NULL_SESSION_CONTAINER_ID}.db"));
    assert!(cold_path.exists());
    let assembled = read_cold_unit(&cold_path).unwrap();
    assert_eq!(assembled.session_id, NULL_SESSION_CONTAINER_ID);
    let mut by_id: std::collections::HashMap<_, _> = assembled
        .entries
        .iter()
        .map(|e| (e.entry_id.clone(), e.session_id.clone()))
        .collect();
    assert_eq!(by_id.remove("orphan-null").unwrap(), None);
    assert_eq!(by_id.remove("orphan-empty").unwrap(), Some(String::new()));
    assert_eq!(by_id.len(), 0, "只应含 2 个孤儿 entry，不含正常 session entry");

    // 正常 session 的 entry 完全不受影响。
    let conn = Connection::open(&hot_db).unwrap();
    let normal_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = 'real-session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(normal_count, 2);
}

#[test]
fn archive_orphans_confirm_deletes_only_orphans_and_verify_integrity_passes() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db_with_orphans(dir.path());
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let report = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert_eq!(report.orphan_entry_count, 2);
    assert!(report.deleted);

    let conn = Connection::open(&hot_db).unwrap();
    let orphan_remaining: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id IS NULL OR session_id = ''",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(orphan_remaining, 0, "孤儿 entry 应已全部删除");

    let normal_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = 'real-session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(normal_count, 2, "非孤儿 entry 不受影响");

    let cold_path = cold_unit_dir.join(format!("{NULL_SESSION_CONTAINER_ID}.db"));
    let integrity = archiver::verify::verify_cold_unit_integrity(&cold_path).unwrap();
    assert!(integrity.object_index_count > 0);

    let ledger = LedgerStore::open(&ledger_db).unwrap();
    let record = ledger.get(NULL_SESSION_CONTAINER_ID).unwrap().unwrap();
    assert_eq!(record.state, LedgerState::Deleted);
}

#[test]
fn archive_orphans_second_run_is_idempotent_via_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db_with_orphans(dir.path());
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let first = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert!(first.deleted);

    // 第二次运行：源已空，`select_cold_orphan_entry_ids` 会返回空集合，
    // 应优雅报告 0 个而不是重复删除/报错。
    let second = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert_eq!(second.orphan_entry_count, 0);
}

#[test]
fn archive_orphans_with_no_orphans_reports_zero_gracefully() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_empty_hot_db(dir.path());
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let report = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert_eq!(report.orphan_entry_count, 0);
    assert!(!report.deleted);
    assert!(!report.skipped_already_done);

    let cold_path = cold_unit_dir.join(format!("{NULL_SESSION_CONTAINER_ID}.db"));
    assert!(!cold_path.exists(), "没有孤儿时不应写任何冷单元文件");
}

fn sha256_of(path: &Path) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    let bytes = std::fs::read(path).unwrap();
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}
