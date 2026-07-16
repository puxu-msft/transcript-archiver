//! `archive-orphans` 子命令端到端集成测试（`session_id` 为 NULL/空字符串
//! 的孤儿 entry，按 `prev_req_id` 连通分量拆分成 N 条会话链归档路径）。
//!
//! **危险操作红线**：全程只操作 `tempfile::tempdir()` 里的合成拷贝，绝不
//! 触碰真实 `~/.local/share/copilot-api/history.db`/`history-v2`。

use std::path::Path;

use archiver::cli::run_archive_orphans;
use archiver::coldunit::reader::read_cold_unit;
use archiver::ledger::{LedgerState, LedgerStore};
use archiver::session_select::{
    GENERATED_SESSION_ID_META_KEY, ORIGINAL_SESSION_ID_NULL_META_KEY, generate_chain_session_id,
};
use rusqlite::Connection;

fn zstd_json(value: &serde_json::Value) -> Vec<u8> {
    zstd::stream::encode_all(serde_json::to_vec(value).unwrap().as_slice(), 3).unwrap()
}

/// 构造一个含 **2 条独立 `prev_req_id` 链**的孤儿 entry（`session_id`
/// NULL/空字符串）+ 一个正常 session 的 HOT `history.db` fixture。
///
/// 链 A：`a1 <- a2 <- a3`（`a2.prev_req_id = a1`，`a3.prev_req_id = a2`）。
/// 链 B：`b1 <- b2`（完全独立，`prev_req_id` 不指向链 A 任何成员）。
fn make_hot_db_with_two_orphan_chains(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("history.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, prev_req_id TEXT, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
         CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
         CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT NOT NULL);",
    )
    .unwrap();

    let rows: [(&str, Option<&str>, i64, Option<&str>); 7] = [
        ("a1", None, 1000, None),
        ("a2", None, 1100, Some("a1")),
        ("a3", None, 1200, Some("a2")),
        ("b1", Some(""), 2000, None),
        ("b2", Some(""), 2100, Some("b1")),
        ("normal-1", Some("real-session"), 1000, None),
        ("normal-2", Some("real-session"), 1100, None),
    ];
    for (id, session_id, started_at, prev_req_id) in rows {
        let head = serde_json::json!({"messages": [{"role": "user", "content": id}]});
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, prev_req_id, blob_gz) VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![id, session_id, started_at, prev_req_id, zstd_json(&head)],
        )
        .unwrap();
    }
    path
}

fn make_empty_hot_db(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("history.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, prev_req_id TEXT, blob_gz BLOB);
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

fn read_cold_meta(cold_path: &Path, key: &str) -> Option<String> {
    let conn = Connection::open_with_flags(cold_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap();
    conn.query_row("SELECT v FROM cold_meta WHERE k = ?1", [key], |row| {
        row.get::<_, String>(0)
    })
    .ok()
}

#[test]
fn archive_orphans_dry_run_splits_into_two_chains_and_marks_generated_without_touching_source() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db_with_two_orphan_chains(dir.path());
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let before_hash = sha256_of(&hot_db);

    let report = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, false, &ledger_db).unwrap();

    assert_eq!(report.orphan_entry_count, 5, "两条链共 3+2=5 个孤儿 entry");
    assert_eq!(report.group_count, 2, "应拆分成 2 条独立会话链");
    assert_eq!(report.archived_generated_session_ids.len(), 2);
    assert!(report.skipped_already_done_generated_session_ids.is_empty());
    assert!(!report.deleted, "未 confirm 时不应删除任何源数据");

    let after_hash = sha256_of(&hot_db);
    assert_eq!(before_hash, after_hash, "未 confirm 时不得修改源库任何字节");

    let expected_id_a = generate_chain_session_id("a1");
    let expected_id_b = generate_chain_session_id("b1");
    assert!(report.archived_generated_session_ids.contains(&expected_id_a));
    assert!(report.archived_generated_session_ids.contains(&expected_id_b));

    // 冷单元 A：容器 session_id 是生成值，cold_meta 有生成标记，
    // 每个 entry 自己的 session_id 原样保留为 NULL（无损性核心断言）。
    let cold_path_a = cold_unit_dir.join(format!("{expected_id_a}.db"));
    assert!(cold_path_a.exists());
    let assembled_a = read_cold_unit(&cold_path_a).unwrap();
    assert_eq!(assembled_a.session_id, expected_id_a);
    assert_eq!(assembled_a.entries.len(), 3, "链 A 应含 a1/a2/a3 共 3 条");
    for entry in &assembled_a.entries {
        assert_eq!(
            entry.session_id, None,
            "链 A 每个 entry 的原始 session_id 必须仍是 NULL"
        );
    }
    assert_eq!(
        read_cold_meta(&cold_path_a, GENERATED_SESSION_ID_META_KEY),
        Some("1".to_string()),
        "冷单元必须标记 session_id 是生成的"
    );
    assert_eq!(
        read_cold_meta(&cold_path_a, ORIGINAL_SESSION_ID_NULL_META_KEY),
        Some("1".to_string()),
        "冷单元必须标记原始 session_id 为 NULL"
    );

    // 冷单元 B：同样验证，且 b1/b2 原始 session_id 是空字符串（而非
    // None）——两种「孤儿」写法都应被正确处理、正确标记、正确无损。
    let cold_path_b = cold_unit_dir.join(format!("{expected_id_b}.db"));
    let assembled_b = read_cold_unit(&cold_path_b).unwrap();
    assert_eq!(assembled_b.entries.len(), 2, "链 B 应含 b1/b2 共 2 条");
    for entry in &assembled_b.entries {
        assert_eq!(
            entry.session_id,
            Some(String::new()),
            "链 B 每个 entry 的原始 session_id 必须仍是空字符串"
        );
    }
    assert_eq!(
        read_cold_meta(&cold_path_b, GENERATED_SESSION_ID_META_KEY),
        Some("1".to_string())
    );

    // 正常 session 的 entry 完全不受影响，不出现在任何冷单元里。
    let conn = Connection::open(&hot_db).unwrap();
    let normal_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = 'real-session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(normal_count, 2);
    let all_entry_ids: std::collections::HashSet<String> = assembled_a
        .entries
        .iter()
        .chain(assembled_b.entries.iter())
        .map(|e| e.entry_id.clone())
        .collect();
    assert!(!all_entry_ids.contains("normal-1"));
    assert!(!all_entry_ids.contains("normal-2"));
}

#[test]
fn archive_orphans_confirm_deletes_only_orphans_across_both_chains_and_verify_integrity_passes() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db_with_two_orphan_chains(dir.path());
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let report = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert_eq!(report.orphan_entry_count, 5);
    assert_eq!(report.group_count, 2);
    assert!(report.deleted);

    let conn = Connection::open(&hot_db).unwrap();
    let orphan_remaining: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id IS NULL OR session_id = ''",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(orphan_remaining, 0, "两条链的孤儿 entry 应已全部删除");

    let normal_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = 'real-session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(normal_count, 2, "非孤儿 entry 不受影响");

    let expected_id_a = generate_chain_session_id("a1");
    let expected_id_b = generate_chain_session_id("b1");
    for generated_id in [&expected_id_a, &expected_id_b] {
        let cold_path = cold_unit_dir.join(format!("{generated_id}.db"));
        let integrity = archiver::verify::verify_cold_unit_integrity(&cold_path).unwrap();
        assert!(integrity.object_index_count > 0);
    }

    let ledger = LedgerStore::open(&ledger_db).unwrap();
    for generated_id in [&expected_id_a, &expected_id_b] {
        let record = ledger.get(generated_id).unwrap().unwrap();
        assert_eq!(record.state, LedgerState::Deleted);
    }
}

#[test]
fn archive_orphans_second_run_is_idempotent_via_ledger() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db_with_two_orphan_chains(dir.path());
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let first = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert!(first.deleted);

    // 第二次运行：源已空，分组函数会返回空集合，应优雅报告 0 个而不是
    // 重复删除/报错。
    let second = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert_eq!(second.orphan_entry_count, 0);
    assert_eq!(second.group_count, 0);
}

#[test]
fn archive_orphans_with_no_orphans_reports_zero_gracefully() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_empty_hot_db(dir.path());
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let report = run_archive_orphans(&hot_db, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert_eq!(report.orphan_entry_count, 0);
    assert_eq!(report.group_count, 0);
    assert!(!report.deleted);
    assert!(report.archived_generated_session_ids.is_empty());
    assert!(report.skipped_already_done_generated_session_ids.is_empty());

    assert!(
        std::fs::read_dir(&cold_unit_dir)
            .map(|mut it| it.next().is_none())
            .unwrap_or(true),
        "没有孤儿时不应写任何冷单元文件"
    );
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
