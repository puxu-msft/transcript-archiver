//! **多线程 `archive-legacy --jobs N` 编排回归测试**：多个「只存在于
//! TIER-1、HOT 完全无残留」的分裂 session 应能被线程池并发处理，
//! 结果与串行 `run_archive_legacy` 等价；单 session 失败不中止整批；
//! ledger 并发写入线程安全。
//!
//! 用合成的 TIER-1 直读 fixture（不涉及真实 TIER-2 seal 文件，简化
//! 测试构造，锁错误/单 session 失败容忍的机制与 golden seal 场景
//! （`tests/archive_legacy_e2e_test.rs`）完全一致——都是在
//! `archive_legacy_one_session_isolated` 内部的同一条错误传播路径）。

use std::path::Path;

use archiver::cli::{
    run_archive_legacy, run_archive_legacy_parallel, run_archive_legacy_parallel_with_memory_config,
};
use archiver::ledger::LedgerState;
use archiver::memory_pressure::MemoryPressureConfig;
use rusqlite::Connection;

fn make_empty_hot_db(dir: &Path, name: &str) -> std::path::PathBuf {
    let path = dir.join(name);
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
    path
}

/// TIER-1 `archive.db`：多个 tier-only session 的完整 entries_v2 行
/// （未 compact 分支，`enumerate_tier_only_split_sessions` 通过
/// `entries_v2` 表锚点即可发现，不需要 tier1_locator/tier2_manifest）。
fn make_tier1_db_with_sessions(
    dir: &Path,
    name: &str,
    session_count: usize,
    entries_per_session: usize,
) -> std::path::PathBuf {
    let path = dir.join(name);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
         CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
         CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT NOT NULL);
         CREATE TABLE tier1_locator (entry_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, seal_file TEXT NOT NULL, index_in_session INTEGER NOT NULL);
         CREATE TABLE tier2_manifest (entry_id TEXT PRIMARY KEY, session_id TEXT, seal_file TEXT, index_in_session INTEGER);",
    )
    .unwrap();

    let head = serde_json::json!({"k": "v"});
    let head_bytes = zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();

    for s in 0..session_count {
        let session_id = format!("legacy-sess-{s:04}");
        for e in 0..entries_per_session {
            let entry_id = format!("{session_id}-e{e}");
            conn.execute(
                "INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES (?1, ?2, 1000, ?3)",
                rusqlite::params![entry_id, session_id, head_bytes],
            )
            .unwrap();
        }
    }
    path
}

#[test]
fn parallel_legacy_run_matches_serial_run_for_multi_session_fixture() {
    let dir_serial = tempfile::tempdir().unwrap();
    let hot_db_serial = make_empty_hot_db(dir_serial.path(), "history.db");
    let tier1_db_serial = make_tier1_db_with_sessions(dir_serial.path(), "archive.db", 6, 2);
    let cold_unit_dir_serial = dir_serial.path().join("cold");
    let ledger_db_serial = dir_serial.path().join("ledger.db");
    let serial_report = run_archive_legacy(
        &hot_db_serial,
        &tier1_db_serial,
        dir_serial.path(),
        &cold_unit_dir_serial,
        &ledger_db_serial,
        false,
    )
    .unwrap();

    let dir_parallel = tempfile::tempdir().unwrap();
    let hot_db_parallel = make_empty_hot_db(dir_parallel.path(), "history.db");
    let tier1_db_parallel = make_tier1_db_with_sessions(dir_parallel.path(), "archive.db", 6, 2);
    let cold_unit_dir_parallel = dir_parallel.path().join("cold");
    let ledger_db_parallel = dir_parallel.path().join("ledger.db");
    let (parallel_report, failures) = run_archive_legacy_parallel(
        &hot_db_parallel,
        &tier1_db_parallel,
        dir_parallel.path(),
        &cold_unit_dir_parallel,
        &ledger_db_parallel,
        false,
        4,
    )
    .unwrap();

    assert!(
        failures.is_empty(),
        "健康 fixture 不应产生任何失败: {failures:?}"
    );

    let mut serial_ids = serial_report.processed_session_ids.clone();
    let mut parallel_ids = parallel_report.processed_session_ids.clone();
    serial_ids.sort();
    parallel_ids.sort();
    assert_eq!(
        serial_ids, parallel_ids,
        "并行与串行应产出相同的 session 集合"
    );

    for session_id in &parallel_report.processed_session_ids {
        let cold_path = cold_unit_dir_parallel.join(format!("{session_id}.db"));
        let assembled = archiver::coldunit::reader::read_cold_unit(&cold_path).unwrap();
        assert_eq!(
            assembled.entries.len(),
            2,
            "session {session_id} 应恰好 2 个 entry"
        );
    }
}

#[test]
fn parallel_legacy_run_reaches_deleted_state_and_ledger_is_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_empty_hot_db(dir.path(), "history.db");
    let tier1_db = make_tier1_db_with_sessions(dir.path(), "archive.db", 5, 2);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let (report, failures) = run_archive_legacy_parallel(
        &hot_db,
        &tier1_db,
        dir.path(),
        &cold_unit_dir,
        &ledger_db,
        true,
        4,
    )
    .unwrap();

    assert!(failures.is_empty(), "failures: {failures:?}");
    assert_eq!(report.processed_session_ids.len(), 5);
    assert!(report.session_reports.iter().all(|r| r.deleted));

    let ledger = archiver::ledger::LedgerStore::open(&ledger_db).unwrap();
    let records = ledger.list_all().unwrap();
    assert_eq!(
        records.len(),
        5,
        "ledger 应含全部 5 个 session 的记录（无并发写丢失）"
    );
    for record in &records {
        assert_eq!(record.state, LedgerState::Deleted);
    }

    let tier1_conn = Connection::open(&tier1_db).unwrap();
    let remaining: i64 = tier1_conn
        .query_row("SELECT COUNT(*) FROM entries_v2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(remaining, 0, "全部 session 的 TIER-1 行都应被删除");
}

#[test]
fn parallel_legacy_run_skips_failed_session_but_completes_others() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_empty_hot_db(dir.path(), "history.db");
    let tier1_db = make_tier1_db_with_sessions(dir.path(), "archive.db", 5, 2);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");
    std::fs::create_dir_all(&cold_unit_dir).unwrap();

    // 让 legacy-sess-0002 的目标冷单元路径预先存在为一个目录，触发
    // `write_cold_unit` 失败——验证其它健康 session 仍能被并行处理完成。
    let poisoned_path = cold_unit_dir.join("legacy-sess-0002.db");
    std::fs::create_dir_all(&poisoned_path).unwrap();

    let (report, failures) = run_archive_legacy_parallel(
        &hot_db,
        &tier1_db,
        dir.path(),
        &cold_unit_dir,
        &ledger_db,
        false,
        4,
    )
    .unwrap();

    assert_eq!(failures.len(), 1, "应恰好 1 个 session 失败: {failures:?}");
    assert_eq!(failures[0].session_id, "legacy-sess-0002");

    let mut processed = report.processed_session_ids.clone();
    processed.sort();
    assert_eq!(
        processed,
        vec![
            "legacy-sess-0000".to_string(),
            "legacy-sess-0001".to_string(),
            "legacy-sess-0003".to_string(),
            "legacy-sess-0004".to_string(),
        ],
        "失败的 legacy-sess-0002 不应出现在已处理列表里，其余 4 个应正常完成"
    );
}

#[test]
fn critical_memory_pressure_defers_all_legacy_sessions_without_writing_or_deleting_source() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_empty_hot_db(dir.path(), "history.db");
    let tier1_db = make_tier1_db_with_sessions(dir.path(), "archive.db", 3, 2);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");
    let pressure_config = MemoryPressureConfig {
        critical_available_ratio: 1.0,
        critical_psi_some_avg10: f64::INFINITY,
        critical_psi_full_avg10: f64::INFINITY,
        ..MemoryPressureConfig::default()
    };

    let (report, failures) = run_archive_legacy_parallel_with_memory_config(
        &hot_db,
        &tier1_db,
        dir.path(),
        &cold_unit_dir,
        &ledger_db,
        true,
        4,
        pressure_config,
    )
    .unwrap();

    assert!(report.processed_session_ids.is_empty());
    assert_eq!(failures.len(), 3);
    assert!(
        failures
            .iter()
            .all(|failure| failure.error.contains("critical"))
    );
    assert_eq!(std::fs::read_dir(&cold_unit_dir).unwrap().count(), 0);
    let conn = Connection::open(&tier1_db).unwrap();
    let remaining: i64 = conn
        .query_row("SELECT COUNT(*) FROM entries_v2", [], |row| row.get(0))
        .unwrap();
    assert_eq!(remaining, 6, "critical 压力下 TIER-1 源必须原样保留");
}
