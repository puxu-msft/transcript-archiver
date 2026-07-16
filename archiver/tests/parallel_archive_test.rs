//! **多线程归档编排回归测试**：`cli::run_archive_parallel`/
//! `cli::run_archive_legacy_parallel` 与其串行对应版本
//! （`run_archive`/`run_archive_legacy`）在正确性上应等价——session 之间
//! 相互独立并发处理，不应产生跨 session 串号/丢失/重复；单 session
//! 失败不应中止整批；ledger 并发写入线程安全。

use std::path::Path;

use archiver::cli::{run_archive, run_archive_parallel, run_archive_parallel_with_memory_config};
use archiver::ledger::{LedgerState, LedgerStore};
use archiver::memory_pressure::MemoryPressureConfig;
use rusqlite::Connection;

fn make_multi_session_db(
    dir: &Path,
    session_count: usize,
    entries_per_session: usize,
) -> std::path::PathBuf {
    let path = dir.join("hot.db");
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

    let head = serde_json::json!({"k": "v"});
    let head_bytes = zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();

    for s in 0..session_count {
        let session_id = format!("sess-{s:04}");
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
fn parallel_run_matches_serial_run_for_multi_session_fixture() {
    // 串行跑一遍作为 ground truth。
    let dir_serial = tempfile::tempdir().unwrap();
    let hot_db_serial = make_multi_session_db(dir_serial.path(), 8, 3);
    let cold_unit_dir_serial = dir_serial.path().join("cold");
    let ledger_db_serial = dir_serial.path().join("ledger.db");
    let serial_report = run_archive(
        &hot_db_serial,
        None,
        5000,
        &cold_unit_dir_serial,
        false,
        &ledger_db_serial,
    )
    .unwrap();

    // 并行跑一遍（jobs=4），应产生等价结果（session 集合相同、每个
    // session 的冷单元内容与不串号）。
    let dir_parallel = tempfile::tempdir().unwrap();
    let hot_db_parallel = make_multi_session_db(dir_parallel.path(), 8, 3);
    let cold_unit_dir_parallel = dir_parallel.path().join("cold");
    let ledger_db_parallel = dir_parallel.path().join("ledger.db");
    let (parallel_report, failures) = run_archive_parallel(
        &hot_db_parallel,
        None,
        5000,
        &cold_unit_dir_parallel,
        false,
        &ledger_db_parallel,
        4,
    )
    .unwrap();

    assert!(
        failures.is_empty(),
        "健康 fixture 不应产生任何失败: {failures:?}"
    );

    let mut serial_ids = serial_report.archived_session_ids.clone();
    let mut parallel_ids = parallel_report.archived_session_ids.clone();
    serial_ids.sort();
    parallel_ids.sort();
    assert_eq!(
        serial_ids, parallel_ids,
        "并行与串行应产出相同的 session 集合"
    );

    for session_id in &parallel_report.archived_session_ids {
        let cold_path = cold_unit_dir_parallel.join(format!("{session_id}.db"));
        let assembled = archiver::coldunit::reader::read_cold_unit(&cold_path).unwrap();
        assert_eq!(
            assembled.entries.len(),
            3,
            "session {session_id} 应恰好 3 个 entry"
        );
        for e in &assembled.entries {
            assert!(
                e.entry_id.starts_with(session_id.as_str()),
                "entry {} 不应串到别的 session 的冷单元里（并行写入互相独立）",
                e.entry_id
            );
        }
    }
}

#[test]
fn parallel_run_reaches_deleted_state_and_ledger_is_consistent() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_multi_session_db(dir.path(), 6, 2);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let (report, failures) =
        run_archive_parallel(&hot_db, None, 5000, &cold_unit_dir, true, &ledger_db, 4).unwrap();

    assert!(failures.is_empty(), "failures: {failures:?}");
    assert_eq!(report.deleted_session_ids.len(), 6);

    // ledger 应记录全部 6 个 session 都到达 Deleted（并发写入 ledger
    // 线程安全的证据：若有竞争丢失写入，这里的计数会不足 6）。
    let ledger = LedgerStore::open(&ledger_db).unwrap();
    let records = ledger.list_all().unwrap();
    assert_eq!(
        records.len(),
        6,
        "ledger 应含全部 6 个 session 的记录（无并发写丢失）"
    );
    for record in &records {
        assert_eq!(record.state, LedgerState::Deleted);
    }

    // HOT 库应已删空全部 6 个 session 的行。
    let hot_conn = Connection::open(&hot_db).unwrap();
    let remaining: i64 = hot_conn
        .query_row("SELECT COUNT(*) FROM entries_v2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(remaining, 0);
}

#[test]
fn parallel_run_skips_failed_session_but_completes_others() {
    // 构造一个场景：其中一个 session 的冷单元输出路径预先被占用为一个
    // 目录（而非文件），触发 `write_cold_unit` 在该 session 上失败——
    // 验证其它健康 session 仍能被并行处理完成，不因为一个 session 失败
    // 而整批中止（对应"锁错误/单 session 失败不中止整批"的核心诉求；
    // 这里用一个更容易确定性复现的失败源代替真实 SQLITE_BUSY 竞争，
    // 但错误处理路径完全一致——两者都通过 Err 从
    // `archive_one_session_isolated` 冒出，被并行编排捕获汇总）。
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_multi_session_db(dir.path(), 5, 2);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");
    std::fs::create_dir_all(&cold_unit_dir).unwrap();

    // 让 sess-0002 的目标冷单元路径预先存在为一个目录，
    // `write_cold_unit`/`SessionWriter::create` 遇到"文件已存在"会报错
    // （`WriteError`），从而使该 session 处理失败。
    let poisoned_path = cold_unit_dir.join("sess-0002.db");
    std::fs::create_dir_all(&poisoned_path).unwrap();

    let (report, failures) =
        run_archive_parallel(&hot_db, None, 5000, &cold_unit_dir, false, &ledger_db, 4).unwrap();

    assert_eq!(failures.len(), 1, "应恰好 1 个 session 失败: {failures:?}");
    assert_eq!(failures[0].session_id, "sess-0002");

    // 其它 4 个健康 session 应正常完成（不因为 sess-0002 失败而被中止）。
    let mut archived = report.archived_session_ids.clone();
    archived.sort();
    assert_eq!(
        archived,
        vec![
            "sess-0000".to_string(),
            "sess-0001".to_string(),
            "sess-0003".to_string(),
            "sess-0004".to_string(),
        ],
        "失败的 sess-0002 不应出现在已归档列表里，其余 4 个应正常完成"
    );
}

#[test]
fn parallel_run_is_idempotent_when_rerun_after_partial_completion() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_multi_session_db(dir.path(), 4, 2);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let (first, failures) =
        run_archive_parallel(&hot_db, None, 5000, &cold_unit_dir, false, &ledger_db, 4).unwrap();
    assert!(failures.is_empty());
    assert_eq!(first.archived_session_ids.len(), 4);

    // 重跑应把全部 4 个 session 判为"已完成到目标状态"而跳过（幂等，
    // NFR6，多线程场景下同样应成立）。
    let (second, failures2) =
        run_archive_parallel(&hot_db, None, 5000, &cold_unit_dir, false, &ledger_db, 4).unwrap();
    assert!(failures2.is_empty());
    assert!(second.archived_session_ids.is_empty());
    assert_eq!(second.skipped_already_done_session_ids.len(), 4);
}

#[test]
fn critical_memory_pressure_defers_all_sessions_without_writing_or_deleting_source() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_multi_session_db(dir.path(), 3, 2);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");
    let pressure_config = MemoryPressureConfig {
        critical_available_ratio: 1.0,
        critical_psi_some_avg10: f64::INFINITY,
        critical_psi_full_avg10: f64::INFINITY,
        ..MemoryPressureConfig::default()
    };

    let (report, failures) = run_archive_parallel_with_memory_config(
        &hot_db,
        None,
        5000,
        &cold_unit_dir,
        true,
        &ledger_db,
        4,
        pressure_config,
    )
    .unwrap();

    assert!(report.archived_session_ids.is_empty());
    assert!(report.deleted_session_ids.is_empty());
    assert_eq!(failures.len(), 3);
    assert!(
        failures
            .iter()
            .all(|failure| failure.error.contains("critical"))
    );
    assert_eq!(std::fs::read_dir(&cold_unit_dir).unwrap().count(), 0);
    let conn = Connection::open(&hot_db).unwrap();
    let remaining: i64 = conn
        .query_row("SELECT COUNT(*) FROM entries_v2", [], |row| row.get(0))
        .unwrap();
    assert_eq!(remaining, 6, "critical 压力下源 entry 必须原样保留");
}
