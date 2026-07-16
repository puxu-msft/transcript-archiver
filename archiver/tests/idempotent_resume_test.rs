//! Phase 5 E 块：ledger 幂等重入 + 可观测报告集成测试
//! （`cli::run_archive`/`cli::run_resume`/`cli::run_ledger_status`）。
//!
//! `tests/idempotent_resume_test.rs`（核心，plan §8 步骤 6）：
//! `archived-not-deleted` 后进程被杀，重跑不重复写、继续走到
//! `deleted`，与一次性跑完等价。

use std::path::Path;

use archiver::cli::{run_archive, run_ledger_status, run_resume};
use archiver::ledger::{LedgerState, LedgerStore};
use rusqlite::Connection;

fn make_hot_db(dir: &Path, entries: &[(&str, &str, i64)]) -> std::path::PathBuf {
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
    for (id, session_id, started_at) in entries {
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![id, session_id, started_at, head_bytes],
        )
        .unwrap();
    }
    path
}

#[test]
fn resume_after_archived_not_deleted_reaches_deleted_without_rewriting_cold_unit() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db(dir.path(), &[("e1", "s1", 1000), ("e2", "s1", 1100)]);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    // 第一步：不 confirm，只写冷单元 + 校验（模拟"进程在删源前被杀"的
    // 中间态：ledger 应停在 ArchivedNotDeleted）。
    let first_run = run_archive(&hot_db, None, 5000, &cold_unit_dir, false, &ledger_db).unwrap();
    assert_eq!(first_run.archived_session_ids, vec!["s1".to_string()]);
    assert!(first_run.deleted_session_ids.is_empty());
    assert!(first_run.skipped_already_done_session_ids.is_empty());

    let cold_path = cold_unit_dir.join("s1.db");
    let cold_unit_mtime_before = std::fs::metadata(&cold_path).unwrap().modified().unwrap();

    let ledger = LedgerStore::open(&ledger_db).unwrap();
    let record = ledger.get("s1").unwrap().unwrap();
    assert_eq!(record.state, LedgerState::ArchivedNotDeleted);
    assert_eq!(
        record.verify_passed,
        Some(true),
        "prepare-only 路径必须真的完成强校验后才能记录 verify_passed"
    );

    // 第二步：用 resume 推进——应该跳过"写冷单元"（已完成），直接走
    // 删源，最终到 Deleted。
    std::thread::sleep(std::time::Duration::from_millis(20));
    let resumed = run_resume(&hot_db, None, &cold_unit_dir, &ledger_db, true).unwrap();
    assert_eq!(resumed.deleted_session_ids, vec!["s1".to_string()]);
    // 冷单元文件不应被重新写入（mtime 不变——幂等重入的核心证据：已完成
    // 的写入步骤不应重复执行）。
    let cold_unit_mtime_after = std::fs::metadata(&cold_path).unwrap().modified().unwrap();
    assert_eq!(
        cold_unit_mtime_before, cold_unit_mtime_after,
        "resume 不应重新写入已完成的冷单元文件"
    );

    let final_record = ledger.get("s1").unwrap().unwrap();
    assert_eq!(final_record.state, LedgerState::Deleted);
    assert_eq!(final_record.verify_passed, Some(true));
    assert!(final_record.deleted_at_ms.is_some());

    // 源数据应已被删除。
    let hot_conn = Connection::open(&hot_db).unwrap();
    let remaining: i64 = hot_conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = 's1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(remaining, 0);
}

#[test]
fn rerunning_archive_after_full_completion_skips_all_sessions() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db(dir.path(), &[("e1", "s1", 1000)]);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let first_run = run_archive(&hot_db, None, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert_eq!(first_run.deleted_session_ids, vec!["s1".to_string()]);

    // 再跑一遍（session 已被删除，select_cold_sessions 不会再选中它，
    // 因为 HOT 里已经没有它的行——这本身就是幂等的一种体现：删完的
    // session 自然不会出现在下次候选集里）。但如果候选集因为某种原因
    // 又把它选进来（比如未来实现了"支持重跑对同一 session_id 重复
    // 归档"的场景），has_reached 判据也应该正确跳过——这里直接测试
    // ledger 层面的判据。
    let ledger = LedgerStore::open(&ledger_db).unwrap();
    assert!(ledger.has_reached("s1", LedgerState::Deleted).unwrap());

    let second_run = run_archive(&hot_db, None, 5000, &cold_unit_dir, true, &ledger_db).unwrap();
    assert!(
        second_run.archived_session_ids.is_empty(),
        "已删除的 session 不应再出现在候选集里（HOT 已无该 session 的行）"
    );
}

#[test]
fn observability_report_contains_compression_ratio_dedup_rate_collisions_elapsed() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db(
        dir.path(),
        &[("e1", "s1", 1000), ("e2", "s1", 1100), ("e3", "s1", 1200)],
    );
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let report = run_archive(&hot_db, None, 5000, &cold_unit_dir, false, &ledger_db).unwrap();
    assert_eq!(report.observability.len(), 1);
    let obs = &report.observability[0];
    assert_eq!(obs.session_id, "s1");
    assert!(obs.compression_ratio.is_some(), "应报告压缩比");
    assert!(obs.dedup_rate.is_some(), "应报告去重率");
    // collisions/elapsed_ms 总是有值（非 Option），只需确认字段存在且
    // 类型正确（编译期已保证），这里断言合理性：碰撞数应为 0（真实数据
    // 无碰撞），耗时应 >= 0（微秒级 fixture 可能耗时为 0ms，用 >= 而非 >）。
    assert_eq!(obs.collisions, 0);
    let _ = obs.elapsed_ms; // 字段存在性检查（类型层面已保证）。
    assert!(obs.delete_elapsed_ms.is_none());
    assert!(report.batch_maintenance_elapsed_ms.is_none());
}

#[test]
fn ledger_status_lists_all_records_with_current_state() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_hot_db(dir.path(), &[("e1", "s1", 1000), ("e2", "s2", 1000)]);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    run_archive(&hot_db, None, 5000, &cold_unit_dir, false, &ledger_db).unwrap();

    let records = run_ledger_status(&ledger_db).unwrap();
    assert_eq!(records.len(), 2);
    let mut session_ids: Vec<&str> = records.iter().map(|r| r.session_id.as_str()).collect();
    session_ids.sort();
    assert_eq!(session_ids, vec!["s1", "s2"]);
    for record in &records {
        assert_eq!(record.state, LedgerState::ArchivedNotDeleted);
        assert_eq!(record.verify_passed, Some(true));
    }
}
