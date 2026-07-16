//! **AC7/FR7 端到端集成测试**（终审复核 major #1 修复）：`archive-legacy`
//! 编排命令串起 B（枚举分裂/遗留 session）→ merge（合并三层）→ 写冷单元
//! （`SourceTier::Merged`）→ A（多源 verify）→ C（跨层回收，含删除 TIER-2
//! seal 独立文件）。
//!
//! 用运行时合成的 TIER-2 seal 文件驱动「只存于 TIER-2 seal、HOT 侧无
//! 残留」场景。合成文件只存在于 `tempfile::tempdir()`，不会进入 Git。
//!
//! **危险操作红线**：全程只操作临时目录中的合成数据；
//! `archive-legacy --confirm` 不接触任何真实 copilot-api 数据。

use std::path::Path;

use archiver::cli::run_archive_legacy;
use archiver::coldunit::reader::read_cold_unit;
use archiver::ledger::LedgerState;
use rusqlite::Connection;

mod common;

const SYNTHETIC_SESSION_ID: &str = common::SYNTHETIC_SEAL_SESSION_ID;
const SYNTHETIC_SEAL_FILE: &str = common::SYNTHETIC_SEAL_FILE;

/// 空 HOT `history.db`（真实场景：该 session 在 HOT 侧已被 TS 级联删除，
/// 完全没有残留行）。
fn make_empty_hot_db(dir: &Path) -> std::path::PathBuf {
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
    path
}

/// TIER-1 `archive.db`：`tier2_manifest` 登记该 session 的全部 entry 指向
/// 合成 seal 文件，镜像 TS 密封后原 TIER-1 行已删除的状态。
fn make_tier1_db_with_tier2_manifest(dir: &Path, entry_ids: &[String]) -> std::path::PathBuf {
    let path = dir.join("archive.db");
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
    for (idx, entry_id) in entry_ids.iter().enumerate() {
        conn.execute(
            "INSERT INTO tier2_manifest (entry_id, session_id, seal_file, index_in_session) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![entry_id, SYNTHETIC_SESSION_ID, SYNTHETIC_SEAL_FILE, idx as i64],
        )
        .unwrap();
    }
    path
}

fn make_three_tier_fixture(
    dir: &Path,
) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf, Vec<String>) {
    let seal_path = common::create_separate_idx_seal_fixture(dir, SYNTHETIC_SEAL_FILE);
    let conn = Connection::open_with_flags(
        &seal_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let entry_ids = archiver::db::seal_reader::read_v2_entry_ids(&conn, SYNTHETIC_SEAL_FILE).unwrap();
    drop(conn);
    let hot_db = make_empty_hot_db(dir);
    let tier1_db = make_tier1_db_with_tier2_manifest(dir, &entry_ids);
    (hot_db, tier1_db, seal_path, entry_ids)
}

#[test]
fn archive_legacy_dry_run_writes_cold_unit_without_touching_source() {
    let dir = tempfile::tempdir().unwrap();
    let (hot_db, tier1_db, seal_path, entry_ids) = make_three_tier_fixture(dir.path());
    assert_eq!(entry_ids.len(), 3);

    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let report = run_archive_legacy(
        &hot_db,
        &tier1_db,
        dir.path(),
        &cold_unit_dir,
        &ledger_db,
        false,
    )
    .expect("archive-legacy dry-run 应成功");

    assert_eq!(
        report.processed_session_ids,
        vec![SYNTHETIC_SESSION_ID.to_string()]
    );
    assert_eq!(report.session_reports.len(), 1);
    let session_report = &report.session_reports[0];
    assert_eq!(session_report.tier2_count, 3);
    assert_eq!(session_report.hot_count, 0);
    assert_eq!(session_report.tier1_count, 0);
    assert_eq!(session_report.collisions, 0, "NFR1：真实数据碰撞数应为 0");
    assert!(!session_report.deleted, "未传 --confirm 不应执行任何删除");

    // 冷单元应完好写入，含全部 14 个 entry。
    let cold_path = cold_unit_dir.join(format!("{SYNTHETIC_SESSION_ID}.db"));
    let assembled = read_cold_unit(&cold_path).unwrap();
    assert_eq!(assembled.entries.len(), 3);

    // dry-run 不应删除合成 seal 文件。
    assert!(seal_path.exists(), "dry-run 不应删除 seal 文件");

    // ledger 应停在 ArchivedNotDeleted（未 confirm）。
    let ledger = archiver::ledger::LedgerStore::open(&ledger_db).unwrap();
    let record = ledger.get(SYNTHETIC_SESSION_ID).unwrap().unwrap();
    assert_eq!(record.state, LedgerState::ArchivedNotDeleted);
    assert_eq!(record.verify_passed, Some(true));
}

#[test]
fn archive_legacy_confirmed_reclaims_seal_file_and_tier2_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let (hot_db, tier1_db, seal_path, _) = make_three_tier_fixture(dir.path());

    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let report = run_archive_legacy(
        &hot_db,
        &tier1_db,
        dir.path(),
        &cold_unit_dir,
        &ledger_db,
        true,
    )
    .expect("archive-legacy --confirm 应成功");

    assert_eq!(
        report.processed_session_ids,
        vec![SYNTHETIC_SESSION_ID.to_string()]
    );
    assert!(
        report.session_reports[0].deleted,
        "confirm=true 应执行跨层删除"
    );

    // 冷单元完好。
    let cold_path = cold_unit_dir.join(format!("{SYNTHETIC_SESSION_ID}.db"));
    let assembled = read_cold_unit(&cold_path).unwrap();
    assert_eq!(assembled.entries.len(), 3);

    // TIER-2 seal 文件（临时拷贝）应被物理删除。
    assert!(
        !seal_path.exists(),
        "confirm=true 应物理删除临时 TIER-2 seal 文件"
    );

    // tier2_manifest 索引行应被清理。
    let tier1_conn = Connection::open(&tier1_db).unwrap();
    let remaining: i64 = tier1_conn
        .query_row(
            "SELECT COUNT(*) FROM tier2_manifest WHERE session_id = ?1",
            [SYNTHETIC_SESSION_ID],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(remaining, 0, "tier2_manifest 索引行应被清理");

    // ledger 应到达 Deleted。
    let ledger = archiver::ledger::LedgerStore::open(&ledger_db).unwrap();
    let record = ledger.get(SYNTHETIC_SESSION_ID).unwrap().unwrap();
    assert_eq!(record.state, LedgerState::Deleted);
}

#[test]
fn archive_legacy_resume_after_confirm_skips_already_deleted_session() {
    let dir = tempfile::tempdir().unwrap();
    let (hot_db, tier1_db, _, _) = make_three_tier_fixture(dir.path());

    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    run_archive_legacy(
        &hot_db,
        &tier1_db,
        dir.path(),
        &cold_unit_dir,
        &ledger_db,
        true,
    )
    .unwrap();

    // 重跑（幂等重入，NFR6）：session 已到 Deleted，且 tier2_manifest 里
    // 已无该 session 的行——枚举器不会再把它纳入 worklist，
    // processed_session_ids 应为空。
    let second_run = run_archive_legacy(
        &hot_db,
        &tier1_db,
        dir.path(),
        &cold_unit_dir,
        &ledger_db,
        true,
    )
    .unwrap();
    assert!(
        second_run.processed_session_ids.is_empty(),
        "已删除的 session 不应再出现在 worklist 里（TIER-2 索引已清，HOT/TIER-1 均无残留）"
    );
}
