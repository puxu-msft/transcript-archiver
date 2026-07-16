//! **AC7/FR7 端到端集成测试**（终审复核 major #1 修复）：`archive-legacy`
//! 编排命令串起 B（枚举分裂/遗留 session）→ merge（合并三层）→ 写冷单元
//! （`SourceTier::Merged`）→ A（多源 verify）→ C（跨层回收，含删除 TIER-2
//! seal 独立文件）。
//!
//! 用 `tests/golden/` 里**真实**的 TIER-2 seal 文件（`archive-t2-
//! 16e7d83e-6fbd-4ec6-82eb-34b51b037942.db`，14 个真实 entry）驱动——
//! 这正是现网真实存在的「只存于 TIER-2 seal、HOT 侧已被 TS 级联删除」
//! 场景（Phase 4/5 交付报告已记录：现网 3 个真实 archive-t2-*.db 对应的
//! session 在 HOT/TIER-1 侧均已被级联删除）。
//!
//! **危险操作红线**：全程只操作 `tempfile::tempdir()` 里的**拷贝**——
//! `tests/golden/` 里的真实 seal 文件先 `std::fs::copy` 到临时目录，
//! `archive-legacy --confirm` 的删除动作只会删除这份临时拷贝，绝不碰
//! `tests/golden/` 原始文件（测试结束后用文件 hash 断言 golden 原始文件
//! 内容不变，作为回归护栏）。

use std::path::Path;

use archiver::cli::run_archive_legacy;
use archiver::coldunit::reader::read_cold_unit;
use archiver::ledger::LedgerState;
use rusqlite::Connection;
use sha2::{Digest, Sha256};

const REAL_SESSION_ID: &str = "16e7d83e-6fbd-4ec6-82eb-34b51b037942";
const GOLDEN_SEAL_FILE: &str = "archive-t2-16e7d83e-6fbd-4ec6-82eb-34b51b037942.db";

fn golden_seal_path() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(GOLDEN_SEAL_FILE)
}

fn sha256_of(path: &Path) -> String {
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

/// TIER-1 `archive.db`：`tier2_manifest` 里登记该 session 的全部 14 个
/// entry 指向真实 seal 文件（镜像 TS `tier2-seal.ts::sealSession` 的
/// 真实行为：seal 完成后在同一 archive.db 事务内写 tier2_manifest 索引，
/// 且原 TIER-1 entries_v2 行已被删除——这里直接构造"密封后"的状态）。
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
            rusqlite::params![entry_id, REAL_SESSION_ID, GOLDEN_SEAL_FILE, idx as i64],
        )
        .unwrap();
    }
    path
}

fn read_real_entry_ids() -> Vec<String> {
    let conn = Connection::open_with_flags(
        golden_seal_path(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    archiver::db::seal_reader::read_v2_entry_ids(&conn, GOLDEN_SEAL_FILE).unwrap()
}

#[test]
fn archive_legacy_dry_run_writes_cold_unit_without_touching_source() {
    let entry_ids = read_real_entry_ids();
    assert_eq!(entry_ids.len(), 14, "golden seal 文件应含 14 个真实 entry");

    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_empty_hot_db(dir.path());
    let tier1_db = make_tier1_db_with_tier2_manifest(dir.path(), &entry_ids);

    // 只读抽取真实 seal 文件到临时拷贝（危险操作红线：绝不直接对
    // tests/golden 原始文件操作）。
    let seal_copy_path = dir.path().join(GOLDEN_SEAL_FILE);
    std::fs::copy(golden_seal_path(), &seal_copy_path).unwrap();
    let golden_hash_before = sha256_of(&golden_seal_path());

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
        vec![REAL_SESSION_ID.to_string()]
    );
    assert_eq!(report.session_reports.len(), 1);
    let session_report = &report.session_reports[0];
    assert_eq!(session_report.tier2_count, 14);
    assert_eq!(session_report.hot_count, 0);
    assert_eq!(session_report.tier1_count, 0);
    assert_eq!(session_report.collisions, 0, "NFR1：真实数据碰撞数应为 0");
    assert!(!session_report.deleted, "未传 --confirm 不应执行任何删除");

    // 冷单元应完好写入，含全部 14 个 entry。
    let cold_path = cold_unit_dir.join(format!("{REAL_SESSION_ID}.db"));
    let assembled = read_cold_unit(&cold_path).unwrap();
    assert_eq!(assembled.entries.len(), 14);

    // dry-run 不应删除 seal 文件（临时拷贝应仍在）。
    assert!(seal_copy_path.exists(), "dry-run 不应删除 seal 文件");

    // golden 原始文件必须完全未被触碰。
    assert_eq!(
        sha256_of(&golden_seal_path()),
        golden_hash_before,
        "tests/golden 原始 seal 文件必须保持字节不变"
    );

    // ledger 应停在 ArchivedNotDeleted（未 confirm）。
    let ledger = archiver::ledger::LedgerStore::open(&ledger_db).unwrap();
    let record = ledger.get(REAL_SESSION_ID).unwrap().unwrap();
    assert_eq!(record.state, LedgerState::ArchivedNotDeleted);
    assert_eq!(record.verify_passed, Some(true));
}

#[test]
fn archive_legacy_confirmed_reclaims_seal_file_and_tier2_manifest() {
    let entry_ids = read_real_entry_ids();

    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_empty_hot_db(dir.path());
    let tier1_db = make_tier1_db_with_tier2_manifest(dir.path(), &entry_ids);

    let seal_copy_path = dir.path().join(GOLDEN_SEAL_FILE);
    std::fs::copy(golden_seal_path(), &seal_copy_path).unwrap();
    let golden_hash_before = sha256_of(&golden_seal_path());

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
        vec![REAL_SESSION_ID.to_string()]
    );
    assert!(
        report.session_reports[0].deleted,
        "confirm=true 应执行跨层删除"
    );

    // 冷单元完好。
    let cold_path = cold_unit_dir.join(format!("{REAL_SESSION_ID}.db"));
    let assembled = read_cold_unit(&cold_path).unwrap();
    assert_eq!(assembled.entries.len(), 14);

    // TIER-2 seal 文件（临时拷贝）应被物理删除。
    assert!(
        !seal_copy_path.exists(),
        "confirm=true 应物理删除 TIER-2 seal 文件（拷贝）"
    );

    // tier2_manifest 索引行应被清理。
    let tier1_conn = Connection::open(&tier1_db).unwrap();
    let remaining: i64 = tier1_conn
        .query_row(
            "SELECT COUNT(*) FROM tier2_manifest WHERE session_id = ?1",
            [REAL_SESSION_ID],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(remaining, 0, "tier2_manifest 索引行应被清理");

    // ledger 应到达 Deleted。
    let ledger = archiver::ledger::LedgerStore::open(&ledger_db).unwrap();
    let record = ledger.get(REAL_SESSION_ID).unwrap().unwrap();
    assert_eq!(record.state, LedgerState::Deleted);

    // golden 原始文件必须完全未被触碰（危险红线核心断言）。
    assert_eq!(
        sha256_of(&golden_seal_path()),
        golden_hash_before,
        "tests/golden 原始 seal 文件必须保持字节不变——删除动作只应作用于临时拷贝"
    );
}

#[test]
fn archive_legacy_resume_after_confirm_skips_already_deleted_session() {
    let entry_ids = read_real_entry_ids();

    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_empty_hot_db(dir.path());
    let tier1_db = make_tier1_db_with_tier2_manifest(dir.path(), &entry_ids);
    let seal_copy_path = dir.path().join(GOLDEN_SEAL_FILE);
    std::fs::copy(golden_seal_path(), &seal_copy_path).unwrap();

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
