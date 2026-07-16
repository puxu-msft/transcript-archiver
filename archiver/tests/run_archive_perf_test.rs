//! Phase 5 D 块：`run_archive` 性能修复回归测试。
//!
//! 修复前：`run_archive` 对每个 selected session 都 `list_entry_ids`
//! （全库扫描出全部 entry id）+ 对全库每个 id 调 `read_entry` 再按
//! `session_id` 过滤，复杂度 O(sessions × total_entries)。修复后改用
//! `list_entry_ids_for_session`（`WHERE session_id = ?`），复杂度降为
//! O(sessions × 本 session entry 数)。
//!
//! 本测试无法在小 fixture 上直接测出复杂度差异（那需要真实大库基准，
//! 见 `tests/top3_sessions_benchmark.rs`），但可以：
//! 1. 验证修复后行为不变（正确性回归护栏）——多 session 混合 fixture，
//!    每个 session 应恰好写入自己的 entry，不多不少、不串session。
//! 2. 用一个"多 session、每 session 少量 entry"的合成 fixture 做一次
//!    时间量级检查（session 数适度放大，若退化为 O(sessions × total)
//!    会在 session 数增长时体现出明显变慢——这是回归护栏而非精确基准）。

use std::path::Path;
use std::time::Instant;

use archiver::cli::run_archive;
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
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);",
    )
    .unwrap();

    let head = serde_json::json!({"k": "v"});
    let head_bytes = zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();

    for s in 0..session_count {
        let session_id = format!("sess-{s:04}");
        for e in 0..entries_per_session {
            let entry_id = format!("{session_id}-e{e}");
            // 早于 cutoff（下方测试用 started_at 全部设为 1000，cutoff 设为 5000）。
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
fn run_archive_writes_correct_entries_per_session_multi_session() {
    let dir = tempfile::tempdir().unwrap();
    let hot_db = make_multi_session_db(dir.path(), 5, 3);
    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("ledger.db");

    let report = run_archive(&hot_db, None, 5000, &cold_unit_dir, false, &ledger_db).unwrap();

    assert_eq!(report.archived_session_ids.len(), 5);
    assert!(
        report.deleted_session_ids.is_empty(),
        "未传 confirm 不应删除任何源数据"
    );

    // 每个 session 的冷单元应恰好含该 session 自己的 entry，不多不少、
    // 不串 session（若退化为「全库扫描再过滤」写错了过滤逻辑会在这里
    // 暴露；这里主要防止 D 修复引入的按 session 查询产生遗漏/串号）。
    for session_id in &report.archived_session_ids {
        let cold_path = cold_unit_dir.join(format!("{session_id}.db"));
        let assembled = archiver::coldunit::reader::read_cold_unit(&cold_path).unwrap();
        assert_eq!(
            assembled.entries.len(),
            3,
            "session {session_id} 应恰好有 3 个 entry"
        );
        for e in &assembled.entries {
            assert!(
                e.entry_id.starts_with(session_id.as_str()),
                "entry {} 不应出现在 session {session_id} 的冷单元里",
                e.entry_id
            );
        }
    }
}

#[test]
fn run_archive_scales_with_session_count_not_total_entries() {
    // 回归护栏（非精确基准，debug build 下 zstd 冷单元写入本身的开销
    // 已不小，本测试的核心断言是「读取阶段的复杂度」而非绝对耗时——
    // 直接比较 session 数 15 与 session 数 60（每 session entry 数不变）
    // 两次运行的耗时比值：若读取仍是 O(sessions × total_entries)，
    // total_entries 会随 session 数近似平方增长，耗时比值应远超过
    // session 数比值（4×）；若已是 O(sessions × 本 session entry 数)
    // （D 修复后的行为），耗时应大致线性于 session 数（比值≈4×，允许
    // 较宽松的上界应对 debug build 抖动/常数开销）。
    let dir_small = tempfile::tempdir().unwrap();
    let hot_db_small = make_multi_session_db(dir_small.path(), 15, 2);
    let cold_unit_dir_small = dir_small.path().join("cold");
    let ledger_db_small = dir_small.path().join("ledger.db");
    let start_small = Instant::now();
    let report_small = run_archive(
        &hot_db_small,
        None,
        5000,
        &cold_unit_dir_small,
        false,
        &ledger_db_small,
    )
    .unwrap();
    let elapsed_small = start_small.elapsed();
    assert_eq!(report_small.archived_session_ids.len(), 15);

    let dir_large = tempfile::tempdir().unwrap();
    let hot_db_large = make_multi_session_db(dir_large.path(), 60, 2);
    let cold_unit_dir_large = dir_large.path().join("cold");
    let ledger_db_large = dir_large.path().join("ledger.db");
    let start_large = Instant::now();
    let report_large = run_archive(
        &hot_db_large,
        None,
        5000,
        &cold_unit_dir_large,
        false,
        &ledger_db_large,
    )
    .unwrap();
    let elapsed_large = start_large.elapsed();
    assert_eq!(report_large.archived_session_ids.len(), 60);

    let session_ratio = 60.0 / 15.0; // 4×
    let time_ratio = elapsed_large.as_secs_f64() / elapsed_small.as_secs_f64().max(0.001);
    assert!(
        time_ratio < session_ratio * 3.0,
        "耗时比值 {time_ratio:.2} 远超 session 数比值 {session_ratio:.2} 的 3 倍上限，\
         疑似读取路径退化为 O(sessions × total_entries)（15 session 耗时 {elapsed_small:?}，60 session 耗时 {elapsed_large:?}）"
    );
}
