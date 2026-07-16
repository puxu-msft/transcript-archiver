//! 吸收后回收占位测试（plan.md §7 TDD 步骤 6）。
//!
//! **本 worktree 未包含 Phase 3（删源四闸门）代码**——Phase 3 与 Phase 4
//! 按计划由两个独立 subagent 并行开发（plan.md §2）。本文件按
//! `merge.rs` 模块文档「吸收后回收」一节描述的集成设想，验证 Phase 4
//! 这一侧**已经具备**的前置条件：合并产出的冷单元通过强制校验后，
//! 调用方能明确定位到"这个分裂 session 对应的三层原始数据来源"（供
//! Phase 3/5 的删除流水线消费），而不是断言任何 Phase 3 尚不存在的
//! 删除 API。
//!
//! 这是一个**接口占位测试**：验证 [`archiver::merge::collect_session_entries`]
//! 的返回值（`MergeStats`）已经携带了"这个 session 数据分布在哪些层"
//! 的可观测信息（`hot_count`/`tier1_count`/`tier2_count`），这正是
//! Phase 3/5 决定"要不要触发删除、删哪些层的数据"所需的最小输入——
//! 若 Phase 3 的删除流水线以后需要更细粒度的信息（如具体是哪个
//! `archive-t2-*.db` 文件），调用方可以从传入 `collect_session_entries`
//! 的 `MergeSources` 里已经拿到（`tier2_seal_files` 字段），不需要
//! `merge.rs` 额外暴露。

use archiver::coldunit::writer::write_cold_unit;
use archiver::db::connection::open_readonly;
use archiver::ledger::SourceTier;
use archiver::merge::{MergeSources, collect_session_entries};
use rusqlite::Connection;

const SESSION_ID: &str = "sess-reclaim-placeholder";

fn make_entries_v2_db(
    dir: &std::path::Path,
    filename: &str,
    entries: &[(&str, i64)],
) -> std::path::PathBuf {
    let path = dir.join(filename);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);",
    )
    .unwrap();
    for (id, started_at) in entries {
        let head = serde_json::json!({"marker": id});
        let head_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![id, SESSION_ID, started_at, head_bytes],
        )
        .unwrap();
    }
    path
}

#[test]
fn merge_stats_expose_per_tier_counts_needed_by_downstream_delete_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let tier1_path = make_entries_v2_db(dir.path(), "archive.db", &[("e1", 100)]);
    let hot_path = make_entries_v2_db(dir.path(), "history.db", &[("e2", 200)]);

    let hot_conn = open_readonly(&hot_path).unwrap();
    let tier1_conn = open_readonly(&tier1_path).unwrap();
    let sources = MergeSources {
        hot: Some(&hot_conn),
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: Vec::new(),
    };

    let (merged, stats) = collect_session_entries(SESSION_ID, &sources).unwrap();

    // Phase 3/5 的删除流水线需要知道"这个 session 的数据分布在哪些层"
    // 才能决定要对哪些底层数据源发起删除——这些信息已由 MergeStats
    // 提供，不需要 merge.rs 额外暴露一套"删除计划"API（那是 Phase 3/5
    // 的职责，merge.rs 只负责让这些信息可观测）。
    assert_eq!(stats.hot_count, 1);
    assert_eq!(stats.tier1_count, 1);
    assert_eq!(stats.tier2_count, 0);

    // 合并产出的冷单元本身携带 SourceTier::Merged 标记（持久化进
    // manifest_entry.source_tier 列），供 ledger（Phase 5）与未来的
    // 删除流水线识别"这是一个跨层合并归档，删源时需要同时处理 HOT
    // 与 TIER-1 两侧的数据"，而不是像普通 Phase 3 session 那样只删
    // 一层。
    let cold_path = dir.path().join("cold.db");
    let handle = write_cold_unit(&cold_path, SESSION_ID, merged, SourceTier::Merged).unwrap();
    assert_eq!(handle.stats.collisions, 0);

    let conn = Connection::open(&cold_path).unwrap();
    let source_tiers: Vec<String> = conn
        .prepare("SELECT DISTINCT source_tier FROM manifest_entry")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        source_tiers,
        vec!["merged".to_string()],
        "合并归档的冷单元的 manifest_entry.source_tier 应标记为 'merged'，\
         供未来的删除流水线/ledger 识别这是跨层合并结果"
    );
}
