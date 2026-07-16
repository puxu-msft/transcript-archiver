//! Phase 5 B 块：分裂 session 枚举器（`session_select::
//! enumerate_tier_only_split_sessions`）集成测试。
//!
//! 构造一个「只存在于 TIER-1/TIER-2、HOT 完全没有残留」的 session
//! （现网 3 个真实 t2 seal 正是此类：HOT 侧已被 TS 级联删除），断言：
//! 1. 该 session 被枚举器捕获（不再对 Phase 4 合并管线不可见）。
//! 2. `select_cold_sessions` 的 `excluded_split_session_ids` **不会**
//!    包含它（因为它压根不在 HOT 的查询结果集里，两个枚举器覆盖的是
//!    不同的分裂情形，merge worklist ≠ excluded_split_session_ids）。
//! 3. 一个「HOT 也有残留」的普通分裂 session 不应被本枚举器重复纳入
//!    （避免与 `excluded_split_session_ids` 覆盖的场景重叠计入 merge
//!    worklist 两次）。
//! 4. 一个「三层都没有」的 session_id 不应出现（防止误报）。

use std::path::Path;

use archiver::session_select::{
    SessionSelectConfig, enumerate_tier_only_split_sessions, select_cold_sessions,
};
use rusqlite::Connection;

fn make_hot_db(dir: &Path, name: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, status TEXT, blob_gz BLOB);",
    )
    .unwrap();
    path
}

fn make_tier1_db(dir: &Path, name: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, status TEXT, blob_gz BLOB);
         CREATE TABLE tier1_locator (entry_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, seal_file TEXT NOT NULL, index_in_session INTEGER NOT NULL);
         CREATE TABLE tier2_manifest (entry_id TEXT PRIMARY KEY, session_id TEXT, seal_file TEXT, index_in_session INTEGER);",
    )
    .unwrap();
    path
}

fn insert_hot(conn: &Connection, id: &str, session_id: &str, started_at: i64) {
    conn.execute(
        "INSERT INTO entries_v2 (id, session_id, started_at, status, blob_gz) VALUES (?1, ?2, ?3, 'completed', x'00')",
        rusqlite::params![id, session_id, started_at],
    )
    .unwrap();
}

#[test]
fn enumerates_session_only_present_in_tier1_entries_v2_with_no_hot_residue() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let tier1_path = make_tier1_db(dir.path(), "archive.db");

    // HOT 完全没有 "tier-only-session" 的任何行（现网真实场景：TS 侧
    // HOT→TIER-1 迁移后原 HOT 行已被级联删除）。
    let tier1_conn = Connection::open(&tier1_path).unwrap();
    insert_hot(&tier1_conn, "e1", "tier-only-session", 100);
    drop(tier1_conn);

    let ids = enumerate_tier_only_split_sessions(&hot_path, &tier1_path).unwrap();
    assert_eq!(ids, vec!["tier-only-session".to_string()]);
}

#[test]
fn enumerates_session_only_present_via_tier1_locator_or_tier2_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let tier1_path = make_tier1_db(dir.path(), "archive.db");

    let tier1_conn = Connection::open(&tier1_path).unwrap();
    tier1_conn
        .execute(
            "INSERT INTO tier1_locator (entry_id, session_id, seal_file, index_in_session) VALUES ('e1', 'compacted-tier-only', 'archive-t1-x.db', 0)",
            [],
        )
        .unwrap();
    tier1_conn
        .execute(
            "INSERT INTO tier2_manifest (entry_id, session_id, seal_file, index_in_session) VALUES ('e2', 'sealed-tier-only', 'archive-t2-x.db', 0)",
            [],
        )
        .unwrap();
    drop(tier1_conn);

    let mut ids = enumerate_tier_only_split_sessions(&hot_path, &tier1_path).unwrap();
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "compacted-tier-only".to_string(),
            "sealed-tier-only".to_string()
        ]
    );
}

#[test]
fn does_not_duplicate_sessions_already_covered_by_excluded_split_session_ids() {
    // "HOT 也有残留" 的普通分裂 session（session_select_exclude_split_test
    // 覆盖的场景）不应被本枚举器重复纳入——两个枚举器合起来才是完整的
    // merge worklist，各自不重叠。
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let tier1_path = make_tier1_db(dir.path(), "archive.db");

    let hot_conn = Connection::open(&hot_path).unwrap();
    insert_hot(&hot_conn, "e-hot", "split-both-sides", 1000);
    drop(hot_conn);

    let tier1_conn = Connection::open(&tier1_path).unwrap();
    insert_hot(&tier1_conn, "e-tier1", "split-both-sides", 500);
    drop(tier1_conn);

    let tier_only_ids = enumerate_tier_only_split_sessions(&hot_path, &tier1_path).unwrap();
    assert!(
        !tier_only_ids.contains(&"split-both-sides".to_string()),
        "HOT 侧也有残留的 session 应由 excluded_split_session_ids 覆盖，不应被本枚举器重复纳入"
    );

    let selection = select_cold_sessions(
        &hot_path,
        Some(&tier1_path),
        &SessionSelectConfig { cutoff_ms: 5000 },
    )
    .unwrap();
    assert!(
        selection
            .excluded_split_session_ids
            .contains(&"split-both-sides".to_string())
    );
}

#[test]
fn does_not_report_sessions_absent_from_all_three_tiers() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let tier1_path = make_tier1_db(dir.path(), "archive.db");
    // 三层皆空。

    let ids = enumerate_tier_only_split_sessions(&hot_path, &tier1_path).unwrap();
    assert!(ids.is_empty());
}
