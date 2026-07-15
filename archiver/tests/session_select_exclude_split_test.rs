//! **blocker 修复回归测试（Phase 3/4 共享不变量）**：构造一个「HOT 侧已
//! 冷却、但同 session_id 在 TIER-1（`archive.db` 的
//! `entries_v2`/`tier1_locator`/`tier2_manifest`）仍有残留」的分裂
//! session fixture，断言 `select_cold_sessions` **不会**选中它。
//!
//! 理由（见 plan.md §6 / `src/session_select.rs` 模块文档）：若选中，
//! Phase 3 只读到 HOT 部分、canonical 校验只验这半，会通过并不可逆删除
//! HOT 源，而 TIER-1 残留使该 session 永久不完整（违反 G5/FR7、静默数据
//! 损坏）。分裂 session 完全让渡给 Phase 4 的合并管线处理。
//!
//! 覆盖三种「在 TIER-1 有残留」的判定路径，逐一验证 `NOT EXISTS` 排除
//! 生效：
//! 1. `tier1.entries_v2` 里有同 session_id 的行（HOT→TIER-1 迁移后未
//!    compact 的分支）。
//! 2. `tier1.tier1_locator` 里有同 session_id 的行（已 compact 到
//!    `archive-t1-*.db` 列式文件，`entries_v2`/`entry_stages` 本体已从
//!    archive.db 移除，只剩 locator 索引——这种情形下若只查
//!    `tier1.entries_v2` 会漏判，必须同时查 `tier1_locator`）。
//! 3. `tier1.tier2_manifest` 里有同 session_id 的行（已密封进
//!    `archive-t2-*.db`，同理只剩索引表）。

use std::path::Path;

use archiver::session_select::{SessionSelectConfig, select_cold_sessions};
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
fn excludes_session_split_via_tier1_entries_v2_residue() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let tier1_path = make_tier1_db(dir.path(), "archive.db");

    let hot_conn = Connection::open(&hot_path).unwrap();
    insert_hot(&hot_conn, "e1", "split-session", 1000);
    insert_hot(&hot_conn, "e2", "complete-session", 1000);
    drop(hot_conn);

    let tier1_conn = Connection::open(&tier1_path).unwrap();
    insert_hot(&tier1_conn, "e1-tier1", "split-session", 500);
    drop(tier1_conn);

    let result = select_cold_sessions(
        &hot_path,
        Some(&tier1_path),
        &SessionSelectConfig { cutoff_ms: 5000 },
    )
    .unwrap();

    assert!(
        !result
            .selected_session_ids
            .contains(&"split-session".to_string()),
        "TIER-1 entries_v2 仍有残留的分裂 session 不应被 Phase 3 选中"
    );
    assert!(
        result
            .selected_session_ids
            .contains(&"complete-session".to_string())
    );
    assert!(
        result
            .excluded_split_session_ids
            .contains(&"split-session".to_string()),
        "分裂 session 应出现在 excluded_split_session_ids 里，供审计/日志"
    );
}

#[test]
fn excludes_session_split_via_tier1_locator_residue_only() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let tier1_path = make_tier1_db(dir.path(), "archive.db");

    let hot_conn = Connection::open(&hot_path).unwrap();
    insert_hot(&hot_conn, "e1", "compacted-session", 1000);
    drop(hot_conn);

    // 已 compact：archive.entries_v2 本体已被移除，只剩 tier1_locator
    // 索引行——这是「若只查 entries_v2 会漏判」的关键场景。
    let tier1_conn = Connection::open(&tier1_path).unwrap();
    tier1_conn
        .execute(
            "INSERT INTO tier1_locator (entry_id, session_id, seal_file, index_in_session) VALUES ('e1-tier1', 'compacted-session', 'archive-t1-x.db', 0)",
            [],
        )
        .unwrap();
    drop(tier1_conn);

    let result = select_cold_sessions(
        &hot_path,
        Some(&tier1_path),
        &SessionSelectConfig { cutoff_ms: 5000 },
    )
    .unwrap();

    assert!(
        !result
            .selected_session_ids
            .contains(&"compacted-session".to_string()),
        "仅在 tier1_locator 有残留（已 compact，本体已移除）的分裂 session 也必须被排除"
    );
}

#[test]
fn excludes_session_split_via_tier2_manifest_residue_only() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let tier1_path = make_tier1_db(dir.path(), "archive.db");

    let hot_conn = Connection::open(&hot_path).unwrap();
    insert_hot(&hot_conn, "e1", "sealed-session", 1000);
    drop(hot_conn);

    // 已密封进 TIER-2：archive.tier2_manifest 是权威索引（见
    // session_select.rs 模块文档的设计取舍说明）。
    let tier1_conn = Connection::open(&tier1_path).unwrap();
    tier1_conn
        .execute(
            "INSERT INTO tier2_manifest (entry_id, session_id, seal_file, index_in_session) VALUES ('e1-t2', 'sealed-session', 'archive-t2-x.db', 0)",
            [],
        )
        .unwrap();
    drop(tier1_conn);

    let result = select_cold_sessions(
        &hot_path,
        Some(&tier1_path),
        &SessionSelectConfig { cutoff_ms: 5000 },
    )
    .unwrap();

    assert!(
        !result
            .selected_session_ids
            .contains(&"sealed-session".to_string()),
        "仅在 tier2_manifest 有残留（已密封进 TIER-2）的分裂 session 也必须被排除"
    );
}

#[test]
fn empty_session_id_orphans_are_never_treated_as_a_normal_session() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let tier1_path = make_tier1_db(dir.path(), "archive.db");

    let hot_conn = Connection::open(&hot_path).unwrap();
    insert_hot(&hot_conn, "e1", "", 1000);
    hot_conn
        .execute(
            "UPDATE entries_v2 SET session_id = NULL WHERE id = 'e1'",
            [],
        )
        .unwrap();
    insert_hot(&hot_conn, "e2", "", 1000);
    drop(hot_conn);

    let result = select_cold_sessions(
        &hot_path,
        Some(&tier1_path),
        &SessionSelectConfig { cutoff_ms: 5000 },
    )
    .unwrap();

    assert!(
        result.selected_session_ids.is_empty(),
        "NULL/空字符串 session_id 的孤儿 entry 不应被当作一个正常 session 选中"
    );
}
