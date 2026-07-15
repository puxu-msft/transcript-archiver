//! FR3 session 选择集成测试：构造含「部分冷却+部分未冷却」的 HOT
//! fixture，断言冷却谓词只挑 `MAX(started_at) < cutoff` 且无活动的
//! session，且是 session-atomic（一个 session 的 entry 要么全选要么
//! 全不选，镜像 `coldSessionAtomicIds` 的行为）。
//!
//! 与 `src/session_select.rs` 里的单元测试的区别：单元测试直接调用内部
//! 函数验证 SQL 逻辑本身；本文件走公开 API
//! `archiver::session_select::select_cold_sessions`，用独立构造的临时
//! sqlite 文件模拟真实调用路径（含只读连接打开），更贴近 CLI 实际调用
//! 方式。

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

fn insert(conn: &Connection, id: &str, session_id: &str, started_at: i64) {
    conn.execute(
        "INSERT INTO entries_v2 (id, session_id, started_at, status, blob_gz) VALUES (?1, ?2, ?3, 'completed', x'00')",
        rusqlite::params![id, session_id, started_at],
    )
    .unwrap();
}

#[test]
fn select_cold_sessions_picks_only_fully_cooled_sessions_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let conn = Connection::open(&hot_path).unwrap();

    // cooled: 全部早于 cutoff（5000）。
    insert(&conn, "e1", "cooled-session", 1000);
    insert(&conn, "e2", "cooled-session", 2000);
    // not-cooled: 有一条 entry 晚于 cutoff（近期有活动），整个 session
    // 不应被选中（session-atomic 语义）。
    insert(&conn, "e3", "hot-session", 1000);
    insert(&conn, "e4", "hot-session", 6000);
    drop(conn);

    let result =
        select_cold_sessions(&hot_path, None, &SessionSelectConfig { cutoff_ms: 5000 }).unwrap();

    assert_eq!(
        result.selected_session_ids,
        vec!["cooled-session".to_string()]
    );
    assert!(
        !result
            .selected_session_ids
            .contains(&"hot-session".to_string()),
        "有近期活动的 session 即便有部分冷却 entry 也不能被部分选中"
    );
}

#[test]
fn select_cold_sessions_returns_empty_when_nothing_cooled() {
    let dir = tempfile::tempdir().unwrap();
    let hot_path = make_hot_db(dir.path(), "history.db");
    let conn = Connection::open(&hot_path).unwrap();
    insert(&conn, "e1", "s1", 9999);
    drop(conn);

    let result =
        select_cold_sessions(&hot_path, None, &SessionSelectConfig { cutoff_ms: 5000 }).unwrap();
    assert!(result.selected_session_ids.is_empty());
}
