//! TIER-1 `tier1_locator` 分支集成测试（plan.md §7 TDD 步骤 4）：对
//! 已 compact 的 session（`tier1_locator` 命中），断言正确跳转到对应
//! `archive-t1-<session>.db` 走 seal 读适配层（复用与 tier-2 同一份
//! 解码器，只是文件名前缀不同）。
//!
//! 现网 `archive.db` 目前没有已产出 `archive-t1-*.db` 的 compact 实例
//! （Phase 0 已确认 `tier1_locator` 表存在但 0 行——真实环境尚未触发过
//! `tier1-compact.ts`），因此本测试构造人工 fixture 覆盖（与
//! `db::tier1` 模块内单测的构造方式一致，但作为独立集成测试文件，满足
//! plan.md 明确列出的 `tier1_locator_branch_test.rs` 交付项）。

use archiver::db::connection::open_readonly;
use archiver::db::tier1::{lookup_locator, read_tier1_entry};
use rusqlite::Connection;

/// 构造一个"已全部 compact"的 archive.db：`entries_v2` 只剩索引行
/// （`entry_stages` 为空，镜像 `tier1-compact.ts` 的"archive.db shrinks
/// to a compact index"），`tier1_locator` 指向独立的
/// `archive-t1-<session>.db` seal 文件。
fn make_compacted_tier1_db(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("archive.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE tier1_locator (entry_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, seal_file TEXT NOT NULL, index_in_session INTEGER NOT NULL);",
    )
    .unwrap();

    let session_id = "sess-compacted";
    for (i, entry_id) in ["e0", "e1"].iter().enumerate() {
        let head = serde_json::json!({"meta_only": true, "seq": i});
        let head_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, blob_gz) VALUES (?1, ?2, ?3)",
            rusqlite::params![entry_id, session_id, head_bytes],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO tier1_locator (entry_id, session_id, seal_file, index_in_session) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![entry_id, session_id, format!("archive-t1-{session_id}.db"), i as i64],
        )
        .unwrap();
        // 关键：entry_stages 里**没有**这个 entry 的行——已被 compact 删除。
    }

    // 独立的 archive-t1-sess-compacted.db seal 文件（v2 家族，独立 idx 列）。
    let seal_path = dir.join(format!("archive-t1-{session_id}.db"));
    let seal_conn = Connection::open(&seal_path).unwrap();
    seal_conn
        .execute_batch(
            "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
             CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
        )
        .unwrap();
    let meta = serde_json::json!({
        "format": 2, "count": 2, "windowLog": 24,
        "columns": ["[\"id\"]", "[\"sessionId\"]", "[\"clientRequest\"]"],
        "entryIds": ["e0", "e1"],
    });
    seal_conn
        .execute(
            "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
            [meta.to_string()],
        )
        .unwrap();

    let id_vals = [serde_json::json!("e0"), serde_json::json!("e1")];
    let session_vals = [serde_json::json!(session_id), serde_json::json!(session_id)];
    let cr_vals = [
        serde_json::json!({"messages": [{"role": "user", "content": "hi-e0"}]}),
        serde_json::json!({"messages": [{"role": "user", "content": "hi-e1"}]}),
    ];
    for (name, vals) in [
        ("[\"id\"]", &id_vals[..]),
        ("[\"sessionId\"]", &session_vals[..]),
        ("[\"clientRequest\"]", &cr_vals[..]),
    ] {
        let mut ndjson = String::new();
        for v in vals {
            ndjson.push_str(&v.to_string());
            ndjson.push('\n');
        }
        let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
        let idx_bytes = serde_json::to_vec(&[0i64, 1i64]).unwrap();
        seal_conn
            .execute(
                "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
                rusqlite::params![name, idx_bytes, compressed],
            )
            .unwrap();
    }

    path
}

#[test]
fn locator_hit_forwards_to_correct_archive_t1_seal_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = make_compacted_tier1_db(dir.path());
    let conn = open_readonly(&path).unwrap();

    let locator = lookup_locator(&conn, "e0")
        .unwrap()
        .expect("e0 应命中 tier1_locator");
    assert_eq!(locator.session_id, "sess-compacted");
    assert_eq!(locator.seal_file, "archive-t1-sess-compacted.db");
    assert_eq!(locator.index_in_session, 0);

    let entry0 = read_tier1_entry(&conn, dir.path(), "e0").unwrap();
    assert_eq!(entry0.id, "e0");
    assert_eq!(entry0.session_id.as_deref(), Some("sess-compacted"));
    let client_request = entry0
        .stages
        .iter()
        .find(|s| s.stage == "client_request")
        .unwrap();
    assert_eq!(
        client_request.payload["messages"][0]["content"],
        serde_json::json!("hi-e0")
    );

    let entry1 = read_tier1_entry(&conn, dir.path(), "e1").unwrap();
    assert_eq!(entry1.id, "e1");
    let client_request1 = entry1
        .stages
        .iter()
        .find(|s| s.stage == "client_request")
        .unwrap();
    assert_eq!(
        client_request1.payload["messages"][0]["content"],
        serde_json::json!("hi-e1")
    );
}

#[test]
fn missing_seal_file_produces_explicit_error_not_panic() {
    // locator 命中，但目标 archive-t1-*.db 文件不存在（模拟 compact 中途
    // 中断或文件被误删）——应显式报错，而不是 panic 或静默返回空。
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("archive.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE tier1_locator (entry_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, seal_file TEXT NOT NULL, index_in_session INTEGER NOT NULL);",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO entries_v2 (id, session_id, blob_gz) VALUES ('e0', 's1', ?1)",
        rusqlite::params![zstd::stream::encode_all(&b"{}"[..], 3).unwrap()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO tier1_locator (entry_id, session_id, seal_file, index_in_session) VALUES ('e0', 's1', 'archive-t1-nonexistent.db', 0)",
        [],
    )
    .unwrap();

    let conn = open_readonly(&path).unwrap();
    let result = read_tier1_entry(&conn, dir.path(), "e0");
    assert!(
        result.is_err(),
        "目标 seal 文件不存在应显式报错，而非 panic 或静默返回"
    );
}
