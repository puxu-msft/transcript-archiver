//! Phase 5 C 块：跨层删除 + seal 文件回收全链路集成测试
//! （`delete::delete_merged_or_legacy_session`）。
//!
//! 只对**拷贝**跑（危险操作红线）：构造一个跨 HOT/TIER-1/TIER-2 三层的
//! 分裂 session，走 merge → write_cold_unit(Merged) → 多源强制校验 →
//! 显式确认 → 跨层删除+回收，断言：
//! 1. 三层源都清干净（HOT/TIER-1 的 entries_v2/entry_stages 行、
//!    tier2_manifest 索引行）。
//! 2. TIER-2 seal 独立文件被物理删除。
//! 3. 冷单元本身完好（删除不影响已写入的冷单元文件）。
//! 4. 四闸门缺一不可：未确认时三层源都不应被改动。

use std::path::Path;

use archiver::coldunit::writer::write_cold_unit;
use archiver::db::connection::open_readonly;
use archiver::delete::{DeleteError, MergedDeleteSources, delete_merged_or_legacy_session};
use archiver::ledger::SourceTier;
use archiver::merge::{MergeSources, collect_session_entries};
use rusqlite::Connection;

const SESSION_ID: &str = "sess-cross-tier-reclaim";

fn make_entries_v2_db(
    dir: &Path,
    filename: &str,
    entries: &[(&str, i64, serde_json::Value)],
) -> std::path::PathBuf {
    let path = dir.join(filename);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE tier1_locator (entry_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, seal_file TEXT NOT NULL, index_in_session INTEGER NOT NULL);
         CREATE TABLE tier2_manifest (entry_id TEXT PRIMARY KEY, session_id TEXT, seal_file TEXT, index_in_session INTEGER);",
    )
    .unwrap();
    for (id, started_at, head) in entries {
        let head_bytes =
            zstd::stream::encode_all(&serde_json::to_vec(head).unwrap()[..], 3).unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![id, SESSION_ID, started_at, head_bytes],
        )
        .unwrap();
    }
    path
}

fn make_tier2_seal_db(
    dir: &Path,
    filename: &str,
    entries: &[(&str, i64, serde_json::Value)],
) -> std::path::PathBuf {
    let path = dir.join(filename);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
         CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
    )
    .unwrap();
    let entry_ids: Vec<&str> = entries.iter().map(|(id, _, _)| *id).collect();
    let meta = serde_json::json!({
        "format": 2, "count": entries.len(), "windowLog": 24,
        "columns": ["[\"id\"]", "[\"sessionId\"]", "[\"startedAt\"]", "[\"clientRequest\",\"messages\"]"],
        "entryIds": entry_ids,
    });
    conn.execute(
        "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
        [meta.to_string()],
    )
    .unwrap();

    let idx: Vec<i64> = (0..entries.len() as i64).collect();
    let insert_column = |name: &str, vals: Vec<serde_json::Value>| {
        let mut ndjson = String::new();
        for v in &vals {
            ndjson.push_str(&v.to_string());
            ndjson.push('\n');
        }
        let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
        let idx_bytes = serde_json::to_vec(&idx).unwrap();
        conn.execute(
            "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
            rusqlite::params![name, idx_bytes, compressed],
        )
        .unwrap();
    };
    insert_column(
        "[\"id\"]",
        entries
            .iter()
            .map(|(id, _, _)| serde_json::json!(id))
            .collect(),
    );
    insert_column(
        "[\"sessionId\"]",
        entries
            .iter()
            .map(|_| serde_json::json!(SESSION_ID))
            .collect(),
    );
    insert_column(
        "[\"startedAt\"]",
        entries
            .iter()
            .map(|(_, started_at, _)| serde_json::json!(started_at))
            .collect(),
    );
    insert_column(
        "[\"clientRequest\",\"messages\"]",
        entries
            .iter()
            .map(|(_, _, head)| {
                head.get("messages")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null)
            })
            .collect(),
    );

    path
}

/// 构造标准三层分裂 fixture + 在 TIER-1 库里预先登记
/// `tier2_manifest.seal_file` 指向该 seal 文件（模拟真实 tier2-seal.ts
/// 的行为：吸收前 archive.db 就已经记录了这条索引）。
fn make_three_tier_fixture(
    dir: &Path,
) -> (std::path::PathBuf, std::path::PathBuf, std::path::PathBuf) {
    let hot_path = make_entries_v2_db(
        dir,
        "history.db",
        &[(
            "e3",
            300,
            serde_json::json!({"messages": [{"role": "user", "content": "hot-new"}]}),
        )],
    );
    let tier1_path = make_entries_v2_db(
        dir,
        "archive.db",
        &[(
            "e2",
            200,
            serde_json::json!({"messages": [{"role": "user", "content": "tier1-mid"}]}),
        )],
    );
    let seal_file_name = "archive-t2-sess-cross-tier-reclaim.db";
    let seal_path = make_tier2_seal_db(
        dir,
        seal_file_name,
        &[(
            "e1",
            100,
            serde_json::json!({"messages": [{"role": "user", "content": "tier2-old"}]}),
        )],
    );
    {
        let tier1_conn = Connection::open(&tier1_path).unwrap();
        tier1_conn
            .execute(
                "INSERT INTO tier2_manifest (entry_id, session_id, seal_file, index_in_session) VALUES ('e1', ?1, ?2, 0)",
                rusqlite::params![SESSION_ID, seal_file_name],
            )
            .unwrap();
    }
    (hot_path, tier1_path, seal_path)
}

fn count_entries(path: &Path, session_id: &str) -> i64 {
    let conn = Connection::open(path).unwrap();
    conn.query_row(
        "SELECT COUNT(*) FROM entries_v2 WHERE session_id = ?1",
        [session_id],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn full_pipeline_reclaims_all_three_tiers_and_deletes_seal_file() {
    let dir = tempfile::tempdir().unwrap();
    let (hot_path, tier1_path, seal_path) = make_three_tier_fixture(dir.path());

    let hot_ro = open_readonly(&hot_path).unwrap();
    let tier1_ro = open_readonly(&tier1_path).unwrap();

    let merge_sources = MergeSources {
        hot: Some(&hot_ro),
        tier1: Some((&tier1_ro, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };
    let (merged, stats) = collect_session_entries(SESSION_ID, &merge_sources).unwrap();
    assert_eq!(stats.total_count(), 3);
    drop(hot_ro);
    drop(tier1_ro);

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, SESSION_ID, merged, SourceTier::Merged).unwrap();

    // 用可写连接做删除（`delete_merged_or_legacy_session` 内部的多源
    // 校验只读，事务删除需要可写连接）。
    let hot_rw = Connection::open(&hot_path).unwrap();
    let tier1_rw = Connection::open(&tier1_path).unwrap();

    let sources = MergedDeleteSources {
        hot: Some(&hot_rw),
        tier1: Some((&tier1_rw, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };

    let report = delete_merged_or_legacy_session(&cold_path, &sources, SESSION_ID, true).unwrap();

    assert_eq!(
        report.hot.unwrap().deleted_entry_count,
        1,
        "HOT 侧 e3 应被删除"
    );
    assert_eq!(
        report.tier1.unwrap().deleted_entry_count,
        1,
        "TIER-1 侧 e2 应被删除"
    );
    assert_eq!(
        report.tier2_manifest_row_count, 1,
        "tier2_manifest 里 e1 的索引行应被清理"
    );
    assert_eq!(
        report.deleted_seal_files,
        vec![seal_path.display().to_string()]
    );

    // 三层源都清干净。
    assert_eq!(count_entries(&hot_path, SESSION_ID), 0);
    assert_eq!(count_entries(&tier1_path, SESSION_ID), 0);
    let tier2_manifest_remaining: i64 = tier1_rw
        .query_row(
            "SELECT COUNT(*) FROM tier2_manifest WHERE session_id = ?1",
            [SESSION_ID],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tier2_manifest_remaining, 0);

    // seal 文件被物理删除。
    assert!(!seal_path.exists(), "TIER-2 seal 文件应被物理删除");

    // 冷单元本身完好（删除不影响已写入的冷单元）。
    let assembled = archiver::coldunit::reader::read_cold_unit(&cold_path).unwrap();
    assert_eq!(
        assembled.entries.len(),
        3,
        "冷单元应完好保留全部 3 个 entry"
    );
}

#[test]
fn unconfirmed_delete_leaves_all_three_tiers_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let (hot_path, tier1_path, seal_path) = make_three_tier_fixture(dir.path());

    let hot_ro = open_readonly(&hot_path).unwrap();
    let tier1_ro = open_readonly(&tier1_path).unwrap();
    let merge_sources = MergeSources {
        hot: Some(&hot_ro),
        tier1: Some((&tier1_ro, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };
    let (merged, _stats) = collect_session_entries(SESSION_ID, &merge_sources).unwrap();
    drop(hot_ro);
    drop(tier1_ro);

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, SESSION_ID, merged, SourceTier::Merged).unwrap();

    let hot_rw = Connection::open(&hot_path).unwrap();
    let tier1_rw = Connection::open(&tier1_path).unwrap();
    let sources = MergedDeleteSources {
        hot: Some(&hot_rw),
        tier1: Some((&tier1_rw, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };

    let result = delete_merged_or_legacy_session(&cold_path, &sources, SESSION_ID, false);
    assert!(matches!(result, Err(DeleteError::NotConfirmed)));

    assert_eq!(
        count_entries(&hot_path, SESSION_ID),
        1,
        "未确认时 HOT 源应保持原样"
    );
    assert_eq!(
        count_entries(&tier1_path, SESSION_ID),
        1,
        "未确认时 TIER-1 源应保持原样"
    );
    assert!(seal_path.exists(), "未确认时 seal 文件不应被删除");
}

#[test]
fn hot_only_split_session_reclaim_skips_absent_hot_source() {
    // Phase 5 B 块场景：只存在于 TIER-1/TIER-2、HOT 完全没有残留的
    // session。sources.hot 应为 None，回收只处理 TIER-1 + TIER-2。
    let dir = tempfile::tempdir().unwrap();
    let tier1_path = make_entries_v2_db(
        dir.path(),
        "archive.db",
        &[(
            "e2",
            200,
            serde_json::json!({"messages": [{"role": "user", "content": "tier1-only"}]}),
        )],
    );
    let seal_file_name = "archive-t2-sess-tier-only.db";
    let seal_path = make_tier2_seal_db(
        dir.path(),
        seal_file_name,
        &[(
            "e1",
            100,
            serde_json::json!({"messages": [{"role": "user", "content": "tier2-only"}]}),
        )],
    );
    {
        let tier1_conn = Connection::open(&tier1_path).unwrap();
        tier1_conn
            .execute(
                "INSERT INTO tier2_manifest (entry_id, session_id, seal_file, index_in_session) VALUES ('e1', ?1, ?2, 0)",
                rusqlite::params![SESSION_ID, seal_file_name],
            )
            .unwrap();
    }

    let tier1_ro = open_readonly(&tier1_path).unwrap();
    let merge_sources = MergeSources {
        hot: None,
        tier1: Some((&tier1_ro, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };
    let (merged, stats) = collect_session_entries(SESSION_ID, &merge_sources).unwrap();
    assert_eq!(stats.total_count(), 2);
    drop(tier1_ro);

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, SESSION_ID, merged, SourceTier::Merged).unwrap();

    let tier1_rw = Connection::open(&tier1_path).unwrap();
    let sources = MergedDeleteSources {
        hot: None,
        tier1: Some((&tier1_rw, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };

    let report = delete_merged_or_legacy_session(&cold_path, &sources, SESSION_ID, true).unwrap();
    assert!(report.hot.is_none());
    assert_eq!(report.tier1.unwrap().deleted_entry_count, 1);
    assert!(!seal_path.exists());
}
