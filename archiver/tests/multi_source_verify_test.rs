//! Phase 5 A 块：多源 verify（`verify::verify_cold_unit_against_sources`）
//! 集成测试。
//!
//! 构造一个跨 HOT/TIER-1/TIER-2 三层的分裂 session，走 `merge::collect_
//! session_entries` 合并 → `write_cold_unit(..., SourceTier::Merged)` 产出
//! 冷单元 → 多源 verify 应该通过（这是修复前会必然失败的场景：单源
//! verify 只查一个 conn 的 entries_v2，merged 冷单元的 entry 是三层
//! 并集，单源必然 EntryCountMismatch/SourceEntryRead）。
//!
//! 再构造一个「某层缺一条 entry」的场景（模拟冷单元遗漏了一条本该合并
//! 进来的 entry），断言多源 verify 显式失败、不放行。

use archiver::coldunit::writer::write_cold_unit;
use archiver::db::connection::open_readonly;
use archiver::ledger::SourceTier;
use archiver::merge::{MergeSources, collect_session_entries};
use archiver::verify::{VerifyError, VerifySources, verify_cold_unit_against_sources};
use rusqlite::Connection;

const SESSION_ID: &str = "sess-multi-verify";

fn make_entries_v2_db(
    dir: &std::path::Path,
    filename: &str,
    entries: &[(&str, i64, serde_json::Value)],
) -> std::path::PathBuf {
    let path = dir.join(filename);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);",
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
    dir: &std::path::Path,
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

/// 构造标准三层分裂 fixture：HOT(e3) + TIER-1(e2) + TIER-2(e1)。返回
/// (hot_path, tier1_path, seal_path, tempdir)。
fn make_three_tier_fixture(
    dir: &std::path::Path,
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
    let seal_path = make_tier2_seal_db(
        dir,
        "archive-t2-sess-multi-verify.db",
        &[(
            "e1",
            100,
            serde_json::json!({"messages": [{"role": "user", "content": "tier2-old"}]}),
        )],
    );
    (hot_path, tier1_path, seal_path)
}

#[test]
fn multi_source_verify_passes_for_merged_cold_unit_spanning_three_tiers() {
    let dir = tempfile::tempdir().unwrap();
    let (hot_path, tier1_path, seal_path) = make_three_tier_fixture(dir.path());

    let hot_conn = open_readonly(&hot_path).unwrap();
    let tier1_conn = open_readonly(&tier1_path).unwrap();

    let merge_sources = MergeSources {
        hot: Some(&hot_conn),
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };
    let (merged, stats) = collect_session_entries(SESSION_ID, &merge_sources).unwrap();
    assert_eq!(stats.total_count(), 3);

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, SESSION_ID, merged, SourceTier::Merged).unwrap();

    // **核心断言**：单源 verify（旧实现的等价调用）在这个 merged 冷单元
    // 上必然失败——只查 HOT 的 entries_v2 只能找到 1/3 个 entry。
    let single_source_result =
        archiver::verify::verify_cold_unit_against_source(&cold_path, &hot_conn, SESSION_ID);
    assert!(
        single_source_result.is_err(),
        "单源 verify 应该在 merged 冷单元上失败（这正是 A 块要修复的问题）"
    );

    // 多源 verify 应该通过：期望集 = 三层并集，逐 entry 按来源分派读取。
    let verify_sources = VerifySources {
        hot: Some(&hot_conn),
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: vec![seal_path],
    };
    let report = verify_cold_unit_against_sources(&cold_path, &verify_sources, SESSION_ID).unwrap();
    assert_eq!(report.checked_entry_count, 3);
}

#[test]
fn multi_source_verify_fails_when_one_tier_missing_an_entry() {
    let dir = tempfile::tempdir().unwrap();
    let (hot_path, tier1_path, seal_path) = make_three_tier_fixture(dir.path());

    let hot_conn = open_readonly(&hot_path).unwrap();
    let tier1_conn = open_readonly(&tier1_path).unwrap();

    let merge_sources = MergeSources {
        hot: Some(&hot_conn),
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: vec![seal_path.clone()],
    };
    let (merged, _stats) = collect_session_entries(SESSION_ID, &merge_sources).unwrap();

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, SESSION_ID, merged, SourceTier::Merged).unwrap();

    // 人为让 TIER-1 侧多出一条冷单元里没有的 entry（模拟冷单元遗漏）：
    // 直接在 tier1_conn 对应的库里插入一条新 entry，多源 verify 的期望集
    // 会包含它，但冷单元里没有，应触发 EntryCountMismatch。
    {
        let write_conn = Connection::open(&tier1_path).unwrap();
        let head_bytes = zstd::stream::encode_all(
            &serde_json::to_vec(&serde_json::json!({"messages": []})).unwrap()[..],
            3,
        )
        .unwrap();
        write_conn
            .execute(
                "INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES ('e2b', ?1, 250, ?2)",
                rusqlite::params![SESSION_ID, head_bytes],
            )
            .unwrap();
    }

    let verify_sources = VerifySources {
        hot: Some(&hot_conn),
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: vec![seal_path],
    };
    let result = verify_cold_unit_against_sources(&cold_path, &verify_sources, SESSION_ID);
    assert!(matches!(
        result,
        Err(VerifyError::EntryCountMismatch { .. })
    ));
}
