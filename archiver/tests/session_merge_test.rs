//! 跨层分裂 session 合并集成测试（plan.md §7 TDD 步骤 5，核心测试）。
//!
//! 构造一个人为「同一 session_id 部分 entry 在 HOT、部分在 TIER-1、
//! 部分在 TIER-2 seal」的 fixture，断言：
//! 1. 合并后的 entry 集合 = 三层并集，无重无漏（AC7 核心要求）。
//! 2. 合并后走 Phase 2 去重管线产出的冷单元，回读语义等于三层原始数据
//!    的语义并集（不是只测"合并列表长度对"，而是端到端验证冷单元
//!    往返）。
//! 3. **合并发生在去重之前**（plan.md §7 明确的实现纪律）：本测试额外
//!    构造跨层重复内容（HOT 与 TIER-1 各含一份内容完全相同的
//!    message），验证合并后走单一 `write_cold_unit` 调用时这份内容被
//!    折叠成一份唯一对象（`unique_object_count` 不因跨层重复而重复计
//!    数）——这是"先合并再去重"与"先分别去重再拼接"两种实现之间唯一
//!    可观测的行为差异，直接验证 merge.rs 没有违反这条核心不变量。

use archiver::coldunit::reader::read_cold_unit;
use archiver::coldunit::writer::write_cold_unit;
use archiver::db::connection::open_readonly;
use archiver::ledger::SourceTier;
use archiver::merge::{MergeSources, collect_session_entries};
use rusqlite::Connection;

const SESSION_ID: &str = "sess-3way-split";

/// 构造一份"同 HOT schema"的 sqlite 文件（供 HOT/TIER-1 两半各自使用），
/// 每个 entry 的 head blob 里含一条 `messages` 数组，用于验证跨层内容
/// 去重是否正确折叠。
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

/// 构造一份 v2 家族 TIER-2 seal 文件，含指定的 entry（id/sessionId/
/// startedAt/clientRequest.messages 四列）。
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

#[test]
fn merged_entry_set_equals_union_of_three_tiers_no_duplicates_no_missing() {
    let dir = tempfile::tempdir().unwrap();

    // TIER-2（最老）：e1，含一条独特消息。
    let tier2_path = make_tier2_seal_db(
        dir.path(),
        "archive-t2-sess.db",
        &[(
            "e1",
            100,
            serde_json::json!({"messages": [{"role": "user", "content": "tier2-only-msg"}]}),
        )],
    );

    // TIER-1（中间）：e2，含一条与 HOT e3 完全相同的消息（用于验证跨层
    // 去重折叠，见下方 collapses_cross_tier_duplicate_content 测试）。
    let shared_message =
        serde_json::json!([{"role": "system", "content": "SHARED_ACROSS_HOT_AND_TIER1"}]);
    let tier1_path = make_entries_v2_db(
        dir.path(),
        "archive.db",
        &[(
            "e2",
            200,
            serde_json::json!({"messages": shared_message.clone()}),
        )],
    );

    // HOT（最新）：e3（与 e2 共享消息内容）+ e4（独有）。
    let hot_path = make_entries_v2_db(
        dir.path(),
        "history.db",
        &[
            ("e3", 300, serde_json::json!({"messages": shared_message})),
            (
                "e4",
                400,
                serde_json::json!({"messages": [{"role": "user", "content": "hot-only-msg"}]}),
            ),
        ],
    );

    let hot_conn = open_readonly(&hot_path).unwrap();
    let tier1_conn = open_readonly(&tier1_path).unwrap();
    let sources = MergeSources {
        hot: Some(&hot_conn),
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: vec![tier2_path],
    };

    let (merged, stats) = collect_session_entries(SESSION_ID, &sources).unwrap();

    let ids: Vec<&str> = merged.iter().map(|e| e.id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["e1", "e2", "e3", "e4"],
        "合并后 entry 集合应为三层并集，按 started_at 升序，无重无漏"
    );
    assert_eq!(stats.hot_count, 2);
    assert_eq!(stats.tier1_count, 1);
    assert_eq!(stats.tier2_count, 1);
    assert_eq!(stats.total_count(), 4);
}

#[test]
fn merge_then_dedup_collapses_content_shared_across_hot_and_tier1() {
    // 核心不变量验证：合并发生在去重之前——若实现错误地"先分别去重
    // 两半再拼接"，跨层共享的 shared_message 会在 HOT 半部和 TIER-1
    // 半部各自去重后仍然各存一份（因为各自的去重表看不到对方），
    // 写冷单元时会出现 2 份看似不同其实相同的对象。正确实现（合并
    // 后统一走 write_cold_unit 一次性去重）应该只存 1 份。
    //
    // **量化验证策略（A/B 对照，避免脆弱的绝对数字断言）**：构造两个
    // 结构完全相同（entry 数、scalars 形状一致）的合并场景，唯一差异
    // 是 message 内容——A 组两个 entry 共享同一份 message，B 组两个
    // entry 各用独立内容的 message。若合并去重核正确工作，A 组的
    // `unique_object_count` 应严格小于 B 组（少了一份本该被折叠的
    // message），而不是像"先分别去重再拼接"那样两组一样多。
    let dir = tempfile::tempdir().unwrap();

    let build_and_merge = |dir: &std::path::Path,
                           label: &str,
                           e1_msg: serde_json::Value,
                           e2_msg: serde_json::Value|
     -> usize {
        let tier1_path = make_entries_v2_db(
            dir,
            &format!("archive_{label}.db"),
            &[("e1", 100, serde_json::json!({"messages": e1_msg}))],
        );
        let hot_path = make_entries_v2_db(
            dir,
            &format!("history_{label}.db"),
            &[("e2", 200, serde_json::json!({"messages": e2_msg}))],
        );

        let hot_conn = open_readonly(&hot_path).unwrap();
        let tier1_conn = open_readonly(&tier1_path).unwrap();
        let sources = MergeSources {
            hot: Some(&hot_conn),
            tier1: Some((&tier1_conn, dir)),
            tier2_seal_files: Vec::new(),
        };
        let (merged, _stats) = collect_session_entries(SESSION_ID, &sources).unwrap();
        assert_eq!(merged.len(), 2);

        let cold_path = dir.join(format!("cold_{label}.db"));
        let handle = write_cold_unit(&cold_path, SESSION_ID, merged, SourceTier::Merged).unwrap();
        assert_eq!(handle.stats.collisions, 0);
        handle.stats.unique_object_count
    };

    let shared_message =
        serde_json::json!([{"role": "system", "content": "CROSS_TIER_DEDUP_PROBE_UNIQUE_MARKER"}]);
    let unique_count_shared =
        build_and_merge(dir.path(), "shared", shared_message.clone(), shared_message);

    let distinct_message_a = serde_json::json!([{"role": "system", "content": "DISTINCT_A"}]);
    let distinct_message_b = serde_json::json!([{"role": "system", "content": "DISTINCT_B"}]);
    let unique_count_distinct = build_and_merge(
        dir.path(),
        "distinct",
        distinct_message_a,
        distinct_message_b,
    );

    assert!(
        unique_count_shared < unique_count_distinct,
        "跨层共享内容合并后应折叠成更少的唯一对象（shared={unique_count_shared} distinct={unique_count_distinct}）；\
         若两者相等，说明合并去重核未能在跨层范围内发现共享内容（可能退化为「先分别去重再拼接」）"
    );
}

#[test]
fn round_trip_semantics_correct_after_merge_and_cold_unit_write() {
    // 端到端：合并 → 写冷单元 → 回读，语义应与源数据一致（不只是数量
    // 对，内容也要对）。
    let dir = tempfile::tempdir().unwrap();

    let tier2_path = make_tier2_seal_db(
        dir.path(),
        "archive-t2-sess.db",
        &[(
            "e1",
            100,
            serde_json::json!({"messages": [{"role": "user", "content": "content-e1"}]}),
        )],
    );
    let tier1_path = make_entries_v2_db(
        dir.path(),
        "archive.db",
        &[(
            "e2",
            200,
            serde_json::json!({"messages": [{"role": "user", "content": "content-e2"}]}),
        )],
    );
    let hot_path = make_entries_v2_db(
        dir.path(),
        "history.db",
        &[(
            "e3",
            300,
            serde_json::json!({"messages": [{"role": "user", "content": "content-e3"}]}),
        )],
    );

    let hot_conn = open_readonly(&hot_path).unwrap();
    let tier1_conn = open_readonly(&tier1_path).unwrap();
    let sources = MergeSources {
        hot: Some(&hot_conn),
        tier1: Some((&tier1_conn, dir.path())),
        tier2_seal_files: vec![tier2_path],
    };

    let (merged, _stats) = collect_session_entries(SESSION_ID, &sources).unwrap();
    assert_eq!(merged.len(), 3);

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, SESSION_ID, merged, SourceTier::Merged).unwrap();

    let assembled = read_cold_unit(&cold_path).unwrap();
    assert_eq!(assembled.entries.len(), 3);

    // 断言各 entry 的消息内容正确重建（e1 来自 TIER-2 seal 路径，e2 来自
    // TIER-1 直读路径，e3 来自 HOT 路径——三条不同读取路径合并后统一走
    // Phase 2 管线，回读都应正确）。
    let by_id = |id: &str| assembled.entries.iter().find(|e| e.entry_id == id).unwrap();

    let e1 = by_id("e1");
    let e1_messages = e1
        .stages
        .iter()
        .find(|s| s.stage == "client_request")
        .unwrap();
    assert_eq!(
        e1_messages.payload["messages"][0]["content"],
        serde_json::json!("content-e1")
    );

    let e2 = by_id("e2");
    assert_eq!(
        e2.head_payload["messages"][0]["content"],
        serde_json::json!("content-e2")
    );

    let e3 = by_id("e3");
    assert_eq!(
        e3.head_payload["messages"][0]["content"],
        serde_json::json!("content-e3")
    );
}
