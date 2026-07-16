//! Phase 1 核心验收测试：对 `tests/fixtures/hot_small.db` 里的每个 entry
//! 做「解析到 Entry → 再转回 JSON」vs「原始 blob 独立解压解析」的 canonical
//! 比较，验证 HOT 读取路径（`db::hot::read_entry`）无损。
//!
//! 为避免测试与被测代码共享同一份解压/展开逻辑而变成同义反复
//! （tautology），本测试**独立实现**一份最小化的 blob 解压 +
//! `request_group` 展开逻辑（不复用 `src/db/codec.rs`/`src/db/hot.rs`），
//! 用这份独立实现的「地面真值」与 `db::hot::read_entry` 的结果做 canonical
//! 比较。

use std::collections::BTreeSet;
use std::path::Path;

use archiver::db::hot::read_entry;
use rusqlite::Connection;
use serde_json::Value;

fn fixture_conn(name: &str) -> Connection {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name);
    assert!(path.exists(), "fixture {:?} 不存在", path);
    Connection::open(&path).expect("open fixture readonly-ish for test")
}

/// 独立实现的最小解压：不复用 `src/db/codec.rs`，只看 magic bytes 分派。
fn independent_decompress(blob: &[u8]) -> Value {
    const GZIP: [u8; 2] = [0x1f, 0x8b];
    const ZSTD: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
    let bytes = if blob.len() >= 2 && blob[0..2] == GZIP {
        use std::io::Read;
        let mut decoder = flate2::read::GzDecoder::new(blob);
        let mut out = Vec::new();
        decoder.read_to_end(&mut out).expect("gzip decode");
        out
    } else if blob.len() >= 4 && blob[0..4] == ZSTD {
        zstd::stream::decode_all(blob).expect("zstd decode")
    } else {
        panic!("unrecognized magic in test-independent decoder");
    };
    serde_json::from_slice(&bytes).expect("valid json")
}

/// 一个 (stage, attempt_index, payload) 三元组，用于集合比较（顺序无关，
/// 因为不同 stage 之间没有语义顺序要求；同一 stage 内的多个 attempt 靠
/// attempt_index 区分，足以保证唯一性）。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct StageKey {
    stage: String,
    attempt_index: i64,
    payload_json: String, // 用 to_string 排序键，真正比较仍用 Value canonical eq
}

fn independent_read_stage_set(conn: &Connection, entry_id: &str) -> BTreeSet<StageKey> {
    let mut stmt = conn
        .prepare("SELECT stage, attempt_index, blob_gz FROM entry_stages WHERE entry_id = ?1")
        .unwrap();
    let rows: Vec<(String, i64, Vec<u8>)> = stmt
        .query_map([entry_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    let mut out = BTreeSet::new();
    for (stage, attempt_index, blob) in rows {
        if stage == "request_group" {
            let decoded = independent_decompress(&blob);
            let members = decoded.as_array().expect("request_group is array");
            for m in members {
                let member_stage = m["stage"].as_str().unwrap().to_string();
                let member_attempt = m["attemptIndex"].as_i64().unwrap();
                let payload = m["payload"].clone();
                out.insert(StageKey {
                    stage: member_stage,
                    attempt_index: member_attempt,
                    payload_json: serde_json::to_string(&payload).unwrap(),
                });
            }
        } else {
            let payload = independent_decompress(&blob);
            out.insert(StageKey {
                stage,
                attempt_index,
                payload_json: serde_json::to_string(&payload).unwrap(),
            });
        }
    }
    out
}

#[test]
fn hot_small_fixture_every_entry_roundtrips_losslessly() {
    let conn = fixture_conn("hot_small.db");

    let mut stmt = conn
        .prepare("SELECT id FROM entries_v2 ORDER BY id")
        .unwrap();
    let entry_ids: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();

    assert!(!entry_ids.is_empty(), "fixture 应至少含 1 个 entry");

    let mut checked = 0usize;
    for entry_id in &entry_ids {
        let parsed = read_entry(&conn, entry_id).expect("read_entry should succeed");

        // 1) head blob 独立解压 vs Entry.head_payload —— 必须 canonical 相等。
        let head_blob: Vec<u8> = conn
            .query_row(
                "SELECT blob_gz FROM entries_v2 WHERE id = ?1",
                [entry_id],
                |row| row.get(0),
            )
            .unwrap();
        let independent_head = independent_decompress(&head_blob);
        assert_eq!(
            parsed.head_payload, independent_head,
            "entry {entry_id} 的 head_payload 与独立解压结果不一致（canonical mismatch）"
        );

        // 2) stage 集合（已展开 request_group）—— 必须与独立实现的展开结果
        //    完全一致（无重无漏）。
        let independent_stages = independent_read_stage_set(&conn, entry_id);
        let parsed_stages: BTreeSet<StageKey> = parsed
            .stages
            .iter()
            .map(|s| StageKey {
                stage: s.stage.clone(),
                attempt_index: s.attempt_index,
                payload_json: serde_json::to_string(&s.payload).unwrap(),
            })
            .collect();
        assert_eq!(
            parsed_stages, independent_stages,
            "entry {entry_id} 的 stage 集合与独立展开结果不一致"
        );

        checked += 1;
    }

    println!("hot_small.db: 已核对 {checked} 个 entry 的无损往返");
}

/// **人工合成 legacy fixture**（Phase 0 已发现现网 HOT/TIER-1 抽样都没有
/// 「无 stage 行」的 legacy entry——实测 `entries_v2 e WHERE NOT
/// EXISTS(entry_stages)` 计数为 0），仿 `entries_v2.blob_gz` 塞入一份
/// head-only 结构（老版本 copilot-api-js 单 blob 存储整个 entry 的历史
/// 形态），手写 INSERT 到一个新建的测试 sqlite 文件，覆盖 legacy 无 stage
/// 行的解析路径（`Entry::is_legacy() == true`），呼应 spec R3「归档器对
/// 未知列鲁棒」与 kick-off 明确要求的「至少一个 legacy 无 stage 行的
/// entry」覆盖。
fn build_synthetic_legacy_fixture(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("legacy_synthetic.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (
            id TEXT PRIMARY KEY,
            session_id TEXT,
            started_at INTEGER NOT NULL,
            ended_at INTEGER,
            duration_ms INTEGER,
            model TEXT,
            endpoint TEXT,
            transport TEXT,
            status TEXT NOT NULL,
            input_tokens INTEGER,
            output_tokens INTEGER,
            cache_read INTEGER,
            cache_creation INTEGER,
            reasoning_tokens INTEGER,
            stop_reason TEXT,
            error_message TEXT,
            message_count INTEGER,
            preview_text TEXT,
            blob_gz BLOB NOT NULL
         );
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);",
    )
    .unwrap();

    // 老版本单 blob 形态：完整 entry（含 inboundRequest.messages 等重字段）
    // 一次性塞进 entries_v2.blob_gz，没有任何 entry_stages 行。
    let legacy_full_entry = serde_json::json!({
        "id": "legacy_req_1",
        "sessionId": "legacy_session_1",
        "startedAt": 1700000000000i64,
        "endpoint": "/v1/messages",
        "state": "completed",
        "inboundRequest": {
            "model": "claude-legacy",
            "messages": [
                {"role": "user", "content": "hello from legacy row"},
                {"role": "assistant", "content": "hi back"}
            ],
            "stream": false
        },
        "outboundResponse": {
            "success": true,
            "content": "hi back",
            "model": "claude-legacy"
        }
    });
    let blob =
        zstd::stream::encode_all(&serde_json::to_vec(&legacy_full_entry).unwrap()[..], 3).unwrap();

    conn.execute(
        "INSERT INTO entries_v2 (id, session_id, started_at, status, blob_gz) VALUES (?1, ?2, ?3, ?4, ?5)",
        rusqlite::params!["legacy_req_1", "legacy_session_1", 1_700_000_000_000i64, "completed", blob],
    )
    .unwrap();

    path
}

#[test]
fn synthetic_legacy_head_only_entry_roundtrips_losslessly_and_is_flagged_legacy() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_synthetic_legacy_fixture(dir.path());
    let conn = Connection::open(&path).unwrap();

    let parsed = read_entry(&conn, "legacy_req_1").expect("read_entry should handle legacy row");

    assert!(
        parsed.is_legacy(),
        "无 entry_stages 行的行必须被识别为 legacy（stages 为空）"
    );
    assert!(parsed.stages.is_empty());

    let head_blob: Vec<u8> = conn
        .query_row(
            "SELECT blob_gz FROM entries_v2 WHERE id = 'legacy_req_1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let independent_head = independent_decompress(&head_blob);
    assert_eq!(
        parsed.head_payload, independent_head,
        "legacy head blob 解析结果必须与独立解压结果 canonical 相等"
    );

    // legacy 行的 messages 必须原样可见（无损，不是「legacy 行读不到 messages」）。
    let messages = &parsed.head_payload["inboundRequest"]["messages"];
    assert_eq!(messages.as_array().unwrap().len(), 2);
    assert_eq!(
        messages[0]["content"],
        Value::String("hello from legacy row".to_string())
    );
}

#[test]
fn tier1_small_fixture_every_entry_roundtrips_losslessly() {
    let conn = fixture_conn("tier1_small.db");
    let mut stmt = conn
        .prepare("SELECT id FROM entries_v2 ORDER BY id")
        .unwrap();
    let entry_ids: Vec<String> = stmt
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(!entry_ids.is_empty());

    for entry_id in &entry_ids {
        let parsed =
            read_entry(&conn, entry_id).expect("read_entry should succeed on tier1 schema");
        let head_blob: Vec<u8> = conn
            .query_row(
                "SELECT blob_gz FROM entries_v2 WHERE id = ?1",
                [entry_id],
                |row| row.get(0),
            )
            .unwrap();
        let independent_head = independent_decompress(&head_blob);
        assert_eq!(parsed.head_payload, independent_head);
    }
}
