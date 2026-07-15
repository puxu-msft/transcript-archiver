//! Phase 2 核心验收测试：对 `tests/fixtures/hot_small.db` 的每个 session
//! 走「Phase 1 Entry 解析 → Phase 2 去重 → 写冷单元 → 读冷单元重建 → 与源
//! canonical 比较」全链路，断言逐 entry canonical 相等、碰撞数为 0。
//!
//! **Phase 2 复核后的系统性修复**：早期版本只比较 `head_payload`/
//! `stages`/`aux` 三个字段，从不比较 `scalars`——这正是 blocker（entries_v2
//! 标量列永久丢失）能在旧版本测试下呈现"假绿"的根本原因：被测代码
//! （`write_cold_unit`/`read_cold_unit`）本身就没有搬运 scalars，测试也
//! 恰好没有检查这个字段，二者的"盲区"完美重叠。
//!
//! 现在把源 `Entry`（scalars + head_payload + stages + aux 全字段）与
//! 冷单元读回的 `AssembledEntry`（同样全字段）各自序列化成一份独立的
//! canonical `serde_json::Value`（`entry_to_canonical_value`/
//! `assembled_to_canonical_value`），再用 `canonical_eq` 整体比较——任何
//! 一个字段的搬运缺陷都会体现为这个顶层比较失败，不存在"测试恰好没检查
//! 到"的盲区。

use std::collections::HashMap;
use std::path::Path;

use archiver::coldunit::reader::{read_cold_unit, AssembledEntry};
use archiver::coldunit::writer::write_cold_unit;
use archiver::db::hot::{list_entry_ids, read_entry};
use archiver::ledger::SourceTier;
use archiver::model::Entry;
use archiver::verify::canonical_eq;
use rusqlite::Connection;
use serde_json::{json, Value};

fn fixture_conn(name: &str) -> Connection {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name);
    assert!(path.exists(), "fixture {:?} 不存在", path);
    Connection::open(&path).expect("open fixture")
}

fn group_entries_by_session(conn: &Connection) -> HashMap<String, Vec<Entry>> {
    let ids = list_entry_ids(conn).unwrap();
    let mut by_session: HashMap<String, Vec<Entry>> = HashMap::new();
    for id in ids {
        let entry = read_entry(conn, &id).expect("read_entry should succeed");
        let session_key = entry.session_id.clone().unwrap_or_default();
        by_session.entry(session_key).or_default().push(entry);
    }
    by_session
}

/// 把源 `Entry` 的**全部字段**（scalars + head_payload + stages + aux）
/// 序列化成一份独立的 canonical `Value`，作为地面真值。
///
/// 刻意**不**复用 `write_cold_unit`/`read_cold_unit` 内部的任何数据结构
/// 或转换逻辑——这是本测试作为「独立地面真值」而非「同源互验」的关键：
/// 只依赖 `Entry` 自身的公开字段与 `serde_json::json!` 宏，与被测代码
/// 的实现细节（`EntryManifest`/`ManifestStageEntry` 等）完全解耦。
fn entry_to_canonical_value(entry: &Entry) -> Value {
    let mut stages: Vec<Value> = entry
        .stages
        .iter()
        .map(|s| {
            json!({
                "stage": s.stage,
                "attempt_index": s.attempt_index,
                "payload": s.payload,
            })
        })
        .collect();
    // stage 顺序不是语义（源里的顺序取决于 sqlite 查询排序，冷单元重建
    // 顺序取决于 manifest 里的顺序），按 (stage, attempt_index) 排序后
    // 再比较，避免顺序差异造成假失败。
    stages.sort_by(|a, b| {
        (a["stage"].as_str(), a["attempt_index"].as_i64())
            .cmp(&(b["stage"].as_str(), b["attempt_index"].as_i64()))
    });

    let mut aux: Vec<Value> = entry
        .aux
        .iter()
        .map(|a| json!({"source": a.source, "text": a.text}))
        .collect();
    aux.sort_by(|a, b| a["source"].as_str().cmp(&b["source"].as_str()));

    json!({
        "id": entry.id,
        "session_id": entry.session_id,
        "scalars": Value::Object(entry.scalars.clone()),
        "head_payload": entry.head_payload,
        "stages": stages,
        "aux": aux,
    })
}

/// 把冷单元读回的 `AssembledEntry` 的**全部字段**序列化成一份独立的
/// canonical `Value`，字段集合、排序规则与 [`entry_to_canonical_value`]
/// 严格对称，确保两者可直接 canonical 比较。
fn assembled_to_canonical_value(entry: &AssembledEntry) -> Value {
    let mut stages: Vec<Value> = entry
        .stages
        .iter()
        .map(|s| {
            json!({
                "stage": s.stage,
                "attempt_index": s.attempt_index,
                "payload": s.payload,
            })
        })
        .collect();
    stages.sort_by(|a, b| {
        (a["stage"].as_str(), a["attempt_index"].as_i64())
            .cmp(&(b["stage"].as_str(), b["attempt_index"].as_i64()))
    });

    let mut aux: Vec<Value> = entry
        .aux
        .iter()
        .map(|a| json!({"source": a.source, "text": a.text}))
        .collect();
    aux.sort_by(|a, b| a["source"].as_str().cmp(&b["source"].as_str()));

    json!({
        "id": entry.entry_id,
        "session_id": entry.session_id,
        "scalars": Value::Object(entry.scalars.clone()),
        "head_payload": entry.head_payload,
        "stages": stages,
        "aux": aux,
    })
}

#[test]
fn coldunit_roundtrip_every_session_in_hot_small_fixture_is_lossless() {
    let conn = fixture_conn("hot_small.db");
    let by_session = group_entries_by_session(&conn);
    assert!(!by_session.is_empty(), "fixture 应至少含 1 个 session");

    let dir = tempfile::tempdir().unwrap();

    let mut total_checked = 0usize;
    for (session_id, entries) in &by_session {
        let safe_name = if session_id.is_empty() {
            "unnamed".to_string()
        } else {
            session_id.clone()
        };
        let cold_path = dir.path().join(format!("{safe_name}.db"));

        let handle = write_cold_unit(&cold_path, session_id, entries.iter().cloned(), SourceTier::Hot)
            .unwrap_or_else(|e| panic!("write_cold_unit 失败（session={session_id}）: {e}"));

        assert_eq!(handle.stats.collisions, 0, "碰撞数应为 0（NFR1）");

        let assembled = read_cold_unit(&cold_path)
            .unwrap_or_else(|e| panic!("read_cold_unit 失败（session={session_id}）: {e}"));

        assert_eq!(assembled.entries.len(), entries.len());

        let mut assembled_by_id: HashMap<String, AssembledEntry> = assembled
            .entries
            .into_iter()
            .map(|e| (e.entry_id.clone(), e))
            .collect();

        for source_entry in entries {
            let assembled_entry = assembled_by_id
                .remove(&source_entry.id)
                .unwrap_or_else(|| panic!("重建结果里找不到 entry {}", source_entry.id));

            let source_value = entry_to_canonical_value(source_entry);
            let assembled_value = assembled_to_canonical_value(&assembled_entry);

            assert!(
                canonical_eq(&source_value, &assembled_value),
                "entry {} 全字段（scalars+head_payload+stages+aux）重建后与源不 canonical 相等\n源: {}\n重建: {}",
                source_entry.id,
                serde_json::to_string_pretty(&source_value).unwrap(),
                serde_json::to_string_pretty(&assembled_value).unwrap(),
            );

            total_checked += 1;
        }
    }

    println!("coldunit 往返：已核对 {total_checked} 个 entry（跨 {} 个 session，含 scalars 全字段独立地面真值对比）", by_session.len());
}

#[test]
fn coldunit_roundtrip_tier1_small_fixture_is_lossless() {
    let conn = fixture_conn("tier1_small.db");
    let by_session = group_entries_by_session(&conn);
    assert!(!by_session.is_empty());

    let dir = tempfile::tempdir().unwrap();
    for (session_id, entries) in &by_session {
        let safe_name = if session_id.is_empty() { "unnamed".to_string() } else { session_id.clone() };
        let cold_path = dir.path().join(format!("{safe_name}.db"));
        let handle = write_cold_unit(&cold_path, session_id, entries.iter().cloned(), SourceTier::Tier1).unwrap();
        assert_eq!(handle.stats.collisions, 0);

        let assembled = read_cold_unit(&cold_path).unwrap();
        assert_eq!(assembled.entries.len(), entries.len());
        for source_entry in entries {
            let assembled_entry = assembled
                .entries
                .iter()
                .find(|e| e.entry_id == source_entry.id)
                .unwrap();
            let source_value = entry_to_canonical_value(source_entry);
            let assembled_value = assembled_to_canonical_value(assembled_entry);
            assert!(
                canonical_eq(&source_value, &assembled_value),
                "entry {} 全字段重建后与源不 canonical 相等",
                source_entry.id
            );
        }
    }
}

/// **Phase 2 复核 major 2 修复的回归护栏**：构造一个含"嵌套" sseEvents
/// （出现在 `/attempts/0/sseEvents`，而非根路径 `/sseEvents`）的人工
/// entry，验证冷单元往返后事件不会静默丢失。v2 初版 reader 硬编码根路径
/// `"/sseEvents"`，任何嵌套出现的 sseEvents 都会查无结果、落到
/// `unwrap_or_default` 的空数组分支——这个测试直接覆盖这一路径。
#[test]
fn coldunit_roundtrip_preserves_nested_sse_events_not_at_root_pointer() {
    let entry = Entry {
        id: "nested_sse_entry".to_string(),
        session_id: Some("nested_sse_session".to_string()),
        scalars: {
            let mut m = serde_json::Map::new();
            m.insert("started_at".to_string(), json!(1_700_000_000_000i64));
            m.insert("status".to_string(), json!("completed"));
            m
        },
        head_payload: json!({}),
        stages: vec![archiver::model::StagePayload {
            stage: "upstream_response".to_string(),
            attempt_index: 0,
            // sseEvents 嵌套在 attempts[0] 下面，而非 stage payload 根部——
            // 镜像真实数据里 per-attempt sse 帧可能出现在非根位置的场景。
            payload: json!({
                "success": true,
                "attempts": [
                    {
                        "index": 0,
                        "sseEvents": [
                            {"offsetMs": 1, "type": "message_start", "raw": "{\"a\":1}"},
                            {"offsetMs": 5, "type": "content_block_delta", "raw": "{\"b\":2}", "synthetic": "keepalive"},
                        ]
                    }
                ]
            }),
        }],
        aux: vec![],
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested_sse.db");
    write_cold_unit(&path, "nested_sse_session", std::iter::once(entry.clone()), SourceTier::Hot)
        .expect("write_cold_unit should succeed");

    let assembled = read_cold_unit(&path).expect("read_cold_unit should succeed");
    assert_eq!(assembled.entries.len(), 1);
    let assembled_entry = &assembled.entries[0];
    let assembled_stage = &assembled_entry.stages[0];

    let nested_events = &assembled_stage.payload["attempts"][0]["sseEvents"];
    assert!(
        nested_events.is_array(),
        "嵌套 sseEvents 重建后必须仍是数组（不能静默丢失/落空），实际: {nested_events:?}"
    );
    assert_eq!(
        nested_events.as_array().unwrap().len(),
        2,
        "嵌套 sseEvents 的事件数必须与源一致（不能静默丢失），实际重建结果: {nested_events:?}"
    );

    let source_value = entry_to_canonical_value(&entry);
    let assembled_value = assembled_to_canonical_value(assembled_entry);
    assert!(
        canonical_eq(&source_value, &assembled_value),
        "含嵌套 sseEvents 的 entry 全字段重建后与源不 canonical 相等\n源: {}\n重建: {}",
        serde_json::to_string_pretty(&source_value).unwrap(),
        serde_json::to_string_pretty(&assembled_value).unwrap(),
    );
}
