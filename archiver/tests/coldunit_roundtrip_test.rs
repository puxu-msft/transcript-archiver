//! Phase 2 核心验收测试：对 `tests/fixtures/hot_small.db` 的每个 session
//! 走「Phase 1 Entry 解析 → Phase 2 去重 → 写冷单元 → 读冷单元重建 → 与源
//! canonical 比较」全链路，断言逐 entry canonical 相等、碰撞数为 0。
//!
//! 与 `head_payload`/`stages`/`aux` 的比较均走 canonical_eq（不做归一化，
//! AC1 边界要求：类型等价但不做文本归一）。

use std::collections::HashMap;
use std::path::Path;

use archiver::coldunit::reader::read_cold_unit;
use archiver::coldunit::writer::write_cold_unit;
use archiver::db::hot::{list_entry_ids, read_entry};
use archiver::ledger::SourceTier;
use archiver::model::Entry;
use archiver::verify::canonical_eq;
use rusqlite::Connection;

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

        let mut assembled_by_id: HashMap<String, _> = assembled
            .entries
            .into_iter()
            .map(|e| (e.entry_id.clone(), e))
            .collect();

        for source_entry in entries {
            let assembled_entry = assembled_by_id
                .remove(&source_entry.id)
                .unwrap_or_else(|| panic!("重建结果里找不到 entry {}", source_entry.id));

            assert!(
                canonical_eq(&assembled_entry.head_payload, &source_entry.head_payload),
                "entry {} 的 head_payload 重建后与源不 canonical 相等",
                source_entry.id
            );

            assert_eq!(
                assembled_entry.stages.len(),
                source_entry.stages.len(),
                "entry {} 的 stage 数量不一致",
                source_entry.id
            );

            let mut source_stage_map: HashMap<(String, i64), &serde_json::Value> = HashMap::new();
            for s in &source_entry.stages {
                source_stage_map.insert((s.stage.clone(), s.attempt_index), &s.payload);
            }
            for assembled_stage in &assembled_entry.stages {
                let key = (assembled_stage.stage.clone(), assembled_stage.attempt_index);
                let source_payload = source_stage_map
                    .get(&key)
                    .unwrap_or_else(|| panic!("源里找不到 stage {:?}（entry {}）", key, source_entry.id));
                assert!(
                    canonical_eq(&assembled_stage.payload, source_payload),
                    "entry {} stage {:?} 重建后与源不 canonical 相等",
                    source_entry.id,
                    key
                );
            }

            assert_eq!(
                assembled_entry.aux.len(),
                source_entry.aux.len(),
                "entry {} 的 aux facet 数量不一致",
                source_entry.id
            );
            let mut source_aux_map: HashMap<&str, &str> = HashMap::new();
            for aux in &source_entry.aux {
                source_aux_map.insert(&aux.source, &aux.text);
            }
            for assembled_aux in &assembled_entry.aux {
                let source_text = source_aux_map
                    .get(assembled_aux.source.as_str())
                    .unwrap_or_else(|| panic!("源里找不到 aux facet {}（entry {}）", assembled_aux.source, source_entry.id));
                assert_eq!(&assembled_aux.text.as_str(), source_text);
            }

            total_checked += 1;
        }
    }

    println!("coldunit 往返：已核对 {total_checked} 个 entry（跨 {} 个 session）", by_session.len());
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
            assert!(canonical_eq(&assembled_entry.head_payload, &source_entry.head_payload));
        }
    }
}
