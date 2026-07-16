//! **AC6 完整性校验命令**回归测试（终审复核 item 3）：
//! `verify::verify_cold_unit_integrity`/CLI `verify-integrity` 子命令。
//!
//! 覆盖：
//! 1. 正常写出的冷单元应通过完整性校验。
//! 2. 人为损坏一个 `object_block` 的 zstd 字节 → 报
//!    `ObjectBlockDecompress`。
//! 3. 人为篡改一个 `object_index` 记录的 `hash` 列（模拟内容被替换但
//!    hash 未同步更新的损坏场景）→ 报 `ObjectHashMismatch`（这是 AC6
//!    "能检出人为损坏"的核心手段：sha256 内容寻址天然提供的完整性
//!    校验能力）。
//! 4. 人为把 `object_index` 的 `length` 改大到越界 → 报
//!    `ObjectSliceOutOfRange`。

use std::path::Path;

use archiver::coldunit::writer::write_cold_unit;
use archiver::ledger::SourceTier;
use archiver::model::{AuxFacet, Entry, StagePayload};
use archiver::verify::{IntegrityError, verify_cold_unit_integrity};
use rusqlite::Connection;
use serde_json::json;

fn make_synthetic_entries(session_id: &str) -> Vec<Entry> {
    (0..3)
        .map(|i| Entry {
            id: format!("e{i}"),
            session_id: Some(session_id.to_string()),
            scalars: serde_json::Map::new(),
            head_payload: json!({"idx": i}),
            stages: vec![StagePayload {
                stage: "client_request".to_string(),
                attempt_index: -1,
                payload: json!({"messages": [{"role": "user", "content": format!("hello {i}")}]}),
            }],
            aux: vec![AuxFacet {
                source: "req-headers".to_string(),
                text: format!("X-Req: {i}"),
            }],
        })
        .collect()
}

#[test]
fn verify_cold_unit_integrity_passes_for_freshly_written_unit() {
    let dir = tempfile::tempdir().unwrap();
    let cold_path = dir.path().join("cold.db");
    let entries = make_synthetic_entries("sess-integrity-ok");
    write_cold_unit(&cold_path, "sess-integrity-ok", entries, SourceTier::Hot).unwrap();

    let report = verify_cold_unit_integrity(&cold_path).unwrap();
    assert!(report.object_block_count >= 1);
    assert!(report.object_index_count >= 1);
}

#[test]
fn verify_cold_unit_integrity_detects_corrupted_object_block() {
    let dir = tempfile::tempdir().unwrap();
    let cold_path = dir.path().join("cold.db");
    let entries = make_synthetic_entries("sess-integrity-corrupt-block");
    write_cold_unit(&cold_path, "sess-integrity-corrupt-block", entries, SourceTier::Hot).unwrap();

    // 人为损坏一个 object_block 的 zstd 字节（截断+改写，破坏 zstd 帧）。
    {
        let conn = Connection::open(&cold_path).unwrap();
        let block_id: i64 = conn.query_row("SELECT block_id FROM object_block LIMIT 1", [], |row| row.get(0)).unwrap();
        conn.execute(
            "UPDATE object_block SET zstd_blob = x'00010203' WHERE block_id = ?1",
            [block_id],
        )
        .unwrap();
    }

    let result = verify_cold_unit_integrity(&cold_path);
    assert!(
        matches!(result, Err(IntegrityError::ObjectBlockDecompress { .. })),
        "损坏的 object_block 应报 ObjectBlockDecompress，实际: {result:?}"
    );
}

#[test]
fn verify_cold_unit_integrity_detects_hash_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let cold_path = dir.path().join("cold.db");
    let entries = make_synthetic_entries("sess-integrity-hash-mismatch");
    write_cold_unit(&cold_path, "sess-integrity-hash-mismatch", entries, SourceTier::Hot).unwrap();

    // 篡改一条 object_index 记录的 hash 列（内容被替换但 hash 未同步
    // 更新的损坏场景——sha256 内容寻址应能检出这类不一致）。
    {
        let conn = Connection::open(&cold_path).unwrap();
        let obj_id: i64 = conn.query_row("SELECT obj_id FROM object_index LIMIT 1", [], |row| row.get(0)).unwrap();
        let fake_hash = vec![0xffu8; 32];
        conn.execute(
            "UPDATE object_index SET hash = ?1 WHERE obj_id = ?2",
            rusqlite::params![fake_hash, obj_id],
        )
        .unwrap();
    }

    let result = verify_cold_unit_integrity(&cold_path);
    assert!(
        matches!(result, Err(IntegrityError::ObjectHashMismatch { .. })),
        "hash 被篡改应报 ObjectHashMismatch，实际: {result:?}"
    );
}

#[test]
fn verify_cold_unit_integrity_detects_out_of_range_slice() {
    let dir = tempfile::tempdir().unwrap();
    let cold_path = dir.path().join("cold.db");
    let entries = make_synthetic_entries("sess-integrity-oob");
    write_cold_unit(&cold_path, "sess-integrity-oob", entries, SourceTier::Hot).unwrap();

    // 把某条 object_index 的 length 改到远超该 block 解压后的实际长度。
    {
        let conn = Connection::open(&cold_path).unwrap();
        let obj_id: i64 = conn.query_row("SELECT obj_id FROM object_index LIMIT 1", [], |row| row.get(0)).unwrap();
        conn.execute(
            "UPDATE object_index SET length = 999999999 WHERE obj_id = ?1",
            [obj_id],
        )
        .unwrap();
    }

    let result = verify_cold_unit_integrity(&cold_path);
    assert!(
        matches!(result, Err(IntegrityError::ObjectSliceOutOfRange { .. })),
        "越界切片应报 ObjectSliceOutOfRange，实际: {result:?}"
    );
}

#[test]
fn cli_verify_integrity_subcommand_reports_pass_and_failure() {
    // 端到端验证 CLI 子命令本身（`archiver::cli::run_verify_integrity`）
    // 而不仅仅是内部函数。
    let dir = tempfile::tempdir().unwrap();
    let cold_path = dir.path().join("cold.db");
    let entries = make_synthetic_entries("sess-cli-integrity");
    write_cold_unit(&cold_path, "sess-cli-integrity", entries, SourceTier::Hot).unwrap();

    let ok_report = archiver::cli::run_verify_integrity(&cold_path).unwrap();
    assert!(ok_report.object_index_count >= 1);

    let missing_path = Path::new("/no/such/cold_unit.db");
    let err_result = archiver::cli::run_verify_integrity(missing_path);
    assert!(err_result.is_err(), "不存在的冷单元文件应报错而非 panic");
}
