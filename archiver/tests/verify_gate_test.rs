//! FR4 强制校验闸门集成测试：人为构造一个「验证会失败」的场景（篡改冷
//! 单元内容），断言：校验失败 → 不删除源 → 返回明确错误（不是静默跳过）。

use std::path::Path;

use archiver::coldunit::writer::write_cold_unit;
use archiver::db::hot::{list_entry_ids, read_entry};
use archiver::delete::{DeleteError, delete_session};
use archiver::ledger::SourceTier;
use rusqlite::Connection;

fn fixture_conn(name: &str) -> Connection {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name);
    Connection::open(&path).expect("open fixture")
}

/// 复制 fixture 到临时目录（危险操作红线：所有会被写/删的库只对拷贝跑）。
fn copy_fixture_to_tempdir(fixture_name: &str, dir: &Path) -> std::path::PathBuf {
    let src = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(fixture_name);
    let dst = dir.join(fixture_name);
    std::fs::copy(&src, &dst).unwrap();
    dst
}

#[test]
fn verify_gate_rejects_tampered_cold_unit_and_source_stays_intact() {
    let dir = tempfile::tempdir().unwrap();
    let hot_copy_path = copy_fixture_to_tempdir("hot_small.db", dir.path());

    // 挑 fixture 里的第一个 session，写一个正常的冷单元。
    let read_conn = fixture_conn("hot_small.db");
    let ids = list_entry_ids(&read_conn).unwrap();
    let first_entry = read_entry(&read_conn, &ids[0]).unwrap();
    let session_id = first_entry.session_id.clone().unwrap();

    let session_entries: Vec<_> = ids
        .iter()
        .map(|id| read_entry(&read_conn, id).unwrap())
        .filter(|e| e.session_id.as_deref() == Some(session_id.as_str()))
        .collect();
    drop(read_conn);

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(
        &cold_path,
        &session_id,
        session_entries.into_iter(),
        SourceTier::Hot,
    )
    .unwrap();

    // 篡改冷单元：直接改写某个 object_block 的 zstd_blob 字节，破坏其
    // 可解压性/内容一致性——不管后续解压成功与否，篡改后的字节几乎不可能
    // 恰好重建出与源 canonical 相等的内容。
    {
        let cold_conn = Connection::open(&cold_path).unwrap();
        let block_id: i64 = cold_conn
            .query_row("SELECT block_id FROM object_block LIMIT 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        cold_conn
            .execute(
                "UPDATE object_block SET zstd_blob = x'ffffffffffffffffff' WHERE block_id = ?1",
                [block_id],
            )
            .unwrap();
    }

    let write_conn = Connection::open(&hot_copy_path).unwrap();
    let result = delete_session(&write_conn, &cold_path, &session_id, true);

    assert!(
        matches!(result, Err(DeleteError::VerifyFailed(_))),
        "篡改后的冷单元必须在强制校验阶段就失败，得到明确的 VerifyFailed 错误，实际: {result:?}"
    );

    // 断言源数据（entries_v2 对应行）仍然存在，未被删除。
    let remaining: i64 = write_conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = ?1",
            [&session_id],
            |row| row.get(0),
        )
        .unwrap();
    assert!(remaining > 0, "校验失败时源数据必须原样保留，不能被删除");
}
