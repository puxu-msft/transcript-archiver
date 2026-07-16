//! seal 读适配层历史 Embedded 布局测试。
//!
//! **关键背景（Phase 0/Phase 4 实测，plan.md §7 明确要求记录）**：
//! 现网 `archive-0001..0007.db`（老命名，kickoff 里假设的"v1 遗留格式
//! 真实实例"）实测其实**不是**上游 TS 代码定义的 `sealed_chunk`（100-entry
//! JSON 数组分块）格式——它们的表结构是 `sealed_meta` + `sealed_column
//! (name, blob)`（无独立 `idx` 列），与 `archive-t2-*.db` 属于同一个
//! "列式"家族，只是 `idx`/`vals` 内嵌在 blob 解压后的单个 JSON 对象里
//! （`seal_reader::ColumnLayout::Embedded`），而非独立 `idx` 列 +
//! NDJSON 流。现网**没有真正的 `sealed_chunk` 格式实例**。
//!
//! 仓库不再保存真实数据库。本文件运行时合成 Embedded 布局，真正的上游
//! v1 `sealed_chunk` fixture 则已经在
//!    `archiver::db::seal_reader::tests::v1_sealed_chunk_synthetic_fixture_reads_correctly`
//! 单元测试里覆盖。

use archiver::db::seal_reader::{read_all_sealed_entries, read_v2_entry_ids};
use rusqlite::Connection;

mod common;

fn open_ro(path: &std::path::Path) -> Connection {
    Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap_or_else(|e| panic!("打开 golden 文件失败 {}: {e}", path.display()))
}

#[test]
fn seal_reader_synthetic_embedded_layout_reads_all_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = common::create_embedded_idx_seal_fixture(dir.path(), "archive-0001.db");
    let conn = open_ro(&path);

    let entry_ids = read_v2_entry_ids(&conn, path.to_str().unwrap()).expect("读取 entryIds 失败");
    assert_eq!(entry_ids.len(), 3);

    let entries = read_all_sealed_entries(&conn, path.to_str().unwrap())
        .expect("读取全部 entry 失败（Embedded 布局分支）");
    assert_eq!(entries.len(), 3);
    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(entry.id, entry_ids[i]);
        assert!(!entry.id.is_empty());
    }
}

#[test]
fn seal_reader_synthetic_embedded_layout_preserves_session_id() {
    let dir = tempfile::tempdir().unwrap();
    let path = common::create_embedded_idx_seal_fixture(dir.path(), "archive-0001.db");
    let conn = open_ro(&path);
    let entries = read_all_sealed_entries(&conn, path.to_str().unwrap()).unwrap();
    assert_eq!(entries.len(), 3);
    for entry in &entries {
        assert_eq!(
            entry.session_id.as_deref(),
            Some(common::SYNTHETIC_SEAL_SESSION_ID),
            "Embedded 布局全部 entry 应属于合成 session"
        );
    }
}
