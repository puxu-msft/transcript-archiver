//! seal 读适配层「v1」golden 测试。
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
//! 因此本文件分两部分：
//! 1. 对真实 `archive-0001..0007.db`（Embedded 布局）跑读取，验证
//!    `ColumnLayout::Embedded` 分支在真实数据上正确工作（这是现网确实
//!    存在的格式，即使它不是「教科书 v1」）。
//! 2. 对人工合成的 `sealed_chunk`（真正的上游 v1 100-entry chunk 格式）
//!    fixture 跑读取——这部分覆盖已经在
//!    `archiver::db::seal_reader::tests::v1_sealed_chunk_synthetic_fixture_reads_correctly`
//!    单元测试里做了（该测试与本集成测试共享同一套断言精神，此处不
//!    重复，仅在此文件顶部注释说明分工，避免误以为遗漏）。

use archiver::db::seal_reader::{read_all_sealed_entries, read_v2_entry_ids};
use rusqlite::Connection;

fn open_ro(path: &std::path::Path) -> Connection {
    Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap_or_else(|e| panic!("打开 golden 文件失败 {}: {e}", path.display()))
}

/// 现网真实 `archive-000N.db` 文件列表 + 预期 entry 数（`sealed_meta.count`，
/// Phase 0/4 已核实）。
fn embedded_v1_golden_files() -> Vec<(&'static str, usize)> {
    vec![
        ("archive-0001.db", 27),
        ("archive-0002.db", 55),
        ("archive-0003.db", 125),
        ("archive-0004.db", 15),
        ("archive-0005.db", 161),
        ("archive-0006.db", 40),
        ("archive-0007.db", 74),
    ]
}

#[test]
fn seal_reader_real_archive_000n_files_read_via_embedded_layout() {
    for (filename, expected_count) in embedded_v1_golden_files() {
        let path = std::path::Path::new("tests/golden").join(filename);
        assert!(path.exists(), "golden 文件缺失: {}", path.display());
        let conn = open_ro(&path);

        let entry_ids =
            read_v2_entry_ids(&conn, path.to_str().unwrap()).expect("读取 entryIds 失败");
        assert_eq!(
            entry_ids.len(),
            expected_count,
            "文件 {filename} 的 entryIds 长度应与 sealed_meta.count 一致"
        );

        let entries = read_all_sealed_entries(&conn, path.to_str().unwrap())
            .expect("读取全部 entry 失败（Embedded 布局分支）");
        assert_eq!(entries.len(), expected_count);
        for (i, entry) in entries.iter().enumerate() {
            assert_eq!(entry.id, entry_ids[i]);
            assert!(!entry.id.is_empty());
        }
    }
}

#[test]
fn seal_reader_real_archive_0001_spot_check_known_session_id() {
    // 人工核实值：archive-0001.db 全部 27 个 entry 都属于同一个
    // session_id = 335b01ec-4700-4b7e-a994-c4ecdcc8a7dc（Phase 4 用
    // Python 脚本核实）。
    let path = std::path::Path::new("tests/golden/archive-0001.db");
    let conn = open_ro(path);
    let entries = read_all_sealed_entries(&conn, path.to_str().unwrap()).unwrap();
    assert_eq!(entries.len(), 27);
    for entry in &entries {
        assert_eq!(
            entry.session_id.as_deref(),
            Some("335b01ec-4700-4b7e-a994-c4ecdcc8a7dc"),
            "archive-0001.db 全部 entry 应属于同一 session（人工核实值）"
        );
    }
}
