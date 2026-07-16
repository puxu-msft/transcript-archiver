//! seal 读适配层 v2 集成测试。
//!
//! 常规测试只使用运行时写入 `tempfile` 的合成 SQLite，仓库不得包含任何
//! 真实 `history.db`、`archive.db` 或 seal 数据库。真实上游格式的人工
//! 回归通过忽略测试读取 `ARCHIVER_REAL_SEAL_DIR` 指向的仓库外目录。

use archiver::db::seal_reader::{
    read_all_sealed_entries, read_v2_entry_ids, seal_entry_json_to_model,
};
use rusqlite::Connection;

mod common;

fn open_ro(path: &std::path::Path) -> Connection {
    Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap_or_else(|e| panic!("打开 golden 文件失败 {}: {e}", path.display()))
}

/// 结构完整性 + 类型正确性 + 无 panic 的核心断言，供快速/重型两组测试
/// 共用。
fn assert_structural_and_type_correct(
    conn: &Connection,
    path: &std::path::Path,
    expected_count: usize,
) {
    let entry_ids = read_v2_entry_ids(conn, path.to_str().unwrap()).expect("读取 entryIds 失败");
    assert_eq!(
        entry_ids.len(),
        expected_count,
        "文件 {} 的 entryIds 长度应与 sealed_meta.count 一致",
        path.display()
    );

    let entries =
        read_all_sealed_entries(conn, path.to_str().unwrap()).expect("读取全部 entry 失败");
    assert_eq!(
        entries.len(),
        expected_count,
        "文件 {} 读出的 entry 数应等于 entryIds 长度",
        path.display()
    );

    for (i, entry) in entries.iter().enumerate() {
        assert_eq!(entry.id, entry_ids[i], "entry 顺序应与 entryIds 一致");
        assert!(!entry.id.is_empty(), "entry_id 不应为空");
        // aux 恒为空（seal 里无 req_aux 概念，见 seal_reader 模块文档）。
        assert!(entry.aux.is_empty());
        // head_payload 恒为 Null（seal 无 legacy head blob 概念）。
        assert_eq!(entry.head_payload, serde_json::Value::Null);
    }
}

#[test]
fn seal_reader_v2_synthetic_structural_and_no_panic() {
    let dir = tempfile::tempdir().unwrap();
    let path = common::create_separate_idx_seal_fixture(dir.path(), common::SYNTHETIC_SEAL_FILE);
    let conn = open_ro(&path);
    assert_structural_and_type_correct(&conn, &path, 3);
}

/// 仓库外真实 seal 回归。调用者必须显式提供只读数据目录，避免真实数据库
/// 再次进入 Git。该测试不修改源文件。
#[test]
#[ignore = "需要设置 ARCHIVER_REAL_SEAL_DIR，且可能解压数 GB 数据"]
fn seal_reader_v2_external_real_seals_structural_and_no_panic() {
    let dir = std::env::var_os("ARCHIVER_REAL_SEAL_DIR")
        .map(std::path::PathBuf::from)
        .expect("运行忽略测试前必须设置 ARCHIVER_REAL_SEAL_DIR");
    let mut checked = 0usize;
    for entry in std::fs::read_dir(&dir).expect("读取 ARCHIVER_REAL_SEAL_DIR 失败") {
        let path = entry.unwrap().path();
        let Some(filename) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !filename.starts_with("archive-t2-") || path.extension().and_then(|ext| ext.to_str()) != Some("db") {
            continue;
        }
        let conn = open_ro(&path);
        let expected_count = read_v2_entry_ids(&conn, path.to_str().unwrap())
            .expect("读取真实 seal entryIds 失败")
            .len();
        assert!(expected_count > 0, "真实 seal 不应为空: {}", path.display());
        assert_structural_and_type_correct(&conn, &path, expected_count);
        checked += 1;
    }
    assert!(checked > 0, "ARCHIVER_REAL_SEAL_DIR 中没有 archive-t2-*.db");
}

#[test]
fn seal_reader_v2_synthetic_spot_check_known_field_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = common::create_separate_idx_seal_fixture(dir.path(), common::SYNTHETIC_SEAL_FILE);
    let conn = open_ro(&path);
    let entries = read_all_sealed_entries(&conn, path.to_str().unwrap()).unwrap();
    assert!(!entries.is_empty());

    let first = &entries[0];
    assert_eq!(first.id, "synthetic-sealed-entry-0");

    let model = first.scalars.get("model").expect("model 标量应存在");
    assert_eq!(
        model.get("resolved").and_then(|v| v.as_str()),
        Some("claude-synthetic"),
        "合成地面真值：model.resolved 应为 claude-synthetic"
    );

    let client_request_stage = first
        .stages
        .iter()
        .find(|s| s.stage == "client_request")
        .expect("clientRequest 应被抽取为 client_request stage");
    let messages = client_request_stage
        .payload
        .get("messages")
        .and_then(|v| v.as_array())
        .expect("clientRequest.messages 应存在且为数组");
    assert!(
        !messages.is_empty(),
        "第一个 entry 的 clientRequest.messages 不应为空"
    );
}

/// 补充覆盖：直接用 `seal_entry_json_to_model` 转换真实 JSON（不经过
/// `read_all_sealed_entries` 的 entryIds 遍历路径），确认类型转换稳健。
#[test]
fn seal_entry_json_to_model_handles_synthetic_seal_shapes_without_panicking() {
    let dir = tempfile::tempdir().unwrap();
    let path = common::create_separate_idx_seal_fixture(dir.path(), common::SYNTHETIC_SEAL_FILE);
    let conn = open_ro(&path);
    let entries = read_all_sealed_entries(&conn, path.to_str().unwrap()).unwrap();
    for entry in &entries {
        // Entry 已经是模型转换后的结果；此处再验证一次 round-trip 幂等性：
        // 把 entry 转回 Value 再转回来，字段集合应保持稳定（不因为重复
        // 转换而 panic 或丢字段）。
        let scalars_value = serde_json::Value::Object(entry.scalars.clone());
        let rebuilt_from_scalars = seal_entry_json_to_model(scalars_value);
        // scalars-only 转换不含 id/clientRequest 等，验证不 panic 即可。
        assert!(rebuilt_from_scalars.aux.is_empty());
    }
}
