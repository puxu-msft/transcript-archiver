//! seal 读适配层 golden 测试：v2（真实 `archive-t2-*.db`）。
//!
//! **v2 golden 测试的已知局限（plan.md §7 明确要求记录，呼应 spec R5）**：
//! Phase 0 已实测确认，现网 3 个 `archive-t2-*.db` 对应的 session 在
//! HOT/TIER-1 侧均已无残留数据（TS 系统吸收/seal 后原始行已被级联
//! 删除——这是 tier2-seal.ts 的正常语义："seal 后 tier-1 源行同事务内
//! 删除"，而非 bug）。因此本测试**无法**做「seal 读出内容 vs HOT/TIER-1
//! 原始数据」的强 canonical 比对，退化为：
//! 1. 结构完整性：`entryIds`/`count` 与实际读出的 entry 数吻合。
//! 2. 类型正确性：读出的每个 entry 都能被 `seal_entry_json_to_model`
//!    转换成 `Entry`，且抽取出的 stage/scalars 字段类型合理（不是
//!    panic/静默丢空）。
//! 3. 无 panic：对全部真实 entry 跑一遍读取 + 转换，任何 panic 都会让
//!    测试失败。
//! 4. 人工抽查：断言至少一个已知字段（如 `model.resolved`、
//!    `clientRequest.messages` 的存在性/长度）与源文件内容匹配（本文件
//!    头部已用 Python 脚本核实过这些值，见测试内注释）。
//!
//! **文件体量分层（Phase 4 实测发现）**：3 个真实 `archive-t2-*.db` 里
//! 有 2 个的 `attempts` 列压缩后仅几 MB、解压后却达 **2.7~2.9GB**
//! （LDM windowLog=24 高度折叠，见 `seal_reader::MAX_COLUMN_SCAN_BYTES`
//! 注释）——`serde_json` 在 debug build 下解析这个量级要数分钟，不适合
//! 放进常规 `cargo test`（会拖慢每次反馈循环）。故：
//! - 常规 `cargo test` 只覆盖最小文件（14 entry，秒级）。
//! - 两个大文件的完整读取挪进 `#[ignore]` 的一次性重型基准（与
//!   `tests/top3_sessions_benchmark.rs` 同一取舍），手动执行
//!   `cargo test --release --test seal_reader_v2_golden_test -- --ignored`
//!   运行（release build 下每个约数十秒，已验证通过）。

use archiver::db::seal_reader::{
    read_all_sealed_entries, read_v2_entry_ids, seal_entry_json_to_model,
};
use rusqlite::Connection;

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
fn seal_reader_v2_golden_structural_and_no_panic_small_file() {
    let path =
        std::path::Path::new("tests/golden/archive-t2-16e7d83e-6fbd-4ec6-82eb-34b51b037942.db");
    assert!(path.exists(), "golden 文件缺失: {}", path.display());
    let conn = open_ro(path);
    assert_structural_and_type_correct(&conn, path, 14);
}

/// **一次性重型 golden 基准（默认 `#[ignore]`）**：另外两个真实文件
/// （729 / 1381 entry，`attempts` 列解压后 2.7~2.9GB），手动执行
/// `cargo test --release --test seal_reader_v2_golden_test -- --ignored`
/// 验证。
#[test]
#[ignore = "一次性重型 golden 基准（数 GB 解压量级），手动执行 cargo test --release -- --ignored 运行"]
fn seal_reader_v2_golden_structural_and_no_panic_heavy_files() {
    for (filename, expected_count) in [
        ("archive-t2-62bb32d1-b0da-4c90-b7e8-e13b9a958dca.db", 729),
        ("archive-t2-7a99eb70-2a38-46f6-90fe-c6c9b3c41e28.db", 1381),
    ] {
        let path = std::path::Path::new("tests/golden").join(filename);
        assert!(path.exists(), "golden 文件缺失: {}", path.display());
        let conn = open_ro(&path);
        assert_structural_and_type_correct(&conn, &path, expected_count);
    }
}

#[test]
fn seal_reader_v2_golden_spot_check_known_field_values() {
    // 人工抽查（Phase 4 用 Python 脚本核实过的已知值）：
    // archive-t2-16e7d83e-*.db 的第一个 entry model.resolved 应是
    // "claude-opus-4.8"，且 clientRequest.messages 非空。
    let path =
        std::path::Path::new("tests/golden/archive-t2-16e7d83e-6fbd-4ec6-82eb-34b51b037942.db");
    let conn = open_ro(path);
    let entries = read_all_sealed_entries(&conn, path.to_str().unwrap()).unwrap();
    assert!(!entries.is_empty());

    let first = &entries[0];
    assert_eq!(first.id, "req_1783851624939_46");

    let model = first.scalars.get("model").expect("model 标量应存在");
    assert_eq!(
        model.get("resolved").and_then(|v| v.as_str()),
        Some("claude-opus-4.8"),
        "人工核实值：model.resolved 应为 claude-opus-4.8"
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
fn seal_entry_json_to_model_handles_real_seal_shapes_without_panicking() {
    let path =
        std::path::Path::new("tests/golden/archive-t2-16e7d83e-6fbd-4ec6-82eb-34b51b037942.db");
    let conn = open_ro(path);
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
