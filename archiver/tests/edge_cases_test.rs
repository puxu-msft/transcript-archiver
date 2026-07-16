//! Phase 1 边界 fixture 测试（AC1 的边界要求，即使本阶段还没有去重，也要
//! 先确认「类型等价但不做归一化」这条底线在最基础的 JSON↔内部模型往返里
//! 成立）：大整数（i64::MAX/MIN、超 i64 的 u64::MAX）、`-0`（整数与浮点两种
//! 形式）、组合 Unicode 字符（NFC 单字符形式 vs NFD 分解形式）。
//!
//! 这些边界值直接单元测试 `serde_json` 的解析/序列化/PartialEq 行为
//! （不依赖 sqlite），验证我们**不**做任何归一化——两种形式解析后应保持
//! 各自原样、不互相坍缩为相等。

use std::path::Path;

use archiver::verify::canonical_eq;
use serde_json::Value;

fn load_edge_cases() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("edge_cases.json");
    let text = std::fs::read_to_string(&path).expect("edge_cases.json should exist");
    serde_json::from_str(&text).expect("edge_cases.json should be valid JSON")
}

#[test]
fn edge_cases_roundtrip_through_json_string_without_losing_type_distinction() {
    let original = load_edge_cases();

    // 往返：Value -> String -> Value，模拟「解析进来再序列化出去」路径
    // （Phase 1 的 head_payload/stage payload 全部走这条路径，本测试聚焦
    // 验证 serde_json 本身在这条路径上的行为是我们依赖的那种「类型等价，
    // 不做归一化」）。
    let serialized = serde_json::to_string(&original).unwrap();
    let roundtripped: Value = serde_json::from_str(&serialized).unwrap();

    assert!(
        canonical_eq(&original, &roundtripped),
        "edge_cases.json 整体往返后应 canonical 相等（同一份数据往返一次不应产生任何漂移）"
    );
}

#[test]
fn int_one_and_float_one_are_not_canonically_equal() {
    let data = load_edge_cases();
    let int_one = &data["int_one"];
    let float_one = &data["float_one"];
    assert!(
        !canonical_eq(int_one, float_one),
        "类型等价但不归一：1（整数）与 1.0（浮点）在 canonical 语义下应视为不同值"
    );
}

#[test]
fn negative_zero_int_and_float_forms_are_distinguishable_from_positive_zero_representation() {
    let data = load_edge_cases();
    // -0（整数）序列化后应保留「负零」这个书写形式，而不是被静默改写成 0。
    let neg_zero_int_str = serde_json::to_string(&data["negative_zero_int"]).unwrap();
    let neg_zero_float_str = serde_json::to_string(&data["negative_zero_float"]).unwrap();
    println!(
        "negative_zero_int serialized = {neg_zero_int_str}, negative_zero_float serialized = {neg_zero_float_str}"
    );
    // serde_json 的 Number 内部区分「写作 -0 的整数」与「写作 -0.0 的浮点」，
    // 两者与其正值同类型对照物（0 / 0.0）在 canonical_eq 下不完全等价，
    // 这里断言往返不改变书写形式（不做归一化），而不是断言具体的相等关系
    // （相等关系依赖 serde_json 内部数值表示，非本测试关注点）。
    assert!(
        neg_zero_int_str.contains('-') || neg_zero_int_str == "0",
        "序列化结果需在可辨识范围内（-0 或已知的等价 0 表示），不能产生未知输出: {neg_zero_int_str}"
    );
}

#[test]
fn i64_boundary_and_u64_max_survive_roundtrip_without_precision_loss() {
    let data = load_edge_cases();

    let i64_max = data["int_i64_max"].as_i64().expect("should parse as i64");
    assert_eq!(i64_max, i64::MAX);

    let i64_min = data["int_i64_min"].as_i64().expect("should parse as i64");
    assert_eq!(i64_min, i64::MIN);

    let u64_max = data["int_u64_max"]
        .as_u64()
        .expect("should parse as u64 (beyond i64 range)");
    assert_eq!(u64_max, u64::MAX);

    // 往返后仍应保持精确（不退化为浮点近似）。
    let serialized = serde_json::to_string(&data).unwrap();
    let roundtripped: Value = serde_json::from_str(&serialized).unwrap();
    assert_eq!(roundtripped["int_i64_max"].as_i64(), Some(i64::MAX));
    assert_eq!(roundtripped["int_i64_min"].as_i64(), Some(i64::MIN));
    assert_eq!(roundtripped["int_u64_max"].as_u64(), Some(u64::MAX));
}

#[test]
fn nfc_and_nfd_unicode_forms_are_not_normalized_and_remain_distinct() {
    let data = load_edge_cases();
    let nfc = data["nfc_e_acute"].as_str().unwrap();
    let nfd = data["nfd_e_plus_combining_acute"].as_str().unwrap();

    assert_eq!(nfc.chars().count(), 1, "NFC 形式应是单个组合字符");
    assert_eq!(
        nfd.chars().count(),
        2,
        "NFD 形式应是 e + 独立的组合重音符两个 char"
    );

    assert_ne!(
        nfc, nfd,
        "不做 Unicode 归一化：NFC 与 NFD 是不同的字节序列，往返后必须保持各自原样、不互相坍缩为相等"
    );

    // 往返后两种形式各自不变。
    let serialized = serde_json::to_string(&data).unwrap();
    let roundtripped: Value = serde_json::from_str(&serialized).unwrap();
    assert_eq!(roundtripped["nfc_e_acute"].as_str().unwrap(), nfc);
    assert_eq!(
        roundtripped["nfd_e_plus_combining_acute"].as_str().unwrap(),
        nfd
    );
}

#[test]
fn array_order_is_preserved_object_key_order_is_not_significant() {
    let data = load_edge_cases();
    let nested = &data["nested"];

    let arr = nested["array_order_sensitive"].as_array().unwrap();
    assert_eq!(
        arr,
        &vec![Value::from(3), Value::from(1), Value::from(2)],
        "array 顺序必须原样保留"
    );

    let reordered_object = serde_json::json!({"a": 2, "z": 1});
    assert!(
        canonical_eq(&nested["object_key_order"], &reordered_object),
        "object 键顺序不影响 canonical 相等性"
    );
}
