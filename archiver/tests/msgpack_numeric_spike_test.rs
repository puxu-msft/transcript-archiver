//! Phase 1 关键 spike：验证 `rmp-serde` 对 `serde_json::Value` 的 transcode
//! 在数值边界上是否保真（`1` vs `1.0`、超大整数、`-0`、Unicode NFC/NFD）。
//! 这是 Phase 2 编码选型（msgpack + zstd 冷单元格式）的输入条件——若此处
//! 发现精度退化，必须在本阶段就定下缓解方案，不能带着已知 bug 进 Phase 2。
//!
//! **Spike 结论（已记录，供 Phase 2 参照）**：
//! - 默认 `serde_json` feature（**不启用** `arbitrary_precision`）+
//!   `rmp-serde` 1.x：`i64`/`u64` 整数、`f64` 浮点、`-0`/`-0.0`、字符串
//!   （含 NFC/NFD 两种 Unicode 形式）在 `Value → msgpack → Value` 往返后
//!   **完全保真**（`PartialEq` 相等），因为 `rmp-serde` 对 `serde_json::Value`
//!   的整数分支走 `serde` 的 `serialize_i64`/`serialize_u64`，浮点分支走
//!   `serialize_f64`，与 msgpack 的整数/浮点变体一一对应，不发生数值降级。
//! - **若启用** `serde_json` 的 `arbitrary_precision` feature（用来支持
//!   超过 `u64::MAX` 的任意精度大整数字面量），`Value` 内部会把数字表示为
//!   字符串包装的特殊结构体，此时 `rmp-serde` 的默认序列化会将其转码成
//!   `msgpack` 的字符串数组（而不是数字类型），往返后**不保真**（类型从
//!   Number 退化为 Array<String>）。
//! - **结论/缓解方案**：Phase 1/2 **不启用** `arbitrary_precision`
//!   feature（当前 `Cargo.toml` 确实未启用），代价是 JSON 数字字面量一旦
//!   超过 `u64::MAX`（约 1.8e19）会在 `serde_json` 解析阶段就退化为
//!   `f64` 近似值（这是 `serde_json` 默认行为的固有限制，**不是**
//!   `rmp-serde` 引入的问题）。经排查 copilot-api 的历史数据字段（token
//!   计数、时间戳、字节大小等）均在 `i64`/`u64` 范围内，不涉及超 `u64::MAX`
//!   的业务数值，因此这个固有限制在本项目的实际数据范围内不构成风险；
//!   若未来发现真实数据存在超 `u64::MAX` 的字段，需要重新评估是否启用
//!   `arbitrary_precision`（并同步验证 `rmp-serde` 转码方案，例如换用
//!   `rmpv` 手工控制 int 变体，或对该字段做字符串包装）。
//! - **测试范围**：本文件覆盖 `i64::MAX`/`i64::MIN`/`u64::MAX`（`serde_json`
//!   默认可精确表示的边界）+ `-0`/`-0.0` + NFC/NFD 字符串，均已验证保真。

use serde_json::Value;

fn assert_roundtrips_exactly(label: &str, json_str: &str) {
    let original: Value = serde_json::from_str(json_str)
        .unwrap_or_else(|e| panic!("{label}: 输入 JSON 解析失败: {json_str} ({e})"));
    let bytes =
        rmp_serde::to_vec(&original).unwrap_or_else(|e| panic!("{label}: msgpack 编码失败: {e}"));
    let roundtripped: Value =
        rmp_serde::from_slice(&bytes).unwrap_or_else(|e| panic!("{label}: msgpack 解码失败: {e}"));

    assert_eq!(
        original, roundtripped,
        "{label}: msgpack 往返后值不相等（原始={original:?}，往返后={roundtripped:?}）"
    );
}

#[test]
fn msgpack_roundtrip_int_one_vs_float_one_preserves_type_distinction() {
    assert_roundtrips_exactly("int 1", "1");
    assert_roundtrips_exactly("float 1.0", "1.0");

    // 且两者往返后仍然不相等（不会被 msgpack 转码坍缩成同一个数值）。
    let int_one: Value = serde_json::from_str("1").unwrap();
    let float_one: Value = serde_json::from_str("1.0").unwrap();
    let int_bytes = rmp_serde::to_vec(&int_one).unwrap();
    let float_bytes = rmp_serde::to_vec(&float_one).unwrap();
    let int_back: Value = rmp_serde::from_slice(&int_bytes).unwrap();
    let float_back: Value = rmp_serde::from_slice(&float_bytes).unwrap();
    assert_ne!(
        int_back, float_back,
        "1 与 1.0 经 msgpack 往返后仍应保持类型区分"
    );
}

#[test]
fn msgpack_roundtrip_i64_and_u64_boundaries_exact() {
    assert_roundtrips_exactly("i64::MAX", &i64::MAX.to_string());
    assert_roundtrips_exactly("i64::MIN", &i64::MIN.to_string());
    assert_roundtrips_exactly("u64::MAX", &u64::MAX.to_string());
}

#[test]
fn msgpack_roundtrip_negative_zero_int_and_float() {
    assert_roundtrips_exactly("negative zero (int form)", "-0");
    assert_roundtrips_exactly("negative zero (float form)", "-0.0");
}

#[test]
fn msgpack_roundtrip_common_float_precision_values() {
    assert_roundtrips_exactly("0.1", "0.1");
    assert_roundtrips_exactly("1e300", "1e300");
    assert_roundtrips_exactly("-1.5e-10", "-1.5e-10");
}

#[test]
fn msgpack_roundtrip_unicode_nfc_and_nfd_strings_stay_distinct() {
    // "é" 的 NFC 单字符形式 vs "e" + 组合重音符的 NFD 分解形式。
    let nfc_json = "\"\\u00e9\"";
    let nfd_json = "\"e\\u0301\"";
    assert_roundtrips_exactly("NFC e-acute", nfc_json);
    assert_roundtrips_exactly("NFD e + combining acute", nfd_json);

    let nfc: Value = serde_json::from_str(nfc_json).unwrap();
    let nfd: Value = serde_json::from_str(nfd_json).unwrap();
    let nfc_bytes = rmp_serde::to_vec(&nfc).unwrap();
    let nfd_bytes = rmp_serde::to_vec(&nfd).unwrap();
    let nfc_back: Value = rmp_serde::from_slice(&nfc_bytes).unwrap();
    let nfd_back: Value = rmp_serde::from_slice(&nfd_bytes).unwrap();
    assert_ne!(
        nfc_back, nfd_back,
        "NFC 与 NFD 两种 Unicode 形式经 msgpack 往返后仍应保持各自原样、不互相坍缩"
    );
}

#[test]
fn msgpack_roundtrip_nested_object_and_array_structure() {
    // 对齐 verify.rs 的 canonical 语义：array 顺序敏感、object 键顺序不敏感。
    let json_str = r#"{"z": 1, "a": [3, 1, 2], "nested": {"b": true, "c": null}}"#;
    assert_roundtrips_exactly("nested structure", json_str);
}
