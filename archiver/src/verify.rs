//! 无损校验（Phase 1：最小版，只做两个 `serde_json::Value` 的 canonical
//! 比较；Phase 2 会升级为「冷单元重建 vs 源」的完整版本，Phase 3 再升级为
//! 删除前必过的强制闸门）。
//!
//! canonical 语义（对齐 spec G2）：
//! - object 键顺序不敏感（`serde_json::Value` 默认 `BTreeMap` 存储，天然
//!   如此）。
//! - array 顺序敏感（不做排序坍缩）。
//! - 数值类型等价但不做归一化（`1` 与 `1.0` 视为不同值，因为
//!   `serde_json::Number` 内部区分整数/浮点表示，`PartialEq` 会认为它们
//!   不相等——这正是 spec 要求的「不做归一化」）。
//! - 不做 Unicode 归一化（`String` 的 `PartialEq` 是逐字节比较，NFC/NFD
//!   两种形式不会被坍缩为相等）。

use serde_json::Value;

/// 两个 JSON 值是否 canonical 相等。
///
/// Phase 1 版本直接委托给 `serde_json::Value` 的 `PartialEq`——见模块级
/// 文档，这已经是 spec 要求的 canonical 语义，不需要额外手写比较逻辑。
pub fn canonical_eq(a: &Value, b: &Value) -> bool {
    a == b
}

/// 比较失败时给出一个粗粒度的可读描述，帮助定位第一处不一致（不做逐字段
/// diff——那是更完整校验器的职责，Phase 1 只需要在测试失败时人类能看懂
/// 大概哪里不对）。
pub fn describe_mismatch(a: &Value, b: &Value) -> String {
    if a == b {
        return "值相等，无 mismatch".to_string();
    }
    format!(
        "canonical 比较不相等:\n  左值: {}\n  右值: {}",
        truncate_for_display(a),
        truncate_for_display(b)
    )
}

fn truncate_for_display(v: &Value) -> String {
    let s = serde_json::to_string(v).unwrap_or_else(|_| "<序列化失败>".to_string());
    const MAX_LEN: usize = 500;
    if s.len() > MAX_LEN {
        format!("{}...(截断，总长 {} 字节)", &s[..MAX_LEN], s.len())
    } else {
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonical_eq_true_for_key_reordered_objects() {
        let a = json!({"a": 1, "b": 2});
        let b = json!({"b": 2, "a": 1});
        assert!(canonical_eq(&a, &b));
    }

    #[test]
    fn canonical_eq_false_for_reordered_arrays() {
        let a = json!([1, 2, 3]);
        let b = json!([3, 2, 1]);
        assert!(!canonical_eq(&a, &b));
    }

    #[test]
    fn canonical_eq_false_for_int_vs_float_type_difference() {
        let a = json!(1);
        let b = json!(1.0);
        assert!(!canonical_eq(&a, &b), "类型等价但不归一：1 与 1.0 应视为不同");
    }

    #[test]
    fn canonical_eq_false_for_unicode_nfc_vs_nfd() {
        // "é" 的 NFC 单字符形式 vs NFD 的 e + 组合重音符形式。
        let nfc = Value::String("\u{00e9}".to_string());
        let nfd = Value::String("e\u{0301}".to_string());
        assert!(
            !canonical_eq(&nfc, &nfd),
            "不做 Unicode 归一化：NFC 与 NFD 形式应保持各自原样、不互相坍缩"
        );
    }
}
