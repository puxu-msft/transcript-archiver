//! JSON canonical 化。
//!
//! Phase 1 阶段只做 canonicalize：`serde_json::Value` 默认用 `BTreeMap`
//! 存对象键（天然「key 排序」），其 `PartialEq` 天然是「array 顺序敏感、
//! object 顺序不敏感」的比较——这正好对应 spec 的 canonical 语义（G2：
//! 允许 key 重排等价，但不允许 array 顺序坍缩），因此本阶段**不需要**手写
//! canon() 函数，直接复用 `Value::eq` 即可（见 `verify.rs`）。
//!
//! 易失标记（`cache_control`/`ephemeral`）剥离是 Phase 2 的职责（FR2 要点，
//! 需要先有去重核才谈得上「从哈希中剥离」），本文件当前只是这份说明的落脚
//! 点，占位对齐 plan.md 的目录结构，避免 Phase 2 需要新增文件时改变模块
//! 路径。

/// 目前无需要导出的函数——canonical 比较直接用 `serde_json::Value::eq`，
/// 见 `crate::verify::canonical_eq`。占位保留模块，供 Phase 2 补齐易失标记
/// 剥离逻辑。
#[cfg(test)]
mod tests {
    use serde_json::json;

    #[test]
    fn serde_json_value_eq_is_key_order_insensitive_but_array_order_sensitive() {
        let a = json!({"x": 1, "y": 2});
        let b = json!({"y": 2, "x": 1});
        assert_eq!(a, b, "object 键重排应视为相等（canonical 语义）");

        let c = json!([1, 2, 3]);
        let d = json!([3, 2, 1]);
        assert_ne!(c, d, "array 顺序不同应视为不相等（保序语义）");
    }
}
