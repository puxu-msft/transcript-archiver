//! 去重核：sha256 内容寻址哈希 + 完整字节比对判等。
//!
//! NFR1（无损）要求「去重判等 sha256 + 完整字节比对」，杜绝碰撞误去重
//! ——sha256 的碰撞概率极低但非零，PoC 实测碰撞 0，本实现仍然为哈希碰撞
//! 场景保留完整字节比对的分支，绝不假设「哈希相同即内容相同」。
//!
//! 哈希输入是**去重单元的 canonical msgpack 编码**（`canon_msgpack`
//! 的 Rust 版本，见 [`canonical_msgpack`]）：对象键排序、array 顺序保留，
//! 与 `exp/analyze.py::canon_msgpack` 同一口径——这样两个 JSON 树只要
//! canonical 相等（G2 语义）就会产生完全相同的哈希输入字节，从而被判定
//! 为同一去重单元；顺序不同的对象键不会被误判为不同单元。

use serde_json::Value;
use sha2::{Digest, Sha256};

/// 一个去重单元的哈希类型：sha256 摘要（32 字节）。
pub type ContentHash = [u8; 32];

/// 把 `serde_json::Value` 递归 canonical 化（object 键排序，array 顺序
/// 保留）后编码为 msgpack 字节。
///
/// 直接编码 `Value`（其 `Serialize` 实现对 object 使用内部 `BTreeMap`/
/// 有序 `Map`，已经是 key 排序——`serde_json::Value` 默认 feature 下就是
/// `BTreeMap` 实现，天然 canonical），因此这里**不需要**像
/// `analyze.py::canon()` 那样手写一次递归重排——序列化时天然有序。
pub fn canonical_msgpack(value: &Value) -> Vec<u8> {
    rmp_serde::to_vec(value)
        .expect("serde_json::Value 序列化到 msgpack 不应失败（无自定义 Serialize impl，无 IO）")
}

/// 计算一个去重单元（已 canonical 化的 msgpack 字节）的 sha256 摘要。
pub fn content_hash(canonical_bytes: &[u8]) -> ContentHash {
    let mut hasher = Sha256::new();
    hasher.update(canonical_bytes);
    let digest = hasher.finalize();
    digest.into()
}

/// 判等结果：命中同一 hash 桶时，是否字节完全相同。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketMatch {
    /// 桶内已有对象与新对象字节完全相同——真正的去重命中。
    Identical,
    /// 桶内已有对象与新对象哈希相同但字节不同——sha256 碰撞（理论存在，
    /// 实测极罕见），必须分桶存为不同对象，不能静默合并（NFR1）。
    Collision,
}

/// 比较两段候选相同哈希的字节，判定是命中还是碰撞。
///
/// 之所以单独抽出这个函数（而不是让调用方直接 `==` 比较），是为了让
/// 「完整字节比对」这个 NFR1 强制要求在代码里有一个显式、可测试、
/// 不会被后续重构悄悄优化掉的锚点。
pub fn compare_bucket(existing_bytes: &[u8], new_bytes: &[u8]) -> BucketMatch {
    if existing_bytes == new_bytes {
        BucketMatch::Identical
    } else {
        BucketMatch::Collision
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonical_msgpack_is_object_key_order_insensitive() {
        let a = json!({"x": 1, "y": 2});
        let b = json!({"y": 2, "x": 1});
        assert_eq!(
            canonical_msgpack(&a),
            canonical_msgpack(&b),
            "canonical msgpack 编码应与 object 键顺序无关"
        );
    }

    #[test]
    fn canonical_msgpack_is_array_order_sensitive() {
        let a = json!([1, 2, 3]);
        let b = json!([3, 2, 1]);
        assert_ne!(
            canonical_msgpack(&a),
            canonical_msgpack(&b),
            "canonical msgpack 编码必须保留 array 顺序"
        );
    }

    #[test]
    fn content_hash_is_deterministic_for_same_canonical_bytes() {
        let value = json!({"a": 1, "b": [1, 2, 3]});
        let bytes1 = canonical_msgpack(&value);
        let bytes2 = canonical_msgpack(&value);
        assert_eq!(content_hash(&bytes1), content_hash(&bytes2));
    }

    #[test]
    fn content_hash_differs_for_different_content() {
        let a = canonical_msgpack(&json!({"a": 1}));
        let b = canonical_msgpack(&json!({"a": 2}));
        assert_ne!(content_hash(&a), content_hash(&b));
    }

    #[test]
    fn compare_bucket_identical_for_equal_bytes() {
        let a = vec![1u8, 2, 3];
        let b = vec![1u8, 2, 3];
        assert_eq!(compare_bucket(&a, &b), BucketMatch::Identical);
    }

    #[test]
    fn compare_bucket_collision_for_different_bytes_same_hash_bucket() {
        // 模拟「同 hash 分桶但字节不同」这一分支——不追求真实 sha256 碰撞
        // （构造成本极高），只测试分桶内比对逻辑本身的正确性：桶内两段
        // 不同字节必须被判定为 Collision，绝不会被静默视为相同。
        let a = vec![1u8, 2, 3];
        let b = vec![1u8, 2, 4];
        assert_eq!(compare_bucket(&a, &b), BucketMatch::Collision);
    }
}
