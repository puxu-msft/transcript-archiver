//! JSON canonical 化 + 易失标记（`cache_control`/`ephemeral`）无损归一。
//!
//! ## canonical 化
//!
//! `serde_json::Value` 默认用 `BTreeMap` 存对象键（天然「key 排序」），其
//! `PartialEq` 天然是「array 顺序敏感、object 顺序不敏感」的比较——这正好
//! 对应 spec 的 canonical 语义（G2：允许 key 重排等价，但不允许 array 顺序
//! 坍缩），因此本模块**不需要**手写 canon() 函数，直接复用 `Value::eq`
//! 即可（见 `crate::verify::canonical_eq`）。
//!
//! ## 易失标记无损归一（FR2 精髓）
//!
//! Claude Code 每轮把 `cache_control: {type: "ephemeral"}` 断点标记往后挪
//! 一格，使同一条消息在相邻请求间因为标记位置不同而哈希成不同值——实测
//! （见 `exp/report/fork-structure-findings.md`）剥离后唯一对象数下降约
//! 30%。若把这类标记算进内容哈希，就会白白多存约 30% 唯一对象。
//!
//! 沿用 `copilot-api-js` `normalize-message.ts` 的 `VOLATILE_KEYS =
//! {cache_control, ephemeral}` 键集合（有源码依据 + 实测 30% 收益佐证）；
//! 但 `normalize-message.ts` 是**有损**搜索索引投影（丢弃剥离的值，只用于
//! 生成不可逆的哈希/搜索文本）——本模块实现的是**无损版**：剥离下来的
//! `(json_pointer_path, value)` 列表**不丢弃**，记入 [`VolatileOverlay`]，
//! 供 [`apply_overlay`] 在重建时按路径精确贴回，做到「干净单元去重 + 完全
//! 无损重建」两不误（对应 spec §FR2 的 overlay 机制，plan.md §5.1 的
//! `manifest_ref.overlay_msgpack` 字段即持久化这个 overlay）。
//!
//! 剥离范围核实：Phase 2 开工前已在真实 fixture（`tests/fixtures/
//! hot_small.db`）上核实过，`request_group` 展开出的全部 payload 里唯一
//! 出现的易失标记就是 `cache_control`（`ephemeral` 未出现，但沿用
//! `normalize-message.ts` 的防御性设计——万一未来出现 `ephemeral` 独立
//! 字段也一并剥离），未发现其它同类逐轮漂移字段，因此保持
//! `VOLATILE_KEYS` 与上游一致，不扩大剥离集合（无实测依据不擅自扩大，
//! 避免误伤真正需要参与哈希判等的字段）。

use serde_json::{Map, Value};

/// 递归剥离时寻找的易失键集合。**沿用** `normalize-message.ts` 的
/// `VOLATILE_KEYS`；若未来发现新的同类漂移字段，需要先在真实数据上核实
/// 依据（如 `fork-structure-findings.md` 那样的实测），再扩大此集合，
/// 并在此处补充注释说明依据。
pub const VOLATILE_KEYS: &[&str] = &["cache_control", "ephemeral"];

/// 一条被剥离的易失字段记录：它在（剥离后）树上的 JSON Pointer 路径
/// （RFC 6901）+ 原始值。重建时按路径把值插回去即可还原。
///
/// 序列化后即 `manifest_ref.overlay_msgpack` 的内容（msgpack 编码，见
/// `crate::coldunit`）。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct VolatileOverlayEntry {
    /// JSON Pointer（RFC 6901），指向剥离后树上「本应插入该字段」的父对象
    /// 位置（不含字段名本身——字段名和值一起存在 `value` 旁边，见
    /// `field` 字段）。
    pub parent_pointer: String,
    /// 被剥离字段的键名（如 `"cache_control"`）。
    pub field: String,
    /// 被剥离字段的原始值（原样保留，无损）。
    pub value: Value,
}

/// 剥离结果：干净（不含易失字段）的树 + 可无损贴回的 overlay 列表。
pub type VolatileOverlay = Vec<VolatileOverlayEntry>;

/// 递归剥离 `value` 树中的全部易失字段（`VOLATILE_KEYS`），返回
/// `(干净树, overlay)`。
///
/// 干净树用于内容哈希与去重判等（哈希稳定，不受断点标记逐轮挪位影响）；
/// overlay 记录了所有被剥离字段的精确位置，供 [`apply_overlay`] 无损
/// 重建。
pub fn strip_volatile(value: &Value) -> (Value, VolatileOverlay) {
    let mut overlay = Vec::new();
    let mut pointer = String::new();
    let stripped = strip_inner(value, &mut pointer, &mut overlay);
    (stripped, overlay)
}

fn strip_inner(value: &Value, pointer: &mut String, overlay: &mut VolatileOverlay) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, v) in map {
                if VOLATILE_KEYS.contains(&key.as_str()) {
                    overlay.push(VolatileOverlayEntry {
                        parent_pointer: pointer.clone(),
                        field: key.clone(),
                        value: v.clone(),
                    });
                    continue;
                }
                let prev_len = pointer.len();
                pointer.push('/');
                pointer.push_str(&escape_pointer_segment(key));
                let stripped_child = strip_inner(v, pointer, overlay);
                pointer.truncate(prev_len);
                out.insert(key.clone(), stripped_child);
            }
            Value::Object(out)
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for (idx, v) in arr.iter().enumerate() {
                let prev_len = pointer.len();
                pointer.push('/');
                pointer.push_str(&idx.to_string());
                out.push(strip_inner(v, pointer, overlay));
                pointer.truncate(prev_len);
            }
            Value::Array(out)
        }
        other => other.clone(),
    }
}

/// 把 [`strip_volatile`] 剥离出的 overlay 无损贴回一个干净树，重建出与
/// 剥离前语义等价（canonical 相等）的原始树。
///
/// 若某个 `parent_pointer` 在 `stripped` 树里找不到（理论上不应发生——
/// overlay 是从同一棵树剥离出来的，路径必然存在；除非调用方传入了不匹配
/// 的 overlay），返回 [`ApplyOverlayError`] 而不是 panic（
/// never-swallow-errors）。
pub fn apply_overlay(
    stripped: &Value,
    overlay: &VolatileOverlay,
) -> Result<Value, ApplyOverlayError> {
    let mut result = stripped.clone();
    for entry in overlay {
        let target = navigate_mut(&mut result, &entry.parent_pointer).ok_or_else(|| {
            ApplyOverlayError::PointerNotFound {
                pointer: entry.parent_pointer.clone(),
            }
        })?;
        match target {
            Value::Object(map) => {
                map.insert(entry.field.clone(), entry.value.clone());
            }
            _ => {
                return Err(ApplyOverlayError::TargetNotObject {
                    pointer: entry.parent_pointer.clone(),
                });
            }
        }
    }
    Ok(result)
}

/// overlay 贴回失败的错误。
#[derive(Debug, thiserror::Error)]
pub enum ApplyOverlayError {
    #[error("overlay 的 parent_pointer 在树上找不到: {pointer}")]
    PointerNotFound { pointer: String },

    #[error("overlay 的 parent_pointer 指向的不是一个 object: {pointer}")]
    TargetNotObject { pointer: String },
}

/// 按 RFC 6901 JSON Pointer 语法（`/` 分隔，`~1`=`/`、`~0`=`~` 转义）在
/// `root` 上定位到可变引用。空指针（`""`）返回 `root` 本身。
fn navigate_mut<'a>(root: &'a mut Value, pointer: &str) -> Option<&'a mut Value> {
    if pointer.is_empty() {
        return Some(root);
    }
    let mut current = root;
    for raw_segment in pointer.split('/').skip(1) {
        let segment = unescape_pointer_segment(raw_segment);
        current = match current {
            Value::Object(map) => map.get_mut(&segment)?,
            Value::Array(arr) => {
                let idx: usize = segment.parse().ok()?;
                arr.get_mut(idx)?
            }
            _ => return None,
        };
    }
    Some(current)
}

fn escape_pointer_segment(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

fn unescape_pointer_segment(segment: &str) -> String {
    segment.replace("~1", "/").replace("~0", "~")
}

#[cfg(test)]
mod tests {
    use super::*;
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

    #[test]
    fn strip_volatile_removes_cache_control_and_records_overlay() {
        let value = json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "hi", "cache_control": {"type": "ephemeral"}}
            ]
        });
        let (stripped, overlay) = strip_volatile(&value);

        assert_eq!(
            stripped,
            json!({"role": "user", "content": [{"type": "text", "text": "hi"}]})
        );
        assert_eq!(overlay.len(), 1);
        assert_eq!(overlay[0].field, "cache_control");
        assert_eq!(overlay[0].parent_pointer, "/content/0");
        assert_eq!(overlay[0].value, json!({"type": "ephemeral"}));
    }

    #[test]
    fn strip_volatile_on_message_without_volatile_fields_yields_empty_overlay() {
        let value = json!({"role": "user", "content": "hi"});
        let (stripped, overlay) = strip_volatile(&value);
        assert_eq!(stripped, value);
        assert!(overlay.is_empty());
    }

    #[test]
    fn strip_volatile_handles_multiple_nested_levels() {
        let value = json!({
            "system": [
                {"type": "text", "text": "a", "cache_control": {"type": "ephemeral"}},
                {"type": "text", "text": "b"}
            ],
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "c", "cache_control": {"type": "ephemeral"}}
                    ]
                }
            ]
        });
        let (stripped, overlay) = strip_volatile(&value);
        assert_eq!(overlay.len(), 2);
        // 干净树里两处 cache_control 都被移除。
        assert!(stripped["system"][0].get("cache_control").is_none());
        assert!(
            stripped["messages"][0]["content"][0]
                .get("cache_control")
                .is_none()
        );
    }

    #[test]
    fn apply_overlay_reconstructs_the_original_message_exactly() {
        let original = json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "hi", "cache_control": {"type": "ephemeral"}},
                {"type": "text", "text": "no marker here"}
            ]
        });
        let (stripped, overlay) = strip_volatile(&original);
        let reconstructed =
            apply_overlay(&stripped, &overlay).expect("apply_overlay should succeed");
        assert_eq!(
            reconstructed, original,
            "剥离后再贴回 overlay 必须精确还原原始树（canonical 相等）"
        );
    }

    #[test]
    fn apply_overlay_reconstructs_deeply_nested_structure() {
        let original = json!({
            "system": [
                {"type": "text", "text": "a", "cache_control": {"type": "ephemeral"}},
                {"type": "text", "text": "b"}
            ],
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "c", "cache_control": {"type": "ephemeral"}}
                    ]
                }
            ]
        });
        let (stripped, overlay) = strip_volatile(&original);
        let reconstructed = apply_overlay(&stripped, &overlay).unwrap();
        assert_eq!(reconstructed, original);
    }

    #[test]
    fn apply_overlay_is_noop_when_overlay_is_empty() {
        let original = json!({"role": "user", "content": "hi"});
        let (stripped, overlay) = strip_volatile(&original);
        assert!(overlay.is_empty());
        let reconstructed = apply_overlay(&stripped, &overlay).unwrap();
        assert_eq!(reconstructed, original);
    }

    #[test]
    fn two_messages_differing_only_by_cache_control_position_hash_identically_after_strip() {
        // 模拟 Claude Code 逐轮挪动 cache_control 断点标记的真实场景：
        // 同一条消息，标记位置不同 → 剥离后应完全相同。
        let msg_turn_1 = json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "shared content", "cache_control": {"type": "ephemeral"}}
            ]
        });
        let msg_turn_2 = json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "shared content"}
            ]
        });
        let (stripped_1, _) = strip_volatile(&msg_turn_1);
        let (stripped_2, _) = strip_volatile(&msg_turn_2);
        assert_eq!(
            stripped_1, stripped_2,
            "cache_control 断点漂移不应影响剥离后的内容哈希"
        );
    }

    #[test]
    fn apply_overlay_reports_error_instead_of_panicking_on_mismatched_overlay() {
        let stripped = json!({"role": "user"});
        let bogus_overlay = vec![VolatileOverlayEntry {
            parent_pointer: "/nonexistent/path".to_string(),
            field: "cache_control".to_string(),
            value: json!({"type": "ephemeral"}),
        }];
        let result = apply_overlay(&stripped, &bogus_overlay);
        assert!(result.is_err(), "不匹配的 overlay 必须返回错误而非 panic");
    }
}
