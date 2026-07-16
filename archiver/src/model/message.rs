//! message/tool/system_block 语义单元类型 + 单元抽取（emit_units 的 Rust
//! 版本，镜像 `exp/analyze.py::emit_units` 的口径，但服务于 Phase 2 的
//! 冷单元写入而非量化分析）。
//!
//! **去重最小单位（spec §3 "unit"）**：`messages`/`tools`/`system` 数组的
//! 每个元素分别抽成 `message`/`tool`/`system_block` 三种 kind 的独立单元；
//! `headers` 对象整体抽成 `headers` kind 的单元（与 headers 在多个 stage
//! 间高频重复的直觉一致，虽然 spec 未专门点名，但 `analyze.py` 已验证这
//! 类结构的收益，遵循 `against-yagni-on-feature`：既然抽取代价低、收益
//! 明确，就不因为 spec 没有逐字点名而排除）。数组被挖空后原地留一个
//! `{"$units": N}` 的骨架标记（对应 spec 的 skeleton 概念），并记录该
//! 标记所在的 JSON Pointer（作为 `array_key`，对应 plan.md §5.1
//! `manifest_ref.array_key` 列），供重建时精确定位贴回。
//!
//! sseEvents 数组同理挖空（`{"$sse": N}` 标记），但**不**产出去重单元
//! （sse 走独立的列式编码 `crate::sse`，不进 message/tool/system_block/
//! headers 这几个 kind 的 object pool；其 `raw` 字段单独复用同一套
//! object pool，kind=`sse_raw`）；本模块额外收集每处 sseEvents 出现的
//! JSON Pointer + 原始事件数组，供 `coldunit::writer` 据此写入
//! `sse_event` 表。

use serde_json::{Map, Value};

/// 去重单元的种类。与 `object_block.kind` 列一一对应（同型聚簇分块，见
/// `crate::coldunit::blocks`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UnitKind {
    Message,
    Tool,
    SystemBlock,
    Headers,
    /// SSE 事件的 `raw` 字段（见 `crate::sse`）——不由本模块的
    /// `extract_units` 产生，只是复用同一个 kind 枚举供 object pool 统一
    /// 管理。
    SseRaw,
    /// aux（`req_aux` 的 rewrites/headers 4 facet）文本内容，作为一等
    /// 去重单元纳入（本计划的实现级扩展，plan.md §5 记录：spec FR2 未明确
    /// 排除，成本低，遵循 against-YAGNI 纳入）。
    Aux,
    /// skeleton（stage payload 挖空 units 数组、剥离易失标记后剩余的结构
    /// 骨架）本身也作为一个去重单元（不同 entry 的 skeleton 结构常常
    /// 高度相似，例如同一 endpoint 的固定字段集合）。
    Skeleton,
    /// `Entry.scalars`（`entries_v2` 除 id/session_id 外的全部标量列，含
    /// input_tokens/output_tokens/cache_read/cache_creation/
    /// reasoning_tokens/usage_normalized/stop_reason/status/duration_ms/
    /// client_stream_open_ms/prev_req_id 等诊断标量 + DAG 父指针）整体
    /// 作为一个去重单元（Phase 2 复核 blocker 修复：v2 初版遗漏了这些
    /// 标量的持久化，删源后会造成永久空洞，违反 G3/FR1/NFR1——见
    /// `coldunit::writer`/`coldunit::reader` 的 `scalars_obj_id` 字段）。
    Scalars,
}

impl UnitKind {
    /// 用于持久化（`object_block.kind`/`object_index.kind` 列）的稳定字符串
    /// 表示，不随枚举变体顺序变化（枚举变体顺序仅供 Rust 内部
    /// `Ord`/`Hash` 使用，不是持久化契约）。
    pub fn as_str(&self) -> &'static str {
        match self {
            UnitKind::Message => "message",
            UnitKind::Tool => "tool",
            UnitKind::SystemBlock => "system_block",
            UnitKind::Headers => "headers",
            UnitKind::SseRaw => "sse_raw",
            UnitKind::Aux => "aux",
            UnitKind::Skeleton => "skeleton",
            UnitKind::Scalars => "scalars",
        }
    }

    /// 从 [`Self::as_str`] 产出的稳定字符串反解析回 `UnitKind`。
    ///
    /// **命名说明（clippy `should_implement_trait` 修复）**：刻意不叫
    /// `from_str`——那个名字容易被误认为实现了 `std::str::FromStr` trait
    /// （签名 `fn from_str(s: &str) -> Result<Self, Self::Err>`，本函数
    /// 返回 `Option` 而非 `Result`，语义不完全对应，若真按 `FromStr`
    /// 实现还需要额外定义一个 `Err` 类型，对这个内部小工具函数没必要）。
    pub fn parse_str(s: &str) -> Option<Self> {
        Some(match s {
            "message" => UnitKind::Message,
            "tool" => UnitKind::Tool,
            "system_block" => UnitKind::SystemBlock,
            "headers" => UnitKind::Headers,
            "sse_raw" => UnitKind::SseRaw,
            "aux" => UnitKind::Aux,
            "skeleton" => UnitKind::Skeleton,
            "scalars" => UnitKind::Scalars,
            _ => return None,
        })
    }
}

/// 数组字段名 → 对应的 unit kind。镜像 `analyze.py` 的 `UNIT_ARRAY_KEYS`。
const UNIT_ARRAY_KEYS: &[(&str, UnitKind)] = &[
    ("messages", UnitKind::Message),
    ("tools", UnitKind::Tool),
    ("system", UnitKind::SystemBlock),
];

/// 一个被抽取出的原始单元（尚未剥离易失标记、尚未哈希）。
#[derive(Debug, Clone)]
pub struct ExtractedUnit {
    pub kind: UnitKind,
    /// 该单元所属数组（或 headers 对象）在 stage payload 树上的 JSON
    /// Pointer（如 `/messages`、`/body/messages`、`/attempts/0/system`）。
    /// 对应 `manifest_ref.array_key`，用于重建时精确定位贴回。
    pub array_key: String,
    /// 在 `array_key` 指向的数组内的位置（headers 固定为 0，因为 headers
    /// 是单值不是数组，仍复用同一套 ref 机制，视为长度 1 的数组）。
    pub ref_index: usize,
    pub value: Value,
}

/// 一处 sseEvents 出现：JSON Pointer + 原始事件数组（未处理，交给
/// `crate::sse` 转成列式）。
#[derive(Debug, Clone)]
pub struct SseOccurrence {
    pub pointer: String,
    pub events: Vec<Value>,
}

/// 单元抽取结果。
#[derive(Debug, Clone)]
pub struct ExtractResult {
    /// 挖空 units/sse 数组、留下骨架标记的树。
    pub skeleton: Value,
    /// 按抽取顺序收集的全部去重单元（含 array_key/ref_index 定位信息）。
    pub units: Vec<ExtractedUnit>,
    /// 按抽取顺序收集的全部 sseEvents 出现。
    pub sse_occurrences: Vec<SseOccurrence>,
}

/// 从一个 stage payload（或其它任意 JSON 树）里递归抽取去重单元 +
/// sseEvents 出现位置。见模块级文档。
pub fn extract_units(value: &Value) -> ExtractResult {
    let mut units = Vec::new();
    let mut sse_occurrences = Vec::new();
    let mut pointer = String::new();
    let skeleton = extract_units_inner(value, &mut pointer, &mut units, &mut sse_occurrences);
    ExtractResult {
        skeleton,
        units,
        sse_occurrences,
    }
}

fn push_pointer_segment(pointer: &mut String, segment: &str) -> usize {
    let prev_len = pointer.len();
    pointer.push('/');
    pointer.push_str(&segment.replace('~', "~0").replace('/', "~1"));
    prev_len
}

fn extract_units_inner(
    value: &Value,
    pointer: &mut String,
    units: &mut Vec<ExtractedUnit>,
    sse_occurrences: &mut Vec<SseOccurrence>,
) -> Value {
    match value {
        Value::Object(map) => {
            let mut skeleton = Map::new();
            for (key, v) in map {
                if let Some((_, kind)) = UNIT_ARRAY_KEYS.iter().find(|(k, _)| *k == key) {
                    if let Value::Array(arr) = v {
                        let prev_len = push_pointer_segment(pointer, key);
                        let array_key = pointer.clone();
                        for (idx, elem) in arr.iter().enumerate() {
                            units.push(ExtractedUnit {
                                kind: *kind,
                                array_key: array_key.clone(),
                                ref_index: idx,
                                value: elem.clone(),
                            });
                        }
                        pointer.truncate(prev_len);
                        skeleton.insert(key.clone(), serde_json::json!({"$units": arr.len()}));
                        continue;
                    }
                    // 字段存在但不是数组（例如 `system` 有时是纯字符串而非
                    // block 数组，镜像 legacy `inboundRequest.system` 的
                    // `string | Array<SystemBlock>` 双形态）——原样透传，
                    // 不抽取，保持无损（不能因为想去重就假设形状）。
                    let prev_len = push_pointer_segment(pointer, key);
                    let stripped_child = extract_units_inner(v, pointer, units, sse_occurrences);
                    pointer.truncate(prev_len);
                    skeleton.insert(key.clone(), stripped_child);
                    continue;
                }
                if key == "sseEvents"
                    && let Value::Array(arr) = v
                {
                    let prev_len = push_pointer_segment(pointer, key);
                    sse_occurrences.push(SseOccurrence {
                        pointer: pointer.clone(),
                        events: arr.clone(),
                    });
                    pointer.truncate(prev_len);
                    skeleton.insert(key.clone(), serde_json::json!({"$sse": arr.len()}));
                    continue;
                }
                if key == "headers"
                    && let Value::Object(_) = v
                {
                    let prev_len = push_pointer_segment(pointer, key);
                    let array_key = pointer.clone();
                    pointer.truncate(prev_len);
                    units.push(ExtractedUnit {
                        kind: UnitKind::Headers,
                        array_key,
                        ref_index: 0,
                        value: v.clone(),
                    });
                    skeleton.insert(key.clone(), Value::String("$headers".to_string()));
                    continue;
                }
                let prev_len = push_pointer_segment(pointer, key);
                let stripped_child = extract_units_inner(v, pointer, units, sse_occurrences);
                pointer.truncate(prev_len);
                skeleton.insert(key.clone(), stripped_child);
            }
            Value::Object(skeleton)
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for (idx, v) in arr.iter().enumerate() {
                let prev_len = push_pointer_segment(pointer, &idx.to_string());
                out.push(extract_units_inner(v, pointer, units, sse_occurrences));
                pointer.truncate(prev_len);
            }
            Value::Array(out)
        }
        other => other.clone(),
    }
}

/// 把 [`extract_units`] 产出的 skeleton + 按 `array_key` 分组的重建单元
/// 列表 + 按 pointer 分组的 sse 事件列表，重新拼装回原始树（无损重建的
/// 核心步骤，`array_key`/`pointer` 完全对称，保证精确定位）。
pub fn rebuild_from_skeleton(
    skeleton: &Value,
    units_by_key: &std::collections::HashMap<String, Vec<Value>>,
    sse_by_pointer: &std::collections::HashMap<String, Vec<Value>>,
) -> Value {
    let mut pointer = String::new();
    rebuild_inner(skeleton, &mut pointer, units_by_key, sse_by_pointer)
}

fn rebuild_inner(
    value: &Value,
    pointer: &mut String,
    units_by_key: &std::collections::HashMap<String, Vec<Value>>,
    sse_by_pointer: &std::collections::HashMap<String, Vec<Value>>,
) -> Value {
    match value {
        Value::Object(map) => {
            // `$units`/`$sse` 标记：整个 object 就是一个标记本身。
            if let Some(Value::Number(n)) = map.get("$units") {
                let _count = n.as_u64().unwrap_or(0);
                let units = units_by_key
                    .get(pointer.as_str())
                    .cloned()
                    .unwrap_or_default();
                return Value::Array(units);
            }
            if let Some(Value::Number(_)) = map.get("$sse") {
                let events = sse_by_pointer
                    .get(pointer.as_str())
                    .cloned()
                    .unwrap_or_default();
                return Value::Array(events);
            }

            let mut out = Map::new();
            for (key, v) in map {
                if key == "headers"
                    && let Value::String(marker) = v
                    && marker == "$headers"
                {
                    let prev_len = push_pointer_segment(pointer, key);
                    let array_key = pointer.clone();
                    pointer.truncate(prev_len);
                    let headers_value = units_by_key
                        .get(&array_key)
                        .and_then(|v| v.first().cloned())
                        .unwrap_or(Value::Null);
                    out.insert(key.clone(), headers_value);
                    continue;
                }
                let prev_len = push_pointer_segment(pointer, key);
                let rebuilt = rebuild_inner(v, pointer, units_by_key, sse_by_pointer);
                pointer.truncate(prev_len);
                out.insert(key.clone(), rebuilt);
            }
            Value::Object(out)
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for (idx, v) in arr.iter().enumerate() {
                let prev_len = push_pointer_segment(pointer, &idx.to_string());
                out.push(rebuild_inner(v, pointer, units_by_key, sse_by_pointer));
                pointer.truncate(prev_len);
            }
            Value::Array(out)
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::collections::HashMap;

    #[test]
    fn extract_units_pulls_messages_tools_system_and_headers() {
        let payload = json!({
            "model": "claude",
            "messages": [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "yo"}],
            "tools": [{"name": "Bash"}],
            "system": [{"type": "text", "text": "sys"}],
            "headers": {"authorization": "secret"},
            "sseEvents": [{"offsetMs": 1, "type": "x", "raw": "{}"}],
        });

        let result = extract_units(&payload);
        let skeleton = &result.skeleton;

        assert_eq!(skeleton["messages"], json!({"$units": 2}));
        assert_eq!(skeleton["tools"], json!({"$units": 1}));
        assert_eq!(skeleton["system"], json!({"$units": 1}));
        assert_eq!(skeleton["headers"], json!("$headers"));
        assert_eq!(skeleton["sseEvents"], json!({"$sse": 1}));
        assert_eq!(skeleton["model"], json!("claude"));

        assert_eq!(result.units.len(), 5); // 2 messages + 1 tool + 1 system_block + 1 headers
        let count_of = |kind: UnitKind| result.units.iter().filter(|u| u.kind == kind).count();
        assert_eq!(count_of(UnitKind::Message), 2);
        assert_eq!(count_of(UnitKind::Tool), 1);
        assert_eq!(count_of(UnitKind::SystemBlock), 1);
        assert_eq!(count_of(UnitKind::Headers), 1);

        assert_eq!(result.sse_occurrences.len(), 1);
        assert_eq!(result.sse_occurrences[0].pointer, "/sseEvents");
        assert_eq!(result.sse_occurrences[0].events.len(), 1);

        let messages: Vec<_> = result
            .units
            .iter()
            .filter(|u| u.kind == UnitKind::Message)
            .collect();
        assert_eq!(messages[0].array_key, "/messages");
        assert_eq!(messages[0].ref_index, 0);
        assert_eq!(messages[1].ref_index, 1);
    }

    #[test]
    fn extract_units_leaves_non_array_system_untouched() {
        // legacy 形态：system 可能是纯字符串。不应被当作数组抽取，必须原样保留。
        let payload = json!({"system": "you are an assistant"});
        let result = extract_units(&payload);
        assert_eq!(result.skeleton["system"], json!("you are an assistant"));
        assert!(result.units.is_empty());
    }

    #[test]
    fn extract_units_recurses_into_nested_objects_and_arrays_with_distinct_array_keys() {
        let payload = json!({
            "attempts": [
                {"index": 0, "messages": [{"role": "user", "content": "a"}]}
            ]
        });
        let result = extract_units(&payload);
        assert_eq!(
            result.skeleton["attempts"][0]["messages"],
            json!({"$units": 1})
        );
        assert_eq!(result.units.len(), 1);
        assert_eq!(result.units[0].kind, UnitKind::Message);
        assert_eq!(result.units[0].array_key, "/attempts/0/messages");
    }

    #[test]
    fn unit_kind_str_roundtrip() {
        for kind in [
            UnitKind::Message,
            UnitKind::Tool,
            UnitKind::SystemBlock,
            UnitKind::Headers,
            UnitKind::SseRaw,
            UnitKind::Aux,
            UnitKind::Skeleton,
            UnitKind::Scalars,
        ] {
            let s = kind.as_str();
            assert_eq!(UnitKind::parse_str(s), Some(kind));
        }
    }

    #[test]
    fn extract_then_rebuild_roundtrips_losslessly() {
        let payload = json!({
            "model": "claude",
            "messages": [{"role": "user", "content": "hi"}, {"role": "assistant", "content": "yo"}],
            "tools": [{"name": "Bash"}],
            "system": [{"type": "text", "text": "sys"}],
            "headers": {"authorization": "secret"},
            "sseEvents": [{"offsetMs": 1, "type": "x", "raw": "{}"}],
        });
        let result = extract_units(&payload);

        let mut units_by_key: HashMap<String, Vec<Value>> = HashMap::new();
        for unit in &result.units {
            units_by_key
                .entry(unit.array_key.clone())
                .or_default()
                .push(unit.value.clone());
        }
        let mut sse_by_pointer: HashMap<String, Vec<Value>> = HashMap::new();
        for occ in &result.sse_occurrences {
            sse_by_pointer.insert(occ.pointer.clone(), occ.events.clone());
        }

        let rebuilt = rebuild_from_skeleton(&result.skeleton, &units_by_key, &sse_by_pointer);
        assert_eq!(rebuilt, payload);
    }

    #[test]
    fn extract_then_rebuild_roundtrips_nested_structure() {
        let payload = json!({
            "attempts": [
                {"index": 0, "messages": [{"role": "user", "content": "a"}], "sseEvents": [{"offsetMs": 1, "type": "t", "raw": "r"}]}
            ]
        });
        let result = extract_units(&payload);
        let mut units_by_key: HashMap<String, Vec<Value>> = HashMap::new();
        for unit in &result.units {
            units_by_key
                .entry(unit.array_key.clone())
                .or_default()
                .push(unit.value.clone());
        }
        let mut sse_by_pointer: HashMap<String, Vec<Value>> = HashMap::new();
        for occ in &result.sse_occurrences {
            sse_by_pointer.insert(occ.pointer.clone(), occ.events.clone());
        }
        let rebuilt = rebuild_from_skeleton(&result.skeleton, &units_by_key, &sse_by_pointer);
        assert_eq!(rebuilt, payload);
    }
}
