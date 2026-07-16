//! SSE 事件列式编解码：`offsetMs` 时序 + `type` 字典 + `raw`（复用 object
//! pool，kind=`sse_raw`；极小 raw 内联跳过索引开销）+ `extra`（除
//! `offsetMs`/`type`/`raw` 外的其它字段，如 `synthetic`——镜像
//! `SseEventRecord.synthetic` 标记 proxy 合成的 keepalive/anchor 帧，
//! R3 精神：不假设事件对象只有那三个字段，未知字段一律透传进 `extra`，
//! 不丢）。
//!
//! 保留诊断语义（spec G3）：时序（含 keepalive 心跳存在与时刻）、SSE
//! delta 事件边界、上游原始值、`synthetic` 等诊断标记全部保留，不做任何
//! 裁剪或归一化。
//!
//! 本模块只负责「一个 entry/attempt 的 sse 事件列表 ↔ 列式表示」的转换
//! 逻辑；真正写进 `sse_type_dict`/`sse_event` 表、以及 raw 字段接入
//! object pool 是 `coldunit::writer` 的职责（它需要同时持有 sqlite 连接
//! 与 object pool 状态）。

use serde_json::{Map, Value};

use crate::coldunit::format::SSE_RAW_INLINE_THRESHOLD_BYTES;

/// 一个 sse 事件的列式中间表示（尚未写入 object pool 前的形态）。
#[derive(Debug, Clone, PartialEq)]
pub struct SseEventColumnar {
    pub seq: i64,
    pub offset_ms: Option<i64>,
    pub type_name: Option<String>,
    /// raw 字段的原始字符串内容（未去重前）。`coldunit::writer` 会据此
    /// 决定走 object pool（kind=`sse_raw`）还是内联（长度小于阈值时）。
    pub raw: Option<String>,
    /// 除 `offsetMs`/`type`/`raw` 外的全部其它字段（如 `synthetic`），
    /// 原样保留、原样贴回（R3 未知字段透传，不丢任何诊断信息）。为空时
    /// 表示该事件只有那三个标准字段。
    pub extra: Map<String, Value>,
}

/// 是否应该把某个 `raw` 内联（跳过 object pool 索引开销），而不是走
/// 完整的内容寻址去重路径。
pub fn should_inline_raw(raw: &str) -> bool {
    raw.len() < SSE_RAW_INLINE_THRESHOLD_BYTES
}

/// 把一个 stage payload 里的 `sseEvents` JSON 数组转换成列式中间表示。
///
/// 每个事件预期形如 `{"offsetMs": N, "type": "...", "raw": "...", ...}`
/// （镜像 `SseEventRecord`，`...` 部分如 `synthetic` 诊断标记）；`raw`
/// 字段在真实数据里总是字符串（已验证：真实 fixture 里的 `raw` 是
/// JSON-encoded 字符串，而非嵌套对象），但本函数对 `raw` 是非字符串的
/// 情况也做防御处理（转成 compact JSON 字符串），不假设固定形状。
pub fn extract_sse_columns(events: &[Value]) -> Vec<SseEventColumnar> {
    events
        .iter()
        .enumerate()
        .map(|(idx, event)| {
            let offset_ms = event.get("offsetMs").and_then(Value::as_i64);
            let type_name = event
                .get("type")
                .and_then(Value::as_str)
                .map(|s| s.to_string());
            let raw = event.get("raw").map(|raw_value| match raw_value {
                Value::String(s) => s.clone(),
                other => {
                    serde_json::to_string(other).expect("serde_json::Value 序列化为字符串不应失败")
                }
            });
            let extra = match event {
                Value::Object(map) => map
                    .iter()
                    .filter(|(k, _)| {
                        k.as_str() != "offsetMs" && k.as_str() != "type" && k.as_str() != "raw"
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
                _ => Map::new(),
            };
            SseEventColumnar {
                seq: idx as i64,
                offset_ms,
                type_name,
                raw,
                extra,
            }
        })
        .collect()
}

/// 把列式中间表示重建回原始 JSON 数组（无损重建的地面真值：字段集合与
/// `extract_sse_columns` 的抽取严格对称，含 `extra` 里的未知字段）。
pub fn rebuild_sse_events(columns: &[SseEventColumnar]) -> Vec<Value> {
    columns
        .iter()
        .map(|col| {
            let mut obj = serde_json::Map::new();
            if let Some(offset_ms) = col.offset_ms {
                obj.insert("offsetMs".to_string(), Value::from(offset_ms));
            }
            if let Some(type_name) = &col.type_name {
                obj.insert("type".to_string(), Value::String(type_name.clone()));
            }
            if let Some(raw) = &col.raw {
                obj.insert("raw".to_string(), Value::String(raw.clone()));
            }
            for (k, v) in &col.extra {
                obj.insert(k.clone(), v.clone());
            }
            Value::Object(obj)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extract_and_rebuild_sse_events_roundtrip_losslessly() {
        let events = vec![
            json!({"offsetMs": 3, "type": "message_start", "raw": "{\"a\":1}"}),
            json!({"offsetMs": 5, "type": "content_block_delta", "raw": "{\"b\":2}"}),
        ];
        let columns = extract_sse_columns(&events);
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].offset_ms, Some(3));
        assert_eq!(columns[0].type_name.as_deref(), Some("message_start"));
        assert_eq!(columns[0].raw.as_deref(), Some("{\"a\":1}"));

        let rebuilt = rebuild_sse_events(&columns);
        assert_eq!(rebuilt, events);
    }

    #[test]
    fn should_inline_raw_true_for_small_raw() {
        assert!(should_inline_raw("{}"));
        assert!(should_inline_raw(""));
    }

    #[test]
    fn should_inline_raw_false_for_large_raw() {
        let big = "x".repeat(1000);
        assert!(!should_inline_raw(&big));
    }

    #[test]
    fn extract_sse_columns_preserves_sequence_order() {
        let events: Vec<Value> = (0..5)
            .map(|i| json!({"offsetMs": i, "type": "t", "raw": format!("r{i}")}))
            .collect();
        let columns = extract_sse_columns(&events);
        for (i, col) in columns.iter().enumerate() {
            assert_eq!(col.seq, i as i64);
            assert_eq!(col.offset_ms, Some(i as i64));
        }
    }

    #[test]
    fn extract_and_rebuild_preserves_synthetic_diagnostic_marker() {
        // 镜像真实 SseEventRecord.synthetic（"keepalive"/"anchor"/
        // "synthetic-message-start"）：proxy 合成帧的诊断标记，必须原样
        // 保留（spec G3 诊断语义要求），不能因为不在标准三字段之列就丢失。
        let events = vec![
            json!({"offsetMs": 198, "type": "ping", "raw": "{\"type\":\"ping\"}", "synthetic": "keepalive"}),
            json!({"offsetMs": 200, "type": "message_start", "raw": "{}"}),
        ];
        let columns = extract_sse_columns(&events);
        assert_eq!(columns[0].extra.get("synthetic"), Some(&json!("keepalive")));
        assert!(columns[1].extra.is_empty());

        let rebuilt = rebuild_sse_events(&columns);
        assert_eq!(rebuilt, events);
    }
}
