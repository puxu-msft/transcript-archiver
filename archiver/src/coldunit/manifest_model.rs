//! v2 manifest 结构的 msgpack 编码模型：把一个 entry 的「stage → skeleton
//! obj_id + 有序 ref 列表（含 overlay）」与「sse 事件列」分别定义成可
//! `rmp_serde` 序列化的结构体，供 `coldunit::writer` 编码进
//! `manifest_block`/`sse_block`（像 `object_block` 一样累积分块 zstd
//! 压缩，而不是 v1 那样平铺成未压缩关系行——见 plan.md §5.1 v2 决策）。

use serde::{Deserialize, Serialize};

use crate::normalize::VolatileOverlay;

/// 一个 ref（去重单元引用）：定位到 `array_key` 数组内的 `ref_index` 位置，
/// 指向 `obj_id`（4-8 字节整数，取代 v1 的 32 字节原始 hash），附带该位置
/// 被剥离的易失标记 overlay（无损归一贴回用，为空时为 `None`）。
///
/// 字段不加 `#[serde(skip_serializing_if)]`：`rmp_serde` 默认把 struct
/// 编码成**定长数组**（无字段名开销，紧凑），若某些字段按条件跳过会导致
/// 数组长度不固定、解码时报「长度不匹配」错误（已用真实往返测试验证
/// 踩坑）。`Option::None` 走 msgpack 的 nil 编码，本身已经很紧凑，不需要
/// 额外省略字段本身。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestRefEntry {
    pub array_key: String,
    pub ref_index: i64,
    pub obj_id: i64,
    pub overlay: Option<VolatileOverlay>,
}

/// 一个 stage 的完整 ref 结构：skeleton 的 obj_id + 该 stage 内全部 ref。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestStageEntry {
    pub stage: String,
    pub attempt_index: i64,
    pub skeleton_obj_id: i64,
    pub refs: Vec<ManifestRefEntry>,
}

/// 一个 aux facet 的引用。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ManifestAuxEntry {
    pub source: String,
    pub obj_id: i64,
}

/// 一个 entry 的完整 manifest（除标量外的全部结构性内容），整体编码为
/// 一份 msgpack 帧，累积进 `manifest_block` 的缓冲区。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EntryManifest {
    pub entry_id: String,
    pub stages: Vec<ManifestStageEntry>,
    pub aux: Vec<ManifestAuxEntry>,
}

/// 一个 sse 事件（列式字段的 msgpack 化，`raw` 用 obj_id 或内联字节，
/// `extra` 保留未知诊断字段如 `synthetic`）。同上，不使用
/// `skip_serializing_if`（`rmp_serde` 定长数组编码的限制）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SseEventEntry {
    pub seq: i64,
    pub offset_ms: Option<i64>,
    pub type_id: Option<i64>,
    pub raw_obj_id: Option<i64>,
    pub raw_inline: Option<Vec<u8>>,
    pub extra_json: Option<String>,
}

/// 一个 entry（单个 attempt_index，因为当前实现假设每 (entry, attempt)
/// 至多一处 sseEvents，见 `writer.rs` 的 `MultipleSseOccurrencesUnsupported`）
/// 的全部 sse 事件，整体编码为一份 msgpack 帧。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EntrySseEvents {
    pub entry_id: String,
    pub attempt_index: i64,
    pub events: Vec<SseEventEntry>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entry_manifest_msgpack_roundtrip() {
        let manifest = EntryManifest {
            entry_id: "e1".to_string(),
            stages: vec![ManifestStageEntry {
                stage: "client_request".to_string(),
                attempt_index: -1,
                skeleton_obj_id: 5,
                refs: vec![ManifestRefEntry {
                    array_key: "/messages".to_string(),
                    ref_index: 0,
                    obj_id: 7,
                    overlay: None,
                }],
            }],
            aux: vec![ManifestAuxEntry {
                source: "req-headers".to_string(),
                obj_id: 9,
            }],
        };
        let bytes = rmp_serde::to_vec(&manifest).unwrap();
        let decoded: EntryManifest = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(decoded, manifest);
    }

    #[test]
    fn entry_sse_events_msgpack_roundtrip() {
        let sse = EntrySseEvents {
            entry_id: "e1".to_string(),
            attempt_index: 0,
            events: vec![SseEventEntry {
                seq: 0,
                offset_ms: Some(3),
                type_id: Some(1),
                raw_obj_id: Some(42),
                raw_inline: None,
                extra_json: Some("{\"synthetic\":\"keepalive\"}".to_string()),
            }],
        };
        let bytes = rmp_serde::to_vec(&sse).unwrap();
        let decoded: EntrySseEvents = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(decoded, sse);
    }
}
