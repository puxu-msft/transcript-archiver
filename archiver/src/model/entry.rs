//! 内部数据模型：Entry / Stage / Aux 等归档器内部表示。
//!
//! 设计原则（R3 schema 漂移防御）：`entries_v2` 历史上多次 `ALTER TABLE`
//! 加列（Phase 0 已实测发现一个 plan.md 未列出的 `prev_req_id` 列）。本模块
//! 绝不硬编码「只认识这些列」，而是用 [`crate::db::hot::read_entries_v2_row`]
//! 读出的 `(column_name -> serde_json::Value)` 映射，把已知字段映射进
//! [`Entry`] 的具名字段，其余全部原样放进 `extra`，序列化回去时一视同仁
//! 地把 `extra` 展开合并回顶层，做到「未知字段透传，不丢任何列」。

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// 一次客户端请求的归档器内部表示（对应 `entries_v2` 一行 + 其
/// `entry_stages`/`req_aux` 关联行）。
///
/// Phase 1 阶段只做「解析 + 无损往返验证」，不做去重、不做冷单元写入；
/// 因此这里的字段设计以「能无损重建」为唯一目标，暂不考虑去重友好的
/// 结构切分（那是 Phase 2 的 `model/message.rs` 职责）。
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    /// `entries_v2.id`（entry 主键，即 req_id）。
    pub id: String,
    /// `entries_v2.session_id`（可能为 NULL/空字符串，Phase 0 已实测存在
    /// 空字符串 session_id 的孤儿分组，Phase 3 的 session 选择需另行处理，
    /// 这里原样保留，不做特殊化）。
    pub session_id: Option<String>,
    /// 除 `id`/`session_id` 外的全部 `entries_v2` 标量列，按列名索引，
    /// 值统一表示为 `serde_json::Value`（整数/字符串/NULL 均可原样表达）。
    /// 这里刻意不逐列定义具名字段——R3 已证明列会持续新增，逐列硬编码在
    /// 每次 `ALTER TABLE` 后都要跟着改，透传映射一次性解决。
    pub scalars: Map<String, Value>,
    /// legacy head blob（`entries_v2.blob_gz` 解压后的 JSON）解析出的顶层
    /// 对象。对新版 entry（已有 stage 行）这是 head-meta payload；对
    /// legacy 行（无 stage 行）这是完整 entry 本体。统一用同一个字段表示，
    /// 由 `stages` 是否为空来区分（镜像 `assembleFullEntry` 的
    /// `stageRows.length === 0` 分支判断）。
    pub head_payload: Value,
    /// 该 entry 关联的全部 stage payload（已透明展开 `request_group`
    /// 容器帧，镜像 `decodeStageRows` 逻辑）。legacy 行此列表为空。
    pub stages: Vec<StagePayload>,
    /// `req_aux` 的 4 facet（rewrites-req/rewrites-resp/req-headers/
    /// resp-headers），按源表原样保留，不做派生重算（spec §aux 要求
    /// 「归档时直接保留其源」）。
    pub aux: Vec<AuxFacet>,
}

/// 一份 stage payload（对应 `entry_stages` 一行，或 `request_group` 容器帧
/// 展开出的一个成员）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StagePayload {
    /// stage 名（如 `client_request`/`upstream_response`/`effective_source`
    /// 等，参见 `schema.ts` 的 `STAGE` 枚举）。
    pub stage: String,
    /// leg-independent stage 为 -1；per-attempt stage 为 attempt 序号。
    pub attempt_index: i64,
    /// stage 的 JSON payload（解压后的完整结构，未做任何裁剪）。
    pub payload: Value,
}

/// `req_aux` 的一个 facet 行。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuxFacet {
    /// facet 名（`req-headers`/`resp-headers`/`rewrites-req`/
    /// `rewrites-resp`）。
    pub source: String,
    /// facet 的原始文本内容（`req_aux.text`，非 JSON 结构化，直接透传）。
    pub text: String,
}

impl Entry {
    /// 是否是 legacy 行（无 stage 行，head blob 即完整 entry）。
    ///
    /// 镜像 `assembleFullEntry` 的 `stageRows.length === 0` 判断。
    pub fn is_legacy(&self) -> bool {
        self.stages.is_empty()
    }
}
