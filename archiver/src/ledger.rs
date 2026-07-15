//! 审计 ledger（NFR5/NFR6）。
//!
//! **Phase 2 出口条件**：本文件在 Phase 2 阶段只冻结 [`LedgerRecord`] 的
//! 字段集合与 [`LedgerState`] 状态机定义，供 Phase 3（删源）/ Phase 4
//! （遗留吸收）在实现各自流程时就能依赖同一个类型思考「我这一步对应哪个
//! 状态」，减少 Phase 5 集成时的返工（plan.md §5 Phase 2 出口条件 +
//! Phase 5 依赖说明）。真正的持久化存储（独立 sqlite 文件、状态转移的
//! 落盘与查询）留给 Phase 5 实现；Phase 2 只提供内存态的类型定义 +
//! 状态转移合法性校验（供 Phase 3/4 在各自流程内部就能用起来，不必等
//! Phase 5）。

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// ledger 状态机：`archiving → archived-not-deleted → deleted`（NFR6）。
///
/// 一个 session 的归档生命周期：
/// - `Archiving`：正在写冷单元（尚未完成/尚未通过强制校验）。
/// - `ArchivedNotDeleted`：冷单元已写入并通过强制校验、已落持久存储
///   （NFR3 第四闸门），但源数据尚未从主库删除。
/// - `Deleted`：源数据已删除（含 msg_blob 孤儿 GC + response_sessions
///   处置 + VACUUM/incremental_vacuum 回收），归档流程完全结束。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LedgerState {
    Archiving,
    ArchivedNotDeleted,
    Deleted,
}

impl LedgerState {
    /// 校验一次状态转移是否合法。合法转移只有两条直线：
    /// `Archiving → ArchivedNotDeleted` 与
    /// `ArchivedNotDeleted → Deleted`——不允许跳跃（如
    /// `Archiving → Deleted` 直接跳过持久化校验闸门）或倒退。
    pub fn can_transition_to(self, next: LedgerState) -> bool {
        matches!(
            (self, next),
            (LedgerState::Archiving, LedgerState::ArchivedNotDeleted)
                | (LedgerState::ArchivedNotDeleted, LedgerState::Deleted)
        )
    }
}

/// 归档来源分层（对应 spec FR7 的三层遗留数据 + HOT）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceTier {
    Hot,
    Tier1,
    Tier2,
    /// 一个 session 的 entry 跨多个来源层收集而来（Phase 4 的合并场景，
    /// 对应 plan.md §2 的「Phase 3 排除、Phase 4 独占处理」共享不变量：
    /// Phase 3 的 session 选择域必须排除任何标记为 `Merged` 的 session，
    /// 只处理单一来源层为 `Hot` 的完整 session）。
    Merged,
}

/// 一条审计 ledger 记录：session → 冷单元位置/字节/校验结果/状态机状态/
/// 删源时间。字段集合冻结于 Phase 2 收尾，供 Phase 3/4 依赖同一类型
/// （即使真正的持久化存储直到 Phase 5 才实现）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LedgerRecord {
    pub session_id: String,
    /// 冷单元文件路径（每 session 一个 SQLite 文件，见
    /// `crate::coldunit::format`）。
    pub cold_unit_path: String,
    /// 冷单元文件大小（字节），用于审计/压缩比统计（NFR5）。
    pub cold_unit_bytes: u64,
    /// 源数据总字节数（用于计算压缩比：`source_bytes / cold_unit_bytes`）。
    pub source_bytes: u64,
    /// 强制无损校验是否通过（FR4）。`None` 表示尚未执行校验（仍在
    /// `Archiving` 状态）。
    pub verify_passed: Option<bool>,
    /// 唯一对象去重碰撞数（NFR1/NFR5，PoC 实测应为 0，但必须显式记录）。
    pub collisions: u64,
    /// 当前状态机状态。
    pub state: LedgerState,
    /// 该 session 数据来源的分层（Phase 3/4 共享不变量的判据：Phase 3
    /// 的 session 选择域只处理 `SourceTier::Hot`；`Tier1`/`Tier2`/
    /// `Merged` 一律让渡给 Phase 4）。
    pub source_tier: SourceTier,
    /// 归档完成时间（Unix 毫秒），`ArchivedNotDeleted`/`Deleted` 状态下
    /// 应有值。
    pub archived_at_ms: Option<i64>,
    /// 删源完成时间（Unix 毫秒），仅 `Deleted` 状态下有值。
    pub deleted_at_ms: Option<i64>,
}

impl LedgerRecord {
    /// 构造一条初始状态（`Archiving`）的记录，供归档流程开始时调用。
    pub fn new_archiving(session_id: String, source_tier: SourceTier) -> Self {
        Self {
            session_id,
            cold_unit_path: String::new(),
            cold_unit_bytes: 0,
            source_bytes: 0,
            verify_passed: None,
            collisions: 0,
            state: LedgerState::Archiving,
            source_tier,
            archived_at_ms: None,
            deleted_at_ms: None,
        }
    }

    /// 尝试把记录转移到 `next` 状态，非法转移返回错误而不是静默生效
    /// （never-swallow-errors；ledger 状态机的合法性是 NFR6 幂等/可恢复
    /// 的基础，绝不能被绕过）。
    pub fn transition_to(&mut self, next: LedgerState) -> Result<(), LedgerError> {
        if !self.state.can_transition_to(next) {
            return Err(LedgerError::IllegalTransition {
                from: self.state,
                to: next,
            });
        }
        self.state = next;
        Ok(())
    }

    /// 压缩比：`source_bytes / cold_unit_bytes`（NFR5 可观测字段之一）。
    /// `cold_unit_bytes` 为 0 时返回 `None`（避免除零）。
    pub fn compression_ratio(&self) -> Option<f64> {
        if self.cold_unit_bytes == 0 {
            None
        } else {
            Some(self.source_bytes as f64 / self.cold_unit_bytes as f64)
        }
    }
}

/// ledger 状态转移相关的错误。
#[derive(Debug, Error)]
pub enum LedgerError {
    #[error("非法的 ledger 状态转移: {from:?} -> {to:?}")]
    IllegalTransition { from: LedgerState, to: LedgerState },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legal_transitions_succeed_in_order() {
        let mut record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        assert_eq!(record.state, LedgerState::Archiving);

        record.transition_to(LedgerState::ArchivedNotDeleted).unwrap();
        assert_eq!(record.state, LedgerState::ArchivedNotDeleted);

        record.transition_to(LedgerState::Deleted).unwrap();
        assert_eq!(record.state, LedgerState::Deleted);
    }

    #[test]
    fn illegal_transition_archiving_to_deleted_is_rejected() {
        let mut record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        let result = record.transition_to(LedgerState::Deleted);
        assert!(result.is_err(), "不能跳过 ArchivedNotDeleted 直接进入 Deleted");
        assert_eq!(record.state, LedgerState::Archiving, "非法转移不应改变状态");
    }

    #[test]
    fn illegal_backward_transition_is_rejected() {
        let mut record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        record.transition_to(LedgerState::ArchivedNotDeleted).unwrap();
        record.transition_to(LedgerState::Deleted).unwrap();
        let result = record.transition_to(LedgerState::Archiving);
        assert!(result.is_err(), "不能从 Deleted 倒退回 Archiving");
    }

    #[test]
    fn compression_ratio_none_when_cold_unit_bytes_is_zero() {
        let record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        assert_eq!(record.compression_ratio(), None);
    }

    #[test]
    fn compression_ratio_computes_correctly() {
        let mut record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        record.source_bytes = 1000;
        record.cold_unit_bytes = 50;
        assert_eq!(record.compression_ratio(), Some(20.0));
    }
}
