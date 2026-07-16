//! 审计 ledger（NFR5/NFR6）。
//!
//! **Phase 2 出口条件**：Phase 2 阶段只冻结了 [`LedgerRecord`] 的字段
//! 集合与 [`LedgerState`] 状态机定义，供 Phase 3（删源）/ Phase 4
//! （遗留吸收）在实现各自流程时就能依赖同一个类型思考「我这一步对应哪个
//! 状态」，减少 Phase 5 集成时的返工。
//!
//! **Phase 5 E 块（本文件新增）**：真正的持久化存储——独立 sqlite 文件
//! `archiver-ledger.db`，表 `ledger`，一行对应一个 session 的
//! [`LedgerRecord`]。[`LedgerStore`] 提供 CRUD + 状态转移（写穿：转移
//! 合法性校验 + 落盘在同一次调用内完成，不存在"内存态转移成功但落盘
//! 失败"的中间态——若落盘失败，直接返回 `Err`，调用方应视为转移未发生）。
//! `delete.rs`/`merge.rs` 的每一步在真正执行前应先查 ledger 状态，若已
//! 处于目标状态（或更靠后的状态）则跳过，实现幂等重入（NFR6）——具体
//! 接入点见 `cli::run_archive`/`cli::resume`。

use rusqlite::{Connection, OptionalExtension};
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

    #[error("ledger sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("ledger 记录不存在: session_id={session_id}")]
    RecordNotFound { session_id: String },
}

fn state_to_str(state: LedgerState) -> &'static str {
    match state {
        LedgerState::Archiving => "archiving",
        LedgerState::ArchivedNotDeleted => "archived-not-deleted",
        LedgerState::Deleted => "deleted",
    }
}

fn state_from_str(s: &str) -> Option<LedgerState> {
    match s {
        "archiving" => Some(LedgerState::Archiving),
        "archived-not-deleted" => Some(LedgerState::ArchivedNotDeleted),
        "deleted" => Some(LedgerState::Deleted),
        _ => None,
    }
}

fn source_tier_to_str(tier: SourceTier) -> &'static str {
    match tier {
        SourceTier::Hot => "hot",
        SourceTier::Tier1 => "tier1",
        SourceTier::Tier2 => "tier2",
        SourceTier::Merged => "merged",
    }
}

fn source_tier_from_str(s: &str) -> Option<SourceTier> {
    match s {
        "hot" => Some(SourceTier::Hot),
        "tier1" => Some(SourceTier::Tier1),
        "tier2" => Some(SourceTier::Tier2),
        "merged" => Some(SourceTier::Merged),
        _ => None,
    }
}

const LEDGER_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS ledger (
    session_id TEXT PRIMARY KEY,
    cold_unit_path TEXT NOT NULL,
    cold_unit_bytes INTEGER NOT NULL,
    source_bytes INTEGER NOT NULL,
    verify_passed INTEGER,
    collisions INTEGER NOT NULL,
    state TEXT NOT NULL,
    source_tier TEXT NOT NULL,
    archived_at_ms INTEGER,
    deleted_at_ms INTEGER
);
";

/// **Phase 5 E 块**：独立 sqlite 文件持久化的审计 ledger。一行对应一个
/// session 的 [`LedgerRecord`]，`session_id` 为主键（`INSERT OR REPLACE`
/// 语义：重复写入同一 session_id 会覆盖，供幂等重入场景直接覆写而不必
/// 先查是否已存在）。
///
/// **写穿设计**：[`LedgerStore::transition_to`] 在同一次调用内完成
/// 「状态转移合法性校验」+「落盘」，不存在中间态——校验失败直接返回
/// `Err`，不会先在内存里改了状态再落盘失败导致内存/磁盘不一致（本类型
/// 每次都从磁盘读出最新记录再校验转移，不在内存里缓存 `LedgerRecord`，
/// 避免多进程/多次打开场景下的陈旧内存态问题）。
pub struct LedgerStore {
    conn: Connection,
}

impl LedgerStore {
    /// 打开（或创建）ledger sqlite 文件，建表（`CREATE TABLE IF NOT
    /// EXISTS`，幂等）。
    ///
    /// **跨 session 并行编排（多线程归档）**：每个 worker 线程各自调用
    /// `LedgerStore::open` 打开**自己的**连接（`rusqlite::Connection`
    /// 不是 `Sync`，无法跨线程共享同一个连接），多个连接并发写同一个
    /// ledger sqlite 文件。为此这里显式启用 `journal_mode = WAL`（允许
    /// 一个写者与多个读者并发，且比默认 rollback-journal 模式对短事务
    /// 更宽容）+ `busy_timeout`（写锁冲突时重试等待而不是立即
    /// `SQLITE_BUSY`），让多线程各自开连接这件事本身不需要额外的
    /// 进程内互斥锁。
    pub fn open(path: impl AsRef<std::path::Path>) -> Result<Self, LedgerError> {
        let conn = Connection::open(path.as_ref())?;
        conn.busy_timeout(std::time::Duration::from_secs(30))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.execute_batch(LEDGER_SCHEMA_SQL)?;
        Ok(Self { conn })
    }

    /// 打开一个内存态 ledger（供测试/一次性运行场景，不落盘到文件）。
    pub fn open_in_memory() -> Result<Self, LedgerError> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(LEDGER_SCHEMA_SQL)?;
        Ok(Self { conn })
    }

    /// 插入或覆盖一条记录（`INSERT OR REPLACE`）。供归档流程开始时调用
    /// （通常紧跟 [`LedgerRecord::new_archiving`]）。
    pub fn upsert(&self, record: &LedgerRecord) -> Result<(), LedgerError> {
        self.conn.execute(
            "INSERT OR REPLACE INTO ledger
                (session_id, cold_unit_path, cold_unit_bytes, source_bytes, verify_passed,
                 collisions, state, source_tier, archived_at_ms, deleted_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            rusqlite::params![
                record.session_id,
                record.cold_unit_path,
                record.cold_unit_bytes as i64,
                record.source_bytes as i64,
                record.verify_passed,
                record.collisions as i64,
                state_to_str(record.state),
                source_tier_to_str(record.source_tier),
                record.archived_at_ms,
                record.deleted_at_ms,
            ],
        )?;
        Ok(())
    }

    /// 按 session_id 查询一条记录，不存在返回 `None`（不存在不是错误——
    /// 「从未归档过」是正常状态，调用方应据此判断"这个 session 还没开始
    /// 归档流程"而不是报错）。
    pub fn get(&self, session_id: &str) -> Result<Option<LedgerRecord>, LedgerError> {
        self.conn
            .query_row(
                "SELECT session_id, cold_unit_path, cold_unit_bytes, source_bytes, verify_passed,
                        collisions, state, source_tier, archived_at_ms, deleted_at_ms
                 FROM ledger WHERE session_id = ?1",
                [session_id],
                Self::row_to_record,
            )
            .optional()
            .map_err(LedgerError::from)
    }

    /// 列出全部记录（供 CLI `status` 子命令展示），按 `session_id` 排序。
    pub fn list_all(&self) -> Result<Vec<LedgerRecord>, LedgerError> {
        let mut stmt = self.conn.prepare(
            "SELECT session_id, cold_unit_path, cold_unit_bytes, source_bytes, verify_passed,
                    collisions, state, source_tier, archived_at_ms, deleted_at_ms
             FROM ledger ORDER BY session_id ASC",
        )?;
        let rows = stmt
            .query_map([], Self::row_to_record)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// 列出全部处于 `state` 的记录（供 CLI `resume` 子命令定位"卡在
    /// 中间态"的 session：`Archiving`（写冷单元中途中断）或
    /// `ArchivedNotDeleted`（已归档但未删源，可能是进程在删源前被杀）。
    pub fn list_by_state(&self, state: LedgerState) -> Result<Vec<LedgerRecord>, LedgerError> {
        let mut stmt = self.conn.prepare(
            "SELECT session_id, cold_unit_path, cold_unit_bytes, source_bytes, verify_passed,
                    collisions, state, source_tier, archived_at_ms, deleted_at_ms
             FROM ledger WHERE state = ?1 ORDER BY session_id ASC",
        )?;
        let rows = stmt
            .query_map([state_to_str(state)], Self::row_to_record)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// **幂等重入的核心判据**：某 session 是否已经完成到（或超过）
    /// `target_state`——供 `delete.rs`/`merge.rs` 的每一步在真正执行前
    /// 调用，若已完成则跳过（不重复写/不重复删）。状态机是线性单向的
    /// （`Archiving < ArchivedNotDeleted < Deleted`），"已完成到或超过"
    /// 用状态在这条线上的序号比较实现。
    pub fn has_reached(
        &self,
        session_id: &str,
        target_state: LedgerState,
    ) -> Result<bool, LedgerError> {
        match self.get(session_id)? {
            Some(record) => Ok(state_rank(record.state) >= state_rank(target_state)),
            None => Ok(false),
        }
    }

    /// 把一条已存在的记录转移到 `next` 状态：先从磁盘读出当前记录，校验
    /// 转移合法性（[`LedgerState::can_transition_to`]），合法则更新状态
    /// 字段（连同调用方提供的其它字段一并覆盖，如 `archived_at_ms`/
    /// `deleted_at_ms`/`verify_passed`）并落盘，返回更新后的记录。
    pub fn transition_to(
        &self,
        session_id: &str,
        next: LedgerState,
        update: impl FnOnce(&mut LedgerRecord),
    ) -> Result<LedgerRecord, LedgerError> {
        let mut record = self
            .get(session_id)?
            .ok_or_else(|| LedgerError::RecordNotFound {
                session_id: session_id.to_string(),
            })?;
        record.transition_to(next)?;
        update(&mut record);
        self.upsert(&record)?;
        Ok(record)
    }

    fn row_to_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<LedgerRecord> {
        let state_str: String = row.get(6)?;
        let source_tier_str: String = row.get(7)?;
        Ok(LedgerRecord {
            session_id: row.get(0)?,
            cold_unit_path: row.get(1)?,
            cold_unit_bytes: row.get::<_, i64>(2)? as u64,
            source_bytes: row.get::<_, i64>(3)? as u64,
            verify_passed: row.get(4)?,
            collisions: row.get::<_, i64>(5)? as u64,
            state: state_from_str(&state_str).unwrap_or(LedgerState::Archiving),
            source_tier: source_tier_from_str(&source_tier_str).unwrap_or(SourceTier::Hot),
            archived_at_ms: row.get(8)?,
            deleted_at_ms: row.get(9)?,
        })
    }
}

/// 状态在 `Archiving < ArchivedNotDeleted < Deleted` 这条单向线上的序号，
/// 供 [`LedgerStore::has_reached`] 做"是否已完成到或超过"的比较。
///
/// `pub(crate)`：`crate::merge_archive`（§12 merge-archive）合并多个
/// source 目录的 ledger 记录时，需要按"更完整的状态优先"选取，复用同
/// 一套排序，不重新定义一套状态优先级（DRY，避免两处定义漂移）。
pub(crate) fn state_rank(state: LedgerState) -> u8 {
    match state {
        LedgerState::Archiving => 0,
        LedgerState::ArchivedNotDeleted => 1,
        LedgerState::Deleted => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legal_transitions_succeed_in_order() {
        let mut record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        assert_eq!(record.state, LedgerState::Archiving);

        record
            .transition_to(LedgerState::ArchivedNotDeleted)
            .unwrap();
        assert_eq!(record.state, LedgerState::ArchivedNotDeleted);

        record.transition_to(LedgerState::Deleted).unwrap();
        assert_eq!(record.state, LedgerState::Deleted);
    }

    #[test]
    fn illegal_transition_archiving_to_deleted_is_rejected() {
        let mut record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        let result = record.transition_to(LedgerState::Deleted);
        assert!(
            result.is_err(),
            "不能跳过 ArchivedNotDeleted 直接进入 Deleted"
        );
        assert_eq!(record.state, LedgerState::Archiving, "非法转移不应改变状态");
    }

    #[test]
    fn illegal_backward_transition_is_rejected() {
        let mut record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        record
            .transition_to(LedgerState::ArchivedNotDeleted)
            .unwrap();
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

    #[test]
    fn store_upsert_and_get_roundtrip() {
        let store = LedgerStore::open_in_memory().unwrap();
        let mut record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Merged);
        record.cold_unit_path = "/tmp/s1.db".to_string();
        record.cold_unit_bytes = 100;
        record.source_bytes = 2000;
        record.collisions = 3;
        store.upsert(&record).unwrap();

        let fetched = store.get("s1").unwrap().unwrap();
        assert_eq!(fetched, record);
    }

    #[test]
    fn store_get_missing_session_returns_none_not_error() {
        let store = LedgerStore::open_in_memory().unwrap();
        assert_eq!(store.get("nope").unwrap(), None);
    }

    #[test]
    fn store_transition_to_persists_and_rejects_illegal_transition() {
        let store = LedgerStore::open_in_memory().unwrap();
        let record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        store.upsert(&record).unwrap();

        let updated = store
            .transition_to("s1", LedgerState::ArchivedNotDeleted, |r| {
                r.archived_at_ms = Some(1000);
                r.verify_passed = Some(true);
            })
            .unwrap();
        assert_eq!(updated.state, LedgerState::ArchivedNotDeleted);
        assert_eq!(updated.archived_at_ms, Some(1000));

        // 从磁盘重新读回应与刚才 transition_to 返回的一致（写穿）。
        let reloaded = store.get("s1").unwrap().unwrap();
        assert_eq!(reloaded, updated);

        // 非法转移（跳过 ArchivedNotDeleted 直接 Deleted 已经不可能了，
        // 因为已经在 ArchivedNotDeleted；测试从 ArchivedNotDeleted 倒退
        // 回 Archiving 应被拒绝，且不改变磁盘上的记录）。
        let result = store.transition_to("s1", LedgerState::Archiving, |_| {});
        assert!(result.is_err());
        let after_failed_transition = store.get("s1").unwrap().unwrap();
        assert_eq!(
            after_failed_transition.state,
            LedgerState::ArchivedNotDeleted,
            "非法转移失败后不应改变已落盘的状态"
        );
    }

    #[test]
    fn store_transition_to_missing_record_errors() {
        let store = LedgerStore::open_in_memory().unwrap();
        let result = store.transition_to("nope", LedgerState::ArchivedNotDeleted, |_| {});
        assert!(matches!(result, Err(LedgerError::RecordNotFound { .. })));
    }

    #[test]
    fn store_has_reached_reflects_state_progression() {
        let store = LedgerStore::open_in_memory().unwrap();
        assert!(!store.has_reached("s1", LedgerState::Archiving).unwrap());

        let record = LedgerRecord::new_archiving("s1".to_string(), SourceTier::Hot);
        store.upsert(&record).unwrap();
        assert!(store.has_reached("s1", LedgerState::Archiving).unwrap());
        assert!(
            !store
                .has_reached("s1", LedgerState::ArchivedNotDeleted)
                .unwrap()
        );

        store
            .transition_to("s1", LedgerState::ArchivedNotDeleted, |_| {})
            .unwrap();
        assert!(
            store
                .has_reached("s1", LedgerState::ArchivedNotDeleted)
                .unwrap()
        );
        assert!(!store.has_reached("s1", LedgerState::Deleted).unwrap());
    }

    #[test]
    fn store_list_by_state_and_list_all() {
        let store = LedgerStore::open_in_memory().unwrap();
        store
            .upsert(&LedgerRecord::new_archiving(
                "s1".to_string(),
                SourceTier::Hot,
            ))
            .unwrap();
        store
            .upsert(&LedgerRecord::new_archiving(
                "s2".to_string(),
                SourceTier::Hot,
            ))
            .unwrap();
        store
            .transition_to("s2", LedgerState::ArchivedNotDeleted, |_| {})
            .unwrap();

        let all = store.list_all().unwrap();
        assert_eq!(all.len(), 2);

        let archiving = store.list_by_state(LedgerState::Archiving).unwrap();
        assert_eq!(archiving.len(), 1);
        assert_eq!(archiving[0].session_id, "s1");

        let archived_not_deleted = store
            .list_by_state(LedgerState::ArchivedNotDeleted)
            .unwrap();
        assert_eq!(archived_not_deleted.len(), 1);
        assert_eq!(archived_not_deleted[0].session_id, "s2");
    }

    #[test]
    fn store_persists_to_real_file_and_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archiver-ledger.db");
        {
            let store = LedgerStore::open(&path).unwrap();
            store
                .upsert(&LedgerRecord::new_archiving(
                    "s1".to_string(),
                    SourceTier::Hot,
                ))
                .unwrap();
        }
        // 重新打开同一文件，记录应仍在（真正落盘，而非内存态）。
        let reopened = LedgerStore::open(&path).unwrap();
        assert_eq!(reopened.get("s1").unwrap().unwrap().session_id, "s1");
    }
}
