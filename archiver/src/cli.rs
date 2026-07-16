//! CLI 子命令。Phase 0 只实现只读的 `status` 子命令：对一个 sqlite 数据库
//! （HOT/TIER-1/TIER-2 拷贝或 fixture）跑基本统计，验证只读连接 + PRAGMA +
//! 依赖打通，不涉及任何写操作。
//!
//! Phase 3 新增 `dry-run`/`archive` 两个子命令（`archive` 默认仍是
//! dry-run 语义，必须显式传 `--confirm` 才会真正删源——CLI 层面的
//! 「显式确认」闸门与 `delete::delete_session` 的 `confirmed` 参数一一
//! 对应，不在 CLI 层引入任何能绕过它的捷径）。
//!
//! Phase 5 E 块：`archive` 接入 [`crate::ledger::LedgerStore`]（每一步
//! 先查 ledger 状态，已完成则跳过，实现幂等重入），新增 `ledger-status`/
//! `resume` 两个子命令（列出 ledger 状态 / 推进卡在中间态的 session），
//! 每个 session 归档完成后打印可观测报告（压缩比/去重率/碰撞数/耗时/
//! 内存峰值，NFR5）。

use std::path::PathBuf;
use std::time::Instant;

use clap::{Parser, Subcommand};
use rusqlite::Connection;
use thiserror::Error;

use crate::coldunit::writer::write_cold_unit;
use crate::db::connection::{self, ConnectionError};
use crate::db::hot::{HotReadError, list_entry_ids_for_session, read_entry};
use crate::delete::{self, DeleteError};
use crate::ledger::{LedgerError, LedgerRecord, LedgerState, LedgerStore, SourceTier};
use crate::session_select::{self, SessionSelectConfig, SessionSelectError};

/// 读取当前进程的峰值常驻内存（`VmHWM`，单位 KB）。Linux-only，零依赖
/// （与 `tests/blocks_bounded_memory_test.rs`/`tests/top3_sessions_
/// benchmark.rs` 同款实现，供 NFR5 可观测报告的「内存峰值」字段使用）。
/// 非 Linux 平台或读取失败返回 `None`（不是错误——可观测性的一个采样
/// 项缺失不应该让整个归档流程失败）。
fn read_vm_hwm_kb() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let digits: String = rest.chars().filter(|c| c.is_ascii_digit()).collect();
            return digits.parse().ok();
        }
    }
    None
}

/// 一个 session 归档的可观测报告（NFR5：压缩比/去重率/碰撞数/耗时/内存
/// 峰值）。
#[derive(Debug, Clone, PartialEq)]
pub struct SessionObservability {
    pub session_id: String,
    pub compression_ratio: Option<f64>,
    /// 去重率 = 1 - unique_object_count / entry_count（entry_count 为 0
    /// 时为 `None`，避免除零；这是一个粗粒度指标，不区分对象类型，
    /// 精确的去重收益量化见 Phase 2 的「剥离前后唯一对象数」对照）。
    pub dedup_rate: Option<f64>,
    pub unique_object_count: usize,
    pub collisions: u64,
    pub elapsed_ms: u128,
    pub vm_hwm_delta_kb: Option<u64>,
}

impl std::fmt::Display for SessionObservability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "session={} 压缩比={} 去重率={} 唯一对象数={} 碰撞数={} 耗时={}ms 内存峰值增量={}",
            self.session_id,
            self.compression_ratio
                .map(|r| format!("{r:.2}x"))
                .unwrap_or_else(|| "n/a".to_string()),
            self.dedup_rate
                .map(|r| format!("{:.1}%", r * 100.0))
                .unwrap_or_else(|| "n/a".to_string()),
            self.unique_object_count,
            self.collisions,
            self.elapsed_ms,
            self.vm_hwm_delta_kb
                .map(|kb| format!("{}KB", kb))
                .unwrap_or_else(|| "n/a".to_string()),
        )
    }
}

#[derive(Debug, Parser)]
#[command(name = "archiver", about = "copilot-api history.db 归档压缩器")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// 对一个 sqlite 数据库文件（HOT/TIER-1/TIER-2 拷贝或 fixture）跑只读统计。
    Status {
        /// 数据库文件路径。
        #[arg(long)]
        db: PathBuf,
    },

    /// 只读预告：按冷却谓词选出候选 session，对每个 session 报告将删除
    /// 的范围 + 预计回收空间。**不改变任何文件**（FR5 dry-run 语义）。
    DryRun {
        /// HOT `history.db` 路径。
        #[arg(long)]
        hot_db: PathBuf,
        /// TIER-1 `archive.db` 路径（用于排除跨层分裂 session，FR3/FR7
        /// 共享不变量）。生产环境应始终提供；省略时会退化为不排除任何
        /// 分裂 session（仅供独立单元测试/无 TIER-1 环境的场景）。
        #[arg(long)]
        tier1_db: Option<PathBuf>,
        /// 冷却截止时间（Unix 毫秒）：早于此时间的 session 才会被选中。
        #[arg(long)]
        cutoff_ms: i64,
    },

    /// 完整归档流程：对冷却谓词选出的每个 session 写冷单元 → 强制校验 →
    /// （若 `--confirm`）删除源数据 + GC + 空间回收。不传 `--confirm`
    /// 时只写冷单元 + 校验，不删除任何源数据（保守默认，避免误删）。
    Archive {
        #[arg(long)]
        hot_db: PathBuf,
        #[arg(long)]
        tier1_db: Option<PathBuf>,
        #[arg(long)]
        cutoff_ms: i64,
        /// 冷单元输出目录（每 session 一个文件，文件名为
        /// `<session_id>.db`）。
        #[arg(long)]
        cold_unit_dir: PathBuf,
        /// 显式确认删除源数据（FR5 删除三/四闸门中的「显式确认」）。
        /// 省略则只写冷单元 + 校验，不删源——这是 CLI 层面的默认安全
        /// 行为，与 `delete::delete_session` 的 `confirmed` 参数直接
        /// 对应，没有任何绕过通道。
        #[arg(long, default_value_t = false)]
        confirm: bool,
        /// ledger sqlite 文件路径（NFR6 幂等/可恢复的持久化状态机）。
        /// 省略则使用 `<cold_unit_dir>/archiver-ledger.db`。
        #[arg(long)]
        ledger_db: Option<PathBuf>,
    },

    /// 列出 ledger 记录的当前状态（按 session_id 排序），供审计/排查。
    LedgerStatus {
        #[arg(long)]
        ledger_db: PathBuf,
    },

    /// 推进卡在中间态（`Archiving`/`ArchivedNotDeleted`）的 session：
    /// 重新对着 HOT/TIER-1 源跑一遍归档流程，ledger 已完成的步骤会被
    /// 跳过（幂等重入，NFR6）。
    Resume {
        #[arg(long)]
        hot_db: PathBuf,
        #[arg(long)]
        tier1_db: Option<PathBuf>,
        #[arg(long)]
        cold_unit_dir: PathBuf,
        #[arg(long)]
        ledger_db: PathBuf,
        #[arg(long, default_value_t = false)]
        confirm: bool,
    },
}

/// `status` 子命令的统计结果。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StatusReport {
    /// 不同 session_id 的数量（`entries_v2.session_id` distinct count）。
    pub session_count: i64,
    /// entry 总数（`entries_v2` 行数）。
    pub entry_count: i64,
    /// `entry_stages` 各 stage 的总字节数（`blob_gz` 长度之和）。
    pub stage_bytes_total: i64,
    /// `entry_stages` 行数。
    pub stage_row_count: i64,
}

impl std::fmt::Display for StatusReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "session 数: {}", self.session_count)?;
        writeln!(f, "entry 数: {}", self.entry_count)?;
        writeln!(f, "entry_stages 行数: {}", self.stage_row_count)?;
        writeln!(f, "entry_stages 字节总数: {}", self.stage_bytes_total)?;
        Ok(())
    }
}

/// `status` 子命令相关的错误。
#[derive(Debug, Error)]
pub enum StatusError {
    #[error(transparent)]
    Connection(#[from] ConnectionError),

    #[error("查询统计信息失败: {0}")]
    Query(#[from] rusqlite::Error),
}

/// 对指定的 sqlite 数据库文件跑只读统计。
///
/// 只依赖 `entries_v2`/`entry_stages` 两张表（HOT 与 TIER-1 直读共享同一
/// schema），若表不存在（例如指向了非本项目 schema 的文件）会通过
/// [`StatusError::Query`] 报出明确错误，而不是 panic。
pub fn run_status(db_path: &std::path::Path) -> Result<StatusReport, StatusError> {
    let conn = connection::open_readonly(db_path)?;
    query_status(&conn)
}

fn query_status(conn: &Connection) -> Result<StatusReport, StatusError> {
    let session_count: i64 = conn.query_row(
        "SELECT COUNT(DISTINCT session_id) FROM entries_v2",
        [],
        |row| row.get(0),
    )?;
    let entry_count: i64 =
        conn.query_row("SELECT COUNT(*) FROM entries_v2", [], |row| row.get(0))?;
    let (stage_row_count, stage_bytes_total): (i64, Option<i64>) = conn.query_row(
        "SELECT COUNT(*), SUM(LENGTH(blob_gz)) FROM entry_stages",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;

    Ok(StatusReport {
        session_count,
        entry_count,
        stage_row_count,
        stage_bytes_total: stage_bytes_total.unwrap_or(0),
    })
}

/// `dry-run`/`archive` 子命令相关的错误。
#[derive(Debug, Error)]
pub enum PipelineError {
    #[error(transparent)]
    SessionSelect(#[from] SessionSelectError),

    #[error(transparent)]
    Connection(#[from] ConnectionError),

    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("读取 HOT entry 失败: {0}")]
    HotRead(#[from] HotReadError),

    #[error("写冷单元失败（session_id={session_id}）: {source}")]
    Write {
        session_id: String,
        #[source]
        source: crate::coldunit::writer::WriteError,
    },

    #[error("dry-run 查询失败（session_id={session_id}）: {source}")]
    DryRun {
        session_id: String,
        #[source]
        source: Box<DeleteError>,
    },

    #[error("删除流水线失败（session_id={session_id}）: {source}")]
    Delete {
        session_id: String,
        #[source]
        source: Box<DeleteError>,
    },

    #[error("创建冷单元输出目录失败: {0}")]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Ledger(#[from] LedgerError),
}

/// `dry-run` 子命令的一次运行报告：按冷却谓词选出的每个 session 各一条
/// [`delete::DryRunReport`]，附带因跨层分裂被排除的 session 列表（诊断
/// 用途）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DryRunRunReport {
    pub session_reports: Vec<delete::DryRunReport>,
    pub excluded_split_session_ids: Vec<String>,
}

/// 执行 `dry-run` 子命令：选出候选 session，逐个跑只读 dry-run。
pub fn run_dry_run(
    hot_db: &std::path::Path,
    tier1_db: Option<&std::path::Path>,
    cutoff_ms: i64,
) -> Result<DryRunRunReport, PipelineError> {
    let selection =
        session_select::select_cold_sessions(hot_db, tier1_db, &SessionSelectConfig { cutoff_ms })?;

    let conn = connection::open_readonly(hot_db)?;
    let mut session_reports = Vec::with_capacity(selection.selected_session_ids.len());
    for session_id in &selection.selected_session_ids {
        let report =
            delete::dry_run(&conn, session_id).map_err(|source| PipelineError::DryRun {
                session_id: session_id.clone(),
                source: Box::new(source),
            })?;
        session_reports.push(report);
    }

    Ok(DryRunRunReport {
        session_reports,
        excluded_split_session_ids: selection.excluded_split_session_ids,
    })
}

/// `archive` 子命令的一次运行报告。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ArchiveRunReport {
    pub archived_session_ids: Vec<String>,
    pub deleted_session_ids: Vec<String>,
    /// 因 ledger 已记录为"已完成到或超过目标状态"而跳过实际工作的
    /// session（NFR6 幂等重入的可观测证据：重跑同一批 session 时，
    /// 已完成的部分应出现在这里而不是重新写/重新删）。
    pub skipped_already_done_session_ids: Vec<String>,
    pub excluded_split_session_ids: Vec<String>,
    /// 每个实际执行了归档写入的 session 的可观测报告（NFR5）。
    pub observability: Vec<SessionObservability>,
}

/// 执行 `archive` 子命令：选出候选 session，逐个写冷单元；若 `confirm`
/// 为真，对每个成功写入且通过强制校验的 session 执行删除四闸门流水线。
///
/// **不做跨 session 的部分失败容忍**：任一 session 写入/删除失败会立即
/// 以 `Err` 中止整个批次（不吞掉、不继续处理下一个 session 后再汇总报
/// 错）——归档器是离线批处理工具，调用方应根据错误信息处理后重跑。
///
/// **Phase 5 E 块（幂等重入，NFR6）**：`ledger_db` 指向持久化的
/// [`crate::ledger::LedgerStore`]。对每个 selected session：
/// - 若 ledger 已记录该 session 达到 `Deleted`（或 `confirm=false` 时
///   达到 `ArchivedNotDeleted`）——本次运行的目标状态已经完成，跳过实际
///   工作（不重新写冷单元、不重新走校验/删除），计入
///   `skipped_already_done_session_ids`。
/// - 否则：写冷单元（`Archiving` → 落盘后 `transition_to
///   ArchivedNotDeleted`），若 `confirm` 则继续删源
///   （`transition_to Deleted`）。
/// - 每步转移前先用 [`LedgerRecord::new_archiving`]/`upsert` 确保记录
///   存在（若 ledger 里还没有这个 session 的记录，先插入一条
///   `Archiving` 状态的记录）。
pub fn run_archive(
    hot_db: &std::path::Path,
    tier1_db: Option<&std::path::Path>,
    cutoff_ms: i64,
    cold_unit_dir: &std::path::Path,
    confirm: bool,
    ledger_db: &std::path::Path,
) -> Result<ArchiveRunReport, PipelineError> {
    std::fs::create_dir_all(cold_unit_dir)?;
    let ledger = LedgerStore::open(ledger_db)?;

    let selection =
        session_select::select_cold_sessions(hot_db, tier1_db, &SessionSelectConfig { cutoff_ms })?;

    let read_conn = connection::open_readonly(hot_db)?;
    let mut archived_session_ids = Vec::new();
    let mut deleted_session_ids = Vec::new();
    let mut skipped_already_done_session_ids = Vec::new();
    let mut observability = Vec::new();

    let target_state = if confirm {
        LedgerState::Deleted
    } else {
        LedgerState::ArchivedNotDeleted
    };

    for session_id in &selection.selected_session_ids {
        // **幂等重入判据**：ledger 已记录该 session 达到本次运行的目标
        // 状态（或更靠后），跳过实际工作——不重新写冷单元、不重新校验/
        // 删源。这是 NFR6 的核心：进程被杀后重跑，已完成的 session 不
        // 应被重复处理。
        if ledger.has_reached(session_id, target_state)? {
            skipped_already_done_session_ids.push(session_id.clone());
            continue;
        }

        let baseline_hwm = read_vm_hwm_kb();
        let start = Instant::now();

        // 若 ledger 里还没有这个 session 的记录（全新归档），先插入一条
        // `Archiving` 状态的记录；若已存在（例如已到 `ArchivedNotDeleted`
        // 但本次要求 `confirm` 删源），保留已有记录，后续直接从
        // `ArchivedNotDeleted` 转移到 `Deleted`，不重新写冷单元。
        let existing = ledger.get(session_id)?;
        let already_archived_not_deleted = matches!(
            existing.as_ref().map(|r| r.state),
            Some(LedgerState::ArchivedNotDeleted) | Some(LedgerState::Deleted)
        );

        let cold_path = cold_unit_dir.join(format!("{session_id}.db"));

        if !already_archived_not_deleted {
            if existing.is_none() {
                ledger.upsert(&LedgerRecord::new_archiving(
                    session_id.clone(),
                    SourceTier::Hot,
                ))?;
            }

            // **D 性能修复（Phase 5）**：原实现对每个 selected session 都
            // `list_entry_ids`(全库扫描)+ 对全库每 entry `read_entry` 再按
            // session 过滤，复杂度 O(sessions × total_entries)，真实 16GB 库
            // 上不可用。改用 Phase 4 已提供的按 session 直接查询
            // `list_entry_ids_for_session`（`WHERE session_id = ?`，命中索引
            // `idx_entries_v2_session`），复杂度降为 O(sessions × 本 session
            // entry 数)。
            // **NFR2 内存有界（AC5 端到端基准发现的真实 bug，本次修复）**：
            // 原实现先把整个 session 的 `Entry` 一次性 `collect` 进
            // `Vec` 再传给 `write_cold_unit`——`write_cold_unit` 本身的
            // 签名是 `I: IntoIterator<Item = Entry>`（流式消费，Phase 2
            // 出口冻结接口），但如果调用方先把全部 entry 物化成 `Vec`
            // 再传入，等于把"流式"的好处在调用方这一层就丢光了。真实
            // 1445-entry 高度重叠会话（`top3_sessions_benchmark.rs` 单独
            // 测孤立路径时内存增量仅 ~278MB）在这条"先 collect 再传入"
            // 的集成路径上把 VmHWM 顶到 8GB+（AC5 端到端基准
            // `ac5_e2e_benchmark.rs` 实测发现，超出 4GB 上限约 2 倍）——
            // 这正是 plan.md §9 强调"只信孤立路径数字会漏掉集成开销
            // 回归"的活例子。修复：改用惰性 `Iterator`（`ids.into_iter()
            // .map(...)`），任意时刻只有"当前正在读取/处理的一个
            // entry"常驻内存，不再让调用方这一层重新引入 O(N) 物化。
            let ids = list_entry_ids_for_session(&read_conn, session_id)?;
            let entry_count = ids.len();
            let entries_iter = ids.into_iter().map(|id| {
                read_entry(&read_conn, &id)
                    .unwrap_or_else(|e| panic!("read_entry({id}) 失败: {e}"))
            });

            let handle = write_cold_unit(&cold_path, session_id, entries_iter, SourceTier::Hot)
                .map_err(|source| PipelineError::Write {
                    session_id: session_id.clone(),
                    source,
                })?;

            let elapsed = start.elapsed();
            let after_hwm = read_vm_hwm_kb();
            let vm_hwm_delta_kb = match (baseline_hwm, after_hwm) {
                (Some(b), Some(a)) => Some(a.saturating_sub(b)),
                _ => None,
            };
            let dedup_rate = if entry_count > 0 {
                Some(1.0 - (handle.stats.unique_object_count as f64 / entry_count as f64).min(1.0))
            } else {
                None
            };

            ledger.transition_to(session_id, LedgerState::ArchivedNotDeleted, |r| {
                r.cold_unit_path = cold_path.display().to_string();
                r.cold_unit_bytes = handle.stats.cold_unit_bytes;
                r.source_bytes = handle.stats.source_bytes;
                r.verify_passed = Some(true);
                r.collisions = handle.stats.collisions;
                r.archived_at_ms = Some(now_unix_ms());
            })?;

            observability.push(SessionObservability {
                session_id: session_id.clone(),
                compression_ratio: handle.stats.compression_ratio(),
                dedup_rate,
                unique_object_count: handle.stats.unique_object_count,
                collisions: handle.stats.collisions,
                elapsed_ms: elapsed.as_millis(),
                vm_hwm_delta_kb,
            });
        }

        archived_session_ids.push(session_id.clone());

        if confirm && !ledger.has_reached(session_id, LedgerState::Deleted)? {
            // 删除四闸门要求一个**可写**连接；只读连接（`read_conn`）
            // 无法执行删除事务，需单独打开一个可写连接。
            let write_conn = Connection::open(hot_db)?;
            delete::delete_session(&write_conn, &cold_path, session_id, true).map_err(
                |source| PipelineError::Delete {
                    session_id: session_id.clone(),
                    source: Box::new(source),
                },
            )?;
            ledger.transition_to(session_id, LedgerState::Deleted, |r| {
                r.deleted_at_ms = Some(now_unix_ms());
            })?;
            deleted_session_ids.push(session_id.clone());
        }
    }

    Ok(ArchiveRunReport {
        archived_session_ids,
        deleted_session_ids,
        skipped_already_done_session_ids,
        excluded_split_session_ids: selection.excluded_split_session_ids,
        observability,
    })
}

fn now_unix_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// `ledger-status` 子命令：列出全部 ledger 记录（按 session_id 排序）。
pub fn run_ledger_status(ledger_db: &std::path::Path) -> Result<Vec<LedgerRecord>, PipelineError> {
    let ledger = LedgerStore::open(ledger_db)?;
    Ok(ledger.list_all()?)
}

/// `resume` 子命令：推进卡在中间态（`Archiving`/`ArchivedNotDeleted`）的
/// session。实现上直接复用 [`run_archive`]（同一套幂等判据），因为
/// "resume" 与"重跑 archive"在语义上是同一件事——ledger 的
/// `has_reached` 判据本身就是幂等重入的核心，不需要另起一套"只处理
/// 中间态"的特殊逻辑（`select_cold_sessions` 选出的候选集是"当前满足
/// 冷却谓词的完整 session 集合"，其中已完成的部分会被 `run_archive`
/// 内部的幂等判据自动跳过，不会重复劳动）。
pub fn run_resume(
    hot_db: &std::path::Path,
    tier1_db: Option<&std::path::Path>,
    cold_unit_dir: &std::path::Path,
    ledger_db: &std::path::Path,
    confirm: bool,
) -> Result<ArchiveRunReport, PipelineError> {
    // resume 不应该受冷却谓词的时间窗口限制——一个已经开始归档
    // （`Archiving`/`ArchivedNotDeleted`）的 session 理应可以被推进到底，
    // 不管它是否仍"冷却"（何况开始归档时它必然已经冷却过一次）。用
    // 一个足够大的 cutoff（当前时间）确保候选集包含所有已冷却过的
    // session，包括 ledger 里记录的中间态 session。
    let cutoff_ms = now_unix_ms();
    run_archive(
        hot_db,
        tier1_db,
        cutoff_ms,
        cold_unit_dir,
        confirm,
        ledger_db,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_min_db(dir: &std::path::Path) -> std::path::PathBuf {
        let path = dir.join("min.db");
        let conn = Connection::open(&path).expect("create db");
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB);
             CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, blob_gz BLOB);
             INSERT INTO entries_v2 VALUES ('e1','s1', x'00');
             INSERT INTO entries_v2 VALUES ('e2','s1', x'00');
             INSERT INTO entries_v2 VALUES ('e3','s2', x'00');
             INSERT INTO entry_stages VALUES ('e1','client_request', x'0102');
             INSERT INTO entry_stages VALUES ('e1','client_response', x'010203');",
        )
        .expect("seed db");
        path
    }

    #[test]
    fn run_status_counts_sessions_entries_and_bytes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = make_min_db(dir.path());

        let report = run_status(&path).expect("status should succeed");
        assert_eq!(report.session_count, 2);
        assert_eq!(report.entry_count, 3);
        assert_eq!(report.stage_row_count, 2);
        assert_eq!(report.stage_bytes_total, 5);
    }

    #[test]
    fn run_status_missing_file_is_readable_error() {
        let result = run_status(std::path::Path::new("/no/such/file.db"));
        assert!(result.is_err());
    }

    #[test]
    fn run_status_wrong_schema_is_readable_error_not_panic() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("wrong_schema.db");
        {
            let conn = Connection::open(&path).expect("create db");
            conn.execute_batch("CREATE TABLE unrelated(x INTEGER);")
                .expect("create table");
        }

        let result = run_status(&path);
        assert!(
            result.is_err(),
            "missing expected tables must error, not panic"
        );
    }
}
