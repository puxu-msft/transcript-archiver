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
//!
//! **终审复核修复（major #1）**：Phase 5 A/B/C 块（多源 verify、分裂
//! session 枚举器、跨层删除+seal 回收）此前只被集成测试驱动，没有任何
//! CLI 命令串起来——`run_archive` 只处理 HOT-only session。这落空了
//! D4/FR7/AC7「吸收三层遗留数据」的硬需求：现网真实存在「只存于
//! TIER-2 seal、HOT 侧已被 TS 级联删除」的 session（3 个真实
//! `archive-t2-*.db`），这类 session 永远不会被 `archive` 命令处理到。
//! 新增 `archive-legacy` 编排命令 + [`run_archive_legacy`]：串起
//! B（`session_select::enumerate_tier_only_split_sessions` +
//! `select_cold_sessions::excluded_split_session_ids`，两者合并才是完整
//! merge worklist）→ merge（`merge::collect_session_entries`，合并三层
//! 为一个有序、去重列表）→ 写冷单元（`SourceTier::Merged`）→ A（多源
//! verify）→ C（`delete::delete_merged_or_legacy_session` 跨层回收，含
//! 删 seal 文件）。

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Instant;

use clap::{Parser, Subcommand};
use rusqlite::{Connection, OptionalExtension};
use thiserror::Error;

use crate::coldunit::writer::{write_cold_unit, write_cold_unit_with_source_bytes};
use crate::config::Config;
use crate::db::connection::{self, ConnectionError};
use crate::db::hot::{HotEntryReader, HotReadError, list_entry_ids_for_session};
use crate::db::seal_reader::{self, SealReadError};
use crate::db::tier1::Tier1ReadError;
use crate::delete::{self, DeleteError, MergedDeleteSources};
use crate::ledger::{LedgerError, LedgerRecord, LedgerState, LedgerStore, SourceTier};
use crate::memory_pressure::{MemoryPressureError, MemoryPressureGate, MemoryPressureMonitor};
use crate::merge::{self, MergeError, MergeSources};
use crate::session_select::{self, SessionSelectConfig, SessionSelectError};
use crate::verify::{IntegrityError, IntegrityReport, VerifyError};

/// **跨 session 并行编排的默认并发度**：`min(CPU 核数, 4)`。
///
/// 默认值仍保守限制启动突发；它只是最大并行提示，不是静态内存策略。
/// [`MemoryPressureGate`] 会在运行中组合 MemAvailable、cgroup 余量和 PSI：
/// elevated 时减少新 session 并发，critical 时停止派发，已开始的 writer/
/// reader 也会在流式边界检查并安全中止。
pub fn default_parallel_jobs() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(4)
}

/// 一个 session 在并行批处理中失败的记录：**不中止整批**（对着 live
/// 库跑，单 session 因 `database is locked`/校验失败/合并冲突等原因
/// 失败时，应跳过它、继续处理其它 session，最后把全部失败汇总报告给
/// 调用方——而不是让整个进程因为一个 session 的问题而提前退出，浪费
/// 掉本批次里其它本可以顺利处理完的 session（never-swallow-errors 的
/// 体现：失败不是被吞掉，而是被显式收集进报告）。
#[derive(Debug)]
pub struct SessionFailure {
    pub session_id: String,
    /// 失败原因的可读描述（`Display` 格式化后的错误链），不保留原始
    /// 错误类型——并行 worker 之间的错误类型在 `run_archive`（
    /// `PipelineError`）与 `run_archive_legacy`（`LegacyArchiveError`）
    /// 之间不同，用统一的字符串描述便于两条编排路径共享同一个失败
    /// 汇总类型，调用方需要更细粒度的错误处理时应改用非并行（串行）
    /// 入口，那里仍返回强类型的 `Result<_, PipelineError>`。
    pub error: String,
}

impl std::fmt::Display for SessionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "session={} 失败: {}", self.session_id, self.error)
    }
}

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
    /// 源读取、去重、写冷单元和冷单元 fsync 的耗时；prepare-only
    /// (`confirm=false`) 时还包含写后强校验，不含任何删除事务。
    pub elapsed_ms: u128,
    /// 删除四闸门耗时，包含删除紧前的完整源对比校验和单 session 删除事务。
    pub delete_elapsed_ms: Option<u128>,
    pub vm_hwm_delta_kb: Option<u64>,
}

impl std::fmt::Display for SessionObservability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "session={} 压缩比={} 去重率={} 唯一对象数={} 碰撞数={} 写入耗时={}ms 删除校验耗时={} 内存峰值增量={}",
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
            self.delete_elapsed_ms
                .map(|ms| format!("{ms}ms"))
                .unwrap_or_else(|| "n/a".to_string()),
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
        #[arg(long, default_value = "archive")]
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
        /// **跨 session 并行度**（多线程打满 CPU，紧急需求）。省略时
        /// 默认 `min(CPU 核数, 4)`（见 [`default_parallel_jobs`]）——
        /// `--jobs` 是最大并行提示；运行时压力门会按 MemAvailable、
        /// cgroup 余量和 PSI 自动降低实际并发，critical 时停止新派发。
        /// 传 `1` 等价于纯串行（但仍走并行编排路径的容错语义——单
        /// session 失败不中止整批，与传统串行 `archive` 行为的核心
        /// 区别，见 [`run_archive_parallel`] 文档）。
        #[arg(long)]
        jobs: Option<usize>,
    },

    /// 列出 ledger 记录的当前状态（按 session_id 排序），供审计/排查。
    LedgerStatus {
        #[arg(long, default_value = "archive/archiver-ledger.db")]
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
        #[arg(long, default_value = "archive")]
        cold_unit_dir: PathBuf,
        /// ledger 文件路径。省略则用 `<cold_unit_dir>/archiver-ledger.db`。
        #[arg(long)]
        ledger_db: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        confirm: bool,
    },

    /// **AC7/FR7 遗留三层吸收编排命令**：枚举跨 HOT/TIER-1/TIER-2 分裂
    /// 或"仅存于 TIER"的 session，合并为完整 session，写冷单元（多源
    /// verify 通过后）→（若 `--confirm`）跨层回收源数据（含删除 TIER-2
    /// seal 独立文件）。默认写冷单元并做强制多源校验但不删除源数据；
    /// 显式 `--confirm` 才会跨层删除/回收。
    ArchiveLegacy {
        /// HOT `history.db` 路径（若某 session 在 HOT 侧完全无残留，
        /// 仍应传入本参数——用于判定"HOT 侧确实没有残留"，而非直接假设）。
        #[arg(long)]
        hot_db: PathBuf,
        /// TIER-1 `archive.db` 路径（枚举分裂/遗留 session 的锚点）。
        #[arg(long)]
        tier1_db: PathBuf,
        /// TIER-2 seal 文件所在目录（通常与 `tier1_db` 同目录）。
        #[arg(long)]
        tier2_dir: PathBuf,
        #[arg(long, default_value = "archive")]
        cold_unit_dir: PathBuf,
        /// ledger 文件路径。省略则用 `<cold_unit_dir>/archiver-ledger.db`。
        #[arg(long)]
        ledger_db: Option<PathBuf>,
        /// 显式确认跨层删除源数据（危险操作红线：只应对拷贝传
        /// `--confirm`）。省略则只写冷单元 + 多源校验，不删除任何源。
        #[arg(long, default_value_t = false)]
        confirm: bool,
        /// 跨 session 并行度，语义同 `Archive` 子命令的 `--jobs`（省略
        /// 时默认 `min(CPU 核数, 4)`，见 [`default_parallel_jobs`]）。
        #[arg(long)]
        jobs: Option<usize>,
    },

    /// **AC6：冷单元完整性校验**——独立于「与源比对」，只检查冷单元
    /// 自身的结构完整性（object_index 逐条 sha256 校验 + 各分块能否
    /// 解压），不需要任何源连接，可在源已删除之后单独对归档产物运行。
    VerifyIntegrity {
        /// 冷单元文件路径。
        #[arg(long)]
        cold_unit: PathBuf,
    },

    /// **plan.md §12（2026-07-16 新增）**：增量内容寻址合并多个冷单元
    /// 归档目录为一个。同一 session 可能被多次归档（如从 `history.db`
    /// 首跑 + 从移走的 `history-v2` 再跑），产生多份冷单元；因内容寻址，
    /// 合并是无损且省空间的并集。只读 source（可多次传入）+ 只写
    /// dest；**不删除任何 source 文件**——合并后是否删除 source 由用户
    /// 手动决定。
    MergeArchive {
        /// source 冷单元归档目录（可多次传入，`--source a --source b`）。
        #[arg(long = "source", required = true)]
        sources: Vec<PathBuf>,
        /// dest 冷单元归档目录（合并结果写入这里；若已存在同名冷单元，
        /// 幂等纳入合并，不报错、不覆盖丢失）。
        #[arg(long)]
        dest: PathBuf,
        /// 跨 session 并行度，语义同 `Archive`/`ArchiveLegacy` 子命令的
        /// `--jobs`（省略时默认 `min(CPU 核数, 4)`）。
        #[arg(long)]
        jobs: Option<usize>,
    },

    /// **孤儿 entry 归档**（`session_id` 为 NULL/空字符串的 entry，
    /// 没有 session 归属，`session_select.rs` 此前显式排除在 `archive`
    /// 选择域之外——本命令补上这条「未来单独的孤儿 entry 处理路径」）。
    ///
    /// 把 HOT 库全部冷却谓词满足的孤儿 entry 归为**一个**合成容器 session
    /// （见 [`crate::session_select::NULL_SESSION_CONTAINER_ID`]）写入一个
    /// 冷单元，强制校验通过后（若 `--confirm`）走四闸门删源——四闸门语义
    /// 与 `archive` 完全一致：dry-run 默认、强制校验、显式确认、冷单元
    /// 已落持久存储，缺一不可。
    ArchiveOrphans {
        /// HOT `history.db` 路径。
        #[arg(long)]
        hot_db: PathBuf,
        /// 冷却截止时间（Unix 毫秒）：早于此时间的孤儿 entry 才会被选中。
        #[arg(long)]
        cutoff_ms: i64,
        #[arg(long, default_value = "archive")]
        cold_unit_dir: PathBuf,
        /// 显式确认删除源数据（四闸门中的「显式确认」）。省略则只写
        /// 冷单元 + 校验，不删源。
        #[arg(long, default_value_t = false)]
        confirm: bool,
        /// ledger sqlite 文件路径。省略则用
        /// `<cold_unit_dir>/archiver-ledger.db`。
        #[arg(long)]
        ledger_db: Option<PathBuf>,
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

/// `verify-integrity` 子命令：只包装 [`crate::verify::verify_cold_unit_integrity`]，
/// 不需要任何源连接（AC6）。
pub fn run_verify_integrity(
    cold_unit_path: &std::path::Path,
) -> Result<IntegrityReport, IntegrityError> {
    crate::verify::verify_cold_unit_integrity(cold_unit_path)
}

/// `merge-archive` 子命令：薄封装，委托 [`crate::merge_archive::run_merge_archive`]
///   + [`crate::merge_archive::merge_ledgers`]（冷单元合并完成后顺带合并
///     source ledger 的审计信息，见该函数文档）。
pub fn run_merge_archive(
    sources: &[PathBuf],
    dest: &std::path::Path,
    jobs: usize,
) -> Result<
    (
        crate::merge_archive::MergeArchiveRunReport,
        Vec<SessionFailure>,
        usize,
    ),
    crate::merge_archive::MergeArchiveError,
> {
    let (report, failures) = crate::merge_archive::run_merge_archive(sources, dest, jobs)?;
    let dest_ledger_path = dest.join("archiver-ledger.db");
    let merged_ledger_count = crate::merge_archive::merge_ledgers(sources, &dest_ledger_path)?;
    Ok((report, failures, merged_ledger_count))
}

/// `archive-orphans` 子命令相关的错误。
#[derive(Debug, Error)]
pub enum ArchiveOrphansError {
    #[error(transparent)]
    SessionSelect(#[from] SessionSelectError),

    #[error(transparent)]
    Connection(#[from] ConnectionError),

    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("读取 HOT entry 失败: {0}")]
    HotRead(#[from] HotReadError),

    #[error("写冷单元失败: {0}")]
    Write(#[from] crate::coldunit::writer::WriteError),

    #[error("强制校验失败: {0}")]
    Verify(Box<VerifyError>),

    #[error("强制校验失败后清理本次冷单元也失败（校验错误: {verify}；清理错误: {cleanup}）")]
    VerifyCleanup {
        verify: Box<VerifyError>,
        #[source]
        cleanup: std::io::Error,
    },

    #[error("删除流水线失败: {0}")]
    Delete(#[from] DeleteError),

    #[error("创建冷单元输出目录失败: {0}")]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Ledger(#[from] LedgerError),

    #[error("内存压力守卫停止孤儿归档: {0}")]
    MemoryPressure(#[from] MemoryPressureError),
}

/// `archive-orphans` 子命令的一次运行报告。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ArchiveOrphansRunReport {
    /// 本次选出的孤儿 entry_id 总数（跨全部链分组累加；0 表示没有满足
    /// 冷却谓词的孤儿，优雅报告为 0，不是错误——见模块级 TDD 要求「空
    /// fixture 优雅报告 0 个」）。
    pub orphan_entry_count: usize,
    /// 本次分出的会话链分组数（现网实测 1 组，通用支持 N 组）。
    pub group_count: usize,
    /// 已归档（写冷单元+校验通过）的生成 session_id 列表。
    pub archived_generated_session_ids: Vec<String>,
    /// 因 ledger 幂等判据已达到目标状态而跳过的生成 session_id 列表。
    pub skipped_already_done_generated_session_ids: Vec<String>,
    pub deleted: bool,
    pub observability: Vec<SessionObservability>,
}

/// `archive-orphans` 子命令：按 `prev_req_id` 无向连通分量把 HOT 库全部
/// 满足冷却谓词的孤儿 entry（`session_id IS NULL OR session_id = ''`）
/// 分组为 N 条逻辑会话链（[`session_select::group_cold_orphan_entries_by_chain`]），
/// 每组生成一个**确定性**合成 session_id（`gen-<sha256(root)前16位>`），
/// 各自写入**独立**冷单元 → 强制校验 →（若 `confirm`）对全部孤儿一次性
/// 走四闸门删源。
///
/// **标记为「生成的」（用户需求核心）**：每个冷单元的 `cold_meta` 额外
/// 存 [`session_select::GENERATED_SESSION_ID_META_KEY`]`=1` +
/// [`session_select::ORIGINAL_SESSION_ID_NULL_META_KEY`]`=1`，供未来
/// 读者辨别「这个 session_id 是归档器合成的组织标签，原始 `entries_v2`
/// 里对应行的 `session_id` 全部是 NULL/空字符串」——**每个 entry 自己的
/// `session_id` 仍在 `manifest_entry` 里原样保留为 NULL/空字符串**，
/// 生成的 id 只是冷单元容器/文件名层面的组织标签，不覆盖任何 entry 的
/// 原始字段（无损性核心，见 `coldunit::writer::write_cold_unit_with_
/// source_bytes_and_extra_meta` 文档）。
///
/// **幂等（NFR6）**：ledger key 用每组的生成 session_id（而非旧版单
/// 容器版的固定 key）——不同组各自独立推进状态机，某组已完成不影响
/// 其它组重跑。
///
/// **删除仍是一次性、跨全部孤儿的批量操作**（谓词
/// `session_id IS NULL OR session_id = ''` 不按组拆分，见
/// [`delete::delete_orphan_chain_groups`] 文档「删除谓词沿用单容器版、
/// 不变」）——但删除前必须**全部**分组的冷单元都校验通过（四闸门第 2
/// 步），任一组失败则整批孤儿都不会被删除。
///
/// **内存有界**：`group_cold_orphan_entries_by_chain` 只读取轻量的
/// `(id, prev_req_id, started_at)` 三元组建图（与 entry 内容大小无关）；
/// 每组内容仍用 [`write_cold_unit_with_source_bytes_and_extra_meta`]
/// 流式消费迭代器写入，不预先把 entry collect 进 `Vec`（与
/// `run_archive` 同款设计取舍，理由见该函数文档「D 性能修复」注释）。
pub fn run_archive_orphans(
    hot_db: &std::path::Path,
    cutoff_ms: i64,
    cold_unit_dir: &std::path::Path,
    confirm: bool,
    ledger_db: &std::path::Path,
) -> Result<ArchiveOrphansRunReport, ArchiveOrphansError> {
    std::fs::create_dir_all(cold_unit_dir)?;
    let ledger = LedgerStore::open(ledger_db)?;
    let pressure_monitor = MemoryPressureMonitor::system(Config::default().memory_pressure);

    let groups =
        session_select::group_cold_orphan_entries_by_chain(hot_db, &SessionSelectConfig { cutoff_ms })?;

    if groups.is_empty() {
        return Ok(ArchiveOrphansRunReport::default());
    }

    let total_orphan_entry_count: usize = groups.iter().map(|g| g.entry_ids.len()).sum();
    let target_state = if confirm {
        LedgerState::Deleted
    } else {
        LedgerState::ArchivedNotDeleted
    };

    let read_conn = connection::open_readonly(hot_db)?;
    let entry_reader = HotEntryReader::new(&read_conn)?;

    let mut archived_generated_session_ids = Vec::new();
    let mut skipped_already_done_generated_session_ids = Vec::new();
    let mut observability = Vec::new();
    // 每组的 (cold_unit_path, entry_ids)：删除步骤需要全部分组的这份
    // 信息（无论是本次运行新写的、还是此前运行已达 ArchivedNotDeleted
    // 的），因为删除是跨全部孤儿的一次性批量操作，见函数文档。
    let mut cold_units_for_delete: Vec<(std::path::PathBuf, Vec<String>)> = Vec::new();

    for group in &groups {
        pressure_monitor.ensure_not_critical()?;
        let generated_id = group.generated_session_id.as_str();

        if ledger.has_reached(generated_id, target_state)? {
            skipped_already_done_generated_session_ids.push(generated_id.to_string());
            let record = ledger
                .get(generated_id)?
                .expect("has_reached 为 true 时记录必须存在");
            cold_units_for_delete.push((
                std::path::PathBuf::from(record.cold_unit_path),
                group.entry_ids.clone(),
            ));
            continue;
        }

        let cold_path = cold_unit_dir.join(format!("{generated_id}.db"));
        let existing = ledger.get(generated_id)?;
        let already_archived_not_deleted = matches!(
            existing.as_ref().map(|r| r.state),
            Some(LedgerState::ArchivedNotDeleted) | Some(LedgerState::Deleted)
        );

        if !already_archived_not_deleted {
            if existing.is_none() {
                ledger.upsert(&LedgerRecord::new_archiving(
                    generated_id.to_string(),
                    SourceTier::Hot,
                ))?;
            }

            let baseline_hwm = read_vm_hwm_kb();
            let start = Instant::now();
            let entry_count = group.entry_ids.len();

            let placeholders = group
                .entry_ids
                .iter()
                .map(|_| "?")
                .collect::<Vec<_>>()
                .join(",");
            let params: Vec<&dyn rusqlite::ToSql> = group
                .entry_ids
                .iter()
                .map(|s| s as &dyn rusqlite::ToSql)
                .collect();
            let head_bytes: i64 = read_conn.query_row(
                &format!("SELECT COALESCE(SUM(LENGTH(blob_gz)), 0) FROM entries_v2 WHERE id IN ({placeholders})"),
                params.as_slice(),
                |row| row.get(0),
            )?;
            let stage_bytes: i64 = read_conn.query_row(
                &format!(
                    "SELECT COALESCE(SUM(LENGTH(blob_gz)), 0) FROM entry_stages WHERE entry_id IN ({placeholders})"
                ),
                params.as_slice(),
                |row| row.get(0),
            )?;
            let compressed_source_bytes = head_bytes + stage_bytes;

            let entries_iter = group.entry_ids.iter().map(|id| {
                entry_reader
                    .read_entry(id)
                    .unwrap_or_else(|e| panic!("read_entry({id}) 失败: {e}"))
            });

            let handle = crate::coldunit::writer::write_cold_unit_with_source_bytes_and_extra_meta(
                &cold_path,
                generated_id,
                entries_iter,
                SourceTier::Hot,
                compressed_source_bytes.max(0) as u64,
                &[
                    (session_select::GENERATED_SESSION_ID_META_KEY, "1"),
                    (session_select::ORIGINAL_SESSION_ID_NULL_META_KEY, "1"),
                ],
            )?;

            if !confirm {
                crate::verify::verify_cold_unit_against_source_for_entry_ids(
                    &cold_path,
                    &read_conn,
                    &group.entry_ids,
                    generated_id,
                )
                .map_err(|source| cleanup_after_orphans_verify_failure(&cold_path, source))?;
            }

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

            ledger.transition_to(generated_id, LedgerState::ArchivedNotDeleted, |r| {
                r.cold_unit_path = cold_path.display().to_string();
                r.cold_unit_bytes = handle.stats.cold_unit_bytes;
                r.source_bytes = handle.stats.source_bytes;
                r.verify_passed = (!confirm).then_some(true);
                r.collisions = handle.stats.collisions;
                r.archived_at_ms = Some(now_unix_ms());
            })?;

            observability.push(SessionObservability {
                session_id: generated_id.to_string(),
                compression_ratio: handle.stats.compression_ratio(),
                dedup_rate,
                unique_object_count: handle.stats.unique_object_count,
                collisions: handle.stats.collisions,
                elapsed_ms: elapsed.as_millis(),
                delete_elapsed_ms: None,
                vm_hwm_delta_kb,
            });
        }

        archived_generated_session_ids.push(generated_id.to_string());
        cold_units_for_delete.push((cold_path, group.entry_ids.clone()));
    }

    let mut deleted = false;
    if confirm {
        let all_deleted = groups
            .iter()
            .map(|g| ledger.has_reached(g.generated_session_id.as_str(), LedgerState::Deleted))
            .collect::<Result<Vec<_>, _>>()?;
        if !all_deleted.iter().all(|&d| d) {
            let delete_start = Instant::now();
            let write_conn = connection::open_readwrite_busy(hot_db)?;
            delete::delete_orphan_chain_groups(&write_conn, &cold_units_for_delete, true)?;
            delete::finalize_delete_batch(&write_conn)?;
            let delete_elapsed_ms = delete_start.elapsed().as_millis();
            for group in &groups {
                if !ledger.has_reached(group.generated_session_id.as_str(), LedgerState::Deleted)? {
                    ledger.transition_to(
                        group.generated_session_id.as_str(),
                        LedgerState::Deleted,
                        |r| {
                            r.verify_passed = Some(true);
                            r.deleted_at_ms = Some(now_unix_ms());
                        },
                    )?;
                }
            }
            for observation in &mut observability {
                observation.delete_elapsed_ms = Some(delete_elapsed_ms);
            }
            deleted = true;
        }
    }

    Ok(ArchiveOrphansRunReport {
        orphan_entry_count: total_orphan_entry_count,
        group_count: groups.len(),
        archived_generated_session_ids,
        skipped_already_done_generated_session_ids,
        deleted,
        observability,
    })
}

fn cleanup_after_orphans_verify_failure(
    cold_path: &std::path::Path,
    verify: VerifyError,
) -> ArchiveOrphansError {
    match std::fs::remove_file(cold_path) {
        Ok(()) => ArchiveOrphansError::Verify(Box::new(verify)),
        Err(cleanup) if cleanup.kind() == std::io::ErrorKind::NotFound => {
            ArchiveOrphansError::Verify(Box::new(verify))
        }
        Err(cleanup) => ArchiveOrphansError::VerifyCleanup {
            verify: Box::new(verify),
            cleanup,
        },
    }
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

    #[error("强制校验失败（session_id={session_id}）: {source}")]
    Verify {
        session_id: String,
        #[source]
        source: Box<VerifyError>,
    },

    #[error(
        "强制校验失败后清理本次冷单元也失败（session_id={session_id}；校验错误: {verify}；清理错误: {cleanup}）"
    )]
    VerifyCleanup {
        session_id: String,
        verify: Box<VerifyError>,
        #[source]
        cleanup: std::io::Error,
    },

    #[error("批次删除维护失败: {0}")]
    DeleteBatchMaintenance(#[from] DeleteError),

    #[error("创建冷单元输出目录失败: {0}")]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Ledger(#[from] LedgerError),

    #[error("创建并行线程池失败（--jobs 参数不合法或系统资源不足）: {0}")]
    ThreadPool(#[from] rayon::ThreadPoolBuildError),

    #[error("内存压力守卫停止当前 session: {0}")]
    MemoryPressure(#[from] MemoryPressureError),
}

fn cleanup_after_verify_failure(
    cold_path: &std::path::Path,
    session_id: &str,
    verify: VerifyError,
) -> PipelineError {
    match std::fs::remove_file(cold_path) {
        Ok(()) => PipelineError::Verify {
            session_id: session_id.to_string(),
            source: Box::new(verify),
        },
        Err(cleanup) if cleanup.kind() == std::io::ErrorKind::NotFound => PipelineError::Verify {
            session_id: session_id.to_string(),
            source: Box::new(verify),
        },
        Err(cleanup) => PipelineError::VerifyCleanup {
            session_id: session_id.to_string(),
            verify: Box::new(verify),
            cleanup,
        },
    }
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
    /// 批次末统一 `msg_blob` GC 和 checkpoint 的耗时。
    pub batch_maintenance_elapsed_ms: Option<u128>,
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
    let entry_reader = HotEntryReader::new(&read_conn)?;
    let mut write_conn = None;
    let mut archived_session_ids = Vec::new();
    let mut deleted_session_ids = Vec::new();
    let mut skipped_already_done_session_ids = Vec::new();
    let mut observability = Vec::new();
    let pressure_monitor = MemoryPressureMonitor::system(Config::default().memory_pressure);

    let target_state = if confirm {
        LedgerState::Deleted
    } else {
        LedgerState::ArchivedNotDeleted
    };

    for session_id in &selection.selected_session_ids {
        pressure_monitor.ensure_not_critical()?;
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
            // `ac5_e2e_benchmark.rs` 实测发现，达到 9.4GB 并触发 OOM）——
            // 这正是 plan.md §9 强调"只信孤立路径数字会漏掉集成开销
            // 回归"的活例子。修复：改用惰性 `Iterator`（`ids.into_iter()
            // .map(...)`），任意时刻只有"当前正在读取/处理的一个
            // entry"常驻内存，不再让调用方这一层重新引入 O(N) 物化。
            let ids = list_entry_ids_for_session(&read_conn, session_id)?;
            let entry_count = ids.len();
            let compressed_source_bytes: i64 = read_conn.query_row(
                "SELECT COALESCE(SUM(LENGTH(e.blob_gz)), 0) + COALESCE((SELECT SUM(LENGTH(s.blob_gz)) FROM entry_stages s WHERE s.entry_id IN (SELECT id FROM entries_v2 WHERE session_id = ?1)), 0) FROM entries_v2 e WHERE e.session_id = ?1",
                [session_id],
                |row| row.get(0),
            )?;
            let entries_iter = ids.into_iter().map(|id| {
                entry_reader
                    .read_entry(&id)
                    .unwrap_or_else(|e| panic!("read_entry({id}) 失败: {e}"))
            });

            let handle = write_cold_unit_with_source_bytes(
                &cold_path,
                session_id,
                entries_iter,
                SourceTier::Hot,
                compressed_source_bytes.max(0) as u64,
            )
            .map_err(|source| PipelineError::Write {
                session_id: session_id.clone(),
                source,
            })?;

            if !confirm {
                crate::verify::verify_cold_unit_against_source(&cold_path, &read_conn, session_id)
                    .map_err(|source| {
                        cleanup_after_verify_failure(&cold_path, session_id, source)
                    })?;
            }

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
                r.verify_passed = (!confirm).then_some(true);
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
                delete_elapsed_ms: None,
                vm_hwm_delta_kb,
            });
        }

        archived_session_ids.push(session_id.clone());

        if confirm && !ledger.has_reached(session_id, LedgerState::Deleted)? {
            // 每个 session 仍保留独立事务和完整四闸门；全表 msg_blob GC 与
            // checkpoint 延迟到批次末统一执行，避免随 session 数重复扫描。
            if write_conn.is_none() {
                write_conn = Some(connection::open_readwrite_busy(hot_db)?);
            }
            let delete_start = Instant::now();
            delete::delete_session_deferred_maintenance(
                write_conn.as_ref().expect("confirm=true 必须创建写连接"),
                &cold_path,
                session_id,
                true,
            )
            .map_err(|source| PipelineError::Delete {
                session_id: session_id.clone(),
                source: Box::new(source),
            })?;
            ledger.transition_to(session_id, LedgerState::Deleted, |r| {
                r.verify_passed = Some(true);
                r.deleted_at_ms = Some(now_unix_ms());
            })?;
            if let Some(observation) = observability
                .iter_mut()
                .find(|observation| observation.session_id == *session_id)
            {
                observation.delete_elapsed_ms = Some(delete_start.elapsed().as_millis());
            }
            deleted_session_ids.push(session_id.clone());
        }
    }

    let batch_maintenance_elapsed_ms = if let Some(write_conn) = &write_conn {
        let maintenance_start = Instant::now();
        delete::finalize_delete_batch(write_conn)?;
        Some(maintenance_start.elapsed().as_millis())
    } else {
        None
    };

    Ok(ArchiveRunReport {
        archived_session_ids,
        deleted_session_ids,
        skipped_already_done_session_ids,
        excluded_split_session_ids: selection.excluded_split_session_ids,
        observability,
        batch_maintenance_elapsed_ms,
    })
}

/// 单个 session 的归档结果（供 [`run_archive_parallel`] 的 worker 闭包
/// 使用；串行入口 [`run_archive`] 出于"保持已冻结行为不变、不引入回归
/// 风险"的考虑，暂不复用本函数——两者的业务逻辑镜像一致，仅连接生命
/// 周期管理方式不同：并行版每个 session 各自开关连接，串行版复用外层
/// 一个只读连接）。
enum ArchivedOutcome {
    Skipped,
    Archived {
        deleted: bool,
        observability: Option<SessionObservability>,
    },
}

/// **跨 session 并行编排的单 session 工作单元**：完整复刻 [`run_archive`]
/// 循环体内一个 session 的处理逻辑，但**自成一体**——独立打开 HOT 只读
/// 连接 + 独立打开 ledger 连接 + （若需要）独立打开可写连接，不与其它
/// 并行 worker 共享任何 `rusqlite::Connection`（`Connection` 本身不是
/// `Sync`，无法跨线程共享同一个连接；`open_readonly`/`LedgerStore::open`
/// 都是轻量操作，每 session 各自打开一次的开销相对于写冷单元本身可
/// 忽略不计）。
fn archive_one_session_isolated(
    hot_db: &std::path::Path,
    session_id: &str,
    cold_unit_dir: &std::path::Path,
    confirm: bool,
    ledger_db: &std::path::Path,
) -> Result<ArchivedOutcome, PipelineError> {
    let ledger = LedgerStore::open(ledger_db)?;
    let target_state = if confirm {
        LedgerState::Deleted
    } else {
        LedgerState::ArchivedNotDeleted
    };

    if ledger.has_reached(session_id, target_state)? {
        return Ok(ArchivedOutcome::Skipped);
    }

    let baseline_hwm = read_vm_hwm_kb();
    let start = Instant::now();

    let existing = ledger.get(session_id)?;
    let already_archived_not_deleted = matches!(
        existing.as_ref().map(|r| r.state),
        Some(LedgerState::ArchivedNotDeleted) | Some(LedgerState::Deleted)
    );

    let cold_path = cold_unit_dir.join(format!("{session_id}.db"));
    let mut observability = None;

    if !already_archived_not_deleted {
        if existing.is_none() {
            ledger.upsert(&LedgerRecord::new_archiving(
                session_id.to_string(),
                SourceTier::Hot,
            ))?;
        }

        let read_conn = connection::open_readonly(hot_db)?;
        let entry_reader = HotEntryReader::new(&read_conn)?;
        let ids = list_entry_ids_for_session(&read_conn, session_id)?;
        let entry_count = ids.len();
        let compressed_source_bytes: i64 = read_conn.query_row(
            "SELECT COALESCE(SUM(LENGTH(e.blob_gz)), 0) + COALESCE((SELECT SUM(LENGTH(s.blob_gz)) FROM entry_stages s WHERE s.entry_id IN (SELECT id FROM entries_v2 WHERE session_id = ?1)), 0) FROM entries_v2 e WHERE e.session_id = ?1",
            [session_id],
            |row| row.get(0),
        )?;
        let entries_iter = ids.into_iter().map(|id| {
            entry_reader
                .read_entry(&id)
                .unwrap_or_else(|e| panic!("read_entry({id}) 失败: {e}"))
        });

        let handle = write_cold_unit_with_source_bytes(
            &cold_path,
            session_id,
            entries_iter,
            SourceTier::Hot,
            compressed_source_bytes.max(0) as u64,
        )
        .map_err(|source| PipelineError::Write {
            session_id: session_id.to_string(),
            source,
        })?;

        if !confirm {
            crate::verify::verify_cold_unit_against_source(&cold_path, &read_conn, session_id)
                .map_err(|source| cleanup_after_verify_failure(&cold_path, session_id, source))?;
        }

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
            r.verify_passed = (!confirm).then_some(true);
            r.collisions = handle.stats.collisions;
            r.archived_at_ms = Some(now_unix_ms());
        })?;

        observability = Some(SessionObservability {
            session_id: session_id.to_string(),
            compression_ratio: handle.stats.compression_ratio(),
            dedup_rate,
            unique_object_count: handle.stats.unique_object_count,
            collisions: handle.stats.collisions,
            elapsed_ms: elapsed.as_millis(),
            delete_elapsed_ms: None,
            vm_hwm_delta_kb,
        });
    }

    let mut deleted = false;
    if confirm && !ledger.has_reached(session_id, LedgerState::Deleted)? {
        let delete_start = Instant::now();
        let write_conn = connection::open_readwrite_busy(hot_db)?;
        delete::delete_session(&write_conn, &cold_path, session_id, true).map_err(|source| {
            PipelineError::Delete {
                session_id: session_id.to_string(),
                source: Box::new(source),
            }
        })?;
        ledger.transition_to(session_id, LedgerState::Deleted, |r| {
            r.verify_passed = Some(true);
            r.deleted_at_ms = Some(now_unix_ms());
        })?;
        if let Some(observation) = observability.as_mut() {
            observation.delete_elapsed_ms = Some(delete_start.elapsed().as_millis());
        }
        deleted = true;
    }

    Ok(ArchivedOutcome::Archived {
        deleted,
        observability,
    })
}

/// **`archive --jobs N` 并行编排入口**：与 [`run_archive`] 选出同一批
/// 候选 session，用一个大小为 `jobs` 的线程池并发处理，session 之间
/// 完全独立（各自打开连接、各自写独立的冷单元文件）。
///
/// **单 session 失败不中止整批（对着 live 库跑的核心诉求）**：某个
/// session 因 `database is locked`（SQLite 写锁竞争）或其它错误失败
/// 时，跳过它、继续处理其它 session，最终把全部失败汇总进返回值的
/// `failures` 字段（对应 CLI 层打印失败列表），而不是让整个进程因
/// 一个 session 的问题而 `Err` 提前退出——这是并行版与串行版
/// [`run_archive`] 在容错语义上的核心差异（串行版仍保留"任一失败即
/// 整批中止"的行为，供需要强一致性中止语义的调用方使用）。
///
/// **内存约束（关键）**：`jobs` 只是上限。共享 [`MemoryPressureGate`]
/// 会在 elevated 压力下把新 session 并发减半，在 critical 压力下停止
/// 派发并把未启动 session 作为可重跑失败返回；writer/reader/merge 还会
/// 在各自流式边界复查，绝不依赖固定 GiB 进程上限。
pub fn run_archive_parallel(
    hot_db: &std::path::Path,
    tier1_db: Option<&std::path::Path>,
    cutoff_ms: i64,
    cold_unit_dir: &std::path::Path,
    confirm: bool,
    ledger_db: &std::path::Path,
    jobs: usize,
) -> Result<(ArchiveRunReport, Vec<SessionFailure>), PipelineError> {
    run_archive_parallel_with_memory_config(
        hot_db,
        tier1_db,
        cutoff_ms,
        cold_unit_dir,
        confirm,
        ledger_db,
        jobs,
        Config::default().memory_pressure,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn run_archive_parallel_with_memory_config(
    hot_db: &std::path::Path,
    tier1_db: Option<&std::path::Path>,
    cutoff_ms: i64,
    cold_unit_dir: &std::path::Path,
    confirm: bool,
    ledger_db: &std::path::Path,
    jobs: usize,
    memory_config: crate::memory_pressure::MemoryPressureConfig,
) -> Result<(ArchiveRunReport, Vec<SessionFailure>), PipelineError> {
    std::fs::create_dir_all(cold_unit_dir)?;
    // ledger 文件必须先存在（建表），worker 线程才能安全地各自
    // `LedgerStore::open` 同一个文件——避免多线程第一次打开时的
    // `CREATE TABLE IF NOT EXISTS` 竞争（虽然 `IF NOT EXISTS` 本身是
    // 幂等的，sqlite 在此仍可能因为并发 DDL 报 `database is locked`；
    // 提前串行建表可以完全避免这类瞬时冲突）。
    let _ = LedgerStore::open(ledger_db)?;

    let selection =
        session_select::select_cold_sessions(hot_db, tier1_db, &SessionSelectConfig { cutoff_ms })?;

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(jobs.max(1))
        .build()
        .map_err(PipelineError::ThreadPool)?;
    let pressure_gate = MemoryPressureGate::system(jobs.max(1), memory_config);

    let archived_session_ids = Mutex::new(Vec::new());
    let deleted_session_ids = Mutex::new(Vec::new());
    let skipped_already_done_session_ids = Mutex::new(Vec::new());
    let observability = Mutex::new(Vec::new());
    let failures = Mutex::new(Vec::new());

    pool.install(|| {
        use rayon::prelude::*;
        selection
            .selected_session_ids
            .par_iter()
            .for_each(|session_id| {
                let _pressure_permit = match pressure_gate.acquire() {
                    Ok(permit) => permit,
                    Err(error) => {
                        failures.lock().unwrap().push(SessionFailure {
                            session_id: session_id.clone(),
                            error: error.to_string(),
                        });
                        return;
                    }
                };
                match archive_one_session_isolated(
                    hot_db,
                    session_id,
                    cold_unit_dir,
                    confirm,
                    ledger_db,
                ) {
                    Ok(ArchivedOutcome::Skipped) => {
                        skipped_already_done_session_ids
                            .lock()
                            .unwrap()
                            .push(session_id.clone());
                    }
                    Ok(ArchivedOutcome::Archived {
                        deleted,
                        observability: obs,
                    }) => {
                        archived_session_ids
                            .lock()
                            .unwrap()
                            .push(session_id.clone());
                        if deleted {
                            deleted_session_ids.lock().unwrap().push(session_id.clone());
                        }
                        if let Some(obs) = obs {
                            observability.lock().unwrap().push(obs);
                        }
                    }
                    Err(err) => {
                        failures.lock().unwrap().push(SessionFailure {
                            session_id: session_id.clone(),
                            error: err.to_string(),
                        });
                    }
                }
            });
    });

    let report = ArchiveRunReport {
        archived_session_ids: archived_session_ids.into_inner().unwrap(),
        deleted_session_ids: deleted_session_ids.into_inner().unwrap(),
        skipped_already_done_session_ids: skipped_already_done_session_ids.into_inner().unwrap(),
        excluded_split_session_ids: selection.excluded_split_session_ids,
        observability: observability.into_inner().unwrap(),
        batch_maintenance_elapsed_ms: None,
    };
    Ok((report, failures.into_inner().unwrap()))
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

/// `archive-legacy` 子命令相关的错误。
#[derive(Debug, Error)]
pub enum LegacyArchiveError {
    #[error(transparent)]
    SessionSelect(#[from] SessionSelectError),

    #[error(transparent)]
    Connection(#[from] ConnectionError),

    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("读取 TIER-1 seal 目录失败: {0}")]
    Io(#[from] std::io::Error),

    #[error(transparent)]
    Ledger(#[from] LedgerError),

    #[error(transparent)]
    Tier1(#[from] Tier1ReadError),

    #[error(transparent)]
    Seal(#[from] SealReadError),

    #[error("合并 session（session_id={session_id}）失败: {source}")]
    Merge {
        session_id: String,
        #[source]
        source: MergeError,
    },

    #[error("写冷单元失败（session_id={session_id}）: {source}")]
    Write {
        session_id: String,
        #[source]
        source: crate::coldunit::writer::WriteError,
    },

    #[error("多源校验失败（session_id={session_id}）: {source}")]
    Verify {
        session_id: String,
        #[source]
        source: Box<VerifyError>,
    },

    #[error(
        "多源校验失败后清理本次冷单元也失败（session_id={session_id}；校验错误: {verify}；清理错误: {cleanup}）"
    )]
    VerifyCleanup {
        session_id: String,
        verify: Box<VerifyError>,
        #[source]
        cleanup: std::io::Error,
    },

    #[error("跨层删除失败（session_id={session_id}）: {source}")]
    Delete {
        session_id: String,
        #[source]
        source: Box<DeleteError>,
    },

    #[error("创建并行线程池失败（--jobs 参数不合法或系统资源不足）: {0}")]
    ThreadPool(#[from] rayon::ThreadPoolBuildError),

    #[error("内存压力守卫停止当前 legacy session: {0}")]
    MemoryPressure(#[from] MemoryPressureError),
}

fn cleanup_after_legacy_verify_failure(
    cold_path: &std::path::Path,
    session_id: &str,
    verify: VerifyError,
) -> LegacyArchiveError {
    match std::fs::remove_file(cold_path) {
        Ok(()) => LegacyArchiveError::Verify {
            session_id: session_id.to_string(),
            source: Box::new(verify),
        },
        Err(cleanup) if cleanup.kind() == std::io::ErrorKind::NotFound => {
            LegacyArchiveError::Verify {
                session_id: session_id.to_string(),
                source: Box::new(verify),
            }
        }
        Err(cleanup) => LegacyArchiveError::VerifyCleanup {
            session_id: session_id.to_string(),
            verify: Box::new(verify),
            cleanup,
        },
    }
}

/// 一个 legacy/split session 吸收的可观测报告。
#[derive(Debug, Clone, PartialEq)]
pub struct LegacySessionReport {
    pub session_id: String,
    pub hot_count: usize,
    pub tier1_count: usize,
    pub tier2_count: usize,
    pub cross_tier_duplicate_count: usize,
    pub compression_ratio: Option<f64>,
    pub collisions: u64,
    /// 本次是否执行了跨层删除（`confirm=true` 且四闸门全过）。
    pub deleted: bool,
}

/// `archive-legacy` 子命令的一次运行报告。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ArchiveLegacyRunReport {
    pub processed_session_ids: Vec<String>,
    pub skipped_already_done_session_ids: Vec<String>,
    pub session_reports: Vec<LegacySessionReport>,
}

/// 在 `tier2_dir` 里查找 session 对应的 seal 文件：优先查 TIER-1
/// `archive.db` 的 `tier2_manifest`（权威索引，`session_select.rs` 模块
/// 文档已确认这是"seal 文件 → session_id"的权威来源），退化为按
/// `archive-t2-<session_id>*.db` 文件名约定扫描目录（兜底：`tier2_
/// manifest` 表若缺失/损坏，仍能靠文件名约定找到 seal 文件，不会因为
/// 索引问题而让一个真实存在的 seal 文件不可见——never-swallow-errors
/// 的另一面：宁可靠两条路径提高召回，也不要因索引单点故障漏掉数据）。
fn resolve_tier2_seal_files(
    tier1_conn: &Connection,
    tier2_dir: &std::path::Path,
    session_id: &str,
) -> Result<Vec<std::path::PathBuf>, LegacyArchiveError> {
    let mut files = std::collections::HashSet::new();

    let has_manifest: bool = tier1_conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tier2_manifest'",
            [],
            |_row| Ok(()),
        )
        .optional()?
        .is_some();
    if has_manifest {
        let mut stmt = tier1_conn
            .prepare("SELECT DISTINCT seal_file FROM tier2_manifest WHERE session_id = ?1")?;
        let names: Vec<String> = stmt
            .query_map([session_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for name in names {
            files.insert(tier2_dir.join(name));
        }
    }

    // 文件名约定兜底：`sealFileNameForSession`（TS 侧）产出
    // `archive-t2-<session-id>.db`（简单 session_id，未触发 lossy
    // sanitize 分支时）。仅在目录存在时扫描，避免对不存在的目录报错。
    if tier2_dir.exists() {
        let expected_name = format!("archive-t2-{session_id}.db");
        let candidate = tier2_dir.join(&expected_name);
        if candidate.exists() {
            files.insert(candidate);
        }
    }

    Ok(files.into_iter().collect())
}

/// 判断一个 seal 文件是否非空（至少含一个 entry）——防御性二次确认：
/// [`resolve_tier2_seal_files`] 可能因文件名约定误判出一个空/损坏的
/// 候选路径，这里只做轻量的"非空"检查过滤掉明显无效的候选。真正精确
/// 的"这个 seal 文件里的 entry 确实属于目标 session"校验由
/// `merge::collect_session_entries` 内部的 `SealEntrySessionMismatch`
/// 守卫兜底（G5 自包含约束，never-swallow-errors：内容不匹配会在合并
/// 阶段显式报错，而不是在这里静默过滤掉真实数据）。
fn seal_file_contains_session(
    seal_path: &std::path::Path,
    _session_id: &str,
) -> Result<bool, LegacyArchiveError> {
    let seal_conn =
        Connection::open_with_flags(seal_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let path_str = seal_path.to_str().unwrap_or_default();
    let entry_ids = seal_reader::read_v2_entry_ids(&seal_conn, path_str)?;
    Ok(!entry_ids.is_empty())
}

/// **AC7/FR7 遗留三层吸收编排**：串起 B（枚举分裂/遗留 session）→
/// merge（合并三层为一个有序去重列表）→ 写冷单元（`SourceTier::Merged`）
/// → A（多源 verify）→（若 `confirm`）C（跨层回收，含删 seal 文件）。
///
/// **worklist 组成**（终审复核明确要求，两类枚举缺一不可）：
/// 1. `session_select::enumerate_tier_only_split_sessions`——只存在于
///    TIER-1/TIER-2、HOT 完全无残留的 session（现网真实场景：TS 侧
///    HOT→TIER-1 迁移/TIER-2 密封后原 HOT 行已被级联删除）。
/// 2. `session_select::select_cold_sessions` 的
///    `excluded_split_session_ids`——HOT 侧仍有残留、但 TIER-1/TIER-2
///    也有残留的分裂 session。
///
/// 两者合并（去重）才是完整 merge worklist——单独用任何一个都会漏掉
/// 一半场景（这正是本次终审复核抓到的 major #1：此前没有任何 CLI 命令
/// 把这两个枚举器接起来喂给 merge+写+verify+回收）。
///
/// **危险红线**：默认（`confirm=false`）只写冷单元 + 校验，不做任何
/// 删除/文件操作；`confirm=true` 时才会调用
/// [`delete::delete_merged_or_legacy_session`]（会物理删除 TIER-2 seal
/// 文件）——调用方必须自行保证 `hot_db`/`tier1_db`/`tier2_dir` 指向的是
/// **拷贝**，本函数不做"是否为真实生产路径"的判断。
///
/// **幂等（NFR6）**：每个 session 先查 `ledger.has_reached`（目标状态
/// 同 `run_archive`：`confirm=false` 时目标 `ArchivedNotDeleted`，
/// `confirm=true` 时目标 `Deleted`），已完成则跳过。
pub fn run_archive_legacy(
    hot_db: &std::path::Path,
    tier1_db: &std::path::Path,
    tier2_dir: &std::path::Path,
    cold_unit_dir: &std::path::Path,
    ledger_db: &std::path::Path,
    confirm: bool,
) -> Result<ArchiveLegacyRunReport, LegacyArchiveError> {
    std::fs::create_dir_all(cold_unit_dir)?;
    let ledger = LedgerStore::open(ledger_db)?;

    // worklist = 两类枚举的并集（去重）。
    let tier_only_ids = session_select::enumerate_tier_only_split_sessions(hot_db, tier1_db)?;
    let selection = session_select::select_cold_sessions(
        hot_db,
        Some(tier1_db),
        &SessionSelectConfig {
            cutoff_ms: now_unix_ms(),
        },
    )?;
    let mut worklist: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for id in tier_only_ids
        .into_iter()
        .chain(selection.excluded_split_session_ids)
    {
        if seen.insert(id.clone()) {
            worklist.push(id);
        }
    }

    let hot_conn = connection::open_readonly(hot_db)?;
    let tier1_conn = connection::open_readonly(tier1_db)?;
    let tier1_seal_dir = tier1_db.parent().unwrap_or(tier2_dir);

    let target_state = if confirm {
        LedgerState::Deleted
    } else {
        LedgerState::ArchivedNotDeleted
    };

    let mut processed_session_ids = Vec::new();
    let mut skipped_already_done_session_ids = Vec::new();
    let mut session_reports = Vec::new();
    let pressure_monitor = MemoryPressureMonitor::system(Config::default().memory_pressure);

    for session_id in &worklist {
        pressure_monitor.ensure_not_critical()?;
        if ledger.has_reached(session_id, target_state)? {
            skipped_already_done_session_ids.push(session_id.clone());
            continue;
        }

        let cold_path = cold_unit_dir.join(format!("{session_id}.db"));
        let existing = ledger.get(session_id)?;
        let already_archived_not_deleted = matches!(
            existing.as_ref().map(|r| r.state),
            Some(LedgerState::ArchivedNotDeleted) | Some(LedgerState::Deleted)
        );

        let seal_files = resolve_tier2_seal_files(&tier1_conn, tier2_dir, session_id)?;
        // 内容层面二次确认（见 `seal_file_contains_session` 文档）：
        // 过滤掉不含任何 entry 的候选（防御性，不影响正确性）。
        let mut confirmed_seal_files = Vec::new();
        for f in seal_files {
            if seal_file_contains_session(&f, session_id)? {
                confirmed_seal_files.push(f);
            }
        }

        // HOT 侧是否有残留：直接查 entries_v2（`enumerate_tier_only_
        // split_sessions` 已保证 tier-only 场景下 HOT 无残留，但
        // `excluded_split_session_ids` 场景下 HOT 可能有残留，这里统一
        // 用查询判定，不依赖调用方分类）。
        let hot_has_rows: bool = hot_conn
            .query_row(
                "SELECT 1 FROM entries_v2 WHERE session_id = ?1 LIMIT 1",
                [session_id.as_str()],
                |_row| Ok(()),
            )
            .optional()?
            .is_some();
        let hot_source = if hot_has_rows { Some(&hot_conn) } else { None };
        let tier1_has_rows: bool = tier1_conn
            .query_row(
                "SELECT 1 FROM entries_v2 WHERE session_id = ?1 LIMIT 1",
                [session_id.as_str()],
                |_row| Ok(()),
            )
            .optional()?
            .is_some();
        let tier1_locator_has_rows: bool = {
            let has_locator_table: bool = tier1_conn
                .query_row(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tier1_locator'",
                    [],
                    |_row| Ok(()),
                )
                .optional()?
                .is_some();
            has_locator_table
                && tier1_conn
                    .query_row(
                        "SELECT 1 FROM tier1_locator WHERE session_id = ?1 LIMIT 1",
                        [session_id.as_str()],
                        |_row| Ok(()),
                    )
                    .optional()?
                    .is_some()
        };
        // **bug 修复（本轮 e2e 基准跑真实 golden seal fixture 时发现）**：
        // 「该 session 是否需要打开 TIER-1 可写连接」不能只看
        // `entries_v2`/`tier1_locator` 是否有残留——`tier2_manifest`
        // 索引行本身也存在 TIER-1 `archive.db` 里（`delete::delete_
        // merged_or_legacy_session` 清理 `tier2_manifest` 的前提正是
        // `sources.tier1` 为 `Some`，见该函数"a) 先清 tier1_conn 的
        // tier2_manifest 行"步骤）。现网真实场景（本测试驱动的
        // golden seal fixture）恰好是"entries_v2/tier1_locator 均无
        // 残留，只有 tier2_manifest 索引"——若只按前两者判断会漏判，
        // 导致 `delete_merged_or_legacy_session` 收到 `tier1: None`，
        // `tier2_manifest` 索引行永远不会被清理（下次枚举时该 session
        // 又会被重新捕获，幂等重入失效）。
        let tier1_manifest_has_rows: bool = {
            let has_manifest_table: bool = tier1_conn
                .query_row(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tier2_manifest'",
                    [],
                    |_row| Ok(()),
                )
                .optional()?
                .is_some();
            has_manifest_table
                && tier1_conn
                    .query_row(
                        "SELECT 1 FROM tier2_manifest WHERE session_id = ?1 LIMIT 1",
                        [session_id.as_str()],
                        |_row| Ok(()),
                    )
                    .optional()?
                    .is_some()
        };
        let tier1_source = if tier1_has_rows || tier1_locator_has_rows || tier1_manifest_has_rows {
            Some((&tier1_conn, tier1_seal_dir))
        } else {
            None
        };

        let mut compression_ratio = None;
        let mut collisions = 0u64;
        let mut hot_count = 0usize;
        let mut tier1_count = 0usize;
        let mut tier2_count = 0usize;
        let mut cross_tier_duplicate_count = 0usize;

        if !already_archived_not_deleted {
            if existing.is_none() {
                ledger.upsert(&LedgerRecord::new_archiving(
                    session_id.clone(),
                    SourceTier::Merged,
                ))?;
            }

            let merge_sources = MergeSources {
                hot: hot_source,
                tier1: tier1_source,
                tier2_seal_files: confirmed_seal_files.clone(),
            };
            let (merged, stats) = merge::collect_session_entries(session_id, &merge_sources)
                .map_err(|source| LegacyArchiveError::Merge {
                    session_id: session_id.clone(),
                    source,
                })?;
            hot_count = stats.hot_count;
            tier1_count = stats.tier1_count;
            tier2_count = stats.tier2_count;
            cross_tier_duplicate_count = stats.cross_tier_duplicate_count;

            let handle = write_cold_unit(&cold_path, session_id, merged, SourceTier::Merged)
                .map_err(|source| LegacyArchiveError::Write {
                    session_id: session_id.clone(),
                    source,
                })?;
            compression_ratio = handle.stats.compression_ratio();
            collisions = handle.stats.collisions;

            // prepare-only 必须在写后完成多源强校验；confirm 模式则由
            // `delete_merged_or_legacy_session` 在真正删除紧前校验，避免
            // 同一实现连续重建整个冷单元两次。
            if !confirm {
                let verify_sources = crate::verify::VerifySources {
                    hot: hot_source,
                    tier1: tier1_source,
                    tier2_seal_files: confirmed_seal_files.clone(),
                };
                crate::verify::verify_cold_unit_against_sources(
                    &cold_path,
                    &verify_sources,
                    session_id,
                )
                .map_err(|source| {
                    cleanup_after_legacy_verify_failure(&cold_path, session_id, source)
                })?;
            }

            ledger.transition_to(session_id, LedgerState::ArchivedNotDeleted, |r| {
                r.cold_unit_path = cold_path.display().to_string();
                r.cold_unit_bytes = handle.stats.cold_unit_bytes;
                r.source_bytes = handle.stats.source_bytes;
                r.verify_passed = (!confirm).then_some(true);
                r.collisions = handle.stats.collisions;
                r.archived_at_ms = Some(now_unix_ms());
            })?;
        }

        processed_session_ids.push(session_id.clone());
        let mut deleted = false;

        if confirm && !ledger.has_reached(session_id, LedgerState::Deleted)? {
            // C 块：跨层回收需要可写连接（HOT/TIER-1 只读连接无法执行
            // 删除事务）。
            let hot_write_conn = if hot_has_rows {
                Some(connection::open_readwrite_busy(hot_db)?)
            } else {
                None
            };
            let tier1_write_conn =
                if tier1_has_rows || tier1_locator_has_rows || tier1_manifest_has_rows {
                    Some(connection::open_readwrite_busy(tier1_db)?)
                } else {
                    None
                };

            let delete_sources = MergedDeleteSources {
                hot: hot_write_conn.as_ref(),
                tier1: tier1_write_conn.as_ref().map(|c| (c, tier1_seal_dir)),
                tier2_seal_files: confirmed_seal_files.clone(),
            };
            delete::delete_merged_or_legacy_session(&cold_path, &delete_sources, session_id, true)
                .map_err(|source| LegacyArchiveError::Delete {
                    session_id: session_id.clone(),
                    source: Box::new(source),
                })?;
            ledger.transition_to(session_id, LedgerState::Deleted, |r| {
                r.verify_passed = Some(true);
                r.deleted_at_ms = Some(now_unix_ms());
            })?;
            deleted = true;
        }

        session_reports.push(LegacySessionReport {
            session_id: session_id.clone(),
            hot_count,
            tier1_count,
            tier2_count,
            cross_tier_duplicate_count,
            compression_ratio,
            collisions,
            deleted,
        });
    }

    Ok(ArchiveLegacyRunReport {
        processed_session_ids,
        skipped_already_done_session_ids,
        session_reports,
    })
}

/// **跨 session 并行编排的单 session 工作单元（`archive-legacy`）**：
/// 完整复刻 [`run_archive_legacy`] 循环体内一个 session 的处理逻辑，
/// 但独立打开 HOT/TIER-1 连接 + 独立打开 ledger 连接——不与其它并行
/// worker 共享任何 `rusqlite::Connection`（理由同
/// [`archive_one_session_isolated`]）。
fn archive_legacy_one_session_isolated(
    hot_db: &std::path::Path,
    tier1_db: &std::path::Path,
    tier2_dir: &std::path::Path,
    session_id: &str,
    cold_unit_dir: &std::path::Path,
    ledger_db: &std::path::Path,
    confirm: bool,
) -> Result<(LegacySessionReport, bool), LegacyArchiveError> {
    let ledger = LedgerStore::open(ledger_db)?;
    let target_state = if confirm {
        LedgerState::Deleted
    } else {
        LedgerState::ArchivedNotDeleted
    };

    let hot_conn = connection::open_readonly(hot_db)?;
    let tier1_conn = connection::open_readonly(tier1_db)?;
    let tier1_seal_dir = tier1_db.parent().unwrap_or(tier2_dir);

    if ledger.has_reached(session_id, target_state)? {
        return Ok((
            LegacySessionReport {
                session_id: session_id.to_string(),
                hot_count: 0,
                tier1_count: 0,
                tier2_count: 0,
                cross_tier_duplicate_count: 0,
                compression_ratio: None,
                collisions: 0,
                deleted: false,
            },
            true, // skipped
        ));
    }

    let cold_path = cold_unit_dir.join(format!("{session_id}.db"));
    let existing = ledger.get(session_id)?;
    let already_archived_not_deleted = matches!(
        existing.as_ref().map(|r| r.state),
        Some(LedgerState::ArchivedNotDeleted) | Some(LedgerState::Deleted)
    );

    let seal_files = resolve_tier2_seal_files(&tier1_conn, tier2_dir, session_id)?;
    let mut confirmed_seal_files = Vec::new();
    for f in seal_files {
        if seal_file_contains_session(&f, session_id)? {
            confirmed_seal_files.push(f);
        }
    }

    let hot_has_rows: bool = hot_conn
        .query_row(
            "SELECT 1 FROM entries_v2 WHERE session_id = ?1 LIMIT 1",
            [session_id],
            |_row| Ok(()),
        )
        .optional()?
        .is_some();
    let hot_source = if hot_has_rows { Some(&hot_conn) } else { None };
    let tier1_has_rows: bool = tier1_conn
        .query_row(
            "SELECT 1 FROM entries_v2 WHERE session_id = ?1 LIMIT 1",
            [session_id],
            |_row| Ok(()),
        )
        .optional()?
        .is_some();
    let tier1_locator_has_rows: bool = {
        let has_locator_table: bool = tier1_conn
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tier1_locator'",
                [],
                |_row| Ok(()),
            )
            .optional()?
            .is_some();
        has_locator_table
            && tier1_conn
                .query_row(
                    "SELECT 1 FROM tier1_locator WHERE session_id = ?1 LIMIT 1",
                    [session_id],
                    |_row| Ok(()),
                )
                .optional()?
                .is_some()
    };
    let tier1_manifest_has_rows: bool = {
        let has_manifest_table: bool = tier1_conn
            .query_row(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tier2_manifest'",
                [],
                |_row| Ok(()),
            )
            .optional()?
            .is_some();
        has_manifest_table
            && tier1_conn
                .query_row(
                    "SELECT 1 FROM tier2_manifest WHERE session_id = ?1 LIMIT 1",
                    [session_id],
                    |_row| Ok(()),
                )
                .optional()?
                .is_some()
    };
    let tier1_source = if tier1_has_rows || tier1_locator_has_rows || tier1_manifest_has_rows {
        Some((&tier1_conn, tier1_seal_dir))
    } else {
        None
    };

    let mut compression_ratio = None;
    let mut collisions = 0u64;
    let mut hot_count = 0usize;
    let mut tier1_count = 0usize;
    let mut tier2_count = 0usize;
    let mut cross_tier_duplicate_count = 0usize;

    if !already_archived_not_deleted {
        if existing.is_none() {
            ledger.upsert(&LedgerRecord::new_archiving(
                session_id.to_string(),
                SourceTier::Merged,
            ))?;
        }

        let merge_sources = MergeSources {
            hot: hot_source,
            tier1: tier1_source,
            tier2_seal_files: confirmed_seal_files.clone(),
        };
        let (merged, stats) =
            merge::collect_session_entries(session_id, &merge_sources).map_err(|source| {
                LegacyArchiveError::Merge {
                    session_id: session_id.to_string(),
                    source,
                }
            })?;
        hot_count = stats.hot_count;
        tier1_count = stats.tier1_count;
        tier2_count = stats.tier2_count;
        cross_tier_duplicate_count = stats.cross_tier_duplicate_count;

        let handle = write_cold_unit(&cold_path, session_id, merged, SourceTier::Merged).map_err(
            |source| LegacyArchiveError::Write {
                session_id: session_id.to_string(),
                source,
            },
        )?;
        compression_ratio = handle.stats.compression_ratio();
        collisions = handle.stats.collisions;

        if !confirm {
            let verify_sources = crate::verify::VerifySources {
                hot: hot_source,
                tier1: tier1_source,
                tier2_seal_files: confirmed_seal_files.clone(),
            };
            crate::verify::verify_cold_unit_against_sources(
                &cold_path,
                &verify_sources,
                session_id,
            )
            .map_err(|source| {
                cleanup_after_legacy_verify_failure(&cold_path, session_id, source)
            })?;
        }

        ledger.transition_to(session_id, LedgerState::ArchivedNotDeleted, |r| {
            r.cold_unit_path = cold_path.display().to_string();
            r.cold_unit_bytes = handle.stats.cold_unit_bytes;
            r.source_bytes = handle.stats.source_bytes;
            r.verify_passed = (!confirm).then_some(true);
            r.collisions = handle.stats.collisions;
            r.archived_at_ms = Some(now_unix_ms());
        })?;
    }

    let mut deleted = false;
    if confirm && !ledger.has_reached(session_id, LedgerState::Deleted)? {
        let hot_write_conn = if hot_has_rows {
            Some(connection::open_readwrite_busy(hot_db)?)
        } else {
            None
        };
        let tier1_write_conn =
            if tier1_has_rows || tier1_locator_has_rows || tier1_manifest_has_rows {
                Some(connection::open_readwrite_busy(tier1_db)?)
            } else {
                None
            };

        let delete_sources = MergedDeleteSources {
            hot: hot_write_conn.as_ref(),
            tier1: tier1_write_conn.as_ref().map(|c| (c, tier1_seal_dir)),
            tier2_seal_files: confirmed_seal_files.clone(),
        };
        delete::delete_merged_or_legacy_session(&cold_path, &delete_sources, session_id, true)
            .map_err(|source| LegacyArchiveError::Delete {
                session_id: session_id.to_string(),
                source: Box::new(source),
            })?;
        ledger.transition_to(session_id, LedgerState::Deleted, |r| {
            r.verify_passed = Some(true);
            r.deleted_at_ms = Some(now_unix_ms());
        })?;
        deleted = true;
    }

    Ok((
        LegacySessionReport {
            session_id: session_id.to_string(),
            hot_count,
            tier1_count,
            tier2_count,
            cross_tier_duplicate_count,
            compression_ratio,
            collisions,
            deleted,
        },
        false, // not skipped
    ))
}

/// **`archive-legacy --jobs N` 并行编排入口**：与 [`run_archive_legacy`]
/// 选出同一个 worklist（两类枚举的并集），用一个大小为 `jobs` 的线程池
/// 并发处理，session 之间完全独立（各自打开 HOT/TIER-1 连接、各自写
/// 独立的冷单元文件）。单 session 失败（如 `database is locked`/合并
/// 冲突/校验失败）不中止整批——跳过、继续处理其它 session，最终汇总进
/// 返回值的 `failures`（语义与 [`run_archive_parallel`] 一致）。
pub fn run_archive_legacy_parallel(
    hot_db: &std::path::Path,
    tier1_db: &std::path::Path,
    tier2_dir: &std::path::Path,
    cold_unit_dir: &std::path::Path,
    ledger_db: &std::path::Path,
    confirm: bool,
    jobs: usize,
) -> Result<(ArchiveLegacyRunReport, Vec<SessionFailure>), LegacyArchiveError> {
    run_archive_legacy_parallel_with_memory_config(
        hot_db,
        tier1_db,
        tier2_dir,
        cold_unit_dir,
        ledger_db,
        confirm,
        jobs,
        Config::default().memory_pressure,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn run_archive_legacy_parallel_with_memory_config(
    hot_db: &std::path::Path,
    tier1_db: &std::path::Path,
    tier2_dir: &std::path::Path,
    cold_unit_dir: &std::path::Path,
    ledger_db: &std::path::Path,
    confirm: bool,
    jobs: usize,
    memory_config: crate::memory_pressure::MemoryPressureConfig,
) -> Result<(ArchiveLegacyRunReport, Vec<SessionFailure>), LegacyArchiveError> {
    std::fs::create_dir_all(cold_unit_dir)?;
    let _ = LedgerStore::open(ledger_db)?; // 提前串行建表，避免并发 DDL 竞争。

    let tier_only_ids = session_select::enumerate_tier_only_split_sessions(hot_db, tier1_db)?;
    let selection = session_select::select_cold_sessions(
        hot_db,
        Some(tier1_db),
        &SessionSelectConfig {
            cutoff_ms: now_unix_ms(),
        },
    )?;
    let mut worklist: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for id in tier_only_ids
        .into_iter()
        .chain(selection.excluded_split_session_ids)
    {
        if seen.insert(id.clone()) {
            worklist.push(id);
        }
    }

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(jobs.max(1))
        .build()
        .map_err(LegacyArchiveError::ThreadPool)?;
    let pressure_gate = MemoryPressureGate::system(jobs.max(1), memory_config);

    let processed_session_ids = Mutex::new(Vec::new());
    let skipped_already_done_session_ids = Mutex::new(Vec::new());
    let session_reports = Mutex::new(Vec::new());
    let failures = Mutex::new(Vec::new());

    pool.install(|| {
        use rayon::prelude::*;
        worklist.par_iter().for_each(|session_id| {
            let _pressure_permit = match pressure_gate.acquire() {
                Ok(permit) => permit,
                Err(error) => {
                    failures.lock().unwrap().push(SessionFailure {
                        session_id: session_id.clone(),
                        error: error.to_string(),
                    });
                    return;
                }
            };
            match archive_legacy_one_session_isolated(
                hot_db,
                tier1_db,
                tier2_dir,
                session_id,
                cold_unit_dir,
                ledger_db,
                confirm,
            ) {
                Ok((_report, true)) => {
                    skipped_already_done_session_ids
                        .lock()
                        .unwrap()
                        .push(session_id.clone());
                }
                Ok((report, false)) => {
                    processed_session_ids
                        .lock()
                        .unwrap()
                        .push(session_id.clone());
                    session_reports.lock().unwrap().push(report);
                }
                Err(err) => {
                    failures.lock().unwrap().push(SessionFailure {
                        session_id: session_id.clone(),
                        error: err.to_string(),
                    });
                }
            }
        });
    });

    let report = ArchiveLegacyRunReport {
        processed_session_ids: processed_session_ids.into_inner().unwrap(),
        skipped_already_done_session_ids: skipped_already_done_session_ids.into_inner().unwrap(),
        session_reports: session_reports.into_inner().unwrap(),
    };
    Ok((report, failures.into_inner().unwrap()))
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
