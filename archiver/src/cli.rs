//! CLI 子命令。Phase 0 只实现只读的 `status` 子命令：对一个 sqlite 数据库
//! （HOT/TIER-1/TIER-2 拷贝或 fixture）跑基本统计，验证只读连接 + PRAGMA +
//! 依赖打通，不涉及任何写操作。
//!
//! Phase 3 新增 `dry-run`/`archive` 两个子命令（`archive` 默认仍是
//! dry-run 语义，必须显式传 `--confirm` 才会真正删源——CLI 层面的
//! 「显式确认」闸门与 `delete::delete_session` 的 `confirmed` 参数一一
//! 对应，不在 CLI 层引入任何能绕过它的捷径）。

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use rusqlite::Connection;
use thiserror::Error;

use crate::coldunit::writer::write_cold_unit;
use crate::db::connection::{self, ConnectionError};
use crate::db::hot::{HotReadError, list_entry_ids_for_session, read_entry};
use crate::delete::{self, DeleteError};
use crate::ledger::SourceTier;
use crate::model::Entry;
use crate::session_select::{self, SessionSelectConfig, SessionSelectError};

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
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArchiveRunReport {
    pub archived_session_ids: Vec<String>,
    pub deleted_session_ids: Vec<String>,
    pub excluded_split_session_ids: Vec<String>,
}

/// 执行 `archive` 子命令：选出候选 session，逐个写冷单元；若 `confirm`
/// 为真，对每个成功写入且通过强制校验的 session 执行删除四闸门流水线。
///
/// **不做跨 session 的部分失败容忍**：任一 session 写入/删除失败会立即
/// 以 `Err` 中止整个批次（不吞掉、不继续处理下一个 session 后再汇总报
/// 错）——归档器是离线批处理工具，调用方应根据错误信息处理后重跑（NFR6
/// 幂等/可恢复：Phase 5 的 ledger 会记录哪些 session 已完成，让重跑天然
/// 跳过已处理的部分；本 Phase 尚无 ledger 持久化，调用方需自行追踪进度，
/// 已在 kick-off 报告里注明）。
pub fn run_archive(
    hot_db: &std::path::Path,
    tier1_db: Option<&std::path::Path>,
    cutoff_ms: i64,
    cold_unit_dir: &std::path::Path,
    confirm: bool,
) -> Result<ArchiveRunReport, PipelineError> {
    std::fs::create_dir_all(cold_unit_dir)?;

    let selection =
        session_select::select_cold_sessions(hot_db, tier1_db, &SessionSelectConfig { cutoff_ms })?;

    let read_conn = connection::open_readonly(hot_db)?;
    let mut archived_session_ids = Vec::new();
    let mut deleted_session_ids = Vec::new();

    for session_id in &selection.selected_session_ids {
        // **D 性能修复（Phase 5）**：原实现对每个 selected session 都
        // `list_entry_ids`(全库扫描)+ 对全库每 entry `read_entry` 再按
        // session 过滤，复杂度 O(sessions × total_entries)，真实 16GB 库
        // 上不可用。改用 Phase 4 已提供的按 session 直接查询
        // `list_entry_ids_for_session`（`WHERE session_id = ?`，命中索引
        // `idx_entries_v2_session`），复杂度降为 O(sessions × 本 session
        // entry 数)。
        let entries: Vec<Entry> = {
            let ids = list_entry_ids_for_session(&read_conn, session_id)?;
            let mut collected = Vec::with_capacity(ids.len());
            for id in ids {
                collected.push(read_entry(&read_conn, &id)?);
            }
            collected
        };

        let cold_path = cold_unit_dir.join(format!("{session_id}.db"));
        write_cold_unit(&cold_path, session_id, entries.into_iter(), SourceTier::Hot).map_err(
            |source| PipelineError::Write {
                session_id: session_id.clone(),
                source,
            },
        )?;
        archived_session_ids.push(session_id.clone());

        if confirm {
            // 删除四闸门要求一个**可写**连接；只读连接（`read_conn`）
            // 无法执行删除事务，需单独打开一个可写连接。
            let write_conn = Connection::open(hot_db)?;
            delete::delete_session(&write_conn, &cold_path, session_id, true).map_err(
                |source| PipelineError::Delete {
                    session_id: session_id.clone(),
                    source: Box::new(source),
                },
            )?;
            deleted_session_ids.push(session_id.clone());
        }
    }

    Ok(ArchiveRunReport {
        archived_session_ids,
        deleted_session_ids,
        excluded_split_session_ids: selection.excluded_split_session_ids,
    })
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
