//! CLI 子命令。Phase 0 只实现只读的 `status` 子命令：对一个 sqlite 数据库
//! （HOT/TIER-1/TIER-2 拷贝或 fixture）跑基本统计，验证只读连接 + PRAGMA +
//! 依赖打通，不涉及任何写操作。

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use rusqlite::Connection;
use thiserror::Error;

use crate::db::connection::{self, ConnectionError};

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
        assert!(result.is_err(), "missing expected tables must error, not panic");
    }
}
