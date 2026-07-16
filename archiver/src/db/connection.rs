//! 只读 sqlite 连接封装。
//!
//! 归档器读取的所有源库（HOT `history.db`、TIER-1 `archive.db`、TIER-2
//! `archive-t2-*.db`）在探测/读取阶段都必须以只读方式打开——绝不能意外
//! 写到真实数据文件（`no-accidental-data-loss` 红线）。本模块用 sqlite
//! 的只读 URI（`mode=ro`）从根本上堵死这个风险：只读 URI 下任何写语句
//! 会直接报错，而不是静默失败或误写。
//!
//! 额外设置 `PRAGMA query_only = 1`，在应用层再加一道防线（即使某处误用
//! 可写 URI 打开，也无法在这个连接上执行写语句）。

use std::path::Path;

use rusqlite::Connection;
use thiserror::Error;

/// 只读连接相关的错误。
///
/// never-swallow-errors：所有失败路径都要能被调用方感知、给出可读信息，
/// 而不是 panic 或静默吞掉。
#[derive(Debug, Error)]
pub enum ConnectionError {
    #[error("数据库文件不存在: {path}")]
    NotFound { path: String },

    #[error("无法以只读模式打开数据库 {path}: {source}")]
    OpenFailed {
        path: String,
        #[source]
        source: rusqlite::Error,
    },

    #[error("设置只读 PRAGMA 失败（数据库 {path}）: {source}")]
    PragmaFailed {
        path: String,
        #[source]
        source: rusqlite::Error,
    },
}

/// 以只读模式打开一个 sqlite 数据库文件。
///
/// - 使用 `file:<path>?mode=ro` URI，禁止创建新文件、禁止任何写操作。
/// - 打开后立即设置 `PRAGMA query_only = 1` 作为应用层第二道防线。
/// - 文件不存在时返回明确的 [`ConnectionError::NotFound`]，而不是让 sqlite
///   报出容易被误读的底层错误。
/// - 文件存在但不是合法 sqlite 文件（损坏）时，`Connection::open_with_flags`
///   在 URI 模式下通常在首次访问时才报错；本函数额外执行一次
///   `PRAGMA schema_version` 探测，确保「打开成功」真正代表「可读」，
///   从而把损坏文件的错误提前到这里、返回可读错误而非让调用方在更晚的地方
///   遭遇 panic 或困惑的底层错误。
pub fn open_readonly(path: impl AsRef<Path>) -> Result<Connection, ConnectionError> {
    let path = path.as_ref();
    let path_str = path.display().to_string();

    if !path.exists() {
        return Err(ConnectionError::NotFound { path: path_str });
    }

    // sqlite 只读 URI：mode=ro 禁止创建/写入；immutable 未启用（源库可能被
    // TS 侧并发写入 WAL，不能假设不可变），只在写语句上依赖 mode=ro 的
    // 底层拒绝 + 下面的 PRAGMA query_only 应用层防线。
    let uri = format!("file:{}?mode=ro", path_str);
    let conn = Connection::open_with_flags(
        &uri,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
    )
    .map_err(|source| ConnectionError::OpenFailed {
        path: path_str.clone(),
        source,
    })?;

    conn.pragma_update(None, "query_only", 1)
        .map_err(|source| ConnectionError::PragmaFailed {
            path: path_str.clone(),
            source,
        })?;

    // 探测可读性：损坏的 sqlite 文件在 open 阶段可能不会立刻报错，
    // 第一次真正的页面访问才会暴露问题。用一次轻量查询提前触发。
    conn.pragma_query_value(None, "schema_version", |row| row.get::<_, i64>(0))
        .map_err(|source| ConnectionError::OpenFailed {
            path: path_str,
            source,
        })?;

    Ok(conn)
}

/// 打开一个**可写**连接,并设置 `busy_timeout`,用于删源/GC/回收等写事务。
///
/// R1（在线并发,spec §R1/NFR7）：真实 `history.db` 可能被 copilot-api 服务以
/// WAL 模式并发写入。删源事务需要写锁,若不等待会立即 `SQLITE_BUSY`
/// (`database is locked`) 失败。设一个较长的 `busy_timeout`,让写事务在
/// live 服务两次写入之间的间隙里重试拿锁,而非立即放弃。默认 60s。
pub fn open_readwrite_busy(path: impl AsRef<Path>) -> Result<Connection, ConnectionError> {
    let path = path.as_ref();
    let path_str = path.display().to_string();
    let conn = Connection::open(path).map_err(|source| ConnectionError::OpenFailed {
        path: path_str.clone(),
        source,
    })?;
    conn.busy_timeout(std::time::Duration::from_secs(60))
        .map_err(|source| ConnectionError::PragmaFailed {
            path: path_str,
            source,
        })?;
    Ok(conn)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn open_readonly_missing_file_returns_not_found() {
        let result = open_readonly("/nonexistent/path/does-not-exist.db");
        assert!(matches!(result, Err(ConnectionError::NotFound { .. })));
    }

    #[test]
    fn open_readonly_corrupted_file_returns_error_not_panic() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("corrupt.db");
        {
            let mut f = std::fs::File::create(&path).expect("create corrupt file");
            f.write_all(b"this is not a valid sqlite file at all")
                .expect("write garbage");
        }

        let result = open_readonly(&path);
        assert!(result.is_err(), "corrupted file must error, not panic");
    }

    #[test]
    fn open_readonly_valid_db_sets_query_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("valid.db");
        {
            // 先以读写模式建一个最小合法库。
            let conn = Connection::open(&path).expect("create db");
            conn.execute_batch("CREATE TABLE t(x INTEGER);")
                .expect("create table");
        }

        let conn = open_readonly(&path).expect("open readonly should succeed");
        let query_only: i64 = conn
            .pragma_query_value(None, "query_only", |row| row.get(0))
            .expect("read query_only pragma");
        assert_eq!(query_only, 1);

        // 只读连接上任何写语句都必须失败。
        let write_result = conn.execute("INSERT INTO t(x) VALUES (1)", []);
        assert!(
            write_result.is_err(),
            "write on readonly connection must fail"
        );
    }
}
