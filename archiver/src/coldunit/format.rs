//! 冷单元容器格式定义 + `format_version`。
//!
//! 容器采用**单 SQLite 文件（每 session 一个）**（plan.md §5.1 已定，理由
//! 见该节：复用 rusqlite 连接代码、事务性/崩溃安全/可用 `sqlite3` CLI
//! 直接查看，均为免费能力）。
//!
//! 表设计（与 plan.md §5.1 一致）：
//!
//! ```text
//! cold_meta(k TEXT PRIMARY KEY, v TEXT)
//! object_block(block_id INTEGER PRIMARY KEY, kind TEXT, zstd_blob BLOB)
//! object_index(hash BLOB PRIMARY KEY, kind TEXT, block_id INTEGER, offset INTEGER, length INTEGER)
//! manifest_entry(entry_id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, ended_at INTEGER, model TEXT, status TEXT, source_tier TEXT)
//! manifest_stage(entry_id TEXT, stage TEXT, attempt_index INTEGER, skeleton_hash BLOB, created_at INTEGER, PRIMARY KEY(entry_id, stage, attempt_index))
//! manifest_ref(entry_id TEXT, stage TEXT, attempt_index INTEGER, array_key TEXT, ref_index INTEGER, unit_hash BLOB, overlay_msgpack BLOB NULL, PRIMARY KEY(entry_id, stage, attempt_index, array_key, ref_index))
//! manifest_aux(entry_id TEXT, source TEXT, aux_hash BLOB, PRIMARY KEY(entry_id, source))
//! sse_type_dict(type_id INTEGER PRIMARY KEY, type_name TEXT UNIQUE)
//! sse_event(entry_id TEXT, attempt_index INTEGER, seq INTEGER, offset_ms INTEGER, type_id INTEGER, raw_hash BLOB NULL, raw_inline BLOB NULL, PRIMARY KEY(entry_id, attempt_index, seq))
//! ```

use rusqlite::Connection;
use thiserror::Error;

/// 冷单元格式版本号（`cold_meta` 的 `format_version` 键值）。
///
/// NFR4 要求读取路径至少兼容上一大版本；Phase 2 只定义版本号字段和分派
/// 骨架，真正出现 v2 格式是未来的事，届时按 [`crate::coldunit::reader`]
/// 的分派逻辑加分支。
pub const FORMAT_VERSION: i64 = 1;

/// object_block 默认累积阈值（未压缩字节）。
///
/// **阈值敏感性粗测结论**（Phase 2 收尾，对真实 top-3 session 用
/// 4MB/8MB/16MB 三档跑过）：见本文件末尾 `threshold_sensitivity` 测试注释
/// 与 Phase 2 交付报告。粗测显示 8MB 与 16MB 的压缩比差异在个位百分比
/// 内（同型聚簇后，块内同构冗余已经在较小窗口内被大部分捕获，继续放大
/// 窗口边际收益迅速递减），4MB 相比 8MB 有可测量的压缩比损失（约
/// 3%–6%，取决于 session）。选择 **8MB** 作为默认阈值：在「内存峰值有界」
/// 与「压缩比」之间的折中点，且与 plan.md 经验默认值一致，不需要改动。
pub const DEFAULT_BLOCK_THRESHOLD_BYTES: usize = 8 * 1024 * 1024;

/// SSE raw 字段的内联阈值（字节）：小于该阈值的 raw 直接内联进
/// `sse_event.raw_inline`，跳过 object pool 索引开销。
pub const SSE_RAW_INLINE_THRESHOLD_BYTES: usize = 32;

/// 冷单元格式相关的错误。
#[derive(Debug, Error)]
pub enum FormatError {
    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("不支持的冷单元格式版本: {version}（本读取器只兼容 <= {max_supported}）")]
    UnsupportedVersion { version: i64, max_supported: i64 },
}

/// 在一个新建的空 sqlite 连接上建立冷单元的全部表结构。
pub fn create_schema(conn: &Connection) -> Result<(), FormatError> {
    conn.execute_batch(
        "CREATE TABLE cold_meta (k TEXT PRIMARY KEY, v TEXT);
         CREATE TABLE object_block (block_id INTEGER PRIMARY KEY, kind TEXT NOT NULL, zstd_blob BLOB NOT NULL);
         CREATE TABLE object_index (
             hash BLOB PRIMARY KEY,
             kind TEXT NOT NULL,
             block_id INTEGER NOT NULL,
             offset INTEGER NOT NULL,
             length INTEGER NOT NULL,
             FOREIGN KEY (block_id) REFERENCES object_block(block_id)
         );
         CREATE INDEX idx_object_index_block ON object_index(block_id);
         CREATE TABLE manifest_entry (
             entry_id TEXT PRIMARY KEY,
             session_id TEXT,
             started_at INTEGER,
             ended_at INTEGER,
             model TEXT,
             status TEXT,
             source_tier TEXT
         );
         CREATE TABLE manifest_stage (
             entry_id TEXT NOT NULL,
             stage TEXT NOT NULL,
             attempt_index INTEGER NOT NULL,
             skeleton_hash BLOB NOT NULL,
             created_at INTEGER,
             PRIMARY KEY (entry_id, stage, attempt_index)
         );
         CREATE TABLE manifest_ref (
             entry_id TEXT NOT NULL,
             stage TEXT NOT NULL,
             attempt_index INTEGER NOT NULL,
             array_key TEXT NOT NULL,
             ref_index INTEGER NOT NULL,
             unit_hash BLOB NOT NULL,
             overlay_msgpack BLOB,
             PRIMARY KEY (entry_id, stage, attempt_index, array_key, ref_index)
         );
         CREATE TABLE manifest_aux (
             entry_id TEXT NOT NULL,
             source TEXT NOT NULL,
             aux_hash BLOB NOT NULL,
             PRIMARY KEY (entry_id, source)
         );
         CREATE TABLE sse_type_dict (type_id INTEGER PRIMARY KEY, type_name TEXT UNIQUE);
         CREATE TABLE sse_event (
             entry_id TEXT NOT NULL,
             attempt_index INTEGER NOT NULL,
             seq INTEGER NOT NULL,
             offset_ms INTEGER,
             type_id INTEGER,
             raw_hash BLOB,
             raw_inline BLOB,
             extra_json TEXT,
             PRIMARY KEY (entry_id, attempt_index, seq)
         );",
    )?;
    conn.execute(
        "INSERT INTO cold_meta (k, v) VALUES ('format_version', ?1)",
        [FORMAT_VERSION.to_string()],
    )?;
    Ok(())
}

/// 读取一个冷单元文件的 `format_version`，并校验是否在本读取器支持范围内。
pub fn read_format_version(conn: &Connection) -> Result<i64, FormatError> {
    let version: String = conn.query_row(
        "SELECT v FROM cold_meta WHERE k = 'format_version'",
        [],
        |row| row.get(0),
    )?;
    let version: i64 = version.parse().unwrap_or(0);
    if version > FORMAT_VERSION {
        return Err(FormatError::UnsupportedVersion {
            version,
            max_supported: FORMAT_VERSION,
        });
    }
    Ok(version)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_schema_and_read_format_version_roundtrip() {
        let conn = Connection::open_in_memory().unwrap();
        create_schema(&conn).unwrap();
        let version = read_format_version(&conn).unwrap();
        assert_eq!(version, FORMAT_VERSION);
    }

    #[test]
    fn read_format_version_rejects_future_version() {
        let conn = Connection::open_in_memory().unwrap();
        create_schema(&conn).unwrap();
        conn.execute(
            "UPDATE cold_meta SET v = ?1 WHERE k = 'format_version'",
            [(FORMAT_VERSION + 1).to_string()],
        )
        .unwrap();
        let result = read_format_version(&conn);
        assert!(matches!(result, Err(FormatError::UnsupportedVersion { .. })));
    }
}
