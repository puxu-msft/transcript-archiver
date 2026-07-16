//! 冷单元容器格式定义 + `format_version`。
//!
//! 容器采用**单 SQLite 文件（每 session 一个）**（plan.md §5.1 已定，理由
//! 见该节：复用 rusqlite 连接代码、事务性/崩溃安全/可用 `sqlite3` CLI
//! 直接查看，均为免费能力）。
//!
//! 表设计（**v2**，与 plan.md §5.1 v2 一致——Phase 2 收尾真实数据基准
//! 发现 v1 的 flat 关系行 manifest 会把去重核刚坍缩掉的 O(N²) 副本以
//! 「引用行」形式存回来，导致 AC2 压缩比只有 2.35×；v2 改为把 ref/sse
//! 结构本身也当作「高度重复的 DAG」一样分块 zstd 压缩，详见
//! plan.md §5.1「关键修正」与 record-not-adopted 记录）：
//!
//! ```text
//! cold_meta(k TEXT PRIMARY KEY, v TEXT)
//! object_block(block_id INTEGER PRIMARY KEY, kind TEXT, zstd_blob BLOB)
//! object_index(obj_id INTEGER PRIMARY KEY, hash BLOB UNIQUE, kind TEXT, block_id INTEGER, offset INTEGER, length INTEGER)
//! manifest_entry(entry_id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, ended_at INTEGER, model TEXT, status TEXT, source_tier TEXT)
//! manifest_block(block_id INTEGER PRIMARY KEY, zstd_blob BLOB)
//! manifest_locator(entry_id TEXT PRIMARY KEY, block_id INTEGER, offset INTEGER, length INTEGER)
//! sse_block(block_id INTEGER PRIMARY KEY, zstd_blob BLOB)
//! sse_locator(entry_id TEXT, stage TEXT, attempt_index INTEGER, block_id INTEGER, offset INTEGER, length INTEGER, PRIMARY KEY(entry_id, stage, attempt_index))
//! sse_type_dict(type_id INTEGER PRIMARY KEY, type_name TEXT UNIQUE)
//! ```
//!
//! `object_index` 用整数代理键 `obj_id`（4-8 字节）替代 v1 直接存 32 字节
//! `hash` 做主键——`manifest_block`/`sse_block` 内的引用列表一律用
//! `obj_id`，显著缩小每条引用的体积（这本身也帮助 zstd 在块内找到更多
//! 重复：定长小整数比变长哈希更容易被压缩器识别为重复模式）。
//!
//! `manifest_block`/`sse_block` 的内容是每个 entry 的「ref 结构」（stage →
//! skeleton obj_id + 有序 ref 列表(array_key, obj_id, overlay) + attempt
//! 结构）或「sse 事件列」序列化成 msgpack 后，多个 entry 的 msgpack 帧
//! 顺序拼接、累积到阈值再整体 zstd 压缩——与 `object_block` 的分块策略
//! 完全同构（同型聚簇→累积缓冲→整块压缩），因为**这类结构在相邻 entry
//! 间高度重复（DAG 增量特性）**，值得用同一套「window 内找重复」的能力
//! 折叠掉，而不是当作不可压缩的关系行平铺。

use rusqlite::Connection;
use thiserror::Error;

/// 冷单元格式版本号（`cold_meta` 的 `format_version` 键值）。
///
/// v2（本版本）不兼容 v1（flat manifest_ref/sse_event 关系行，已废弃，
/// 未曾对外发布，无需迁移路径）；`format_version` 分派骨架保留，供未来
/// 出现 v3 时按此模式扩展。
pub const FORMAT_VERSION: i64 = 2;

/// object_block 默认累积阈值（未压缩字节）。
///
/// **阈值敏感性粗测结论（v2 架构下重新验证）**：对真实 session
/// `1a1428a4`（1445 entry）实测 4MB/8MB/16MB 三档冷单元总字节：
/// 4MB=38.93MB、8MB=38.10MB、16MB=37.54MB——三档差异在 ~2.3% 内，与
/// v1 阶段的粗测结论一致（同型聚簇后块内同构冗余已在较小窗口内被大部分
/// 捕获，继续放大窗口边际收益迅速递减）。选择 **8MB** 作为默认阈值：
/// 在「内存峰值有界」与「压缩比」之间的折中点。v2 里
/// `manifest_block`/`sse_block` 复用同一个阈值常量。
pub const DEFAULT_BLOCK_THRESHOLD_BYTES: usize = 8 * 1024 * 1024;

/// SSE raw 字段的内联阈值（字节）：小于该阈值的 raw 直接内联（不经过
/// object pool 的 obj_id 间接层）。
pub const SSE_RAW_INLINE_THRESHOLD_BYTES: usize = 32;

/// 冷单元格式相关的错误。
#[derive(Debug, Error)]
pub enum FormatError {
    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("不支持的冷单元格式版本: {version}（本读取器只兼容 <= {max_supported}）")]
    UnsupportedVersion { version: i64, max_supported: i64 },

    #[error("cold_meta.format_version 的值不是合法整数（冷单元可能已损坏）: {raw:?}")]
    InvalidVersionValue { raw: String },
}

/// 在一个新建的空 sqlite 连接上建立冷单元的全部表结构（v2）。
pub fn create_schema(conn: &Connection) -> Result<(), FormatError> {
    conn.execute_batch(
        "CREATE TABLE cold_meta (k TEXT PRIMARY KEY, v TEXT);
         CREATE TABLE object_block (block_id INTEGER PRIMARY KEY, kind TEXT NOT NULL, zstd_blob BLOB NOT NULL);
         CREATE TABLE object_index (
             obj_id INTEGER PRIMARY KEY,
             hash BLOB NOT NULL UNIQUE,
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
         CREATE TABLE manifest_block (block_id INTEGER PRIMARY KEY, zstd_blob BLOB NOT NULL);
         CREATE TABLE manifest_locator (
             entry_id TEXT PRIMARY KEY,
             block_id INTEGER NOT NULL,
             offset INTEGER NOT NULL,
             length INTEGER NOT NULL,
             FOREIGN KEY (block_id) REFERENCES manifest_block(block_id)
         );
         CREATE TABLE sse_block (block_id INTEGER PRIMARY KEY, zstd_blob BLOB NOT NULL);
         CREATE TABLE sse_locator (
             entry_id TEXT NOT NULL,
             stage TEXT NOT NULL,
             attempt_index INTEGER NOT NULL,
             block_id INTEGER NOT NULL,
             offset INTEGER NOT NULL,
             length INTEGER NOT NULL,
             PRIMARY KEY (entry_id, stage, attempt_index),
             FOREIGN KEY (block_id) REFERENCES sse_block(block_id)
         );
         CREATE TABLE sse_type_dict (type_id INTEGER PRIMARY KEY, type_name TEXT UNIQUE);",
    )?;
    conn.execute(
        "INSERT INTO cold_meta (k, v) VALUES ('format_version', ?1)",
        [FORMAT_VERSION.to_string()],
    )?;
    Ok(())
}

/// 读取一个冷单元文件的 `format_version`，并校验是否在本读取器支持范围内。
///
/// **never-swallow-errors 修复**：版本值解析失败（`cold_meta.format_version`
/// 不是合法整数，通常意味着文件损坏）此前用 `unwrap_or(0)` 静默降级为
/// v0，会让下游代码把一个损坏文件误当作「极旧但兼容」的版本处理，掩盖
/// 真实的损坏状态。现在显式返回 [`FormatError::InvalidVersionValue`]。
pub fn read_format_version(conn: &Connection) -> Result<i64, FormatError> {
    let version: String = conn.query_row(
        "SELECT v FROM cold_meta WHERE k = 'format_version'",
        [],
        |row| row.get(0),
    )?;
    let version: i64 = version
        .parse()
        .map_err(|_| FormatError::InvalidVersionValue { raw: version })?;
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
        assert!(matches!(
            result,
            Err(FormatError::UnsupportedVersion { .. })
        ));
    }

    #[test]
    fn read_format_version_rejects_non_integer_value_instead_of_defaulting_to_zero() {
        // never-swallow-errors 回归护栏：损坏的 format_version 值必须显式
        // 报错，不能被 unwrap_or(0) 静默当作 v0 处理。
        let conn = Connection::open_in_memory().unwrap();
        create_schema(&conn).unwrap();
        conn.execute(
            "UPDATE cold_meta SET v = 'not-a-number' WHERE k = 'format_version'",
            [],
        )
        .unwrap();
        let result = read_format_version(&conn);
        assert!(matches!(
            result,
            Err(FormatError::InvalidVersionValue { .. })
        ));
    }
}
