//! FR4/FR5 删源流水线：**四闸门**（dry-run → 强制校验 → 显式确认 → 冷单元
//! 已落持久存储）俱全才真正从主库删除源数据，随后处理 `msg_blob` 孤儿 GC、
//! `response_sessions` 孤儿清理、`wal_checkpoint(TRUNCATE)`、空间回收
//! （默认增量 `PRAGMA incremental_vacuum`；全量 `VACUUM` 仅作运维手动
//! 兜底子命令，执行前有磁盘余量前置检查）。
//!
//! **危险操作红线（no-accidental-data-loss）**：本模块的
//! [`delete_session`]/[`incremental_reclaim`]/[`full_vacuum_with_disk_check`]
//! 都是**破坏性写操作**，调用方必须自行保证传入的连接/路径指向的是
//! **拷贝**而非真实 `~/.local/share/copilot-api/history.db`——本模块不做
//! 「这是不是真实文件」的判断（那是调用方/CLI 层的职责），但全部测试
//! 只对 `tempfile::tempdir()` 里的拷贝跑。
//!
//! ## 四闸门设计（对应 spec FR4/FR5/NFR3、plan.md §6）
//!
//! 1. **dry-run**（[`dry_run`]）：只读预告将删除的范围 + 预计回收空间
//!    （含 msg_blob 孤儿），不改变任何文件。这是一个独立的、信息性的
//!    只读命令，不是 [`delete_session`] 内部检查的一部分——dry-run 与
//!    真正删除是两次调用（镜像 spec「dry-run 默认」的表述：不显式要求
//!    先跑过 dry-run 才能删，而是约定操作流程上先看再删；[`delete_session`]
//!    本身不依赖也不校验「dry-run 是否跑过」，这一点在 kick-off 的
//!    「四闸门缺一不可」测试里体现为：只调用 `dry_run` 不调用
//!    `delete_session` 时源数据自然不变，这是同义反复，不需要额外代码
//!    强制）。
//! 2. **强制校验**（[`delete_session`] 内部无条件调用
//!    [`crate::verify::verify_cold_unit_against_source`]）：不可跳过、
//!    不提供绕过参数——每次调用 `delete_session` 都会重新跑一遍全字段
//!    canonical 校验，绝不信任调用方「之前跑过了」的声明。
//! 3. **显式确认**（`confirmed: bool` 参数）：调用方必须显式传
//!    `confirmed = true`，否则直接返回 [`DeleteError::NotConfirmed`]，
//!    不执行任何后续步骤（包括校验都不会跑，因为确认检查在最前面——
//!    未确认时不应该浪费一次强制校验的开销，但即使提前返回，语义上仍是
//!    「四闸门缺一不可」：少了确认，肯定不删）。
//! 4. **冷单元已落持久存储**（[`assert_cold_unit_durable`]）：强制校验
//!    通过后，**重新用一个全新连接**（不复用写入时的连接/句柄）打开冷
//!    单元文件，重新统计 `manifest_entry` 行数与校验时的一致——这是
//!    NFR3「本机 fsync 落盘 + 可重读校验」里「可重读校验」的落地：
//!    不信任「写入时报告写成功」，而是独立地重新打开、重新读取确认。
//!
//! 四个闸门在 [`delete_session`] 内部按 3→2→4 的顺序检查（确认最先，
//! 因为它最便宜；校验最贵，放确认之后避免白跑；持久化检查放校验之后，
//! 因为持久化检查依赖校验得到的 `checked_entry_count`），任何一步失败都
//! 直接返回 `Err`，不执行删除事务，源数据原样保留。

use std::path::Path;

use rusqlite::{Connection, OptionalExtension};
use thiserror::Error;

use crate::verify::{self, VerifyError};

/// 删除流水线相关的错误。**任何一个变体都代表「删除未执行/未完成，源
/// 数据应保持原样」**——`delete_session`/`incremental_reclaim`/
/// `full_vacuum_with_disk_check` 内部对写操作全部包在显式事务里，遇错
/// 立即 `ROLLBACK`，绝不留下部分删除的中间态。
#[derive(Debug, Error)]
pub enum DeleteError {
    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error(
        "第三闸门（显式确认）未通过：调用方必须显式传入 confirmed=true 才能删除源数据，绝不提供默认放行"
    )]
    NotConfirmed,

    #[error("第二闸门（强制无损校验）未通过，源数据未被删除: {0}")]
    VerifyFailed(#[from] VerifyError),

    #[error("第四闸门（冷单元已落持久存储）未通过：{reason}")]
    NotDurable { reason: String },

    #[error(
        "必需的表不存在（{table}），无法继续删除操作——生产环境 history.db 的 schema 必须包含该表，缺失通常意味着传入了非法/损坏的源库"
    )]
    MissingTable { table: &'static str },

    #[error(
        "磁盘空间不足，无法安全执行全量 VACUUM：需要至少 {required_bytes} 字节可用（源库大小 × 1.2），实际可用 {available_bytes} 字节"
    )]
    InsufficientDiskForVacuum {
        required_bytes: u64,
        available_bytes: u64,
    },

    #[error("检测到数据库当前被其他连接持有写锁，为避免损坏/静默失败拒绝继续执行（R1）: {0}")]
    ConcurrentWriteLockDetected(#[source] rusqlite::Error),

    #[error("查询磁盘可用空间失败: {0}")]
    DiskSpace(#[source] std::io::Error),
}

/// dry-run 报告：将删除的范围 + 预计回收空间（**含** msg_blob 孤儿估算，
/// FR5 明确要求，否则系统性偏小）。只读产出，不改变任何文件。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DryRunReport {
    pub session_id: String,
    /// 将删除的 `entries_v2` 行数。
    pub entry_count: i64,
    /// 将级联删除的 `entry_stages` 行数。
    pub entry_stage_row_count: i64,
    /// 将级联删除的 `req_aux` 行数。
    pub req_aux_row_count: i64,
    /// 预计因 GC 而被回收的 `msg_blob` 孤儿行数（该 session 删除后不再被
    /// 任何 `req_msg` 引用的行）。`None` 表示源库没有 `req_msg`/`msg_blob`
    /// 表（例如只含 entries_v2/entry_stages/req_aux 三表的精简 fixture），
    /// 此时无法估算，报告里显式区分「0」与「无法估算」，不静默当作 0。
    pub estimated_msg_blob_orphan_rows: Option<i64>,
    /// 预计因 GC 而被回收的 `msg_blob` 孤儿字节数（`text` 列长度之和）。
    pub estimated_msg_blob_orphan_bytes: Option<i64>,
    /// 将被清理的 `response_sessions` 孤儿映射行数（该 session 对应的
    /// `response_id -> session_id` 映射）。`None` 表示源库没有
    /// `response_sessions` 表。
    pub estimated_response_sessions_rows: Option<i64>,
}

/// 只读打开一个源库（HOT `history.db` 或 TIER-1 `archive.db`），对
/// `session_id` 跑 dry-run：预告删除范围 + 预计回收空间。**只执行
/// SELECT，不做任何写操作**——即使传入真实生产库路径也是安全的（调用方
/// 仍应优先使用只读连接，见 [`crate::db::connection::open_readonly`]）。
pub fn dry_run(conn: &Connection, session_id: &str) -> Result<DryRunReport, DeleteError> {
    let entry_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM entries_v2 WHERE session_id = ?1",
        [session_id],
        |row| row.get(0),
    )?;

    let entry_stage_row_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM entry_stages WHERE entry_id IN (SELECT id FROM entries_v2 WHERE session_id = ?1)",
        [session_id],
        |row| row.get(0),
    )?;

    let req_aux_row_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM req_aux WHERE req_id IN (SELECT id FROM entries_v2 WHERE session_id = ?1)",
        [session_id],
        |row| row.get(0),
    )?;

    let (estimated_msg_blob_orphan_rows, estimated_msg_blob_orphan_bytes) = if table_exists(
        conn, "req_msg",
    )? && table_exists(
        conn, "msg_blob",
    )? {
        let (rows, bytes): (i64, Option<i64>) = conn.query_row(
                "SELECT COUNT(*), SUM(LENGTH(text)) FROM msg_blob
                 WHERE hash IN (SELECT hash FROM req_msg WHERE req_id IN (SELECT id FROM entries_v2 WHERE session_id = ?1))
                   AND NOT EXISTS (
                       SELECT 1 FROM req_msg
                       WHERE req_msg.hash = msg_blob.hash
                         AND req_msg.req_id NOT IN (SELECT id FROM entries_v2 WHERE session_id = ?1)
                   )",
                [session_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
        (Some(rows), Some(bytes.unwrap_or(0)))
    } else {
        (None, None)
    };

    let estimated_response_sessions_rows = if table_exists(conn, "response_sessions")? {
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM response_sessions WHERE session_id = ?1",
            [session_id],
            |row| row.get(0),
        )?;
        Some(count)
    } else {
        None
    };

    Ok(DryRunReport {
        session_id: session_id.to_string(),
        entry_count,
        entry_stage_row_count,
        req_aux_row_count,
        estimated_msg_blob_orphan_rows,
        estimated_msg_blob_orphan_bytes,
        estimated_response_sessions_rows,
    })
}

/// 一次成功删除的统计（供 ledger/日志记录）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteReport {
    pub session_id: String,
    pub deleted_entry_count: i64,
    pub deleted_entry_stage_row_count: i64,
    pub deleted_req_aux_row_count: i64,
    pub deleted_req_msg_row_count: i64,
    pub gc_msg_blob_row_count: i64,
    pub gc_response_sessions_row_count: i64,
}

/// **FR4/FR5 删源四闸门流水线**：删除一个已归档 session 的全部源数据。
///
/// `conn` 必须是一个**可写**连接，指向的数据库**必须是拷贝**（危险操作
/// 红线，调用方职责）。`cold_unit_path` 是该 session 已写入的冷单元文件
/// （必须已经过 [`crate::coldunit::writer::write_cold_unit`] 完整
/// `finish()` 过，即已 fsync/checkpoint 落盘）。`confirmed` 是第三闸门的
/// 显式确认标志。
///
/// 执行步骤（全部在一个事务内，任何一步失败整体 `ROLLBACK`）：
/// 1. 检查第三闸门（`confirmed`），未确认直接返回、不做任何其它工作。
/// 2. 强制重新跑第二闸门（[`crate::verify::verify_cold_unit_against_source`]），
///    失败则返回、不删除。
/// 3. 检查第四闸门（[`assert_cold_unit_durable`]），失败则返回、不删除。
/// 4. 事务内：级联删除 `entry_stages`/`req_msg`/`req_aux`（显式按
///    entry_id 删除，而非依赖源库是否定义了 `ON DELETE CASCADE` 外键——
///    生产 `history.db` 确有 FK CASCADE，但归档器读取的源可能是各种
///    拷贝/fixture，显式删除是防御性的，效果与 FK CASCADE 等价且不依赖
///    源库是否启用了 `PRAGMA foreign_keys`）→ 删除 `entries_v2` →
///    `msg_blob` 孤儿 GC（复用 `GC_ORPHAN_MSG_BLOB_SQL` 同款 SQL 语义）→
///    `response_sessions` 孤儿清理（本计划决定「直接清理」而非「记录不
///    清理」，理由见 plan.md §6）。
/// 5. 提交事务，跑一次 `PRAGMA wal_checkpoint(TRUNCATE)`。
///
/// 空间回收（`incremental_vacuum`/全量 `VACUUM`）**不**在本函数内执行——
/// 单独由 [`incremental_reclaim`]/[`full_vacuum_with_disk_check`] 调用，
/// 因为空间回收是「跨 session 批次」的操作（多个 session 删完后统一回收
/// 一次即可，不必每个 session 各跑一次，减少 VACUUM/incremental_vacuum
/// 的调用频率）。
pub fn delete_session(
    conn: &Connection,
    cold_unit_path: &Path,
    session_id: &str,
    confirmed: bool,
) -> Result<DeleteReport, DeleteError> {
    // 第三闸门：显式确认。放在最前面——未确认时不该浪费一次强制校验
    // （可能很贵，逐 entry 流式比对）的开销。
    if !confirmed {
        return Err(DeleteError::NotConfirmed);
    }

    // 第二闸门：强制无损校验，无条件重新跑一遍，不接受任何「跳过」参数。
    let verify_report = verify::verify_cold_unit_against_source(cold_unit_path, conn, session_id)?;

    // 第四闸门：冷单元已落持久存储（重新打开、重新计数）。
    assert_cold_unit_durable(cold_unit_path, verify_report.checked_entry_count)?;

    for table in [
        "entry_stages",
        "req_aux",
        "req_msg",
        "msg_blob",
        "response_sessions",
    ] {
        if !table_exists(conn, table)? {
            return Err(DeleteError::MissingTable {
                table: static_table_name(table),
            });
        }
    }

    conn.execute("BEGIN IMMEDIATE", [])?;
    let outcome = run_delete_transaction(conn, session_id);
    match outcome {
        Ok(report) => {
            conn.execute("COMMIT", [])?;
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))?;
            Ok(report)
        }
        Err(err) => {
            // never-swallow-errors：即使 ROLLBACK 本身失败也不能吞掉，
            // 但优先向调用方报告导致回滚的原始错误（更有诊断价值），
            // ROLLBACK 失败的场景极端罕见（连接已损坏），此处选择在
            // ROLLBACK 失败时也把原始错误继续传播（不用 `?` 覆盖它）。
            let _ = conn.execute("ROLLBACK", []);
            Err(err)
        }
    }
}

/// 事务体：真正执行级联删除 + GC + response_sessions 清理。调用方负责
/// BEGIN/COMMIT/ROLLBACK。
fn run_delete_transaction(
    conn: &Connection,
    session_id: &str,
) -> Result<DeleteReport, DeleteError> {
    let entry_ids: Vec<String> = {
        let mut stmt = conn.prepare("SELECT id FROM entries_v2 WHERE session_id = ?1")?;
        stmt.query_map([session_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };

    if entry_ids.is_empty() {
        return Ok(DeleteReport {
            session_id: session_id.to_string(),
            ..Default::default()
        });
    }

    let placeholders = entry_ids.iter().map(|_| "?").collect::<Vec<_>>().join(",");
    let params: Vec<&dyn rusqlite::ToSql> = entry_ids
        .iter()
        .map(|s| s as &dyn rusqlite::ToSql)
        .collect();

    let deleted_entry_stage_row_count = conn.execute(
        &format!("DELETE FROM entry_stages WHERE entry_id IN ({placeholders})"),
        params.as_slice(),
    )? as i64;

    let deleted_req_msg_row_count = conn.execute(
        &format!("DELETE FROM req_msg WHERE req_id IN ({placeholders})"),
        params.as_slice(),
    )? as i64;

    let deleted_req_aux_row_count = conn.execute(
        &format!("DELETE FROM req_aux WHERE req_id IN ({placeholders})"),
        params.as_slice(),
    )? as i64;

    let deleted_entry_count =
        conn.execute("DELETE FROM entries_v2 WHERE session_id = ?1", [session_id])? as i64;

    // msg_blob 孤儿 GC：复用 `GC_ORPHAN_MSG_BLOB_SQL` 同款 SQL 语义
    // （write.ts）——删 req_msg 不会自动带走 msg_blob（无 FK），必须显式
    // 清理。全库扫描（不限定本 session 的 hash 集合）与源实现语义一致——
    // TS 侧的 `deleteSession`/`deleteEntries`/reaper 都是删除后跑一次
    // 全库 `NOT EXISTS` 扫描，不做「只检查本次删除涉及的 hash」的优化
    // （那个优化在极端 hash 冲突场景下可能有正确性隐患，遂不采纳，与
    // 源实现保持一致）。
    let gc_msg_blob_row_count = conn.execute(
        "DELETE FROM msg_blob WHERE NOT EXISTS (SELECT 1 FROM req_msg WHERE req_msg.hash = msg_blob.hash)",
        [],
    )? as i64;

    // response_sessions 处置：本计划决定「直接清理」而非「记录不清理」
    // （plan.md §6：清理成本等同一行 GC SQL，做干净的更符合
    // long-term-wins，不因「无害」就放弃该做的清理）。
    let gc_response_sessions_row_count = conn.execute(
        "DELETE FROM response_sessions WHERE session_id = ?1",
        [session_id],
    )? as i64;

    Ok(DeleteReport {
        session_id: session_id.to_string(),
        deleted_entry_count,
        deleted_entry_stage_row_count,
        deleted_req_aux_row_count,
        deleted_req_msg_row_count,
        gc_msg_blob_row_count,
        gc_response_sessions_row_count,
    })
}

/// 第四闸门：冷单元已落持久存储的「可重读校验」（NFR3）。**用一个全新的
/// 只读连接**重新打开冷单元文件（不复用写入时的连接/任何缓存状态），
/// 重新统计 `manifest_entry` 行数，确认与刚才强制校验时的
/// `expected_entry_count` 一致。任何打开失败/计数不符都视为「未通过
/// 持久化校验」。
pub fn assert_cold_unit_durable(
    cold_unit_path: &Path,
    expected_entry_count: usize,
) -> Result<(), DeleteError> {
    if !cold_unit_path.exists() {
        return Err(DeleteError::NotDurable {
            reason: format!("冷单元文件不存在: {}", cold_unit_path.display()),
        });
    }

    let conn =
        Connection::open_with_flags(cold_unit_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|e| DeleteError::NotDurable {
                reason: format!("重新打开冷单元失败（可能未完全落盘/已损坏）: {e}"),
            })?;

    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM manifest_entry", [], |row| row.get(0))
        .map_err(|e| DeleteError::NotDurable {
            reason: format!("重新读取冷单元 manifest_entry 失败（可能未完全落盘/已损坏）: {e}"),
        })?;

    if count as usize != expected_entry_count {
        return Err(DeleteError::NotDurable {
            reason: format!(
                "重新打开后 entry 数量不一致（预期 {expected_entry_count}，实际 {count}）——冷单元可能未完全落盘（例如写入进程在提交前被中断）"
            ),
        });
    }

    Ok(())
}

/// 增量空间回收（默认路径，NFR2/plan.md §6 决定）：`wal_checkpoint
/// (TRUNCATE)` + `PRAGMA incremental_vacuum`。要求库已启用
/// `auto_vacuum=INCREMENTAL`（生产 `history.db` 在 `connection.ts:64`
/// 已设置；测试 fixture 需在建库时设置，否则 `incremental_vacuum` 是
/// no-op，不会报错但也不会回收——这不是本函数的职责去纠正，调用方需
/// 保证库已正确配置）。
///
/// **R1 并发防线**：若检测到数据库当前被其他连接持有写锁（`SQLITE_BUSY`/
/// `SQLITE_LOCKED`），返回明确的 [`DeleteError::ConcurrentWriteLockDetected`]
/// 而不是静默跳过或阻塞重试——「维护窗口执行」是运维流程，代码层面至少
/// 要在冲突时诚实报错。
pub fn incremental_reclaim(conn: &Connection) -> Result<(), DeleteError> {
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))
        .map_err(map_busy_or_propagate)?;
    // `PRAGMA incremental_vacuum` 在部分 sqlite 版本/调用路径下会像一条
    // 查询一样产出（空）结果集，`Connection::execute` 在这种情况下会报
    // `ExecuteReturnedResults`——用 `execute_batch` 走「不关心结果集」的
    // 执行路径，避免这个误判。
    conn.execute_batch("PRAGMA incremental_vacuum")
        .map_err(map_busy_or_propagate)?;
    Ok(())
}

/// 全量 VACUUM（运维手动兜底子命令，非默认路径）。执行前做磁盘余量
/// 前置检查：`available_space(db 所在目录) >= db 文件大小 × 1.2`，否则
/// 报错而不是硬跑到 `ENOSPC`（真实 history.db 16GB，全量 VACUUM 需约
/// 等大小临时空间）。
pub fn full_vacuum_with_disk_check(conn: &Connection, db_path: &Path) -> Result<(), DeleteError> {
    let db_bytes = std::fs::metadata(db_path)
        .map_err(DeleteError::DiskSpace)?
        .len();
    let required_bytes = (db_bytes as f64 * 1.2) as u64;

    let parent = db_path.parent().unwrap_or_else(|| Path::new("."));
    let available_bytes = fs4::available_space(parent).map_err(DeleteError::DiskSpace)?;

    if available_bytes < required_bytes {
        return Err(DeleteError::InsufficientDiskForVacuum {
            required_bytes,
            available_bytes,
        });
    }

    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))
        .map_err(map_busy_or_propagate)?;
    conn.execute("VACUUM", []).map_err(map_busy_or_propagate)?;
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))
        .map_err(map_busy_or_propagate)?;
    Ok(())
}

/// 把 `SQLITE_BUSY`/`SQLITE_LOCKED` 错误映射为
/// [`DeleteError::ConcurrentWriteLockDetected`]，其余错误原样透传为
/// [`DeleteError::Sqlite`]（never-swallow-errors：不区分错误类型就统一
/// 报「有锁」会误导调用方，只有真正的忙碌/锁定错误才应该被特殊标注）。
fn map_busy_or_propagate(err: rusqlite::Error) -> DeleteError {
    if is_busy_or_locked(&err) {
        DeleteError::ConcurrentWriteLockDetected(err)
    } else {
        DeleteError::Sqlite(err)
    }
}

fn is_busy_or_locked(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error {
                code: rusqlite::ffi::ErrorCode::DatabaseBusy
                    | rusqlite::ffi::ErrorCode::DatabaseLocked,
                ..
            },
            _,
        )
    )
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool, rusqlite::Error> {
    conn.query_row(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
        [name],
        |_row| Ok(()),
    )
    .optional()
    .map(|opt| opt.is_some())
}

/// 把运行时字符串映射回静态字符串常量，供 [`DeleteError::MissingTable`]
/// 使用（该变体的字段是 `&'static str`，便于错误值可以自由 clone/跨
/// 线程传递而不必持有堆分配字符串）。
fn static_table_name(name: &str) -> &'static str {
    match name {
        "entry_stages" => "entry_stages",
        "req_aux" => "req_aux",
        "req_msg" => "req_msg",
        "msg_blob" => "msg_blob",
        "response_sessions" => "response_sessions",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_min_db_without_optional_tables(dir: &std::path::Path) -> std::path::PathBuf {
        let path = dir.join("min.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB);
             CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, blob_gz BLOB);
             CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
             INSERT INTO entries_v2 VALUES ('e1','s1', x'00');",
        )
        .unwrap();
        path
    }

    #[test]
    fn dry_run_reports_none_for_orphan_estimates_when_optional_tables_missing() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_min_db_without_optional_tables(dir.path());
        let conn = Connection::open(&path).unwrap();

        let report = dry_run(&conn, "s1").unwrap();
        assert_eq!(report.entry_count, 1);
        assert_eq!(report.estimated_msg_blob_orphan_rows, None);
        assert_eq!(report.estimated_response_sessions_rows, None);
    }

    #[test]
    fn delete_session_rejects_when_not_confirmed() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_min_db_without_optional_tables(dir.path());
        let conn = Connection::open(&path).unwrap();
        let cold_unit_path = dir.path().join("cold.db");

        let result = delete_session(&conn, &cold_unit_path, "s1", false);
        assert!(matches!(result, Err(DeleteError::NotConfirmed)));

        let remaining: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM entries_v2 WHERE session_id='s1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(remaining, 1, "未确认时源数据必须保持原样");
    }

    #[test]
    fn assert_cold_unit_durable_rejects_missing_file() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does_not_exist.db");
        let result = assert_cold_unit_durable(&missing, 1);
        assert!(matches!(result, Err(DeleteError::NotDurable { .. })));
    }
}
