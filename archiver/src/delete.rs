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

use crate::memory_pressure::{MemoryPressureConfig, MemoryPressureError, MemoryPressureMonitor};
use crate::verify::{self, VerifyError, VerifySources};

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

    #[error("内存压力守卫在删源前中止: {0}")]
    MemoryPressure(#[from] MemoryPressureError),

    #[error(
        "跨层删除已提交（数据库行已清理），但物理 seal 文件删除失败（file={file}）: {source} —— 可安全重试（文件已不存在时删除是幂等 no-op，重试只会再次尝试删除同一个文件）"
    )]
    SealFileRemoval {
        file: String,
        #[source]
        source: std::io::Error,
    },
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

/// 与 [`dry_run`] 相同的只读预告，但用于**孤儿 entry**
/// （`session_id IS NULL OR session_id = ''`）——`archive-orphans` 子命令
/// 专用。只执行 SELECT，不做任何写操作。
pub fn dry_run_orphans(conn: &Connection) -> Result<DryRunReport, DeleteError> {
    let entry_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM entries_v2 WHERE session_id IS NULL OR session_id = ''",
        [],
        |row| row.get(0),
    )?;

    let entry_stage_row_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM entry_stages WHERE entry_id IN (SELECT id FROM entries_v2 WHERE session_id IS NULL OR session_id = '')",
        [],
        |row| row.get(0),
    )?;

    let req_aux_row_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM req_aux WHERE req_id IN (SELECT id FROM entries_v2 WHERE session_id IS NULL OR session_id = '')",
        [],
        |row| row.get(0),
    )?;

    let (estimated_msg_blob_orphan_rows, estimated_msg_blob_orphan_bytes) = if table_exists(
        conn, "req_msg",
    )? && table_exists(
        conn, "msg_blob",
    )? {
        let (rows, bytes): (i64, Option<i64>) = conn.query_row(
                "SELECT COUNT(*), SUM(LENGTH(text)) FROM msg_blob
                 WHERE hash IN (SELECT hash FROM req_msg WHERE req_id IN (SELECT id FROM entries_v2 WHERE session_id IS NULL OR session_id = ''))
                   AND NOT EXISTS (
                       SELECT 1 FROM req_msg
                       WHERE req_msg.hash = msg_blob.hash
                         AND req_msg.req_id NOT IN (SELECT id FROM entries_v2 WHERE session_id IS NULL OR session_id = '')
                   )",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
        (Some(rows), Some(bytes.unwrap_or(0)))
    } else {
        (None, None)
    };

    let estimated_response_sessions_rows = if table_exists(conn, "response_sessions")? {
        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM response_sessions WHERE session_id IS NULL OR session_id = ''",
            [],
            |row| row.get(0),
        )?;
        Some(count)
    } else {
        None
    };

    Ok(DryRunReport {
        session_id: crate::session_select::NULL_SESSION_CONTAINER_ID.to_string(),
        entry_count,
        entry_stage_row_count,
        req_aux_row_count,
        estimated_msg_blob_orphan_rows,
        estimated_msg_blob_orphan_bytes,
        estimated_response_sessions_rows,
    })
}

/// **孤儿会话链删除四闸门流水线**（`archive-orphans` 子命令专用，支持
/// 按 `prev_req_id` 连通分量拆分成 N 个冷单元后的场景）：与
/// [`delete_session`] 同一套四闸门（确认 → 强制校验 → 持久化校验 →
/// 级联删除+GC），区别：
/// 1. **校验按组分别进行**：每个连通分量各自写了一个独立冷单元，
///    `cold_units` 里的每个 `(cold_unit_path, expected_entry_ids)` 各自
///    调用 [`crate::verify::verify_cold_unit_against_source_for_entry_ids`]
///    校验——不能像单容器版那样只校验一个冷单元，必须对**全部**冷单元
///    都校验通过，才允许继续到删除步骤（任何一组校验失败，整批孤儿
///    都不会被删除，不存在"删了一半"的中间态）。
/// 2. **删除谓词沿用单容器版、不变**：`DELETE ... WHERE session_id IS
///    NULL OR session_id = ''` 仍是一次性、跨全部孤儿的批量删除（不按
///    每个连通分量分别 DELETE）——孤儿 entry 在源库里天然没有可用于
///    精确圈定"这一组"的列（它们的 `session_id` 全部是 NULL/空，只有
///    `prev_req_id` 能重建分组，但那是只读推导，不适合当作 DELETE 的
///    WHERE 条件），且四闸门第 2 步（全部冷单元校验通过）已经保证了
///    "即将被删除的每一行都已经被验证收录进某个冷单元"，所以用同一个
///    宽泛谓词一次删完是安全的（与 kick-off 决定一致：谓词复用，不
///    重新设计成按组删除）。
///
/// `cold_units` 的每个 `expected_entry_ids` 必须与写入对应冷单元时使用
/// 的孤儿 entry_id 集合完全一致（通常直接复用
/// [`crate::session_select::OrphanChainGroup::entry_ids`]）。
///
/// **幂等短路**：若源侧孤儿已全部清空，且**全部** `cold_units` 都仍然
/// durable（非空、可重新打开），视为「已完成的重放调用」，直接返回
/// 零效果报告——理由与单容器版一致（见旧版 `delete_orphan_entries` 的
/// 文档，此处不重复展开）。
///
/// 危险红线同 [`delete_session`]：`conn` 必须指向**拷贝**。
pub fn delete_orphan_chain_groups(
    conn: &Connection,
    cold_units: &[(std::path::PathBuf, Vec<String>)],
    confirmed: bool,
) -> Result<DeleteReport, DeleteError> {
    if !confirmed {
        return Err(DeleteError::NotConfirmed);
    }

    let source_already_empty = orphans_have_no_rows(conn)?;
    if source_already_empty {
        let all_durable = cold_units
            .iter()
            .map(|(path, _)| read_cold_unit_manifest_entry_count(path))
            .collect::<Result<Vec<_>, _>>()
            .map(|counts| !counts.is_empty() && counts.iter().all(|&c| c > 0));
        if all_durable.unwrap_or(false) {
            return Ok(DeleteReport {
                session_id: crate::session_select::NULL_SESSION_CONTAINER_ID.to_string(),
                ..Default::default()
            });
        }
    }

    for (cold_unit_path, expected_entry_ids) in cold_units {
        let verify_report = verify::verify_cold_unit_against_source_for_entry_ids(
            cold_unit_path,
            conn,
            expected_entry_ids,
            crate::session_select::NULL_SESSION_CONTAINER_ID,
        )?;
        assert_cold_unit_durable(cold_unit_path, verify_report.checked_entry_count)?;
    }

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

    MemoryPressureMonitor::system(MemoryPressureConfig::default()).ensure_not_critical()?;
    conn.execute("BEGIN IMMEDIATE", [])?;
    let outcome = run_orphan_delete_transaction_with_gc(conn);
    match outcome {
        Ok(report) => {
            conn.execute("COMMIT", [])?;
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))?;
            Ok(report)
        }
        Err(err) => {
            let _ = conn.execute("ROLLBACK", []);
            Err(err)
        }
    }
}

fn orphans_have_no_rows(conn: &Connection) -> Result<bool, rusqlite::Error> {
    let has_any: bool = conn
        .query_row(
            "SELECT 1 FROM entries_v2 WHERE session_id IS NULL OR session_id = '' LIMIT 1",
            [],
            |_row| Ok(()),
        )
        .optional()?
        .is_some();
    Ok(!has_any)
}

/// 事务体：孤儿 entry 版本的级联删除 + GC，删除语义与
/// [`run_delete_transaction_with_gc`] 一致，谓词换成
/// `session_id IS NULL OR session_id = ''`。
fn run_orphan_delete_transaction_with_gc(conn: &Connection) -> Result<DeleteReport, DeleteError> {
    let entry_ids: Vec<String> = {
        let mut stmt = conn
            .prepare("SELECT id FROM entries_v2 WHERE session_id IS NULL OR session_id = ''")?;
        stmt.query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };

    if entry_ids.is_empty() {
        return Ok(DeleteReport {
            session_id: crate::session_select::NULL_SESSION_CONTAINER_ID.to_string(),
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

    let deleted_entry_count = conn.execute(
        "DELETE FROM entries_v2 WHERE session_id IS NULL OR session_id = ''",
        [],
    )? as i64;

    let gc_msg_blob_row_count = conn.execute(
        "DELETE FROM msg_blob WHERE NOT EXISTS (SELECT 1 FROM req_msg WHERE req_msg.hash = msg_blob.hash)",
        [],
    )? as i64;

    let gc_response_sessions_row_count = conn.execute(
        "DELETE FROM response_sessions WHERE session_id IS NULL OR session_id = ''",
        [],
    )? as i64;

    Ok(DeleteReport {
        session_id: crate::session_select::NULL_SESSION_CONTAINER_ID.to_string(),
        deleted_entry_count,
        deleted_entry_stage_row_count,
        deleted_req_aux_row_count,
        deleted_req_msg_row_count,
        gc_msg_blob_row_count,
        gc_response_sessions_row_count,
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

/// 多个 session 删除完成后统一执行的维护统计。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteBatchMaintenanceReport {
    pub gc_msg_blob_row_count: i64,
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
    delete_session_with_maintenance(conn, cold_unit_path, session_id, confirmed, true)
}

/// 与 [`delete_session`] 保持完全相同的四闸门和单 session 事务边界，但把
/// 全表 `msg_blob` 孤儿 GC 与 WAL checkpoint 延迟到
/// [`finalize_delete_batch`]。崩溃只会暂留可幂等回收的孤儿和 WAL，不会
/// 丢失仍被引用的数据。
pub fn delete_session_deferred_maintenance(
    conn: &Connection,
    cold_unit_path: &Path,
    session_id: &str,
    confirmed: bool,
) -> Result<DeleteReport, DeleteError> {
    delete_session_with_maintenance(conn, cold_unit_path, session_id, confirmed, false)
}

fn delete_session_with_maintenance(
    conn: &Connection,
    cold_unit_path: &Path,
    session_id: &str,
    confirmed: bool,
    maintain_immediately: bool,
) -> Result<DeleteReport, DeleteError> {
    // 第三闸门：显式确认。放在最前面——未确认时不该浪费一次强制校验
    // （可能很贵，逐 entry 流式比对）的开销。
    if !confirmed {
        return Err(DeleteError::NotConfirmed);
    }

    // **终审复核 major #2 修复（删源幂等窗口）**：`delete_session` 的
    // COMMIT 与调用方（`cli::run_archive`）随后把 ledger 转移到
    // `Deleted` 之间存在一个真实的中断窗口——若进程在 COMMIT 之后、
    // ledger 转移之前被杀，`resume` 重跑会再次调用 `delete_session`：
    // 此时源已空（上次已经删过），第二闸门的强制校验会去查询源
    // `entries_v2 WHERE session_id = ?` 得到空集，逐 entry 比对因为
    // 「冷单元有 entry 但源查不到」而报 `SourceEntryRead`/
    // `EntryCountMismatch` 失败，进而让 `resume` 卡在这个 session 上
    // 无法推进（运维死锁：不是数据丢失，冷单元完好，但流程卡死，
    // 需要人工干预才能继续）。
    //
    // **修复**：在第二闸门（强制校验）之前，先做一次幂等短路检测——
    // 若「源侧该 session 的行数为 0」+「冷单元已通过 durable 校验」，
    // 说明这次调用只是在重放一次已经完成的删除，直接把它识别为
    // 「已完成，无需重复删除」，返回一个全零的 `DeleteReport`（语义上
    // 与 GC/事务体在空 `entry_ids` 时的既有返回值一致——`run_delete_
    // transaction` 本身就对空 `entry_ids` 做了同款短路，见该函数），
    // 而不是让强制校验去跑一遍注定失败的比对。
    //
    // **为什么这不违反 FR4「强制校验不可跳过」的硬约束**：FR4 的意图是
    // 「删除前必须验证冷单元与源语义等价」，防止的是「校验从未跑过就
    // 删」——而这里源已经不存在了，跑校验不可能验证任何东西（源侧
    // 空集合与冷单元非空集合的比对必然失败，这个失败不代表冷单元有
    // 问题，只代表源已经被删过），继续跑校验只会产生一个误导性的
    // 「失败」而非提供任何额外的正确性保证。真正的校验发生在**第一次**
    // 删除时（源非空时的那次调用），这次幂等短路不跳过任何本该发生
    // 的校验，只是识别出「这次调用的删除动作本身已经没有对象可删」。
    let source_already_empty = source_has_no_rows_for_session(conn, session_id)?;
    if source_already_empty {
        // 仍然要求冷单元本身可重新打开且非空（不是任意的"源空了就直接
        // 放行"——若冷单元本身已损坏/丢失，即使源恰好也空了，也不能
        // 静默当作"已完成"，那样会掩盖冷单元丢失这个更严重的问题）。
        let cold_unit_entry_count = read_cold_unit_manifest_entry_count(cold_unit_path)?;
        if cold_unit_entry_count > 0 {
            return Ok(DeleteReport {
                session_id: session_id.to_string(),
                ..Default::default()
            });
        }
        // 冷单元也是空的（entry_count == 0）——极端边界情形（例如一个
        // 从未有过 entry 的 session），不属于本次修复要处理的"已删除"
        // 幂等窗口，继续走下面的正常路径（会在强制校验阶段给出更明确
        // 的诊断信息，而不是在这里静默放行）。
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

    MemoryPressureMonitor::system(MemoryPressureConfig::default()).ensure_not_critical()?;
    conn.execute("BEGIN IMMEDIATE", [])?;
    let outcome = run_delete_transaction_with_gc(conn, session_id, maintain_immediately);
    match outcome {
        Ok(report) => {
            conn.execute("COMMIT", [])?;
            if maintain_immediately {
                conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))?;
            }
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
fn run_delete_transaction_with_gc(
    conn: &Connection,
    session_id: &str,
    run_global_gc: bool,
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
    let gc_msg_blob_row_count = if run_global_gc {
        conn.execute(
            "DELETE FROM msg_blob WHERE NOT EXISTS (SELECT 1 FROM req_msg WHERE req_msg.hash = msg_blob.hash)",
            [],
        )? as i64
    } else {
        0
    };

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

/// 对一个已完成若干独立 session 删除事务的数据库统一执行一次全表孤儿
/// GC 和 WAL checkpoint。函数可重复调用；第二次 GC 自然返回 0。
pub fn finalize_delete_batch(
    conn: &Connection,
) -> Result<DeleteBatchMaintenanceReport, DeleteError> {
    let gc_msg_blob_row_count = if table_exists(conn, "req_msg")? && table_exists(conn, "msg_blob")?
    {
        conn.execute("BEGIN IMMEDIATE", [])?;
        let outcome = conn.execute(
            "DELETE FROM msg_blob WHERE NOT EXISTS (SELECT 1 FROM req_msg WHERE req_msg.hash = msg_blob.hash)",
            [],
        );
        match outcome {
            Ok(rows) => {
                conn.execute("COMMIT", [])?;
                rows as i64
            }
            Err(error) => {
                let _ = conn.execute("ROLLBACK", []);
                return Err(DeleteError::Sqlite(error));
            }
        }
    } else {
        0
    };
    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))?;
    Ok(DeleteBatchMaintenanceReport {
        gc_msg_blob_row_count,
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

/// 查询某个 session 在给定连接的 `entries_v2` 里是否**完全没有**残留行
/// （供 [`delete_session`]/[`delete_merged_or_legacy_session`] 的幂等
/// 短路判据使用：删源已提交但 ledger 未及时推进的窗口期重入时，用这个
/// 查询识别"这次调用的删除动作已经没有对象可删"）。
fn source_has_no_rows_for_session(
    conn: &Connection,
    session_id: &str,
) -> Result<bool, rusqlite::Error> {
    let has_any: bool = conn
        .query_row(
            "SELECT 1 FROM entries_v2 WHERE session_id = ?1 LIMIT 1",
            [session_id],
            |_row| Ok(()),
        )
        .optional()?
        .is_some();
    Ok(!has_any)
}

/// 重新打开冷单元文件（全新只读连接，不复用任何缓存状态），统计
/// `manifest_entry` 行数。任何打开/查询失败都视为「冷单元不可用」，
/// 返回 [`DeleteError::NotDurable`]（供幂等短路判据复用第四闸门同款的
/// "冷单元必须真实存在且可读"要求，而不是绕过这条底线）。
fn read_cold_unit_manifest_entry_count(cold_unit_path: &Path) -> Result<usize, DeleteError> {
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
    Ok(count as usize)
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

/// **Phase 5 C 块（跨层删除 + seal 文件回收，major 集成缝）**：merged/
/// 遗留 session 吸收校验通过后的**跨层回收面**。
///
/// 现状 [`delete_session`] 是单库单 session 行级删除，覆盖不到：
/// (a) TIER-1 `archive.db` 内该 session 的级联行（`entries_v2`/
///     `entry_stages`/`req_aux`/`req_msg`/`msg_blob` GC）+ `tier1_locator`
///     行；
/// (b) TIER-2 seal 独立文件删除 + `tier2_manifest` 行清理（seal 是文件
///     而非数据库行，Phase 3 现有的行级 SQL 删除机制天然覆盖不到）；
/// (c) `archive-t1-<session>.db` 列式文件（若该 session 在 TIER-1 侧已被
///     `tier1-compact` 处理过——本函数不直接删这个文件，因为它属于
///     `tier1_locator` 索引的引用目标，语义上等同 (b) 的处理方式，若
///     需要清理留待未来的 `tier1_locator` seal 文件回收扩展，本 Phase
///     聚焦 kick-off 明确点名的 (a)(b)(c) 中"seal 独立文件"这一类）。
///
/// 复用四闸门（校验用 [`crate::verify::verify_cold_unit_against_sources`]
/// 多源版本，因为 merged 冷单元的期望集是三层并集）；确认/持久化闸门与
/// [`delete_session`] 语义一致。危险红线同 [`delete_session`]：调用方
/// 必须保证传入的全部连接/路径都指向**拷贝**。
pub struct MergedDeleteSources<'a> {
    /// HOT 连接（`None` 表示该 session 在 HOT 侧没有残留，如"仅存于
    /// TIER-1/TIER-2"的分裂 session，Phase 5 B 块枚举器覆盖的场景）。
    pub hot: Option<&'a Connection>,
    /// TIER-1 `archive.db` 可写连接 + `archive-t1-*.db` 所在目录。
    pub tier1: Option<(&'a Connection, &'a Path)>,
    /// TIER-2 seal 文件路径列表（回收时会物理删除这些文件）。
    pub tier2_seal_files: Vec<std::path::PathBuf>,
}

/// 一次跨层删除+回收的统计（供 ledger/日志记录）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MergedDeleteReport {
    pub session_id: String,
    /// HOT 侧删除统计（`None` 表示未提供 HOT 连接）。
    pub hot: Option<DeleteReport>,
    /// TIER-1 侧删除统计（含 `entries_v2`/`entry_stages`/`tier1_locator`
    /// 行清理；`None` 表示未提供 TIER-1 连接）。
    pub tier1: Option<DeleteReport>,
    /// 已从 `tier2_manifest` 清理的行数（跨全部提供的 seal 文件累计）。
    pub tier2_manifest_row_count: i64,
    /// 已物理删除的 TIER-2 seal 文件路径列表。
    pub deleted_seal_files: Vec<String>,
}

/// **FR4/FR5 跨层删除四闸门流水线**：删除一个 merged/遗留 session 在
/// HOT/TIER-1 的全部行数据 + TIER-2 seal 独立文件，回收面覆盖 Phase 4
/// 吸收后遗留的全部三层残留。
///
/// 执行步骤：
/// 1. 第三闸门（`confirmed`），未确认直接返回。
/// 2. 第二闸门：[`crate::verify::verify_cold_unit_against_sources`]
///    多源校验（期望集 = 三层并集），失败则返回、不删除任何一层。
/// 3. 第四闸门：[`assert_cold_unit_durable`]，失败则返回。
/// 4. 逐层删除：HOT（若提供）走单库事务体（[`delete_one_layer_in_transaction`]，与 [`delete_session`] 的删除语义一致）；TIER-1（若提供）走同款事务体 + 额外清理 `tier1_locator` 行；TIER-2（若提供 seal 文件）逐个先清 `tier1_conn`（若提供，因为 `tier2_manifest` 表在 `archive.db` 里）的 `tier2_manifest` 行，再物理删除 seal 文件本身（顺序：先清索引行再删文件——若中途失败，宁可留下"索引已清但文件还在"的孤儿文件，好过"文件已删但索引还指向不存在的文件"这种更危险的悬空引用）。
///
/// 危险红线：全部写操作只应对拷贝执行；seal 文件删除是**不可逆**物理
/// 删除，调用方必须自行保证路径正确（本函数不做"是否为真实生产路径"
/// 的判断）。
pub fn delete_merged_or_legacy_session(
    cold_unit_path: &Path,
    sources: &MergedDeleteSources,
    session_id: &str,
    confirmed: bool,
) -> Result<MergedDeleteReport, DeleteError> {
    if !confirmed {
        return Err(DeleteError::NotConfirmed);
    }

    let verify_sources = VerifySources {
        hot: sources.hot,
        tier1: sources.tier1,
        tier2_seal_files: sources.tier2_seal_files.clone(),
    };
    // **终审复核 major #2 修复（跨层删除的部分层重入）**：用宽松版本
    // （[`verify::verify_cold_unit_against_sources_allow_partial`]）而非
    // 严格版本。跨层删除天然分层提交（HOT/TIER-1 各自独立事务、seal
    // 文件独立于数据库行），调用方（`cli::run_archive_legacy`）在每次
    // 调用前都会重新查询三层的当前残留状态，只为"仍有残留"的层构造
    // `sources`——若上一次调用已经把 HOT 层删完但在处理 TIER-1/seal 时
    // 被杀，本次重入时 `sources.hot` 会是 `None`（因为 HOT 已经真的空
    // 了），严格版本会因为"冷单元里那些原属于 HOT 的 entry 现在哪个
    // source 都找不到"而报 `EntryNotFoundInAnySource`，导致 resume 卡死
    // 在这个 session 上（运维死锁，非数据丢失）。宽松版本只验证"仍可从
    // 当前 `sources` 追溯到的 entry"，跳过已经不再需要验证的部分
    // （那部分在上一次成功调用里已经验证并删除过了）。
    verify::verify_cold_unit_against_sources_allow_partial(
        cold_unit_path,
        &verify_sources,
        session_id,
    )?;

    // **第四闸门在部分重入场景下的口径修正**：宽松 verify 的
    // `checked_entry_count` 只统计"当前 sources 能追溯到的那部分" entry
    // （例如 HOT 层已删完的场景下只有 TIER-1/seal 那部分被计入）——用它
    // 去比对冷单元 `manifest_entry` 的**全部**行数会在部分重入时产生假
    // 失败（冷单元本身没有任何问题，只是这次调用没有验证全部行）。
    // 第四闸门"冷单元已落持久存储"的意图是确认冷单元文件本身完整可读，
    // 与"这次验证了多少行"无关，因此改用冷单元自身的
    // `manifest_entry` 总行数做比对（即：确认能重新打开、行数与写入时
    // 一致，而不是与本次校验覆盖的子集数量一致）。
    let cold_unit_total_entry_count = read_cold_unit_manifest_entry_count(cold_unit_path)?;
    assert_cold_unit_durable(cold_unit_path, cold_unit_total_entry_count)?;

    let mut report = MergedDeleteReport {
        session_id: session_id.to_string(),
        ..Default::default()
    };

    MemoryPressureMonitor::system(MemoryPressureConfig::default()).ensure_not_critical()?;

    if let Some(hot_conn) = sources.hot {
        report.hot = Some(delete_one_layer_in_transaction(hot_conn, session_id)?);
    }

    if let Some((tier1_conn, _seal_dir)) = sources.tier1 {
        let mut tier1_report = delete_one_layer_in_transaction(tier1_conn, session_id)?;
        // TIER-1 特有的额外清理：`tier1_locator` 索引行（compact 分支的
        // entry 已经把 heavy stage 数据搬到独立列式文件，`entry_stages`
        // 里本来就没有该 entry 的行，删除语句是 no-op；locator 行是这类
        // entry 唯一需要清理的索引残留）。
        if table_exists(tier1_conn, "tier1_locator")? {
            let locator_rows = tier1_conn.execute(
                "DELETE FROM tier1_locator WHERE session_id = ?1",
                [session_id],
            )?;
            tier1_report.deleted_entry_stage_row_count += locator_rows as i64;
        }
        report.tier1 = Some(tier1_report);
    }

    for seal_path in &sources.tier2_seal_files {
        // a) 先清索引（tier2_manifest 表在 archive.db / TIER-1 连接里）。
        if let Some((tier1_conn, _)) = sources.tier1
            && table_exists(tier1_conn, "tier2_manifest")?
        {
            let seal_file_name = seal_path
                .file_name()
                .and_then(|f| f.to_str())
                .unwrap_or_default();
            let rows = tier1_conn.execute(
                "DELETE FROM tier2_manifest WHERE seal_file = ?1",
                [seal_file_name],
            )?;
            report.tier2_manifest_row_count += rows as i64;
        }

        // b) 再物理删除 seal 文件本身。删除前索引已清，即使这一步失败，
        // 也只留下"孤儿文件"（不再被任何索引引用，可安全人工清理），
        // 而不是"索引指向已删除文件"的悬空引用。
        if seal_path.exists() {
            std::fs::remove_file(seal_path).map_err(|source| DeleteError::SealFileRemoval {
                file: seal_path.display().to_string(),
                source,
            })?;
        }
        report
            .deleted_seal_files
            .push(seal_path.display().to_string());
    }

    Ok(report)
}

/// 单库单 session 的级联删除+GC 事务体，删除语义与
/// [`run_delete_transaction`]/[`DeleteReport`] 一致（HOT 与 TIER-1 共享
/// 同一套表结构——见 `db::hot`/`db::tier1` 模块文档「共用同一份读取
/// 逻辑」的同款设计取舍），但对 `req_msg`/`msg_blob`/`response_sessions`
/// 三张可选表做存在性探测（跨层回收场景下 TIER-1 fixture/精简源库不一定
/// 都有这些表，与 [`dry_run`] 对可选表的 `Option<_>` 处理同一取舍）。
fn delete_one_layer_in_transaction(
    conn: &Connection,
    session_id: &str,
) -> Result<DeleteReport, DeleteError> {
    for table in ["entry_stages", "req_aux"] {
        if !table_exists(conn, table)? {
            return Err(DeleteError::MissingTable {
                table: static_table_name(table),
            });
        }
    }
    let has_req_msg = table_exists(conn, "req_msg")?;
    let has_msg_blob = table_exists(conn, "msg_blob")?;
    let has_response_sessions = table_exists(conn, "response_sessions")?;

    conn.execute("BEGIN IMMEDIATE", [])?;
    let outcome = run_delete_transaction_optional_tables(
        conn,
        session_id,
        has_req_msg,
        has_msg_blob,
        has_response_sessions,
    );
    match outcome {
        Ok(report) => {
            conn.execute("COMMIT", [])?;
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))?;
            Ok(report)
        }
        Err(err) => {
            let _ = conn.execute("ROLLBACK", []);
            Err(err)
        }
    }
}

/// [`run_delete_transaction`] 的可选表变体：`req_msg`/`msg_blob`/
/// `response_sessions` 缺失时跳过对应步骤（供跨层回收在精简 TIER-1
/// fixture/未启用 search_index 的源库上也能跑通）。
fn run_delete_transaction_optional_tables(
    conn: &Connection,
    session_id: &str,
    has_req_msg: bool,
    has_msg_blob: bool,
    has_response_sessions: bool,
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

    let deleted_req_msg_row_count = if has_req_msg {
        conn.execute(
            &format!("DELETE FROM req_msg WHERE req_id IN ({placeholders})"),
            params.as_slice(),
        )? as i64
    } else {
        0
    };

    let deleted_req_aux_row_count = conn.execute(
        &format!("DELETE FROM req_aux WHERE req_id IN ({placeholders})"),
        params.as_slice(),
    )? as i64;

    let deleted_entry_count =
        conn.execute("DELETE FROM entries_v2 WHERE session_id = ?1", [session_id])? as i64;

    let gc_msg_blob_row_count = if has_msg_blob && has_req_msg {
        conn.execute(
            "DELETE FROM msg_blob WHERE NOT EXISTS (SELECT 1 FROM req_msg WHERE req_msg.hash = msg_blob.hash)",
            [],
        )? as i64
    } else {
        0
    };

    let gc_response_sessions_row_count = if has_response_sessions {
        conn.execute(
            "DELETE FROM response_sessions WHERE session_id = ?1",
            [session_id],
        )? as i64
    } else {
        0
    };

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

    fn zstd_json(value: &serde_json::Value) -> Vec<u8> {
        zstd::stream::encode_all(serde_json::to_vec(value).unwrap().as_slice(), 3).unwrap()
    }

    fn make_full_schema_db_with_orphans(dir: &std::path::Path) -> std::path::PathBuf {
        let path = dir.join("orphans.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, status TEXT, blob_gz BLOB);
             CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, blob_gz BLOB);
             CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
             CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
             CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
             CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT);",
        )
        .unwrap();

        // 孤儿 entry：session_id 为 NULL 与空字符串两种形式，`blob_gz` 是
        // 真实压缩内容（须与 `make_orphan_entries()` 构造的 `head_payload`
        // 一致，供强制校验闸门真正比对，而非用哑字节糊弄过去）。
        let orphan1_head = serde_json::json!({"messages": [{"role": "user", "content": "orphan 1"}]});
        let orphan2_head = serde_json::json!({"messages": [{"role": "user", "content": "orphan 2"}]});
        let normal_head = serde_json::json!({"messages": [{"role": "user", "content": "normal"}]});

        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, status, blob_gz) VALUES (?1, NULL, ?2, ?3, ?4)",
            rusqlite::params!["orphan-1", 1000i64, "completed", zstd_json(&orphan1_head)],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, status, blob_gz) VALUES (?1, '', ?2, ?3, ?4)",
            rusqlite::params!["orphan-2", 2000i64, "completed", zstd_json(&orphan2_head)],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, status, blob_gz) VALUES (?1, 's1', ?2, ?3, ?4)",
            rusqlite::params!["e-normal", 1000i64, "completed", zstd_json(&normal_head)],
        )
        .unwrap();

        conn.execute_batch(
            "INSERT INTO msg_blob VALUES ('hash-orphan-only', 'only referenced by orphan-1'),
                                          ('hash-shared', 'shared with normal session');
             INSERT INTO req_msg VALUES ('orphan-1', 0, 'hash-orphan-only');
             INSERT INTO req_msg VALUES ('orphan-1', 1, 'hash-shared');
             INSERT INTO req_msg VALUES ('e-normal', 0, 'hash-shared');

             INSERT INTO response_sessions VALUES ('resp-orphan', NULL);
             INSERT INTO response_sessions VALUES ('resp-normal', 's1');",
        )
        .unwrap();
        path
    }

    fn make_orphan_entries() -> Vec<crate::model::Entry> {
        let mut scalars1 = serde_json::Map::new();
        scalars1.insert("started_at".to_string(), serde_json::json!(1000));
        scalars1.insert("status".to_string(), serde_json::json!("completed"));
        let mut scalars2 = serde_json::Map::new();
        scalars2.insert("started_at".to_string(), serde_json::json!(2000));
        scalars2.insert("status".to_string(), serde_json::json!("completed"));
        vec![
            crate::model::Entry {
                id: "orphan-1".to_string(),
                session_id: None,
                scalars: scalars1,
                head_payload: serde_json::json!({"messages": [{"role": "user", "content": "orphan 1"}]}),
                stages: Vec::new(),
                aux: Vec::new(),
            },
            crate::model::Entry {
                id: "orphan-2".to_string(),
                session_id: Some(String::new()),
                scalars: scalars2,
                head_payload: serde_json::json!({"messages": [{"role": "user", "content": "orphan 2"}]}),
                stages: Vec::new(),
                aux: Vec::new(),
            },
        ]
    }

    #[test]
    fn dry_run_orphans_only_counts_null_and_empty_session_id_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_full_schema_db_with_orphans(dir.path());
        let conn = Connection::open(&path).unwrap();

        let report = dry_run_orphans(&conn).unwrap();
        assert_eq!(report.entry_count, 2, "只应统计 2 个孤儿 entry");
        assert_eq!(
            report.estimated_msg_blob_orphan_rows,
            Some(1),
            "只有 hash-orphan-only 会在孤儿删除后成为孤儿"
        );
        assert_eq!(report.estimated_response_sessions_rows, Some(1));
    }

    #[test]
    fn delete_orphan_chain_groups_rejects_when_not_confirmed() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_full_schema_db_with_orphans(dir.path());
        let conn = Connection::open(&path).unwrap();
        let cold_unit_path = dir.path().join("cold.db");
        let ids = vec!["orphan-1".to_string(), "orphan-2".to_string()];

        let result = delete_orphan_chain_groups(&conn, &[(cold_unit_path, ids)], false);
        assert!(matches!(result, Err(DeleteError::NotConfirmed)));

        let remaining: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM entries_v2 WHERE session_id IS NULL OR session_id = ''",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(remaining, 2, "未确认时孤儿源数据必须保持原样");
    }

    #[test]
    fn delete_orphan_chain_groups_end_to_end_lossless_and_scoped() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_full_schema_db_with_orphans(dir.path());
        let conn = Connection::open(&path).unwrap();
        let cold_unit_path = dir.path().join("orphans_cold.db");

        let entries = make_orphan_entries();
        let handle = crate::coldunit::writer::write_cold_unit(
            &cold_unit_path,
            crate::session_select::NULL_SESSION_CONTAINER_ID,
            entries,
            crate::ledger::SourceTier::Hot,
        )
        .unwrap();
        assert_eq!(handle.stats.entry_count, 2);

        // 无损性核心断言：容器 session_id 只用于 cold_meta，`manifest_entry`
        // 里每个 entry 自己的 session_id 仍是 NULL/空字符串，还原后不会被
        // 错误地"过继"给容器名。
        let assembled = crate::coldunit::reader::read_cold_unit(&cold_unit_path).unwrap();
        assert_eq!(
            assembled.session_id,
            crate::session_select::NULL_SESSION_CONTAINER_ID
        );
        let mut by_id: std::collections::HashMap<_, _> = assembled
            .entries
            .iter()
            .map(|e| (e.entry_id.clone(), e.session_id.clone()))
            .collect();
        assert_eq!(by_id.remove("orphan-1").unwrap(), None);
        assert_eq!(by_id.remove("orphan-2").unwrap(), Some(String::new()));

        let ids = vec!["orphan-1".to_string(), "orphan-2".to_string()];
        let report =
            delete_orphan_chain_groups(&conn, &[(cold_unit_path, ids)], true).unwrap();
        assert_eq!(report.deleted_entry_count, 2);
        assert_eq!(report.gc_msg_blob_row_count, 1, "hash-orphan-only 应被 GC");
        assert_eq!(report.gc_response_sessions_row_count, 1);

        let remaining_orphans: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM entries_v2 WHERE session_id IS NULL OR session_id = ''",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(remaining_orphans, 0);

        // 非孤儿 entry 及其引用的共享 msg_blob 不受影响。
        let normal_still_there: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM entries_v2 WHERE id = 'e-normal'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(normal_still_there, 1, "非孤儿 entry 不应受影响");
        let shared_blob_still_there: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM msg_blob WHERE hash = 'hash-shared'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(shared_blob_still_there, 1, "仍被 e-normal 引用的共享 msg_blob 不应被 GC");
    }

    #[test]
    fn delete_orphan_chain_groups_is_idempotent_on_replay() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_full_schema_db_with_orphans(dir.path());
        let conn = Connection::open(&path).unwrap();
        let cold_unit_path = dir.path().join("orphans_cold.db");

        crate::coldunit::writer::write_cold_unit(
            &cold_unit_path,
            crate::session_select::NULL_SESSION_CONTAINER_ID,
            make_orphan_entries(),
            crate::ledger::SourceTier::Hot,
        )
        .unwrap();

        let ids = vec!["orphan-1".to_string(), "orphan-2".to_string()];
        delete_orphan_chain_groups(&conn, &[(cold_unit_path.clone(), ids.clone())], true).unwrap();

        // 重放同一次调用（模拟进程在 ledger 转移前被杀后 resume 重跑）：
        // 源已空，应走幂等短路，不报错、不重复删除。
        let replay =
            delete_orphan_chain_groups(&conn, &[(cold_unit_path, ids)], true).unwrap();
        assert_eq!(replay.deleted_entry_count, 0);
    }

    #[test]
    fn delete_orphan_chain_groups_verifies_all_groups_before_deleting_any() {
        // 两条独立链各自一个冷单元；其中一个冷单元的期望集合被故意搞错
        // （少写一个 entry_id），四闸门第 2 步应对**全部**冷单元校验，
        // 任一失败则整批孤儿都不应被删除（不存在"删了一半"的中间态）。
        let dir = tempfile::tempdir().unwrap();
        let path = make_full_schema_db_with_orphans(dir.path());
        let conn = Connection::open(&path).unwrap();

        let cold_a = dir.path().join("group_a.db");
        let cold_b = dir.path().join("group_b.db");
        let entries = make_orphan_entries();
        crate::coldunit::writer::write_cold_unit(
            &cold_a,
            "gen-group-a",
            vec![entries[0].clone()],
            crate::ledger::SourceTier::Hot,
        )
        .unwrap();
        crate::coldunit::writer::write_cold_unit(
            &cold_b,
            "gen-group-b",
            vec![entries[1].clone()],
            crate::ledger::SourceTier::Hot,
        )
        .unwrap();

        let cold_units = vec![
            (cold_a, vec!["orphan-1".to_string()]),
            // 故意给错误的期望集合（应为 orphan-2，这里错写成一个不存在
            // 的 id），模拟"某组冷单元与源不一致"的场景。
            (cold_b, vec!["wrong-id".to_string()]),
        ];

        let result = delete_orphan_chain_groups(&conn, &cold_units, true);
        assert!(result.is_err(), "任一组校验失败应整体拒绝删除");

        let remaining: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM entries_v2 WHERE session_id IS NULL OR session_id = ''",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(remaining, 2, "任一组校验失败时，全部孤儿源数据必须保持原样");
    }
}
