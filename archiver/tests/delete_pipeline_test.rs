//! FR4/FR5 删除流水线核心集成测试（危险操作，只对**拷贝**跑；绝不碰
//! `~/.local/share/copilot-api/` 下的真实文件）。
//!
//! 覆盖 plan.md §6 TDD 步骤 4 的全部要点：
//! - 完整流水线：select → 写冷单元（含内部校验）→ 强制 verify 闸门 →
//!   显式确认 → 事务删除 `entries_v2`（级联验证 `entry_stages`/`req_msg`/
//!   `req_aux` 确实被级联清掉）→ msg_blob 孤儿 GC → response_sessions
//!   孤儿处置 → `wal_checkpoint(TRUNCATE)` → 空间回收。
//! - 四闸门缺一不可：分别只做「dry-run」「校验通过但未显式确认」
//!   「确认了但冷单元还没落盘完成（模拟半途中断）」三种半途状态，
//!   断言这三种情况下真实 `entries_v2` 行都还在。
//! - 增量回收后文件实际字节数变小。

use std::path::Path;

use archiver::coldunit::writer::write_cold_unit;
use archiver::db::hot::{list_entry_ids, read_entry};
use archiver::delete::{
    DeleteError, delete_session, delete_session_deferred_maintenance, dry_run,
    finalize_delete_batch, incremental_reclaim,
};
use archiver::ledger::SourceTier;
use archiver::model::Entry;
use archiver::verify::verify_cold_unit_against_source;
use rusqlite::Connection;

/// 复制 `hot_small.db` 到临时目录，并补齐 `req_msg`/`msg_blob`/
/// `response_sessions` 三张 fixture 里没有的表（真实 `history.db` 有，
/// 精简 fixture 为了小体积没建），再插入一批与 fixture 真实 entry 挂钩的
/// 合成行，覆盖孤儿 GC 的断言路径。同时激活 `auto_vacuum=INCREMENTAL`
/// 并跑一次 `VACUUM` 使其对既有文件生效（镜像 `connection.ts` 的
/// `maybeVacuumOnStartup` 行为——现网库已经历过这一步，测试 fixture 需要
/// 显式补一次，否则后续 `incremental_vacuum` 是 no-op）。
fn setup_writable_copy(dir: &Path) -> std::path::PathBuf {
    let src = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("hot_small.db");
    let dst = dir.join("history_copy.db");
    std::fs::copy(&src, &dst).unwrap();

    let conn = Connection::open(&dst).unwrap();
    conn.execute_batch(
        "CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
         CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
         CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT NOT NULL);",
    )
    .unwrap();

    // 用一段较大的重复文本撑大 msg_blob，确保后续「删除+GC+增量回收」
    // 能产生肉眼可见的文件收缩（fixture 本身很小，随手插入的几行不足以
    // 在 incremental_vacuum 里体现）。这条 msg_blob 行**不挂任何**
    // `req_msg` 引用——模拟一条「早已是孤儿」的历史遗留行（例如之前某次
    // GC 因故没跑全），本次删除流程执行 GC 时应顺带把它也清理掉（GC 是
    // 全库 NOT EXISTS 扫描，不只看本次删除涉及的 hash）。
    let filler: String = "x".repeat(200_000);
    conn.execute(
        "INSERT INTO msg_blob (hash, text) VALUES ('hash-to-be-orphaned', ?1)",
        [&filler],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO response_sessions (response_id, session_id) VALUES ('resp-placeholder', 'placeholder-session-not-selected')",
        [],
    )
    .unwrap();

    conn.execute("PRAGMA auto_vacuum = INCREMENTAL", [])
        .unwrap();
    conn.execute("VACUUM", []).unwrap();
    drop(conn);

    dst
}

fn first_session_entries(db_path: &Path) -> (String, Vec<Entry>) {
    let conn = Connection::open(db_path).unwrap();
    let ids = list_entry_ids(&conn).unwrap();
    let first_entry = read_entry(&conn, &ids[0]).unwrap();
    let session_id = first_entry.session_id.clone().unwrap();
    let entries: Vec<Entry> = ids
        .iter()
        .map(|id| read_entry(&conn, id).unwrap())
        .filter(|e| e.session_id.as_deref() == Some(session_id.as_str()))
        .collect();
    (session_id, entries)
}

/// 给指定 session 的每个 entry 各挂一条真正会被删除级联触达的 `req_msg`/
/// `msg_blob` 行（用 entry_id 本身作为 req_id，hash 各自独立不共享，
/// 确保「session 删除后这些 msg_blob 必然变孤儿」）。
fn attach_msg_blob_rows_for_session(conn: &Connection, entry_ids: &[String]) {
    for (i, entry_id) in entry_ids.iter().enumerate() {
        let hash = format!("hash-for-{entry_id}");
        conn.execute(
            "INSERT INTO msg_blob (hash, text) VALUES (?1, ?2)",
            rusqlite::params![hash, format!("content for entry {i}")],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO req_msg (req_id, pos, hash) VALUES (?1, 0, ?2)",
            rusqlite::params![entry_id, hash],
        )
        .unwrap();
    }
}

#[test]
fn full_pipeline_deletes_cascades_gc_orphans_cleans_response_sessions_and_shrinks_file() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = setup_writable_copy(dir.path());

    let (session_id, entries) = first_session_entries(&db_path);
    let entry_ids: Vec<String> = entries.iter().map(|e| e.id.clone()).collect();

    {
        let conn = Connection::open(&db_path).unwrap();
        attach_msg_blob_rows_for_session(&conn, &entry_ids);
        conn.execute(
            "INSERT INTO response_sessions (response_id, session_id) VALUES (?1, ?2)",
            rusqlite::params![format!("resp-for-{session_id}"), session_id],
        )
        .unwrap();
    }

    // dry-run：只读预告，不改变文件。
    let conn = Connection::open(&db_path).unwrap();
    let report = dry_run(&conn, &session_id).unwrap();
    assert_eq!(report.entry_count as usize, entries.len());
    assert_eq!(
        report.estimated_msg_blob_orphan_rows,
        Some(entries.len() as i64),
        "dry-run 预估的孤儿行数应等于本 session 独占的 msg_blob 行数"
    );
    drop(conn);

    let size_before_delete = std::fs::metadata(&db_path).unwrap().len();

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, &session_id, entries, SourceTier::Hot).unwrap();

    let write_conn = Connection::open(&db_path).unwrap();
    let delete_report = delete_session(&write_conn, &cold_path, &session_id, true).unwrap();

    assert_eq!(delete_report.deleted_entry_count as usize, entry_ids.len());
    assert_eq!(
        delete_report.deleted_entry_stage_row_count,
        report.entry_stage_row_count
    );
    assert_eq!(
        delete_report.deleted_req_aux_row_count,
        report.req_aux_row_count
    );
    assert_eq!(
        delete_report.gc_msg_blob_row_count,
        entry_ids.len() as i64 + 1,
        "该 session 独占的 msg_blob 行（数量等于 entry 数）+ 1 条早已孤儿的历史遗留行都应被 GC 掉"
    );
    assert_eq!(delete_report.gc_response_sessions_row_count, 1);

    // 级联断言：entries_v2/entry_stages/req_aux/req_msg 对应行全部消失。
    let remaining_entries: i64 = write_conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = ?1",
            [&session_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(remaining_entries, 0);

    for entry_id in &entry_ids {
        let stage_count: i64 = write_conn
            .query_row(
                "SELECT COUNT(*) FROM entry_stages WHERE entry_id = ?1",
                [entry_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(stage_count, 0, "entry_stages 应随 entries_v2 级联清除");

        let req_msg_count: i64 = write_conn
            .query_row(
                "SELECT COUNT(*) FROM req_msg WHERE req_id = ?1",
                [entry_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(req_msg_count, 0, "req_msg 应随 entries_v2 级联清除");

        let hash = format!("hash-for-{entry_id}");
        let blob_count: i64 = write_conn
            .query_row(
                "SELECT COUNT(*) FROM msg_blob WHERE hash = ?1",
                [&hash],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            blob_count, 0,
            "该 session 独占的 msg_blob 孤儿必须被 GC 清除"
        );
    }

    // 不属于本次删除的 msg_blob（setup 阶段插入的占位孤儿行）此时也应被
    // 顺带 GC 掉——它本来就没有任何 req_msg 引用（是一开始就孤儿的）。
    let placeholder_orphan_count: i64 = write_conn
        .query_row(
            "SELECT COUNT(*) FROM msg_blob WHERE hash = 'hash-to-be-orphaned'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        placeholder_orphan_count, 0,
        "GC 是全库扫描，应连带清除其它已存在的孤儿行"
    );

    let response_sessions_count: i64 = write_conn
        .query_row(
            "SELECT COUNT(*) FROM response_sessions WHERE session_id = ?1",
            [&session_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        response_sessions_count, 0,
        "response_sessions 孤儿映射应被清理"
    );

    // 未被选中的其它 session 的 response_sessions 映射不应被误删。
    let unrelated_count: i64 = write_conn
        .query_row(
            "SELECT COUNT(*) FROM response_sessions WHERE session_id = 'placeholder-session-not-selected'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        unrelated_count, 1,
        "不相关 session 的 response_sessions 行不应被误删"
    );

    drop(write_conn);

    // 空间回收：增量回收后文件字节数应变小（非空判断即可，不要求精确
    // 数值，见 plan.md §6）。
    let reclaim_conn = Connection::open(&db_path).unwrap();
    incremental_reclaim(&reclaim_conn).unwrap();
    drop(reclaim_conn);

    let size_after_reclaim = std::fs::metadata(&db_path).unwrap().len();
    assert!(
        size_after_reclaim < size_before_delete,
        "增量回收后文件字节数应变小：回收前 {size_before_delete}，回收后 {size_after_reclaim}"
    );
}

#[test]
fn deferred_batch_maintenance_keeps_orphans_until_one_final_gc_pass() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = setup_writable_copy(dir.path());
    let (session_id, entries) = first_session_entries(&db_path);
    let entry_ids: Vec<String> = entries.iter().map(|entry| entry.id.clone()).collect();
    let conn = Connection::open(&db_path).unwrap();
    attach_msg_blob_rows_for_session(&conn, &entry_ids);

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, &session_id, entries, SourceTier::Hot).unwrap();

    let report = delete_session_deferred_maintenance(&conn, &cold_path, &session_id, true).unwrap();
    assert_eq!(report.deleted_entry_count as usize, entry_ids.len());
    assert_eq!(report.gc_msg_blob_row_count, 0);

    let orphan_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM msg_blob WHERE NOT EXISTS (SELECT 1 FROM req_msg WHERE req_msg.hash = msg_blob.hash)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(orphan_count, entry_ids.len() as i64 + 1);

    let maintenance = finalize_delete_batch(&conn).unwrap();
    assert_eq!(maintenance.gc_msg_blob_row_count, orphan_count);
    let repeated_maintenance = finalize_delete_batch(&conn).unwrap();
    assert_eq!(
        repeated_maintenance.gc_msg_blob_row_count, 0,
        "批次维护重跑必须幂等收敛"
    );
    let remaining_orphans: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM msg_blob WHERE NOT EXISTS (SELECT 1 FROM req_msg WHERE req_msg.hash = msg_blob.hash)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(remaining_orphans, 0);
}

#[test]
fn only_dry_run_leaves_source_data_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = setup_writable_copy(dir.path());
    let (session_id, _entries) = first_session_entries(&db_path);

    let conn = Connection::open(&db_path).unwrap();
    let _report = dry_run(&conn, &session_id).unwrap();

    let remaining: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = ?1",
            [&session_id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(remaining > 0, "只做 dry-run 时源数据必须原样保留");
}

#[test]
fn verified_but_not_confirmed_leaves_source_data_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = setup_writable_copy(dir.path());
    let (session_id, entries) = first_session_entries(&db_path);
    let expected_count = entries.len();

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, &session_id, entries, SourceTier::Hot).unwrap();

    // 独立验证一遍：校验确实能通过（证明「校验通过」这个前提成立，
    // 不是靠校验本身失败才侥幸保住数据）。
    let verify_conn = Connection::open(&db_path).unwrap();
    let verify_report =
        verify_cold_unit_against_source(&cold_path, &verify_conn, &session_id).unwrap();
    assert_eq!(verify_report.checked_entry_count, expected_count);
    drop(verify_conn);

    // 但不显式确认（confirmed=false）——即便校验能通过，也绝不能删除。
    let conn = Connection::open(&db_path).unwrap();
    let result = delete_session(&conn, &cold_path, &session_id, false);
    assert!(matches!(result, Err(DeleteError::NotConfirmed)));

    let remaining: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = ?1",
            [&session_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        remaining as usize, expected_count,
        "校验通过但未确认时源数据必须原样保留"
    );
}

#[test]
fn confirmed_but_cold_unit_not_fully_persisted_leaves_source_data_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = setup_writable_copy(dir.path());
    let (session_id, entries) = first_session_entries(&db_path);
    let expected_count = entries.len();

    let cold_path = dir.path().join("cold.db");
    write_cold_unit(&cold_path, &session_id, entries, SourceTier::Hot).unwrap();

    // 模拟「确认了但冷单元还没落盘完成」的半途中断：截断冷单元文件末尾
    // 字节，破坏其 sqlite 文件完整性（模拟写入进程在 fsync/commit 完成前
    // 被杀死、文件处于半写状态）。
    {
        let bytes = std::fs::read(&cold_path).unwrap();
        let truncated_len = bytes.len() / 2;
        std::fs::write(&cold_path, &bytes[..truncated_len]).unwrap();
    }

    let conn = Connection::open(&db_path).unwrap();
    let result = delete_session(&conn, &cold_path, &session_id, true);
    assert!(
        result.is_err(),
        "冷单元半途中断（文件被截断）时删除必须失败，实际: {result:?}"
    );

    let remaining: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM entries_v2 WHERE session_id = ?1",
            [&session_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        remaining as usize, expected_count,
        "冷单元半途中断时源数据必须原样保留"
    );
}
