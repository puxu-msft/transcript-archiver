//! R1 并发防线的**非条件性最小版**回归测试：用第二个连接持有写锁，断言
//! 增量回收/全量 VACUUM 在检测到并发写锁时返回明确错误而非静默继续或
//! 损坏。「维护窗口执行」是运维流程，代码层面强制不了，但至少不能在
//! 冲突时装作没事——这是这个测试要守住的最小底线。
//!
//! **非条件性**：不像更极端的并发场景（例如需要真实多进程/时序竞争）
//! 那样可以条件性跳过，这个测试用同进程内的第二个 `rusqlite::Connection`
//! 显式 `BEGIN EXCLUSIVE` 就能确定性复现「写锁被占用」，必须每次都能跑。

use std::path::Path;

use archiver::delete::{DeleteError, incremental_reclaim};
use rusqlite::Connection;

fn make_min_db(dir: &Path) -> std::path::PathBuf {
    let path = dir.join("locked.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "PRAGMA auto_vacuum = INCREMENTAL;
         CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, blob_gz BLOB);
         INSERT INTO entries_v2 VALUES ('e1', 's1', x'00');",
    )
    .unwrap();
    // 显式 VACUUM 一次让 auto_vacuum=INCREMENTAL 对既有文件生效（同
    // `delete_pipeline_test.rs` 的 setup 手法）。
    conn.execute("VACUUM", []).unwrap();
    path
}

#[test]
fn incremental_reclaim_errors_explicitly_when_another_connection_holds_exclusive_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = make_min_db(dir.path());

    // 第二个连接持有排他写锁（BEGIN EXCLUSIVE 立即取得写锁，不等待任何
    // 实际写操作），模拟「另一个进程/连接正在写这个库」的并发场景。
    let locker = Connection::open(&path).unwrap();
    // 不设置 busy_timeout（保持 sqlite 默认的 0，立即失败而不是阻塞
    // 重试），这样测试断言能确定性、快速完成，不依赖超时时长。
    locker.execute("BEGIN EXCLUSIVE", []).unwrap();

    let victim = Connection::open(&path).unwrap();
    let result = incremental_reclaim(&victim);

    assert!(
        matches!(result, Err(DeleteError::ConcurrentWriteLockDetected(_))),
        "另一连接持有排他写锁时，increamental_reclaim 必须明确报错而不是静默继续，实际: {result:?}"
    );

    // 释放锁后，源库应该完全没有被损坏——用一次读校验证明。
    drop(locker);
    let row_count: i64 = victim
        .query_row("SELECT COUNT(*) FROM entries_v2", [], |r| r.get(0))
        .unwrap();
    assert_eq!(row_count, 1, "并发冲突后源库数据必须完好无损");
}

#[test]
fn incremental_reclaim_succeeds_once_lock_is_released() {
    let dir = tempfile::tempdir().unwrap();
    let path = make_min_db(dir.path());

    {
        let locker = Connection::open(&path).unwrap();
        locker.execute("BEGIN EXCLUSIVE", []).unwrap();
        // 显式释放（离开作用域时也会自动回滚未提交事务并关闭连接）。
        locker.execute("ROLLBACK", []).unwrap();
    }

    let conn = Connection::open(&path).unwrap();
    let result = incremental_reclaim(&conn);
    assert!(
        result.is_ok(),
        "锁释放后应能正常完成增量回收，实际: {result:?}"
    );
}
