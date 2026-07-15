//! FR5 dry-run 集成测试：对 fixture 拷贝跑 `dry_run`，断言报告的
//! 「将删除 entry/session 范围 + 预计回收空间」**包含** msg_blob 孤儿行
//! 的预估字节（FR5 明确要求，否则系统性偏小），且 dry-run **不改变任何
//! 文件**（跑完后源库字节不变，用文件内容 hash 断言）。

use std::path::Path;

use archiver::delete::dry_run;
use rusqlite::Connection;
use sha2::{Digest, Sha256};

/// 构造一个含 `msg_blob`/`req_msg`/`response_sessions` 完整 schema 的
/// 临时库（比直接复用 `tests/fixtures/hot_small.db` 更合适——那个 fixture
/// 只有 entries_v2/entry_stages/req_aux 三表，无法覆盖 msg_blob 孤儿估算
/// 这条断言）。
fn make_full_schema_db(dir: &Path, name: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, status TEXT, blob_gz BLOB);
         CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, blob_gz BLOB);
         CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);
         CREATE TABLE req_msg (req_id TEXT, pos INTEGER, hash TEXT);
         CREATE TABLE msg_blob (hash TEXT PRIMARY KEY, text TEXT NOT NULL);
         CREATE TABLE response_sessions (response_id TEXT PRIMARY KEY, session_id TEXT NOT NULL);

         INSERT INTO entries_v2 VALUES ('e1', 's1', 1000, 'completed', x'00');
         INSERT INTO entries_v2 VALUES ('e2', 's1', 2000, 'completed', x'00');
         INSERT INTO entries_v2 VALUES ('e3', 's2', 1000, 'completed', x'00');

         INSERT INTO entry_stages VALUES ('e1', 'client_request', -1, x'01');
         INSERT INTO entry_stages VALUES ('e2', 'client_request', -1, x'02');
         INSERT INTO req_aux VALUES ('e1', 'req-headers', 'X-Foo: bar');

         -- msg_blob 'hash-shared' 被 s1 的 e1 与 s2 的 e3 共同引用：
         -- s1 删除后仍被 e3 引用，不该被 GC。
         -- msg_blob 'hash-only-s1' 只被 s1 引用：s1 删除后应被 GC。
         INSERT INTO msg_blob VALUES ('hash-shared', 'shared content');
         INSERT INTO msg_blob VALUES ('hash-only-s1', 'only referenced by s1, should be GCed');
         INSERT INTO req_msg VALUES ('e1', 0, 'hash-shared');
         INSERT INTO req_msg VALUES ('e1', 1, 'hash-only-s1');
         INSERT INTO req_msg VALUES ('e3', 0, 'hash-shared');

         INSERT INTO response_sessions VALUES ('resp-1', 's1');
         INSERT INTO response_sessions VALUES ('resp-2', 's2');",
    )
    .unwrap();
    path
}

fn sha256_of(path: &Path) -> String {
    use std::fmt::Write;
    let bytes = std::fs::read(path).unwrap();
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

#[test]
fn dry_run_reports_delete_range_and_includes_msg_blob_orphan_estimate() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = make_full_schema_db(dir.path(), "copy.db");
    let conn = Connection::open(&db_path).unwrap();

    let report = dry_run(&conn, "s1").unwrap();

    assert_eq!(report.entry_count, 2, "s1 有 2 个 entry");
    assert_eq!(report.entry_stage_row_count, 2);
    assert_eq!(report.req_aux_row_count, 1);

    // msg_blob 孤儿估算必须只算「s1 删除后不再被任何其它 session 引用」
    // 的那一条（hash-only-s1），不能把仍被 s2 引用的 hash-shared 也算
    // 进来（否则会预估过多、误导运维——报告应准确，不是保守高估）。
    assert_eq!(
        report.estimated_msg_blob_orphan_rows,
        Some(1),
        "只有 hash-only-s1 会在 s1 删除后成为孤儿"
    );
    assert!(
        report.estimated_msg_blob_orphan_bytes.unwrap() > 0,
        "孤儿字节估算必须非零，否则系统性偏小（FR5 要求）"
    );

    assert_eq!(
        report.estimated_response_sessions_rows,
        Some(1),
        "s1 对应 1 条 response_sessions 映射"
    );
}

#[test]
fn dry_run_does_not_modify_any_file() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = make_full_schema_db(dir.path(), "copy.db");

    let before_hash = sha256_of(&db_path);
    let before_mtime = std::fs::metadata(&db_path).unwrap().modified().unwrap();

    let conn = Connection::open(&db_path).unwrap();
    let _report = dry_run(&conn, "s1").unwrap();
    drop(conn);

    let after_hash = sha256_of(&db_path);
    let after_mtime = std::fs::metadata(&db_path).unwrap().modified().unwrap();

    assert_eq!(before_hash, after_hash, "dry-run 不得修改源库任何字节");
    assert_eq!(before_mtime, after_mtime, "dry-run 不得触碰源库 mtime");
}
