//! Phase 0 验收测试：CLI `status` 子命令对 fixture 跑通,以及损坏/不存在文件
//! 的错误处理（返回可读错误而非 panic）。
//!
//! TDD：本文件先于 `src/cli.rs`/`src/db/connection.rs` 的实现写出，
//! 第一次跑必然失败（fixture 尚不存在或 CLI 未接线），随实现完善逐步转绿。

use std::path::Path;

use assert_cmd::Command;
use predicates::prelude::*;

fn fixture_path(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join(name)
}

#[test]
fn status_on_hot_small_fixture_reports_at_least_one_session() {
    let db = fixture_path("hot_small.db");
    assert!(
        db.exists(),
        "fixture {:?} 不存在——请先运行 archiver/scripts/extract_fixtures.py",
        db
    );

    Command::cargo_bin("archiver")
        .expect("archiver binary should build")
        .arg("status")
        .arg("--db")
        .arg(&db)
        .assert()
        .success()
        .stdout(predicate::str::contains("session"));
}

#[test]
fn status_on_hot_small_fixture_session_count_at_least_one() {
    let db = fixture_path("hot_small.db");
    let output = Command::cargo_bin("archiver")
        .expect("archiver binary should build")
        .arg("status")
        .arg("--db")
        .arg(&db)
        .output()
        .expect("run archiver status");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);

    // 抓取「session 数: N」中的 N，断言 >= 1。
    let line = stdout
        .lines()
        .find(|l| l.contains("session 数"))
        .expect("status output should contain a session-count line");
    let count: i64 = line
        .split(':')
        .nth(1)
        .expect("session-count line should have a value after ':'")
        .trim()
        .parse()
        .expect("session count should be an integer");
    assert!(count >= 1, "expected session count >= 1, got {count}");
}

#[test]
fn status_on_tier1_small_fixture_also_works() {
    let db = fixture_path("tier1_small.db");
    assert!(db.exists(), "fixture {:?} 不存在", db);

    Command::cargo_bin("archiver")
        .expect("archiver binary should build")
        .arg("status")
        .arg("--db")
        .arg(&db)
        .assert()
        .success()
        .stdout(predicate::str::contains("session"));
}

#[test]
fn status_on_nonexistent_file_returns_readable_error_not_panic() {
    Command::cargo_bin("archiver")
        .expect("archiver binary should build")
        .arg("status")
        .arg("--db")
        .arg("/nonexistent/path/does-not-exist.db")
        .assert()
        .failure()
        .code(predicate::ne(101)) // 101 = rust 默认 panic 退出码，确保不是 panic
        .stderr(predicate::str::contains("不存在").or(predicate::str::contains("not found")));
}

#[test]
fn status_on_corrupted_file_returns_readable_error_not_panic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("corrupt.db");
    std::fs::write(&path, b"this is not a valid sqlite file").expect("write garbage");

    Command::cargo_bin("archiver")
        .expect("archiver binary should build")
        .arg("status")
        .arg("--db")
        .arg(&path)
        .assert()
        .failure()
        .code(predicate::ne(101));
}
