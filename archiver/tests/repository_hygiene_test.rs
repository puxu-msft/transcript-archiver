//! 仓库数据泄漏护栏：任何 SQLite 数据库及 sidecar 都不得被 Git 跟踪。

#[test]
fn git_tracks_no_sqlite_database_or_sidecar() {
    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("archiver crate 应位于仓库根目录下");
    let output = std::process::Command::new("git")
        .args(["ls-files", "-z", "--", "*.db", "*.db-*"])
        .current_dir(repo_root)
        .output()
        .expect("运行 git ls-files 失败");
    assert!(
        output.status.success(),
        "git ls-files 失败: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stdout.is_empty(),
        "禁止提交 SQLite 数据库或 sidecar，当前仍被跟踪的路径:\n{}",
        String::from_utf8_lossy(&output.stdout).replace('\0', "\n")
    );
}
