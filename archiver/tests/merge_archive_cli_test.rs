//! `merge-archive` CLI 子命令端到端测试（plan.md §12）：真正调用编译出
//! 的 `archiver` 二进制（而非只测库内部函数），验证 `--source`（可多次）
//! `--dest`/`--jobs` 参数解析 + 输出格式，覆盖 kick-off「完成后我会用它
//! 合并真实目录」前，先在受控临时目录里跑通同样的调用形状。
//!
//! 只操作 `tempfile::tempdir()` 里的合成冷单元，不触碰任何真实路径。

use std::path::Path;

use archiver::coldunit::writer::write_cold_unit;
use archiver::ledger::SourceTier;
use archiver::model::Entry;
use assert_cmd::Command;
use predicates::prelude::*;
use serde_json::json;

fn make_entry(id: &str, session_id: &str, started_at: i64, content: &str) -> Entry {
    let mut scalars = serde_json::Map::new();
    scalars.insert("started_at".to_string(), json!(started_at));
    Entry {
        id: id.to_string(),
        session_id: Some(session_id.to_string()),
        scalars,
        head_payload: json!({"content": content}),
        stages: Vec::new(),
        aux: Vec::new(),
    }
}

fn write_test_cold_unit(dir: &Path, session_id: &str, entries: Vec<Entry>) {
    let path = dir.join(format!("{session_id}.db"));
    write_cold_unit(&path, session_id, entries, SourceTier::Hot).unwrap();
}

#[test]
fn merge_archive_cli_merges_two_sources_into_dest() {
    let tmp = tempfile::tempdir().unwrap();
    let source_a = tmp.path().join("cold_units");
    let source_b = tmp.path().join("cold_units_v2");
    let dest = tmp.path().join("merged");
    std::fs::create_dir_all(&source_a).unwrap();
    std::fs::create_dir_all(&source_b).unwrap();

    // 镜像 kick-off 的真实场景：同一 session_id 的两份冷单元，entry_id
    // 不相交（322 vs 1445 的缩小版本）。
    write_test_cold_unit(
        &source_a,
        "sess-real",
        vec![
            make_entry("e1", "sess-real", 100, "history-db-run"),
            make_entry("e2", "sess-real", 200, "history-db-run"),
        ],
    );
    write_test_cold_unit(
        &source_b,
        "sess-real",
        vec![make_entry("e3", "sess-real", 300, "history-v2-run")],
    );

    Command::cargo_bin("archiver")
        .expect("archiver binary should build")
        .arg("merge-archive")
        .arg("--source")
        .arg(&source_a)
        .arg("--source")
        .arg(&source_b)
        .arg("--dest")
        .arg(&dest)
        .arg("--jobs")
        .arg("2")
        .assert()
        .success()
        .stdout(predicate::str::contains("已合并 1 个 session"))
        .stdout(predicate::str::contains("sess-real"));

    // dest 冷单元应包含两侧并集，且 verify-integrity 通过（AC6）。
    let dest_cold_path = dest.join("sess-real.db");
    assert!(dest_cold_path.is_file());

    Command::cargo_bin("archiver")
        .expect("archiver binary should build")
        .arg("verify-integrity")
        .arg("--cold-unit")
        .arg(&dest_cold_path)
        .assert()
        .success()
        .stdout(predicate::str::contains("verify-integrity: 通过"));

    let assembled = archiver::coldunit::reader::read_cold_unit(&dest_cold_path).unwrap();
    let mut ids: Vec<&str> = assembled
        .entries
        .iter()
        .map(|e| e.entry_id.as_str())
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["e1", "e2", "e3"]);
}

#[test]
fn merge_archive_cli_rerun_is_idempotent() {
    let tmp = tempfile::tempdir().unwrap();
    let source_a = tmp.path().join("cold_units");
    let dest = tmp.path().join("merged");
    std::fs::create_dir_all(&source_a).unwrap();

    write_test_cold_unit(
        &source_a,
        "sess-idem-cli",
        vec![make_entry("e1", "sess-idem-cli", 100, "content")],
    );

    for _ in 0..2 {
        Command::cargo_bin("archiver")
            .expect("archiver binary should build")
            .arg("merge-archive")
            .arg("--source")
            .arg(&source_a)
            .arg("--dest")
            .arg(&dest)
            .assert()
            .success();
    }

    let dest_cold_path = dest.join("sess-idem-cli.db");
    let assembled = archiver::coldunit::reader::read_cold_unit(&dest_cold_path).unwrap();
    assert_eq!(
        assembled.entries.len(),
        1,
        "重复跑 merge-archive 不应产生重复 entry"
    );
}
