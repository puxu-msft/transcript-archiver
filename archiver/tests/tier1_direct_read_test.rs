//! TIER-1 直读分支集成测试（plan.md §7 TDD 步骤 3）：对 fixture
//! `archive.db`（未 compact 的 session）直接读 `entry_stages`，断言
//! 「TIER-1 直读」与「HOT 读」共享同一份代码路径，而非重复实现。

use archiver::db::connection::open_readonly;
use archiver::db::hot::read_entry as hot_read_entry;
use archiver::db::tier1::read_tier1_entry;

/// `tests/fixtures/tier1_small.db` 是 Phase 0 从真实 TIER-1 `archive.db`
/// 只读抽取的 fixture，schema 与 HOT 相同，且不含 `tier1_locator` 表
/// （未跑过 compact）——本测试断言其全部 entry 都走「直读分支」，读出
/// 结果与直接调用 `db::hot::read_entry` 完全一致（这正是"共享同一份
/// 代码路径，不重复实现"的可验证证据：若 `db::tier1` 内部另起一套解析
/// 逻辑，两条路径的结果可能出现细微差异）。
#[test]
fn tier1_direct_branch_matches_hot_read_entry_for_every_fixture_row() {
    let path = std::path::Path::new("tests/fixtures/tier1_small.db");
    assert!(path.exists(), "fixture 缺失: {}", path.display());
    let conn = open_readonly(path).unwrap();

    let ids = archiver::db::hot::list_entry_ids(&conn).unwrap();
    assert!(!ids.is_empty(), "tier1_small.db fixture 应至少含一个 entry");

    for entry_id in &ids {
        let via_hot = hot_read_entry(&conn, entry_id).unwrap();
        let via_tier1 = read_tier1_entry(&conn, path.parent().unwrap(), entry_id).unwrap();
        assert_eq!(
            via_hot, via_tier1,
            "TIER-1 直读分支（未 compact）应与 HOT 读取产生完全一致的结果（entry_id={entry_id}）"
        );
    }
}

/// `list_tier1_entry_ids` 应与 `db::hot::list_entry_ids` 产生同样的结果
/// （复用同一份列出逻辑，而非各自维护一份查询）。
#[test]
fn list_tier1_entry_ids_matches_hot_list_entry_ids() {
    let path = std::path::Path::new("tests/fixtures/tier1_small.db");
    let conn = open_readonly(path).unwrap();

    let via_hot = archiver::db::hot::list_entry_ids(&conn).unwrap();
    let via_tier1 = archiver::db::tier1::list_tier1_entry_ids(&conn).unwrap();
    assert_eq!(via_hot, via_tier1);
}
