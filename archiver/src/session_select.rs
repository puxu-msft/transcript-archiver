//! FR3 session 选择：冷却谓词 + session-atomic 批选择，镜像
//! `copilot-api-js` `tier1-migrate.ts` 的 `coldSessionAtomicIds` 语义。
//!
//! **共享不变量（Phase 3/4 blocker，务必遵守）**：选择域必须排除任何在
//! TIER-1（`archive.db` 的 `entries_v2`/`tier1_locator`）或 TIER-2（记录在
//! `archive.db` 的 `tier2_manifest` 索引表——见下方「TIER-2 判定的实现
//! 选择」）仍有该 `session_id` 记录的分裂 session（实测约 24% session 属
//! 此类）。这类 session 完全让渡给 Phase 4 的合并管线处理；本模块只选择
//! 「仅存于 HOT、三层均无残留」的完整 session。
//!
//! **为什么用一次 SQL 查询而不是分步过滤**：把冷却谓词与三个 `NOT EXISTS`
//! 排除子句放进同一条 `GROUP BY ... HAVING ...` 查询，而不是先查出候选
//! session 列表、再逐个跑排除检查——一次性排除避免了「候选列表与排除检查
//! 之间存在时间窗口」的竞态可能，也和 `coldSessionAtomicIds` 单条聚合
//! 查询的风格保持一致。
//!
//! **TIER-2 判定的实现选择（记录一个偏离 kick-off 字面表述的设计决策，
//! 供审阅）**：kick-off 原文写的是「TIER-2（`archive-t2-*.db`）仍有该
//! session_id 记录」，字面读法是直接扫描/打开 TIER-2 seal 文件判定。但
//! `archive.db`（TIER-1）自身维护了 `tier2_manifest` 表——这是**权威索引**
//! （`tier2-seal.ts` 把 entry 密封进 `archive-t2-*.db` 时，在同一个
//! `archive.db` 事务内写 `tier2_manifest` 记录该 entry 的
//! `session_id`/`seal_file`，且 `read.ts` 的详情读取本身也是先查这个索引
//! 表再打开对应 seal 文件，从不直接扫描目录判定「这个 session 在不在
//! tier-2」）。直接查 `archive.tier2_manifest.session_id` 与「打开每个
//! `archive-t2-*.db` 检查其 `sealed_meta.entryIds`」在结果上等价，但前者
//! 是一次索引查询、后者要打开若干个体量可能很大的 seal 文件只为判定
//! 「有没有」——只需要 ATTACH 一个 `archive.db`（TIER-1 库本身）即可同时
//! 覆盖 TIER-1 与 TIER-2 两层判定，不需要额外传入 TIER-2 目录路径或读适配
//! 层（那是 Phase 4 才需要的重活）。若后续发现现网存在「entry 已被密封进
//! `archive-t2-*.db` 但 `tier2_manifest` 索引缺失/损坏」的不一致情形，
//! 需要回头补一层「扫描 TIER-2 目录」的兜底检查——但这依赖 Phase 4 的
//! seal 读适配层，Phase 3 不重复实现，遂记录为已知假设。

use std::path::Path;

use rusqlite::Connection;
use thiserror::Error;

use crate::db::connection::{self, ConnectionError};

/// **孤儿 entry 归档的合成容器 session_id**（`archive-orphans` 子命令，
/// 见 `cli::run_archive_orphans`）。孤儿 entry（`session_id` 为 NULL/空
/// 字符串）没有真实 session 归属，谈不上「session-atomic」，但冷单元
/// 一个文件仍需要一个 `cold_meta.session_id` 值（`coldunit::format`
/// schema 要求）——这里用一个不可能与真实 session_id 冲突的固定字符串
/// 作为**容器名**，仅用于该冷单元文件的元信息/文件名，**不会**写入任何
/// 单个 entry 的 `manifest_entry.session_id` 列（`coldunit::writer::
/// SessionWriter::write_entry` 写入的是 `entry.session_id`，即每个孤儿
/// entry 自己原样保留的 `None`/空字符串——见该函数往 `manifest_entry`
/// 表 INSERT 的语句），因此归档 → 还原是无损的：每个孤儿 entry 还原后
/// `session_id` 仍是 NULL/空字符串，不会被错误地"过继"给这个容器名。
pub const NULL_SESSION_CONTAINER_ID: &str = "__null_session__";

/// session 选择相关的错误。
#[derive(Debug, Error)]
pub enum SessionSelectError {
    #[error(transparent)]
    Connection(#[from] ConnectionError),

    #[error("sqlite 查询失败: {0}")]
    Sqlite(#[from] rusqlite::Error),
}

/// 选择配置：冷却截止时间。
#[derive(Debug, Clone, Copy)]
pub struct SessionSelectConfig {
    /// 冷却截止时间（Unix 毫秒）。一个 session 只有在其**全部** entry 的
    /// `MAX(started_at) < cutoff_ms` 时才算「冷却」（镜像
    /// `coldSessionAtomicIds` 的 `HAVING MAX(started_at) < ?` 判据——只要
    /// 有一行还在冷却窗口内，整个 session 都不冷却，避免归档还在活跃的
    /// session）。
    pub cutoff_ms: i64,
}

/// 一次选择的结果：满足冷却谓词的 session 中，哪些被选中（仅存于 HOT、
/// 三层均无残留的完整 session），哪些因跨层分裂被排除（让渡给 Phase 4）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SelectionResult {
    /// 被选中、可交给 Phase 3 归档删除流水线处理的完整 session id 列表
    /// （按最早活动时间升序，镜像 `coldSessionAtomicIds` 的
    /// `ORDER BY MIN(started_at) ASC`——先处理最老的 session）。
    pub selected_session_ids: Vec<String>,
    /// 已冷却但因跨层分裂而被排除的 session id 列表（诊断/审计用途，
    /// 不是错误——这些 session 完全是 Phase 4 的职责范围）。
    pub excluded_split_session_ids: Vec<String>,
}

/// 在 HOT `history.db`（`hot_db_path`）上按冷却谓词 + session-atomic 选出
/// 完整 session，同时排除任何在 TIER-1/TIER-2 仍有残留的分裂 session。
///
/// `tier1_db_path` 为 `None` 时（例如独立单元测试只关心冷却谓词本身），
/// 跳过跨层排除检查——**生产环境调用方必须传入真实 TIER-1
/// `archive.db` 路径**，否则会把本应排除的分裂 session 误选中（这是
/// 调用方职责，不是本函数能从内部保证的；`archiver` CLI 的 `dry-run`/
/// `archive` 子命令启动时会要求显式传入该路径，缺省报错而非静默跳过，
/// 见 `cli.rs`）。
///
/// **session_id 为 NULL/空字符串的孤儿 entry**（Phase 0 已实测存在）：
/// 直接排除在选择域之外，不当作一个正常 session 处理——这类 entry 没有
/// session 归属，谈不上「session-atomic」，且直接归档单个孤儿 entry 会
/// 破坏「冷单元按 session 自包含」的 G5 设计。孤儿 entry 的独立处理路径
/// 见 [`select_cold_orphan_entry_ids`] + `cli::run_archive_orphans`
/// （`archive-orphans` 子命令）：把全部孤儿 entry 合成进**一个**容器
/// session（[`NULL_SESSION_CONTAINER_ID`]）单独归档，不与本函数的正常
/// session 选择域混在一起。
pub fn select_cold_sessions(
    hot_db_path: &Path,
    tier1_db_path: Option<&Path>,
    config: &SessionSelectConfig,
) -> Result<SelectionResult, SessionSelectError> {
    let conn = connection::open_readonly(hot_db_path)?;

    if let Some(tier1_path) = tier1_db_path {
        attach_tier1(&conn, tier1_path)?;
    }

    let selected = query_cooled_sessions(&conn, config.cutoff_ms, tier1_db_path.is_some())?;
    let all_cooled = query_cooled_sessions_without_exclusion(&conn, config.cutoff_ms)?;

    let selected_set: std::collections::HashSet<&String> = selected.iter().collect();
    let excluded_split_session_ids = all_cooled
        .into_iter()
        .filter(|sid| !selected_set.contains(sid))
        .collect();

    Ok(SelectionResult {
        selected_session_ids: selected,
        excluded_split_session_ids,
    })
}

/// **孤儿 entry 选择**（`session_id IS NULL OR session_id = ''`）：按
/// `started_at < cutoff_ms` 冷却谓词选出全部孤儿 entry 的 id 列表（升序，
/// 与 [`select_cold_sessions`] 的"先处理最老的"惯例一致）。
///
/// 与 [`select_cold_sessions`] 的关键区别：孤儿 entry 没有 session
/// 归属，谈不上「session-atomic」（不需要「同一 session 全部冷却才选」
/// 的 `HAVING MAX(...)` 语义），冷却谓词直接逐 entry 判定
/// `started_at < cutoff_ms`。也不做跨层排除检查——孤儿 entry 是否在
/// TIER-1/TIER-2 有残留不是本函数关心的问题（`archive-orphans` 子命令
/// 目前只处理 HOT 侧孤儿，TIER-1/TIER-2 孤儿吸收留给未来扩展，若有需要
/// 在报告中提出）。
pub fn select_cold_orphan_entry_ids(
    hot_db_path: &Path,
    config: &SessionSelectConfig,
) -> Result<Vec<String>, SessionSelectError> {
    let conn = connection::open_readonly(hot_db_path)?;
    let mut stmt = conn.prepare(
        "SELECT id FROM entries_v2
         WHERE (session_id IS NULL OR session_id = '')
           AND started_at < ?1
         ORDER BY started_at ASC, id ASC",
    )?;
    let ids = stmt
        .query_map([config.cutoff_ms], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ids)
}

/// 把一个文件系统路径编码进 sqlite URI 的 `file:` scheme（供
/// [`attach_tier1`] 使用）。
///
/// **2 minor 修复之一（Phase 5 收尾）**：原实现直接 `format!("file:{}?
/// mode=ro", path.display())`，若 `path` 本身含 `?`/`#`/`%` 等 URI 保留
/// 字符（sqlite URI 语法里 `?` 引出 query 参数、`#` 引出 fragment，Linux
/// 文件名允许含这些字符——虽然现网路径罕见，但用户自定义
/// `--tier1-db`/`ARCHIVE_DIR` 时不能排除），会把路径错误地截断/拆分成
/// 「路径的一部分 + 意外的 query 参数」，导致 ATTACH 打开了错误的文件
/// 甚至报出难以理解的 sqlite 错误。按 sqlite URI 规范对路径的保留字符
/// 做 `%XX` 百分号转义（`%` 本身也须先转义为 `%25`，否则会和后续转义的
/// `%XX` 产生歧义）。
fn encode_path_for_sqlite_uri(path: &Path) -> String {
    let raw = path.to_string_lossy();
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '?' => out.push_str("%3F"),
            '#' => out.push_str("%23"),
            '%' => out.push_str("%25"),
            ' ' => out.push_str("%20"),
            _ => out.push(ch),
        }
    }
    out
}

/// ATTACH 一个 TIER-1 `archive.db`（只读）为 `tier1`，供后续跨库
/// `NOT EXISTS` 查询引用 `tier1.entries_v2`/`tier1.tier1_locator`/
/// `tier1.tier2_manifest`。
///
/// 若 `tier1_locator`/`tier2_manifest` 表在给定文件里不存在（例如一个
/// 尚未运行过 TS tier1-compact/tier2-seal 的早期 `archive.db`），后续查询
/// 会因为「表不存在」直接报 sqlite 错误而不是静默当作「没有残留」——
/// **这是刻意的（never-swallow-errors）**：宁可报错要求调用方确认
/// `archive.db` schema 完整，也不要在表缺失时悄悄放行本该排除的分裂
/// session。若某次真实运行的 `archive.db` 版本确实早于这两张表引入，
/// 调用方应先跑 TS 侧的 schema 迁移补齐表结构（`openArchiveDb` 已经会
/// 建这两张表，只是可能為空），再执行本选择。
fn attach_tier1(conn: &Connection, tier1_path: &Path) -> Result<(), SessionSelectError> {
    let uri = format!("file:{}?mode=ro", encode_path_for_sqlite_uri(tier1_path));
    conn.execute("ATTACH DATABASE ?1 AS tier1", [uri])?;
    Ok(())
}

/// **Phase 5 B 块（分裂 session 枚举器，major 修复）**：枚举「只存在于
/// TIER-1/TIER-2、HOT 完全没有残留」的分裂 session（现网 3 个真实 t2
/// seal 正是此类：HOT 侧已被 TS 级联删除）。
///
/// **为什么需要这个独立枚举器**：[`select_cold_sessions`] 的查询锚定在
/// HOT 的 `entries_v2`（`FROM entries_v2 e`），`excluded_split_session_ids`
/// 只能覆盖「HOT 侧仍有该 session 的行、但 TIER-1/TIER-2 也有残留」这一种
/// 分裂情形——它无法发现「HOT 侧一行都没有、只存在于 TIER-1/TIER-2」的
/// session，因为这类 session 压根不会出现在 HOT 查询的结果集里，既不在
/// `selected_session_ids` 也不在 `excluded_split_session_ids`，对 Phase 4
/// 的合并管线完全不可见——merge worklist 因此漏掉了这类 session。
///
/// **锚点**：以 TIER-1 `archive.db` 为锚（而非 HOT），扫描
/// `entries_v2`/`tier1_locator`/`tier2_manifest` 三张表的 `session_id`
/// 并集，排除任何在 HOT `entries_v2` 里仍有该 session_id 行的
/// session——那些交给 [`select_cold_sessions`]/`excluded_split_session_ids`
/// 处理，避免同一个 session 被两个枚举器重复纳入 merge worklist。
///
/// **不做冷却谓词过滤**：这类 session 的数据已经完全离开 HOT（被
/// TS 分层迁移/密封），谈不上「是否冷却」——它们本来就已经是冷数据，
/// 直接交给 Phase 4 合并管线即可，不需要额外的时间窗口判定。
pub fn enumerate_tier_only_split_sessions(
    hot_db_path: &Path,
    tier1_db_path: &Path,
) -> Result<Vec<String>, SessionSelectError> {
    let conn = connection::open_readonly(tier1_db_path)?;
    let uri = format!("file:{}?mode=ro", encode_path_for_sqlite_uri(hot_db_path));
    conn.execute("ATTACH DATABASE ?1 AS hot", [uri])?;

    let sql = "
        SELECT DISTINCT session_id FROM (
            SELECT session_id FROM entries_v2
            UNION SELECT session_id FROM tier1_locator
            UNION SELECT session_id FROM tier2_manifest
        ) t
        WHERE session_id IS NOT NULL AND session_id != ''
          AND NOT EXISTS (SELECT 1 FROM hot.entries_v2 h WHERE h.session_id = t.session_id)
        ORDER BY session_id ASC";

    let mut stmt = conn.prepare(sql)?;
    let ids = stmt
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ids)
}

/// 冷却谓词 + session-atomic + （若已 ATTACH tier1）跨层排除，一次查询
/// 完成。
fn query_cooled_sessions(
    conn: &Connection,
    cutoff_ms: i64,
    exclude_split: bool,
) -> Result<Vec<String>, SessionSelectError> {
    let sql = if exclude_split {
        "SELECT session_id AS sid FROM entries_v2 e
         WHERE session_id IS NOT NULL AND session_id != ''
         GROUP BY session_id
         HAVING MAX(started_at) < ?1
            AND NOT EXISTS (SELECT 1 FROM tier1.entries_v2 t WHERE t.session_id = e.session_id)
            AND NOT EXISTS (SELECT 1 FROM tier1.tier1_locator t WHERE t.session_id = e.session_id)
            AND NOT EXISTS (SELECT 1 FROM tier1.tier2_manifest t WHERE t.session_id = e.session_id)
         ORDER BY MIN(started_at) ASC"
    } else {
        "SELECT session_id AS sid FROM entries_v2 e
         WHERE session_id IS NOT NULL AND session_id != ''
         GROUP BY session_id
         HAVING MAX(started_at) < ?1
         ORDER BY MIN(started_at) ASC"
    };

    let mut stmt = conn.prepare(sql)?;
    let ids = stmt
        .query_map([cutoff_ms], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ids)
}

/// 不带跨层排除的冷却谓词查询（供计算 `excluded_split_session_ids` 的
/// 诊断信息：与「带排除」的结果做差集，得到「因分裂被排除」的集合）。
fn query_cooled_sessions_without_exclusion(
    conn: &Connection,
    cutoff_ms: i64,
) -> Result<Vec<String>, SessionSelectError> {
    query_cooled_sessions(conn, cutoff_ms, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_hot_db(dir: &std::path::Path, name: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, blob_gz BLOB);",
        )
        .unwrap();
        path
    }

    fn insert_entry(conn: &Connection, id: &str, session_id: Option<&str>, started_at: i64) {
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES (?1, ?2, ?3, x'00')",
            rusqlite::params![id, session_id, started_at],
        )
        .unwrap();
    }

    #[test]
    fn selects_only_fully_cooled_sessions_session_atomic() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_hot_db(dir.path(), "hot.db");
        let conn = Connection::open(&path).unwrap();

        // s1：全部早于 cutoff，应被选中。
        insert_entry(&conn, "e1", Some("s1"), 1000);
        insert_entry(&conn, "e2", Some("s1"), 1100);
        // s2：有一条晚于 cutoff（近期有活动），整个 session 不应被选中
        // （session-atomic：不能只选 s2 的一部分）。
        insert_entry(&conn, "e3", Some("s2"), 1000);
        insert_entry(&conn, "e4", Some("s2"), 9999);
        drop(conn);

        let result =
            select_cold_sessions(&path, None, &SessionSelectConfig { cutoff_ms: 5000 }).unwrap();

        assert_eq!(result.selected_session_ids, vec!["s1".to_string()]);
        assert!(result.excluded_split_session_ids.is_empty());
    }

    #[test]
    fn excludes_null_and_empty_session_id_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_hot_db(dir.path(), "hot.db");
        let conn = Connection::open(&path).unwrap();

        insert_entry(&conn, "e1", None, 1000);
        insert_entry(&conn, "e2", Some(""), 1000);
        insert_entry(&conn, "e3", Some("s1"), 1000);
        drop(conn);

        let result =
            select_cold_sessions(&path, None, &SessionSelectConfig { cutoff_ms: 5000 }).unwrap();

        assert_eq!(result.selected_session_ids, vec!["s1".to_string()]);
    }

    #[test]
    fn orders_selected_sessions_by_earliest_activity_ascending() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_hot_db(dir.path(), "hot.db");
        let conn = Connection::open(&path).unwrap();

        insert_entry(&conn, "e1", Some("newer"), 2000);
        insert_entry(&conn, "e2", Some("older"), 1000);
        drop(conn);

        let result =
            select_cold_sessions(&path, None, &SessionSelectConfig { cutoff_ms: 5000 }).unwrap();

        assert_eq!(
            result.selected_session_ids,
            vec!["older".to_string(), "newer".to_string()]
        );
    }

    #[test]
    fn select_cold_orphan_entry_ids_picks_null_and_empty_session_id_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_hot_db(dir.path(), "hot.db");
        let conn = Connection::open(&path).unwrap();

        insert_entry(&conn, "e1", None, 1000);
        insert_entry(&conn, "e2", Some(""), 1500);
        insert_entry(&conn, "e3", Some("s1"), 1000);
        // 未冷却的孤儿（晚于 cutoff）不应被选中。
        insert_entry(&conn, "e4", None, 9999);
        drop(conn);

        let ids =
            select_cold_orphan_entry_ids(&path, &SessionSelectConfig { cutoff_ms: 5000 }).unwrap();

        assert_eq!(ids, vec!["e1".to_string(), "e2".to_string()]);
    }

    #[test]
    fn select_cold_orphan_entry_ids_returns_empty_when_no_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_hot_db(dir.path(), "hot.db");
        let conn = Connection::open(&path).unwrap();
        insert_entry(&conn, "e1", Some("s1"), 1000);
        drop(conn);

        let ids =
            select_cold_orphan_entry_ids(&path, &SessionSelectConfig { cutoff_ms: 5000 }).unwrap();
        assert!(ids.is_empty());
    }

    #[test]
    fn encode_path_for_sqlite_uri_escapes_reserved_characters() {
        // 2 minor 修复（Phase 5 收尾）：`?`/`#`/`%`/空格 是 sqlite URI
        // 的保留/特殊字符，必须转义，否则会被误解析为 query/fragment
        // 边界或产生歧义的百分号转义序列。
        let path = Path::new("/tmp/weird?name#with%percent and space/archive.db");
        let encoded = encode_path_for_sqlite_uri(path);
        assert_eq!(
            encoded,
            "/tmp/weird%3Fname%23with%25percent%20and%20space/archive.db"
        );
    }

    #[test]
    fn select_cold_sessions_works_with_tier1_path_containing_reserved_uri_characters() {
        // 端到端验证：即使 tier1_db_path 含 `?`/`#` 等字符，
        // `select_cold_sessions` 的跨库排除查询仍能正确 ATTACH 并生效
        // （回归修复前的行为：未转义会导致 ATTACH 打开错误路径/报
        // 「无法解析 URI」错误）。
        let dir = tempfile::tempdir().unwrap();
        let weird_dir = dir.path().join("weird?dir#name");
        std::fs::create_dir_all(&weird_dir).unwrap();

        let hot_path = make_hot_db(dir.path(), "hot.db");
        let hot_conn = Connection::open(&hot_path).unwrap();
        insert_entry(&hot_conn, "e1", Some("split-session"), 1000);
        insert_entry(&hot_conn, "e2", Some("complete-session"), 1000);
        drop(hot_conn);

        let tier1_path = weird_dir.join("archive.db");
        let tier1_conn = Connection::open(&tier1_path).unwrap();
        tier1_conn
            .execute_batch(
                "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, status TEXT, blob_gz BLOB);
                 CREATE TABLE tier1_locator (entry_id TEXT PRIMARY KEY, session_id TEXT NOT NULL, seal_file TEXT NOT NULL, index_in_session INTEGER NOT NULL);
                 CREATE TABLE tier2_manifest (entry_id TEXT PRIMARY KEY, session_id TEXT, seal_file TEXT, index_in_session INTEGER);",
            )
            .unwrap();
        insert_entry(&tier1_conn, "e1-tier1", Some("split-session"), 500);
        drop(tier1_conn);

        let result = select_cold_sessions(
            &hot_path,
            Some(&tier1_path),
            &SessionSelectConfig { cutoff_ms: 5000 },
        )
        .unwrap();

        assert!(
            !result
                .selected_session_ids
                .contains(&"split-session".to_string()),
            "含特殊字符路径的 tier1_db 应仍能正确 ATTACH 并排除分裂 session"
        );
        assert!(
            result
                .selected_session_ids
                .contains(&"complete-session".to_string())
        );
    }
}
