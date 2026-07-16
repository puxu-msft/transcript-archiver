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
///
/// **细化后的定位（用户需求升级为按链分组 + 生成标记 session-id 后）**：
/// 本常量现在只在 [`crate::delete::delete_orphan_chain_groups`] 的多源
/// 校验里作为一个**诊断占位符**传给 `session_id` 参数（该参数只在
/// TIER-2 seal 分支里有意义，孤儿归档目前不提供 seal 源，因此这里传什么
/// 值都不影响正确性）——真正对外暴露、写进每个冷单元 `cold_meta.
/// session_id` 的值，是各自会话链的 [`generate_chain_session_id`] 生成
/// id，不再是这个固定容器名（旧版单容器实现已废弃，见
/// [`group_cold_orphan_entries_by_chain`]）。
pub const NULL_SESSION_CONTAINER_ID: &str = "__null_session__";

/// `cold_meta` 标记键：值为 `"1"` 时表示该冷单元的容器 `session_id`
/// （`cold_meta.session_id`）是归档器合成的，不是原始遥测数据中真实
/// 存在过的 session_id。
///
/// **为什么需要这个标记（用户需求核心）**：孤儿 entry 在原始
/// `entries_v2` 里的 `session_id` 全部是 NULL/空字符串——归档器为了让
/// 「一个连通分量对应一个冷单元文件」这件事有名字可用，才合成了一个
/// 确定性 id（[`generate_chain_session_id`]）。若不显式标记，未来任何
/// 读取这个冷单元的人（人工排查/离线分析工具）可能误以为
/// `cold_meta.session_id` 是原始遥测系统里真实分配过的 session
/// 标识符，从而做出错误推断（例如误以为客户端曾经真的携带过这个
/// session_id 头）。见 [`ORIGINAL_SESSION_ID_NULL_META_KEY`] 配套标记。
pub const GENERATED_SESSION_ID_META_KEY: &str = "session_id_generated";

/// `cold_meta` 标记键：值为 `"1"` 时表示该冷单元内**全部** entry 在原始
/// `entries_v2` 里的 `session_id` 列都是 NULL 或空字符串——与
/// [`GENERATED_SESSION_ID_META_KEY`] 配套，从「容器 id 是生成的」和
/// 「原始数据确实是 NULL」两个角度共同确认这是孤儿归档产物，而不是一个
/// 因某种 bug 产生的、看起来奇怪的普通 session 冷单元。
pub const ORIGINAL_SESSION_ID_NULL_META_KEY: &str = "original_session_id_null";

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
///
/// **调用方通常应改用 [`group_cold_orphan_entries_by_chain`]**（按
/// `prev_req_id` 连通分量分组、每组生成确定性 id）——本函数保留作为
/// 「不关心链结构、只要全部孤儿 entry_id 扁平列表」场景的底层查询，也
/// 供 [`group_cold_orphan_entries_by_chain`] 内部复用同一套冷却谓词。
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

/// 一条由 `prev_req_id` 连通分量还原出的孤儿会话链。
///
/// **命名澄清**：`generated_session_id` 不是原始数据的一部分——原始
/// `entries_v2.session_id` 对这些 entry 全部是 NULL/空字符串（见
/// [`GeneratedSessionMarker`] 的 cold_meta 标记，读者据此可判断
/// 「这个 session_id 是归档器合成的，不代表原始遥测里存在过这个值」）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanChainGroup {
    /// 归档器为该链合成的确定性 session_id（`gen-<sha256(root_entry_id)
    /// 前16位hex>`，见 [`generate_chain_session_id`]）。
    pub generated_session_id: String,
    /// 该链的根 entry_id（连通分量内 `prev_req_id` 链條不指向组内任何
    /// 其它成员的那个 entry；多根时取字典序最小的一个，保证确定性——
    /// 见 [`group_cold_orphan_entries_by_chain`] 文档「多根处理」）。
    pub root_entry_id: String,
    /// 该链全部成员的 entry_id（按 `started_at` 升序，`select_cold_
    /// sessions` 惯例的组内版本；不含链外任何 entry）。
    pub entry_ids: Vec<String>,
}

/// 基于 `prev_req_id` 把全部孤儿 entry（`session_id IS NULL OR ''`）分组
/// 为连通分量（无向：`a.prev_req_id = b.id` 或 `b.prev_req_id = a.id`
/// 都视为 a、b 同链），每个连通分量对应未来的**一个**冷单元文件。
///
/// **为什么是连通分量而不是「跟着 prev_req_id 一路走到底」的单向链**：
/// `prev_req_id` 本身在源库里只是「同 (session, agent) 分组内最近一次
/// 请求」的单向指针（见 `search-index-write.ts` 的
/// `UPDATE_PREV_REQ_ID_SQL` 注释——孤儿 entry 的 `session_id`/`agent_id`
/// 全部 `IS NULL`，因此 SQL 里 `e2.session_id IS entries_v2.session_id`
/// 对全部孤儿互相成立，`prev_req_id` 实际上把**全部**孤儿串成一条按
/// `started_at` 排序的链——但用户要求的是「通用支持 N 条独立链」的分组
/// 逻辑，不能假设现网这次恰好是 1 条链就把实现写死成单向遍历）。用
/// 无向连通分量分组，即使未来某次孤儿数据里 `prev_req_id` 出现分叉/
/// 多个独立子图（例如两个完全独立的 in-flight 请求恰好都没有
/// `session_id`），也能各自正确分组，不会把本不相关的两条链错误合并
/// 或错误拆散。
///
/// **算法**：并查集（union-find），对 `expected_ids`（通常是
/// [`select_cold_orphan_entry_ids`] 的返回值）中的每个 entry_id：
/// 1. 若其 `prev_req_id` 也在 `expected_ids` 集合内（即 prev 本身也是
///    满足冷却谓词的孤儿），union 两者。
/// 2. `prev_req_id` 指向集合外的 entry（例如 prev 本身有真实
///    session_id、或 prev 已被归档删除、或压根不存在）时，不 union——
///    这类边界情况下该 entry 仍归入「以自己为根」的单成员分量，不会
///    因为一个外部指针就跨界连到不相关的分组。
///
/// **多根处理**：理论上一个连通分量内可能存在多个「入度为 0」的根
/// （如两条独立子链因为某个中间 entry 的 `prev_req_id` 被错误共享而
/// 被 union 到一起——现网未观察到，但不假设不会发生）；为保证
/// **确定性**（同一份数据重跑必须得到同一个 [`OrphanChainGroup`] 集合），
/// 取该分量内字典序最小的 entry_id 作为 [`OrphanChainGroup::root_entry_id`]
/// 参与 session_id 生成，而不是依赖并查集内部实现细节的“代表元”（那个
/// 会随实现变化，不满足确定性要求）。
///
/// **内存**：一次性读出全部孤儿 `(id, prev_req_id, started_at)` 三元组
/// （孤儿总数现网实测 709，即使未来涨到数万也只是数万个短字符串三元组，
/// 与「展开 entry 全部内容」的量级完全不同，不违反 NFR2——真正的内存
/// 有界靠 [`crate::cli::run_archive_orphans`] 对每组仍然流式读取/写入
/// entry 内容，本函数只处理轻量的 id 级图结构）。
pub fn group_cold_orphan_entries_by_chain(
    hot_db_path: &Path,
    config: &SessionSelectConfig,
) -> Result<Vec<OrphanChainGroup>, SessionSelectError> {
    let conn = connection::open_readonly(hot_db_path)?;
    let mut stmt = conn.prepare(
        "SELECT id, prev_req_id, started_at FROM entries_v2
         WHERE (session_id IS NULL OR session_id = '')
           AND started_at < ?1
         ORDER BY started_at ASC, id ASC",
    )?;
    let rows: Vec<(String, Option<String>, i64)> = stmt
        .query_map([config.cutoff_ms], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(stmt);
    drop(conn);

    Ok(group_orphan_rows_by_chain(rows))
}

/// [`group_cold_orphan_entries_by_chain`] 的纯函数核心（不依赖 sqlite
/// 连接，供单元测试直接构造行数据验证并查集逻辑，不需要每次都建
/// fixture 数据库）。
fn group_orphan_rows_by_chain(
    rows: Vec<(String, Option<String>, i64)>,
) -> Vec<OrphanChainGroup> {
    use std::collections::HashMap;

    if rows.is_empty() {
        return Vec::new();
    }

    // 索引：entry_id -> 该行在 `rows` 中的下标，供并查集 union 时把
    // `prev_req_id` 字符串解析成下标。
    let index_of: HashMap<&str, usize> = rows
        .iter()
        .enumerate()
        .map(|(i, (id, _, _))| (id.as_str(), i))
        .collect();

    let mut parent: Vec<usize> = (0..rows.len()).collect();

    fn find(parent: &mut [usize], x: usize) -> usize {
        if parent[x] != x {
            parent[x] = find(parent, parent[x]);
        }
        parent[x]
    }

    fn union(parent: &mut [usize], a: usize, b: usize) {
        let ra = find(parent, a);
        let rb = find(parent, b);
        if ra != rb {
            // 按下标数值大小固定谁并入谁（而非「秩」/「大小」启发式）——
            // 分组结果本身不依赖这个选择（并查集只决定连通性，不决定
            // 谁是"代表元"，代表元的选取见后面按字典序重新求根的步骤），
            // 这里选最简单的实现，保持确定性不依赖 union 调用顺序。
            let (lo, hi) = if ra < rb { (ra, rb) } else { (rb, ra) };
            parent[hi] = lo;
        }
    }

    for (i, (_, prev_req_id, _)) in rows.iter().enumerate() {
        if let Some(prev_id) = prev_req_id
            && let Some(&j) = index_of.get(prev_id.as_str())
        {
            union(&mut parent, i, j);
        }
    }

    // 按并查集的根下标分桶。
    let mut buckets: HashMap<usize, Vec<usize>> = HashMap::new();
    for i in 0..rows.len() {
        let root = find(&mut parent, i);
        buckets.entry(root).or_default().push(i);
    }

    let mut groups: Vec<OrphanChainGroup> = buckets
        .into_values()
        .map(|mut member_indices| {
            // 组内按 (started_at, id) 升序（与 `select_cold_orphan_entry_ids`
            // 的排序一致，"先处理最老的"惯例）。
            member_indices.sort_by(|&a, &b| {
                (rows[a].2, rows[a].0.as_str()).cmp(&(rows[b].2, rows[b].0.as_str()))
            });
            let entry_ids: Vec<String> = member_indices.iter().map(|&i| rows[i].0.clone()).collect();
            // **确定性根**：字典序最小的 entry_id（而非并查集内部代表
            // 元），见函数文档「多根处理」。
            let root_entry_id = entry_ids.iter().min().cloned().unwrap_or_default();
            let generated_session_id = generate_chain_session_id(&root_entry_id);
            OrphanChainGroup {
                generated_session_id,
                root_entry_id,
                entry_ids,
            }
        })
        .collect();

    // 组间按根 entry_id 排序，保证 [`group_cold_orphan_entries_by_chain`]
    // 返回顺序本身也是确定性的（不依赖 `HashMap` 迭代顺序）。
    groups.sort_by(|a, b| a.root_entry_id.cmp(&b.root_entry_id));
    groups
}

/// 为一条孤儿会话链生成**确定性**合成 session_id：
/// `gen-<sha256(root_entry_id) 前 16 位 hex>`。
///
/// **确定性**是硬约束（重跑同一份源数据必须得到同一个生成 id，否则
/// ledger 幂等判据、cold_unit_dir 里的文件名都会在重跑间漂移，NFR6
/// 幂等重入直接失效）——固定为 `root_entry_id` 的纯函数，不依赖任何
/// 运行时状态（时间戳、随机数、进程内计数器等）。
///
/// **前缀 `gen-`**：让文件名/日志一眼可辨「这是归档器合成的 id，不是
/// 原始遥测 session_id」（真实 session_id 由 Claude Code 生成的 UUID
/// 或类似标识符，不会带这个前缀，冲突概率可忽略）。
///
/// **16 位 hex（64 bit）**：sha256 摘要的前 8 字节。孤儿链数量现网 1
/// 条、可预见的未来也是个位数到几十条量级，64 bit 的碰撞概率
/// （生日悖论下需要约 2^32 条链才有显著碰撞风险）远超实际需求，选择
/// 全 32 字节反而让文件名/日志过长，不利于人工核对。
pub fn generate_chain_session_id(root_entry_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(root_entry_id.as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        use std::fmt::Write;
        let _ = write!(hex, "{byte:02x}");
    }
    format!("gen-{hex}")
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

    fn make_hot_db_with_prev_req_id(dir: &std::path::Path, name: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, prev_req_id TEXT, blob_gz BLOB);",
        )
        .unwrap();
        path
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_entry_with_prev(
        conn: &Connection,
        id: &str,
        session_id: Option<&str>,
        started_at: i64,
        prev_req_id: Option<&str>,
    ) {
        conn.execute(
            "INSERT INTO entries_v2 (id, session_id, started_at, prev_req_id, blob_gz) VALUES (?1, ?2, ?3, ?4, x'00')",
            rusqlite::params![id, session_id, started_at, prev_req_id],
        )
        .unwrap();
    }

    #[test]
    fn generate_chain_session_id_is_deterministic_and_prefixed() {
        let a = generate_chain_session_id("root-1");
        let b = generate_chain_session_id("root-1");
        assert_eq!(a, b, "同一 root_entry_id 必须产生相同的生成 id（幂等）");
        assert!(a.starts_with("gen-"));
        assert_eq!(a.len(), "gen-".len() + 16, "16 位 hex（64 bit）");

        let c = generate_chain_session_id("root-2");
        assert_ne!(a, c, "不同 root_entry_id 应产生不同 id");
    }

    #[test]
    fn group_cold_orphan_entries_by_chain_splits_two_independent_prev_req_id_chains() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_hot_db_with_prev_req_id(dir.path(), "hot.db");
        let conn = Connection::open(&path).unwrap();

        // 链 A：a1 <- a2 <- a3（a2.prev_req_id = a1，a3.prev_req_id = a2）。
        insert_entry_with_prev(&conn, "a1", None, 1000, None);
        insert_entry_with_prev(&conn, "a2", None, 1100, Some("a1"));
        insert_entry_with_prev(&conn, "a3", None, 1200, Some("a2"));
        // 链 B：完全独立的另一条链。
        insert_entry_with_prev(&conn, "b1", Some(""), 2000, None);
        insert_entry_with_prev(&conn, "b2", Some(""), 2100, Some("b1"));
        // 正常 session 的 entry：不应出现在任何孤儿分组里。
        insert_entry_with_prev(&conn, "normal", Some("real-session"), 1000, None);
        drop(conn);

        let groups =
            group_cold_orphan_entries_by_chain(&path, &SessionSelectConfig { cutoff_ms: 5000 })
                .unwrap();

        assert_eq!(groups.len(), 2, "应拆分成 2 条独立链");

        let group_a = groups.iter().find(|g| g.entry_ids.contains(&"a1".to_string())).unwrap();
        assert_eq!(group_a.root_entry_id, "a1");
        assert_eq!(
            group_a.entry_ids,
            vec!["a1".to_string(), "a2".to_string(), "a3".to_string()]
        );
        assert_eq!(
            group_a.generated_session_id,
            generate_chain_session_id("a1")
        );

        let group_b = groups.iter().find(|g| g.entry_ids.contains(&"b1".to_string())).unwrap();
        assert_eq!(group_b.root_entry_id, "b1");
        assert_eq!(group_b.entry_ids, vec!["b1".to_string(), "b2".to_string()]);
        assert_eq!(
            group_b.generated_session_id,
            generate_chain_session_id("b1")
        );

        assert_ne!(group_a.generated_session_id, group_b.generated_session_id);

        // 正常 session entry 不应出现在任何分组里。
        for group in &groups {
            assert!(!group.entry_ids.contains(&"normal".to_string()));
        }
    }

    #[test]
    fn group_cold_orphan_entries_by_chain_treats_entry_with_prev_outside_cooled_set_as_singleton() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_hot_db_with_prev_req_id(dir.path(), "hot.db");
        let conn = Connection::open(&path).unwrap();

        // e1 的 prev_req_id 指向一个不存在/不在冷却集合内的 id：应独立
        // 成组，而不是因为一个悬空指针被跨界连到别处。
        insert_entry_with_prev(&conn, "e1", None, 1000, Some("does-not-exist"));
        insert_entry_with_prev(&conn, "e2", None, 2000, None);
        drop(conn);

        let groups =
            group_cold_orphan_entries_by_chain(&path, &SessionSelectConfig { cutoff_ms: 5000 })
                .unwrap();

        assert_eq!(groups.len(), 2, "两个悬空/独立 entry 应各自成一组");
    }

    #[test]
    fn group_cold_orphan_entries_by_chain_returns_empty_when_no_orphans() {
        let dir = tempfile::tempdir().unwrap();
        let path = make_hot_db_with_prev_req_id(dir.path(), "hot.db");
        let conn = Connection::open(&path).unwrap();
        insert_entry_with_prev(&conn, "e1", Some("s1"), 1000, None);
        drop(conn);

        let groups =
            group_cold_orphan_entries_by_chain(&path, &SessionSelectConfig { cutoff_ms: 5000 })
                .unwrap();
        assert!(groups.is_empty(), "空 fixture 应优雅返回 0 组，不报错");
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
