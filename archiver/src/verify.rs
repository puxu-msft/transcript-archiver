//! 无损校验（FR4，Phase 3：升级为「删除前必过」的强制流式校验闸门，
//! 不提供绕过开关）。
//!
//! Phase 1/2 版本只做两个 `serde_json::Value` 的 canonical 比较，调用方
//! 需要自行组装「冷单元重建结果 vs 源」的比较值（`tests/coldunit_roundtrip_test.rs`
//! 里的 `entry_to_canonical_value`/`assembled_to_canonical_value` 就是当时
//! 手工组装的地面真值逻辑）。Phase 3 把这套地面真值逻辑收编进本模块（原
//! 测试文件同步改为调用本模块的公开函数，消除「测试自己一套、生产代码
//! 另一套」的重复与漂移风险），并在此基础上提供
//! [`verify_cold_unit_against_source`]：**流式**逐 entry 比对整个 session，
//! 供 [`crate::delete`] 的强制校验闸门直接调用。
//!
//! **内存有界（NFR2）的关键**：本模块**不**一次性把冷单元或源 session
//! 物化成 `Vec<Entry>`/`Vec<AssembledEntry>` 再比较——冷单元一侧用
//! [`crate::coldunit::reader::read_cold_unit_entries`] 的流式迭代器逐个
//! 取出 `AssembledEntry`；源一侧对每个 `entry_id` 单独调用
//! [`crate::db::hot::read_entry`]（本身就是「按 id 单条查询」，不会带出
//! 整个 session）。任意时刻只有「当前正在比较的一对 entry」常驻内存，
//! 真实 1445-entry 超大 session 也不会在校验闸门这一步 OOM。
//!
//! canonical 语义（对齐 spec G2）：
//! - object 键顺序不敏感（`serde_json::Value` 默认 `BTreeMap` 存储，天然
//!   如此）。
//! - array 顺序敏感（不做排序坍缩）。
//! - 数值类型等价但不做归一化（`1` 与 `1.0` 视为不同值，因为
//!   `serde_json::Number` 内部区分整数/浮点表示，`PartialEq` 会认为它们
//!   不相等——这正是 spec 要求的「不做归一化」）。
//! - 不做 Unicode 归一化（`String` 的 `PartialEq` 是逐字节比较，NFC/NFD
//!   两种形式不会被坍缩为相等）。
//!
//! **不可关闭的设计（FR4 硬约束）**：本模块不提供任何「跳过校验」
//! 的参数/feature flag/测试专用后门——[`verify_cold_unit_against_source`]
//! 唯一的对外入口就是「完整跑一遍」，调用方（[`crate::delete`]）只能
//! 得到「通过」或「带错误详情的失败」两种结果，没有第三条路径。

use std::collections::HashMap;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use thiserror::Error;

use crate::coldunit::reader::{AssembledEntry, ReadError, read_cold_unit_entries};
use crate::db::hot::{self, HotReadError};
use crate::db::seal_reader::{self, SealReadError};
use crate::db::tier1::{self, Tier1ReadError};
use crate::model::Entry;

/// 两个 JSON 值是否 canonical 相等。
///
/// 直接委托给 `serde_json::Value` 的 `PartialEq`——见模块级文档，这已经
/// 是 spec 要求的 canonical 语义，不需要额外手写比较逻辑。
pub fn canonical_eq(a: &Value, b: &Value) -> bool {
    a == b
}

/// 比较失败时给出一个粗粒度的可读描述，帮助定位第一处不一致（不做逐字段
/// diff——那不是强制闸门的职责，能报出「哪个 entry、大致哪里」已经足够
/// 定位问题，逐字段 diff 留给人工用 `sqlite3` CLI 直接检查冷单元）。
pub fn describe_mismatch(a: &Value, b: &Value) -> String {
    if a == b {
        return "值相等，无 mismatch".to_string();
    }
    format!(
        "canonical 比较不相等:\n  左值: {}\n  右值: {}",
        truncate_for_display(a),
        truncate_for_display(b)
    )
}

fn truncate_for_display(v: &Value) -> String {
    let s = serde_json::to_string(v).unwrap_or_else(|_| "<序列化失败>".to_string());
    const MAX_LEN: usize = 500;
    if s.len() > MAX_LEN {
        format!("{}...(截断，总长 {} 字节)", &s[..MAX_LEN], s.len())
    } else {
        s
    }
}

/// 把源 `Entry` 的**全部字段**（scalars + head_payload + stages + aux）
/// 序列化成一份独立的 canonical `Value`，作为地面真值。
///
/// 刻意不复用 [`crate::coldunit::writer`]/[`crate::coldunit::reader`] 内部
/// 的任何数据结构或转换逻辑——这是「独立地面真值」而非「同源互验」的
/// 关键：只依赖 `Entry` 自身的公开字段，与被测代码的实现细节
/// （`EntryManifest`/`ManifestStageEntry` 等）完全解耦。
pub fn entry_to_canonical_value(entry: &Entry) -> Value {
    let mut stages: Vec<Value> = entry
        .stages
        .iter()
        .map(|s| {
            json!({
                "stage": s.stage,
                "attempt_index": s.attempt_index,
                "payload": s.payload,
            })
        })
        .collect();
    // stage 顺序不是语义（源里的顺序取决于 sqlite 查询排序，冷单元重建
    // 顺序取决于 manifest 里的顺序），按 (stage, attempt_index) 排序后
    // 再比较，避免顺序差异造成假失败。
    stages.sort_by(|a, b| {
        (a["stage"].as_str(), a["attempt_index"].as_i64())
            .cmp(&(b["stage"].as_str(), b["attempt_index"].as_i64()))
    });

    let mut aux: Vec<Value> = entry
        .aux
        .iter()
        .map(|a| json!({"source": a.source, "text": a.text}))
        .collect();
    aux.sort_by(|a, b| a["source"].as_str().cmp(&b["source"].as_str()));

    json!({
        "id": entry.id,
        "session_id": entry.session_id,
        "scalars": Value::Object(entry.scalars.clone()),
        "head_payload": entry.head_payload,
        "stages": stages,
        "aux": aux,
    })
}

/// 把冷单元读回的 `AssembledEntry` 的**全部字段**序列化成一份独立的
/// canonical `Value`，字段集合、排序规则与 [`entry_to_canonical_value`]
/// 严格对称，确保两者可直接 canonical 比较。
pub fn assembled_to_canonical_value(entry: &AssembledEntry) -> Value {
    let mut stages: Vec<Value> = entry
        .stages
        .iter()
        .map(|s| {
            json!({
                "stage": s.stage,
                "attempt_index": s.attempt_index,
                "payload": s.payload,
            })
        })
        .collect();
    stages.sort_by(|a, b| {
        (a["stage"].as_str(), a["attempt_index"].as_i64())
            .cmp(&(b["stage"].as_str(), b["attempt_index"].as_i64()))
    });

    let mut aux: Vec<Value> = entry
        .aux
        .iter()
        .map(|a| json!({"source": a.source, "text": a.text}))
        .collect();
    aux.sort_by(|a, b| a["source"].as_str().cmp(&b["source"].as_str()));

    json!({
        "id": entry.entry_id,
        "session_id": entry.session_id,
        "scalars": Value::Object(entry.scalars.clone()),
        "head_payload": entry.head_payload,
        "stages": stages,
        "aux": aux,
    })
}

/// 强制校验闸门相关的错误。任何一个变体都代表「校验未通过，绝不能删源」
/// ——[`crate::delete`] 收到 `Err` 必须直接中止该 session 的删除流程。
#[derive(Debug, Error)]
pub enum VerifyError {
    #[error("打开/读取源库失败: {0}")]
    SourceConnection(#[from] rusqlite::Error),

    #[error("读取冷单元失败（entry_id={entry_id:?}）: {source}")]
    ColdUnitRead {
        entry_id: Option<String>,
        #[source]
        source: ReadError,
    },

    #[error("读取源 entry 失败（entry_id={entry_id}）: {source}")]
    SourceEntryRead {
        entry_id: String,
        #[source]
        source: HotReadError,
    },

    #[error("读取 TIER-1 源 entry 失败（entry_id={entry_id}）: {source}")]
    Tier1EntryRead {
        entry_id: String,
        #[source]
        source: Tier1ReadError,
    },

    #[error("读取 TIER-2 seal 源 entry 失败（entry_id={entry_id}）: {source}")]
    SealEntryRead {
        entry_id: String,
        #[source]
        source: SealReadError,
    },

    #[error(
        "entry {entry_id} 全字段（scalars+head_payload+stages+aux）重建后与源不 canonical 相等: {detail}"
    )]
    Mismatch { entry_id: String, detail: String },

    #[error(
        "entry 数量不一致：源 session（session_id={session_id}）有 {expected} 个 entry，冷单元只重建出 {actual} 个——冷单元可能遗漏了 entry"
    )]
    EntryCountMismatch {
        session_id: String,
        expected: usize,
        actual: usize,
    },

    #[error(
        "entry_id={entry_id} 在冷单元里出现，但在全部已提供的源（HOT/TIER-1/TIER-2）里都找不到——source_tier 标记与实际来源不一致，或调用方未提供覆盖该 entry 来源的连接"
    )]
    EntryNotFoundInAnySource { entry_id: String },

    #[error("TIER-2 seal 文件打开失败（entry_id={entry_id}, seal_file={seal_file}）: {source}")]
    SealFileOpen {
        entry_id: String,
        seal_file: String,
        #[source]
        source: rusqlite::Error,
    },
}

/// 一次成功校验的统计（供 [`crate::delete`] 记入 ledger/日志）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerifyReport {
    /// 本次校验逐 entry 比对通过的数量（= session 的 entry 总数）。
    pub checked_entry_count: usize,
}

/// **FR4 强制校验闸门**：流式逐 entry 比对「冷单元重建 vs 源」，全部
/// entry canonical 相等才返回 `Ok`。任何一处不一致（含 entry 数量对不上、
/// 某个 entry 在源里查不到）都返回 `Err`，调用方必须视为「校验未通过、
/// 不可删源」。
///
/// `source_conn` 应指向该 session 数据实际所在的库（HOT `history.db` 或
/// TIER-1 `archive.db`，取决于 [`crate::ledger::SourceTier`]），
/// `session_id` 用于从源库按 session 查询期望的 entry 集合（用于校验
/// 「数量对得上」，防止冷单元漏收 entry 却在逐个比对时因为找不到源而
/// 误判为「通过」——必须反向也校验一次「源里有多少，冷单元里也读出了
/// 多少」）。
///
/// **单源快捷方式**：本函数内部委托给 [`verify_cold_unit_against_sources`]
/// （只提供 `hot` 一个来源），保留供 hot-only session（未合并、未跨层的
/// 完整 session）的既有调用方（`crate::delete`）继续使用，不强制它们
/// 立刻改用多源接口。
pub fn verify_cold_unit_against_source(
    cold_unit_path: &Path,
    source_conn: &Connection,
    session_id: &str,
) -> Result<VerifyReport, VerifyError> {
    verify_cold_unit_against_sources(
        cold_unit_path,
        &VerifySources {
            hot: Some(source_conn),
            tier1: None,
            tier2_seal_files: Vec::new(),
        },
        session_id,
    )
}

/// 多源校验的输入：HOT 连接 / TIER-1（连接 + `archive-t1-*.db` 所在目录）/
/// TIER-2 seal 文件路径列表，三者均可选——与 [`crate::merge::MergeSources`]
/// 保持同构（Phase 5 A 块：merged 冷单元的期望集是三层并集，逐 entry 按
/// 其实际来源分派读取，而非假设单源）。
#[derive(Default)]
pub struct VerifySources<'a> {
    pub hot: Option<&'a Connection>,
    pub tier1: Option<(&'a Connection, &'a Path)>,
    pub tier2_seal_files: Vec<std::path::PathBuf>,
}

/// **Phase 5 A 块（多源 verify，阻断 merged 回收）**：泛化
/// [`verify_cold_unit_against_source`] 为多源——期望集 = HOT ∪ TIER-1 ∪
/// TIER-2（三层 `entries_v2`/seal `entryIds` 并集），逐 entry 按其**实际
/// 来源**分派到 [`hot::read_entry`]/[`tier1::read_tier1_entry`]/
/// [`seal_reader::read_sealed_entry`]，而不是只查一个 conn 的
/// `entries_v2`。Merged 冷单元（`SourceTier::Merged`）的 entry 是三层
/// 并集，单源 verify 必然因为「源里查不到」而报
/// [`VerifyError::SourceEntryRead`]/`EntryCountMismatch`——merged 单元
/// 因此永远过不了删源第二闸门。hot-only session（`sources.tier1`/
/// `tier2_seal_files` 均为空）退化为原单源路径（逐 entry 只会命中 HOT
/// 分支，行为与旧实现完全一致）。
///
/// **内存有界**：与单源版本一样，冷单元一侧用流式
/// [`read_cold_unit_entries`] 迭代器；源一侧对每个 entry 只按需打开/查询
/// 一次（HOT/TIER-1 是索引查询，TIER-2 seal 是流式行定位，见
/// `db::seal_reader` 模块文档），不会一次性把整层数据物化。
pub fn verify_cold_unit_against_sources(
    cold_unit_path: &Path,
    sources: &VerifySources,
    session_id: &str,
) -> Result<VerifyReport, VerifyError> {
    let expected_ids = collect_expected_ids(sources, session_id)?;
    let expected_count = expected_ids.len();

    let reader =
        read_cold_unit_entries(cold_unit_path).map_err(|source| VerifyError::ColdUnitRead {
            entry_id: None,
            source,
        })?;

    let mut checked_entry_count = 0usize;
    for assembled_result in reader {
        let assembled: AssembledEntry =
            assembled_result.map_err(|source| VerifyError::ColdUnitRead {
                entry_id: None,
                source,
            })?;

        let source_entry = read_entry_from_any_source(sources, &assembled.entry_id, session_id)?;

        let source_value = entry_to_canonical_value(&source_entry);
        let assembled_value = assembled_to_canonical_value(&assembled);

        if !canonical_eq(&source_value, &assembled_value) {
            return Err(VerifyError::Mismatch {
                entry_id: assembled.entry_id.clone(),
                detail: describe_mismatch(&source_value, &assembled_value),
            });
        }

        checked_entry_count += 1;
    }

    if checked_entry_count != expected_count {
        return Err(VerifyError::EntryCountMismatch {
            session_id: session_id.to_string(),
            expected: expected_count,
            actual: checked_entry_count,
        });
    }

    Ok(VerifyReport {
        checked_entry_count,
    })
}

/// **终审复核 major #2 修复（跨层删除的部分层重入）**：
/// [`verify_cold_unit_against_sources`] 的宽松变体，供
/// [`crate::delete::delete_merged_or_legacy_session`] 在"部分层已经删除
/// 完成、部分层仍待删除"的中断重入场景下使用。
///
/// **与严格版本的区别**：严格版本遍历冷单元的**全部** entry，任何一个
/// 在 `sources` 里都找不到就报 `EntryNotFoundInAnySource`——这在"首次
/// 删除决策"场景下是正确的（源必须完整存在才能证明冷单元与源语义
/// 等价）。但跨层删除天然分层提交（HOT/TIER-1 各自独立事务，seal 文件
/// 独立于数据库行），若进程在"HOT 层已删、TIER-1 层未删"的窗口期被杀，
/// resume 时调用方（`cli::run_archive_legacy`）会重新查询当前残留状态
/// 并只为"仍有残留"的层构造 `sources`（HOT 层因为已经空了，
/// `sources.hot` 会是 `None`）——这时严格版本会把"本就应该已经不在
/// HOT 里"的 entry 误判为"哪儿都找不到"而报错，导致 resume 卡死在这个
/// session 上（这正是 major #2 描述的运维死锁：不是数据丢失，只是流程
/// 卡住需要人工干预）。
///
/// **本函数只验证"仍可从 `sources` 追溯到的 entry"**：对冷单元里
/// entry_id 不属于 [`collect_expected_ids`] 结果集的 entry——直接跳过
/// （不计入 `checked_entry_count`，也不报错）。这些 entry 被信任为
/// "属于已经在之前一次成功调用里验证+删除过的层"，因为
/// `delete_merged_or_legacy_session` 只有在通过校验后才会真正执行删除，
/// 这次的宽松跳过不是绕开校验，而是承认"这部分校验已经在之前那次调用
/// 里做过了，源现在已经不在了没法重新验，也不需要重新验"。
///
/// **仍然保留的正确性保证**：`sources` 里能追溯到的每一个 entry
/// **必须**在冷单元里找到且 canonical 相等，且 `checked_entry_count`
/// 必须精确等于 `expected_count`（即：仍有残留的那些层的 entry 一个都
/// 不能少、内容一个都不能错）——这条硬约束防止"冷单元本身缺失/损坏"
/// 被误判为"安全重入"。
pub fn verify_cold_unit_against_sources_allow_partial(
    cold_unit_path: &Path,
    sources: &VerifySources,
    session_id: &str,
) -> Result<VerifyReport, VerifyError> {
    let expected_ids = collect_expected_ids(sources, session_id)?;
    let expected_set: std::collections::HashSet<&str> =
        expected_ids.iter().map(|s| s.as_str()).collect();
    let expected_count = expected_ids.len();

    let reader =
        read_cold_unit_entries(cold_unit_path).map_err(|source| VerifyError::ColdUnitRead {
            entry_id: None,
            source,
        })?;

    let mut checked_entry_count = 0usize;
    for assembled_result in reader {
        let assembled: AssembledEntry =
            assembled_result.map_err(|source| VerifyError::ColdUnitRead {
                entry_id: None,
                source,
            })?;

        // 宽松版本的关键区别：不在 `expected_set`（即当前提供的 sources
        // 都追溯不到）的 entry 直接跳过，信任它属于已经在之前一次调用
        // 里验证+删除过的层。
        if !expected_set.contains(assembled.entry_id.as_str()) {
            continue;
        }

        let source_entry = read_entry_from_any_source(sources, &assembled.entry_id, session_id)?;

        let source_value = entry_to_canonical_value(&source_entry);
        let assembled_value = assembled_to_canonical_value(&assembled);

        if !canonical_eq(&source_value, &assembled_value) {
            return Err(VerifyError::Mismatch {
                entry_id: assembled.entry_id.clone(),
                detail: describe_mismatch(&source_value, &assembled_value),
            });
        }

        checked_entry_count += 1;
    }

    if checked_entry_count != expected_count {
        return Err(VerifyError::EntryCountMismatch {
            session_id: session_id.to_string(),
            expected: expected_count,
            actual: checked_entry_count,
        });
    }

    Ok(VerifyReport {
        checked_entry_count,
    })
}

/// 收集 `session_id` 在三层的期望 entry_id 并集（去重，供
/// [`verify_cold_unit_against_sources`] 校验「数量对得上」）。三层理论上
/// 互斥（同 [`crate::merge`] 的假设），这里用 `HashMap` 去重只是防御性的
/// （若真的重叠，按遇到顺序保留，不影响「并集大小」这个校验目的）。
fn collect_expected_ids(
    sources: &VerifySources,
    session_id: &str,
) -> Result<Vec<String>, VerifyError> {
    let mut seen: HashMap<String, ()> = HashMap::new();
    let mut ids = Vec::new();

    if let Some(hot_conn) = sources.hot {
        let mut stmt = hot_conn.prepare("SELECT id FROM entries_v2 WHERE session_id = ?1")?;
        let hot_ids = stmt
            .query_map([session_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for id in hot_ids {
            if seen.insert(id.clone(), ()).is_none() {
                ids.push(id);
            }
        }
    }

    if let Some((tier1_conn, _seal_dir)) = sources.tier1 {
        // TIER-1 `entries_v2` 与 HOT 同 schema——即使 heavy stage 数据已被
        // compact 搬到独立 seal 文件，索引行本身仍留在 `entries_v2` 里
        // （`db::tier1` 模块文档），这条查询同样覆盖 compact/未 compact
        // 两种情况。
        let mut stmt = tier1_conn.prepare("SELECT id FROM entries_v2 WHERE session_id = ?1")?;
        let tier1_ids = stmt
            .query_map([session_id], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for id in tier1_ids {
            if seen.insert(id.clone(), ()).is_none() {
                ids.push(id);
            }
        }
    }

    for seal_path in &sources.tier2_seal_files {
        let seal_conn =
            Connection::open_with_flags(seal_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let path_str = seal_path.to_str().unwrap_or_default();
        let tier2_ids = seal_reader::read_v2_entry_ids(&seal_conn, path_str).map_err(|source| {
            VerifyError::SealEntryRead {
                entry_id: String::new(),
                source,
            }
        })?;
        for id in tier2_ids {
            if seen.insert(id.clone(), ()).is_none() {
                ids.push(id);
            }
        }
    }

    Ok(ids)
}

/// 按实际来源读取一个 entry：先 HOT（若提供且命中），再 TIER-1（若提供且
/// 命中，转发到 [`tier1::read_tier1_entry`]，内部自动分派直读/locator
/// 分支），再 TIER-2（遍历提供的 seal 文件，找到含该 entry_id 的那个，按
/// 其在 `entryIds` 里的位置转发到 [`seal_reader::read_sealed_entry`]）。
/// 全部来源都未命中则返回
/// [`VerifyError::EntryNotFoundInAnySource`]（never-swallow-errors：明确
/// 报「哪个 entry、找遍了哪些来源都没有」，而不是静默跳过或误判为
/// 「通过"）。
fn read_entry_from_any_source(
    sources: &VerifySources,
    entry_id: &str,
    session_id: &str,
) -> Result<Entry, VerifyError> {
    if let Some(hot_conn) = sources.hot {
        let exists: bool = hot_conn
            .query_row(
                "SELECT 1 FROM entries_v2 WHERE id = ?1",
                [entry_id],
                |_row| Ok(()),
            )
            .optional()?
            .is_some();
        if exists {
            return hot::read_entry(hot_conn, entry_id).map_err(|source| {
                VerifyError::SourceEntryRead {
                    entry_id: entry_id.to_string(),
                    source,
                }
            });
        }
    }

    if let Some((tier1_conn, seal_dir)) = sources.tier1 {
        let exists: bool = tier1_conn
            .query_row(
                "SELECT 1 FROM entries_v2 WHERE id = ?1",
                [entry_id],
                |_row| Ok(()),
            )
            .optional()?
            .is_some();
        if exists {
            return tier1::read_tier1_entry(tier1_conn, seal_dir, entry_id).map_err(|source| {
                VerifyError::Tier1EntryRead {
                    entry_id: entry_id.to_string(),
                    source,
                }
            });
        }
    }

    for seal_path in &sources.tier2_seal_files {
        let seal_conn =
            Connection::open_with_flags(seal_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(|source| VerifyError::SealFileOpen {
                    entry_id: entry_id.to_string(),
                    seal_file: seal_path.display().to_string(),
                    source,
                })?;
        let path_str = seal_path.to_str().unwrap_or_default();
        let entry_ids = seal_reader::read_v2_entry_ids(&seal_conn, path_str).map_err(|source| {
            VerifyError::SealEntryRead {
                entry_id: entry_id.to_string(),
                source,
            }
        })?;
        if let Some(index_in_session) = entry_ids.iter().position(|id| id == entry_id) {
            let entry = seal_reader::read_sealed_entry(
                &seal_conn,
                path_str,
                index_in_session,
                Some(session_id),
            )
            .map_err(|source| VerifyError::SealEntryRead {
                entry_id: entry_id.to_string(),
                source,
            })?;
            return entry.ok_or_else(|| VerifyError::EntryNotFoundInAnySource {
                entry_id: entry_id.to_string(),
            });
        }
    }

    Err(VerifyError::EntryNotFoundInAnySource {
        entry_id: entry_id.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_eq_true_for_key_reordered_objects() {
        let a = json!({"a": 1, "b": 2});
        let b = json!({"b": 2, "a": 1});
        assert!(canonical_eq(&a, &b));
    }

    #[test]
    fn canonical_eq_false_for_reordered_arrays() {
        let a = json!([1, 2, 3]);
        let b = json!([3, 2, 1]);
        assert!(!canonical_eq(&a, &b));
    }

    #[test]
    fn canonical_eq_false_for_int_vs_float_type_difference() {
        let a = json!(1);
        let b = json!(1.0);
        assert!(
            !canonical_eq(&a, &b),
            "类型等价但不归一：1 与 1.0 应视为不同"
        );
    }

    #[test]
    fn canonical_eq_false_for_unicode_nfc_vs_nfd() {
        // "é" 的 NFC 单字符形式 vs NFD 的 e + 组合重音符形式。
        let nfc = Value::String("\u{00e9}".to_string());
        let nfd = Value::String("e\u{0301}".to_string());
        assert!(
            !canonical_eq(&nfc, &nfd),
            "不做 Unicode 归一化：NFC 与 NFD 形式应保持各自原样、不互相坍缩"
        );
    }
}
