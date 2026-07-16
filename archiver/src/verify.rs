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
use crate::db::hot::{HotEntryReader, HotReadError};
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

/// 直接比较源 entry 与冷单元重建 entry 的全部语义字段。
///
/// 与把两侧重新组装成大型 `serde_json::Value` 再比较相比，这里只分配
/// stage/aux 的引用向量用于消除数据库返回顺序差异，不克隆 payload。
/// object key、array、数值和 Unicode 的比较语义仍由 `Value::eq` 保证。
pub fn entries_canonical_eq(source: &Entry, assembled: &AssembledEntry) -> bool {
    if source.id != assembled.entry_id
        || source.session_id != assembled.session_id
        || source.scalars != assembled.scalars
        || source.head_payload != assembled.head_payload
        || source.stages.len() != assembled.stages.len()
        || source.aux.len() != assembled.aux.len()
    {
        return false;
    }

    let mut source_stages: Vec<_> = source.stages.iter().collect();
    source_stages.sort_by(|a, b| {
        (a.stage.as_str(), a.attempt_index).cmp(&(b.stage.as_str(), b.attempt_index))
    });
    let mut assembled_stages: Vec<_> = assembled.stages.iter().collect();
    assembled_stages.sort_by(|a, b| {
        (a.stage.as_str(), a.attempt_index).cmp(&(b.stage.as_str(), b.attempt_index))
    });
    if !source_stages
        .iter()
        .zip(&assembled_stages)
        .all(|(source, assembled)| {
            source.stage == assembled.stage
                && source.attempt_index == assembled.attempt_index
                && source.payload == assembled.payload
        })
    {
        return false;
    }

    let mut source_aux: Vec<_> = source.aux.iter().collect();
    source_aux.sort_by(|a, b| {
        (a.source.as_str(), a.text.as_str()).cmp(&(b.source.as_str(), b.text.as_str()))
    });
    let mut assembled_aux: Vec<_> = assembled.aux.iter().collect();
    assembled_aux.sort_by(|a, b| {
        (a.source.as_str(), a.text.as_str()).cmp(&(b.source.as_str(), b.text.as_str()))
    });
    source_aux
        .iter()
        .zip(&assembled_aux)
        .all(|(source, assembled)| *source == *assembled)
}

fn describe_entry_mismatch(source: &Entry, assembled: &AssembledEntry) -> String {
    let source_value = entry_to_canonical_value(source);
    let assembled_value = assembled_to_canonical_value(assembled);
    describe_mismatch(&source_value, &assembled_value)
}

/// 强制校验闸门相关的错误。任何一个变体都代表「校验未通过，绝不能删源」
/// ——[`crate::delete`] 收到 `Err` 必须直接中止该 session 的删除流程。
#[derive(Debug, Error)]
pub enum VerifyError {
    #[error("打开/读取源库失败: {0}")]
    SourceConnection(#[from] rusqlite::Error),

    #[error("初始化 HOT entry reader 失败: {0}")]
    HotReaderInit(HotReadError),

    #[error("冷单元流式读取 worker 异常退出")]
    ColdReaderWorkerPanicked,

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
    let readers = VerifyReaders::new(sources)?;

    let checked_entry_count =
        verify_entries_streamed(cold_unit_path, sources, &readers, session_id, None)?;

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
    let readers = VerifyReaders::new(sources)?;

    let checked_entry_count = verify_entries_streamed(
        cold_unit_path,
        sources,
        &readers,
        session_id,
        Some(&expected_set),
    )?;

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

/// **孤儿 entry 校验**（`archive-orphans` 子命令专用）：与
/// [`verify_cold_unit_against_source`] 的流式逐 entry 比对逻辑完全一致，
/// 唯一区别是期望 entry_id 集合**由调用方直接提供**（`expected_entry_ids`），
/// 而不是像 [`collect_expected_ids`] 那样按 `session_id` 查询——孤儿 entry
/// 在源库里的 `session_id` 列本身是 NULL/空字符串，不等于冷单元的合成
/// 容器 session_id（见 `session_select::NULL_SESSION_CONTAINER_ID`
/// 文档），无法用「按 session_id 查询」的方式反查期望集合。调用方
/// （`cli::run_archive_orphans`）已经在选择阶段拿到了完整的孤儿 entry_id
/// 列表，直接把它作为期望集合传入即可，不需要另一条查询路径。
///
/// `session_id` 参数只用于 TIER-2 seal 校验分支（转发给
/// `seal_reader::read_sealed_entry`），孤儿场景目前只处理 HOT 源，传空
/// 字符串占位即可；未来若扩展到 TIER-1/TIER-2 孤儿吸收，调用方应传入
/// 合成容器 session_id。
pub fn verify_cold_unit_against_source_for_entry_ids(
    cold_unit_path: &Path,
    source_conn: &Connection,
    expected_entry_ids: &[String],
    session_id: &str,
) -> Result<VerifyReport, VerifyError> {
    let sources = VerifySources {
        hot: Some(source_conn),
        tier1: None,
        tier2_seal_files: Vec::new(),
    };
    let expected_set: std::collections::HashSet<&str> =
        expected_entry_ids.iter().map(|s| s.as_str()).collect();
    let expected_count = expected_set.len();
    let readers = VerifyReaders::new(&sources)?;

    let checked_entry_count = verify_entries_streamed(
        cold_unit_path,
        &sources,
        &readers,
        session_id,
        Some(&expected_set),
    )?;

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
struct VerifyReaders<'a> {
    hot: Option<HotEntryReader<'a>>,
}

fn verify_entries_streamed(
    cold_unit_path: &Path,
    sources: &VerifySources,
    readers: &VerifyReaders<'_>,
    session_id: &str,
    expected_set: Option<&std::collections::HashSet<&str>>,
) -> Result<usize, VerifyError> {
    let reader =
        read_cold_unit_entries(cold_unit_path).map_err(|source| VerifyError::ColdUnitRead {
            entry_id: None,
            source,
        })?;

    // 容量 1：冷重建与源读取/比较并行，但最多额外保留一个完整 entry，
    // 继续满足 NFR2 的有界内存要求。
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let worker = scope.spawn(move || {
            for entry in reader {
                if sender.send(entry).is_err() {
                    break;
                }
            }
        });

        let result = (|| {
            let mut checked_entry_count = 0usize;
            for assembled_result in receiver {
                let assembled: AssembledEntry =
                    assembled_result.map_err(|source| VerifyError::ColdUnitRead {
                        entry_id: None,
                        source,
                    })?;

                if expected_set.is_some_and(|set| !set.contains(assembled.entry_id.as_str())) {
                    continue;
                }

                let source_entry =
                    read_entry_from_any_source(sources, readers, &assembled.entry_id, session_id)?;
                if !entries_canonical_eq(&source_entry, &assembled) {
                    return Err(VerifyError::Mismatch {
                        entry_id: assembled.entry_id.clone(),
                        detail: describe_entry_mismatch(&source_entry, &assembled),
                    });
                }
                checked_entry_count += 1;
            }
            Ok(checked_entry_count)
        })();

        if worker.join().is_err() {
            return Err(VerifyError::ColdReaderWorkerPanicked);
        }
        result
    })
}

impl<'a> VerifyReaders<'a> {
    fn new(sources: &VerifySources<'a>) -> Result<Self, VerifyError> {
        Ok(Self {
            hot: sources
                .hot
                .map(HotEntryReader::new)
                .transpose()
                .map_err(VerifyError::HotReaderInit)?,
        })
    }
}

fn read_entry_from_any_source(
    sources: &VerifySources,
    readers: &VerifyReaders<'_>,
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
            return readers
                .hot
                .as_ref()
                .expect("存在 HOT source 时必须存在对应 reader")
                .read_entry(entry_id)
                .map_err(|source| VerifyError::SourceEntryRead {
                    entry_id: entry_id.to_string(),
                    source,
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

/// **AC6 完整性校验相关的错误**：任何一个变体都代表冷单元文件本身
/// （不涉及源）存在结构性/内容性损坏。
#[derive(Debug, Error)]
pub enum IntegrityError {
    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error(transparent)]
    Format(#[from] crate::coldunit::format::FormatError),

    #[error("object_block（block_id={block_id}）解压失败，疑似损坏: {source}")]
    ObjectBlockDecompress {
        block_id: i64,
        #[source]
        source: crate::coldunit::codec::BlockCodecError,
    },

    #[error(
        "object_index（obj_id={obj_id}）引用了 block_id={block_id} 内 [{offset}, {offset_end}) 的切片，但该 block 解压后只有 {actual_len} 字节——冷单元已损坏（越界引用）"
    )]
    ObjectSliceOutOfRange {
        obj_id: i64,
        block_id: i64,
        offset: i64,
        offset_end: i64,
        actual_len: usize,
    },

    #[error(
        "object_index（obj_id={obj_id}）的内容 sha256 与索引记录的 hash 不一致——冷单元已损坏（内容被篡改或 block 数据错位）"
    )]
    ObjectHashMismatch { obj_id: i64 },

    #[error("manifest_block（block_id={block_id}）解压失败，疑似损坏: {source}")]
    ManifestBlockDecompress {
        block_id: i64,
        #[source]
        source: crate::coldunit::codec::BlockCodecError,
    },

    #[error("sse_block（block_id={block_id}）解压失败，疑似损坏: {source}")]
    SseBlockDecompress {
        block_id: i64,
        #[source]
        source: crate::coldunit::codec::BlockCodecError,
    },
}

/// 一次完整性校验的报告（AC6：能检出人为损坏；`ok` 为 `true` 时全部
/// 检查项通过）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IntegrityReport {
    pub format_version: i64,
    pub object_block_count: usize,
    pub object_index_count: usize,
    pub manifest_block_count: usize,
    pub sse_block_count: usize,
}

/// **AC6：冷单元完整性校验命令**——独立于「与源比对」的
/// [`verify_cold_unit_against_sources`]，本函数只检查冷单元**自身**的
/// 结构完整性，不需要任何源连接（因此可以在源已删除之后，单独对一个
/// 冷单元文件运行，例如运维定期抽查归档产物是否完好）。
///
/// 检查项（覆盖冷单元的三类分块存储：`object_block`/`manifest_block`/
/// `sse_block`，见 `coldunit::format` 模块文档的表设计）：
/// 1. `format_version` 可读且在本读取器支持范围内（复用
///    [`crate::coldunit::format::read_format_version`]）。
/// 2. 每一个 `object_index` 记录：定位到的 `object_block` 能正常
///    zstd 解压；`[offset, offset+length)` 切片在解压结果范围内（不
///    越界）；切片内容的 sha256 与索引记录的 `hash` 完全一致（**这是
///    AC6"能检出人为损坏"的核心手段**——sha256 内容寻址天然提供了
///    「切片被篡改就必然导致 hash 不匹配」的免费完整性校验能力，见
///    `crate::dedup::hasher::content_hash` 同一套哈希算法）。
/// 3. 每一个 `manifest_block`/`sse_block` 能正常 zstd 解压（这两类
///    block 不像 `object_block` 那样有逐条 sha256 索引，只做「能否
///    解压」这一层结构性检查——里面装的是 msgpack 编码的 ref 结构/
///    sse 事件列，格式校验交给 `read_cold_unit_entries` 实际解码时
///    做，这里只防"文件层面已经读不出字节"这类粗粒度损坏）。
///
/// **内存有界**：本函数逐个 block 解压、检查完立即丢弃，不会一次性
/// 把整个冷单元的全部 block 都物化到内存（与 `coldunit::reader` 的
/// `BoundedBlockCache` 同一设计取向，虽然这里是一次性顺序扫描不需要
/// 缓存，但仍然保持"任意时刻只有一个 block 在内存里"的原则）。
pub fn verify_cold_unit_integrity(
    cold_unit_path: &Path,
) -> Result<IntegrityReport, IntegrityError> {
    let conn =
        Connection::open_with_flags(cold_unit_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;

    let format_version = crate::coldunit::format::read_format_version(&conn)?;

    // 1. object_block + object_index：逐条校验 sha256。
    let object_index_rows: Vec<(i64, Vec<u8>, i64, i64, i64)> = {
        let mut stmt = conn.prepare(
            "SELECT obj_id, hash, block_id, offset, length FROM object_index ORDER BY block_id",
        )?;
        stmt.query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };

    // 按 block_id 分组、逐 block 只解压一次（而不是每个 obj_id 都重新
    // 解压同一个 block）——内存有界的同时也避免 O(objects) 次重复解压。
    let mut current_block_id: Option<i64> = None;
    let mut current_block_bytes: Vec<u8> = Vec::new();
    for (obj_id, expected_hash, block_id, offset, length) in &object_index_rows {
        if current_block_id != Some(*block_id) {
            let compressed: Vec<u8> = conn.query_row(
                "SELECT zstd_blob FROM object_block WHERE block_id = ?1",
                [block_id],
                |row| row.get(0),
            )?;
            current_block_bytes =
                crate::coldunit::codec::decompress_block(&compressed).map_err(|source| {
                    IntegrityError::ObjectBlockDecompress {
                        block_id: *block_id,
                        source,
                    }
                })?;
            current_block_id = Some(*block_id);
        }

        let offset = *offset;
        let length = *length;
        let offset_end = offset + length;
        if offset < 0 || offset_end < 0 || offset_end as usize > current_block_bytes.len() {
            return Err(IntegrityError::ObjectSliceOutOfRange {
                obj_id: *obj_id,
                block_id: *block_id,
                offset,
                offset_end,
                actual_len: current_block_bytes.len(),
            });
        }

        let slice = &current_block_bytes[offset as usize..offset_end as usize];
        let actual_hash = crate::dedup::hasher::content_hash(slice);
        if actual_hash.as_slice() != expected_hash.as_slice() {
            return Err(IntegrityError::ObjectHashMismatch { obj_id: *obj_id });
        }
    }

    // 2. manifest_block：逐个能否解压。
    let manifest_block_ids: Vec<i64> = {
        let mut stmt = conn.prepare("SELECT block_id FROM manifest_block ORDER BY block_id")?;
        stmt.query_map([], |row| row.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for block_id in &manifest_block_ids {
        let compressed: Vec<u8> = conn.query_row(
            "SELECT zstd_blob FROM manifest_block WHERE block_id = ?1",
            [block_id],
            |row| row.get(0),
        )?;
        crate::coldunit::codec::decompress_block(&compressed).map_err(|source| {
            IntegrityError::ManifestBlockDecompress {
                block_id: *block_id,
                source,
            }
        })?;
    }

    // 3. sse_block：逐个能否解压。
    let sse_block_ids: Vec<i64> = {
        let mut stmt = conn.prepare("SELECT block_id FROM sse_block ORDER BY block_id")?;
        stmt.query_map([], |row| row.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    for block_id in &sse_block_ids {
        let compressed: Vec<u8> = conn.query_row(
            "SELECT zstd_blob FROM sse_block WHERE block_id = ?1",
            [block_id],
            |row| row.get(0),
        )?;
        crate::coldunit::codec::decompress_block(&compressed).map_err(|source| {
            IntegrityError::SseBlockDecompress {
                block_id: *block_id,
                source,
            }
        })?;
    }

    let object_block_count: usize =
        conn.query_row("SELECT COUNT(*) FROM object_block", [], |row| {
            row.get::<_, i64>(0)
        })? as usize;

    Ok(IntegrityReport {
        format_version,
        object_block_count,
        object_index_count: object_index_rows.len(),
        manifest_block_count: manifest_block_ids.len(),
        sse_block_count: sse_block_ids.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coldunit::reader::AssembledStage;
    use crate::model::{AuxFacet, StagePayload};

    fn matching_entries() -> (Entry, AssembledEntry) {
        let mut scalars = serde_json::Map::new();
        scalars.insert("status".to_string(), json!("success"));

        let source = Entry {
            id: "e1".to_string(),
            session_id: Some("s1".to_string()),
            scalars: scalars.clone(),
            head_payload: json!({"meta": true}),
            stages: vec![
                StagePayload {
                    stage: "z_stage".to_string(),
                    attempt_index: 1,
                    payload: json!({"messages": [{"role": "user", "content": "hi"}]}),
                },
                StagePayload {
                    stage: "a_stage".to_string(),
                    attempt_index: -1,
                    payload: json!([1, 2, 3]),
                },
            ],
            aux: vec![
                AuxFacet {
                    source: "z".to_string(),
                    text: "last".to_string(),
                },
                AuxFacet {
                    source: "a".to_string(),
                    text: "first".to_string(),
                },
            ],
        };
        let assembled = AssembledEntry {
            entry_id: "e1".to_string(),
            session_id: Some("s1".to_string()),
            scalars,
            head_payload: json!({"meta": true}),
            stages: vec![
                AssembledStage {
                    stage: "a_stage".to_string(),
                    attempt_index: -1,
                    payload: json!([1, 2, 3]),
                },
                AssembledStage {
                    stage: "z_stage".to_string(),
                    attempt_index: 1,
                    payload: json!({"messages": [{"content": "hi", "role": "user"}]}),
                },
            ],
            aux: vec![
                AuxFacet {
                    source: "a".to_string(),
                    text: "first".to_string(),
                },
                AuxFacet {
                    source: "z".to_string(),
                    text: "last".to_string(),
                },
            ],
        };
        (source, assembled)
    }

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

    #[test]
    fn entries_canonical_eq_compares_all_fields_without_requiring_stage_or_aux_order() {
        let (source, assembled) = matching_entries();
        assert!(entries_canonical_eq(&source, &assembled));
    }

    #[test]
    fn entries_canonical_eq_rejects_nested_payload_difference() {
        let (source, mut assembled) = matching_entries();
        assembled.stages[1].payload["messages"][0]["content"] = json!("changed");
        assert!(!entries_canonical_eq(&source, &assembled));
    }

    #[test]
    fn entries_canonical_eq_preserves_array_order_semantics() {
        let (source, mut assembled) = matching_entries();
        assembled.stages[0].payload = json!([3, 2, 1]);
        assert!(!entries_canonical_eq(&source, &assembled));
    }

    #[test]
    fn entries_canonical_eq_handles_duplicate_aux_source_in_different_order() {
        let (mut source, mut assembled) = matching_entries();
        source.aux = vec![
            AuxFacet {
                source: "same".to_string(),
                text: "b".to_string(),
            },
            AuxFacet {
                source: "same".to_string(),
                text: "a".to_string(),
            },
        ];
        assembled.aux = vec![
            AuxFacet {
                source: "same".to_string(),
                text: "a".to_string(),
            },
            AuxFacet {
                source: "same".to_string(),
                text: "b".to_string(),
            },
        ];
        assert!(entries_canonical_eq(&source, &assembled));
    }
}
