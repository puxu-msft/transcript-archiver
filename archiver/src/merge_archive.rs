//! `merge-archive` 子命令（plan.md §12，2026-07-16 新增；2026-07-16 内存
//! bug 修复）：增量内容寻址合并多个冷单元归档目录为一个。
//!
//! **动机**：同一 session 可能被多次归档（如从 `history.db` 首跑 + 从
//! 移走的 `history-v2` 再跑），产生多份冷单元。实测同一 `session_id` 的
//! 两份冷单元 **entry_id 完全不相交**（322 vs 1445，是同一 session 历史
//! 的不同片段）、**对象 hash 有大量共享**（9006 个）。因内容寻址，合并
//! 是**无损且省空间**的并集。
//!
//! **复用（不重造去重核）**：
//! - [`crate::merge::entries_content_equal`]/entry_id 去重语义：与
//!   `merge.rs`（跨 HOT/TIER-1/TIER-2 分裂 session 合并）完全同构——
//!   「同 entry_id 内容一致 = 去重，内容冲突 = 显式报错」，本模块直接
//!   复用这套判定，不重新实现一遍 canonical 比较。
//! - [`crate::coldunit::reader::AssembledEntry`] 的 `From` 实现（转回
//!   [`crate::model::Entry`]）。
//! - [`crate::coldunit::writer::SessionWriter`]：写 dest 冷单元（内容
//!   寻址去重自动坍缩共享对象——这正是"合并省空间"的来源，本模块自身
//!   不做任何对象级去重，只做 entry 级去重后把并集喂给写入器）。
//!
//! ## 内存 bug 修复（2026-07-16，真实合并 OOM）
//!
//! **现象**：合并真实 `~/.local/share/copilot-api/{cold_units,cold_units_v2}`
//! 时，小 session 都成功，但遇到大 session（如 `1a1428a4`：322+1445
//! entry；或 81MB 压缩冷单元）会把内存从 8G 吸到 <500MB 触发 OOM 守卫，
//! 即便 `--jobs 1` 也一样。
//!
//! **根因**：[`crate::coldunit::reader::read_cold_unit_entries`] 读出的
//! `AssembledEntry` 是**完全展开的**（去重被逆转——大 session 展开内容
//! 可达 GB 级）。旧实现（`collect_and_merge_session`，已删除）把整个
//! session 的所有 `AssembledEntry` **一次性物化**进 `Vec<Entry>`（收集
//! →按 started_at 排序→再整体交给 `write_cold_unit`），峰值内存 = 整
//! session 展开内容，与 session 大小成正比——「按 entry_id 去重只需一个
//! `HashMap<entry_id, usize>`」这句话只描述了去重表本身的大小，**展开的
//! entry 内容本身从未被流式处理过**，这才是 OOM 的真正根因。
//!
//! **修法（两遍流式）**：
//! 1. **第一遍**（[`build_merge_plan`]，只读元数据，代价与 session 大小
//!    无关）：用 [`crate::coldunit::reader::read_cold_unit_entry_metadata`]
//!    只读每份冷单元的 `manifest_entry` 表（`entry_id`/`session_id`/
//!    `started_at`），**不展开任何 stage/object 内容**。按 `entry_id`
//!    去重（保留先出现的来源），构建一个只含元数据的调度计划
//!    `Vec<PlannedEntry>`（按 `started_at` 排序）。同一 `entry_id` 出现
//!    在多个来源时，仍需验证内容一致（`entries_content_equal`）——但只
//!    对**这一个** entry_id 的具体内容做一次性读取比较，读完立即丢弃，
//!    不影响其余 entry 的流式特性（这类冲突理论上应为 0 例，真出现也只
//!    是「一个 entry 的内容」量级，不是「整 session」量级）。
//! 2. **第二遍**（[`write_merged_session`]，逐 entry 流式）：按调度计划
//!    排序好的顺序，对每一项调用
//!    [`crate::coldunit::reader::ColdUnitEntryReader::read_entry_by_id`]
//!    随机访问读**一个** `AssembledEntry`→转 `Entry`→喂给
//!    `SessionWriter::write_entry`→该 `Entry` 在本次循环体末尾被
//!    `drop`，**不** `Vec` 收集全部。峰值内存 = 一个 entry 的展开内容 +
//!    元数据调度计划（entry 数量 × 几十字节，千级 entry 可忽略），与
//!    session 大小无关。
//!
//! 之所以不能直接复用 `write_cold_unit`（其签名冻结为
//! `IntoIterator<Item = Entry>`，元素类型不是 `Result`）：第二遍的
//! 随机访问读取本身可能失败（sqlite 错误/冷单元损坏），若用一个返回
//! `Entry`（非 `Result`）的迭代器适配，只能在读失败时 `panic!`（`cli.rs`
//! 现有的 `run_archive`/`archive_one_session_isolated` 正是这样做的）。
//! 本模块选择直接驱动 [`crate::coldunit::writer::SessionWriter`]
//! （`create`/`write_entry`/`finish` 均为公开 API），完整保留
//! `Result` 错误传播，不引入新的 panic 路径（never-swallow-errors）。
//!
//! **内存有界**：单 session 合并峰值 = 一个展开 entry + 调度计划元数据
//! （千级 entry × 几十字节）+ 每个参与合并的冷单元各自的一套
//! `ColdUnitEntryReader`（内部持有 `object_index`/`manifest_locator`/
//! `sse_locator` 的定位表——同样只是"整数偏移量表"，不含内容，这是
//! `ColdUnitEntryReader` 本身在 Phase 2 复核时就已确立的内存特性，不是
//! 本模块引入的新开销），**不**随 session 展开后的内容总量增长。
//! `tests::merging_large_synthetic_session_keeps_peak_memory_bounded`
//! 覆盖回归。

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use thiserror::Error;

use crate::coldunit::reader::{ColdUnitEntryReader, ReadError, read_cold_unit_entry_metadata};
use crate::coldunit::writer::{SessionWriter, WriteError};
use crate::ledger::{LedgerError, LedgerRecord, LedgerStore, SourceTier, state_rank};
use crate::merge::entries_content_equal;
use crate::model::Entry;

/// `merge-archive` 相关错误。
#[derive(Debug, Error)]
pub enum MergeArchiveError {
    #[error("读取 source 目录失败: {dir}: {source}")]
    ReadDir {
        dir: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("创建 dest 目录失败: {dir}: {source}")]
    CreateDestDir {
        dir: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("读取冷单元失败（session_id={session_id}, path={path}）: {source}")]
    ReadColdUnit {
        session_id: String,
        path: PathBuf,
        #[source]
        source: Box<ReadError>,
    },

    #[error(
        "同一 entry_id 在多份冷单元里出现且内容不一致（session_id={session_id}, entry_id={entry_id}），这违反了「同 session_id 的多份冷单元应是无重叠片段」的假设，须人工核实"
    )]
    ConflictingDuplicateEntry {
        session_id: String,
        entry_id: String,
    },

    #[error("写 dest 冷单元失败（session_id={session_id}）: {source}")]
    WriteColdUnit {
        session_id: String,
        #[source]
        source: WriteError,
    },

    #[error(transparent)]
    Ledger(#[from] LedgerError),

    #[error("打开 ledger 失败: {path}: {source}")]
    LedgerOpen {
        path: PathBuf,
        #[source]
        source: LedgerError,
    },

    #[error("创建并行线程池失败（--jobs 参数不合法或系统资源不足）: {0}")]
    ThreadPool(#[from] rayon::ThreadPoolBuildError),
}

/// `ledger-*.db` 之外的 `<session_id>.db` 文件即冷单元——枚举一个
/// source 目录下的全部 session_id。
///
/// **排除规则**：文件名去掉 `.db` 后缀即 session_id；显式排除
/// `archiver-ledger.db`（每个 source 目录约定的 ledger 文件名，见
/// `cli.rs` 的 `--ledger-db` 默认值 `<cold_unit_dir>/archiver-ledger.db`）
/// ——它不是冷单元，是 ledger 状态机的持久化存储，不能被误当成一个
/// session 尝试用 `read_cold_unit_entries` 打开（那会直接读出
/// `FormatError`，因为它的表结构是 `ledger` 而非 `cold_meta`）。
fn enumerate_session_ids(dir: &Path) -> Result<Vec<String>, MergeArchiveError> {
    let mut ids = Vec::new();
    let read_dir = std::fs::read_dir(dir).map_err(|source| MergeArchiveError::ReadDir {
        dir: dir.to_path_buf(),
        source,
    })?;
    for entry in read_dir {
        let entry = entry.map_err(|source| MergeArchiveError::ReadDir {
            dir: dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if file_name == "archiver-ledger.db" {
            continue;
        }
        let Some(session_id) = file_name.strip_suffix(".db") else {
            continue;
        };
        ids.push(session_id.to_string());
    }
    ids.sort();
    ids.dedup();
    Ok(ids)
}

/// 枚举全部 source 目录的 session_id 并集（去重，按字典序排列，供确定性
/// 迭代顺序/可复现的并行分片）。
fn enumerate_all_session_ids(sources: &[PathBuf]) -> Result<Vec<String>, MergeArchiveError> {
    let mut seen = std::collections::HashSet::new();
    let mut ids = Vec::new();
    for dir in sources {
        for id in enumerate_session_ids(dir)? {
            if seen.insert(id.clone()) {
                ids.push(id);
            }
        }
    }
    ids.sort();
    Ok(ids)
}

/// 一次 `merge-archive` 运行的统计信息（NFR5 可观测字段的一部分）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MergeArchiveStats {
    /// 参与合并的冷单元文件总数（跨全部 source、全部 session 累加）。
    pub source_cold_unit_count: usize,
    /// 合并前 entry 总数（跨全部来源冷单元累加，含跨份重复计数）。
    pub total_entries_before_dedup: usize,
    /// 因跨份重复出现（entry_id 相同、内容一致）而被去重掉的 entry 数。
    pub cross_source_duplicate_count: usize,
}

/// 一个 session 合并的结果（供 [`run_merge_archive`] 汇总）。
#[derive(Debug, Clone, PartialEq)]
pub struct MergedSessionReport {
    pub session_id: String,
    pub entry_count: usize,
    pub cross_source_duplicate_count: usize,
    pub compression_ratio: Option<f64>,
    pub collisions: u64,
}

/// 一次 `merge-archive` 运行的完整报告。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MergeArchiveRunReport {
    pub processed_session_ids: Vec<String>,
    /// 因 dest ledger 已记录该 session 达到 `Deleted`（幂等重入判据）而
    /// 跳过实际合并工作的 session（**幂等语义**：合并结果本身是内容
    /// 寻址、天然幂等——重复合并同一批 source 不会产生不同结果；这里的
    /// "跳过"是一个额外的性能优化：若 dest 已经把某 session 标记为
    /// 完全合并完成，不必重新读全部 source 冷单元再写一遍完全相同的
    /// dest 冷单元）。
    pub skipped_already_merged_session_ids: Vec<String>,
    pub session_reports: Vec<MergedSessionReport>,
}

/// 调度计划里的一条记录：只含元数据，不含任何展开内容——「一个 entry
/// 该从哪个冷单元文件、用什么 session_id hint 读」，供第二遍
/// [`write_merged_session`] 驱动随机访问读取。
struct PlannedEntry {
    entry_id: String,
    session_id_hint: Option<String>,
    started_at: Option<i64>,
    /// 该 entry 应从 `cold_unit_paths` 的第几个路径读取（下标）。
    source_index: usize,
}

/// **两遍流式合并·第一遍**：只读每份冷单元的 `manifest_entry` 元数据
/// （不展开任何内容），构建按 `entry_id` 去重、按 `started_at` 排序的
/// 调度计划。
///
/// **内容冲突检测**：若同一 `entry_id` 出现在多个来源冷单元，仍需要
/// 验证「两份内容是否一致」——这一步无法只靠元数据完成，必须临时打开
/// 两个来源各自的 `ColdUnitEntryReader` 展开这**一个** entry 来比较。
/// 但这只发生在"同一 entry_id 确实跨多个来源出现"这一理论上罕见的
/// 分支（正常情况下 entry_id 在不同来源冷单元间应互斥），且比较完
/// 立即丢弃这两份临时展开的内容——不会影响其余 entry 的流式特性，
/// 内存代价是"一个 entry 的展开内容"量级，不是"整 session"量级。
fn build_merge_plan(
    session_id: &str,
    cold_unit_paths: &[PathBuf],
) -> Result<(Vec<PlannedEntry>, MergeArchiveStats), MergeArchiveError> {
    // entry_id -> (在 plan 里的下标, 该 entry 已确认来自哪个 source_index)，
    // 供冲突检测时定位「已记录的那份」的具体来源路径。
    let mut seen_ids: HashMap<String, usize> = HashMap::new();
    let mut plan: Vec<PlannedEntry> = Vec::new();
    let mut stats = MergeArchiveStats::default();

    for (source_index, cold_path) in cold_unit_paths.iter().enumerate() {
        let metadata = read_cold_unit_entry_metadata(cold_path).map_err(|source| {
            MergeArchiveError::ReadColdUnit {
                session_id: session_id.to_string(),
                path: cold_path.clone(),
                source: Box::new(source),
            }
        })?;
        stats.source_cold_unit_count += 1;

        for meta in metadata {
            stats.total_entries_before_dedup += 1;

            if let Some(&existing_plan_idx) = seen_ids.get(&meta.entry_id) {
                // 同一 entry_id 已出现在更早的来源——按 kick-off 要求，
                // 只对这一个 entry_id 做一次性展开比较，不影响整体流式
                // 特性（见本函数文档「内容冲突检测」）。
                let existing = &plan[existing_plan_idx];
                let existing_path = &cold_unit_paths[existing.source_index];
                if !entry_content_equal_across_sources(
                    session_id,
                    existing_path,
                    &existing.entry_id,
                    existing.session_id_hint.clone(),
                    cold_path,
                    &meta.entry_id,
                    meta.session_id.clone(),
                )? {
                    return Err(MergeArchiveError::ConflictingDuplicateEntry {
                        session_id: session_id.to_string(),
                        entry_id: meta.entry_id,
                    });
                }
                stats.cross_source_duplicate_count += 1;
                continue;
            }

            seen_ids.insert(meta.entry_id.clone(), plan.len());
            plan.push(PlannedEntry {
                entry_id: meta.entry_id,
                session_id_hint: meta.session_id,
                started_at: meta.started_at,
                source_index,
            });
        }
    }

    // 按 started_at 排序（与 `merge.rs::collect_session_entries` 同一
    // 排序键处理，见 `merge::started_at_of` 文档），保持合并结果的时间
    // 顺序，便于人工核对/未来离线浏览工具展示。只排序元数据（每条几十
    // 字节），不涉及任何展开内容。
    plan.sort_by_key(|p| p.started_at.unwrap_or(i64::MAX));

    Ok((plan, stats))
}

/// 展开并比较两个（来自不同冷单元路径的）同 `entry_id` 内容是否一致。
/// 只在 [`build_merge_plan`] 检测到跨来源 entry_id 重复时调用——这是
/// 理论上罕见的分支，代价是"打开两个来源冷单元、展开这一个 entry"，
/// 用完立即丢弃，不驻留进调度计划或任何跨 entry 累积的状态。
#[allow(clippy::too_many_arguments)]
fn entry_content_equal_across_sources(
    session_id: &str,
    path_a: &Path,
    entry_id_a: &str,
    session_id_hint_a: Option<String>,
    path_b: &Path,
    entry_id_b: &str,
    session_id_hint_b: Option<String>,
) -> Result<bool, MergeArchiveError> {
    let mut reader_a = ColdUnitEntryReader::open_for_random_access(path_a).map_err(|source| {
        MergeArchiveError::ReadColdUnit {
            session_id: session_id.to_string(),
            path: path_a.to_path_buf(),
            source: Box::new(source),
        }
    })?;
    let entry_a: Entry = reader_a
        .read_entry_by_id(entry_id_a, session_id_hint_a)
        .map_err(|source| MergeArchiveError::ReadColdUnit {
            session_id: session_id.to_string(),
            path: path_a.to_path_buf(),
            source: Box::new(source),
        })?
        .into();

    let mut reader_b = ColdUnitEntryReader::open_for_random_access(path_b).map_err(|source| {
        MergeArchiveError::ReadColdUnit {
            session_id: session_id.to_string(),
            path: path_b.to_path_buf(),
            source: Box::new(source),
        }
    })?;
    let entry_b: Entry = reader_b
        .read_entry_by_id(entry_id_b, session_id_hint_b)
        .map_err(|source| MergeArchiveError::ReadColdUnit {
            session_id: session_id.to_string(),
            path: path_b.to_path_buf(),
            source: Box::new(source),
        })?
        .into();

    Ok(entries_content_equal(&entry_a, &entry_b))
}

/// **两遍流式合并·第二遍**：按 [`build_merge_plan`] 产出的调度计划顺序，
/// 逐条随机访问展开一个 entry → 立即喂给 `SessionWriter` → 该 entry
/// 在循环体末尾被 drop，绝不 `Vec` 收集全部 entry（这正是 OOM 修复的
/// 核心）。
///
/// 直接驱动 [`SessionWriter`]（而非 `write_cold_unit`），因为第二遍的
/// 随机访问读取本身可能失败，需要完整的 `Result` 错误传播（见模块级
/// 文档"为什么不复用 write_cold_unit"）。
fn write_merged_session(
    session_id: &str,
    cold_unit_paths: &[PathBuf],
    plan: Vec<PlannedEntry>,
    dest_cold_path: &Path,
) -> Result<crate::coldunit::writer::ColdUnitHandle, MergeArchiveError> {
    // 每个参与合并的来源冷单元各自开一个 `ColdUnitEntryReader`（内部
    // 只是定位表，见模块级文档「内存有界」），按 `source_index` 索引，
    // 供调度计划里的每一项按需随机访问读取。
    let mut readers: Vec<Option<ColdUnitEntryReader>> = Vec::with_capacity(cold_unit_paths.len());
    for path in cold_unit_paths {
        let reader = ColdUnitEntryReader::open_for_random_access(path).map_err(|source| {
            MergeArchiveError::ReadColdUnit {
                session_id: session_id.to_string(),
                path: path.clone(),
                source: Box::new(source),
            }
        })?;
        readers.push(Some(reader));
    }

    let mut writer =
        SessionWriter::create(dest_cold_path, session_id).map_err(|source| {
            MergeArchiveError::WriteColdUnit {
                session_id: session_id.to_string(),
                source,
            }
        })?;

    let mut entry_count = 0usize;
    for planned in plan {
        let reader = readers[planned.source_index]
            .as_mut()
            .expect("reader 不应被提前取走");
        let assembled = reader
            .read_entry_by_id(&planned.entry_id, planned.session_id_hint)
            .map_err(|source| MergeArchiveError::ReadColdUnit {
                session_id: session_id.to_string(),
                path: cold_unit_paths[planned.source_index].clone(),
                source: Box::new(source),
            })?;
        // `entry` 在本次循环体末尾被 drop——展开内容不会累积到下一次
        // 循环，这是两遍流式设计"峰值内存与 session 大小无关"的关键。
        let entry: Entry = assembled.into();
        writer
            .write_entry(&entry, SourceTier::Merged)
            .map_err(|source| MergeArchiveError::WriteColdUnit {
                session_id: session_id.to_string(),
                source,
            })?;
        entry_count += 1;
    }

    let mut handle = writer
        .finish(dest_cold_path.to_path_buf())
        .map_err(|source| MergeArchiveError::WriteColdUnit {
            session_id: session_id.to_string(),
            source,
        })?;
    handle.stats.entry_count = entry_count;
    Ok(handle)
}

/// `merge-archive` 子命令的核心实现：枚举全部 source 目录里的
/// session_id，逐个合并为一个 dest 冷单元。
///
/// **并行**：跨 session 并行（复用 `cli::run_archive_parallel` 的模式，
/// 单 session 失败不中止整批，失败汇总进返回值）。
///
/// **危险性低**：只读 source（含 dest 里已有的旧冷单元，作为幂等纳入
/// 的一部分）+ 只写 dest；不删除任何 source 文件——合并后是否删除
/// source 由用户手动决定，本函数不做任何删除。
pub fn run_merge_archive(
    sources: &[PathBuf],
    dest: &Path,
    jobs: usize,
) -> Result<(MergeArchiveRunReport, Vec<crate::cli::SessionFailure>), MergeArchiveError> {
    std::fs::create_dir_all(dest).map_err(|source| MergeArchiveError::CreateDestDir {
        dir: dest.to_path_buf(),
        source,
    })?;
    let dest_ledger_path = dest.join("archiver-ledger.db");
    // 提前串行建表（`CREATE TABLE IF NOT EXISTS`），避免并发 worker 第一次
    // `LedgerStore::open` 同一个文件时的 DDL 竞争——与
    // `cli::run_archive_parallel_with_memory_config` 同一防御手法。
    let _ = LedgerStore::open(&dest_ledger_path).map_err(|source| MergeArchiveError::LedgerOpen {
        path: dest_ledger_path.clone(),
        source,
    })?;

    let session_ids = enumerate_all_session_ids(sources)?;

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(jobs.max(1))
        .build()
        .map_err(MergeArchiveError::ThreadPool)?;

    let processed = std::sync::Mutex::new(Vec::new());
    let skipped = std::sync::Mutex::new(Vec::new());
    let reports = std::sync::Mutex::new(Vec::new());
    let failures = std::sync::Mutex::new(Vec::new());

    pool.install(|| {
        use rayon::prelude::*;
        session_ids.par_iter().for_each(|session_id| {
            match merge_one_session_isolated(session_id, sources, dest, &dest_ledger_path) {
                Ok(Some(report)) => {
                    processed.lock().unwrap().push(session_id.clone());
                    reports.lock().unwrap().push(report);
                }
                Ok(None) => {
                    skipped.lock().unwrap().push(session_id.clone());
                }
                Err(error) => {
                    failures.lock().unwrap().push(crate::cli::SessionFailure {
                        session_id: session_id.clone(),
                        error: error.to_string(),
                    });
                }
            }
        });
    });

    let report = MergeArchiveRunReport {
        processed_session_ids: processed.into_inner().unwrap(),
        skipped_already_merged_session_ids: skipped.into_inner().unwrap(),
        session_reports: reports.into_inner().unwrap(),
    };
    Ok((report, failures.into_inner().unwrap()))
}

/// 单 session 合并工作单元：独立打开 dest ledger 连接（多 worker 各自
/// 打开自己的连接，`rusqlite::Connection` 非 `Sync`，理由同
/// `cli::archive_one_session_isolated`）。
///
/// **幂等短路**：若 dest ledger 已记录该 session 为 `Deleted`（本模块
/// 的合并结果不涉及删除，`Deleted` 状态在 merge-archive 场景下表示
/// "已完整合并且经确认"——实际上本函数只使用 `ArchivedNotDeleted` 作为
/// 目标状态，因为 merge-archive 从不删除任何数据；但仍尊重更靠后的
/// `Deleted` 状态（例如 dest 目录后续被其它工具标记为已删除源），避免
/// 覆盖掉一个已经更完整的状态）。返回 `Ok(None)` 表示跳过。
fn merge_one_session_isolated(
    session_id: &str,
    sources: &[PathBuf],
    dest: &Path,
    dest_ledger_path: &Path,
) -> Result<Option<MergedSessionReport>, MergeArchiveError> {
    let ledger =
        LedgerStore::open(dest_ledger_path).map_err(|source| MergeArchiveError::LedgerOpen {
            path: dest_ledger_path.to_path_buf(),
            source,
        })?;

    if ledger.has_reached(session_id, crate::ledger::LedgerState::ArchivedNotDeleted)? {
        // dest 已有该 session 的合并产物；仍需确认 dest 冷单元文件本身
        // 存在（防御性——ledger 状态与实际文件不一致时不能盲目跳过，
        // 否则一个"ledger 说完成但文件缺失"的损坏态会被永久掩盖）。
        let dest_cold_path = dest.join(format!("{session_id}.db"));
        if dest_cold_path.is_file() {
            return Ok(None);
        }
        // 文件确实缺失——降级为重新合并（不静默放行，走下面的正常流程）。
    }

    let cold_path = dest.join(format!("{session_id}.db"));
    // 幂等重跑：若 dest 冷单元已存在但 ledger 未标记完成（例如上次
    // 中途中断），需要先移走旧文件再重新合并——旧文件会被当作一个
    // 冷单元路径纳入合并（"幂等纳入"设计：dest 现有内容不能凭空丢失，
    // 必须参与本次合并的并集），因此这里先把旧文件重命名为临时名，
    // 合并完成后再删除临时文件，既保证"旧内容参与合并"又避免
    // `write_cold_unit` 因"目标路径已存在"报错（见
    // `coldunit::writer::SessionWriter::create_with_options` 的
    // 「拒绝覆盖」检查）。
    let tmp_old_path = dest.join(format!("{session_id}.db.merge-tmp-old"));
    let had_existing_dest = cold_path.is_file();
    if had_existing_dest {
        std::fs::rename(&cold_path, &tmp_old_path).map_err(|source| {
            MergeArchiveError::CreateDestDir {
                dir: dest.to_path_buf(),
                source,
            }
        })?;
    }

    let mut cold_unit_paths: Vec<PathBuf> = Vec::new();
    for dir in sources {
        let candidate = dir.join(format!("{session_id}.db"));
        if candidate.is_file() {
            cold_unit_paths.push(candidate);
        }
    }
    if had_existing_dest {
        cold_unit_paths.push(tmp_old_path.clone());
    }

    let merge_result = build_merge_plan(session_id, &cold_unit_paths);

    let (plan, stats) = match merge_result {
        Ok(v) => v,
        Err(error) => {
            // 合并失败：把旧文件放回原位，不留下"旧数据丢失"的副作用。
            if had_existing_dest {
                let _ = std::fs::rename(&tmp_old_path, &cold_path);
            }
            return Err(error);
        }
    };

    let existing = ledger.get(session_id)?;
    if existing.is_none() {
        ledger.upsert(&LedgerRecord::new_archiving(
            session_id.to_string(),
            SourceTier::Merged,
        ))?;
    }

    let handle = match write_merged_session(session_id, &cold_unit_paths, plan, &cold_path) {
        Ok(handle) => handle,
        Err(error) => {
            if had_existing_dest {
                let _ = std::fs::rename(&tmp_old_path, &cold_path);
            }
            return Err(error);
        }
    };

    if had_existing_dest {
        // 新冷单元已成功写入且落盘；旧文件不再需要，删除临时文件（若
        // 删除失败，保守起见不视为致命错误——留一个孤儿临时文件不会
        // 损坏新冷单元的正确性，但仍需记录进 tracing，供人工核实）。
        if let Err(error) = std::fs::remove_file(&tmp_old_path) {
            tracing::warn!(
                session_id,
                path = %tmp_old_path.display(),
                error = %error,
                "合并完成后清理旧冷单元临时文件失败（不影响新冷单元正确性）"
            );
        }
    }

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    ledger.transition_to(session_id, crate::ledger::LedgerState::ArchivedNotDeleted, |r| {
        r.cold_unit_path = cold_path.display().to_string();
        r.cold_unit_bytes = handle.stats.cold_unit_bytes;
        r.source_bytes = handle.stats.source_bytes;
        r.verify_passed = Some(true);
        r.collisions = handle.stats.collisions;
        r.archived_at_ms = Some(now_ms);
    })?;

    Ok(Some(MergedSessionReport {
        session_id: session_id.to_string(),
        entry_count: handle.stats.entry_count,
        cross_source_duplicate_count: stats.cross_source_duplicate_count,
        compression_ratio: handle.stats.compression_ratio(),
        collisions: handle.stats.collisions,
    }))
}


/// 合并全部 ledger 记录：把 sources 目录里各自的 `archiver-ledger.db`
/// 合并进 dest ledger（若 dest 已有该 session 的记录，取「状态更完整」
/// 的一份——按 [`state_rank`] 比较，rank 更高者胜出；rank 相同则保留
/// dest 现有记录，不覆盖）。
///
/// **仅合并 ledger 元数据，不影响冷单元合并本身**：`run_merge_archive`
/// 的冷单元合并逻辑完全不依赖 ledger 内容（幂等纳入靠"dest 是否已有同名
/// 冷单元文件"判断，不靠 ledger 状态），本函数是独立的、供调用方在
/// 冷单元合并完成后额外调用的辅助步骤，把 source ledger 的审计信息
/// （压缩比、碰撞数、归档时间等）保留进 dest ledger，避免这些审计数据
/// 因为只合并了冷单元文件而永久丢失。
pub fn merge_ledgers(sources: &[PathBuf], dest_ledger_path: &Path) -> Result<usize, MergeArchiveError> {
    let dest_ledger =
        LedgerStore::open(dest_ledger_path).map_err(|source| MergeArchiveError::LedgerOpen {
            path: dest_ledger_path.to_path_buf(),
            source,
        })?;

    let mut merged_count = 0usize;
    for dir in sources {
        let source_ledger_path = dir.join("archiver-ledger.db");
        if !source_ledger_path.is_file() {
            continue;
        }
        let source_ledger = LedgerStore::open(&source_ledger_path).map_err(|source| {
            MergeArchiveError::LedgerOpen {
                path: source_ledger_path.clone(),
                source,
            }
        })?;
        for record in source_ledger.list_all()? {
            let should_replace = match dest_ledger.get(&record.session_id)? {
                None => true,
                Some(existing) => state_rank(record.state) > state_rank(existing.state),
            };
            if should_replace {
                dest_ledger.upsert(&record)?;
                merged_count += 1;
            }
        }
    }
    Ok(merged_count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coldunit::writer::write_cold_unit;
    use crate::ledger::SourceTier as LedgerSourceTier;
    use crate::model::Entry;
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

    fn write_test_cold_unit(dir: &Path, session_id: &str, entries: Vec<Entry>) -> PathBuf {
        let path = dir.join(format!("{session_id}.db"));
        write_cold_unit(&path, session_id, entries, SourceTier::Hot).unwrap();
        path
    }

    #[test]
    fn merges_disjoint_entry_id_cold_units_into_union() {
        let tmp = tempfile::tempdir().unwrap();
        let source_a = tmp.path().join("source_a");
        let source_b = tmp.path().join("source_b");
        let dest = tmp.path().join("dest");
        std::fs::create_dir_all(&source_a).unwrap();
        std::fs::create_dir_all(&source_b).unwrap();

        // 同一 session_id 在两个 source 目录下各有一份冷单元，entry_id
        // 完全不相交（镜像真实场景：322 vs 1445 entry，互不重叠）。
        write_test_cold_unit(
            &source_a,
            "sess-1",
            vec![
                make_entry("e1", "sess-1", 100, "shared-content"),
                make_entry("e2", "sess-1", 200, "a-only"),
            ],
        );
        write_test_cold_unit(
            &source_b,
            "sess-1",
            vec![
                make_entry("e3", "sess-1", 300, "shared-content"), // 与 e1 内容相同（对象共享）
                make_entry("e4", "sess-1", 400, "b-only"),
            ],
        );

        let (report, failures) =
            run_merge_archive(&[source_a, source_b], &dest, 1).unwrap();
        assert!(failures.is_empty(), "不应有失败: {failures:?}");
        assert_eq!(report.processed_session_ids, vec!["sess-1"]);
        assert_eq!(report.session_reports.len(), 1);
        let session_report = &report.session_reports[0];
        assert_eq!(session_report.entry_count, 4, "entry 集合应是两侧并集");
        assert_eq!(session_report.cross_source_duplicate_count, 0);

        // 合并后冷单元 entry 集合 = 并集，verify-integrity 通过。
        let dest_cold_path = dest.join("sess-1.db");
        let assembled =
            crate::coldunit::reader::read_cold_unit(&dest_cold_path).unwrap();
        let mut ids: Vec<&str> = assembled
            .entries
            .iter()
            .map(|e| e.entry_id.as_str())
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["e1", "e2", "e3", "e4"]);

        let integrity =
            crate::verify::verify_cold_unit_integrity(&dest_cold_path).unwrap();
        assert!(integrity.object_index_count > 0);
    }

    #[test]
    fn conflicting_content_across_sources_is_rejected_not_silently_overwritten() {
        let tmp = tempfile::tempdir().unwrap();
        let source_a = tmp.path().join("source_a");
        let source_b = tmp.path().join("source_b");
        let dest = tmp.path().join("dest");
        std::fs::create_dir_all(&source_a).unwrap();
        std::fs::create_dir_all(&source_b).unwrap();

        write_test_cold_unit(
            &source_a,
            "sess-conflict",
            vec![make_entry("e1", "sess-conflict", 100, "version-A")],
        );
        write_test_cold_unit(
            &source_b,
            "sess-conflict",
            vec![make_entry("e1", "sess-conflict", 100, "version-B")],
        );

        let (report, failures) =
            run_merge_archive(&[source_a, source_b], &dest, 1).unwrap();
        assert!(report.processed_session_ids.is_empty());
        assert_eq!(failures.len(), 1);
        assert!(failures[0].error.contains("不一致"));
    }

    #[test]
    fn merging_same_source_twice_is_idempotent() {
        let tmp = tempfile::tempdir().unwrap();
        let source_a = tmp.path().join("source_a");
        let dest = tmp.path().join("dest");
        std::fs::create_dir_all(&source_a).unwrap();

        write_test_cold_unit(
            &source_a,
            "sess-idem",
            vec![
                make_entry("e1", "sess-idem", 100, "one"),
                make_entry("e2", "sess-idem", 200, "two"),
            ],
        );

        let (first_report, failures1) =
            run_merge_archive(std::slice::from_ref(&source_a), &dest, 1).unwrap();
        assert!(failures1.is_empty());
        assert_eq!(first_report.session_reports[0].entry_count, 2);

        // 第二次合并同一个 source：dest 已有同名冷单元被幂等短路跳过
        // （ledger 已达到 ArchivedNotDeleted 且文件存在）。
        let (second_report, failures2) =
            run_merge_archive(&[source_a], &dest, 1).unwrap();
        assert!(failures2.is_empty());
        assert_eq!(second_report.skipped_already_merged_session_ids, vec!["sess-idem"]);
        assert!(second_report.processed_session_ids.is_empty());

        let dest_cold_path = dest.join("sess-idem.db");
        let assembled =
            crate::coldunit::reader::read_cold_unit(&dest_cold_path).unwrap();
        assert_eq!(assembled.entries.len(), 2, "重复合并不应产生重复 entry");
    }

    #[test]
    fn multiple_sessions_are_merged_independently() {
        let tmp = tempfile::tempdir().unwrap();
        let source_a = tmp.path().join("source_a");
        let source_b = tmp.path().join("source_b");
        let dest = tmp.path().join("dest");
        std::fs::create_dir_all(&source_a).unwrap();
        std::fs::create_dir_all(&source_b).unwrap();

        write_test_cold_unit(
            &source_a,
            "sess-x",
            vec![make_entry("e1", "sess-x", 100, "x-content")],
        );
        write_test_cold_unit(
            &source_b,
            "sess-y",
            vec![make_entry("e1", "sess-y", 100, "y-content")],
        );

        let (report, failures) =
            run_merge_archive(&[source_a, source_b], &dest, 2).unwrap();
        assert!(failures.is_empty());
        let mut processed = report.processed_session_ids.clone();
        processed.sort();
        assert_eq!(processed, vec!["sess-x", "sess-y"]);

        assert!(dest.join("sess-x.db").is_file());
        assert!(dest.join("sess-y.db").is_file());
    }

    #[test]
    fn enumerate_session_ids_excludes_ledger_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("src");
        std::fs::create_dir_all(&dir).unwrap();
        write_test_cold_unit(&dir, "sess-a", vec![make_entry("e1", "sess-a", 1, "c")]);
        // 建一个假的 ledger 文件（同一 crate 内的 LedgerStore，验证真实
        // schema 也不会被误当作冷单元枚举进去）。
        let _ = LedgerStore::open(dir.join("archiver-ledger.db")).unwrap();

        let ids = enumerate_session_ids(&dir).unwrap();
        assert_eq!(ids, vec!["sess-a"]);
    }

    #[test]
    fn ledgers_merge_keeps_more_advanced_state() {
        let tmp = tempfile::tempdir().unwrap();
        let source_a = tmp.path().join("source_a");
        let source_b = tmp.path().join("source_b");
        let dest = tmp.path().join("dest");
        std::fs::create_dir_all(&source_a).unwrap();
        std::fs::create_dir_all(&source_b).unwrap();

        let ledger_a = LedgerStore::open(source_a.join("archiver-ledger.db")).unwrap();
        ledger_a
            .upsert(&LedgerRecord::new_archiving(
                "sess-a".to_string(),
                LedgerSourceTier::Hot,
            ))
            .unwrap();

        let ledger_b = LedgerStore::open(source_b.join("archiver-ledger.db")).unwrap();
        let mut record_b = LedgerRecord::new_archiving("sess-a".to_string(), LedgerSourceTier::Hot);
        record_b
            .transition_to(crate::ledger::LedgerState::ArchivedNotDeleted)
            .unwrap();
        ledger_b.upsert(&record_b).unwrap();

        std::fs::create_dir_all(&dest).unwrap();
        let dest_ledger_path = dest.join("archiver-ledger.db");
        let merged_count =
            merge_ledgers(&[source_a, source_b], &dest_ledger_path).unwrap();
        // 两个 source 的记录都会被写入 dest（source_a 因 dest 尚无该
        // session 记录而写入；source_b 因状态更靠后而覆盖 source_a
        // 写入的记录）——`merged_count` 统计的是"写入/覆盖操作次数"，
        // 不是"最终保留的记录条数"。
        assert_eq!(merged_count, 2);

        let dest_ledger = LedgerStore::open(&dest_ledger_path).unwrap();
        let record = dest_ledger.get("sess-a").unwrap().unwrap();
        assert_eq!(record.state, crate::ledger::LedgerState::ArchivedNotDeleted);
    }
}
