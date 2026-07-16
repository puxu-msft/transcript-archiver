//! 跨 HOT/TIER-1/TIER-2 分裂 session 合并（FR7/AC7）。
//!
//! **核心不变量（plan.md §7「关键提醒」+ §2 共享不变量）**：合并发生在
//! 去重**之前**——不能先分别对 HOT 半部、TIER-1 半部、TIER-2 半部各自
//! 走一遍 Phase 2 的去重管线再拼接冷单元，那样会丢失跨层边界的重复消除
//! 机会（这正是修复分裂 session 的本意：把三层拼回一个完整 session，
//! 让去重核在**全量**范围内寻找重复，覆盖 HOT 追加的新内容与
//! TIER-1/TIER-2 旧内容之间的重复）。本模块只做"收集 + 合并"，产出一个
//! 有序、去重（按 entry_id）的完整 `Vec<Entry>`；真正的内容级去重仍然
//! 是 Phase 2 `coldunit::writer::write_cold_unit` 在消费这个列表时才
//! 发生的——merge.rs 绝不在这里调用任何 dedup 逻辑或分别产出中间冷
//! 单元。
//!
//! **协调约束**（plan.md §2/Phase 3 kick-off 已明确）：Phase 3 的 session
//! 选择域必须排除任何在 TIER-1/TIER-2 仍有残留数据的分裂 session——这类
//! session 完全由本模块（Phase 4）独占负责合并归档，产出的冷单元
//! `source_tier` 标记为 [`crate::ledger::SourceTier::Merged`]。
//!
//! **吸收后回收 —— 与 Phase 3 删除闸门的集成点（本 worktree 未包含
//! Phase 3 代码，此处只留接口说明，供主会话/Phase 5 集成时参照）**：
//! plan.md §7 TDD 步骤 6 要求"吸收完成、校验通过后，原遗留文件（
//! `archive.db` 中已重归档的行、`archive-t2-*.db` 文件）可以按 Phase 3
//! 的删除闸门回收，复用同一套四闸门，不是另起一套删除逻辑"。本模块
//! **不实现**任何删除/回收逻辑——`merge.rs` 的职责边界止于"产出一个
//! `Vec<Entry>` 交给 `write_cold_unit`"。集成方式设想（留给 Phase 5 或
//! 拥有 Phase 3 代码的会话落实，不在本模块内假设 Phase 3 的具体类型
//! 签名）：
//! 1. 调用方（Phase 5 的归档编排器）先用 [`collect_session_entries`]
//!    收集完整 session，走 `write_cold_unit(..., SourceTier::Merged)`
//!    产出冷单元。
//! 2. 冷单元通过 FR4 强制校验闸门（`crate::verify`）后，把这个分裂
//!    session 的**三层原始数据来源**（HOT 的 `entries_v2` 行、TIER-1
//!    的 `entries_v2`/`entry_stages`/`tier1_locator` 行、TIER-2 的
//!    `archive-t2-*.db` 文件 + `tier2_manifest` 行）一并交给 Phase 3
//!    的删除流水线处理——**不是**新增一套"合并 session 专用"的删除
//!    SQL，而是把这些行/文件当作 Phase 3 delete pipeline 的普通输入
//!    （Phase 3 的四闸门对"数据来自单层"还是"数据来自合并"是无感的，
//!    它只关心"这个 session 的冷单元是否已通过校验且已持久化"）。
//! 3. 具体的"删除 TIER-2 seal 文件"这一步是 Phase 3 delete pipeline
//!    目前未覆盖的新增面（Phase 3 kick-off 主要针对 HOT `entries_v2`
//!    级联删除 + msg_blob/response_sessions GC），需要在集成时补一条
//!    "删除已吸收的 `archive-t2-*.db` 文件 + 清理对应 `tier2_manifest`
//!    行"的清理步骤——这是**唯一**需要新增（而非复用）的删除逻辑，
//!    因为 seal 文件是独立文件而非数据库行，Phase 3 现有的行级 SQL
//!    删除机制覆盖不到它。

use std::path::Path;

use rusqlite::Connection;
use thiserror::Error;

use crate::db::hot::{self, HotReadError};
use crate::db::seal_reader::{self, SealReadError};
use crate::db::tier1::{self, Tier1ReadError};
use crate::memory_pressure::{MemoryPressureConfig, MemoryPressureError, MemoryPressureMonitor};
use crate::model::Entry;

#[derive(Debug, Error)]
pub enum MergeError {
    #[error(transparent)]
    Hot(#[from] HotReadError),

    #[error(transparent)]
    Tier1(#[from] Tier1ReadError),

    #[error(transparent)]
    Seal(#[from] SealReadError),

    #[error("内存压力守卫中止跨层合并: {0}")]
    MemoryPressure(#[from] MemoryPressureError),

    #[error(
        "同一 entry_id 在多个来源层里出现且内容不一致（entry_id={entry_id}），这违反了跨层数据不重叠的假设，须人工核实"
    )]
    ConflictingDuplicateEntry { entry_id: String },

    #[error(
        "TIER-2 seal 文件（{seal_file}）里的 entry_id={entry_id} 的 session_id={actual:?} 与目标 session_id={expected} 不一致——G5 自包含约束要求冷单元只含单一 session 的数据，这类跨 session 混入必须显式报错而非静默吞掉"
    )]
    SealEntrySessionMismatch {
        seal_file: String,
        entry_id: String,
        expected: String,
        actual: Option<String>,
    },
}

/// 合并输入源：HOT 连接 / TIER-1（连接 + 其 `archive-t1-*.db` 所在目录）/
/// TIER-2 seal 文件路径列表，三者均为可选（一个分裂 session 可能只跨
/// 其中两层，例如"HOT + TIER-1"或"TIER-1 + TIER-2"，也可能三层都有）。
#[derive(Default)]
pub struct MergeSources<'a> {
    pub hot: Option<&'a Connection>,
    pub tier1: Option<(&'a Connection, &'a Path)>,
    /// TIER-2 seal 文件路径列表（通常一个 session 只对应一个
    /// `archive-t2-<session>.db`，但保留 `Vec` 以防未来出现同一 session
    /// 多个 seal 文件的场景，不假设基数为 1）。
    pub tier2_seal_files: Vec<std::path::PathBuf>,
}

/// 一次合并操作的统计信息（NFR5 可观测字段的一部分）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MergeStats {
    pub hot_count: usize,
    pub tier1_count: usize,
    pub tier2_count: usize,
    /// 因为在多个来源层重复出现（entry_id 相同）而被去重掉的行数（正常
    /// 情况下应为 0——HOT/TIER-1/TIER-2 三层的 entry 集合理论上互斥，
    /// 出现重复通常意味着迁移/seal 流程的中间状态或数据异常，本模块
    /// 保守地记录下来而非直接报错，除非内容也冲突（见
    /// [`MergeError::ConflictingDuplicateEntry`]））。
    pub cross_tier_duplicate_count: usize,
}

impl MergeStats {
    pub fn total_count(&self) -> usize {
        self.hot_count + self.tier1_count + self.tier2_count - self.cross_tier_duplicate_count
    }
}

/// 收集一个 session 跨 HOT/TIER-1/TIER-2 全部来源层的 entry，合并为一个
/// 有序（按 `started_at` 升序）、按 `entry_id` 去重的完整列表。
///
/// **顺序**：先 HOT，再 TIER-1，再 TIER-2——这个顺序本身不影响 Phase 2
/// 去重核的正确性（去重核对整个列表统一处理，与输入顺序无关），选择
/// 这个顺序只是为了让"数据新旧"符合直觉（HOT 通常是最新数据、TIER-2
/// 通常是最旧数据），便于人工核对/日志排查。
///
/// **entry_id 去重**：若同一 entry_id 出现在多个来源层（理论上不应
/// 发生，HOT→TIER-1→TIER-2 是单向迁移，每层之间应互斥），保留**先出现
/// 的版本**（HOT 优先于 TIER-1 优先于 TIER-2，因为 HOT 的数据是最新
/// 权威版本）并计入 `MergeStats::cross_tier_duplicate_count`；若两份
/// 重复内容**不一致**（canonical 比较不相等），返回
/// [`MergeError::ConflictingDuplicateEntry`]（never-swallow-errors：
/// 内容冲突意味着数据完整性问题，不能静默用任意一份覆盖另一份）。
pub fn collect_session_entries(
    session_id: &str,
    sources: &MergeSources,
) -> Result<(Vec<Entry>, MergeStats), MergeError> {
    let mut merged: Vec<Entry> = Vec::new();
    let mut seen_ids: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut stats = MergeStats::default();
    let pressure_monitor = MemoryPressureMonitor::system(MemoryPressureConfig::default());

    let mut append_entry = |entry: Entry, count_field: &mut usize| -> Result<(), MergeError> {
        *count_field += 1;
        if let Some(&existing_idx) = seen_ids.get(&entry.id) {
            let existing = &merged[existing_idx];
            if !entries_content_equal(existing, &entry) {
                return Err(MergeError::ConflictingDuplicateEntry {
                    entry_id: entry.id.clone(),
                });
            }
            stats.cross_tier_duplicate_count += 1;
            return Ok(());
        }
        seen_ids.insert(entry.id.clone(), merged.len());
        merged.push(entry);
        Ok(())
    };

    if let Some(hot_conn) = sources.hot {
        let ids = hot::list_entry_ids_for_session(hot_conn, session_id)?;
        for id in ids {
            pressure_monitor.ensure_not_critical()?;
            let entry = hot::read_entry(hot_conn, &id)?;
            append_entry(entry, &mut stats.hot_count)?;
        }
    }

    if let Some((tier1_conn, seal_dir)) = sources.tier1 {
        let ids = hot::list_entry_ids_for_session(tier1_conn, session_id)?;
        for id in ids {
            pressure_monitor.ensure_not_critical()?;
            let entry = tier1::read_tier1_entry(tier1_conn, seal_dir, &id)?;
            append_entry(entry, &mut stats.tier1_count)?;
        }
    }

    for seal_path in &sources.tier2_seal_files {
        let seal_conn =
            Connection::open_with_flags(seal_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(|source| MergeError::Seal(SealReadError::Sqlite(source)))?;
        let entries = seal_reader::read_all_sealed_entries(
            &seal_conn,
            seal_path.to_str().unwrap_or_default(),
        )?;
        for entry in entries {
            pressure_monitor.ensure_not_critical()?;
            // **2 minor 修复之一（Phase 5 收尾，G5 自包含守卫）**：TIER-2
            // seal 文件按约定"一个文件对应一个 session"，但这只是约定、
            // 不是数据库约束强制的不变量——append 前显式断言
            // `entry.session_id == 目标 session_id`，不等则报错而非静默
            // 把跨 session 的内容混进这个冷单元（冷单元一旦混入其它
            // session 的数据，会破坏"按 session 自包含"的 G5 设计，且
            // 静默混入极难在后续排查中被发现，never-swallow-errors
            // 要求这里必须显式失败）。
            if entry.session_id.as_deref() != Some(session_id) {
                return Err(MergeError::SealEntrySessionMismatch {
                    seal_file: seal_path.display().to_string(),
                    entry_id: entry.id.clone(),
                    expected: session_id.to_string(),
                    actual: entry.session_id.clone(),
                });
            }
            append_entry(entry, &mut stats.tier2_count)?;
        }
    }

    // 按 started_at 升序排列（合并后的 session 应保持时间顺序，供 Phase 2
    // 的 skeleton/去重按自然请求顺序处理，与 `coldSessionAtomicIds` 的
    // "oldest-first"语义一致）。
    //
    // **字段名差异（HOT/TIER-1 vs seal，务必知悉）**：HOT/TIER-1 的
    // `Entry.scalars` 来自 `entries_v2` 列，字段名是 snake_case
    // （`started_at`）；TIER-2 seal 读出的 `Entry.scalars` 来自
    // `HistoryEntry` 顶层字段，字段名是 camelCase（`startedAt`，见
    // `seal_reader::seal_entry_json_to_model` 文档）。排序键必须两种
    // 命名都尝试，否则合并 TIER-2 entry 时排序键读不到值，被防御性地
    // 排到最后，产生错误的顺序（此 bug 已被
    // `merges_all_three_tiers_hot_tier1_tier2` 测试捕获）。started_at
    // 缺失（理论上不应发生，`entries_v2.started_at` 是 NOT NULL）时
    // 排到最后，防御性处理而非 panic。
    merged.sort_by_key(|e| started_at_of(e).unwrap_or(i64::MAX));

    Ok((merged, stats))
}

/// 从 `Entry.scalars` 里取 `started_at`（snake_case，HOT/TIER-1）或
/// `startedAt`（camelCase，TIER-2 seal）——见上方排序逻辑的字段名差异
/// 说明。
///
/// `pub(crate)`：`crate::merge_archive`（§12）合并多份冷单元产出的
/// `Entry` 列表时复用同一个排序键，不重新实现一遍字段名兼容逻辑。
pub(crate) fn started_at_of(entry: &Entry) -> Option<i64> {
    entry
        .scalars
        .get("started_at")
        .or_else(|| entry.scalars.get("startedAt"))
        .and_then(|v| v.as_i64())
}

/// 比较两个 `Entry` 内容是否一致（用于跨层重复 entry_id 的冲突检测）。
/// 用 canonical 比较（`serde_json::Value::eq`，key 顺序不敏感），因为
/// 不同来源层读出的 JSON 序列化顺序可能不同，但语义应等价。
///
/// `pub(crate)`：`crate::merge_archive`（§12 merge-archive 增量合并冷单元
/// 归档）复用同一套「entry_id 去重 + 内容冲突判定」语义，不重新实现一遍
/// canonical 比较逻辑（`battle-tested-over-hand-rolled`/DRY）。
pub(crate) fn entries_content_equal(a: &Entry, b: &Entry) -> bool {
    a.id == b.id
        && a.session_id == b.session_id
        && crate::verify::canonical_eq(
            &serde_json::Value::Object(a.scalars.clone()),
            &serde_json::Value::Object(b.scalars.clone()),
        )
        && crate::verify::canonical_eq(&a.head_payload, &b.head_payload)
        && a.stages.len() == b.stages.len()
        && a.stages.iter().zip(b.stages.iter()).all(|(sa, sb)| {
            sa.stage == sb.stage
                && sa.attempt_index == sb.attempt_index
                && crate::verify::canonical_eq(&sa.payload, &sb.payload)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::connection::open_readonly;

    fn make_hot_db(
        dir: &std::path::Path,
        filename: &str,
        session_id: &str,
        entries: &[(&str, i64, &str)],
    ) -> std::path::PathBuf {
        let path = dir.join(filename);
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE entries_v2 (id TEXT PRIMARY KEY, session_id TEXT, started_at INTEGER, blob_gz BLOB);
             CREATE TABLE entry_stages (entry_id TEXT, stage TEXT, attempt_index INTEGER, created_at INTEGER, blob_gz BLOB);
             CREATE TABLE req_aux (req_id TEXT, source TEXT, text TEXT);",
        )
        .unwrap();
        for (id, started_at, content) in entries {
            let head = serde_json::json!({"content": content});
            let head_bytes =
                zstd::stream::encode_all(&serde_json::to_vec(&head).unwrap()[..], 3).unwrap();
            conn.execute(
                "INSERT INTO entries_v2 (id, session_id, started_at, blob_gz) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![id, session_id, started_at, head_bytes],
            )
            .unwrap();
        }
        path
    }

    #[test]
    fn merges_hot_and_tier1_halves_into_ordered_union_with_no_overlap() {
        let dir = tempfile::tempdir().unwrap();
        // TIER-1 半部：早期的 3 个 entry（started_at 100..300）。
        let tier1_path = make_hot_db(
            dir.path(),
            "archive.db",
            "sess-split",
            &[
                ("e1", 100, "old-1"),
                ("e2", 200, "old-2"),
                ("e3", 300, "old-3"),
            ],
        );
        // HOT 半部：后续追加的 2 个 entry（started_at 400..500）。
        let hot_path = make_hot_db(
            dir.path(),
            "history.db",
            "sess-split",
            &[("e4", 400, "new-4"), ("e5", 500, "new-5")],
        );

        let hot_conn = open_readonly(&hot_path).unwrap();
        let tier1_conn = open_readonly(&tier1_path).unwrap();

        let sources = MergeSources {
            hot: Some(&hot_conn),
            tier1: Some((&tier1_conn, dir.path())),
            tier2_seal_files: Vec::new(),
        };

        let (merged, stats) = collect_session_entries("sess-split", &sources).unwrap();

        // 合并后 entry 集合 = 两侧并集，无重无漏。
        let ids: Vec<&str> = merged.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["e1", "e2", "e3", "e4", "e5"],
            "合并结果应按 started_at 升序、覆盖两侧全部 entry"
        );

        assert_eq!(stats.hot_count, 2);
        assert_eq!(stats.tier1_count, 3);
        assert_eq!(stats.tier2_count, 0);
        assert_eq!(stats.cross_tier_duplicate_count, 0);
        assert_eq!(stats.total_count(), 5);
    }

    #[test]
    fn merged_session_writes_through_phase2_pipeline_with_merged_source_tier() {
        // 核心验收（plan.md §7 TDD 步骤 5）：合并后走 Phase 2 去重管线
        // 产出的冷单元，回读语义正确（entry 集合完整、跨半部内容可
        // 正确重建）。
        use crate::coldunit::reader::read_cold_unit;
        use crate::coldunit::writer::write_cold_unit;
        use crate::ledger::SourceTier;

        let dir = tempfile::tempdir().unwrap();
        let tier1_path = make_hot_db(
            dir.path(),
            "archive.db",
            "sess-split2",
            &[("e1", 100, "old-1"), ("e2", 200, "old-2")],
        );
        let hot_path = make_hot_db(
            dir.path(),
            "history.db",
            "sess-split2",
            &[("e3", 300, "new-3")],
        );

        let hot_conn = open_readonly(&hot_path).unwrap();
        let tier1_conn = open_readonly(&tier1_path).unwrap();
        let sources = MergeSources {
            hot: Some(&hot_conn),
            tier1: Some((&tier1_conn, dir.path())),
            tier2_seal_files: Vec::new(),
        };
        let (merged, _stats) = collect_session_entries("sess-split2", &sources).unwrap();
        assert_eq!(merged.len(), 3);

        let cold_path = dir.path().join("cold.db");
        let handle = write_cold_unit(
            &cold_path,
            "sess-split2",
            merged.clone(),
            SourceTier::Merged,
        )
        .unwrap();
        assert_eq!(handle.stats.entry_count, 3);
        assert_eq!(handle.stats.collisions, 0);

        let assembled = read_cold_unit(&cold_path).unwrap();
        assert_eq!(assembled.entries.len(), 3);
        let assembled_ids: Vec<&str> = assembled
            .entries
            .iter()
            .map(|e| e.entry_id.as_str())
            .collect();
        assert_eq!(assembled_ids, vec!["e1", "e2", "e3"]);

        // 回读语义正确：每个 entry 的 head_payload content 字段应与源一致。
        for (src, assembled_entry) in merged.iter().zip(assembled.entries.iter()) {
            assert_eq!(
                src.head_payload, assembled_entry.head_payload,
                "entry_id={} 回读语义应正确",
                src.id
            );
        }
    }

    #[test]
    fn conflicting_duplicate_entry_across_tiers_is_rejected_not_silently_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        // 同一 entry_id "e1" 在 HOT 和 TIER-1 都出现，但内容不一致——
        // 这是数据完整性异常，必须显式报错。
        let tier1_path = make_hot_db(
            dir.path(),
            "archive.db",
            "sess-conflict",
            &[("e1", 100, "version-A")],
        );
        let hot_path = make_hot_db(
            dir.path(),
            "history.db",
            "sess-conflict",
            &[("e1", 100, "version-B")],
        );

        let hot_conn = open_readonly(&hot_path).unwrap();
        let tier1_conn = open_readonly(&tier1_path).unwrap();
        let sources = MergeSources {
            hot: Some(&hot_conn),
            tier1: Some((&tier1_conn, dir.path())),
            tier2_seal_files: Vec::new(),
        };

        let result = collect_session_entries("sess-conflict", &sources);
        assert!(matches!(
            result,
            Err(MergeError::ConflictingDuplicateEntry { .. })
        ));
    }

    #[test]
    fn merges_all_three_tiers_hot_tier1_tier2() {
        let dir = tempfile::tempdir().unwrap();
        let tier1_path = make_hot_db(
            dir.path(),
            "archive.db",
            "sess-three",
            &[("e2", 200, "tier1-mid")],
        );
        let hot_path = make_hot_db(
            dir.path(),
            "history.db",
            "sess-three",
            &[("e3", 300, "hot-new")],
        );

        // TIER-2 seal 文件（v2 家族，独立 idx 列），含最老的 entry。
        let seal_path = dir.path().join("archive-t2-sess-three.db");
        let seal_conn = Connection::open(&seal_path).unwrap();
        seal_conn
            .execute_batch(
                "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                 CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
            )
            .unwrap();
        let meta = serde_json::json!({
            "format": 2, "count": 1, "windowLog": 24,
            "columns": ["[\"id\"]", "[\"sessionId\"]", "[\"startedAt\"]"],
            "entryIds": ["e1"],
        });
        seal_conn
            .execute(
                "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
                [meta.to_string()],
            )
            .unwrap();
        for (name, val) in [
            ("[\"id\"]", serde_json::json!("e1")),
            ("[\"sessionId\"]", serde_json::json!("sess-three")),
            ("[\"startedAt\"]", serde_json::json!(100)),
        ] {
            let ndjson = format!("{}\n", val);
            let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
            let idx_bytes = serde_json::to_vec(&[0i64]).unwrap();
            seal_conn
                .execute(
                    "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
                    rusqlite::params![name, idx_bytes, compressed],
                )
                .unwrap();
        }

        let hot_conn = open_readonly(&hot_path).unwrap();
        let tier1_conn = open_readonly(&tier1_path).unwrap();
        let sources = MergeSources {
            hot: Some(&hot_conn),
            tier1: Some((&tier1_conn, dir.path())),
            tier2_seal_files: vec![seal_path],
        };

        let (merged, stats) = collect_session_entries("sess-three", &sources).unwrap();
        let ids: Vec<&str> = merged.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["e1", "e2", "e3"],
            "三层合并应按 started_at 升序覆盖全部 entry"
        );
        assert_eq!(stats.hot_count, 1);
        assert_eq!(stats.tier1_count, 1);
        assert_eq!(stats.tier2_count, 1);
        assert_eq!(stats.total_count(), 3);
    }

    #[test]
    fn tier2_entry_with_mismatched_session_id_is_rejected_not_silently_merged() {
        // 2 minor 修复（Phase 5 收尾）：TIER-2 seal 文件按约定"一个文件
        // 对应一个 session"，但这只是约定，不是数据库层面强制的约束——
        // 构造一个 seal 文件，其 entryIds 里的 entry 的 sessionId 字段
        // 与调用方传入的目标 session_id 不一致，断言 collect_session_
        // entries 显式报错而非静默把它混进目标 session 的合并结果。
        let dir = tempfile::tempdir().unwrap();
        let seal_path = dir.path().join("archive-t2-sess-mismatch.db");
        let seal_conn = Connection::open(&seal_path).unwrap();
        seal_conn
            .execute_batch(
                "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                 CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
            )
            .unwrap();
        let meta = serde_json::json!({
            "format": 2, "count": 1, "windowLog": 24,
            "columns": ["[\"id\"]", "[\"sessionId\"]"],
            "entryIds": ["e1"],
        });
        seal_conn
            .execute(
                "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
                [meta.to_string()],
            )
            .unwrap();
        for (name, val) in [
            ("[\"id\"]", serde_json::json!("e1")),
            // **关键**：sessionId 是 "other-session"，与下面调用
            // collect_session_entries 传入的目标 "sess-target" 不一致。
            ("[\"sessionId\"]", serde_json::json!("other-session")),
        ] {
            let ndjson = format!("{}\n", val);
            let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
            let idx_bytes = serde_json::to_vec(&[0i64]).unwrap();
            seal_conn
                .execute(
                    "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
                    rusqlite::params![name, idx_bytes, compressed],
                )
                .unwrap();
        }

        let sources = MergeSources {
            hot: None,
            tier1: None,
            tier2_seal_files: vec![seal_path],
        };

        let result = collect_session_entries("sess-target", &sources);
        assert!(
            matches!(result, Err(MergeError::SealEntrySessionMismatch { .. })),
            "session_id 不匹配的 seal entry 应显式报错，实际: {result:?}"
        );
    }
}
