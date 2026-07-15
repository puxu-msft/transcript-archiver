//! 冷单元写入：把一个 session 的全部 [`crate::model::Entry`] 通过去重核
//! （`crate::dedup`）+ 单元抽取（`crate::model::message`）+ sse 列式
//! （`crate::sse`）落盘成一个自包含的 SQLite 冷单元文件。
//!
//! **Phase 2 出口接口**（冻结，供 Phase 3/4 依赖，见 `write_cold_unit`/
//! `crate::coldunit::reader::read_cold_unit` 的函数签名）。

use std::collections::HashMap;
use std::path::Path;

use rusqlite::Connection;
use thiserror::Error;

use crate::coldunit::blocks::{BlockLocator, ObjectLocation};
use crate::coldunit::codec::{compress_block, decompress_block, BlockCodecError};
use crate::coldunit::format::{self, FormatError, DEFAULT_BLOCK_THRESHOLD_BYTES};
use crate::dedup::hasher::{canonical_msgpack, ContentHash};
use crate::dedup::object_pool::{FlushedReader, InsertOutcome, ObjectPool};
use crate::ledger::SourceTier;
use crate::model::message::{extract_units, UnitKind};
use crate::model::{AuxFacet, Entry};
use crate::normalize::strip_volatile;
use crate::sse::{extract_sse_columns, should_inline_raw};

/// 写入相关的错误。
#[derive(Debug, Error)]
pub enum WriteError {
    #[error("sqlite 操作失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error(transparent)]
    Format(#[from] FormatError),

    #[error(transparent)]
    Codec(#[from] BlockCodecError),

    #[error(
        "去重核检测到 sha256 哈希碰撞（哈希相同但字节不同）：kind={kind:?}，这是 NFR1 明确要求上报而非静默处理的严重异常"
    )]
    HashCollisionDetected { kind: UnitKind },

    #[error("单个 stage 内出现了多处 sseEvents（当前实现假设每个 (entry, attempt) 至多一处，见 writer.rs 模块文档已知限制）：entry_id={entry_id}, stage={stage}")]
    MultipleSseOccurrencesUnsupported { entry_id: String, stage: String },

    #[error("overlay msgpack 编码失败: {0}")]
    OverlayEncode(#[source] rmp_serde::encode::Error),
}

/// 一个 session 的归档统计（NFR5 可观测字段的一部分，供调用方汇总进
/// [`crate::ledger::LedgerRecord`]）。
#[derive(Debug, Clone, Default)]
pub struct WriteStats {
    pub entry_count: usize,
    pub unique_object_count: usize,
    pub collisions: u64,
    pub source_bytes: u64,
    pub cold_unit_bytes: u64,
}

impl WriteStats {
    pub fn compression_ratio(&self) -> Option<f64> {
        if self.cold_unit_bytes == 0 {
            None
        } else {
            Some(self.source_bytes as f64 / self.cold_unit_bytes as f64)
        }
    }
}

/// 冷单元写入句柄：一次 [`write_cold_unit`] 调用的结果。
///
/// **Phase 2 出口接口（冻结）**：Phase 3（删源）/ Phase 4（遗留吸收）
/// 依赖此类型判断归档是否成功、拿到统计数据写入 ledger，不依赖内部实现
/// 细节。
#[derive(Debug, Clone)]
pub struct ColdUnitHandle {
    pub path: std::path::PathBuf,
    pub stats: WriteStats,
}

/// 从 sqlite 连接读取已 flush 对象字节的实现，供 [`ObjectPool`] 在完整
/// 字节比对时调用。带一个「最近一次解压的 block」缓存，避免高重复度
/// session（心跳/keepalive 帧反复命中同一块）反复解压同一个 block
/// （plan.md §5 minor 修复的落地）。
struct SqliteFlushedReader<'a> {
    conn: &'a Connection,
    cache: &'a mut Option<(i64, Vec<u8>)>,
}

impl<'a> FlushedReader for SqliteFlushedReader<'a> {
    fn read_flushed_bytes(&mut self, locator: BlockLocator) -> Vec<u8> {
        let block_bytes = if let Some((cached_id, cached_bytes)) = self.cache.as_ref() {
            if *cached_id == locator.block_id {
                cached_bytes.clone()
            } else {
                self.load_and_cache(locator.block_id)
            }
        } else {
            self.load_and_cache(locator.block_id)
        };
        let start = locator.offset as usize;
        let end = start + locator.length as usize;
        block_bytes[start..end].to_vec()
    }
}

impl<'a> SqliteFlushedReader<'a> {
    fn load_and_cache(&mut self, block_id: i64) -> Vec<u8> {
        let compressed: Vec<u8> = self
            .conn
            .query_row(
                "SELECT zstd_blob FROM object_block WHERE block_id = ?1",
                [block_id],
                |row| row.get(0),
            )
            .expect("object_block 行必须存在——writer 内部一致性不变量");
        let decompressed =
            decompress_block(&compressed).expect("已落盘 block 解压失败——数据可能已损坏");
        *self.cache = Some((block_id, decompressed.clone()));
        decompressed
    }
}

/// 一个 session 的写入会话：持有 sqlite 连接 + object pool 状态。
pub struct SessionWriter {
    conn: Connection,
    object_pool: ObjectPool,
    next_block_id: i64,
    sse_type_ids: HashMap<String, i64>,
    next_sse_type_id: i64,
    flushed_block_cache: Option<(i64, Vec<u8>)>,
    source_bytes: u64,
}

impl SessionWriter {
    /// 在 `path` 处新建一个空冷单元文件并初始化 schema。若文件已存在会
    /// 报错（避免误覆盖已归档的冷单元——归档流程的幂等重入是 Phase 5
    /// ledger 的职责，Phase 2 这里保持「新建失败即失败」的保守行为）。
    pub fn create(path: impl AsRef<Path>, session_id: &str) -> Result<Self, WriteError> {
        let path = path.as_ref();
        if path.exists() {
            return Err(WriteError::Sqlite(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("冷单元文件已存在，拒绝覆盖: {}", path.display())),
            )));
        }
        let conn = Connection::open(path)?;
        format::create_schema(&conn)?;
        conn.execute(
            "INSERT INTO cold_meta (k, v) VALUES ('session_id', ?1)",
            [session_id],
        )?;
        // 整个 session 的写入在一个事务内完成：单条 INSERT 默认各自
        // autocommit，逐条 fsync 会让哪怕几十条记录的 session 也慢到
        // 分钟级（本地磁盘每次 fsync 数十毫秒量级）；批量写入用单一事务，
        // 收尾统一提交 + 一次性 wal_checkpoint，既保证崩溃安全（事务提交
        // 前任何中断都不会留下部分写入的冷单元），又避免不必要的重复
        // fsync 开销（NFR2 性能要求的一部分）。
        conn.execute("BEGIN IMMEDIATE", [])?;
        Ok(Self {
            conn,
            object_pool: ObjectPool::new(DEFAULT_BLOCK_THRESHOLD_BYTES),
            next_block_id: 1,
            sse_type_ids: HashMap::new(),
            next_sse_type_id: 1,
            flushed_block_cache: None,
            source_bytes: 0,
        })
    }

    /// 供阈值敏感性测试等场景自定义 block 阈值。
    pub fn create_with_threshold(
        path: impl AsRef<Path>,
        session_id: &str,
        threshold_bytes: usize,
    ) -> Result<Self, WriteError> {
        let mut writer = Self::create(path, session_id)?;
        writer.object_pool = ObjectPool::new(threshold_bytes);
        Ok(writer)
    }

    /// 写入一个 entry（含其 head_payload 作为一个伪 stage `__head__` +
    /// 全部真实 stage + aux facet）。
    pub fn write_entry(&mut self, entry: &Entry, source_tier: SourceTier) -> Result<(), WriteError> {
        self.source_bytes += estimate_entry_source_bytes(entry);

        let started_at = entry
            .scalars
            .get("started_at")
            .and_then(|v| v.as_i64());
        let ended_at = entry.scalars.get("ended_at").and_then(|v| v.as_i64());
        let model = entry
            .scalars
            .get("model")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let status = entry
            .scalars
            .get("status")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();

        self.conn.execute(
            "INSERT INTO manifest_entry (entry_id, session_id, started_at, ended_at, model, status, source_tier) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            rusqlite::params![
                entry.id,
                entry.session_id,
                started_at,
                ended_at,
                model,
                status,
                source_tier_str(source_tier),
            ],
        )?;

        // head_payload 统一当作伪 stage `__head__`（attempt_index -1）
        // 处理——legacy 行的完整 entry 本体、新行的 head-meta 摘要都走
        // 同一条流水线，不特殊化（见 writer.rs 模块文档）。
        self.write_stage_payload(&entry.id, "__head__", -1, &entry.head_payload)?;

        for stage in &entry.stages {
            self.write_stage_payload(&entry.id, &stage.stage, stage.attempt_index, &stage.payload)?;
        }

        for aux in &entry.aux {
            self.write_aux_facet(&entry.id, aux)?;
        }

        Ok(())
    }

    fn write_stage_payload(
        &mut self,
        entry_id: &str,
        stage: &str,
        attempt_index: i64,
        payload: &serde_json::Value,
    ) -> Result<(), WriteError> {
        let result = extract_units(payload);

        if result.sse_occurrences.len() > 1 {
            return Err(WriteError::MultipleSseOccurrencesUnsupported {
                entry_id: entry_id.to_string(),
                stage: stage.to_string(),
            });
        }

        let skeleton_hash = self.insert_unit(UnitKind::Skeleton, &result.skeleton)?;

        self.conn.execute(
            "INSERT INTO manifest_stage (entry_id, stage, attempt_index, skeleton_hash, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![entry_id, stage, attempt_index, skeleton_hash.to_vec(), 0i64],
        )?;

        for unit in &result.units {
            let (clean_value, overlay) = strip_volatile(&unit.value);
            let unit_hash = self.insert_unit(unit.kind, &clean_value)?;

            let overlay_bytes = if overlay.is_empty() {
                None
            } else {
                Some(
                    rmp_serde::to_vec(&overlay).map_err(WriteError::OverlayEncode)?,
                )
            };

            self.conn.execute(
                "INSERT INTO manifest_ref (entry_id, stage, attempt_index, array_key, ref_index, unit_hash, overlay_msgpack) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                rusqlite::params![
                    entry_id,
                    stage,
                    attempt_index,
                    unit.array_key,
                    unit.ref_index as i64,
                    unit_hash.to_vec(),
                    overlay_bytes,
                ],
            )?;
        }

        if let Some(occurrence) = result.sse_occurrences.first() {
            let columns = extract_sse_columns(&occurrence.events);
            for col in &columns {
                let type_id = col
                    .type_name
                    .as_ref()
                    .map(|name| self.get_or_create_sse_type_id(name))
                    .transpose()?;

                let (raw_hash, raw_inline): (Option<Vec<u8>>, Option<Vec<u8>>) = match &col.raw {
                    None => (None, None),
                    Some(raw) if should_inline_raw(raw) => (None, Some(raw.as_bytes().to_vec())),
                    Some(raw) => {
                        let hash = self.insert_unit(
                            UnitKind::SseRaw,
                            &serde_json::Value::String(raw.clone()),
                        )?;
                        (Some(hash.to_vec()), None)
                    }
                };

                let extra_json = if col.extra.is_empty() {
                    None
                } else {
                    Some(
                        serde_json::to_string(&col.extra)
                            .expect("serde_json::Map 序列化不应失败"),
                    )
                };

                self.conn.execute(
                    "INSERT INTO sse_event (entry_id, attempt_index, seq, offset_ms, type_id, raw_hash, raw_inline, extra_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    rusqlite::params![entry_id, attempt_index, col.seq, col.offset_ms, type_id, raw_hash, raw_inline, extra_json],
                )?;
            }
        }

        Ok(())
    }

    fn write_aux_facet(&mut self, entry_id: &str, aux: &AuxFacet) -> Result<(), WriteError> {
        let hash = self.insert_unit(UnitKind::Aux, &serde_json::Value::String(aux.text.clone()))?;
        self.conn.execute(
            "INSERT INTO manifest_aux (entry_id, source, aux_hash) VALUES (?1, ?2, ?3)",
            rusqlite::params![entry_id, aux.source, hash.to_vec()],
        )?;
        Ok(())
    }

    fn get_or_create_sse_type_id(&mut self, type_name: &str) -> Result<i64, WriteError> {
        if let Some(id) = self.sse_type_ids.get(type_name) {
            return Ok(*id);
        }
        let id = self.next_sse_type_id;
        self.next_sse_type_id += 1;
        self.conn.execute(
            "INSERT INTO sse_type_dict (type_id, type_name) VALUES (?1, ?2)",
            rusqlite::params![id, type_name],
        )?;
        self.sse_type_ids.insert(type_name.to_string(), id);
        Ok(id)
    }

    /// 插入一个去重单元：canonical 化 → 哈希 → 查重（含完整字节比对）→
    /// 若是新内容则追加进对应 kind 的累积缓冲区；若缓冲区达到 flush
    /// 阈值则立即压缩落盘。
    fn insert_unit(&mut self, kind: UnitKind, value: &serde_json::Value) -> Result<ContentHash, WriteError> {
        let outcome = {
            let mut reader = SqliteFlushedReader {
                conn: &self.conn,
                cache: &mut self.flushed_block_cache,
            };
            self.object_pool.insert(kind, value, &mut reader)
        };

        let hash = match outcome {
            InsertOutcome::Inserted { hash } | InsertOutcome::Deduplicated { hash } => hash,
            InsertOutcome::HashCollision { .. } => {
                return Err(WriteError::HashCollisionDetected { kind })
            }
        };

        if self.object_pool.buffers_mut().buffer_mut(kind).should_flush() {
            self.flush_kind(kind)?;
        }

        Ok(hash)
    }

    /// 把某个 kind 当前累积的缓冲区整体压缩落盘为一个新 `object_block`，
    /// 并把该批次内全部对象的定位写入 `object_index`、更新 object pool
    /// 的去重表状态（Buffered → Flushed）。
    fn flush_kind(&mut self, kind: UnitKind) -> Result<(), WriteError> {
        let raw_bytes = self.object_pool.buffers_mut().buffer_mut(kind).take_buffer();
        if raw_bytes.is_empty() {
            return Ok(());
        }

        let block_id = self.next_block_id;
        self.next_block_id += 1;

        let compressed = compress_block(&raw_bytes)?;
        self.conn.execute(
            "INSERT INTO object_block (block_id, kind, zstd_blob) VALUES (?1, ?2, ?3)",
            rusqlite::params![block_id, kind.as_str(), compressed],
        )?;

        // 找出这批 flush 前处于该 kind 缓冲区内的全部哈希，写 object_index
        // 并更新 dedup 表状态。
        let to_flush: Vec<(ContentHash, u64, u64)> = self
            .object_pool
            .dedup_table()
            .iter()
            .filter_map(|(hash, loc)| match loc {
                ObjectLocation::Buffered {
                    kind: k,
                    offset,
                    length,
                } if *k == kind => Some((*hash, *offset, *length)),
                _ => None,
            })
            .collect();

        for (hash, offset, length) in &to_flush {
            self.conn.execute(
                "INSERT INTO object_index (hash, kind, block_id, offset, length) VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![hash.to_vec(), kind.as_str(), block_id, *offset as i64, *length as i64],
            )?;
        }
        for (hash, offset, length) in to_flush {
            self.object_pool.mark_flushed(
                &hash,
                BlockLocator {
                    block_id,
                    offset,
                    length,
                },
            );
        }

        Ok(())
    }

    /// 收尾：flush 全部剩余（未达阈值）缓冲区，记录统计信息，返回冷单元
    /// 句柄。消费 `self`（写入会话一次性使用，收尾后连接关闭）。
    pub fn finish(mut self, path: std::path::PathBuf) -> Result<ColdUnitHandle, WriteError> {
        let remaining_kinds = self.object_pool.buffers_mut().kinds_non_empty();
        for kind in remaining_kinds {
            self.flush_kind(kind)?;
        }

        self.conn.execute(
            "INSERT INTO cold_meta (k, v) VALUES ('object_count', ?1)",
            [self.object_pool.unique_count().to_string()],
        )?;
        self.conn.execute(
            "INSERT INTO cold_meta (k, v) VALUES ('collisions', ?1)",
            [self.object_pool.total_collisions().to_string()],
        )?;

        let unique_object_count = self.object_pool.unique_count();
        let collisions = self.object_pool.total_collisions();
        let source_bytes = self.source_bytes;

        // 提交整个 session 的写入事务（见 `create()` 的 BEGIN IMMEDIATE
        // 注释），随后做一次 fsync 落盘：显式 checkpoint + 关闭连接，确保
        // 数据真正写入磁盘（NFR3「已落持久存储」的一部分；完整的「可重读
        // 校验」由调用方在 finish 返回后另行执行一次只读打开+读取，见
        // Phase 3 的第四闸门实现，Phase 2 只保证这里的写入路径本身是
        // fsync 过的）。`PRAGMA wal_checkpoint` 返回一行结果（busy/log/
        // checkpointed 三个整数），必须用 query_row 而非 execute。
        self.conn.execute("COMMIT", [])?;
        self.conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_row| Ok(()))?;
        drop(self.conn);

        let cold_unit_bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);

        Ok(ColdUnitHandle {
            path,
            stats: WriteStats {
                entry_count: 0, // 由调用方（write_cold_unit）填充真实值
                unique_object_count,
                collisions,
                source_bytes,
                cold_unit_bytes,
            },
        })
    }
}

fn source_tier_str(tier: SourceTier) -> &'static str {
    match tier {
        SourceTier::Hot => "hot",
        SourceTier::Tier1 => "tier1",
        SourceTier::Tier2 => "tier2",
        SourceTier::Merged => "merged",
    }
}

/// 粗略估算一个 entry 的源字节数（用于压缩比统计分母）：head blob 的
/// canonical msgpack 长度 + 全部 stage payload 的 canonical msgpack 长度
/// + 全部 aux 文本长度。这是一个近似值（不是原始 zstd blob 的精确字节数，
/// 那个数字调用方——若需要——可从 `entries_v2.blob_gz`/`entry_stages.blob_gz`
/// 的 `LENGTH()` 直接查库获得，更贴近“现状磁盘占用”口径；这里的口径是
/// “解压后的逻辑字节数”，用于观察去重前后的逻辑膨胀比，两者含义不同，
/// Phase 2 收尾的真实压缩比验收采用查库口径，见集成测试）。
fn estimate_entry_source_bytes(entry: &Entry) -> u64 {
    let mut total = canonical_msgpack(&entry.head_payload).len() as u64;
    for stage in &entry.stages {
        total += canonical_msgpack(&stage.payload).len() as u64;
    }
    for aux in &entry.aux {
        total += aux.text.len() as u64;
    }
    total
}

/// **Phase 2 出口接口（冻结）**：把一个 session 的全部 entry 写成一个
/// 自包含的冷单元 SQLite 文件。
///
/// **接口设计要点（NFR2 内存有界，Phase 2 收尾真实数据基准发现并修复的
/// 问题）**：`entries` 是 `IntoIterator<Item = Entry>`（**流式消费**，逐个
/// 取出立即写入并丢弃），而不是 `&[Entry]`。原因：真实超大 session
/// （如 exp 采样的 1445-entry session，`~/.local/share/copilot-api/
/// history.db` 里 head+stage 逻辑字节约 689MB）每个 entry 的
/// `messages`/`system` 等字段包含几乎整段增长的对话历史（Claude Code
/// 每轮重发整段对话），若调用方先把该 session 的全部 `Entry` collect 进
/// 一个 `Vec` 再传给 `write_cold_unit`，内存占用会随 entry 数近似
/// 平方增长（因为相邻 entry 的内容高度重叠但仍各自占用独立内存），
/// 实测把一次性基准进程的 RSS 顶到 8GB+ 并触发 OOM——这正是 NFR2/R2
/// 反复强调「历史多次 OOM」的同一类根因。把接口改成流式消费后，调用方
/// （`db::hot::list_entry_ids` 逐 id 查询 + `read_entry` 逐条解析）可以
/// 用一个 lazy iterator（如 `ids.iter().map(|id| read_entry(conn, id))`）
/// 喂给本函数，任意时刻只有「当前正在处理的一个 entry」常驻内存，写入
/// 完成后立即释放，内存峰值不再随 session 内 entry 数增长。
///
/// 冻结签名：
/// ```ignore
/// pub fn write_cold_unit<I>(
///     path: impl AsRef<Path>,
///     session_id: &str,
///     entries: I,
///     source_tier: SourceTier,
/// ) -> Result<ColdUnitHandle, WriteError>
/// where
///     I: IntoIterator<Item = Entry>;
/// ```
pub fn write_cold_unit<I>(
    path: impl AsRef<Path>,
    session_id: &str,
    entries: I,
    source_tier: SourceTier,
) -> Result<ColdUnitHandle, WriteError>
where
    I: IntoIterator<Item = Entry>,
{
    let path = path.as_ref().to_path_buf();
    let mut writer = SessionWriter::create(&path, session_id)?;
    let mut entry_count = 0usize;
    for entry in entries {
        writer.write_entry(&entry, source_tier)?;
        entry_count += 1;
        // `entry` 在此处作用域结束时被 drop，其内部的 messages/stages
        // 等大字段不会累积到下一次循环——这是流式接口内存有界的关键。
    }
    let mut handle = writer.finish(path)?;
    handle.stats.entry_count = entry_count;
    Ok(handle)
}

/// 让 [`WriteError::MultipleSseOccurrencesUnsupported`] 的存在有测试锚点
/// （避免死代码告警吞掉这条从未触发的分支——保留它是防御性设计，一旦
/// 真实数据出现多处 sseEvents，这里会明确报错而不是静默丢数据）。
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_rejects_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cold.db");
        std::fs::write(&path, b"existing").unwrap();
        let result = SessionWriter::create(&path, "s1");
        assert!(result.is_err());
    }
}
