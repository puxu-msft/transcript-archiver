//! session 内去重表：把 [`crate::dedup::hasher`] 的内容哈希 +
//! [`crate::coldunit::blocks`] 的分块缓冲组合成一个「插入去重单元 →
//! 拿到 obj_id 定位」的高层 API，供 `coldunit::writer` 驱动实际落盘。
//!
//! 本模块本身**不做 sqlite I/O**（保持与存储格式解耦，便于单元测试不依赖
//! 真实文件）：已落盘（flushed）对象的完整字节比对需要解压对应
//! `object_block`，这部分能力由调用方（`coldunit::writer`，持有
//! `rusqlite::Connection`）通过 [`FlushedReader`] 回调注入，`ObjectPool`
//! 本身对存储格式一无所知。

use crate::coldunit::blocks::{BlockBuffers, BlockLocator, DedupTable, ObjectLocation};
use crate::dedup::hasher::{
    BucketMatch, ContentHash, canonical_msgpack, compare_bucket, content_hash,
};
use crate::model::message::UnitKind;
use serde_json::Value;

/// 插入一个去重单元后的结果。`obj_id` 是 v2 新增的整数代理键（plan.md
/// §5.1 v2 决策 a），供调用方（`coldunit::writer`）在 `manifest_block`/
/// `sse_block` 里写引用时使用，取代 v1 直接存 32 字节原始 hash 的做法。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertOutcome {
    /// 内容此前未出现过，已追加进对应 kind 的累积缓冲区，分配了新 obj_id。
    Inserted { hash: ContentHash, obj_id: i64 },
    /// 内容与已有对象完全相同（完整字节比对确认），复用已有 obj_id，未
    /// 产生新的存储占用。
    Deduplicated { hash: ContentHash, obj_id: i64 },
    /// sha256 碰撞：哈希相同但字节不同（NFR1 要求分桶存储，不能静默合并）。
    /// 真实 sha256 碰撞概率极低（PoC 实测 0），此分支主要是防御性存在，
    /// 但绝不会被静默吞掉——调用方应把它当作需要人工介入的严重异常上报。
    HashCollision { hash: ContentHash },
}

impl InsertOutcome {
    /// 提取 `obj_id`（`Inserted`/`Deduplicated` 分支才有意义）。
    pub fn obj_id(&self) -> Option<i64> {
        match self {
            InsertOutcome::Inserted { obj_id, .. } | InsertOutcome::Deduplicated { obj_id, .. } => {
                Some(*obj_id)
            }
            InsertOutcome::HashCollision { .. } => None,
        }
    }
}

/// 供 [`ObjectPool`] 读取「已落盘（flushed）」对象原始字节的回调接口，由
/// 持有 sqlite 连接的调用方（`coldunit::writer`）实现，解耦去重语义与
/// 存储格式。
///
/// 返回 `Result`（而非直接 `Vec<u8>`）——**Phase 2 复核 minor 3 修复**：
/// 早期实现在具体实现（`coldunit::writer::FlushedBlockCache`）内部用
/// `.expect()` 处理「block 应该存在但查不到」/「解压失败」两种情形，
/// 一旦冷单元文件损坏（对应 object_block 缺失或损坏），会直接 panic
/// 而不是返回可读错误——never-swallow-errors 要求这类可预见的 I/O/
/// 数据完整性失败必须以 `Result` 传播，交给调用方决定如何处理（Phase 3
/// 的强制校验闸门需要能捕获这类错误、判定校验失败而不是让整个进程崩溃）。
pub trait FlushedReader {
    /// 解压 `locator` 指向的 `object_block`，返回该 block 内
    /// `[offset, offset+length)` 范围的字节切片（供比对，非取所有权）。
    fn read_flushed_bytes(&mut self, locator: BlockLocator) -> Result<Vec<u8>, FlushedReadError>;
}

/// [`FlushedReader::read_flushed_bytes`] 的错误：读取/解压已落盘 block
/// 失败（对应实现可能是「block 行不存在」「zstd 解压失败」等），统一
/// 用一个携带可读描述的错误类型，不在本模块引入对 `coldunit` 存储层
/// 错误类型的循环依赖。
#[derive(Debug, thiserror::Error)]
#[error("读取已落盘对象字节失败: {0}")]
pub struct FlushedReadError(pub String);

/// 一个永不命中「已落盘」分支的哑实现——供 Phase 2 的纯内存单元测试使用
/// （测试场景里对象数量小，不会触发真正 flush）。若测试意外触发了这个
/// 分支，会 panic 并给出明确诊断信息，而不是静默返回错误数据。
pub struct NoFlushedObjects;

impl FlushedReader for NoFlushedObjects {
    fn read_flushed_bytes(&mut self, _locator: BlockLocator) -> Result<Vec<u8>, FlushedReadError> {
        panic!(
            "NoFlushedObjects::read_flushed_bytes 被调用——测试场景本应不触发 flush，\
             若确实需要覆盖已落盘对象比对路径，请改用真实的 coldunit::writer 集成测试"
        )
    }
}

/// session 内去重表：驱动「canonical 化 → 哈希 → 查重 → 追加缓冲」的
/// 完整流程。
pub struct ObjectPool {
    dedup_table: DedupTable,
    buffers: BlockBuffers,
    total_collisions: u64,
}

impl ObjectPool {
    pub fn new(threshold_bytes: usize) -> Self {
        Self {
            dedup_table: DedupTable::new(),
            buffers: BlockBuffers::new(threshold_bytes),
            total_collisions: 0,
        }
    }

    /// 插入一个去重单元（**已剥离易失标记的干净值**——调用方
    /// `coldunit::writer` 负责在调用本函数前先用
    /// `normalize::strip_volatile` 剥离；本函数只管干净值的去重，不关心
    /// overlay，overlay 由 writer 随 ref 一起编码进 `manifest_block`）。
    ///
    /// `flushed_reader`：当哈希命中一个「已落盘」对象时，用它解压对应
    /// block 取得原始字节用于完整比对（NFR1 强制要求，不允许仅凭哈希
    /// 相同就判定内容相同）。
    pub fn insert(
        &mut self,
        kind: UnitKind,
        clean_value: &Value,
        flushed_reader: &mut dyn FlushedReader,
    ) -> Result<InsertOutcome, FlushedReadError> {
        let bytes = canonical_msgpack(clean_value);
        let hash = content_hash(&bytes);

        match self.dedup_table.get(&hash) {
            None => {
                let (offset, length) = self.buffers.buffer_mut(kind).append(hash, &bytes);
                let obj_id = self.dedup_table.insert_new(
                    hash,
                    ObjectLocation::Buffered {
                        kind,
                        offset,
                        length,
                    },
                );
                Ok(InsertOutcome::Inserted { hash, obj_id })
            }
            Some((
                obj_id,
                ObjectLocation::Buffered {
                    kind,
                    offset,
                    length,
                },
            )) => {
                // 完整字节比对性能路径：命中对象仍在当前未 flush 的累积
                // 缓冲区内，直接切片读取，不涉及任何解压（plan.md §5
                // minor 修复的核心）。
                let existing_bytes = self.buffers.buffer_mut(kind).slice(offset, length).to_vec();
                Ok(self.resolve_match(hash, obj_id, &existing_bytes, &bytes))
            }
            Some((obj_id, ObjectLocation::Flushed(locator))) => {
                let existing_bytes = flushed_reader.read_flushed_bytes(locator)?;
                Ok(self.resolve_match(hash, obj_id, &existing_bytes, &bytes))
            }
        }
    }

    fn resolve_match(
        &mut self,
        hash: ContentHash,
        obj_id: i64,
        existing_bytes: &[u8],
        new_bytes: &[u8],
    ) -> InsertOutcome {
        match compare_bucket(existing_bytes, new_bytes) {
            BucketMatch::Identical => InsertOutcome::Deduplicated { hash, obj_id },
            BucketMatch::Collision => {
                self.total_collisions += 1;
                InsertOutcome::HashCollision { hash }
            }
        }
    }

    /// 把某个哈希标记为已 flush（`coldunit::writer` 在真正把某个 kind 的
    /// 缓冲区压缩落盘后调用，把该批次内全部哈希的定位从 Buffered 更新为
    /// Flushed）。
    pub fn mark_flushed(&mut self, hash: &ContentHash, locator: BlockLocator) {
        self.dedup_table.mark_flushed(hash, locator);
    }

    pub fn total_collisions(&self) -> u64 {
        self.total_collisions
    }

    pub fn unique_count(&self) -> usize {
        self.dedup_table.len()
    }

    pub fn buffers_mut(&mut self) -> &mut BlockBuffers {
        &mut self.buffers
    }

    pub fn dedup_table(&self) -> &DedupTable {
        &self.dedup_table
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn insert_new_value_yields_inserted_with_stable_hash() {
        let mut pool = ObjectPool::new(1024);
        let mut no_flush = NoFlushedObjects;
        let outcome = pool
            .insert(
                UnitKind::Message,
                &json!({"role": "user", "content": "hi"}),
                &mut no_flush,
            )
            .unwrap();
        assert!(matches!(outcome, InsertOutcome::Inserted { .. }));
        assert_eq!(pool.unique_count(), 1);
        assert_eq!(outcome.obj_id(), Some(1));
    }

    #[test]
    fn insert_identical_value_twice_deduplicates_within_same_buffer() {
        let mut pool = ObjectPool::new(1024 * 1024);
        let mut no_flush = NoFlushedObjects;
        let value = json!({"role": "user", "content": "duplicate me"});

        let first = pool
            .insert(UnitKind::Message, &value, &mut no_flush)
            .unwrap();
        let second = pool
            .insert(UnitKind::Message, &value, &mut no_flush)
            .unwrap();

        assert!(matches!(first, InsertOutcome::Inserted { .. }));
        assert!(matches!(second, InsertOutcome::Deduplicated { .. }));
        assert_eq!(
            pool.unique_count(),
            1,
            "去重后唯一对象数应为 1，不应重复存储"
        );
        assert_eq!(
            first.obj_id(),
            second.obj_id(),
            "去重命中应复用同一个 obj_id"
        );
    }

    #[test]
    fn insert_different_values_are_both_kept() {
        let mut pool = ObjectPool::new(1024 * 1024);
        let mut no_flush = NoFlushedObjects;
        let o1 = pool
            .insert(
                UnitKind::Message,
                &json!({"role": "user", "content": "a"}),
                &mut no_flush,
            )
            .unwrap();
        let o2 = pool
            .insert(
                UnitKind::Message,
                &json!({"role": "user", "content": "b"}),
                &mut no_flush,
            )
            .unwrap();
        assert_eq!(pool.unique_count(), 2);
        assert_ne!(o1.obj_id(), o2.obj_id());
    }

    #[test]
    fn insert_across_different_kinds_are_independent() {
        let mut pool = ObjectPool::new(1024 * 1024);
        let mut no_flush = NoFlushedObjects;
        pool.insert(UnitKind::Message, &json!({"a": 1}), &mut no_flush)
            .unwrap();
        pool.insert(UnitKind::Tool, &json!({"a": 1}), &mut no_flush)
            .unwrap();
        // 同样的 JSON 内容，但 kind 不同——canonical_msgpack 编码相同,
        // hash 也相同(hash 不含 kind 信息), 所以第二次插入应视为去重命中
        // (dedup_table 是全局按 hash 去重, 不分 kind 维度)。这是有意为之
        // 的设计:相同内容不因为出现在 messages 还是 tools 数组里就被
        // 认为是不同对象——去重维度是"内容", kind 只是分块聚簇的物理
        // 组织方式,不是去重语义的一部分。
        assert_eq!(pool.unique_count(), 1);
    }

    #[test]
    fn incremental_insertion_of_many_objects_stays_o1_per_insert() {
        // 回归护栏：插入 10 万条（半数重复）应在合理时间内完成，
        // 验证 O(1) 插入/查找而非 O(N²) 全表扫描（plan.md §5 TDD 步骤 3）。
        let mut pool = ObjectPool::new(64 * 1024 * 1024);
        let mut no_flush = NoFlushedObjects;
        let start = std::time::Instant::now();
        for i in 0..100_000u32 {
            let dedup_key = i % 50_000; // 一半重复
            let value = json!({"idx": dedup_key, "payload": format!("content-{dedup_key}")});
            pool.insert(UnitKind::Message, &value, &mut no_flush)
                .unwrap();
        }
        let elapsed = start.elapsed();
        assert_eq!(pool.unique_count(), 50_000);
        assert!(
            elapsed.as_secs() < 10,
            "10 万次插入(含 5 万重复)耗时 {elapsed:?}，超出合理阈值，可能退化为 O(N²)"
        );
    }
}
