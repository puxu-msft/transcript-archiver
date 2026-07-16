//! object pool 分块策略：同型（按 [`crate::model::message::UnitKind`]）
//! 聚簇 + 有界累积缓冲 + zstd 整块压缩落盘。
//!
//! 折中依据（plan.md §5.1，已记录 record-not-adopted）：
//! - **不采用**「全池整体一次性 zstd」（PoC `analyze.py` 的
//!   `units_msgpack_zstd` 做法，压缩比最高）：任何单个对象的读取都要
//!   解压整个池，对 AC6 完整性校验命令和未来 O5 离线浏览工具不友好。
//! - **不采用**「每对象单独 zstd」：小对象（消息体常几 KB）单独压缩会
//!   因为 zstd 帧头开销 + 失去跨对象重复匹配，显著拉低压缩比。
//! - **采用**：同型聚簇（最大化 zstd 窗口内同构命中）+ 有界分块（默认
//!   8MB 未压缩阈值，见 [`crate::coldunit::format::DEFAULT_BLOCK_THRESHOLD_BYTES`]）
//!   ，达到阈值立即落盘压缩、清空缓冲——单 block 内存峰值 = 阈值 + zstd
//!   编码器状态，与 session 总大小无关（NFR2 内存有界的直接体现）。

use std::collections::HashMap;

use crate::dedup::hasher::ContentHash;
use crate::model::message::UnitKind;

/// 一个已落盘对象的定位信息：位于哪个 block、block 内的字节偏移与长度。
///
/// block 内采用「顺序追加 + offset/length 索引」（而非自定义分隔符/前缀
/// 长度 framing）——因为不需要块内再解析定位，避免自定义分隔符转义问题
/// （plan.md §5.1 已定）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockLocator {
    pub block_id: i64,
    pub offset: u64,
    pub length: u64,
}

/// 单个 kind 的累积缓冲区：在被写入 zstd 落盘前，暂存该 kind 已抽取但
/// 尚未 flush 的对象的 canonical msgpack 字节（顺序追加）。
///
/// **同批次未 flush 对象的完整字节比对性能路径**（plan.md §5 minor
/// 修复）：sha256 桶命中时需要完整字节比对判等；若旧对象已经 flush 进某
/// `object_block`，比对需要解压那一整块——在高重复度 session（心跳/
/// keepalive 帧）下会造成同一块反复解压。缓解方式是：本缓冲区本身就是
///「当前未 flush 的累积区」，天然保留着一份**未压缩**镜像，同批次内的
/// 字节比对直接切片读取缓冲区即可，不需要解压任何东西；只有当命中对象
/// 已经被之前的 flush 落盘（不在当前缓冲区）时，才需要走
/// [`super::reader`] 的解压路径。
pub struct KindBuffer {
    kind: UnitKind,
    /// 累积的原始字节（多个对象顺序拼接）。
    buffer: Vec<u8>,
    /// 阈值：`buffer.len()` 达到或超过该值时应该 flush。
    threshold_bytes: usize,
    /// 本批次（当前累积缓冲区）内追加过的对象哈希，按追加顺序保存。
    ///
    /// **性能修复**（Phase 2 收尾真实数据基准发现的 O(N²) 根因）：flush
    /// 时需要知道「这批缓冲区里有哪些对象」才能写 `object_index`。最初
    /// 实现是让调用方（`coldunit::writer::flush_kind`）反查
    /// `DedupTable::iter()` 全表扫描再按 kind 过滤——这个全表扫描的代价
    /// 是「当前整个 session 已插入的全部唯一对象数」，而 flush 会随着
    /// 数据增长反复发生，导致总体退化为 O(唯一对象数²)。实测在真实
    /// 1445-entry session 上，写到 700~900 条 entry 时单批次耗时已涨到
    /// 数十秒——这不是去重/哈希本身慢（已用独立 profiling 验证哈希+
    /// canonical 化对 70 万个 unit 仅耗时约 2 秒），而是这个全表扫描的
    /// 累积效应。修复：本缓冲区自己按追加顺序记录「这批次内出现过的
    /// 哈希」，flush 时直接消费这个列表（O(本批次对象数)，与 session
    /// 总大小无关），不再依赖 `DedupTable` 的全表遍历。
    batch_hashes: Vec<(ContentHash, u64, u64)>,
}

impl KindBuffer {
    pub fn new(kind: UnitKind, threshold_bytes: usize) -> Self {
        Self {
            kind,
            buffer: Vec::new(),
            threshold_bytes,
            batch_hashes: Vec::new(),
        }
    }

    pub fn kind(&self) -> UnitKind {
        self.kind
    }

    /// 追加一个对象的字节，返回它在缓冲区内的 `(offset, length)`（尚未
    /// 落盘，block_id 由调用方在真正 flush 时才知道）。`hash` 由调用方
    /// 提供（去重表已经算过一次，这里只是顺带记一笔，不重复计算）。
    pub fn append(&mut self, hash: ContentHash, bytes: &[u8]) -> (u64, u64) {
        let offset = self.buffer.len() as u64;
        self.buffer.extend_from_slice(bytes);
        let length = bytes.len() as u64;
        self.batch_hashes.push((hash, offset, length));
        (offset, length)
    }

    /// 是否已达到 flush 阈值。
    pub fn should_flush(&self) -> bool {
        self.buffer.len() >= self.threshold_bytes
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// 供「同批次内字节比对」使用：按 offset/length 切片读取当前缓冲区
    /// （尚未 flush）里的某个对象字节，不涉及任何解压。
    pub fn slice(&self, offset: u64, length: u64) -> &[u8] {
        let start = offset as usize;
        let end = start + length as usize;
        &self.buffer[start..end]
    }

    /// 取出当前缓冲区全部字节 + 本批次的哈希定位列表（用于 flush 落盘），
    /// 并清空缓冲区。
    pub fn take_buffer(&mut self) -> (Vec<u8>, Vec<(ContentHash, u64, u64)>) {
        (
            std::mem::take(&mut self.buffer),
            std::mem::take(&mut self.batch_hashes),
        )
    }

    pub fn buffered_len(&self) -> usize {
        self.buffer.len()
    }
}

/// 按 kind 管理多个 [`KindBuffer`] 的集合，供 `coldunit::writer` 统一调度。
pub struct BlockBuffers {
    buffers: HashMap<UnitKind, KindBuffer>,
    threshold_bytes: usize,
}

impl BlockBuffers {
    pub fn new(threshold_bytes: usize) -> Self {
        Self {
            buffers: HashMap::new(),
            threshold_bytes,
        }
    }

    pub fn buffer_mut(&mut self, kind: UnitKind) -> &mut KindBuffer {
        self.buffers
            .entry(kind)
            .or_insert_with(|| KindBuffer::new(kind, self.threshold_bytes))
    }

    /// 列出当前已达到 flush 阈值的 kind（供调用方决定 flush 顺序）。
    pub fn kinds_ready_to_flush(&self) -> Vec<UnitKind> {
        self.buffers
            .iter()
            .filter(|(_, buf)| buf.should_flush())
            .map(|(k, _)| *k)
            .collect()
    }

    /// 列出全部非空 kind（供收尾时 flush 剩余缓冲）。
    pub fn kinds_non_empty(&self) -> Vec<UnitKind> {
        self.buffers
            .iter()
            .filter(|(_, buf)| !buf.is_empty())
            .map(|(k, _)| *k)
            .collect()
    }
}

/// 追踪已写入（含尚未 flush）对象的定位：`hash -> (obj_id, 定位信息)`。
///
/// 区分两种状态：
/// - 已 flush（落盘）：[`ObjectLocation::Flushed`]，指向真实的
///   `object_block`。
/// - 未 flush（仍在某个 [`KindBuffer`] 里）：[`ObjectLocation::Buffered`]，
///   记录 kind + 缓冲区内 offset/length，供同批次字节比对直接切片读取。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectLocation {
    Flushed(BlockLocator),
    Buffered {
        kind: UnitKind,
        offset: u64,
        length: u64,
    },
}

/// object pool 的去重表：`hash -> (obj_id, ObjectLocation)`。
///
/// **v2 新增 `obj_id` 整数代理键**（plan.md §5.1 v2 决策 a）：每个唯一
/// 对象在首次插入时分配一个从 1 开始自增的整数 id，`manifest_block`/
/// `sse_block` 内的引用列表一律用这个 4-8 字节整数而不是 32 字节原始
/// hash——定长小整数比变长哈希更利于 zstd 在块内识别重复模式，也直接
/// 缩小了引用本身的体积。
///
/// 只存定位元数据（哈希 32 字节 + obj_id 8 字节 + 定位信息几十字节），
/// 不常驻已压缩或未压缩的完整对象内容（那些数据落在 [`KindBuffer`] 的
/// 缓冲区或已落盘的 `object_block` 里）——因此这张表本身的内存占用 ≈
/// 唯一对象数 × 定长元数据，PoC 实测唯一对象数千级，元数据几十字节，
/// 内存量级可忽略（NFR2）。用 `HashMap` 实现 O(1) 插入/查找，避免
/// O(N²) 退化。
pub struct DedupTable {
    locations: HashMap<ContentHash, (i64, ObjectLocation)>,
    next_obj_id: i64,
}

impl DedupTable {
    pub fn new() -> Self {
        Self {
            locations: HashMap::new(),
            next_obj_id: 1,
        }
    }

    pub fn get(&self, hash: &ContentHash) -> Option<(i64, ObjectLocation)> {
        self.locations.get(hash).copied()
    }

    /// 插入一个此前未出现过的哈希，分配新的 `obj_id` 并返回。
    pub fn insert_new(&mut self, hash: ContentHash, location: ObjectLocation) -> i64 {
        let obj_id = self.next_obj_id;
        self.next_obj_id += 1;
        self.locations.insert(hash, (obj_id, location));
        obj_id
    }

    /// 把某个哈希的定位从「缓冲区内」更新为「已 flush」（block flush 完成
    /// 后调用），`obj_id` 保持不变。
    pub fn mark_flushed(&mut self, hash: &ContentHash, locator: BlockLocator) {
        if let Some((obj_id, _)) = self.locations.get(hash) {
            let obj_id = *obj_id;
            self.locations
                .insert(*hash, (obj_id, ObjectLocation::Flushed(locator)));
        }
    }

    pub fn len(&self) -> usize {
        self.locations.len()
    }

    pub fn is_empty(&self) -> bool {
        self.locations.is_empty()
    }

    /// 遍历全部 `(hash, obj_id, location)`——供 `coldunit::writer` 在收尾
    /// 阶段 flush 剩余缓冲区、以及生成 `object_index` 落盘记录时使用。
    pub fn iter(&self) -> impl Iterator<Item = (&ContentHash, &(i64, ObjectLocation))> {
        self.locations.iter()
    }
}

impl Default for DedupTable {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_buffer_append_and_slice_roundtrip() {
        let mut buf = KindBuffer::new(UnitKind::Message, 1024);
        let (off1, len1) = buf.append([1u8; 32], b"hello");
        let (off2, len2) = buf.append([2u8; 32], b"world!");
        assert_eq!(off1, 0);
        assert_eq!(len1, 5);
        assert_eq!(off2, 5);
        assert_eq!(len2, 6);
        assert_eq!(buf.slice(off1, len1), b"hello");
        assert_eq!(buf.slice(off2, len2), b"world!");
    }

    #[test]
    fn kind_buffer_should_flush_when_threshold_reached() {
        let mut buf = KindBuffer::new(UnitKind::Tool, 10);
        assert!(!buf.should_flush());
        buf.append([1u8; 32], b"12345");
        assert!(!buf.should_flush());
        buf.append([2u8; 32], b"678901");
        assert!(buf.should_flush());
    }

    #[test]
    fn kind_buffer_take_buffer_clears_and_returns_bytes_and_hashes() {
        let mut buf = KindBuffer::new(UnitKind::Message, 1024);
        let hash = [7u8; 32];
        buf.append(hash, b"abc");
        let (taken, batch_hashes) = buf.take_buffer();
        assert_eq!(taken, b"abc");
        assert_eq!(batch_hashes, vec![(hash, 0u64, 3u64)]);
        assert!(buf.is_empty());
    }

    #[test]
    fn block_buffers_tracks_multiple_kinds_independently() {
        let mut buffers = BlockBuffers::new(10);
        buffers
            .buffer_mut(UnitKind::Message)
            .append([1u8; 32], b"12345678901"); // 11 bytes >= 10
        buffers.buffer_mut(UnitKind::Tool).append([2u8; 32], b"abc"); // 3 bytes < 10

        let ready = buffers.kinds_ready_to_flush();
        assert_eq!(ready, vec![UnitKind::Message]);

        let non_empty = buffers.kinds_non_empty();
        assert_eq!(non_empty.len(), 2);
    }

    #[test]
    fn dedup_table_insert_and_get() {
        let mut table = DedupTable::new();
        let hash: ContentHash = [1u8; 32];
        let obj_id = table.insert_new(
            hash,
            ObjectLocation::Buffered {
                kind: UnitKind::Message,
                offset: 0,
                length: 10,
            },
        );
        assert_eq!(obj_id, 1);
        assert_eq!(table.len(), 1);
        let (got_id, location) = table.get(&hash).unwrap();
        assert_eq!(got_id, 1);
        assert!(matches!(location, ObjectLocation::Buffered { .. }));

        table.mark_flushed(
            &hash,
            BlockLocator {
                block_id: 1,
                offset: 0,
                length: 10,
            },
        );
        let (got_id_after, location_after) = table.get(&hash).unwrap();
        assert_eq!(got_id_after, 1, "mark_flushed 不应改变 obj_id");
        assert!(matches!(location_after, ObjectLocation::Flushed(_)));
    }

    #[test]
    fn dedup_table_assigns_incrementing_obj_ids() {
        let mut table = DedupTable::new();
        let id1 = table.insert_new(
            [1u8; 32],
            ObjectLocation::Buffered {
                kind: UnitKind::Message,
                offset: 0,
                length: 1,
            },
        );
        let id2 = table.insert_new(
            [2u8; 32],
            ObjectLocation::Buffered {
                kind: UnitKind::Message,
                offset: 1,
                length: 1,
            },
        );
        assert_eq!(id1, 1);
        assert_eq!(id2, 2);
    }
}
