//! 通用「按 entry 累积、达阈值分块压缩」的缓冲区，供 `manifest_block`/
//! `sse_block` 复用同一套分块策略（与 `object_block` 同构：msgpack 帧
//! 顺序拼接 → 累积到阈值 → 整体 zstd 压缩落盘）。
//!
//! 与 [`crate::coldunit::blocks::KindBuffer`] 的区别：`KindBuffer` 按内容
//! 哈希去重（同一对象只存一份），本缓冲区**不去重**（每个 entry 的
//! manifest/sse 结构本身就是不同的，不存在「完全相同」的判等需求）——
//! 但因为相邻 entry 的 ref 列表/sse 事件高度重复（DAG 增量特性），zstd
//! 在块内仍能找到大量重复模式并折叠掉，这正是 plan.md §5.1 v2 决策的
//! 依据。
//!
//! 泛型参数 `K` 是调用方自定义的定位键类型（`manifest_block` 用
//! `String`（entry_id），`sse_block` 用 `(String, i64)`（entry_id +
//! attempt_index）），本缓冲区对键的具体类型和语义一无所知，只负责
//! 原样传递。

/// 一个条目（entry 或 entry+attempt）在缓冲区内的定位。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryLocator {
    pub offset: u64,
    pub length: u64,
}

/// 按条目累积 msgpack 帧的缓冲区。
pub struct EntryBlockBuffer<K> {
    buffer: Vec<u8>,
    threshold_bytes: usize,
    /// 本批次内追加过的 `(key, offset, length)`。
    batch_entries: Vec<(K, u64, u64)>,
}

impl<K> EntryBlockBuffer<K> {
    pub fn new(threshold_bytes: usize) -> Self {
        Self {
            buffer: Vec::new(),
            threshold_bytes,
            batch_entries: Vec::new(),
        }
    }

    /// 追加一份已编码的 msgpack 帧，`key` 是该帧的定位键。
    pub fn append(&mut self, key: K, bytes: &[u8]) -> EntryLocator {
        let offset = self.buffer.len() as u64;
        self.buffer.extend_from_slice(bytes);
        let length = bytes.len() as u64;
        self.batch_entries.push((key, offset, length));
        EntryLocator { offset, length }
    }

    pub fn should_flush(&self) -> bool {
        self.buffer.len() >= self.threshold_bytes
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// 取出当前缓冲区全部字节 + 本批次的定位列表，并清空缓冲区。
    pub fn take_buffer(&mut self) -> (Vec<u8>, Vec<(K, u64, u64)>) {
        (
            std::mem::take(&mut self.buffer),
            std::mem::take(&mut self.batch_entries),
        )
    }

    pub fn buffered_len(&self) -> usize {
        self.buffer.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_and_take_buffer_roundtrip() {
        let mut buf: EntryBlockBuffer<String> = EntryBlockBuffer::new(1024);
        let loc1 = buf.append("e1".to_string(), b"hello");
        let loc2 = buf.append("e2".to_string(), b"world!");
        assert_eq!(
            loc1,
            EntryLocator {
                offset: 0,
                length: 5
            }
        );
        assert_eq!(
            loc2,
            EntryLocator {
                offset: 5,
                length: 6
            }
        );

        let (bytes, entries) = buf.take_buffer();
        assert_eq!(bytes, b"helloworld!");
        assert_eq!(
            entries,
            vec![("e1".to_string(), 0, 5), ("e2".to_string(), 5, 6)]
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn should_flush_when_threshold_reached() {
        let mut buf: EntryBlockBuffer<String> = EntryBlockBuffer::new(10);
        assert!(!buf.should_flush());
        buf.append("e1".to_string(), b"12345678901"); // 11 bytes >= 10
        assert!(buf.should_flush());
    }

    #[test]
    fn supports_compound_locator_keys() {
        let mut buf: EntryBlockBuffer<(String, i64)> = EntryBlockBuffer::new(1024);
        buf.append(("e1".to_string(), 0), b"abc");
        buf.append(("e1".to_string(), 1), b"def");
        let (_, entries) = buf.take_buffer();
        assert_eq!(
            entries,
            vec![(("e1".to_string(), 0), 0, 3), (("e1".to_string(), 1), 3, 3),]
        );
    }
}
