//! 冷单元 object_block 的原始字节压缩/解压（zstd，非 JSON——block 内是
//! 多个对象的 msgpack 字节顺序拼接，不是单一 JSON 文档）。
//!
//! 解压侧用显式最大输出尺寸守卫，防止损坏/恶意 block 触发无界内存增长
//! （NFR2/R2，与 `crate::db::codec` 的 JSON 解压同一思路）。

use std::io::Read;
use thiserror::Error;

/// object_block 解压后的最大允许尺寸。block 本身受累积阈值控制（默认
/// 8MB 未压缩），这里的上限留出充分余量（同时防御「阈值被误配置为极大值」
/// 或「block 文件被篡改」的场景）。
const MAX_BLOCK_DECOMPRESSED_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum BlockCodecError {
    #[error("zstd 压缩失败: {0}")]
    Compress(#[source] std::io::Error),
    #[error("zstd 解压失败: {0}")]
    Decompress(#[source] std::io::Error),
}

/// zstd 压缩等级。选用 L19（PoC `analyze.py`/`exp/head2head.py` 同一口径，
/// 离线批处理不追求压缩速度，追求压缩比）。
pub const ZSTD_LEVEL: i32 = 19;

pub fn compress_block(bytes: &[u8]) -> Result<Vec<u8>, BlockCodecError> {
    zstd::stream::encode_all(bytes, ZSTD_LEVEL).map_err(BlockCodecError::Compress)
}

pub fn decompress_block(bytes: &[u8]) -> Result<Vec<u8>, BlockCodecError> {
    let mut decoder = zstd::stream::Decoder::new(bytes).map_err(BlockCodecError::Decompress)?;
    let mut out = Vec::new();
    decoder
        .by_ref()
        .take(MAX_BLOCK_DECOMPRESSED_BYTES)
        .read_to_end(&mut out)
        .map_err(BlockCodecError::Decompress)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compress_decompress_roundtrip() {
        let original = b"hello world, this is a test payload".repeat(100);
        let compressed = compress_block(&original).unwrap();
        let decompressed = decompress_block(&compressed).unwrap();
        assert_eq!(decompressed, original);
    }
}
