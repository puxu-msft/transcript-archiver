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
    #[error(
        "解压后字节数达到或超过安全上限 {limit} 字节，疑似解压炸弹或损坏 block，已中止（不返回残缺数据）"
    )]
    DecompressedTooLarge { limit: u64 },
}

/// zstd 压缩等级。
///
/// **Phase 2 收尾真实数据基准发现的性能缺陷（已修复）**：最初选用 L19
/// （对齐 PoC `analyze.py`/`exp/head2head.py` 的口径，PoC 追求压缩比、
/// 不追求速度），但那两个 PoC 脚本是**离线一次性分析**，跑一次几分钟可以
/// 接受；本 crate 的 `object_block` 是**归档主流程**里频繁触发的落盘单元
/// （默认 8MB 阈值，大 session 会触发几十次 flush），L19 在真实（非高度
/// 重复的合成）数据上实测压缩单个 8MB block 需要 **4.5 秒**，真实
/// 1445-entry session 会触发几十次这样的 flush，直接导致 AC5（单
/// session ≤5 分钟）临界甚至超时。
///
/// 实测对照（真实 442-entry 子集产出的全部 object_block，共约 33MB
/// 唯一对象）：
///
/// | level | 压缩后总字节 | 相对原始压缩比 | 总耗时 |
/// |---|---|---|---|
/// | 9  | 4,378,090 | 7.54× | 0.36s |
/// | 12 | 4,351,264 | 7.58× | 0.73s |
/// | 15 | 4,320,009 | 7.64× | 3.54s |
/// | 19 | 3,945,653 | 8.36× | 11.05s |
///
/// L19 相对 L12 只多拿约 10% 压缩比，却多花 15 倍时间——这笔账在「归档
/// 主流程反复触发压缩」的场景下不划算（PoC 场景是一次性分析，账不一样）。
/// **选定 L12** 作为默认等级：压缩比損失有限（相对 L19 约 4%），耗时
/// 可控（AC5 5 分钟预算下留有充分余量），且明显优于「为了追求 PoC 同款
/// 数字而让真实归档流程 OOM/超时」的反面案例。
///
/// 长期改进方向（非本阶段阻塞项，记录供 Phase 3/5 性能收尾参考）：若
/// 未来需要在压缩比和速度间进一步调优，可考虑按 kind 差异化等级（例如
/// `sse_raw`/`aux` 这类高重复度 kind 用更高等级换更多收益，`message`
/// 这类已经历去重的 kind 用更低等级），或引入多线程压缩（`zstdmt`
/// feature）。当前统一用 L12 是一个简单、可验证、已用真实数据核实过
/// 时间预算的保守选择。
pub const ZSTD_LEVEL: i32 = 12;

pub fn compress_block(bytes: &[u8]) -> Result<Vec<u8>, BlockCodecError> {
    zstd::stream::encode_all(bytes, ZSTD_LEVEL).map_err(BlockCodecError::Compress)
}

pub fn decompress_block(bytes: &[u8]) -> Result<Vec<u8>, BlockCodecError> {
    decompress_block_with_limit(bytes, MAX_BLOCK_DECOMPRESSED_BYTES)
}

/// 供测试注入更小上限，验证「超限显式报错」路径（真实上限 256MB 太大，
/// 单测里构造超限数据不现实）。生产路径统一走 [`decompress_block`]。
fn decompress_block_with_limit(bytes: &[u8], limit: u64) -> Result<Vec<u8>, BlockCodecError> {
    let mut decoder = zstd::stream::Decoder::new(bytes).map_err(BlockCodecError::Decompress)?;
    let mut out = Vec::new();
    // **never-swallow-errors 修复**：此前用 `.take(MAX_BLOCK_DECOMPRESSED_BYTES)`
    // 静默截断——若真实解压内容超过上限，`read_to_end` 不会报错，只会
    // 悄悄返回被截断到上限长度的残缺数据，调用方（`rmp_serde::from_slice`
    // 等）会在残缺字节上继续操作，可能产生错误但看似合理的结果，而不是
    // 一个明确的「内容超限」信号。修复：多读 1 字节（`limit + 1`），若确实
    // 读到了这 1 字节（说明真实内容 > 上限），显式返回
    // `DecompressedTooLarge` 而不是把截断到 limit 字节的数据当作正常结果
    // 返回。
    decoder
        .by_ref()
        .take(limit + 1)
        .read_to_end(&mut out)
        .map_err(BlockCodecError::Decompress)?;
    if out.len() as u64 > limit {
        return Err(BlockCodecError::DecompressedTooLarge { limit });
    }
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

    #[test]
    fn decompress_block_errors_explicitly_when_exceeding_limit_instead_of_truncating() {
        // never-swallow-errors 回归护栏：解压内容超过上限时必须显式报错，
        // 不能静默截断返回残缺数据。
        let original = b"x".repeat(1000);
        let compressed = compress_block(&original).unwrap();
        let result = decompress_block_with_limit(&compressed, 100);
        assert!(
            matches!(
                result,
                Err(BlockCodecError::DecompressedTooLarge { limit: 100 })
            ),
            "超限应显式报错，实际结果: {result:?}"
        );
    }

    #[test]
    fn decompress_block_succeeds_when_within_limit() {
        let original = b"x".repeat(50);
        let compressed = compress_block(&original).unwrap();
        let result = decompress_block_with_limit(&compressed, 100).unwrap();
        assert_eq!(result, original);
    }
}
