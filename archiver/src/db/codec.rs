//! HOT/TIER-1 共享的 blob 解压/JSON 解码工具。
//!
//! 镜像 `copilot-api-js` 的 `sqlite/compression.ts`：写入时统一用 zstd，
//! 但历史遗留行可能是 gzip（`compression.ts` 注释里说明的迁移前旧格式），
//! 读取时按 magic bytes 自动分派，不假设单一格式。
//!
//! HOT `history.db` 与 TIER-1 `archive.db`（未 compact 分支）共享同一套
//! `entries_v2`/`entry_stages` schema 与压缩编码，所以本模块被两者共用，
//! 避免 Phase 4 的 `db/tier1.rs` 重复实现同一份解码逻辑（plan.md Phase 4
//! TDD 步骤 3 明确要求「不要重复实现」）。

use serde_json::Value;
use thiserror::Error;

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

/// blob 解压/解码相关的错误。
#[derive(Debug, Error)]
pub enum CodecError {
    #[error("blob 长度不足 {len} 字节，无法识别压缩格式（至少需要 4 字节 magic）")]
    TooShort { len: usize },

    #[error("无法识别的 blob magic: {magic}（既非 gzip 1f8b 也非 zstd 28b52ffd）")]
    UnrecognizedMagic { magic: String },

    #[error("gzip 解压失败: {0}")]
    GzipDecompress(#[source] std::io::Error),

    #[error("zstd 解压失败: {0}")]
    ZstdDecompress(#[source] std::io::Error),

    #[error("解压后的字节不是合法 JSON: {0}")]
    JsonParse(#[from] serde_json::Error),
}

/// 把一个存储 blob（gzip 或 zstd 压缩的 JSON）解压并解析为
/// [`serde_json::Value`]。
///
/// 解压侧使用显式最大输出尺寸守卫，防止损坏/恶意 blob 触发解压炸弹式的
/// 无界内存增长（NFR2/R2；Phase 1 的 fixture 均为几十 KB～几 MB 级，
/// 这里先用一个宽松但有限的上限，Phase 2/4 处理更大 blob 时可按需收紧或
/// 做成可配置项）。
pub fn decompress_json(blob: &[u8]) -> Result<Value, CodecError> {
    let bytes = decompress_raw(blob)?;
    let value = serde_json::from_slice(&bytes)?;
    Ok(value)
}

/// 最大允许解压输出尺寸（未压缩字节）。Phase 1 fixture 场景下的宽松上限，
/// 真正的可配置内存上限见 `config.rs`（Phase 2 起生效）。
const MAX_DECOMPRESSED_BYTES: u64 = 512 * 1024 * 1024;

fn decompress_raw(blob: &[u8]) -> Result<Vec<u8>, CodecError> {
    if blob.len() < 4 {
        return Err(CodecError::TooShort { len: blob.len() });
    }

    if blob[0..2] == GZIP_MAGIC {
        use std::io::Read;
        let mut decoder = flate2::read::GzDecoder::new(blob);
        let mut out = Vec::new();
        decoder
            .by_ref()
            .take(MAX_DECOMPRESSED_BYTES)
            .read_to_end(&mut out)
            .map_err(CodecError::GzipDecompress)?;
        Ok(out)
    } else if blob[0..4] == ZSTD_MAGIC {
        let mut decoder = zstd::stream::Decoder::new(blob).map_err(CodecError::ZstdDecompress)?;
        use std::io::Read;
        let mut out = Vec::new();
        decoder
            .by_ref()
            .take(MAX_DECOMPRESSED_BYTES)
            .read_to_end(&mut out)
            .map_err(CodecError::ZstdDecompress)?;
        Ok(out)
    } else {
        let magic = blob[0..4]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<Vec<_>>()
            .join(" ");
        Err(CodecError::UnrecognizedMagic { magic })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decompress_json_roundtrips_zstd() {
        let value = serde_json::json!({"a": 1, "b": [1, 2, 3]});
        let json_bytes = serde_json::to_vec(&value).unwrap();
        let compressed = zstd::stream::encode_all(&json_bytes[..], 3).unwrap();

        let decoded = decompress_json(&compressed).unwrap();
        assert_eq!(decoded, value);
    }

    #[test]
    fn decompress_json_roundtrips_gzip() {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;

        let value = serde_json::json!({"legacy": true});
        let json_bytes = serde_json::to_vec(&value).unwrap();
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&json_bytes).unwrap();
        let compressed = encoder.finish().unwrap();

        let decoded = decompress_json(&compressed).unwrap();
        assert_eq!(decoded, value);
    }

    #[test]
    fn decompress_json_rejects_too_short_blob() {
        let result = decompress_json(&[0x01, 0x02]);
        assert!(matches!(result, Err(CodecError::TooShort { len: 2 })));
    }

    #[test]
    fn decompress_json_rejects_unrecognized_magic() {
        let result = decompress_json(&[0xde, 0xad, 0xbe, 0xef, 0x00]);
        assert!(matches!(result, Err(CodecError::UnrecognizedMagic { .. })));
    }
}
