//! TIER-1/TIER-2 共用的列式 seal 读适配层。
//!
//! 镜像上游 `copilot-api-js` 的 `tier2-archive.ts::readSealedEntry` →
//! `readV1Entry`/`readV2Entry` 分派，但**不是同一份解码逻辑**（plan.md
//! §0 已明确：v1=100-entry chunk、v2=列式稀疏列，两者格式差异必须各自
//! 实现）。
//!
//! ## 现网实测发现的格式变体（Phase 0/Phase 4 实测，务必知悉）
//!
//! - **v1「chunk」表**（`sealed_chunk`）：上游 TS 代码里定义、但**现网
//!   无真实实例**（Phase 0 已确认：`archive-0001..0007.db` 这批老命名
//!   文件，表结构实际是 `sealed_meta`+`sealed_column`，与 v2 相同，只是
//!   `sealed_column` 表的列集合是 `(name, blob)` 两列——**没有独立的
//!   `idx` 列**，`idx` 与 `vals` 一起内嵌在解压后的 JSON 里
//!   （`{"idx":[...],"vals":[...]}`），且 `sealed_meta.v` 里的
//!   `windowLog=27`（而非当前 TS 代码用的 24）。这是当前 TS 代码库早期
//!   版本的列式格式，与「上游注释里提到的 v1 100-entry JSON chunk」是
//!   两个不同的历史遗留概念——真正的 `sealed_chunk` 100-entry 分块格式
//!   现网确实没有样本，本模块对它的支持只能靠人工合成 fixture 覆盖
//!   （`seal_reader_v1_test`）。
//! - **v2「column-with-idx」表**（`sealed_column(name, idx, blob)`）：
//!   现网 `archive-t2-*.db` 三个文件用的格式，与当前 TS 代码
//!   `readV2Entry` 完全一致（`idx` 独立列 + `blob` 是 NDJSON 流 zstd 压缩）。
//! - **本模块把这两种「列式」变体都当作 v2 家族处理**（区别只是 `idx`
//!   是嵌在 blob JSON 里还是独立列），并按 `sealed_column` 的列集合
//!   （`PRAGMA table_info`）自动探测走哪条解码路径；同时保留对上游
//!   TS 代码里定义的 `sealed_chunk`（100-entry JSON 数组分块）表的支持，
//!   因为该表结构确实存在于上游代码库定义中，只是现网未产出实例——
//!   FR7/AC7 要求「能读取…v1/v2 双格式」，不能因为现网暂无样本就不实现。
//!
//! ## 内存有界（major 修复，plan.md §7 明确要求）
//!
//! 上游 `readV2Entry` 用 `zstdDecompressSync` **一次性把整列解压进一个
//! Buffer**（只是解压后只 `JSON.parse` 目标行的切片，不是流式）。当前
//! 真实 seal 文件最大仅 ~21MB，风险小；但 `history.db` 已 16GB，不能
//! 排除未来某 session 的 seal 列长到 GB 级。本模块**做真正的流式改进**：
//! 用 `zstd::stream::Decoder` 增量读取（`Read` trait 分块 `read()`），
//! 边解压边扫 NDJSON 行边界（`\n`），定位到目标行即提前 `break`，不缓冲
//! 整列。峰值内存 ≈ 一个固定读取缓冲区 + 目标行本身的字节（与列的总
//! 大小无关，除非目标行恰好是最后一行），而不是"先攒够整列所有字节"。
//! 见 `stream_ndjson_line_at`。
//!
//! `Embedded` 布局（`archive-000N.db` 历史子变体：`idx`/`vals` 内嵌在
//! 一次性 JSON 对象里，不是 NDJSON）无法做行级流式定位，但仍有显式尺寸
//! 上限守卫防解压炸弹（现网该子变体样本较小，几十 KB～几 MB 级）。

use std::io::Read;

use rusqlite::{Connection, OptionalExtension};
use serde_json::{Map, Value};
use thiserror::Error;

use crate::memory_pressure::{MemoryPressureConfig, MemoryPressureError, MemoryPressureMonitor};
use crate::model::{Entry, StagePayload};

/// seal 读适配层相关的错误。
#[derive(Debug, Error)]
pub enum SealReadError {
    #[error("sqlite 查询失败: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("既非 v1（sealed_chunk）也非 v2（sealed_column）格式：{path}")]
    UnrecognizedFormat { path: String },

    #[error("内存压力守卫中止 seal 读取: {0}")]
    MemoryPressure(#[from] MemoryPressureError),

    #[error("sealed_meta 缺少 'meta' 键或内容不是合法 JSON（path={path}）: {source}")]
    MetaParse {
        path: String,
        #[source]
        source: serde_json::Error,
    },

    #[error("indexInSession={index_in_session} 超出 seal 单元范围（count={count}，path={path}）")]
    IndexOutOfRange {
        index_in_session: usize,
        count: usize,
        path: String,
    },

    #[error("v1 chunk 读取需要 session_id，但未提供（path={path}）")]
    V1MissingSessionId { path: String },

    #[error("zstd 解压失败（column={column}）: {source}")]
    ZstdDecompress {
        column: String,
        #[source]
        source: std::io::Error,
    },

    #[error("解压后的 NDJSON 内容不是合法 JSON（column={column}, line={line}）: {source}")]
    NdjsonParse {
        column: String,
        line: usize,
        #[source]
        source: serde_json::Error,
    },

    #[error("v1 chunk blob 解压/解析失败: {0}")]
    ChunkParse(#[source] serde_json::Error),

    #[error(
        "解压后字节数达到或超过安全上限 {limit} 字节（column={column}），疑似解压炸弹或损坏 blob，已中止"
    )]
    DecompressedTooLarge { column: String, limit: u64 },
}

/// 单次 NDJSON 行定位/整列解压的最大扫描字节数（防御解压炸弹/损坏数据）。
///
/// **Phase 4 实测修正**：最初按"真实 seal 文件（压缩后）≤21MB"估算定了
/// 1GB 上限，但实测发现——真实 `archive-t2-7a99eb70-*.db` 的 `attempts`
/// 列压缩后仅 8.75MB，**解压后却达 2.9GB**（LDM windowLog=24 下高度
/// 重复的 attempts 结构折叠比可以到 330×），触发了这条本意是"防御"的
/// 上限，误伤了合法真实数据——这正是 R2/NFR2 文档反复强调的教训：
/// **压缩后文件大小不能作为解压后内存占用的可靠估计**。改为 8GB
/// （在真实最坏值 2.9GB 基础上留出安全余量，同时仍能拦截真正失控的
/// 解压炸弹/损坏数据）。
const MAX_COLUMN_SCAN_BYTES: u64 = 8 * 1024 * 1024 * 1024; // 8GB

/// 探测一个 seal 文件走 v1（`sealed_chunk`）还是 v2 家族（`sealed_column`）
/// 读取路径。镜像上游 `hasTable` 判断。
fn has_table(conn: &Connection, name: &str) -> Result<bool, rusqlite::Error> {
    conn.query_row(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1",
        [name],
        |_row| Ok(()),
    )
    .optional()
    .map(|opt| opt.is_some())
}

/// v2 家族 `sealed_meta.v` 的元数据结构（现网两种子变体共享同一个 JSON
/// 形状：`format`/`count`/`windowLog`/`columns`/`entryIds`，字段名是
/// 上游 TS 产出的 camelCase，需要 `rename` 对齐）。
#[derive(Debug, Clone, serde::Deserialize)]
struct SealedMeta {
    #[allow(dead_code)]
    format: i64,
    count: usize,
    #[allow(dead_code)]
    #[serde(rename = "windowLog", default)]
    window_log: Option<i64>,
    columns: Vec<String>,
    #[serde(rename = "entryIds", default)]
    entry_ids: Vec<String>,
}

/// 是否是 `sealed_column` 表里独立的 `idx` 列格式（现网 `archive-t2-*.db`
/// 用这种；`archive-000N.db` 没有独立 `idx` 列，`idx` 内嵌在 blob 解压后
/// 的 JSON 里）。
fn sealed_column_has_idx_column(conn: &Connection) -> Result<bool, rusqlite::Error> {
    let mut stmt = conn.prepare("PRAGMA table_info(sealed_column)")?;
    let cols: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(cols.iter().any(|c| c == "idx"))
}

/// 读取 v2 家族的 `sealed_meta`。
fn read_sealed_meta(conn: &Connection, path: &str) -> Result<SealedMeta, SealReadError> {
    let raw: String = conn.query_row("SELECT v FROM sealed_meta WHERE k='meta'", [], |row| {
        row.get(0)
    })?;
    serde_json::from_str(&raw).map_err(|source| SealReadError::MetaParse {
        path: path.to_string(),
        source,
    })
}

/// 一列的解码布局：`idx` 是独立列，还是内嵌在解压后 blob 的 JSON 里。
enum ColumnLayout {
    /// 独立 `idx` 列（现网 `archive-t2-*.db`）：`idx` 已知（sqlite 行读出
    /// 未压缩的 JSON 数组），`blob` 是纯 NDJSON 值流（每行一个 `vals[k]`）。
    SeparateIdx { idx: Vec<i64> },
    /// `idx`/`vals` 内嵌在 blob 解压后的单个 JSON 对象里（现网
    /// `archive-000N.db`）：blob **不是** NDJSON 流，而是一次性
    /// `{"idx":[...],"vals":[...]}` 完整 JSON——这种历史子变体的列内容
    /// 本身较小（现网样本几十 KB～几 MB 级），本模块直接整体解析（无法
    /// 做行级流式定位，因为值不是按行分隔的 NDJSON，而是数组元素），但
    /// 仍然通过显式尺寸上限守卫防止解压炸弹（`decompress_embedded_column`）。
    Embedded,
}

/// 读取某一列（按列名）的布局 + 原始 zstd 字节。
fn read_column_raw(
    conn: &Connection,
    column_name: &str,
    has_idx_col: bool,
) -> Result<Option<(ColumnLayout, Vec<u8>)>, SealReadError> {
    if has_idx_col {
        let row: Option<(Vec<u8>, Vec<u8>)> = conn
            .query_row(
                "SELECT idx, blob FROM sealed_column WHERE name = ?1",
                [column_name],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((idx_bytes, blob)) = row else {
            return Ok(None);
        };
        let idx: Vec<i64> = serde_json::from_slice(&idx_bytes).unwrap_or_default();
        Ok(Some((ColumnLayout::SeparateIdx { idx }, blob)))
    } else {
        let blob: Option<Vec<u8>> = conn
            .query_row(
                "SELECT blob FROM sealed_column WHERE name = ?1",
                [column_name],
                |row| row.get(0),
            )
            .optional()?;
        Ok(blob.map(|b| (ColumnLayout::Embedded, b)))
    }
}

/// 用 `zstd::stream::Decoder` **流式**解压 `compressed`，边解压边扫
/// NDJSON 行边界（`\n`），一旦找到 `target_line`（0-based）立即返回该行
/// 的 JSON 值，不缓冲整列（NFR2/R2，模块文档已详述这是相对上游 TS 的
/// 真正流式改进）。
///
/// **性能说明**：用 `memchr::memchr_iter` 批量查找换行符（而非逐字节
/// `for` 循环 + 逐字节 `push`），单块内多处换行时一次扫描找全，
/// debug build（无优化）下比逐字节循环快一个数量级——真实大列（数十~
/// 数百 MB 解压后）在 debug build 下跑单测的时间从"数分钟以上"降到
/// 秒级（release build 下逐字节循环本身也能被编译器向量化到可接受
/// 速度，但 debug build 必须显式用批量扫描 API）。
fn stream_ndjson_line_at(
    compressed: &[u8],
    target_line: usize,
    column_name: &str,
) -> Result<Option<Value>, SealReadError> {
    let mut decoder =
        zstd::stream::Decoder::new(compressed).map_err(|source| SealReadError::ZstdDecompress {
            column: column_name.to_string(),
            source,
        })?;

    const READ_CHUNK: usize = 1024 * 1024;
    let mut buf = vec![0u8; READ_CHUNK];
    let mut current_line = 0usize;
    let mut line_buf: Vec<u8> = Vec::new();
    let mut total_scanned: u64 = 0;

    loop {
        let n = decoder
            .read(&mut buf)
            .map_err(|source| SealReadError::ZstdDecompress {
                column: column_name.to_string(),
                source,
            })?;
        if n == 0 {
            break;
        }
        total_scanned += n as u64;
        if total_scanned > MAX_COLUMN_SCAN_BYTES {
            return Err(SealReadError::DecompressedTooLarge {
                column: column_name.to_string(),
                limit: MAX_COLUMN_SCAN_BYTES,
            });
        }
        let chunk = &buf[..n];
        let mut start = 0usize;
        for nl_pos in memchr::memchr_iter(b'\n', chunk) {
            line_buf.extend_from_slice(&chunk[start..nl_pos]);
            if current_line == target_line {
                let value: Value = serde_json::from_slice(&line_buf).map_err(|source| {
                    SealReadError::NdjsonParse {
                        column: column_name.to_string(),
                        line: target_line,
                        source,
                    }
                })?;
                return Ok(Some(value));
            }
            current_line += 1;
            line_buf.clear();
            start = nl_pos + 1;
        }
        line_buf.extend_from_slice(&chunk[start..]);
    }

    // 最后一行可能没有结尾换行符（防御性处理，虽然上游写入总是每行加
    // `\n`，但读取路径不应该假设这一点）。
    if !line_buf.is_empty() && current_line == target_line {
        let value: Value =
            serde_json::from_slice(&line_buf).map_err(|source| SealReadError::NdjsonParse {
                column: column_name.to_string(),
                line: target_line,
                source,
            })?;
        return Ok(Some(value));
    }

    Ok(None)
}

/// 批量版 [`stream_ndjson_line_at`]：一次解压整列（仍受
/// `MAX_COLUMN_SCAN_BYTES` 上限保护），把全部 NDJSON 行解析成
/// `Vec<Value>` 返回，供 [`read_all_v2_entries_json`] 一次性构建整个
/// session 的全部 entry 时复用——**避免对同一列重复解压 N 次**（单
/// entry 读取用 `stream_ndjson_line_at` 提前 `break`，但批量读取全部
/// entry 时每行都要用到，提前 break 没有意义，此时"整列只解压一次、
/// 按行分发给各 entry"才是正确的内存/时间权衡；仍然保持流式扫描
/// 边界、不整体缓冲成一个大字符串再切分，只是不提前退出）。同样用
/// `memchr` 批量查找换行符（性能说明见 [`stream_ndjson_line_at`]）。
fn stream_ndjson_all_lines(
    compressed: &[u8],
    column_name: &str,
) -> Result<Vec<Value>, SealReadError> {
    let mut decoder =
        zstd::stream::Decoder::new(compressed).map_err(|source| SealReadError::ZstdDecompress {
            column: column_name.to_string(),
            source,
        })?;

    const READ_CHUNK: usize = 1024 * 1024;
    let mut buf = vec![0u8; READ_CHUNK];
    let mut line_buf: Vec<u8> = Vec::new();
    let mut total_scanned: u64 = 0;
    let mut lines = Vec::new();

    loop {
        let n = decoder
            .read(&mut buf)
            .map_err(|source| SealReadError::ZstdDecompress {
                column: column_name.to_string(),
                source,
            })?;
        if n == 0 {
            break;
        }
        total_scanned += n as u64;
        if total_scanned > MAX_COLUMN_SCAN_BYTES {
            return Err(SealReadError::DecompressedTooLarge {
                column: column_name.to_string(),
                limit: MAX_COLUMN_SCAN_BYTES,
            });
        }
        let chunk = &buf[..n];
        let mut start = 0usize;
        for nl_pos in memchr::memchr_iter(b'\n', chunk) {
            line_buf.extend_from_slice(&chunk[start..nl_pos]);
            let value: Value =
                serde_json::from_slice(&line_buf).map_err(|source| SealReadError::NdjsonParse {
                    column: column_name.to_string(),
                    line: lines.len(),
                    source,
                })?;
            lines.push(value);
            line_buf.clear();
            start = nl_pos + 1;
        }
        line_buf.extend_from_slice(&chunk[start..]);
    }
    if !line_buf.is_empty() {
        let value: Value =
            serde_json::from_slice(&line_buf).map_err(|source| SealReadError::NdjsonParse {
                column: column_name.to_string(),
                line: lines.len(),
                source,
            })?;
        lines.push(value);
    }

    Ok(lines)
}

/// 整体解压 + 解析 `Embedded` 布局的 `{"idx":[...],"vals":[...]}` 列
/// （无法行级流式定位，因为不是 NDJSON；显式尺寸上限守卫防解压炸弹）。
fn decompress_embedded_column(
    compressed: &[u8],
    column_name: &str,
) -> Result<(Vec<i64>, Vec<Value>), SealReadError> {
    let mut decoder =
        zstd::stream::Decoder::new(compressed).map_err(|source| SealReadError::ZstdDecompress {
            column: column_name.to_string(),
            source,
        })?;
    let mut out = Vec::new();
    decoder
        .by_ref()
        .take(MAX_COLUMN_SCAN_BYTES + 1)
        .read_to_end(&mut out)
        .map_err(|source| SealReadError::ZstdDecompress {
            column: column_name.to_string(),
            source,
        })?;
    if out.len() as u64 > MAX_COLUMN_SCAN_BYTES {
        return Err(SealReadError::DecompressedTooLarge {
            column: column_name.to_string(),
            limit: MAX_COLUMN_SCAN_BYTES,
        });
    }
    #[derive(serde::Deserialize)]
    struct Embedded {
        idx: Vec<i64>,
        vals: Vec<Value>,
    }
    let embedded: Embedded = serde_json::from_slice(&out).map_err(SealReadError::ChunkParse)?;
    Ok((embedded.idx, embedded.vals))
}

/// 解析 `sealed_meta.columns` 里的一个列键为路径数组。
///
/// **现网实测发现的两种子变体（Phase 4）**：
/// - 真正的 v2 列（`archive-t2-*.db`）：`JSON.stringify(pathArray)`，如
///   `["clientRequest","messages"]`——是一个合法 JSON 数组字符串。
/// - `archive-000N.db` 历史子变体（`Embedded` 布局）：列键是**裸字段名**
///   （如 `"id"`、`"clientRequest"`，不是 JSON 数组），对应单段路径
///   `["id"]`/`["clientRequest"]`。这批文件的 `sealed_column` 名字本身
///   就等于最终路径的唯一一段。
///
/// 解析策略：先尝试当 JSON 数组解析（v2 真实格式）；失败则退化为「整个
/// 字符串就是唯一一段路径」（Embedded 子变体）。两种情形都不应该产生
/// 空路径（空路径会被调用方直接跳过，等价于"该列无意义，安全忽略"）。
fn parse_column_key(column_key: &str) -> Vec<String> {
    if let Ok(path_arr) = serde_json::from_str::<Vec<String>>(column_key) {
        return path_arr;
    }
    vec![column_key.to_string()]
}

/// 设置 JSON 路径值（镜像上游 `setPath`），路径为空时是 no-op。
fn set_path(root: &mut Map<String, Value>, path: &[String], value: Value) {
    if path.is_empty() {
        return;
    }
    let mut node = root;
    for key in &path[..path.len() - 1] {
        let entry = node
            .entry(key.clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(Map::new());
        }
        node = entry.as_object_mut().expect("刚确保过是 object");
    }
    node.insert(path[path.len() - 1].clone(), value);
}

/// v2 家族列式读取：从一个 seal 文件重建 `indexInSession` 处的完整
/// `HistoryEntry`（以顶层 JSON object 表示，未解析成内部 `Entry` 模型——
/// 那一步在 [`seal_entry_json_to_model`] 里做，与 v1 共享同一个转换
/// 函数）。
fn read_v2_entry_json(
    conn: &Connection,
    path: &str,
    index_in_session: usize,
) -> Result<Option<Value>, SealReadError> {
    let meta = read_sealed_meta(conn, path)?;
    if index_in_session >= meta.count {
        return Err(SealReadError::IndexOutOfRange {
            index_in_session,
            count: meta.count,
            path: path.to_string(),
        });
    }
    let has_idx_col = sealed_column_has_idx_column(conn)?;

    let mut out = Map::new();
    for column_key in &meta.columns {
        // column_key 通常是 JSON.stringify(pathArray)（如
        // `["clientRequest","messages"]`），但 `archive-000N.db` 历史
        // 子变体用裸字段名（见 `parse_column_key` 文档）。
        let path_arr = parse_column_key(column_key);
        if path_arr.is_empty() {
            continue;
        }
        let Some((layout, raw)) = read_column_raw(conn, column_key, has_idx_col)? else {
            continue;
        };
        match layout {
            ColumnLayout::SeparateIdx { idx } => {
                // 该列是否含有 indexInSession 这一行？稀疏列：idx[pos] == index_in_session。
                let Some(pos) = idx.iter().position(|&i| i as usize == index_in_session) else {
                    continue;
                };
                if let Some(value) = stream_ndjson_line_at(&raw, pos, column_key)? {
                    set_path(&mut out, &path_arr, value);
                }
            }
            ColumnLayout::Embedded => {
                let (idx, vals) = decompress_embedded_column(&raw, column_key)?;
                let Some(pos) = idx.iter().position(|&i| i as usize == index_in_session) else {
                    continue;
                };
                if let Some(value) = vals.into_iter().nth(pos) {
                    set_path(&mut out, &path_arr, value);
                }
            }
        }
    }

    Ok(Some(Value::Object(out)))
}

/// 批量版 [`read_v2_entry_json`]：一次性重建整个 seal 单元的**全部**
/// entry（顶层 JSON object 列表，与 `meta.entry_ids` 顺序一致）。
///
/// **性能关键（Phase 4 实测发现并修复）**：单 entry 读取路径
/// （[`read_v2_entry_json`]）对每一列都独立解压一次——用于"只要某一个
/// entry"的场景很合适（提前 break，未命中目标行时不必解压到底）。但若
/// 直接在循环里对每个 `index_in_session` 都调一次
/// `read_v2_entry_json`，就会把**每一列重复解压 entry 数次**（真实
/// 1381-entry session 的 `attempts` 列压缩后 9MB，重复解压 1381 次会
/// 让测试/吸收流程直接卡死——golden 测试运行时实测验证过这一点）。
/// 本函数改为"每列只解压一次，解压结果按行分发给所有 entry"，把整体
/// 复杂度从 O(entries × columns) 降到 O(columns)（加上一次性把全部行
/// 放进内存的开销——见下方内存权衡说明）。
///
/// **内存权衡（不违反 NFR2 单行流式定位的精神，但批量场景有不同取舍）**：
/// 单 entry 定位（[`read_v2_entry_json`]）保持真流式、不缓冲整列，这是
/// plan.md §7 明确要求的改进点，服务于"只读一个 entry"的高频场景（如
/// `db::tier1` 的 locator 分支）。但批量吸收一整个 session
/// （`read_all_sealed_entries`/`merge.rs`）本质上需要读完全部行，此时
/// "整列解压一次、分发所有行"在时间上是必须的权衡（避免 O(entries²)
/// 级重复解压），内存峰值 = 单列解压后的大小（现网最大约 20MB 级，可
/// 控），与单纯为了"避免缓冲"而重复解压相比是更合理的取舍。
fn read_all_v2_entries_json(conn: &Connection, path: &str) -> Result<Vec<Value>, SealReadError> {
    let meta = read_sealed_meta(conn, path)?;
    let has_idx_col = sealed_column_has_idx_column(conn)?;
    let mut out: Vec<Map<String, Value>> = (0..meta.count).map(|_| Map::new()).collect();
    let pressure_monitor = MemoryPressureMonitor::system(MemoryPressureConfig::default());

    for column_key in &meta.columns {
        pressure_monitor.ensure_not_critical()?;
        let path_arr = parse_column_key(column_key);
        if path_arr.is_empty() {
            continue;
        }
        let Some((layout, raw)) = read_column_raw(conn, column_key, has_idx_col)? else {
            continue;
        };
        match layout {
            ColumnLayout::SeparateIdx { idx } => {
                let values = stream_ndjson_all_lines(&raw, column_key)?;
                for (pos, entry_index) in idx.iter().enumerate() {
                    let entry_index = *entry_index as usize;
                    if entry_index >= out.len() {
                        continue; // 防御：idx 越界（损坏数据），跳过而非 panic。
                    }
                    if let Some(value) = values.get(pos) {
                        set_path(&mut out[entry_index], &path_arr, value.clone());
                    }
                }
            }
            ColumnLayout::Embedded => {
                let (idx, vals) = decompress_embedded_column(&raw, column_key)?;
                for (pos, entry_index) in idx.iter().enumerate() {
                    let entry_index = *entry_index as usize;
                    if entry_index >= out.len() {
                        continue;
                    }
                    if let Some(value) = vals.get(pos) {
                        set_path(&mut out[entry_index], &path_arr, value.clone());
                    }
                }
            }
        }
    }

    Ok(out.into_iter().map(Value::Object).collect())
}

/// v1（`sealed_chunk`，100-entry JSON 数组分块）读取：**现网无真实实例**
/// （Phase 0/Phase 4 实测确认），本函数按上游 TS 定义的格式实现，靠
/// 人工合成 fixture（`seal_reader_v1_test` 单测）覆盖。
const V1_CHUNK_SIZE: usize = 100;

fn v1_chunk_key(session_id: &str, chunk_index: usize) -> String {
    format!("{session_id}#{chunk_index}")
}

fn read_v1_entry_json(
    conn: &Connection,
    path: &str,
    index_in_session: usize,
    session_id: Option<&str>,
) -> Result<Option<Value>, SealReadError> {
    let Some(session_id) = session_id else {
        return Err(SealReadError::V1MissingSessionId {
            path: path.to_string(),
        });
    };
    let chunk_index = index_in_session / V1_CHUNK_SIZE;
    let offset = index_in_session % V1_CHUNK_SIZE;
    let key = v1_chunk_key(session_id, chunk_index);
    let blob: Option<Vec<u8>> = conn
        .query_row(
            "SELECT blob FROM sealed_chunk WHERE chunk_key = ?1",
            [&key],
            |row| row.get(0),
        )
        .optional()?;
    let Some(blob) = blob else {
        return Ok(None);
    };

    let mut decoder =
        zstd::stream::Decoder::new(&blob[..]).map_err(|source| SealReadError::ZstdDecompress {
            column: "sealed_chunk".to_string(),
            source,
        })?;
    let mut out = Vec::new();
    decoder
        .by_ref()
        .take(MAX_COLUMN_SCAN_BYTES + 1)
        .read_to_end(&mut out)
        .map_err(|source| SealReadError::ZstdDecompress {
            column: "sealed_chunk".to_string(),
            source,
        })?;
    if out.len() as u64 > MAX_COLUMN_SCAN_BYTES {
        return Err(SealReadError::DecompressedTooLarge {
            column: "sealed_chunk".to_string(),
            limit: MAX_COLUMN_SCAN_BYTES,
        });
    }
    let arr: Vec<Value> = serde_json::from_slice(&out).map_err(SealReadError::ChunkParse)?;
    Ok(arr.into_iter().nth(offset))
}

/// 从一个 seal 文件读取 `indexInSession` 处的 entry，自动探测 v1/v2 格式
/// （镜像上游 `readSealedEntry` 的 `hasTable` 分派）。返回顶层 JSON
/// object（`HistoryEntry` 形状），供 [`seal_entry_json_to_model`] 转换为
/// 内部 [`Entry`] 模型。
pub fn read_sealed_entry_json(
    conn: &Connection,
    path: &str,
    index_in_session: usize,
    session_id: Option<&str>,
) -> Result<Option<Value>, SealReadError> {
    if has_table(conn, "sealed_column")? {
        return read_v2_entry_json(conn, path, index_in_session);
    }
    if has_table(conn, "sealed_chunk")? {
        return read_v1_entry_json(conn, path, index_in_session, session_id);
    }
    Err(SealReadError::UnrecognizedFormat {
        path: path.to_string(),
    })
}

/// 读取一个 seal 文件的 `sealed_meta`（v2 家族）里的 `entryIds`，供调用方
/// （如 [`read_all_sealed_entries`]/`merge.rs`）遍历整个 seal 单元的全部
/// entry。v1（`sealed_chunk`）没有全局 meta，本模块不提供 v1 的"列出全部
/// entry_id"能力——上游 TS 同样没有这个能力，v1 只支持按
/// `(sessionId, indexInSession)` 定点读取。
pub fn read_v2_entry_ids(conn: &Connection, path: &str) -> Result<Vec<String>, SealReadError> {
    let meta = read_sealed_meta(conn, path)?;
    Ok(meta.entry_ids)
}

/// 把 seal 读出的顶层 JSON object（`HistoryEntry` 形状，字段是驼峰命名，
/// 如 `sessionId`/`clientRequest`/`attempts`）转换为归档器内部 [`Entry`]
/// 模型。
///
/// **字段映射说明（关键差异，务必知悉）**：seal 里的 `HistoryEntry` 与
/// HOT/TIER-1 `entries_v2` 行的字段命名/粒度不同——`entries_v2` 是
/// snake_case 列 + 独立 `entry_stages` 行；seal 是 camelCase 顶层字段
/// （`clientRequest`/`clientResponse`/`attempts[].effectiveSource` 等）。
/// 本函数按以下规则统一映射进 `Entry`：
/// - `id`/`sessionId` → `Entry.id`/`Entry.session_id`。
/// - `clientRequest`/`clientResponse` → 两个 leg-independent
///   `StagePayload`（`attempt_index=-1`，stage 名与 `entries_v2` 的
///   `entry_stages.stage` 命名一致：`client_request`/`client_response`，
///   与 `db::hot` 的 stage 命名保持一致，供 Phase 2 去重管线统一处理）。
/// - `attempts[].{effectiveSource,upstreamRequest,upstreamResponse}` →
///   per-attempt `StagePayload`（`attempt_index=attempts[].index`，stage
///   名 `effective_source`/`upstream_request`/`upstream_response`）。
/// - 其余顶层字段（`model`/`_index`/`process`/`pipelineInfo`/
///   `preprocessing`/`rawPath`/`startedAt`/`endedAt`/`durationMs`/
///   `endpoint`/`transport`/`state`/`pinned`/`requestBytes`/
///   `responseBytes`/`multiplier`/`agentId`/`active`/`lastUpdatedAt`/
///   `queueWaitMs`……）一律原样放进 `Entry.scalars`（**不逐字段硬编码
///   映射名**——镜像 `db::hot` 的「未知字段透传」纪律，R3 schema 漂移
///   防御同样适用于 seal 的顶层字段集合，因为上游随时可能新增字段）。
///   `head_payload` 设为 `Value::Null`（seal 里没有 legacy head blob
///   这个概念——`HistoryEntry` 本身就是完整装配后的实体，不存在
///   "head-meta 摘要 vs 完整 entry" 的区分；Phase 2 的 `__head__` 伪
///   stage 处理空 payload 是安全的，不影响去重/校验语义，因为吸收路径
///   的校验对象是"seal 侧 vs 合并后冷单元读回"，而非"head_payload 必须
///   非空"这类前提）。
/// - `aux` 恒为空列表（seal/`HistoryEntry` 里没有 `req_aux` 的
///   4-facet 概念——那是 HOT/TIER-1 `entries_v2` schema 独有的搜索索引
///   派生表，上游 `tier2-archive.ts`/`tier1-compact.ts` 从未把它编码进
///   seal 列，Phase 4 golden 测试已核实这一点）。
pub fn seal_entry_json_to_model(entry_json: Value) -> Entry {
    let Value::Object(mut obj) = entry_json else {
        return Entry {
            id: String::new(),
            session_id: None,
            scalars: Map::new(),
            head_payload: Value::Null,
            stages: Vec::new(),
            aux: Vec::new(),
        };
    };

    let id = obj
        .remove("id")
        .and_then(|v| v.as_str().map(|s| s.to_string()))
        .unwrap_or_default();
    let session_id = obj
        .remove("sessionId")
        .and_then(|v| v.as_str().map(|s| s.to_string()));

    let mut stages = Vec::new();

    if let Some(client_request) = obj.remove("clientRequest") {
        stages.push(StagePayload {
            stage: "client_request".to_string(),
            attempt_index: -1,
            payload: client_request,
        });
    }
    if let Some(client_response) = obj.remove("clientResponse") {
        stages.push(StagePayload {
            stage: "client_response".to_string(),
            attempt_index: -1,
            payload: client_response,
        });
    }

    if let Some(Value::Array(attempts)) = obj.remove("attempts") {
        for attempt in attempts {
            let Value::Object(mut a) = attempt else {
                continue;
            };
            let attempt_index = a.get("index").and_then(Value::as_i64).unwrap_or(0);
            if let Some(effective_source) = a.remove("effectiveSource") {
                stages.push(StagePayload {
                    stage: "effective_source".to_string(),
                    attempt_index,
                    payload: effective_source,
                });
            }
            if let Some(upstream_request) = a.remove("upstreamRequest") {
                stages.push(StagePayload {
                    stage: "upstream_request".to_string(),
                    attempt_index,
                    payload: upstream_request,
                });
            }
            if let Some(upstream_response) = a.remove("upstreamResponse") {
                stages.push(StagePayload {
                    stage: "upstream_response".to_string(),
                    attempt_index,
                    payload: upstream_response,
                });
            }
        }
    }

    // 其余全部字段（未知/已知但不属于 stage 抽取范围的）透传进 scalars。
    let scalars = obj;

    Entry {
        id,
        session_id,
        scalars,
        head_payload: Value::Null,
        stages,
        aux: Vec::new(),
    }
}

/// 一站式：从 seal 文件读取一个 entry 并直接转换为内部 [`Entry`] 模型。
pub fn read_sealed_entry(
    conn: &Connection,
    path: &str,
    index_in_session: usize,
    session_id: Option<&str>,
) -> Result<Option<Entry>, SealReadError> {
    let json = read_sealed_entry_json(conn, path, index_in_session, session_id)?;
    Ok(json.map(seal_entry_json_to_model))
}

/// 从一个 v2 家族 seal 文件读取全部 entry（按 `entryIds` 顺序），转换
/// 为内部 [`Entry`] 模型列表。供 `merge.rs` 吸收整个 tier-2 session。
/// 从一个 v2 家族 seal 文件读取全部 entry（按 `entryIds` 顺序），转换
/// 为内部 [`Entry`] 模型列表。供 `merge.rs` 吸收整个 tier-2 session。
///
/// **性能说明**：使用 [`read_all_v2_entries_json`] 的批量路径（每列
/// 只解压一次），而不是循环调用单 entry 读取——见该函数文档「性能关键」
/// 一节的实测教训。v1（`sealed_chunk`）没有全局 meta，本函数只支持
/// v2 家族（与 [`read_v2_entry_ids`] 的限制一致）。
pub fn read_all_sealed_entries(conn: &Connection, path: &str) -> Result<Vec<Entry>, SealReadError> {
    let entries_json = read_all_v2_entries_json(conn, path)?;
    Ok(entries_json
        .into_iter()
        .map(seal_entry_json_to_model)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn open_ro(path: &Path) -> Connection {
        Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap()
    }

    #[test]
    fn v2_separate_idx_reads_scalar_and_nested_columns() {
        // 人工合成一个 v2「独立 idx 列」的最小 seal 文件（2 个 entry，
        // 1 个标量列 + 1 个嵌套 messages 列），验证读取路径正确重建。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seal_v2_sep.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                 CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
            )
            .unwrap();

            let meta = serde_json::json!({
                "format": 2,
                "count": 2,
                "windowLog": 24,
                "columns": ["[\"id\"]", "[\"sessionId\"]", "[\"clientRequest\",\"messages\"]"],
                "entryIds": ["e0", "e1"],
            });
            conn.execute(
                "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
                [meta.to_string()],
            )
            .unwrap();

            insert_v2_column(
                &conn,
                "[\"id\"]",
                &[0, 1],
                &[serde_json::json!("e0"), serde_json::json!("e1")],
            );
            insert_v2_column(
                &conn,
                "[\"sessionId\"]",
                &[0, 1],
                &[serde_json::json!("s1"), serde_json::json!("s1")],
            );
            insert_v2_column(
                &conn,
                "[\"clientRequest\",\"messages\"]",
                &[0, 1],
                &[
                    serde_json::json!([{"role": "user", "content": "hi0"}]),
                    serde_json::json!([{"role": "user", "content": "hi1"}]),
                ],
            );
        }

        let conn = open_ro(&path);
        let json0 = read_sealed_entry_json(&conn, path.to_str().unwrap(), 0, None)
            .unwrap()
            .unwrap();
        assert_eq!(json0["id"], serde_json::json!("e0"));
        assert_eq!(json0["sessionId"], serde_json::json!("s1"));
        assert_eq!(
            json0["clientRequest"]["messages"],
            serde_json::json!([{"role": "user", "content": "hi0"}])
        );

        let json1 = read_sealed_entry_json(&conn, path.to_str().unwrap(), 1, None)
            .unwrap()
            .unwrap();
        assert_eq!(json1["id"], serde_json::json!("e1"));
    }

    #[test]
    fn v2_sparse_column_omits_missing_entry() {
        // 稀疏列：某列只对部分 entry 有值，另一 entry 应该在该路径上缺席
        // （而不是 null 或 panic）。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seal_v2_sparse.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                 CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
            )
            .unwrap();
            let meta = serde_json::json!({
                "format": 2, "count": 2, "windowLog": 24,
                "columns": ["[\"agentId\"]"],
                "entryIds": ["e0", "e1"],
            });
            conn.execute(
                "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
                [meta.to_string()],
            )
            .unwrap();
            // 只有 entry 0 有 agentId（稀疏：idx=[0]）。
            insert_v2_column(
                &conn,
                "[\"agentId\"]",
                &[0],
                &[serde_json::json!("agent-x")],
            );
        }
        let conn = open_ro(&path);
        let json0 = read_sealed_entry_json(&conn, path.to_str().unwrap(), 0, None)
            .unwrap()
            .unwrap();
        assert_eq!(json0["agentId"], serde_json::json!("agent-x"));
        let json1 = read_sealed_entry_json(&conn, path.to_str().unwrap(), 1, None)
            .unwrap()
            .unwrap();
        assert!(
            json1.get("agentId").is_none(),
            "稀疏列缺失应表现为字段缺席，而非 null"
        );
    }

    #[test]
    fn v2_embedded_idx_layout_reads_correctly() {
        // 现网 archive-000N.db 的历史子变体：sealed_column 无独立 idx 列，
        // idx/vals 内嵌在 blob 解压后的单个 JSON 对象里。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seal_v2_embedded.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                 CREATE TABLE sealed_column (name TEXT PRIMARY KEY, blob BLOB NOT NULL);",
            )
            .unwrap();
            let meta = serde_json::json!({
                "format": 2, "count": 2, "windowLog": 27,
                "columns": ["[\"model\"]"],
                "entryIds": ["e0", "e1"],
            });
            conn.execute(
                "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
                [meta.to_string()],
            )
            .unwrap();

            let embedded = serde_json::json!({"idx": [0, 1], "vals": [{"resolved": "claude-x"}, {"resolved": "claude-y"}]});
            let compressed = zstd::stream::encode_all(embedded.to_string().as_bytes(), 3).unwrap();
            conn.execute(
                "INSERT INTO sealed_column (name, blob) VALUES (?1, ?2)",
                rusqlite::params!["[\"model\"]", compressed],
            )
            .unwrap();
        }
        let conn = open_ro(&path);
        let json0 = read_sealed_entry_json(&conn, path.to_str().unwrap(), 0, None)
            .unwrap()
            .unwrap();
        assert_eq!(json0["model"]["resolved"], serde_json::json!("claude-x"));
        let json1 = read_sealed_entry_json(&conn, path.to_str().unwrap(), 1, None)
            .unwrap()
            .unwrap();
        assert_eq!(json1["model"]["resolved"], serde_json::json!("claude-y"));
    }

    #[test]
    fn v1_sealed_chunk_synthetic_fixture_reads_correctly() {
        // v1（sealed_chunk，100-entry JSON 数组分块）现网无真实实例
        // （Phase 0/Phase 4 实测确认），人工合成覆盖上游定义的格式。
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seal_v1_synthetic.db");
        let session_id = "session-v1-test";
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE sealed_chunk (chunk_key TEXT PRIMARY KEY, blob BLOB NOT NULL);",
            )
            .unwrap();
            // 构造 150 个 entry（跨 2 个 chunk：chunk0 = [0..100)，chunk1 = [100..150)）。
            let make_entry = |i: usize| serde_json::json!({"id": format!("req_{i}"), "sessionId": session_id, "model": {"resolved": "claude-v1"}});
            for chunk_index in 0..2 {
                let start = chunk_index * V1_CHUNK_SIZE;
                let end = ((chunk_index + 1) * V1_CHUNK_SIZE).min(150);
                let chunk: Vec<Value> = (start..end).map(make_entry).collect();
                let compressed =
                    zstd::stream::encode_all(serde_json::to_vec(&chunk).unwrap().as_slice(), 3)
                        .unwrap();
                conn.execute(
                    "INSERT INTO sealed_chunk (chunk_key, blob) VALUES (?1, ?2)",
                    rusqlite::params![v1_chunk_key(session_id, chunk_index), compressed],
                )
                .unwrap();
            }
        }
        let conn = open_ro(&path);

        // index 0 落在 chunk 0 offset 0。
        let e0 = read_sealed_entry_json(&conn, path.to_str().unwrap(), 0, Some(session_id))
            .unwrap()
            .unwrap();
        assert_eq!(e0["id"], serde_json::json!("req_0"));

        // index 105 落在 chunk 1 offset 5。
        let e105 = read_sealed_entry_json(&conn, path.to_str().unwrap(), 105, Some(session_id))
            .unwrap()
            .unwrap();
        assert_eq!(e105["id"], serde_json::json!("req_105"));

        // 缺少 session_id 时应显式报错，而非 panic 或静默返回 None。
        let err = read_sealed_entry_json(&conn, path.to_str().unwrap(), 0, None).unwrap_err();
        assert!(matches!(err, SealReadError::V1MissingSessionId { .. }));
    }

    #[test]
    fn unrecognized_format_returns_explicit_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("neither.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE unrelated (x INTEGER);")
                .unwrap();
        }
        let conn = open_ro(&path);
        let err = read_sealed_entry_json(&conn, path.to_str().unwrap(), 0, None).unwrap_err();
        assert!(matches!(err, SealReadError::UnrecognizedFormat { .. }));
    }

    #[test]
    fn seal_entry_json_to_model_maps_client_and_attempt_stages() {
        let entry_json = serde_json::json!({
            "id": "req_1",
            "sessionId": "s1",
            "model": {"resolved": "claude-x"},
            "clientRequest": {"messages": [{"role": "user", "content": "hi"}]},
            "clientResponse": {"body": "ok"},
            "attempts": [
                {
                    "index": 0,
                    "effectiveSource": {"body": {"a": 1}},
                    "upstreamRequest": {"body": {"b": 2}},
                    "upstreamResponse": {"body": {"c": 3}},
                }
            ],
        });

        let entry = seal_entry_json_to_model(entry_json);
        assert_eq!(entry.id, "req_1");
        assert_eq!(entry.session_id.as_deref(), Some("s1"));
        assert!(entry.aux.is_empty());
        assert_eq!(entry.head_payload, Value::Null);

        let stage_names: Vec<&str> = entry.stages.iter().map(|s| s.stage.as_str()).collect();
        assert!(stage_names.contains(&"client_request"));
        assert!(stage_names.contains(&"client_response"));
        assert!(stage_names.contains(&"effective_source"));
        assert!(stage_names.contains(&"upstream_request"));
        assert!(stage_names.contains(&"upstream_response"));

        // 未被抽取为 stage 的字段（model）应透传进 scalars。
        assert_eq!(
            entry.scalars.get("model"),
            Some(&serde_json::json!({"resolved": "claude-x"}))
        );
        // 已被抽取的字段不应重复出现在 scalars 里。
        assert!(!entry.scalars.contains_key("clientRequest"));
        assert!(!entry.scalars.contains_key("attempts"));
    }

    #[test]
    fn read_all_sealed_entries_reads_entire_v2_session() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seal_v2_all.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
                 CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
            )
            .unwrap();
            let meta = serde_json::json!({
                "format": 2, "count": 3, "windowLog": 24,
                "columns": ["[\"id\"]"],
                "entryIds": ["a", "b", "c"],
            });
            conn.execute(
                "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
                [meta.to_string()],
            )
            .unwrap();
            insert_v2_column(
                &conn,
                "[\"id\"]",
                &[0, 1, 2],
                &[
                    serde_json::json!("a"),
                    serde_json::json!("b"),
                    serde_json::json!("c"),
                ],
            );
        }
        let conn = open_ro(&path);
        let entries = read_all_sealed_entries(&conn, path.to_str().unwrap()).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(
            entries.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
    }

    /// 测试辅助：写入一个 v2「独立 idx 列」的 `sealed_column` 行——把
    /// `vals` 编码成 NDJSON（每行一个值 + 换行），zstd 压缩，`idx` 编码
    /// 成 JSON 数组（未压缩，镜像上游 `Buffer.from(JSON.stringify(col.idx))`）。
    fn insert_v2_column(conn: &Connection, name: &str, idx: &[i64], vals: &[Value]) {
        let mut ndjson = String::new();
        for v in vals {
            ndjson.push_str(&v.to_string());
            ndjson.push('\n');
        }
        let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 3).unwrap();
        let idx_bytes = serde_json::to_vec(idx).unwrap();
        conn.execute(
            "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
            rusqlite::params![name, idx_bytes, compressed],
        )
        .unwrap();
    }
}
