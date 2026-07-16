//! seal 读适配层大 column 内存峰值断言测试（plan.md §7「内存策略」明确
//! 要求的独立 TDD 步骤）：构造一个人工合成的大 NDJSON column（远超单条
//! 目标行大小），验证 `stream_ndjson_line_at`（`db::seal_reader` 内部
//! 单 entry 定位路径，供 `db::tier1` 的 locator 分支等高频单 entry 场景
//! 使用）在只需要列首附近某一行时，峰值内存**不**随整列总大小线性
//! 暴涨——这是相对上游 TS `zstdDecompressSync`（整列一次性解压进
//! Buffer）的真正流式改进（模块文档已详述）。
//!
//! 断言口径与 `blocks_bounded_memory_test.rs` 同一取舍：不是精确验证
//! 某个绝对内存上限，而是「分块/流式定位策略确实生效」的回归护栏——
//! 若未来有人把 `stream_ndjson_line_at` 改回"一次性 `read_to_end`
//! 整列再切分"，这个测试应该能通过峰值内存对比失败来捕获回归。

use archiver::db::seal_reader::read_sealed_entry_json;
use rusqlite::Connection;
use serde_json::json;

fn read_vm_hwm_kb() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let digits: String = rest.chars().filter(|c| c.is_ascii_digit()).collect();
            return digits.parse().ok();
        }
    }
    None
}

/// 构造一个 v2 家族 seal 文件，`messages` 列含 `row_count` 行，每行是
/// 一段 `row_size_bytes` 字节的大文本（低压缩比——用近似随机的重复但
/// 各不相同的内容，避免 zstd 把整列压成几乎为零，从而让"整列解压后
/// 的真实字节数"确实很大，才能有效检验"是否被一次性缓冲"）。
fn make_large_column_seal_db(
    dir: &std::path::Path,
    row_count: usize,
    row_size_bytes: usize,
) -> std::path::PathBuf {
    let path = dir.join("large_column_seal.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE sealed_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
         CREATE TABLE sealed_column (name TEXT PRIMARY KEY, idx BLOB NOT NULL, blob BLOB NOT NULL);",
    )
    .unwrap();

    let entry_ids: Vec<String> = (0..row_count).map(|i| format!("req_{i}")).collect();
    let meta = json!({
        "format": 2, "count": row_count, "windowLog": 24,
        "columns": ["[\"clientRequest\",\"messages\"]"],
        "entryIds": entry_ids,
    });
    conn.execute(
        "INSERT INTO sealed_meta (k, v) VALUES ('meta', ?1)",
        [meta.to_string()],
    )
    .unwrap();

    // 每行内容各不相同（用行号 + 一段伪随机字节填充），避免 zstd 把
    // 整列压缩到几乎为零，从而让解压后的真实字节数确实达到目标量级。
    let mut ndjson = String::with_capacity(row_count * (row_size_bytes + 32));
    for i in 0..row_count {
        // 用简单的线性同余生成器产出"看似随机"的十六进制内容，保证
        // 每行内容互不相同、且不是高度重复的字符串（否则 zstd 压缩率
        // 太高，解压后到达目标字节数所需的合成时间/空间会失衡）。
        let mut seed: u64 = i as u64 + 1;
        let mut payload = String::with_capacity(row_size_bytes);
        while payload.len() < row_size_bytes {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            payload.push_str(&format!("{seed:016x}"));
        }
        payload.truncate(row_size_bytes);
        let row = json!([{"role": "user", "content": format!("row-{i}-{payload}")}]);
        ndjson.push_str(&row.to_string());
        ndjson.push('\n');
    }

    let compressed = zstd::stream::encode_all(ndjson.as_bytes(), 1).unwrap();
    let idx: Vec<i64> = (0..row_count as i64).collect();
    let idx_bytes = serde_json::to_vec(&idx).unwrap();
    conn.execute(
        "INSERT INTO sealed_column (name, idx, blob) VALUES (?1, ?2, ?3)",
        rusqlite::params!["[\"clientRequest\",\"messages\"]", idx_bytes, compressed],
    )
    .unwrap();

    path
}

#[test]
fn locating_a_line_near_start_of_large_column_keeps_peak_memory_bounded() {
    // 200 行 × 200KB/行 ≈ 40MB 解压后总量级（低压缩比构造），只定位
    // 第 0 行（列首）。若实现退化为"整列 read_to_end 再切分"，峰值
    // 内存会包含这 40MB；若真正流式提前 break，峰值应远小于此。
    const ROW_COUNT: usize = 200;
    const ROW_SIZE_BYTES: usize = 200 * 1024;
    const APPROX_TOTAL_UNCOMPRESSED_KB: u64 = (ROW_COUNT * ROW_SIZE_BYTES) as u64 / 1024;

    let dir = tempfile::tempdir().unwrap();
    let path = make_large_column_seal_db(dir.path(), ROW_COUNT, ROW_SIZE_BYTES);

    let baseline_vm_hwm = read_vm_hwm_kb();

    let conn =
        Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let entry_json = read_sealed_entry_json(&conn, path.to_str().unwrap(), 0, None)
        .unwrap()
        .expect("应能读到 index=0 的 entry");
    assert_eq!(
        entry_json["clientRequest"]["messages"][0]["role"],
        serde_json::json!("user")
    );

    let after_vm_hwm = read_vm_hwm_kb();

    if let (Some(baseline), Some(after)) = (baseline_vm_hwm, after_vm_hwm) {
        let increase_kb = after.saturating_sub(baseline);
        // 断言峰值内存增量远小于"整列解压后的总大小"（构造时约
        // ROW_COUNT * ROW_SIZE_BYTES ≈ 40MB）。给一个宽松但有意义的
        // 上限：增量应小于总量级的一半——如果流式定位失效、整列被
        // 一次性缓冲，增量会接近甚至超过总量级。
        assert!(
            increase_kb < APPROX_TOTAL_UNCOMPRESSED_KB / 2,
            "读取列首附近一行后的内存增量 {increase_kb}KB 不应接近整列解压总量级 {APPROX_TOTAL_UNCOMPRESSED_KB}KB\
             （提前 break 的流式定位应让峰值内存远小于此，若增量过大说明退化为整列缓冲）"
        );
    }
    // 若 /proc/self/status 不可用（非 Linux 环境），跳过量化断言但仍
    // 验证了功能正确性（上面的 entry_json 断言）——not a hard failure。
}
