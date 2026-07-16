//! Phase 2 阶段收尾的**一次性基准**（plan.md §9 明确「均为一次性基准+
//! 记录，不进 CI 单测」）：对真实 exp/ 采样 top-3 session（
//! 1a1428a4/e6ffc6de/aca9db5c，对应 `head2head-findings.md` 表格）跑
//! 「HOT 只读解析 → 去重 → 写冷单元」全链路，产出：
//! - 真实压缩比数字（核对 AC2 ≥ 20×，且优于 v2 列式+LDM 的 2–4× 头条）。
//! - AC5 基准（单 session ≤5 分钟，运行时不得进入 critical 内存压力）。
//!
//! **只读安全**：全程通过 `archiver::db::connection::open_readonly`
//! （`mode=ro` URI + `PRAGMA query_only=1`）打开真实
//! `~/.local/share/copilot-api/history.db`，绝不写入源库；冷单元写入
//! `tempfile::tempdir()` 临时目录。
//!
//! **默认 `#[ignore]`**（不进常规 `cargo test`/CI，避免每次跑测试都读取
//! GB 级真实数据、拖慢常规反馈循环）：显式执行 `cargo test --release
//! --test top3_sessions_benchmark -- --ignored --nocapture` 手动跑一次，
//! 产出记录进 Phase 2 交付报告。设置 `ARCHIVER_BENCHMARK_DB` 时优先读取
//! 仓库外的冻结 corpus；未设置时才退化到在线 `history.db`。

use std::path::PathBuf;
use std::time::Instant;

use archiver::coldunit::writer::write_cold_unit;
use archiver::db::connection::open_readonly;
use archiver::db::hot::read_entry;
use archiver::ledger::SourceTier;
use archiver::memory_pressure::{
    MemoryPressureConfig, MemoryPressureLevel, classify_pressure, read_system_snapshot,
};

/// 真实 history.db 路径（用户机器上的实际部署路径）。若不存在（例如在
/// CI/无该文件的机器上误跑了 `--ignored`），测试会给出明确的跳过说明
/// 而不是失败——这是一次性人工基准，不是必须在任何环境都能跑的自动化
/// 断言。
fn real_history_db_path() -> Option<PathBuf> {
    if let Some(path) = std::env::var_os("ARCHIVER_BENCHMARK_DB").map(PathBuf::from) {
        return path.exists().then_some(path);
    }
    let path = dirs_home().join(".local/share/copilot-api/history.db");
    if path.exists() { Some(path) } else { None }
}

fn dirs_home() -> PathBuf {
    std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root"))
}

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

/// top-3 采样 session（与 `exp/report/head2head-findings.md` 表格一致）。
const TOP3_SESSIONS: &[(&str, &str)] = &[
    ("1a1428a4", "1a1428a4-9c8e-4a9d-98f3-08d5bf495030"),
    ("e6ffc6de", "e6ffc6de-df8f-4158-a8a1-dda3da2e818c"),
    ("aca9db5c", "aca9db5c-19cc-44e9-a595-a201c11dc840"),
];

#[test]
#[ignore = "一次性真实数据基准，见文件头注释；手动执行 cargo test --release -- --ignored --nocapture 运行"]
fn top3_sessions_compression_ratio_and_ac5_benchmark() {
    let Some(db_path) = real_history_db_path() else {
        println!("跳过：本机未找到 ~/.local/share/copilot-api/history.db");
        return;
    };

    let conn = open_readonly(&db_path).expect("只读打开 history.db 应成功");

    let dir = tempfile::tempdir().unwrap();

    for (short_id, full_session_id) in TOP3_SESSIONS {
        let session_entry_ids: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT id FROM entries_v2 WHERE session_id = ?1 ORDER BY started_at")
                .unwrap();
            stmt.query_map([full_session_id], |row| row.get(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };

        if session_entry_ids.is_empty() {
            println!(
                "跳过 session {short_id}（{full_session_id}）：本机 history.db 未找到该 session（可能已被归档/删除）"
            );
            continue;
        }

        println!(
            "== session {short_id} ({full_session_id})：{} 条 entry ==",
            session_entry_ids.len()
        );

        let baseline_hwm = read_vm_hwm_kb();
        let start = Instant::now();

        // **流式消费**（NFR2 内存有界的关键——见 writer.rs::write_cold_unit
        // 文档）：不把整个 session 的 entry collect 进 Vec，而是用一个
        // lazy iterator，每次只在内存里保留「当前正在处理的一个 entry」。
        // 首次实现曾用 `.collect::<Vec<_>>()` 一次性物化全部 1445 个
        // entry，导致该 session（相邻 entry 高度重叠的对话历史）内存占用
        // 近似平方增长，实测把基准进程 RSS 顶到 8GB+ 并触发 OOM——这正是
        // NFR2/R2「历史多次 OOM」的同一类根因，已在 writer.rs 修复接口
        // 签名并在此处改为流式调用。
        let entries_iter = session_entry_ids.iter().map(|id| {
            read_entry(&conn, id).unwrap_or_else(|e| panic!("read_entry({id}) 失败: {e}"))
        });

        let cold_path = dir.path().join(format!("{short_id}.db"));
        let handle = write_cold_unit(&cold_path, full_session_id, entries_iter, SourceTier::Hot)
            .unwrap_or_else(|e| panic!("write_cold_unit(session={short_id}) 失败: {e}"));

        let elapsed = start.elapsed();
        let after_hwm = read_vm_hwm_kb();

        // 真实压缩比口径：用查库得到的原始 zstd blob 字节数（现状磁盘
        // 占用口径，与 exp/analyze.py 的 l0_zstd 对齐），而非
        // WriteStats::source_bytes 的「解压后逻辑字节」口径（两者含义
        // 不同，见 writer.rs::estimate_entry_source_bytes 的注释）。
        let real_disk_bytes: i64 = conn
            .query_row(
                "SELECT COALESCE(SUM(LENGTH(e.blob_gz)),0) + COALESCE((SELECT SUM(LENGTH(s.blob_gz)) FROM entry_stages s WHERE s.entry_id IN (SELECT id FROM entries_v2 WHERE session_id = ?1)),0) FROM entries_v2 e WHERE e.session_id = ?1",
                [full_session_id],
                |row| row.get(0),
            )
            .unwrap();

        let compression_ratio_vs_disk =
            real_disk_bytes as f64 / handle.stats.cold_unit_bytes as f64;
        let compression_ratio_vs_logical = handle.stats.compression_ratio().unwrap_or(0.0);

        println!(
            "  耗时: {:?}, 唯一对象数: {}, 碰撞数: {}",
            elapsed, handle.stats.unique_object_count, handle.stats.collisions
        );
        println!(
            "  冷单元字节: {}, 现网磁盘字节(zstd blob 现状): {}, 解压后逻辑字节: {}",
            handle.stats.cold_unit_bytes, real_disk_bytes, handle.stats.source_bytes
        );
        println!(
            "  压缩比(冷单元 vs 现状磁盘占用): {compression_ratio_vs_disk:.2}x, 压缩比(冷单元 vs 解压后逻辑字节): {compression_ratio_vs_logical:.2}x"
        );
        if let (Some(b), Some(a)) = (baseline_hwm, after_hwm) {
            println!(
                "  VmHWM: baseline={b}KB after={a}KB delta={}KB (~{:.2}MB)",
                a.saturating_sub(b),
                a.saturating_sub(b) as f64 / 1024.0
            );
        }

        assert_eq!(
            handle.stats.collisions, 0,
            "session {short_id} 碰撞数应为 0（NFR1）"
        );
        assert!(
            elapsed.as_secs() < 300,
            "session {short_id} 耗时 {elapsed:?} 超出 AC5 的 5 分钟上限"
        );
        if let (Some(b), Some(a)) = (baseline_hwm, after_hwm) {
            let delta_mb = a.saturating_sub(b) as f64 / 1024.0;
            println!("  VmHWM 增量 {delta_mb:.2}MB（仅观测，不设固定 GiB 上限）");
            let delta_bytes = a.saturating_sub(b) * 1024;
            assert!(
                delta_bytes < real_disk_bytes.max(0) as u64,
                "session {short_id} VmHWM 增量 {delta_bytes} bytes 超过其压缩源 payload {real_disk_bytes} bytes，疑似重新引入全量物化；这是 workload-scaled 回归门，不是生产固定内存上限"
            );
        }
        let pressure_snapshot = read_system_snapshot().expect("Linux 内存压力信号应可读");
        assert_ne!(
            classify_pressure(&pressure_snapshot, &MemoryPressureConfig::default()),
            MemoryPressureLevel::Critical,
            "session {short_id} 结束时系统/cgroup 已进入 critical 内存压力"
        );
    }
}

/// object_block 阈值敏感性粗测（plan.md §5 风险条款要求：4MB/8MB/16MB
/// 三档，结论记入代码注释）。同样 `#[ignore]`，一次性人工基准。
#[test]
#[ignore = "一次性阈值敏感性基准，见文件头注释"]
fn block_threshold_sensitivity_sweep() {
    use archiver::coldunit::writer::SessionWriter;

    let Some(db_path) = real_history_db_path() else {
        println!("跳过：本机未找到 history.db");
        return;
    };
    let conn = open_readonly(&db_path).expect("只读打开应成功");

    let full_session_id = "1a1428a4-9c8e-4a9d-98f3-08d5bf495030";
    let session_entry_ids: Vec<String> = {
        let mut stmt = conn
            .prepare("SELECT id FROM entries_v2 WHERE session_id = ?1 ORDER BY started_at")
            .unwrap();
        stmt.query_map([full_session_id], |row| row.get(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    if session_entry_ids.is_empty() {
        println!("跳过：本机 history.db 未找到采样 session");
        return;
    }
    if session_entry_ids.is_empty() {
        println!("跳过：本机 history.db 未找到采样 session");
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    // 三档阈值各自独立跑一遍完整流式写入——**不**把 entries 物化成
    // `Vec` 复用（该 session 1445 个 entry 相邻内容高度重叠，一次性
    // collect 进 Vec 会导致内存占用近似平方增长，实测把进程 RSS 顶到
    // 8GB+，是本文件最初版本的一个真实 bug，已修复：这里改为对每个
    // 阈值各自重新流式读取一遍 entries，牺牲一点重复 IO 时间换取内存
    // 有界，这正是 NFR2 要求的核心权衡）。
    for threshold_mb in [4usize, 8, 16] {
        let path = dir.path().join(format!("thresh_{threshold_mb}mb.db"));
        let mut writer = SessionWriter::create_with_threshold(
            &path,
            full_session_id,
            threshold_mb * 1024 * 1024,
        )
        .unwrap();
        for entry_id in &session_entry_ids {
            let entry = read_entry(&conn, entry_id).unwrap();
            writer.write_entry(&entry, SourceTier::Hot).unwrap();
            // entry 在此处 drop，不随循环累积。
        }
        let handle = writer.finish(path).unwrap();
        println!(
            "threshold={threshold_mb}MB: cold_unit_bytes={}, unique_objects={}",
            handle.stats.cold_unit_bytes, handle.stats.unique_object_count
        );
    }
}
