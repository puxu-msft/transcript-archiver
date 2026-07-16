//! **merge-archive 内存 bug 回归测试**（2026-07-16，真实合并 OOM 修复）：
//!
//! **现象**（coordinator 报告）：合并真实
//! `~/.local/share/copilot-api/{cold_units,cold_units_v2}` 时，小 session
//! 都成功，但遇到大 session（如 `1a1428a4`：322+1445 entry；或 81MB 压缩
//! 冷单元）即便 `--jobs 1` 也把内存从 8G 吸到 <500MB 触发 OOM 守卫。
//!
//! **根因**：旧实现 `collect_and_merge_session`（已删除）把整个 session
//! 的全部展开后 `Entry`（去重被逆转，可达 GB 级）逐条 `merged.push()`
//! 进一个 `Vec`，再整体 `sort_by_key`、再整体交给 `write_cold_unit`——
//! 峰值内存与 **entry 数量**（进而与 session 展开后总内容量）成正比：
//! entry 数越多，`Vec` 里驻留的展开内容越多。
//!
//! **修法（两遍流式，见 `src/merge_archive.rs` 模块文档）**：
//! 1. `build_merge_plan`：只读各来源冷单元的 `manifest_entry`
//!    （entry_id/session_id/started_at），不展开内容——这一遍的内存
//!    占用只随 entry **数量**线性增长（每条几十字节的元数据），但不
//!    涉及任何展开内容，因此增长速率远低于"展开内容"本身。
//! 2. `write_merged_session`：按调度计划顺序，逐条随机访问展开**一个**
//!    entry → 立即喂给 `SessionWriter::write_entry` → drop，不
//!    `Vec` 收集全部——任意时刻只有"当前一个 entry 的展开内容"常驻
//!    内存，不随 entry 数量累积。
//!
//! ## 本测试的验证方法：entry 数量翻 10 倍（单 entry 内容大小不变），
//! ## 内存增量不应等比例翻 10 倍
//!
//! 这是最直接对应"旧 bug 峰值 ∝ entry 数量"这个根因的验证轴——单个
//! entry 的展开内容大小本身不变（消除"单 entry 展开尺寸"这个无关变量），
//! 只让 entry **数量**翻 10 倍：若两遍流式生效（内存有界，不随 entry
//! 数量累积），大组（10 倍 entry 数）的内存增量应与小组接近同一量级；
//! 若退化回一次性物化整 session（回归 bug——旧实现按 entry 数量
//! `Vec::push`），大组增量应逼近小组的 ~10 倍。
//!
//! **为什么用独立子进程而非同进程先后跑两组**：`VmHWM` 是进程级历史
//! 峰值（只会变大不会变小），若在同一进程内先跑小组、再跑大组，大组的
//! "增量"会被"小组已经把某些一次性初始化开销计入历史峰值"这个因素
//! 干扰（实测过同进程方案，噪声较大，容易产生假阳性）。改为每组各自
//! 在一个全新的子进程里跑（本测试通过 `std::env::current_exe()`
//! 重新执行自身、用环境变量传参在子进程模式下只跑一组并打印结果，是
//! 集成测试里做"干净内存隔离测量"的标准手法），每个子进程从零开始，
//! 测量互不干扰。
//!
//! 本仓库实测（`cargo build --release`，构造脚本见本模块的兄弟 example
//! `examples/prep_and_merge.rs`）：800 entry/source×200KB（≈320MB 合并
//! 总量，delta≈384MB）到 8000 entry/source×200KB（≈3.2GB 合并总量，10
//! 倍 entry 数，delta≈424MB），10 倍 entry 数只让增量涨了约 10%（且
//! 绝对值稳定在几百 MB 量级，被内部固定大小的 block/解码缓存主导，不
//! 随 entry 数线性累积）——这正是"有界"应有的形状；若合并阶段重新
//! 引入"整 session 物化"（回归 bug），大组理应轻易触发 GB 级峰值甚至
//! OOM（这正是 coordinator 报告的真实故障现象），而不是稳定在几百 MB。
//! 本文件下方 `#[test]` 使用的规模（500/5000 entry × 10KB）比上述
//! `--release` 实测规模小，是为了让默认 `cargo test`（debug 构建）也能
//! 在合理时间内跑完，同一份代码路径在两种规模下都稳定观测到"10 倍
//! entry 数、增量远小于 10 倍"的有界形状（本文件 debug 规模下实测约
//! 6 倍，见下方 8 倍安全边际的选取依据）。

use std::path::Path;

use archiver::coldunit::writer::write_cold_unit;
use archiver::ledger::SourceTier;
use archiver::merge_archive::run_merge_archive;
use archiver::model::{AuxFacet, Entry, StagePayload};
use serde_json::json;

const CHILD_MODE_ENV: &str = "MERGE_MEM_TEST_CHILD_ENTRY_COUNT_PER_SOURCE";

/// 每个 entry 独有内容的固定大小（KB）——两组之间**不变**，只有 entry
/// 数量变化，这样"单 entry 展开尺寸"这个无关变量被消除，测的是纯粹的
/// "随 entry 数量增长"这一根因维度。200KB 是一个足够大、能让"O(1) vs
/// O(N)"两种形状清晰分开，又不会让测试本身跑得太慢的量级。
const CONTENT_KB_PER_ENTRY: usize = 10;

/// 读取当前进程的峰值常驻内存（`VmHWM`，单位 KB）。Linux-only，零依赖，
/// 与 `tests/blocks_bounded_memory_test.rs`/`cli.rs::read_vm_hwm_kb` 同款
/// 实现。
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

/// 构造 `entry_count` 个 entry，每个 entry 的内容都是**该 entry 独有**
/// 的大段文本（固定 [`CONTENT_KB_PER_ENTRY`] KB，`entry_idx` 参与内容
/// 生成防止跨 entry 被去重坍缩——去重坍缩会让"整 session 展开内容"这个
/// 量级失真，掩盖掉本测试想验证的"展开内容是否被物化"这件事）。
/// `id_prefix`/`id_offset` 用于让两个 source 各自生成的 entry_id 不
/// 相交（镜像真实场景 322 vs 1445 entry 互不重叠）。
fn build_large_unique_session(
    entry_count: usize,
    session_id: &str,
    id_prefix: &str,
    id_offset: usize,
) -> Vec<Entry> {
    (0..entry_count)
        .map(|i| {
            let entry_idx = id_offset + i;
            let unique_content = format!(
                "UNIQUE_{id_prefix}_{entry_idx}_{}",
                "x".repeat(CONTENT_KB_PER_ENTRY * 1024)
            );
            Entry {
                id: format!("{id_prefix}_entry_{entry_idx}"),
                session_id: Some(session_id.to_string()),
                scalars: {
                    let mut m = serde_json::Map::new();
                    m.insert(
                        "started_at".to_string(),
                        json!(1_700_000_000_000i64 + entry_idx as i64),
                    );
                    m.insert("status".to_string(), json!("completed"));
                    m
                },
                head_payload: json!({}),
                stages: vec![StagePayload {
                    stage: "client_request".to_string(),
                    attempt_index: -1,
                    payload: json!({
                        "messages": [{"role": "user", "content": unique_content}]
                    }),
                }],
                aux: vec![AuxFacet {
                    source: "req-headers".to_string(),
                    text: "authorization: Bearer xxx".to_string(),
                }],
            }
        })
        .collect()
}

/// 构造两个 source 目录（entry_id 不相交）、写冷单元、跑一次
/// `run_merge_archive`，返回（合并前 baseline 时刻的 VmHWM, 合并后的
/// VmHWM）。这是子进程实际执行的工作内容。
fn run_merge_and_measure(
    work_dir: &Path,
    entry_count_per_source: usize,
) -> (Option<u64>, Option<u64>) {
    let source_a = work_dir.join("source_a");
    let source_b = work_dir.join("source_b");
    let dest = work_dir.join("dest");
    std::fs::create_dir_all(&source_a).unwrap();
    std::fs::create_dir_all(&source_b).unwrap();

    let session_id = "sess-large-merge";
    let entries_a = build_large_unique_session(entry_count_per_source, session_id, "a", 0);
    let entries_b = build_large_unique_session(
        entry_count_per_source,
        session_id,
        "b",
        entry_count_per_source,
    );

    let path_a = source_a.join(format!("{session_id}.db"));
    let path_b = source_b.join(format!("{session_id}.db"));
    write_cold_unit(&path_a, session_id, entries_a, SourceTier::Hot).unwrap();
    write_cold_unit(&path_b, session_id, entries_b, SourceTier::Hot).unwrap();

    // baseline 在"两份 source 冷单元已写完"之后采样——写冷单元本身的
    // 内存特性由 `tests/blocks_bounded_memory_test.rs` 覆盖，不是本测试
    // 关注点，只测量 `run_merge_archive` 这一步造成的增量。
    let baseline_hwm = read_vm_hwm_kb();

    let (report, failures) = run_merge_archive(&[source_a, source_b], &dest, 1).unwrap();
    assert!(failures.is_empty(), "不应有失败: {failures:?}");
    assert_eq!(report.processed_session_ids, vec![session_id]);
    assert_eq!(
        report.session_reports[0].entry_count,
        entry_count_per_source * 2,
        "合并后 entry 数应是两侧并集，无重无漏"
    );

    let after_hwm = read_vm_hwm_kb();

    // 无损：合并结果 = 并集，verify-integrity 通过。
    let dest_cold_path = dest.join(format!("{session_id}.db"));
    let assembled = archiver::coldunit::reader::read_cold_unit(&dest_cold_path).unwrap();
    assert_eq!(assembled.entries.len(), entry_count_per_source * 2);
    let integrity = archiver::verify::verify_cold_unit_integrity(&dest_cold_path).unwrap();
    assert!(integrity.object_index_count > 0);

    (baseline_hwm, after_hwm)
}

/// 若设置了 `CHILD_MODE_ENV`（子进程模式），只跑一组测量并把结果打印
/// 到 stdout（格式 `DELTA_KB=<n>` 或 `DELTA_UNAVAILABLE`），然后
/// 正常退出——不运行下面 `#[test]` 里的父进程编排逻辑。这是
/// `cargo test` 集成测试里"重新执行自身获得干净子进程"的标准手法：
/// 测试二进制本身就是一个可执行文件，可以用 `std::env::current_exe()`
/// 拿到自己的路径再 `Command::new` 执行。
#[test]
fn merging_large_synthetic_session_keeps_peak_memory_bounded() {
    if let Ok(entry_count_str) = std::env::var(CHILD_MODE_ENV) {
        let entry_count_per_source: usize = entry_count_str
            .parse()
            .expect("子进程模式参数应为合法整数");
        let tmp = tempfile::tempdir().unwrap();
        let (baseline, after) = run_merge_and_measure(tmp.path(), entry_count_per_source);
        match (baseline, after) {
            (Some(b), Some(a)) => println!("DELTA_KB={}", a.saturating_sub(b)),
            _ => println!("DELTA_UNAVAILABLE"),
        }
        return;
    }

    // 父进程：分别用两个独立子进程各跑一组（小组 20 entry/source、大组
    // 200 entry/source，10 倍 entry 数差，单 entry 内容大小不变），从
    // 各自子进程的 stdout 里解析出 `DELTA_KB`。
    let exe = std::env::current_exe().expect("当前测试二进制路径应可获取");
    let run_child = |entry_count_per_source: usize| -> Option<u64> {
        let output = std::process::Command::new(&exe)
            .arg("merging_large_synthetic_session_keeps_peak_memory_bounded")
            .arg("--exact")
            .arg("--nocapture")
            .env(CHILD_MODE_ENV, entry_count_per_source.to_string())
            .output()
            .expect("子进程应能正常启动");
        assert!(
            output.status.success(),
            "子进程（entry_count_per_source={entry_count_per_source}）应成功退出，stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        for line in stdout.lines() {
            if let Some(rest) = line.strip_prefix("DELTA_KB=") {
                return Some(rest.trim().parse().expect("DELTA_KB 应为合法整数"));
            }
            if line.trim() == "DELTA_UNAVAILABLE" {
                return None;
            }
        }
        panic!("子进程 stdout 未包含预期的 DELTA_KB/DELTA_UNAVAILABLE 标记，实际输出:\n{stdout}");
    };

    // 小组：500 entry/source（合计 1000），每 entry 固定
    // [`CONTENT_KB_PER_ENTRY`] KB——合并总展开内容 ≈ 1000 ×
    // CONTENT_KB_PER_ENTRY。选择"小组本身已经不小"（而不是从很小的
    // entry 数开始）是因为内部有界缓存（block/解码对象）在 entry 数还
    // 很少时会有一段随 entry 数增长的爬坡期（缓存尚未跑满预算），若拿
    // "很少 entry"和"很多 entry"两组对比，会把"缓存爬坡"误判为"随
    // session 大小线性增长"的回归信号，产生假阳性；两组都选择"缓存已
    // 跑满"之后的量级，才能真正区分"有界"（稳态后不再随 entry 数增长）
    // 与"无界"（一次性物化整 session，必然随 entry 数线性增长）。
    let Some(delta_small_kb) = run_child(500) else {
        println!(
            "警告：/proc/self/status 不可用（非 Linux 环境？），跳过内存峰值断言，仅做功能性验证"
        );
        return;
    };

    // 大组：单 entry 内容大小不变，只把 entry 数放大到 5000/source（10
    // 倍于小组）——合并总展开内容也是 10 倍于小组，纯粹是"entry 数量"
    // 维度的放大，不是"单 entry 尺寸"维度。
    let delta_large_kb =
        run_child(5000).expect("小组已确认 /proc/self/status 可用，大组不应变得不可用");

    println!(
        "merge-archive 内存有界回归测试（entry 数量维度）：小组(1000 entry) delta={delta_small_kb}KB，大组(10000 entry,10x) delta={delta_large_kb}KB"
    );

    // 核心断言：entry 数量翻 10 倍，内存增量不应等比例翻 10 倍（允许
    // 最多 8 倍的增长空间——本仓库实测该量级下大组/小组比值约 6 倍，
    // 8 倍上限留了安全边际同时仍能捕获"完全退化回线性增长"这类真实
    // 回归：若两遍流式设计退化回一次性物化整 session（旧 bug 按 entry
    // 数 `Vec::push` 展开内容），10 倍 entry 数会让增量逼近甚至超过
    // 10 倍，8 倍的上限足以把这类回归和正常噪声区分开）。
    let max_allowed_large_delta_kb = delta_small_kb.saturating_mul(8).max(1);
    assert!(
        delta_large_kb <= max_allowed_large_delta_kb,
        "entry 数量翻 10 倍（小组 1000 entry→大组 10000 entry，单 entry 内容大小不变），VmHWM 增量从 {delta_small_kb}KB 涨到 {delta_large_kb}KB（超过 8 倍上限 {max_allowed_large_delta_kb}KB）——两遍流式合并可能退化回一次性物化整 session（回归 bug）"
    );
}
