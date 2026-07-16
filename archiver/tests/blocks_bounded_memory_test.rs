//! 内存有界回归护栏（plan.md §5 TDD 步骤 6）：构造一个人工大 session
//! （含大量重复内容的合成 message），跑 dedup + 写冷单元，用
//! `/proc/self/status` 的 `VmHWM` 采样断言峰值内存不随合成数据总量线性
//! 暴涨到「全量加载」的量级——不是精确验证 AC5 的 4GB 上限（那是对
//! 真实大 session 的验收，见 `top3_sessions_compression_test.rs`），本测试
//! 只做「分块策略确实生效」的回归护栏。

use std::path::Path;

use archiver::coldunit::writer::write_cold_unit;
use archiver::ledger::SourceTier;
use archiver::model::{AuxFacet, Entry, StagePayload};
use serde_json::json;

/// 读取当前进程的峰值常驻内存（`VmHWM`，单位 KB）。Linux-only，零依赖
/// （直接解析 `/proc/self/status`，不引入 `jemalloc`/`dhat` 之类额外
/// crate——阶段性回归护栏用途，足够）。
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

/// 构造一个合成 session：`entry_count` 个 entry，每个 entry 的
/// `messages` 数组含 `messages_per_entry` 条消息，其中 `repeat_ratio`
/// 比例的消息内容是共享的高重复文本（模拟真实场景里的系统提示/工具定义
/// 反复出现），其余是各自独立的大段文本（模拟真实用户/助手对话内容，
/// 保证测试确实覆盖了「总原始 JSON 若干十 MB」的量级，而不是全靠重复
/// 内容的去重把体积吃掉）。
fn build_synthetic_session(entry_count: usize, messages_per_entry: usize) -> Vec<Entry> {
    // 共享的大段文本（模拟系统提示，约 50KB），所有 entry 都引用同一份。
    let shared_system_prompt = "SHARED_SYSTEM_PROMPT_".repeat(2000);

    (0..entry_count)
        .map(|entry_idx| {
            let messages: Vec<serde_json::Value> = (0..messages_per_entry)
                .map(|msg_idx| {
                    if msg_idx % 2 == 0 {
                        // 偶数位置：跨 entry 完全共享的内容（去重命中）。
                        json!({
                            "role": "system",
                            "content": shared_system_prompt,
                        })
                    } else {
                        // 奇数位置：本 entry 独有的大段文本（约 10KB，
                        // 不与其它 entry 重复，确保总量确实是几十 MB 级）。
                        json!({
                            "role": "user",
                            "content": format!("UNIQUE_CONTENT_entry{entry_idx}_msg{msg_idx}_{}", "x".repeat(10_000)),
                        })
                    }
                })
                .collect();

            Entry {
                id: format!("synthetic_entry_{entry_idx}"),
                session_id: Some("synthetic_session".to_string()),
                scalars: {
                    let mut m = serde_json::Map::new();
                    m.insert("started_at".to_string(), json!(1_700_000_000_000i64 + entry_idx as i64));
                    m.insert("status".to_string(), json!("completed"));
                    m
                },
                head_payload: json!({}),
                stages: vec![StagePayload {
                    stage: "client_request".to_string(),
                    attempt_index: -1,
                    payload: json!({"messages": messages}),
                }],
                aux: vec![AuxFacet {
                    source: "req-headers".to_string(),
                    text: "authorization: Bearer xxx".to_string(),
                }],
            }
        })
        .collect()
}

#[test]
fn writing_a_large_synthetic_session_keeps_peak_memory_bounded() {
    // 5000 条 message 分布在 100 个 entry 里（每 entry 50 条），总原始
    // JSON 体量：奇数位置 25 条 × 10KB ≈ 250KB/entry × 100 entry ≈ 25MB
    // 独有内容 + 偶数位置共享内容（去重后几乎免费）。
    let entries = build_synthetic_session(100, 50);
    let entry_count = entries.len();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("synthetic_large.db");

    let baseline_hwm = read_vm_hwm_kb();

    // 流式消费（见 writer.rs::write_cold_unit 文档）：即使这里的测试数据
    // 本身来自一个已在内存里的 Vec（合成数据，非真实流式读取场景），
    // 仍通过 `.into_iter()` 走流式接口，与生产路径（`db::hot::read_entry`
    // 逐条读取）保持同一套调用契约，避免测试和生产代码走不同的接口
    // 形状。
    let handle = write_cold_unit(
        &path,
        "synthetic_session",
        entries,
        SourceTier::Hot,
    )
    .expect("write_cold_unit should succeed on synthetic large session");

    let after_hwm = read_vm_hwm_kb();

    println!(
        "synthetic session: entries={}, source_bytes={}, cold_unit_bytes={}, compression_ratio={:?}",
        entry_count,
        handle.stats.source_bytes,
        handle.stats.cold_unit_bytes,
        handle.stats.compression_ratio()
    );

    // 去重生效：唯一对象数应远小于「entry 数 × messages_per_entry」
    // （偶数位置的共享内容应该被完全去重掉，只留 1 份）。
    let total_messages = entry_count * 50;
    assert!(
        handle.stats.unique_object_count < total_messages,
        "去重应显著减少唯一对象数：唯一={}, 总消息数={}",
        handle.stats.unique_object_count,
        total_messages
    );

    assert_eq!(handle.stats.collisions, 0, "碰撞数应为 0");

    if let (Some(baseline), Some(after)) = (baseline_hwm, after_hwm) {
        let delta_kb = after.saturating_sub(baseline);
        println!("VmHWM baseline={baseline}KB after={after}KB delta={delta_kb}KB");
        // 回归护栏（非精确验收）：25MB 独有内容 + 若干共享内容，若分块
        // 策略生效（8MB 阈值累积落盘），峰值增量应保持在几十 MB 量级，
        // 而不是暴涨到「把全部原始内容 + 全部去重表 + 全部中间副本
        // 都同时驻留」的数百 MB 级别。给足够宽松的上限（200MB）避免
        // 测试环境噪声导致假失败，重点是「不是无界增长」这个定性结论。
        assert!(
            delta_kb < 200 * 1024,
            "VmHWM 增量 {delta_kb}KB 超出合理上限，分块策略可能未生效（内存可能未随缓冲阈值封顶）"
        );
    } else {
        println!(
            "警告：/proc/self/status 不可用（非 Linux 环境？），跳过内存峰值断言，仅做功能性验证"
        );
    }
}

/// **Phase 2 复核 major 1 修复的回归护栏**：`read_cold_unit_entries` 的
/// 流式读取路径必须产出与 `read_cold_unit`（一次性物化）完全一致的结果
/// 集合，且过程中内存峰值增量应保持有界（不随 session 内 entry 数暴涨）。
/// 这是 Phase 3 强制校验闸门将要依赖的 API，必须先在这里验证其正确性 +
/// 内存特性，而不是等到 Phase 3 集成时才发现问题。
#[test]
fn read_cold_unit_entries_streams_and_matches_read_cold_unit_results() {
    use archiver::coldunit::reader::{read_cold_unit, read_cold_unit_entries};

    let entries = build_synthetic_session(100, 50);
    let entry_count = entries.len();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("streaming_read.db");
    write_cold_unit(
        &path,
        "synthetic_session",
        entries,
        SourceTier::Hot,
    )
    .expect("write_cold_unit should succeed");

    // 一次性物化版本作为地面真值。
    let whole = read_cold_unit(&path).expect("read_cold_unit should succeed");
    assert_eq!(whole.entries.len(), entry_count);

    // 流式版本：逐个 next() 取出，任意时刻只持有一个 AssembledEntry。
    let baseline_hwm = read_vm_hwm_kb();
    let reader = read_cold_unit_entries(&path).expect("read_cold_unit_entries should succeed");
    assert_eq!(reader.session_id(), "synthetic_session");

    let mut streamed_count = 0usize;
    for (idx, entry_result) in reader.enumerate() {
        let streamed_entry =
            entry_result.unwrap_or_else(|e| panic!("流式读取第 {idx} 个 entry 失败: {e}"));
        let whole_entry = whole
            .entries
            .iter()
            .find(|e| e.entry_id == streamed_entry.entry_id)
            .unwrap_or_else(|| panic!("一次性物化结果里找不到 entry {}", streamed_entry.entry_id));
        assert_eq!(
            &streamed_entry, whole_entry,
            "流式读取结果必须与一次性物化结果完全一致（entry_id={}）",
            streamed_entry.entry_id
        );
        streamed_count += 1;
        // 每个 entry 处理完立即被 drop（本次循环结束时 streamed_entry
        // 生命周期结束），验证「逐个处理完即丢弃」的流式契约。
    }
    assert_eq!(streamed_count, entry_count);

    let after_hwm = read_vm_hwm_kb();
    if let (Some(baseline), Some(after)) = (baseline_hwm, after_hwm) {
        let delta_kb = after.saturating_sub(baseline);
        println!("streaming read VmHWM baseline={baseline}KB after={after}KB delta={delta_kb}KB");
        // 回归护栏：流式读取 100-entry 合成 session（读侧 block 缓存容量
        // 有界，见 `BoundedBlockCache`）内存增量应保持在合理范围内，不应
        // 随 entry 数线性暴涨到「全部反序列化结果同时驻留」的量级。
        assert!(
            delta_kb < 200 * 1024,
            "流式读取 VmHWM 增量 {delta_kb}KB 超出合理上限，BlockCaches 容量上限可能未生效"
        );
    } else {
        println!("警告：/proc/self/status 不可用，跳过内存峰值断言，仅做功能性验证");
    }
}

#[test]
fn edge_case_boundary_values_survive_full_coldunit_pipeline() {
    // 承接 Phase 1 的 edge_cases.json：把边界 case 塞进一个假 session
    // 走一遍完整冷单元往返，断言类型等价保持、不做文本/数值归一化
    // （AC1 的边界 fixture 要求，本测试是 Phase 2 版本——覆盖去重+冷单元
    // 全链路，而不仅是 JSON 序列化库本身的行为）。
    let edge_cases_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("edge_cases.json");
    let edge_cases_text = std::fs::read_to_string(&edge_cases_path).unwrap();
    let edge_cases: serde_json::Value = serde_json::from_str(&edge_cases_text).unwrap();

    let entry = Entry {
        id: "edge_case_entry".to_string(),
        session_id: Some("edge_case_session".to_string()),
        scalars: serde_json::Map::new(),
        head_payload: json!({}),
        stages: vec![StagePayload {
            stage: "client_request".to_string(),
            attempt_index: -1,
            // 把边界值塞进 messages 数组的一个元素里，确保它们真的会走
            // message 级去重路径（而不仅是 skeleton 里的标量字段）。
            payload: json!({"messages": [{"role": "user", "edge_cases": edge_cases}]}),
        }],
        aux: vec![],
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("edge_case.db");
    write_cold_unit(
        &path,
        "edge_case_session",
        std::iter::once(entry.clone()),
        SourceTier::Hot,
    )
    .expect("write_cold_unit should succeed");

    let assembled =
        archiver::coldunit::reader::read_cold_unit(&path).expect("read_cold_unit should succeed");
    assert_eq!(assembled.entries.len(), 1);
    let assembled_entry = &assembled.entries[0];
    let assembled_stage = &assembled_entry.stages[0];

    let assembled_edge_cases = &assembled_stage.payload["messages"][0]["edge_cases"];
    assert!(
        archiver::verify::canonical_eq(assembled_edge_cases, &edge_cases),
        "边界值经过完整去重+冷单元往返后必须 canonical 相等（类型等价，不归一）\n原始: {edge_cases}\n重建: {assembled_edge_cases}"
    );

    // 额外显式断言几个关键边界点，避免 canonical_eq 通过掩盖细节问题。
    assert_ne!(
        assembled_edge_cases["int_one"], assembled_edge_cases["float_one"],
        "1 与 1.0 经完整冷单元往返后仍应保持类型区分"
    );
    let nfc = assembled_edge_cases["nfc_e_acute"].as_str().unwrap();
    let nfd = assembled_edge_cases["nfd_e_plus_combining_acute"]
        .as_str()
        .unwrap();
    assert_ne!(nfc, nfd, "NFC/NFD 不应在冷单元往返后被归一化坍缩");
}
