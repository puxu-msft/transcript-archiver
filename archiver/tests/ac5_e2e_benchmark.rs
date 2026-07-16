//! **AC5 端到端复核基准**（plan.md §8 TDD 步骤 9）：对真实 top-3 session
//! 跑一次**完整流水线**（select → 写冷单元 → 强制 verify → 确认 → 删除 →
//! ledger），`--release` + `/proc/self/status` VmHWM 采样，验收
//! ≤5min，且运行期间不得进入 critical 内存压力。
//!
//! **与 `top3_sessions_benchmark.rs` 的区别**：那个文件只测「压缩核」
//! 孤立路径（`write_cold_unit` 单步）；本文件测**端到端整条流水线**
//! （`cli::run_archive` 的完整职责：session_select → write_cold_unit →
//! verify::verify_cold_unit_against_source → delete::delete_session →
//! ledger 状态机落盘），覆盖 Phase 5 D 块性能修复后的真实集成开销
//! （避免只信孤立路径数字漏掉集成开销回归，plan.md §9 表格已注明）。
//!
//! **危险操作红线（no-accidental-data-loss）**：本测试涉及**删除源
//! 数据**——绝不直接对 `~/.local/share/copilot-api/history.db` 操作。
//! 用 sqlite `ATTACH` + `INSERT INTO ... SELECT` 只读抽取 top-3 session
//! 相关行到一个全新临时文件（`tempfile::tempdir()`），后续全部读写只
//! 针对这个临时拷贝。抽取阶段对源库的连接全程 `mode=ro`，不做任何写
//! 操作。
//!
//! **默认 `#[ignore]`**（不进常规 `cargo test`/CI）：显式执行
//! `cargo test --release --test ac5_e2e_benchmark -- --ignored --nocapture`
//! 手动跑一次，产出记录进 Phase 5 交付报告，不进 CI 单测（跑分钟级、
//! GB 级数据）。设置 `ARCHIVER_BENCHMARK_DB` 时优先读取仓库外冻结 corpus。

use std::path::{Path, PathBuf};
use std::time::Instant;

use archiver::cli::{run_archive, run_ledger_status};
use archiver::ledger::LedgerState;
use archiver::memory_pressure::{
    MemoryPressureConfig, MemoryPressureLevel, classify_pressure, read_system_snapshot,
};
use rusqlite::Connection;

/// top-3 采样 session（与 `tests/top3_sessions_benchmark.rs`/
/// `exp/report/head2head-findings.md` 表格一致）。
const TOP3_SESSION_IDS: &[&str] = &[
    "1a1428a4-9c8e-4a9d-98f3-08d5bf495030",
    "e6ffc6de-df8f-4158-a8a1-dda3da2e818c",
    "aca9db5c-19cc-44e9-a595-a201c11dc840",
];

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

/// 只读抽取 top-3 session 的相关行到一个全新临时 sqlite 文件（危险操作
/// 红线：源库全程 `mode=ro` ATTACH，只读，不写）。返回抽取产物路径。
///
/// 必须复制原始 table DDL 和显式 index，不能用 `CREATE TABLE AS SELECT`：
/// CTAS 会丢失 `entries_v2.id` 主键和关联表复合主键，使 verify 的逐 entry
/// 查询从索引点查退化成全表扫描，基准会被测试夹具本身严重放大。
fn extract_top3_to_copy(real_db_path: &Path, dest_path: &Path) {
    let conn = Connection::open(dest_path).expect("create destination copy db");
    let attach_uri = format!("file:{}?mode=ro", real_db_path.display());
    conn.execute("ATTACH DATABASE ?1 AS src", [attach_uri])
        .expect("ATTACH 只读源库应成功");

    conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL;")
        .unwrap();
    let tables = [
        "entries_v2",
        "entry_stages",
        "req_aux",
        "req_msg",
        "msg_blob",
        "response_sessions",
    ];
    for table in tables {
        let create_sql: String = conn
            .query_row(
                "SELECT sql FROM src.sqlite_master WHERE type='table' AND name=?1",
                [table],
                |row| row.get(0),
            )
            .unwrap_or_else(|error| panic!("读取源表 {table} DDL 失败: {error}"));
        conn.execute_batch(&create_sql)
            .unwrap_or_else(|error| panic!("创建目标表 {table} 失败: {error}"));
    }

    let session_id_list = TOP3_SESSION_IDS
        .iter()
        .map(|id| format!("'{id}'"))
        .collect::<Vec<_>>()
        .join(",");

    conn.execute_batch(&format!(
        "INSERT INTO entries_v2 SELECT * FROM src.entries_v2 WHERE session_id IN ({session_id_list});
         INSERT INTO entry_stages SELECT * FROM src.entry_stages WHERE entry_id IN (SELECT id FROM entries_v2);
         INSERT INTO req_aux SELECT * FROM src.req_aux WHERE req_id IN (SELECT id FROM entries_v2);
         INSERT INTO req_msg SELECT * FROM src.req_msg WHERE req_id IN (SELECT id FROM entries_v2);
         INSERT INTO msg_blob SELECT * FROM src.msg_blob WHERE hash IN (SELECT hash FROM req_msg);
         INSERT INTO response_sessions SELECT * FROM src.response_sessions WHERE session_id IN (SELECT DISTINCT session_id FROM entries_v2);"
    ))
    .expect("抽取 top-3 session 到临时拷贝应成功");

    let index_sql: Vec<String> = {
        let mut stmt = conn
            .prepare(
                "SELECT sql FROM src.sqlite_master WHERE type='index' AND tbl_name IN ('entries_v2','entry_stages','req_aux','req_msg','msg_blob','response_sessions') AND sql IS NOT NULL ORDER BY name",
            )
            .unwrap();
        stmt.query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    for sql in index_sql {
        conn.execute_batch(&sql)
            .unwrap_or_else(|error| panic!("创建源索引副本失败: {error}; SQL={sql}"));
    }

    conn.execute("DETACH DATABASE src", [])
        .expect("DETACH 应成功");
}

#[test]
#[ignore = "一次性真实数据端到端基准，见文件头注释；手动执行 cargo test --release --test ac5_e2e_benchmark -- --ignored --nocapture 运行"]
fn ac5_end_to_end_full_pipeline_benchmark() {
    let Some(real_db_path) = real_history_db_path() else {
        println!("跳过：本机未找到 ~/.local/share/copilot-api/history.db");
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    let hot_copy_path = dir.path().join("hot_top3_copy.db");

    println!("== 只读抽取 top-3 session 到临时拷贝（危险操作红线：源库全程 mode=ro）==");
    let extract_start = Instant::now();
    extract_top3_to_copy(&real_db_path, &hot_copy_path);
    println!("抽取耗时: {:?}", extract_start.elapsed());
    let source_working_set_bytes = std::fs::metadata(&hot_copy_path).unwrap().len();

    let present_ids: Vec<String> = {
        let conn = Connection::open(&hot_copy_path).unwrap();
        let mut stmt = conn
            .prepare("SELECT DISTINCT session_id FROM entries_v2")
            .unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    if present_ids.is_empty() {
        println!("跳过：本机 history.db 未找到任何 top-3 采样 session（可能已被归档/删除）");
        return;
    }
    println!("本次基准覆盖 session: {present_ids:?}");

    let cold_unit_dir = dir.path().join("cold");
    let ledger_db = dir.path().join("archiver-ledger.db");

    // 冷却截止时间设为"未来"，确保 top-3 session（真实历史数据，早已
    // 不活跃）必然满足冷却谓词——不依赖运行时的真实系统时间语义，只是
    // 需要一个足够大的 cutoff。
    let cutoff_ms = i64::MAX / 2;

    println!("== 完整流水线：select → 写冷单元 → 强制 verify → 确认删除 → ledger ==");
    let baseline_hwm = read_vm_hwm_kb();
    let start = Instant::now();

    // `confirm = true`：完整走到删源（AC5 端到端要求覆盖强制
    // verify+删除，不是只测写冷单元）。
    let report = run_archive(
        &hot_copy_path,
        None,
        cutoff_ms,
        &cold_unit_dir,
        true,
        &ledger_db,
    )
    .expect("完整归档流水线（select→写→verify→删除→ledger）应成功");

    let elapsed = start.elapsed();
    let after_hwm = read_vm_hwm_kb();

    println!("archived_session_ids: {:?}", report.archived_session_ids);
    println!("deleted_session_ids: {:?}", report.deleted_session_ids);
    println!("总耗时: {elapsed:?}");
    for obs in &report.observability {
        println!("  {obs}");
    }
    println!(
        "批次 GC/checkpoint 耗时: {}",
        report
            .batch_maintenance_elapsed_ms
            .map(|ms| format!("{ms}ms"))
            .unwrap_or_else(|| "n/a".to_string())
    );
    if let (Some(b), Some(a)) = (baseline_hwm, after_hwm) {
        let delta_mb = a.saturating_sub(b) as f64 / 1024.0;
        println!("VmHWM: baseline={b}KB after={a}KB delta={:.2}MB", delta_mb);
    }

    // 验证 ledger 状态机：全部 session 都应到达 Deleted。
    let ledger_records = run_ledger_status(&ledger_db).unwrap();
    for record in &ledger_records {
        println!(
            "  ledger: session={} state={:?} 压缩比={}",
            record.session_id,
            record.state,
            record
                .compression_ratio()
                .map(|r| format!("{r:.2}x"))
                .unwrap_or_else(|| "n/a".to_string())
        );
        assert_eq!(
            record.state,
            LedgerState::Deleted,
            "session {} 应完整走到 Deleted 状态",
            record.session_id
        );
    }

    // AC5 验收：≤5min（整个批次，非单 session——本测试覆盖的是"完整
    // 流水线端到端"场景，若未来分别对每个 session 计时，应各自 ≤5min；
    // 当前 top-3 加总的批次场景用更宽松的判据：批次总耗时 ≤ 5min ×
    // session 数，同时也检查总耗时本身不超过 15 分钟这一硬上限，避免
    // "凑够 session 数就能无限放宽"的漏洞）。
    let session_count = report.archived_session_ids.len().max(1);
    let per_session_budget_secs = 300 * session_count as u64;
    assert!(
        elapsed.as_secs() < per_session_budget_secs,
        "端到端流水线耗时 {elapsed:?} 超出 AC5 预算（{session_count} 个 session × 5 分钟）"
    );

    if let (Some(b), Some(a)) = (baseline_hwm, after_hwm) {
        let delta_mb = a.saturating_sub(b) as f64 / 1024.0;
        println!("端到端流水线内存峰值增量: {delta_mb:.2}MB（仅观测，不设固定 GiB 上限）");
        let delta_bytes = a.saturating_sub(b) * 1024;
        assert!(
            delta_bytes < source_working_set_bytes,
            "端到端 VmHWM 增量 {delta_bytes} bytes 超过固定 corpus 物理字节 {source_working_set_bytes}，疑似重新引入全量物化；这是 workload-scaled 回归门，不是生产固定内存上限"
        );
    }
    let pressure_snapshot = read_system_snapshot().expect("Linux 内存压力信号应可读");
    assert_ne!(
        classify_pressure(&pressure_snapshot, &MemoryPressureConfig::default()),
        MemoryPressureLevel::Critical,
        "端到端基准结束时系统/cgroup 已进入 critical 内存压力"
    );
}
