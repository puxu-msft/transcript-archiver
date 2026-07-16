//! CLI 入口，薄封装：解析参数、分派子命令、把内部错误转成友好的进程退出。

use archiver::cli::{
    Cli, Command, default_parallel_jobs, run_archive_legacy_parallel, run_archive_orphans,
    run_archive_parallel, run_dry_run, run_ledger_status, run_merge_archive, run_resume,
    run_status, run_verify_integrity,
};
use clap::Parser;

use archiver::config::Config;
use archiver::memory_pressure::system_pressure_summary;

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    let cli = Cli::parse();
    match cli.command {
        Command::Status { db } => {
            let report = run_status(&db)?;
            println!("{report}");
        }
        Command::DryRun {
            hot_db,
            tier1_db,
            cutoff_ms,
        } => {
            let report = run_dry_run(&hot_db, tier1_db.as_deref(), cutoff_ms)?;
            println!(
                "dry-run: {} 个 session 满足冷却谓词，{} 个因跨层分裂被排除（让渡给 Phase 4）",
                report.session_reports.len(),
                report.excluded_split_session_ids.len()
            );
            for session_report in &report.session_reports {
                println!(
                    "  session={} entries={} stages={} req_aux={} 预计msg_blob孤儿={:?}行/{:?}字节 response_sessions孤儿={:?}行",
                    session_report.session_id,
                    session_report.entry_count,
                    session_report.entry_stage_row_count,
                    session_report.req_aux_row_count,
                    session_report.estimated_msg_blob_orphan_rows,
                    session_report.estimated_msg_blob_orphan_bytes,
                    session_report.estimated_response_sessions_rows,
                );
            }
        }
        Command::Archive {
            hot_db,
            tier1_db,
            cutoff_ms,
            cold_unit_dir,
            confirm,
            ledger_db,
            jobs,
        } => {
            let ledger_db = ledger_db.unwrap_or_else(|| cold_unit_dir.join("archiver-ledger.db"));
            let jobs = jobs.unwrap_or_else(default_parallel_jobs);
            println!(
                "archive: 最大并行度 --jobs={jobs}；运行时会按 MemAvailable、cgroup 余量和 PSI 自动降载，critical 时停止新 session"
            );
            println!(
                "archive: 内存压力 {}",
                system_pressure_summary(&Config::default().memory_pressure)?
            );
            let (report, failures) = run_archive_parallel(
                &hot_db,
                tier1_db.as_deref(),
                cutoff_ms,
                &cold_unit_dir,
                confirm,
                &ledger_db,
                jobs,
            )?;
            println!(
                "archive: 已写冷单元 {} 个 session，已删除 {} 个 session，{} 个因幂等重入被跳过，{} 个因跨层分裂被排除，{} 个失败",
                report.archived_session_ids.len(),
                report.deleted_session_ids.len(),
                report.skipped_already_done_session_ids.len(),
                report.excluded_split_session_ids.len(),
                failures.len(),
            );
            for obs in &report.observability {
                println!("  {obs}");
            }
            if !failures.is_empty() {
                println!("失败的 session（未中止整批，已跳过，可对 ledger 状态重跑恢复）:");
                for failure in &failures {
                    println!("  {failure}");
                }
            }
            if !confirm {
                println!("（未传 --confirm，仅写冷单元 + 校验，未删除任何源数据）");
            }
        }
        Command::LedgerStatus { ledger_db } => {
            let records = run_ledger_status(&ledger_db)?;
            println!("ledger 共 {} 条记录:", records.len());
            for record in &records {
                println!(
                    "  session={} state={:?} source_tier={:?} 压缩比={} 冷单元={}",
                    record.session_id,
                    record.state,
                    record.source_tier,
                    record
                        .compression_ratio()
                        .map(|r| format!("{r:.2}x"))
                        .unwrap_or_else(|| "n/a".to_string()),
                    record.cold_unit_path,
                );
            }
        }
        Command::Resume {
            hot_db,
            tier1_db,
            cold_unit_dir,
            ledger_db,
            confirm,
        } => {
            let ledger_db = ledger_db.unwrap_or_else(|| cold_unit_dir.join("archiver-ledger.db"));
            let report = run_resume(
                &hot_db,
                tier1_db.as_deref(),
                &cold_unit_dir,
                &ledger_db,
                confirm,
            )?;
            println!(
                "resume: 已推进 {} 个 session（其中 {} 个跳过，{} 个新删除）",
                report.archived_session_ids.len(),
                report.skipped_already_done_session_ids.len(),
                report.deleted_session_ids.len()
            );
        }
        Command::ArchiveLegacy {
            hot_db,
            tier1_db,
            tier2_dir,
            cold_unit_dir,
            ledger_db,
            confirm,
            jobs,
        } => {
            let ledger_db = ledger_db.unwrap_or_else(|| cold_unit_dir.join("archiver-ledger.db"));
            let jobs = jobs.unwrap_or_else(default_parallel_jobs);
            println!(
                "archive-legacy: 最大并行度 --jobs={jobs}；运行时会按 MemAvailable、cgroup 余量和 PSI 自动降载，critical 时停止新 session"
            );
            println!(
                "archive-legacy: 内存压力 {}",
                system_pressure_summary(&Config::default().memory_pressure)?
            );
            let (report, failures) = run_archive_legacy_parallel(
                &hot_db,
                &tier1_db,
                &tier2_dir,
                &cold_unit_dir,
                &ledger_db,
                confirm,
                jobs,
            )?;
            println!(
                "archive-legacy: 处理 {} 个遗留/分裂 session（{} 个因幂等重入被跳过，{} 个失败）",
                report.processed_session_ids.len(),
                report.skipped_already_done_session_ids.len(),
                failures.len(),
            );
            for r in &report.session_reports {
                println!(
                    "  session={} hot={} tier1={} tier2={} 跨层重复={} 压缩比={} 碰撞数={} 已删源={}",
                    r.session_id,
                    r.hot_count,
                    r.tier1_count,
                    r.tier2_count,
                    r.cross_tier_duplicate_count,
                    r.compression_ratio
                        .map(|c| format!("{c:.2}x"))
                        .unwrap_or_else(|| "n/a".to_string()),
                    r.collisions,
                    r.deleted,
                );
            }
            if !failures.is_empty() {
                println!("失败的 session（未中止整批，已跳过，可对 ledger 状态重跑恢复）:");
                for failure in &failures {
                    println!("  {failure}");
                }
            }
            if !confirm {
                println!("（未传 --confirm，仅写冷单元 + 多源校验，未删除任何源数据/seal 文件）");
            }
        }
        Command::ArchiveOrphans {
            hot_db,
            cutoff_ms,
            cold_unit_dir,
            confirm,
            ledger_db,
        } => {
            let ledger_db = ledger_db.unwrap_or_else(|| cold_unit_dir.join("archiver-ledger.db"));
            let report =
                run_archive_orphans(&hot_db, cutoff_ms, &cold_unit_dir, confirm, &ledger_db)?;
            if report.orphan_entry_count == 0 {
                println!("archive-orphans: 没有满足冷却谓词的孤儿 entry（session_id 为 NULL/空字符串），无需处理");
            } else {
                println!(
                    "archive-orphans: {} 个孤儿 entry 分成 {} 条会话链，已归档 {} 条（{} 条因幂等重入被跳过），已删除={}",
                    report.orphan_entry_count,
                    report.group_count,
                    report.archived_generated_session_ids.len(),
                    report.skipped_already_done_generated_session_ids.len(),
                    report.deleted,
                );
                for generated_id in &report.archived_generated_session_ids {
                    println!("  链={generated_id}（生成 id，原始 session_id 为 NULL/空字符串）");
                }
                for obs in &report.observability {
                    println!("  {obs}");
                }
                if !confirm {
                    println!("（未传 --confirm，仅写冷单元 + 校验，未删除任何源数据）");
                }
            }
        }
        Command::VerifyIntegrity { cold_unit } => {
            let report = run_verify_integrity(&cold_unit)?;
            println!(
                "verify-integrity: 通过。format_version={} object_block={} object_index={} manifest_block={} sse_block={}",
                report.format_version,
                report.object_block_count,
                report.object_index_count,
                report.manifest_block_count,
                report.sse_block_count,
            );
        }
        Command::MergeArchive {
            sources,
            dest,
            jobs,
        } => {
            let jobs = jobs.unwrap_or_else(default_parallel_jobs);
            println!(
                "merge-archive: 合并 {} 个 source 目录到 dest={}，最大并行度 --jobs={jobs}",
                sources.len(),
                dest.display(),
            );
            let (report, failures, merged_ledger_count) =
                run_merge_archive(&sources, &dest, jobs)?;
            println!(
                "merge-archive: 已合并 {} 个 session（{} 个因幂等重入被跳过，{} 个失败），ledger 合并 {} 条记录",
                report.processed_session_ids.len(),
                report.skipped_already_merged_session_ids.len(),
                failures.len(),
                merged_ledger_count,
            );
            for session_report in &report.session_reports {
                println!(
                    "  session={} entries={} 跨源重复={} 压缩比={} 碰撞数={}",
                    session_report.session_id,
                    session_report.entry_count,
                    session_report.cross_source_duplicate_count,
                    session_report
                        .compression_ratio
                        .map(|c| format!("{c:.2}x"))
                        .unwrap_or_else(|| "n/a".to_string()),
                    session_report.collisions,
                );
            }
            if !failures.is_empty() {
                println!("失败的 session（未中止整批，已跳过，可重跑恢复）:");
                for failure in &failures {
                    println!("  {failure}");
                }
            }
        }
    }

    Ok(())
}
