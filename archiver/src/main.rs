//! CLI 入口，薄封装：解析参数、分派子命令、把内部错误转成友好的进程退出。

use archiver::cli::{Cli, Command, run_archive, run_dry_run, run_status};
use clap::Parser;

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
        } => {
            let report = run_archive(
                &hot_db,
                tier1_db.as_deref(),
                cutoff_ms,
                &cold_unit_dir,
                confirm,
            )?;
            println!(
                "archive: 已写冷单元 {} 个 session，已删除 {} 个 session，{} 个因跨层分裂被排除",
                report.archived_session_ids.len(),
                report.deleted_session_ids.len(),
                report.excluded_split_session_ids.len()
            );
            if !confirm {
                println!("（未传 --confirm，仅写冷单元 + 校验，未删除任何源数据）");
            }
        }
    }

    Ok(())
}
