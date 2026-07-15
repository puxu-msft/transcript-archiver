//! CLI 入口，薄封装：解析参数、分派子命令、把内部错误转成友好的进程退出。

use archiver::cli::{run_status, Cli, Command};
use clap::Parser;

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();

    let cli = Cli::parse();
    match cli.command {
        Command::Status { db } => {
            let report = run_status(&db)?;
            println!("{report}");
        }
    }

    Ok(())
}
