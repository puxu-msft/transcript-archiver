//! 数据库访问层。
//!
//! - `connection`：只读连接封装（Phase 0）。
//! - `codec`：HOT/TIER-1 共享的 blob 解压/JSON 解码工具（Phase 1）。
//! - `hot`：HOT `history.db`（与 schema 相同的 TIER-1 `archive.db` 未
//!   compact 分支共用）读取逻辑（Phase 1）。
//! - `seal_reader`：TIER-1/TIER-2 共用的列式 seal（`sealed_column`/
//!   `sealed_meta`，v1/v2）读适配层（Phase 4）。
//! - `tier1`：TIER-1 `archive.db` 读取入口——直读分支复用 `hot`，
//!   `tier1_locator` 命中分支转发到 `seal_reader`（Phase 4）。

pub mod codec;
pub mod connection;
pub mod hot;
pub mod seal_reader;
pub mod tier1;
