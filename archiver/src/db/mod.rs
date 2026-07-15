//! 数据库访问层。
//!
//! - `connection`：只读连接封装（Phase 0）。
//! - `codec`：HOT/TIER-1 共享的 blob 解压/JSON 解码工具（Phase 1）。
//! - `hot`：HOT `history.db`（与 schema 相同的 TIER-1 `archive.db` 未
//!   compact 分支共用）读取逻辑（Phase 1）。
//! TIER-1 locator 分支、TIER-2 seal 读适配层留给 Phase 4。

pub mod codec;
pub mod connection;
pub mod hot;
