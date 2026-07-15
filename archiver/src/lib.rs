//! archiver library: history.db archive-compressor internals.
//!
//! Phase 0 只提供最基础的骨架：只读 sqlite 连接封装 + CLI 组装所需的类型。
//! 后续 Phase 会在这里逐步补齐 db/model/dedup/coldunit 等模块。

pub mod cli;
pub mod config;
pub mod db;
