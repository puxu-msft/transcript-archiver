//! archiver library: history.db archive-compressor internals.
//!
//! Phase 0 提供了基础骨架：只读 sqlite 连接封装 + CLI 组装所需的类型。
//! Phase 1 补齐了 HOT/legacy 解析 → Entry 模型 + 无损往返验证（不去重、
//! 不删源）。后续 Phase 会继续在这里补齐 dedup/coldunit 等模块。

pub mod cli;
pub mod config;
pub mod db;
pub mod model;
pub mod normalize;
pub mod verify;
