//! archiver library: history.db archive-compressor internals.
//!
//! Phase 0 提供了基础骨架：只读 sqlite 连接封装 + CLI 组装所需的类型。
//! Phase 1 补齐了 HOT/legacy 解析 → Entry 模型 + 无损往返验证（不去重、
//! 不删源）。Phase 2 补齐了去重核（`dedup`）+ 冷单元格式（`coldunit`）+
//! sse 列式编解码（`sse`）——message 级内容寻址去重 + 易失标记无损归一 +
//! 分块压缩容器，产出可独立解压验证的冷单元文件，但**尚不删源**（FR5/
//! Phase 3 的职责）。

pub mod cli;
pub mod coldunit;
pub mod config;
pub mod db;
pub mod dedup;
pub mod ledger;
pub mod model;
pub mod normalize;
pub mod sse;
pub mod verify;
