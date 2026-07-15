//! 冷单元容器格式（每 session 一个 SQLite 文件）+ 分块策略 + 读写。
pub mod blocks;
pub mod codec;
pub mod format;
pub mod reader;
pub mod writer;
