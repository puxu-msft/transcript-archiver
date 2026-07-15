//! 数据库访问层。Phase 0 只提供只读连接封装（`connection`）；
//! HOT/TIER-1/seal 专用读取逻辑留给后续 Phase。

pub mod connection;
