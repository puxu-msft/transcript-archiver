//! message/tool/system_block 语义单元类型。
//!
//! **Phase 1 占位**：Phase 1 阶段整份 stage payload 当作一个不透明的
//! `serde_json::Value` 树处理（不拆分 message 级结构），因为 Phase 1 的目标
//! 只是「无损解析 + 往返验证」，还没有引入去重。真正的 message/tool/
//! system_block 拆分与去重粒度定义（FR2/D3）留给 Phase 2 的
//! `dedup`/`coldunit` 模块实现，本文件届时会补上具体类型定义。
