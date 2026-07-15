//! 全局配置占位。
//!
//! Phase 0 只需要落好形状，避免后续 Phase（尤其 Phase 2 的内存有界去重、
//! Phase 3 的删源阈值）到时候还要改公共 CLI 参数的形状。真正生效的字段
//! 会在对应 Phase 补齐。

/// 归档器运行时配置。
///
/// 目前只有内存上限占位字段（NFR2/R2 要求内存有界，真正的执行逻辑在
/// Phase 2 落地）；后续 Phase 会陆续补充冷却窗口阈值、object_block 分块
/// 阈值等字段。
#[derive(Debug, Clone)]
pub struct Config {
    /// 单次归档操作的内存峰值软上限（字节）。
    ///
    /// Phase 0 仅作为占位，未在任何路径生效；Phase 2 起的流式/分块实现
    /// 会引用它作为 object_block 缓冲、去重表等的参考阈值。
    pub memory_limit_bytes: u64,
}

impl Default for Config {
    fn default() -> Self {
        // 默认 4 GiB，对齐 spec AC5 的内存峰值验收上限。
        Self {
            memory_limit_bytes: 4 * 1024 * 1024 * 1024,
        }
    }
}
