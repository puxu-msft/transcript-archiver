//! 归档器全局运行时配置。

use crate::memory_pressure::MemoryPressureConfig;

/// 归档器运行时配置。
#[derive(Debug, Clone, Default)]
pub struct Config {
    /// 基于系统/cgroup 可用比例与 PSI 的运行时压力策略。没有固定进程
    /// GiB 上限；相同程序会随容器限额和其它进程占用自适应。
    pub memory_pressure: MemoryPressureConfig,
}
