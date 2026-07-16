//! Linux 运行时内存压力探测与跨 session 自适应并发门。
//!
//! 固定进程 RSS 上限无法表达「同一台机器上其它服务正在占用多少内存」，也
//! 无法识别 cgroup 限额。这里组合三类实时信号：主机 `MemAvailable`、当前
//! cgroup v2 的剩余额度和 PSI memory stall。容量按比例分类，避免把某个
//! 固定 GiB 数当成所有机器的运行时边界。

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPressureLevel {
    Normal,
    Elevated,
    Critical,
    Unknown,
}

impl std::fmt::Display for MemoryPressureLevel {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value = match self {
            Self::Normal => "normal",
            Self::Elevated => "elevated",
            Self::Critical => "critical",
            Self::Unknown => "unknown",
        };
        formatter.write_str(value)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MemoryPressureSnapshot {
    pub host_available_bytes: Option<u64>,
    pub host_total_bytes: Option<u64>,
    pub cgroup_current_bytes: Option<u64>,
    pub cgroup_max_bytes: Option<u64>,
    pub cgroup_high_bytes: Option<u64>,
    /// 当前 cgroup 到 cgroup v2 根之间所有有限 `memory.max` 的最紧剩余比例。
    pub cgroup_available_ratio: Option<f64>,
    /// 当前 cgroup 或任一祖先已达到有限 `memory.high`。
    pub cgroup_high_exceeded: bool,
    pub psi_some_avg10: Option<f64>,
    pub psi_full_avg10: Option<f64>,
    pub cgroup_high_events_delta: u64,
    pub cgroup_max_events_delta: u64,
    pub cgroup_oom_events_delta: u64,
}

impl MemoryPressureSnapshot {
    pub fn effective_available_ratio(&self) -> Option<f64> {
        let host_ratio = match (self.host_available_bytes, self.host_total_bytes) {
            (Some(available), Some(total)) if total > 0 => Some(available as f64 / total as f64),
            _ => None,
        };
        let cgroup_ratio = self.cgroup_available_ratio.or(
            match (self.cgroup_current_bytes, self.cgroup_max_bytes) {
                (Some(current), Some(maximum)) if maximum > 0 => {
                    Some(maximum.saturating_sub(current) as f64 / maximum as f64)
                }
                _ => None,
            },
        );
        match (host_ratio, cgroup_ratio) {
            (Some(host), Some(cgroup)) => Some(host.min(cgroup)),
            (Some(host), None) => Some(host),
            (None, Some(cgroup)) => Some(cgroup),
            (None, None) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct MemoryPressureConfig {
    pub elevated_available_ratio: f64,
    pub critical_available_ratio: f64,
    pub elevated_psi_some_avg10: f64,
    pub critical_psi_some_avg10: f64,
    pub elevated_psi_full_avg10: f64,
    pub critical_psi_full_avg10: f64,
    pub resample_interval: Duration,
}

impl Default for MemoryPressureConfig {
    fn default() -> Self {
        Self {
            elevated_available_ratio: 0.20,
            critical_available_ratio: 0.10,
            elevated_psi_some_avg10: 2.0,
            critical_psi_some_avg10: 10.0,
            elevated_psi_full_avg10: 0.2,
            critical_psi_full_avg10: 1.0,
            resample_interval: Duration::from_millis(250),
        }
    }
}

pub fn classify_pressure(
    snapshot: &MemoryPressureSnapshot,
    config: &MemoryPressureConfig,
) -> MemoryPressureLevel {
    let ratio = snapshot.effective_available_ratio();
    let cgroup_high_crossed = snapshot.cgroup_high_exceeded
        || matches!(
            (snapshot.cgroup_current_bytes, snapshot.cgroup_high_bytes),
            (Some(current), Some(high)) if current >= high
        );
    let critical = snapshot.cgroup_max_events_delta > 0
        || snapshot.cgroup_oom_events_delta > 0
        || ratio.is_some_and(|value| value <= config.critical_available_ratio)
        || snapshot
            .psi_some_avg10
            .is_some_and(|value| value >= config.critical_psi_some_avg10)
        || snapshot
            .psi_full_avg10
            .is_some_and(|value| value >= config.critical_psi_full_avg10);
    if critical {
        return MemoryPressureLevel::Critical;
    }

    let elevated = snapshot.cgroup_high_events_delta > 0
        || cgroup_high_crossed
        || ratio.is_some_and(|value| value <= config.elevated_available_ratio)
        || snapshot
            .psi_some_avg10
            .is_some_and(|value| value >= config.elevated_psi_some_avg10)
        || snapshot
            .psi_full_avg10
            .is_some_and(|value| value >= config.elevated_psi_full_avg10);
    if elevated {
        return MemoryPressureLevel::Elevated;
    }

    if ratio.is_some() || snapshot.psi_some_avg10.is_some() || snapshot.psi_full_avg10.is_some() {
        MemoryPressureLevel::Normal
    } else {
        MemoryPressureLevel::Unknown
    }
}

pub fn recommended_parallelism(level: MemoryPressureLevel, requested: usize) -> usize {
    let requested = requested.max(1);
    match level {
        MemoryPressureLevel::Normal => requested,
        MemoryPressureLevel::Elevated => (requested / 2).max(1),
        MemoryPressureLevel::Critical => 0,
        MemoryPressureLevel::Unknown => 1,
    }
}

#[derive(Debug, Error)]
pub enum MemoryPressureError {
    #[error("读取内存压力信号失败（{path}）: {source}")]
    Read {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("内存压力信号格式无效（{path}）: {detail}")]
    Parse { path: String, detail: String },
    #[error(
        "检测到 critical 内存压力，停止派发或继续当前归档阶段（effective_available_ratio={available_ratio:?}, psi_some_avg10={psi_some_avg10:?}, psi_full_avg10={psi_full_avg10:?}, cgroup_max_events_delta={cgroup_max_events_delta}, cgroup_oom_events_delta={cgroup_oom_events_delta}）；源数据未删除，可稍后 resume"
    )]
    Critical {
        available_ratio: Option<f64>,
        psi_some_avg10: Option<f64>,
        psi_full_avg10: Option<f64>,
        cgroup_max_events_delta: u64,
        cgroup_oom_events_delta: u64,
    },
}

#[derive(Debug, Clone, Copy, Default)]
struct CgroupEvents {
    high: u64,
    max: u64,
    oom: u64,
    oom_kill: u64,
}

#[derive(Debug)]
struct MonitorState {
    previous_events: Option<CgroupEvents>,
    last_sample: Option<(Instant, MemoryPressureSnapshot, MemoryPressureLevel)>,
}

#[derive(Debug)]
pub struct MemoryPressureMonitor {
    config: MemoryPressureConfig,
    state: Mutex<MonitorState>,
}

impl MemoryPressureMonitor {
    pub fn system(config: MemoryPressureConfig) -> Self {
        Self {
            config,
            state: Mutex::new(MonitorState {
                previous_events: None,
                last_sample: None,
            }),
        }
    }

    pub fn sample(
        &self,
    ) -> Result<(MemoryPressureSnapshot, MemoryPressureLevel), MemoryPressureError> {
        let mut state = self
            .state
            .lock()
            .expect("memory pressure monitor mutex poisoned");
        if let Some((sampled_at, snapshot, level)) = &state.last_sample
            && sampled_at.elapsed() < self.config.resample_interval
        {
            return Ok((snapshot.clone(), *level));
        }

        let mut snapshot = read_system_snapshot()?;
        let cgroup_dir = current_cgroup_v2_dir()?;
        let current_events = cgroup_dir
            .as_deref()
            .and_then(|dir| read_cgroup_events(&dir.join("memory.events")).ok());
        if let (Some(previous), Some(current)) = (state.previous_events, current_events) {
            snapshot.cgroup_high_events_delta = current.high.saturating_sub(previous.high);
            snapshot.cgroup_max_events_delta = current.max.saturating_sub(previous.max);
            snapshot.cgroup_oom_events_delta = current
                .oom
                .saturating_sub(previous.oom)
                .saturating_add(current.oom_kill.saturating_sub(previous.oom_kill));
        }
        state.previous_events = current_events;
        let level = classify_pressure(&snapshot, &self.config);
        state.last_sample = Some((Instant::now(), snapshot.clone(), level));
        Ok((snapshot, level))
    }

    pub fn ensure_not_critical(&self) -> Result<MemoryPressureLevel, MemoryPressureError> {
        let (snapshot, level) = self.sample()?;
        if level == MemoryPressureLevel::Critical {
            return Err(MemoryPressureError::Critical {
                available_ratio: snapshot.effective_available_ratio(),
                psi_some_avg10: snapshot.psi_some_avg10,
                psi_full_avg10: snapshot.psi_full_avg10,
                cgroup_max_events_delta: snapshot.cgroup_max_events_delta,
                cgroup_oom_events_delta: snapshot.cgroup_oom_events_delta,
            });
        }
        Ok(level)
    }

    pub fn config(&self) -> &MemoryPressureConfig {
        &self.config
    }
}

#[derive(Debug)]
struct GateState {
    active: usize,
    last_admission: Option<Instant>,
}

#[derive(Debug)]
pub struct MemoryPressureGate {
    monitor: Arc<MemoryPressureMonitor>,
    max_parallel: usize,
    state: Mutex<GateState>,
    changed: Condvar,
}

impl MemoryPressureGate {
    pub fn system(max_parallel: usize, config: MemoryPressureConfig) -> Arc<Self> {
        Arc::new(Self {
            monitor: Arc::new(MemoryPressureMonitor::system(config)),
            max_parallel: max_parallel.max(1),
            state: Mutex::new(GateState {
                active: 0,
                last_admission: None,
            }),
            changed: Condvar::new(),
        })
    }

    pub fn acquire(self: &Arc<Self>) -> Result<MemoryPressurePermit, MemoryPressureError> {
        loop {
            let (snapshot, level) = self.monitor.sample()?;
            let allowed = recommended_parallelism(level, self.max_parallel);
            if allowed == 0 {
                return Err(MemoryPressureError::Critical {
                    available_ratio: snapshot.effective_available_ratio(),
                    psi_some_avg10: snapshot.psi_some_avg10,
                    psi_full_avg10: snapshot.psi_full_avg10,
                    cgroup_max_events_delta: snapshot.cgroup_max_events_delta,
                    cgroup_oom_events_delta: snapshot.cgroup_oom_events_delta,
                });
            }

            let mut state = self
                .state
                .lock()
                .expect("memory pressure gate mutex poisoned");
            let ramp_ready = state.active == 0
                || state
                    .last_admission
                    .is_none_or(|last| last.elapsed() >= self.monitor.config.resample_interval);
            if state.active < allowed && ramp_ready {
                state.active += 1;
                state.last_admission = Some(Instant::now());
                return Ok(MemoryPressurePermit { gate: self.clone() });
            }
            let (next, _) = self
                .changed
                .wait_timeout(state, self.monitor.config.resample_interval)
                .expect("memory pressure gate condvar poisoned");
            drop(next);
        }
    }

    pub fn ensure_not_critical(&self) -> Result<MemoryPressureLevel, MemoryPressureError> {
        self.monitor.ensure_not_critical()
    }
}

pub struct MemoryPressurePermit {
    gate: Arc<MemoryPressureGate>,
}

impl Drop for MemoryPressurePermit {
    fn drop(&mut self) {
        let mut state = self
            .gate
            .state
            .lock()
            .expect("memory pressure gate mutex poisoned");
        state.active = state.active.saturating_sub(1);
        self.gate.changed.notify_all();
    }
}

pub fn read_system_snapshot() -> Result<MemoryPressureSnapshot, MemoryPressureError> {
    let (host_total_bytes, host_available_bytes) = read_meminfo(Path::new("/proc/meminfo"))?;
    let cgroup_dir = current_cgroup_v2_dir()?;
    let cgroup_capacity = cgroup_dir
        .as_deref()
        .map(read_cgroup_hierarchy_capacity)
        .transpose()?
        .unwrap_or_default();
    let pressure_path = cgroup_dir
        .as_deref()
        .map(|dir| dir.join("memory.pressure"))
        .filter(|path| path.is_file())
        .unwrap_or_else(|| PathBuf::from("/proc/pressure/memory"));
    let (psi_some_avg10, psi_full_avg10) = read_psi(&pressure_path).unwrap_or((None, None));

    Ok(MemoryPressureSnapshot {
        host_available_bytes: Some(host_available_bytes),
        host_total_bytes: Some(host_total_bytes),
        cgroup_current_bytes: cgroup_capacity.current_bytes,
        cgroup_max_bytes: cgroup_capacity.max_bytes,
        cgroup_high_bytes: cgroup_capacity.high_bytes,
        cgroup_available_ratio: cgroup_capacity.available_ratio,
        cgroup_high_exceeded: cgroup_capacity.high_exceeded,
        psi_some_avg10,
        psi_full_avg10,
        cgroup_high_events_delta: 0,
        cgroup_max_events_delta: 0,
        cgroup_oom_events_delta: 0,
    })
}

pub fn system_pressure_summary(
    config: &MemoryPressureConfig,
) -> Result<String, MemoryPressureError> {
    let snapshot = read_system_snapshot()?;
    let level = classify_pressure(&snapshot, config);
    Ok(format!(
        "level={level} effective_available={:.1}% host_available={:.1}GiB cgroup_current={} cgroup_max={} psi_some_avg10={} psi_full_avg10={}",
        snapshot.effective_available_ratio().unwrap_or(0.0) * 100.0,
        snapshot.host_available_bytes.unwrap_or(0) as f64 / 1024_f64.powi(3),
        format_optional_bytes(snapshot.cgroup_current_bytes),
        format_optional_bytes(snapshot.cgroup_max_bytes),
        format_optional_float(snapshot.psi_some_avg10),
        format_optional_float(snapshot.psi_full_avg10),
    ))
}

fn format_optional_bytes(value: Option<u64>) -> String {
    value
        .map(|bytes| format!("{:.1}GiB", bytes as f64 / 1024_f64.powi(3)))
        .unwrap_or_else(|| "unlimited/n/a".to_string())
}

fn format_optional_float(value: Option<f64>) -> String {
    value
        .map(|number| format!("{number:.2}"))
        .unwrap_or_else(|| "n/a".to_string())
}

#[derive(Debug, Default)]
struct CgroupCapacity {
    current_bytes: Option<u64>,
    max_bytes: Option<u64>,
    high_bytes: Option<u64>,
    available_ratio: Option<f64>,
    high_exceeded: bool,
}

fn read_cgroup_hierarchy_capacity(start: &Path) -> Result<CgroupCapacity, MemoryPressureError> {
    read_cgroup_hierarchy_capacity_from(start, Path::new("/sys/fs/cgroup"))
}

fn read_cgroup_hierarchy_capacity_from(
    start: &Path,
    root: &Path,
) -> Result<CgroupCapacity, MemoryPressureError> {
    let mut current_dir = Some(start);
    let mut tightest = CgroupCapacity::default();
    let mut tightest_ratio = f64::INFINITY;

    while let Some(dir) = current_dir {
        let current = read_u64_file_if_exists(&dir.join("memory.current"))?;
        let maximum = read_u64_file_if_exists(&dir.join("memory.max"))?;
        let high = read_u64_file_if_exists(&dir.join("memory.high"))?;

        if let (Some(current), Some(maximum)) = (current, maximum)
            && maximum > 0
        {
            let ratio = maximum.saturating_sub(current) as f64 / maximum as f64;
            if ratio < tightest_ratio {
                tightest_ratio = ratio;
                tightest.current_bytes = Some(current);
                tightest.max_bytes = Some(maximum);
                tightest.available_ratio = Some(ratio);
            }
        }
        if let (Some(current), Some(high)) = (current, high) {
            tightest.high_exceeded |= current >= high;
            if tightest.high_bytes.is_none_or(|existing| high < existing) {
                tightest.high_bytes = Some(high);
            }
        }

        if dir == root {
            break;
        }
        current_dir = dir.parent().filter(|parent| parent.starts_with(root));
    }

    if tightest.current_bytes.is_none() {
        tightest.current_bytes = read_u64_file_if_exists(&start.join("memory.current"))?;
    }
    Ok(tightest)
}

fn read_meminfo(path: &Path) -> Result<(u64, u64), MemoryPressureError> {
    let text = fs::read_to_string(path).map_err(|source| MemoryPressureError::Read {
        path: path.display().to_string(),
        source,
    })?;
    let mut total_kib: Option<u64> = None;
    let mut available_kib: Option<u64> = None;
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        match parts.next() {
            Some("MemTotal:") => total_kib = parts.next().and_then(|value| value.parse().ok()),
            Some("MemAvailable:") => {
                available_kib = parts.next().and_then(|value| value.parse().ok())
            }
            _ => {}
        }
    }
    match (total_kib, available_kib) {
        (Some(total), Some(available)) => Ok((total * 1024, available * 1024)),
        _ => Err(MemoryPressureError::Parse {
            path: path.display().to_string(),
            detail: "缺少 MemTotal 或 MemAvailable".to_string(),
        }),
    }
}

fn read_psi(path: &Path) -> Result<(Option<f64>, Option<f64>), MemoryPressureError> {
    let text = fs::read_to_string(path).map_err(|source| MemoryPressureError::Read {
        path: path.display().to_string(),
        source,
    })?;
    let mut some = None;
    let mut full = None;
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let kind = fields.next();
        let avg10 = fields
            .find_map(|field| field.strip_prefix("avg10="))
            .and_then(|value| value.parse::<f64>().ok());
        match kind {
            Some("some") => some = avg10,
            Some("full") => full = avg10,
            _ => {}
        }
    }
    Ok((some, full))
}

fn current_cgroup_v2_dir() -> Result<Option<PathBuf>, MemoryPressureError> {
    let path = Path::new("/proc/self/cgroup");
    let text = fs::read_to_string(path).map_err(|source| MemoryPressureError::Read {
        path: path.display().to_string(),
        source,
    })?;
    let relative = text.lines().find_map(|line| line.strip_prefix("0::"));
    Ok(relative.map(|relative| {
        let relative = relative.trim_start_matches('/');
        Path::new("/sys/fs/cgroup").join(relative)
    }))
}

fn read_u64_file(path: &Path) -> Result<Option<u64>, MemoryPressureError> {
    let text = fs::read_to_string(path).map_err(|source| MemoryPressureError::Read {
        path: path.display().to_string(),
        source,
    })?;
    let value = text.trim();
    if value == "max" {
        return Ok(None);
    }
    value
        .parse::<u64>()
        .map(Some)
        .map_err(|_| MemoryPressureError::Parse {
            path: path.display().to_string(),
            detail: format!("不是 u64 或 max: {value}"),
        })
}

fn read_u64_file_if_exists(path: &Path) -> Result<Option<u64>, MemoryPressureError> {
    if !path.exists() {
        return Ok(None);
    }
    read_u64_file(path)
}

fn read_cgroup_events(path: &Path) -> Result<CgroupEvents, MemoryPressureError> {
    let text = fs::read_to_string(path).map_err(|source| MemoryPressureError::Read {
        path: path.display().to_string(),
        source,
    })?;
    let mut events = CgroupEvents::default();
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        let key = fields.next().unwrap_or_default();
        let value = fields
            .next()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        match key {
            "high" => events.high = value,
            "max" => events.max = value,
            "oom" => events.oom = value,
            "oom_kill" => events.oom_kill = value,
            _ => {}
        }
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ancestor_finite_max_constrains_child_with_unlimited_max() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let child = root.join("slice").join("scope");
        std::fs::create_dir_all(&child).unwrap();

        for (path, current, maximum, high) in [
            (root.to_path_buf(), "700", "1000", "800"),
            (root.join("slice"), "600", "max", "max"),
            (child.clone(), "500", "max", "max"),
        ] {
            std::fs::write(path.join("memory.current"), current).unwrap();
            std::fs::write(path.join("memory.max"), maximum).unwrap();
            std::fs::write(path.join("memory.high"), high).unwrap();
        }

        let capacity = read_cgroup_hierarchy_capacity_from(&child, root).unwrap();
        assert_eq!(capacity.current_bytes, Some(700));
        assert_eq!(capacity.max_bytes, Some(1000));
        assert_eq!(capacity.available_ratio, Some(0.3));
        assert!(!capacity.high_exceeded);
    }
}
