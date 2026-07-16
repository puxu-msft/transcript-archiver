use archiver::memory_pressure::{
    MemoryPressureConfig, MemoryPressureGate, MemoryPressureLevel, MemoryPressureSnapshot,
    classify_pressure, read_system_snapshot, recommended_parallelism,
};

fn snapshot(available: u64, total: u64) -> MemoryPressureSnapshot {
    MemoryPressureSnapshot {
        host_available_bytes: Some(available),
        host_total_bytes: Some(total),
        cgroup_current_bytes: None,
        cgroup_max_bytes: None,
        cgroup_high_bytes: None,
        cgroup_available_ratio: None,
        cgroup_high_exceeded: false,
        psi_some_avg10: Some(0.0),
        psi_full_avg10: Some(0.0),
        cgroup_high_events_delta: 0,
        cgroup_max_events_delta: 0,
        cgroup_oom_events_delta: 0,
    }
}

#[test]
fn pressure_classification_scales_with_available_ratio_not_fixed_process_bytes() {
    let config = MemoryPressureConfig::default();
    let normal = snapshot(24 * 1024_u64.pow(3), 32 * 1024_u64.pow(3));
    let elevated = snapshot(5 * 1024_u64.pow(3), 32 * 1024_u64.pow(3));
    let critical = snapshot(2 * 1024_u64.pow(3), 32 * 1024_u64.pow(3));

    assert_eq!(
        classify_pressure(&normal, &config),
        MemoryPressureLevel::Normal
    );
    assert_eq!(
        classify_pressure(&elevated, &config),
        MemoryPressureLevel::Elevated
    );
    assert_eq!(
        classify_pressure(&critical, &config),
        MemoryPressureLevel::Critical
    );
}

#[test]
fn finite_cgroup_limit_takes_precedence_over_host_headroom() {
    let config = MemoryPressureConfig::default();
    let mut constrained = snapshot(24 * 1024_u64.pow(3), 32 * 1024_u64.pow(3));
    constrained.cgroup_current_bytes = Some(7_500 * 1024 * 1024);
    constrained.cgroup_max_bytes = Some(8 * 1024_u64.pow(3));

    assert_eq!(
        classify_pressure(&constrained, &config),
        MemoryPressureLevel::Critical
    );
}

#[test]
fn psi_can_raise_pressure_before_capacity_is_exhausted() {
    let config = MemoryPressureConfig::default();
    let mut stalled = snapshot(24 * 1024_u64.pow(3), 32 * 1024_u64.pow(3));
    stalled.psi_some_avg10 = Some(config.critical_psi_some_avg10);

    assert_eq!(
        classify_pressure(&stalled, &config),
        MemoryPressureLevel::Critical
    );
}

#[test]
fn elevated_pressure_reduces_new_session_concurrency() {
    assert_eq!(recommended_parallelism(MemoryPressureLevel::Normal, 8), 8);
    assert_eq!(recommended_parallelism(MemoryPressureLevel::Elevated, 8), 4);
    assert_eq!(recommended_parallelism(MemoryPressureLevel::Elevated, 3), 1);
    assert_eq!(recommended_parallelism(MemoryPressureLevel::Critical, 8), 0);
}

#[test]
fn linux_system_probe_reports_capacity_or_psi_signal() {
    let snapshot = read_system_snapshot().unwrap();
    assert!(snapshot.host_total_bytes.unwrap_or(0) > 0);
    assert!(snapshot.host_available_bytes.unwrap_or(0) > 0);
    assert_ne!(
        classify_pressure(&snapshot, &MemoryPressureConfig::default()),
        MemoryPressureLevel::Unknown
    );
}

#[test]
fn adaptive_gate_blocks_new_work_at_elevated_pressure_and_resumes_after_permit_drop() {
    let config = MemoryPressureConfig {
        elevated_available_ratio: 1.0,
        critical_available_ratio: 0.0,
        elevated_psi_some_avg10: f64::INFINITY,
        critical_psi_some_avg10: f64::INFINITY,
        elevated_psi_full_avg10: f64::INFINITY,
        critical_psi_full_avg10: f64::INFINITY,
        ..MemoryPressureConfig::default()
    };
    let gate = MemoryPressureGate::system(4, config);
    let first = gate.acquire().unwrap();
    let second = gate.acquire().unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let worker_gate = gate.clone();
    let worker = std::thread::spawn(move || {
        let permit = worker_gate.acquire().unwrap();
        sender.send(()).unwrap();
        drop(permit);
    });

    assert!(
        receiver
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err(),
        "elevated 压力下 max=4 应只允许 2 个新 session 并发"
    );
    drop(first);
    receiver
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    drop(second);
    worker.join().unwrap();
}

#[test]
fn adaptive_gate_rejects_new_work_at_critical_pressure() {
    let config = MemoryPressureConfig {
        critical_available_ratio: 1.0,
        critical_psi_some_avg10: f64::INFINITY,
        critical_psi_full_avg10: f64::INFINITY,
        ..MemoryPressureConfig::default()
    };
    let gate = MemoryPressureGate::system(4, config);
    assert!(gate.acquire().is_err());
}
