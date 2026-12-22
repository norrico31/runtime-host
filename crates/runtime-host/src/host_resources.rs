use std::time::{Duration, Instant};
use std::{
    collections::HashMap,
    fs, io,
    path::{Path, PathBuf},
};

const CGROUP_ROOT: &str = "/sys/fs/cgroup";
const PROC_CGROUP: &str = "/proc/self/cgroup";
const PSI_MEMORY: &str = "/proc/pressure/memory";
const PSI_CPU: &str = "/proc/pressure/cpu";

#[derive(Debug, Clone, Default)]
pub struct PressureMetrics {
    pub some_avg10: Option<f64>,
    pub some_avg60: Option<f64>,
    pub some_avg300: Option<f64>,
    pub some_total_us: Option<u64>,

    pub full_avg10: Option<f64>,
    pub full_avg60: Option<f64>,
    pub full_avg300: Option<f64>,
    pub full_total_us: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct HostMemoryMetrics {
    pub current_bytes: Option<u64>,
    pub max_bytes: Option<u64>,

    pub anon_bytes: Option<u64>,
    pub file_bytes: Option<u64>,
    pub inactive_file_bytes: Option<u64>,
    pub active_file_bytes: Option<u64>,
    pub kernel_bytes: Option<u64>,

    pub oom: Option<u64>,
    pub oom_kill: Option<u64>,
    pub high: Option<u64>,
    pub max_events: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct HostCpuMetrics {
    pub usage_usec: Option<u64>,
    pub user_usec: Option<u64>,
    pub system_usec: Option<u64>,
    pub nr_periods: Option<u64>,
    pub nr_throttled: Option<u64>,
    pub throttled_usec: Option<u64>,

    pub quota_usec: Option<u64>,
    pub period_usec: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct HostResourceSnapshot {
    pub cgroup_path: PathBuf,
    pub memory: HostMemoryMetrics,
    pub cpu: HostCpuMetrics,
    pub memory_pressure: PressureMetrics,
    pub cpu_pressure: PressureMetrics,
}

fn read_file(path: &Path) -> Option<String> {
    fs::read_to_string(path).ok()
}

fn parse_key_values(contents: &str) -> HashMap<String, u64> {
    contents
        .lines()
        .filter_map(|line| {
            let mut parts = line.split_whitespace();
            let key = parts.next()?.to_string();
            let value = parts.next()?.parse::<u64>().ok()?;
            Some((key, value))
        })
        .collect()
}

fn read_optional_number(path: &Path) -> Option<u64> {
    let value = read_file(path)?;
    let value = value.trim();

    if value == "max" {
        return None;
    }

    value.parse().ok()
}

fn current_cgroup_path() -> io::Result<PathBuf> {
    let contents = fs::read_to_string(PROC_CGROUP)?;

    for line in contents.lines() {
        let Some((hierarchy, path)) = line.split_once("::") else {
            continue;
        };

        if hierarchy.trim() != "0" {
            continue;
        }

        let relative = path.trim_start_matches('/');

        if relative.split('/').any(|part| part == "..") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid cgroup path",
            ));
        }

        return Ok(Path::new(CGROUP_ROOT).join(relative));
    }

    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "Unified cgroup v2 entry not found",
    ))
}

fn read_memory_pressure(path: &Path) -> PressureMetrics {
    let Some(contents) = read_file(path) else {
        return PressureMetrics::default();
    };

    parse_pressure(&contents)
}

fn parse_pressure(contents: &str) -> PressureMetrics {
    let mut result = PressureMetrics::default();

    for line in contents.lines() {
        let mut parts = line.split_whitespace();
        let Some(kind) = parts.next() else {
            continue;
        };

        let mut values = HashMap::new();

        for item in parts {
            if let Some((key, value)) = item.split_once('=') {
                values.insert(key, value);
            }
        }

        let avg10 = values.get("avg10").and_then(|v| v.parse().ok());
        let avg60 = values.get("avg60").and_then(|v| v.parse().ok());
        let avg300 = values.get("avg300").and_then(|v| v.parse().ok());
        let total = values.get("total").and_then(|v| v.parse().ok());

        match kind {
            "some" => {
                result.some_avg10 = avg10;
                result.some_avg60 = avg60;
                result.some_avg300 = avg300;
                result.some_total_us = total;
            }
            "full" => {
                result.full_avg10 = avg10;
                result.full_avg60 = avg60;
                result.full_avg300 = avg300;
                result.full_total_us = total;
            }
            _ => {}
        }
    }

    result
}

pub fn read_snapshot() -> io::Result<HostResourceSnapshot> {
    let cgroup = current_cgroup_path()?;

    let memory_current = read_optional_number(&cgroup.join("memory.current"));
    let memory_max = read_optional_number(&cgroup.join("memory.max"));

    let memory_stat = read_file(&cgroup.join("memory.stat"))
        .map(|s| parse_key_values(&s))
        .unwrap_or_default();

    let memory_events = read_file(&cgroup.join("memory.events"))
        .map(|s| parse_key_values(&s))
        .unwrap_or_default();

    let cpu_stat = read_file(&cgroup.join("cpu.stat"))
        .map(|s| parse_key_values(&s))
        .unwrap_or_default();

    let cpu_max = read_file(&cgroup.join("cpu.max"));

    let (quota_usec, period_usec) = cpu_max
        .as_deref()
        .and_then(|value| {
            let mut parts = value.split_whitespace();
            let quota = parts.next()?;
            let period = parts.next()?.parse().ok()?;

            Some((
                if quota == "max" {
                    None
                } else {
                    quota.parse().ok()
                },
                Some(period),
            ))
        })
        .unwrap_or((None, None));

    let memory_pressure = read_memory_pressure(&Path::new(PSI_MEMORY));

    let cpu_pressure = read_memory_pressure(&Path::new(PSI_CPU));

    Ok(HostResourceSnapshot {
        cgroup_path: cgroup,

        memory: HostMemoryMetrics {
            current_bytes: memory_current,
            max_bytes: memory_max,
            anon_bytes: memory_stat.get("anon").copied(),
            file_bytes: memory_stat.get("file").copied(),
            inactive_file_bytes: memory_stat.get("inactive_file").copied(),
            active_file_bytes: memory_stat.get("active_file").copied(),
            kernel_bytes: memory_stat.get("kernel").copied(),
            oom: memory_events.get("oom").copied(),
            oom_kill: memory_events.get("oom_kill").copied(),
            high: memory_events.get("high").copied(),
            max_events: memory_events.get("max").copied(),
        },

        cpu: HostCpuMetrics {
            usage_usec: cpu_stat.get("usage_usec").copied(),
            user_usec: cpu_stat.get("user_usec").copied(),
            system_usec: cpu_stat.get("system_usec").copied(),
            nr_periods: cpu_stat.get("nr_periods").copied(),
            nr_throttled: cpu_stat.get("nr_throttled").copied(),
            throttled_usec: cpu_stat.get("throttled_usec").copied(),
            quota_usec,
            period_usec,
        },

        memory_pressure,
        cpu_pressure,
    })
}

#[derive(Debug, Clone)]
pub struct CpuUsageSample {
    /// Number of CPU cores consumed on average.
    pub usage_cores: f64,

    /// Percentage of the configured CPU quota, if limited.
    pub quota_usage_percent: Option<f64>,
}

#[derive(Default)]
pub struct CpuUsageTracker {
    previous_usage_usec: Option<u64>,
    previous_time: Option<Instant>,
}

impl CpuUsageTracker {
    pub fn update(&mut self, snapshot: &HostResourceSnapshot) -> Option<CpuUsageSample> {
        let now = Instant::now();
        let current_usage = snapshot.cpu.usage_usec?;

        let previous_usage = self.previous_usage_usec.replace(current_usage);
        let previous_time = self.previous_time.replace(now);

        let (Some(previous_usage), Some(previous_time)) = (previous_usage, previous_time) else {
            return None;
        };

        let elapsed = now.duration_since(previous_time).as_secs_f64();

        if elapsed <= 0.0 || current_usage < previous_usage {
            return None;
        }

        let delta_usec = current_usage - previous_usage;
        let elapsed_usec = elapsed * 1_000_000.0;

        let usage_cores = delta_usec as f64 / elapsed_usec;

        let quota_usage_percent = match (snapshot.cpu.quota_usec, snapshot.cpu.period_usec) {
            (Some(quota), Some(period)) if quota > 0 && period > 0 => {
                let allowed_cores = quota as f64 / period as f64;

                Some((usage_cores / allowed_cores) * 100.0)
            }
            _ => None,
        };

        Some(CpuUsageSample {
            usage_cores,
            quota_usage_percent,
        })
    }
}

fn mib(bytes: Option<u64>) -> String {
    match bytes {
        Some(value) => format!("{:.2}", value as f64 / 1_048_576.0),
        None => "unavailable".to_string(),
    }
}

pub fn spawn_periodic_observer(period: Duration) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(period);
        let mut cpu_tracker = CpuUsageTracker::default();

        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            interval.tick().await;

            match read_snapshot() {
                Ok(snapshot) => {
                    let cpu = cpu_tracker.update(&snapshot);

                    let pressure = classify_host_pressure(&snapshot, cpu.as_ref());

                    let cpu_text = match cpu {
                        Some(sample) => match sample.quota_usage_percent {
                            Some(percent) => format!(
                                "{:.2} cores, quota_usage={:.2}%",
                                sample.usage_cores, percent
                            ),
                            None => format!("{:.2} cores, quota=unlimited", sample.usage_cores),
                        },
                        None => "warming_up".to_string(),
                    };

                    println!(
                        "[host_resources] cgroup={} \
        memory_current_mib={} \
        memory_anon_mib={} \
        memory_file_mib={} \
        memory_limit_mib={} \
        cpu={} \
        memory_psi_some_avg10={:?} \
        memory_psi_full_avg10={:?} \
        cpu_psi_some_avg10={:?} \
        cpu_psi_full_avg10={:?} \
        oom={} \
        oom_kill={} \
        memory_pressure_level={:?} \
        cpu_pressure_level={:?} \
        overall_pressure_level={:?} \
        pressure_reasons={:?}",
                        snapshot.cgroup_path.display(),
                        mib(snapshot.memory.current_bytes),
                        mib(snapshot.memory.anon_bytes),
                        mib(snapshot.memory.file_bytes),
                        snapshot
                            .memory
                            .max_bytes
                            .map(|bytes| mib(Some(bytes)))
                            .unwrap_or_else(|| "unlimited".to_string()),
                        cpu_text,
                        snapshot.memory_pressure.some_avg10,
                        snapshot.memory_pressure.full_avg10,
                        snapshot.cpu_pressure.some_avg10,
                        snapshot.cpu_pressure.full_avg10,
                        snapshot.memory.oom.unwrap_or(0),
                        snapshot.memory.oom_kill.unwrap_or(0),
                        pressure.memory_level,
                        pressure.cpu_level,
                        pressure.overall_level,
                        pressure.reasons,
                    );
                }

                Err(error) => {
                    eprintln!("[host_resources] observation_failed error={}", error);
                }
            }
        }
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PressureLevel {
    Normal,
    Elevated,
    High,
    Critical,
}

#[derive(Debug, Clone)]
pub struct HostPressureReport {
    pub memory_level: PressureLevel,
    pub cpu_level: PressureLevel,
    pub overall_level: PressureLevel,

    pub memory_utilization_percent: Option<f64>,
    pub reasons: Vec<String>,
}

fn classify_psi(
    some_avg10: Option<f64>,
    full_avg10: Option<f64>,
    elevated: f64,
    high: f64,
    critical: f64,
) -> PressureLevel {
    let some = some_avg10.unwrap_or(0.0);
    let full = full_avg10.unwrap_or(0.0);

    if some >= critical || full >= 2.0 {
        PressureLevel::Critical
    } else if some >= high || full >= 0.5 {
        PressureLevel::High
    } else if some >= elevated || full > 0.0 {
        PressureLevel::Elevated
    } else {
        PressureLevel::Normal
    }
}

pub fn classify_host_pressure(
    snapshot: &HostResourceSnapshot,
    cpu_sample: Option<&CpuUsageSample>,
) -> HostPressureReport {
    let mut reasons = Vec::new();

    // Memory pressure from PSI.
    let mut memory_level = classify_psi(
        snapshot.memory_pressure.some_avg10,
        snapshot.memory_pressure.full_avg10,
        1.0,
        5.0,
        10.0,
    );

    if memory_level != PressureLevel::Normal {
        reasons.push(format!(
            "memory_psi_some_avg10={:?}",
            snapshot.memory_pressure.some_avg10
        ));
    }

    // Memory utilization, only when a finite cgroup limit exists.
    let memory_utilization_percent =
        match (snapshot.memory.current_bytes, snapshot.memory.max_bytes) {
            (Some(current), Some(max)) if max > 0 => Some(current as f64 / max as f64 * 100.0),
            _ => None,
        };

    if let Some(utilization) = memory_utilization_percent {
        let utilization_level = if utilization >= 95.0 {
            PressureLevel::Critical
        } else if utilization >= 90.0 {
            PressureLevel::High
        } else if utilization >= 80.0 {
            PressureLevel::Elevated
        } else {
            PressureLevel::Normal
        };

        if utilization_level > memory_level {
            memory_level = utilization_level;
        }

        if utilization_level != PressureLevel::Normal {
            reasons.push(format!("memory_limit_utilization={:.2}%", utilization));
        }
    }

    // CPU pressure from PSI.
    let mut cpu_level = classify_psi(
        snapshot.cpu_pressure.some_avg10,
        snapshot.cpu_pressure.full_avg10,
        5.0,
        10.0,
        20.0,
    );

    if cpu_level != PressureLevel::Normal {
        reasons.push(format!(
            "cpu_psi_some_avg10={:?}",
            snapshot.cpu_pressure.some_avg10
        ));
    }

    // CPU quota utilization is meaningful only when quota is limited.
    if let Some(sample) = cpu_sample {
        if let Some(utilization) = sample.quota_usage_percent {
            let quota_level = if utilization >= 95.0 {
                PressureLevel::Critical
            } else if utilization >= 90.0 {
                PressureLevel::High
            } else if utilization >= 80.0 {
                PressureLevel::Elevated
            } else {
                PressureLevel::Normal
            };

            if quota_level > cpu_level {
                cpu_level = quota_level;
            }

            if quota_level != PressureLevel::Normal {
                reasons.push(format!("cpu_quota_utilization={:.2}%", utilization));
            }
        }
    }

    let overall_level = memory_level.max(cpu_level);

    HostPressureReport {
        memory_level,
        cpu_level,
        overall_level,
        memory_utilization_percent,
        reasons,
    }
}

#[cfg(test)]
mod pressure_tests {
    use super::*;

    #[test]
    fn memory_psi_classifies_elevated_pressure() {
        assert_eq!(
            classify_psi(Some(2.0), Some(0.0), 1.0, 5.0, 10.0),
            PressureLevel::Elevated
        );
    }

    #[test]
    fn memory_psi_classifies_high_pressure() {
        assert_eq!(
            classify_psi(Some(6.0), Some(0.0), 1.0, 5.0, 10.0),
            PressureLevel::High
        );
    }

    #[test]
    fn memory_psi_classifies_critical_pressure() {
        assert_eq!(
            classify_psi(Some(12.0), Some(0.0), 1.0, 5.0, 10.0),
            PressureLevel::Critical
        );
    }

    #[test]
    fn full_stall_is_classified_as_critical() {
        assert_eq!(
            classify_psi(Some(0.0), Some(2.5), 1.0, 5.0, 10.0),
            PressureLevel::Critical
        );
    }

    #[test]
    fn missing_psi_is_normal() {
        assert_eq!(
            classify_psi(None, None, 1.0, 5.0, 10.0),
            PressureLevel::Normal
        );
    }
}
