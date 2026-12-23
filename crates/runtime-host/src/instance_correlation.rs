use std::{
    collections::HashMap,
    sync::RwLock,
    time::Instant,
};

use crate::host_resources::{
    HostPressureReport,
    PressureLevel,
};

#[derive(Debug, Clone)]
pub struct InstanceObservation {
    pub instance_id: String,

    // Memory metrics
    pub memory_current_bytes: u64,
    pub memory_limit_bytes: u64,
    pub memory_peak_bytes: u64,

    // Cumulative counters
    pub requests_total: u64,
    pub failures_total: u64,
    pub fuel_exhaustions_total: u64,

    // Queue metrics
    pub queue_depth: usize,
    pub queue_capacity: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstancePressureLevel {
    Normal,
    Elevated,
    High,
    Critical,
}

impl InstancePressureLevel {
    fn raise_to(&mut self, level: Self) {
        if level > *self {
            *self = level;
        }
    }
}

impl PartialOrd for InstancePressureLevel {
    fn partial_cmp(
        &self,
        other: &Self,
    ) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for InstancePressureLevel {
    fn cmp(
        &self,
        other: &Self,
    ) -> std::cmp::Ordering {
        (*self as u8).cmp(&(*other as u8))
    }
}

#[derive(Debug, Clone)]
struct PreviousCounters {
    requests_total: u64,
    failures_total: u64,
    fuel_exhaustions_total: u64,
    sampled_at: Instant,
}

#[derive(Debug, Clone)]
pub struct InstanceCorrelationReport {
    pub instance_id: String,
    pub instance_pressure: InstancePressureLevel,

    pub memory_utilization_percent: Option<f64>,
    pub queue_utilization_percent: Option<f64>,

    pub request_rate_per_sec: Option<f64>,
    pub failure_rate_percent: Option<f64>,
    pub fuel_exhaustions_delta: u64,

    pub host_memory_pressure: PressureLevel,
    pub host_cpu_pressure: PressureLevel,

    pub host_correlated: bool,
    pub possible_memory_contributor: bool,
    pub possible_cpu_contributor: bool,

    pub reasons: Vec<String>,
}

#[derive(Default)]
pub struct InstanceCorrelationRegistry {
    previous: RwLock<HashMap<String, PreviousCounters>>,
}

impl InstanceCorrelationRegistry {
    pub fn observe(
        &self,
        observation: &InstanceObservation,
        host: &HostPressureReport,
    ) -> InstanceCorrelationReport {
        let now = Instant::now();

        let mut previous_map = self
            .previous
            .write()
            .expect("instance correlation lock poisoned");

        let previous = previous_map.insert(
            observation.instance_id.clone(),
            PreviousCounters {
                requests_total: observation.requests_total,
                failures_total: observation.failures_total,
                fuel_exhaustions_total: observation.fuel_exhaustions_total,
                sampled_at: now,
            },
        );

        let (
            request_rate,
            failure_rate,
            fuel_exhaustions_delta,
        ) = match previous {
            Some(previous) => {
                let elapsed = now
                    .duration_since(previous.sampled_at)
                    .as_secs_f64();

                let requests_delta = observation
                    .requests_total
                    .saturating_sub(previous.requests_total);

                let failures_delta = observation
                    .failures_total
                    .saturating_sub(previous.failures_total);

                let fuel_delta = observation
                    .fuel_exhaustions_total
                    .saturating_sub(previous.fuel_exhaustions_total);

                let request_rate = if elapsed > 0.0 {
                    Some(requests_delta as f64 / elapsed)
                } else {
                    None
                };

                let failure_rate = if requests_delta > 0 {
                    Some(
                        failures_delta as f64
                            / requests_delta as f64
                            * 100.0,
                    )
                } else {
                    None
                };

                (request_rate, failure_rate, fuel_delta)
            }
            None => (None, None, 0),
        };

        drop(previous_map);

        let memory_utilization = if observation.memory_limit_bytes > 0 {
            Some(
                observation.memory_current_bytes as f64
                    / observation.memory_limit_bytes as f64
                    * 100.0,
            )
        } else {
            None
        };

        let queue_utilization = if observation.queue_capacity > 0 {
            Some(
                observation.queue_depth as f64
                    / observation.queue_capacity as f64
                    * 100.0,
            )
        } else {
            None
        };

        let mut level = InstancePressureLevel::Normal;
        let mut reasons = Vec::new();

        // Instance memory pressure
        if let Some(utilization) = memory_utilization {
            if utilization >= 95.0 {
                level.raise_to(InstancePressureLevel::Critical);
                reasons.push(format!(
                    "memory_utilization_critical={:.2}%",
                    utilization
                ));
            } else if utilization >= 90.0 {
                level.raise_to(InstancePressureLevel::High);
                reasons.push(format!(
                    "memory_utilization_high={:.2}%",
                    utilization
                ));
            } else if utilization >= 80.0 {
                level.raise_to(InstancePressureLevel::Elevated);
                reasons.push(format!(
                    "memory_utilization_elevated={:.2}%",
                    utilization
                ));
            }
        }

        // Request queue pressure
        if let Some(utilization) = queue_utilization {
            if utilization >= 95.0 {
                level.raise_to(InstancePressureLevel::Critical);
                reasons.push(format!(
                    "queue_utilization_critical={:.2}%",
                    utilization
                ));
            } else if utilization >= 85.0 {
                level.raise_to(InstancePressureLevel::High);
                reasons.push(format!(
                    "queue_utilization_high={:.2}%",
                    utilization
                ));
            } else if utilization >= 70.0 {
                level.raise_to(InstancePressureLevel::Elevated);
                reasons.push(format!(
                    "queue_utilization_elevated={:.2}%",
                    utilization
                ));
            }
        }

        // Recent request failure ratio
        if let Some(rate) = failure_rate {
            if rate >= 30.0 {
                level.raise_to(InstancePressureLevel::Critical);
                reasons.push(format!(
                    "failure_rate_critical={:.2}%",
                    rate
                ));
            } else if rate >= 15.0 {
                level.raise_to(InstancePressureLevel::High);
                reasons.push(format!(
                    "failure_rate_high={:.2}%",
                    rate
                ));
            } else if rate >= 5.0 {
                level.raise_to(InstancePressureLevel::Elevated);
                reasons.push(format!(
                    "failure_rate_elevated={:.2}%",
                    rate
                ));
            }
        }

        // Explicit CPU fuel exhaustion evidence
        if fuel_exhaustions_delta > 0 {
            level.raise_to(InstancePressureLevel::High);
            reasons.push(format!(
                "new_fuel_exhaustions={}",
                fuel_exhaustions_delta
            ));
        }

        let host_memory_active =
            host.memory_level != PressureLevel::Normal;

        let host_cpu_active =
            host.cpu_level != PressureLevel::Normal;

        let host_correlated =
            level != InstancePressureLevel::Normal
                && (host_memory_active || host_cpu_active);

        let memory_is_high = memory_utilization
            .is_some_and(|value| value >= 80.0);

        let queue_is_high = queue_utilization
            .is_some_and(|value| value >= 70.0);

        let possible_memory_contributor =
            host_memory_active && memory_is_high;

        let possible_cpu_contributor =
            host_cpu_active
                && (fuel_exhaustions_delta > 0 || queue_is_high);

        if possible_memory_contributor {
            reasons.push(
                "host_memory_pressure_correlates_with_instance_memory"
                    .to_string(),
            );
        }

        if possible_cpu_contributor {
            reasons.push(
                "host_cpu_pressure_correlates_with_instance_cpu_or_queue_signals"
                    .to_string(),
            );
        }

        InstanceCorrelationReport {
            instance_id: observation.instance_id.clone(),
            instance_pressure: level,
            memory_utilization_percent: memory_utilization,
            queue_utilization_percent: queue_utilization,
            request_rate_per_sec: request_rate,
            failure_rate_percent: failure_rate,
            fuel_exhaustions_delta,
            host_memory_pressure: host.memory_level,
            host_cpu_pressure: host.cpu_level,
            host_correlated,
            possible_memory_contributor,
            possible_cpu_contributor,
            reasons,
        }
    }
}

