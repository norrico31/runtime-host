use std::future::Future;
use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use crate::memory::{MemoryRecord, MemoryRegistry, ReclaimedRange, WASM_PAGE_SIZE};

use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode, Uri, body::Incoming, header::HeaderValue, server::conn::http1,
    service::service_fn,
};

use serde_json::json;

use bytes::Bytes;
use std::net::SocketAddr;

use tokio::{
    net::TcpListener,
    sync::{Mutex, RwLock, mpsc, oneshot},
};

use wasmtime::component::ResourceTable;
use wasmtime::{ResourceLimiter, Store};

use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};
use wasmtime_wasi_http::{
    RequestOptions, WasiBody, WasiHttpCtx, WasiHttpCtxView, WasiHttpHooks, WasiHttpView,
    default_send_request,
    io::TokioIo,
    p2::bindings::{Proxy, ProxyPre, http::types::Scheme},
};

use crate::{network::ServiceRegistry, telemetry::Telemetry};

pub const MAX_QUEUED_REQUESTS: usize = 10_000;

pub const WASM_FUEL_BUDGET: u64 = 100_000_000;
pub const MAX_ADAPTIVE_FUEL_BUDGET: u64 = 400_000_000;
pub const MAX_FUEL_RECONFIGURATIONS: u64 = 2;
pub const EPOCH_DEADLINE_TICKS: u8 = 40;

static READINESS_FAILURES_INJECTED: AtomicUsize = AtomicUsize::new(0);

/// Per-instance fuel controller. Fuel is reset before each request, so a
/// reconfiguration changes the budget of subsequent executions without
/// replacing the Store or Component Instance.
#[derive(Debug, Clone, Copy)]
pub struct FuelMetricsSnapshot {
    pub configured_budget: u64,
    pub last_execution_budget: u64,
    pub last_consumed: u64,
    pub ewma_consumed: u64,
    pub samples: u64,
    pub rising_samples: u64,
    pub reconfigurations: u64,
    pub exhaustions: u64,
    pub low_utilization_samples: u64,
    pub scale_up_reconfigurations: u64,
    pub scale_down_reconfigurations: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct FuelAdjustment {
    pub previous_budget: u64,
    pub new_budget: u64,
    pub reason: &'static str,
    pub observed_consumed: u64,
    pub projected_consumed: u64,
    pub ewma_consumed: u64,
    pub rising_samples: u64,
    pub reconfiguration_index: u64,
}

pub struct FuelMetrics {
    minimum_budget: u64,
    low_utilization_samples: AtomicU64,
    scale_up_reconfigurations: AtomicU64,
    scale_down_reconfigurations: AtomicU64,
    configured_budget: AtomicU64,
    last_execution_budget: AtomicU64,
    last_consumed: AtomicU64,
    ewma_consumed: AtomicU64,
    samples: AtomicU64,
    rising_samples: AtomicU64,
    reconfigurations: AtomicU64,
    exhaustions: AtomicU64,
    verification_pending: AtomicBool,
    scale_up_steps_in_cycle: AtomicU64,
    last_successful_consumed: AtomicU64,
}

impl FuelMetrics {
    pub fn new(initial_budget: u64) -> Self {
        Self {
            configured_budget: AtomicU64::new(initial_budget),
            last_execution_budget: AtomicU64::new(initial_budget),
            last_consumed: AtomicU64::new(0),
            ewma_consumed: AtomicU64::new(0),
            samples: AtomicU64::new(0),
            rising_samples: AtomicU64::new(0),
            reconfigurations: AtomicU64::new(0),
            exhaustions: AtomicU64::new(0),
            verification_pending: AtomicBool::new(false),
            minimum_budget: initial_budget,
            low_utilization_samples: AtomicU64::new(0),
            scale_up_reconfigurations: AtomicU64::new(0),
            scale_down_reconfigurations: AtomicU64::new(0),
            scale_up_steps_in_cycle: AtomicU64::new(0),
            last_successful_consumed: AtomicU64::new(0),
        }
    }

    pub fn current_budget(&self) -> u64 {
        self.configured_budget.load(Ordering::Acquire)
    }

    pub fn snapshot(&self) -> FuelMetricsSnapshot {
        FuelMetricsSnapshot {
            configured_budget: self.current_budget(),
            last_execution_budget: self.last_execution_budget.load(Ordering::Relaxed),
            last_consumed: self.last_consumed.load(Ordering::Relaxed),
            ewma_consumed: self.ewma_consumed.load(Ordering::Relaxed),
            samples: self.samples.load(Ordering::Relaxed),
            rising_samples: self.rising_samples.load(Ordering::Relaxed),
            reconfigurations: self.reconfigurations.load(Ordering::Relaxed),
            exhaustions: self.exhaustions.load(Ordering::Relaxed),
            low_utilization_samples: self.low_utilization_samples.load(Ordering::Relaxed),
            scale_up_reconfigurations: self.scale_up_reconfigurations.load(Ordering::Relaxed),
            scale_down_reconfigurations: self.scale_down_reconfigurations.load(Ordering::Relaxed),
        }
    }

    /// This is a failed execution, not a successful predictor sample.
    /// The exhaustion counter is incremented here exactly once.
    pub fn record_exhaustion(&self, consumed_lower_bound: u64) {
        self.exhaustions.fetch_add(1, Ordering::Relaxed);

        // Preserve last_consumed as the most recent execution observation,
        // but do not contaminate the successful-sample predictor.
        self.last_consumed
            .store(consumed_lower_bound, Ordering::Release);
    }

    /// Start a new execution with the currently configured per-request budget.
    pub fn begin_request(&self) {
        self.last_execution_budget
            .store(self.current_budget(), Ordering::Release);
    }

    /// A successful request after an adjustment verifies that the new budget
    /// can execute the workload without replacing the persistent instance.
    pub fn take_verification_pending(&self) -> bool {
        self.verification_pending.swap(false, Ordering::AcqRel)
    }

    /// Observe successful fuel consumption and forecast the near-term trend.
    pub fn observe_success(&self, consumed: u64) -> Option<FuelAdjustment> {
        self.last_consumed.store(consumed, Ordering::Release);

        let previous = self
            .last_successful_consumed
            .swap(consumed, Ordering::AcqRel);

        let previous_ewma = self.ewma_consumed.load(Ordering::Relaxed);
        let sample_count = self.samples.fetch_add(1, Ordering::Relaxed) + 1;

        let ewma = if sample_count == 1 {
            consumed
        } else {
            (((previous_ewma as u128) * 3 + consumed as u128) / 4).min(u64::MAX as u128) as u64
        };

        self.ewma_consumed.store(ewma, Ordering::Relaxed);

        let budget = self.current_budget();

        let is_rising = previous > 0 && (consumed as u128) * 100 >= (previous as u128) * 110;

        let rising_samples = if is_rising {
            self.rising_samples.fetch_add(1, Ordering::Relaxed) + 1
        } else {
            self.rising_samples.store(0, Ordering::Relaxed);
            0
        };

        let projected = if consumed > previous && previous > 0 {
            (consumed as u128 + (consumed - previous) as u128 * 2).min(u64::MAX as u128) as u64
        } else {
            consumed
        };

        let rising_trend = sample_count >= 3
            && rising_samples >= 2
            && (projected as u128) * 100 >= (budget as u128) * 70;

        let high_utilization = (consumed as u128) * 100 >= (budget as u128) * 70;

        if rising_trend || high_utilization {
            self.low_utilization_samples.store(0, Ordering::Relaxed);

            let reason = if rising_trend {
                "rising_fuel_consumption_forecast"
            } else {
                "high_fuel_budget_utilization"
            };

            return self.grow_budget(reason, consumed, projected, ewma, rising_samples);
        }

        let low_sample = (consumed as u128) * 100 <= (budget as u128) * 40;

        let low_ewma = (ewma as u128) * 100 <= (budget as u128) * 60;

        if low_sample && low_ewma {
            let low_samples = self.low_utilization_samples.fetch_add(1, Ordering::Relaxed) + 1;

            if low_samples >= 3 {
                return self.reduce_budget(
                    "sustained_low_fuel_utilization",
                    consumed,
                    ewma,
                    rising_samples,
                );
            }
        } else {
            self.low_utilization_samples.store(0, Ordering::Relaxed);
        }

        None
    }

    fn reduce_budget(
        &self,
        reason: &'static str,
        observed_consumed: u64,
        ewma_consumed: u64,
        rising_samples: u64,
    ) -> Option<FuelAdjustment> {
        let previous_budget = self.current_budget();

        if previous_budget <= self.minimum_budget {
            self.low_utilization_samples.store(0, Ordering::Relaxed);
            return None;
        }

        let new_budget = (previous_budget / 2).max(self.minimum_budget);

        if new_budget >= previous_budget {
            return None;
        }

        if self
            .configured_budget
            .compare_exchange(
                previous_budget,
                new_budget,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return None;
        }

        let reconfiguration_index = self.reconfigurations.fetch_add(1, Ordering::Relaxed) + 1;

        self.scale_down_reconfigurations
            .fetch_add(1, Ordering::Relaxed);

        self.low_utilization_samples.store(0, Ordering::Relaxed);
        self.rising_samples.store(0, Ordering::Relaxed);
        self.verification_pending.store(true, Ordering::Release);

        // A completed downscale starts a fresh bounded scale-up cycle.
        self.scale_up_steps_in_cycle.store(0, Ordering::Release);

        Some(FuelAdjustment {
            previous_budget,
            new_budget,
            reason,
            observed_consumed,
            projected_consumed: ewma_consumed,
            ewma_consumed,
            rising_samples,
            reconfiguration_index,
        })
    }

    /// Attempt to increase the budget for subsequent requests after exhaustion.
    /// record_exhaustion() owns exhaustion accounting. This method must not
    /// increment the counter again.
    pub fn recover_after_exhaustion(&self) -> Option<FuelAdjustment> {
        let snapshot = self.snapshot();

        let lower_bound = snapshot.last_consumed;

        self.grow_budget(
            "fuel_exhaustion_emergency_reconfiguration",
            lower_bound,
            lower_bound,
            snapshot.ewma_consumed,
            snapshot.rising_samples,
        )
    }

    fn grow_budget(
        &self,
        reason: &'static str,
        observed_consumed: u64,
        projected_consumed: u64,
        ewma_consumed: u64,
        rising_samples: u64,
    ) -> Option<FuelAdjustment> {
        let previous_budget = self.current_budget();
        let current_steps = self.scale_up_steps_in_cycle.load(Ordering::Acquire);

        if current_steps >= MAX_FUEL_RECONFIGURATIONS || previous_budget >= MAX_ADAPTIVE_FUEL_BUDGET
        {
            return None;
        }

        let new_budget = previous_budget
            .saturating_mul(2)
            .min(MAX_ADAPTIVE_FUEL_BUDGET);
        if new_budget <= previous_budget {
            return None;
        }

        if self
            .configured_budget
            .compare_exchange(
                previous_budget,
                new_budget,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return None;
        }

        let reconfiguration_index = self.reconfigurations.fetch_add(1, Ordering::Relaxed) + 1;

        self.rising_samples.store(0, Ordering::Relaxed);
        self.verification_pending.store(true, Ordering::Release);

        self.scale_up_steps_in_cycle.fetch_add(1, Ordering::AcqRel);

        self.scale_up_reconfigurations
            .fetch_add(1, Ordering::Relaxed);

        Some(FuelAdjustment {
            previous_budget,
            new_budget,
            reason,
            observed_consumed,
            projected_consumed,
            ewma_consumed,
            rising_samples,
            reconfiguration_index,
        })
    }
}

pub type QueuedResponse = Response<Full<Bytes>>;

pub struct RequestJob {
    pub request: Request<Incoming>,
    pub peer_addr: SocketAddr,
    pub local_addr: SocketAddr,
    pub request_id: String,
    pub admitted_generation: u64,
    pub response_tx: tokio::sync::oneshot::Sender<Result<QueuedResponse, String>>,
}

pub const MEMORY_GROWTH_STEP_BYTES: u64 = 128 * 1024 * 1024;
pub const MAX_ADAPTIVE_MEMORY_BYTES: u64 = 512 * 1024 * 1024;

type WasiHttpIoFuture = Box<dyn Future<Output = wasmtime_wasi_http::Result<()>> + Send>;

type WasiHttpSendFuture = Box<
    dyn Future<Output = wasmtime_wasi_http::Result<(Response<WasiBody>, WasiHttpIoFuture)>> + Send,
>;

/// Causal context belonging to the currently executing guest request.
#[derive(Debug, Clone)]
pub struct RequestCausalContext {
    pub request_id: String,
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub caller_service: String,
    pub caller_instance: String,
}

#[derive(Debug, Clone, Copy)]
pub struct MemoryMetricsSnapshot {
    pub configured_limit_bytes: u64,
    pub largest_observed_linear_memory_bytes: u64,
    pub peak_linear_memory_bytes: u64,
    pub growth_attempts: u64,
    pub denied_growth_attempts: u64,
    pub allocation_failures: u64,
    pub adaptive_growths: u64,
    pub last_growth_previous_limit_bytes: u64,
    pub last_growth_new_limit_bytes: u64,
    pub last_growth_requested_bytes: u64,
    pub last_denied_current_bytes: u64,
    pub last_denied_requested_bytes: u64,
    pub host_limit_exceeded_attempts: u64,
}

pub struct MemoryMetrics {
    minimum_limit_bytes: u64,
    configured_limit_bytes: AtomicU64,
    pending_shrink_target_bytes: AtomicU64,
    last_safe_tail_target_bytes: AtomicU64,
    shrink_waiting_for_safe_tail: AtomicBool,
    largest_observed_linear_memory_bytes: AtomicU64,
    peak_linear_memory_bytes: AtomicU64,
    growth_attempts: AtomicU64,
    denied_growth_attempts: AtomicU64,
    allocation_failures: AtomicU64,

    adaptive_growths: AtomicU64,
    last_growth_previous_limit_bytes: AtomicU64,
    last_growth_new_limit_bytes: AtomicU64,
    last_growth_requested_bytes: AtomicU64,

    last_denied_current_bytes: AtomicU64,
    last_denied_requested_bytes: AtomicU64,
    host_limit_exceeded_attempts: AtomicU64,
}

impl MemoryMetrics {
    pub fn new(configured_limit_bytes: u64) -> Self {
        Self {
            pending_shrink_target_bytes: AtomicU64::new(0),
            last_safe_tail_target_bytes: AtomicU64::new(0),
            shrink_waiting_for_safe_tail: AtomicBool::new(false),
            minimum_limit_bytes: configured_limit_bytes,
            configured_limit_bytes: AtomicU64::new(configured_limit_bytes),
            largest_observed_linear_memory_bytes: AtomicU64::new(0),
            peak_linear_memory_bytes: AtomicU64::new(0),
            growth_attempts: AtomicU64::new(0),
            denied_growth_attempts: AtomicU64::new(0),
            allocation_failures: AtomicU64::new(0),

            adaptive_growths: AtomicU64::new(0),
            last_growth_previous_limit_bytes: AtomicU64::new(0),
            last_growth_new_limit_bytes: AtomicU64::new(0),
            last_growth_requested_bytes: AtomicU64::new(0),

            last_denied_current_bytes: AtomicU64::new(0),
            last_denied_requested_bytes: AtomicU64::new(0),
            host_limit_exceeded_attempts: AtomicU64::new(0),
        }
    }

    pub fn snapshot(&self) -> MemoryMetricsSnapshot {
        MemoryMetricsSnapshot {
            configured_limit_bytes: self.configured_limit_bytes.load(Ordering::Acquire),

            largest_observed_linear_memory_bytes: self
                .largest_observed_linear_memory_bytes
                .load(Ordering::Acquire),

            peak_linear_memory_bytes: self.peak_linear_memory_bytes.load(Ordering::Acquire),

            growth_attempts: self.growth_attempts.load(Ordering::Relaxed),

            denied_growth_attempts: self.denied_growth_attempts.load(Ordering::Relaxed),

            allocation_failures: self.allocation_failures.load(Ordering::Relaxed),

            adaptive_growths: self.adaptive_growths.load(Ordering::Relaxed),

            last_growth_previous_limit_bytes: self
                .last_growth_previous_limit_bytes
                .load(Ordering::Acquire),

            last_growth_new_limit_bytes: self.last_growth_new_limit_bytes.load(Ordering::Acquire),

            last_growth_requested_bytes: self.last_growth_requested_bytes.load(Ordering::Acquire),

            last_denied_current_bytes: self.last_denied_current_bytes.load(Ordering::Acquire),

            last_denied_requested_bytes: self.last_denied_requested_bytes.load(Ordering::Acquire),

            host_limit_exceeded_attempts: self.host_limit_exceeded_attempts.load(Ordering::Relaxed),
        }
    }

    /// Reduce the adaptive ceiling after a successful logical memory shrink.
    /// Never set the ceiling below the initial configured limit or current
    /// logical linear-memory size.
    pub fn reduce_limit_after_shrink(
        &self,
        current_linear_memory_bytes: u64,
    ) -> Option<(u64, u64)> {
        let step = MEMORY_GROWTH_STEP_BYTES;

        let rounded_target = current_linear_memory_bytes
            .checked_add(step - 1)?
            .checked_div(step)?
            .checked_mul(step)?;

        let target_limit = rounded_target.max(self.minimum_limit_bytes);

        let mut current_limit = self.configured_limit_bytes.load(Ordering::Acquire);

        loop {
            if target_limit >= current_limit {
                return None;
            }

            match self.configured_limit_bytes.compare_exchange(
                current_limit,
                target_limit,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some((current_limit, target_limit));
                }
                Err(actual_limit) => {
                    current_limit = actual_limit;
                }
            }
        }
    }

    pub fn request_shrink(&self, target_bytes: u64) {
        if target_bytes == 0 {
            return;
        }

        self.pending_shrink_target_bytes
            .store(target_bytes, Ordering::Release);
    }

    pub fn pending_shrink_target(&self) -> Option<u64> {
        match self.pending_shrink_target_bytes.load(Ordering::Acquire) {
            0 => None,
            target => Some(target),
        }
    }

    pub fn update_shrink_eligibility(&self, safe_target: Option<usize>) {
        match safe_target {
            Some(target) => {
                self.last_safe_tail_target_bytes
                    .store(target as u64, Ordering::Release);

                self.shrink_waiting_for_safe_tail
                    .store(false, Ordering::Release);
            }
            None => {
                self.last_safe_tail_target_bytes.store(0, Ordering::Release);

                self.shrink_waiting_for_safe_tail
                    .store(true, Ordering::Release);
            }
        }
    }

    pub fn complete_pending_shrink_if_reached(&self, current_bytes: u64) {
        let Some(target) = self.pending_shrink_target() else {
            return;
        };

        if current_bytes <= target {
            self.pending_shrink_target_bytes
                .compare_exchange(target, 0, Ordering::AcqRel, Ordering::Acquire)
                .ok();

            self.shrink_waiting_for_safe_tail
                .store(false, Ordering::Release);
        }
    }
}

/// Select the next memory limit without replacing the existing instance.
///
/// The requested size is rounded up to the next 128 MiB boundary.
/// The adaptive ceiling is currently 512 MiB.
pub fn calculate_next_memory_limit(current_limit_bytes: u64, requested_bytes: u64) -> Option<u64> {
    let step = MEMORY_GROWTH_STEP_BYTES;

    let rounded_limit = requested_bytes
        .checked_add(step - 1)?
        .checked_div(step)?
        .checked_mul(step)?;

    let next_limit = rounded_limit.max(current_limit_bytes.saturating_add(step));

    if next_limit > MAX_ADAPTIVE_MEMORY_BYTES {
        return None;
    }

    Some(next_limit)
}
/// Per-Store memory-growth limiter.
///
/// The configured limit is enforced against each linear memory separately.
/// It is not a measurement or limit for the complete host-process footprint.

pub struct MemoryLimiter {
    metrics: Arc<MemoryMetrics>,
}

impl MemoryLimiter {
    pub fn new(metrics: Arc<MemoryMetrics>) -> Self {
        Self { metrics }
    }
}

impl ResourceLimiter for MemoryLimiter {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        let current_bytes = current as u64;
        let desired_bytes = desired as u64;

        self.metrics.growth_attempts.fetch_add(1, Ordering::Relaxed);

        self.metrics
            .largest_observed_linear_memory_bytes
            .fetch_max(current_bytes, Ordering::AcqRel);

        // Respect the maximum declared by the guest module.
        // Host adaptation must never override the module's own maximum.
        if maximum.is_some_and(|maximum| desired > maximum) {
            self.record_denied_growth(current_bytes, desired_bytes);
            return Ok(false);
        }

        let mut current_limit = self.metrics.configured_limit_bytes.load(Ordering::Acquire);

        // PRE-GROWTH INTERVENTION:
        // Increase the host-configured allowance before Wasmtime
        // attempts the requested memory allocation.
        while desired_bytes > current_limit {
            let Some(new_limit) = calculate_next_memory_limit(current_limit, desired_bytes) else {
                self.record_denied_growth(current_bytes, desired_bytes);

                self.metrics
                    .host_limit_exceeded_attempts
                    .fetch_add(1, Ordering::Relaxed);

                eprintln!(
                    "HOST MEMORY LIMIT EXCEEDED: requested={} MiB maximum={} MiB",
                    desired_bytes / (1024 * 1024),
                    MAX_ADAPTIVE_MEMORY_BYTES / (1024 * 1024)
                );

                return Ok(false);
            };

            match self.metrics.configured_limit_bytes.compare_exchange(
                current_limit,
                new_limit,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.metrics
                        .adaptive_growths
                        .fetch_add(1, Ordering::Relaxed);

                    self.metrics
                        .last_growth_previous_limit_bytes
                        .store(current_limit, Ordering::Release);

                    self.metrics
                        .last_growth_new_limit_bytes
                        .store(new_limit, Ordering::Release);

                    self.metrics
                        .last_growth_requested_bytes
                        .store(desired_bytes, Ordering::Release);

                    eprintln!(
                        "Adaptive memory growth approved: {} MiB -> {} MiB; requested={} MiB",
                        current_limit / (1024 * 1024),
                        new_limit / (1024 * 1024),
                        desired_bytes / (1024 * 1024)
                    );

                    current_limit = new_limit;
                }

                Err(actual_limit) => {
                    // Another update changed the configured limit.
                    // Re-evaluate against the latest value.
                    current_limit = actual_limit;
                }
            }
        }

        // The request is now within the configured allowance.
        // Wasmtime will perform the actual allocation after this returns.
        self.metrics
            .largest_observed_linear_memory_bytes
            .fetch_max(current_bytes, Ordering::AcqRel);

        self.metrics
            .peak_linear_memory_bytes
            .fetch_max(desired_bytes, Ordering::AcqRel);

        Ok(true)
    }

    fn table_growing(
        &mut self,
        _current: usize,
        _desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(true)
    }

    fn memory_grow_failed(&mut self, error: wasmtime::Error) -> wasmtime::Result<()> {
        self.metrics
            .allocation_failures
            .fetch_add(1, Ordering::Relaxed);

        eprintln!(
            "Actual Wasm memory allocation failed after growth approval: {}",
            error
        );

        Ok(())
    }
}

impl MemoryLimiter {
    fn record_denied_growth(&self, current_bytes: u64, requested_bytes: u64) {
        self.metrics
            .denied_growth_attempts
            .fetch_add(1, Ordering::Relaxed);

        self.metrics
            .last_denied_current_bytes
            .store(current_bytes, Ordering::Release);

        self.metrics
            .last_denied_requested_bytes
            .store(requested_bytes, Ordering::Release);
    }
}

/// Host-managed WASI HTTP hook.
///
/// Requests whose hostname matches a registered workload are routed
/// through the runtime's internal service registry.
struct RuntimeHttpHooks {
    workload_name: String,
    instance_id: String,
    telemetry: Arc<Telemetry>,
    request_context: Arc<StdMutex<Option<RequestCausalContext>>>,
    registry: Option<Arc<ServiceRegistry>>,
    internal_token: Option<Arc<String>>,
    outgoing_sequence: AtomicU64,
}

impl RuntimeHttpHooks {
    fn new(
        workload_name: String,
        instance_id: String,
        telemetry: Arc<Telemetry>,
        request_context: Arc<StdMutex<Option<RequestCausalContext>>>,
    ) -> Self {
        Self {
            workload_name,
            instance_id,
            telemetry,
            request_context,
            registry: None,
            internal_token: None,
            outgoing_sequence: AtomicU64::new(0),
        }
    }

    fn configure_network(&mut self, registry: Arc<ServiceRegistry>, internal_token: Arc<String>) {
        self.registry = Some(registry);
        self.internal_token = Some(internal_token);
    }
}

impl WasiHttpHooks for RuntimeHttpHooks {
    fn send_request(
        &mut self,
        mut request: Request<WasiBody>,
        options: Option<RequestOptions>,
        _fut: WasiHttpIoFuture,
    ) -> WasiHttpSendFuture {
        let original_uri = request.uri().clone();

        let target_name = original_uri.host().unwrap_or_default().to_string();

        let endpoint = self
            .registry
            .as_ref()
            .and_then(|registry| registry.resolve(&target_name))
            .cloned();

        // Requests to destinations outside the internal service registry
        // retain Wasmtime's standard WASI HTTP behavior.
        let Some(endpoint) = endpoint else {
            return Box::new(async move {
                let (response, io) = default_send_request(request, options).await?;

                Ok((
                    response.map(BodyExt::boxed_unsync),
                    Box::new(io) as WasiHttpIoFuture,
                ))
            });
        };

        let Some(internal_token) = self.internal_token.clone() else {
            return Box::new(async { Err(wasmtime_wasi_http::Error::ConfigurationError) });
        };

        let context = self
            .request_context
            .lock()
            .expect("request context mutex poisoned")
            .clone();

        let sequence = self.outgoing_sequence.fetch_add(1, Ordering::Relaxed) + 1;

        let outgoing_span_id = format!("{}-out-span-{:06}", self.instance_id, sequence);

        let trace_id = context
            .as_ref()
            .map(|context| context.trace_id.clone())
            .unwrap_or_else(|| "untraced".to_string());

        let parent_span_id = context
            .as_ref()
            .map(|context| context.span_id.clone())
            .unwrap_or_else(|| "untraced".to_string());

        let request_id = context.as_ref().map(|context| context.request_id.clone());

        let method = request.method().to_string();
        let original_uri_string = original_uri.to_string();

        // Rewrite the workload hostname to its registered internal address.
        let path_and_query = original_uri
            .path_and_query()
            .map(|value| value.as_str())
            .unwrap_or("/");

        let rewritten_uri = format!("http://{}{}", endpoint.address, path_and_query);

        let rewritten_uri = match rewritten_uri.parse::<Uri>() {
            Ok(uri) => uri,
            Err(_) => {
                return Box::new(async { Err(wasmtime_wasi_http::Error::HttpRequestUriInvalid) });
            }
        };

        *request.uri_mut() = rewritten_uri;

        // The guest cannot choose or override runtime-internal credentials
        // or causal metadata for this internal request.
        let headers = request.headers_mut();

        headers.insert(
            "x-runtime-internal-token",
            HeaderValue::from_str(internal_token.as_str())
                .expect("generated internal token is a valid header value"),
        );

        headers.insert(
            "x-runtime-trace-id",
            HeaderValue::from_str(&trace_id).expect("generated trace ID is a valid header value"),
        );

        headers.insert(
            "x-runtime-parent-span-id",
            HeaderValue::from_str(&outgoing_span_id)
                .expect("generated span ID is a valid header value"),
        );

        headers.insert(
            "x-runtime-caller-service",
            HeaderValue::from_str(&self.workload_name)
                .expect("workload name is a valid header value"),
        );

        headers.insert(
            "x-runtime-caller-instance",
            HeaderValue::from_str(&self.instance_id).expect("instance ID is a valid header value"),
        );

        let telemetry = Arc::clone(&self.telemetry);
        let caller_service = self.workload_name.clone();
        let caller_instance = self.instance_id.clone();
        let target_workload = target_name.clone();
        let target_address = endpoint.address.to_string();

        telemetry.record(
            "dependency.call.started",
            &caller_service,
            Some(&caller_instance),
            request_id.as_deref(),
            json!({
                "method": method,
                "target_workload": target_workload,
                "target_address": target_address,
                "target_uri": original_uri_string,
                "trace_id": trace_id,
                "span_id": outgoing_span_id,
                "parent_span_id": parent_span_id,
                "caller_service": caller_service,
                "caller_instance": caller_instance
            }),
        );

        Box::new(async move {
            match default_send_request(request, options).await {
                Ok((response, io)) => {
                    let status = response.status().as_u16();

                    telemetry.record(
                        "dependency.call.response_received",
                        &caller_service,
                        Some(&caller_instance),
                        request_id.as_deref(),
                        json!({
                            "target_workload": target_workload,
                            "target_address": target_address,
                            "status": status,
                            "trace_id": trace_id,
                            "span_id": outgoing_span_id,
                            "parent_span_id": parent_span_id
                        }),
                    );

                    let io_telemetry = Arc::clone(&telemetry);
                    let io_caller_service = caller_service.clone();
                    let io_caller_instance = caller_instance.clone();
                    let io_target_workload = target_workload.clone();
                    let io_target_address = target_address.clone();
                    let io_trace_id = trace_id.clone();
                    let io_span_id = outgoing_span_id.clone();
                    let io_parent_span_id = parent_span_id.clone();
                    let io_request_id = request_id.clone();

                    // Completion is recorded after the response body I/O
                    // has also completed, not merely when headers arrive.
                    let tracked_io = async move {
                        match io.await {
                            Ok(()) => {
                                io_telemetry.record(
                                    "dependency.call.completed",
                                    &io_caller_service,
                                    Some(&io_caller_instance),
                                    io_request_id.as_deref(),
                                    json!({
                                        "target_workload": io_target_workload,
                                        "target_address": io_target_address,
                                        "status": status,
                                        "trace_id": io_trace_id,
                                        "span_id": io_span_id,
                                        "parent_span_id": io_parent_span_id
                                    }),
                                );

                                Ok(())
                            }

                            Err(error) => {
                                io_telemetry.record(
                                    "dependency.call.failed",
                                    &io_caller_service,
                                    Some(&io_caller_instance),
                                    io_request_id.as_deref(),
                                    json!({
                                        "target_workload": io_target_workload,
                                        "target_address": io_target_address,
                                        "status": status,
                                        "error": error.to_string(),
                                        "trace_id": io_trace_id,
                                        "span_id": io_span_id,
                                        "parent_span_id": io_parent_span_id
                                    }),
                                );

                                Err(error)
                            }
                        }
                    };

                    Ok((
                        response.map(BodyExt::boxed_unsync),
                        Box::new(tracked_io) as WasiHttpIoFuture,
                    ))
                }

                Err(error) => {
                    telemetry.record(
                        "dependency.call.failed",
                        &caller_service,
                        Some(&caller_instance),
                        request_id.as_deref(),
                        json!({
                            "target_workload": target_workload,
                            "target_address": target_address,
                            "error": error.to_string(),
                            "trace_id": trace_id,
                            "span_id": outgoing_span_id,
                            "parent_span_id": parent_span_id
                        }),
                    );

                    Err(error)
                }
            }
        })
    }
}

pub struct HostState {
    table: ResourceTable,
    wasi: WasiCtx,
    http: WasiHttpCtx,
    limits: MemoryLimiter,
    hooks: RuntimeHttpHooks,
    request_context: Arc<StdMutex<Option<RequestCausalContext>>>,
    pub(crate) memory_records: Arc<StdMutex<Vec<Arc<MemoryRecord>>>>,
}

impl HostState {
    pub fn set_request_context(&mut self, context: RequestCausalContext) {
        *self
            .request_context
            .lock()
            .expect("request context mutex poisoned") = Some(context);
    }

    pub fn clear_request_context(&mut self) {
        *self
            .request_context
            .lock()
            .expect("request context mutex poisoned") = None;
    }

    fn configure_network(&mut self, registry: Arc<ServiceRegistry>, internal_token: Arc<String>) {
        self.hooks.configure_network(registry, internal_token);
    }

    //pub fn request_memory_shrink(&self, new_size: usize) -> Result<(), String> {
    //if self.memory_records.lock().map_err(|_| {
    //"memory records mutex poisoned".to_string()
    //})?.len() != 1 {
    //return Err("expected exactly one guest memory".into());
    //}

    //let records = self.memory_records.lock()
    //.map_err(|_| "memory records mutex poisoned".to_string())?;

    //let record = &records[0];
    //let current = record.current_bytes();

    //if new_size >= current {
    //return Err("shrink target must be smaller than current memory".into());
    //}

    //if new_size < record.minimum_bytes() {
    //return Err("shrink target is below minimum memory".into());
    //}

    //self.pending_shrink_target.store(new_size, Ordering::Release);
    //Ok(())
    //}
}

pub(crate) fn mark_instance_memory_reclaimable(
    records: &[Arc<MemoryRecord>],
    offset: u64,
    length: u64,
) -> Result<(), String> {
    let offset = usize::try_from(offset).map_err(|_| "offset exceeds host address space")?;

    let length = usize::try_from(length).map_err(|_| "length exceeds host address space")?;

    if records.len() != 1 {
        return Err(format!(
            "expected exactly one guest memory, found {}",
            records.len()
        ));
    }

    records[0].mark_reclaimable(offset, length)
}

pub(crate) fn mark_instance_memory_allocated(
    records: &[Arc<MemoryRecord>],
    offset: u64,
    length: u64,
) -> Result<bool, String> {
    let offset = usize::try_from(offset).map_err(|_| "offset exceeds host address space")?;

    let length = usize::try_from(length).map_err(|_| "length exceeds host address space")?;

    if records.len() != 1 {
        return Err(format!(
            "expected exactly one guest memory, found {}",
            records.len()
        ));
    }

    records[0].mark_allocated(offset, length)
}

impl WasiView for HostState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for HostState {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.hooks,
        }
    }
}

/// One persistent Wasmtime execution environment.
pub struct RuntimeInstance {
    pub store: Store<HostState>,
    pub component_instance: wasmtime::component::Instance,
    pub proxy: Proxy,
}

/// A slot represents one independently managed instance.
/// One persistent Wasmtime instance with its own bounded request queue.
pub struct InstanceSlot {
    pub id: String,
    generation: AtomicU64,
    recovery_lock: Mutex<()>,
    pub runtime: Arc<Mutex<RuntimeInstance>>,
    pub memory_metrics: Arc<MemoryMetrics>,
    pub memory_records: Arc<StdMutex<Vec<Arc<MemoryRecord>>>>,
    pub fuel_metrics: Arc<FuelMetrics>,

    healthy: AtomicBool,

    // Per-instance counters used by Layer 1 resource correlation.
    // These are deliberately separate from Server-level workload counters.
    requests_completed: AtomicU64,
    requests_failed: AtomicU64,
    fuel_exhaustions: AtomicU64,
    last_observed_requests_failed: AtomicU64,
    last_observed_fuel_exhaustions: AtomicU64,

    request_tx: mpsc::Sender<RequestJob>,
    request_rx: Mutex<Option<mpsc::Receiver<RequestJob>>>,
}

#[derive(Debug)]
pub struct InstanceReclaimFailure {
    pub error: String,
    pub reclaimed_ranges: Vec<ReclaimedRange>,
    pub resident_before: usize,
    pub resident_after: Option<usize>,
}

impl InstanceSlot {
    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Acquire)
    }

    pub fn mark_unhealthy(&self) {
        self.healthy.store(false, Ordering::Release);
    }

    pub fn mark_healthy(&self) {
        self.healthy.store(true, Ordering::Release);
    }

    /// Record a successfully handled request for this instance.
    pub fn record_request_completed(&self) {
        self.requests_completed.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a failed request and, when applicable, a CPU fuel exhaustion.
    pub fn record_request_failed(&self, fuel_exhausted: bool) {
        self.requests_failed.fetch_add(1, Ordering::Relaxed);
        if fuel_exhausted {
            self.fuel_exhaustions.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Snapshot monotonic per-instance counters.
    pub fn request_counters(&self) -> (u64, u64, u64) {
        (
            self.requests_completed.load(Ordering::Relaxed),
            self.requests_failed.load(Ordering::Relaxed),
            self.fuel_exhaustions.load(Ordering::Relaxed),
        )
    }

    /// Return failures and fuel exhaustions observed since the previous
    /// correlation sample. This prevents old failures from keeping pressure
    /// elevated forever.
    pub fn take_request_counter_deltas(&self) -> (u64, u64) {
        let failed = self.requests_failed.load(Ordering::Relaxed);
        let fuel = self.fuel_exhaustions.load(Ordering::Relaxed);

        let previous_failed = self
            .last_observed_requests_failed
            .swap(failed, Ordering::Relaxed);
        let previous_fuel = self
            .last_observed_fuel_exhaustions
            .swap(fuel, Ordering::Relaxed);

        (
            failed.saturating_sub(previous_failed),
            fuel.saturating_sub(previous_fuel),
        )
    }

    /// Current queue occupancy, derived from the bounded sender capacity.
    pub fn queue_depth(&self) -> usize {
        self.request_tx
            .max_capacity()
            .saturating_sub(self.request_tx.capacity())
    }

    /// Non-blocking admission. Returns the job if the queue is full or closed.
    pub fn enqueue(&self, job: RequestJob) -> Result<(), mpsc::error::TrySendError<RequestJob>> {
        self.request_tx.try_send(job)
    }

    /// The receiver is taken exactly once when the worker starts.
    pub async fn take_request_receiver(&self) -> Option<mpsc::Receiver<RequestJob>> {
        self.request_rx.lock().await.take()
    }

    pub fn queue_capacity(&self) -> usize {
        self.request_tx.max_capacity()
    }

    pub fn remaining_queue_capacity(&self) -> usize {
        self.request_tx.capacity()
    }

    pub async fn reclaim_reclaimable_memory(
        &self,
    ) -> Result<(Vec<ReclaimedRange>, usize, usize), InstanceReclaimFailure> {
        let mut reclaimed_ranges = Vec::new();

        let _runtime_guard = self.runtime.lock().await;

        if !self.is_healthy() {
            return Err(InstanceReclaimFailure {
                error: "instance is unhealthy; memory reclaim deferred".into(),
                reclaimed_ranges,
                resident_before: 0,
                resident_after: None,
            });
        }

        let records = match self.memory_records.lock() {
            Ok(records) => records.clone(),
            Err(_) => {
                return Err(InstanceReclaimFailure {
                    error: "memory records mutex poisoned".into(),
                    reclaimed_ranges,
                    resident_before: 0,
                    resident_after: None,
                });
            }
        };

        let mut resident_before = 0usize;

        // Measure resident memory before reclamation.
        for record in &records {
            let resident = match record.resident_bytes() {
                Ok(value) => value,
                Err(error) => {
                    return Err(InstanceReclaimFailure {
                        error: format!("resident memory measurement failed: {error}"),
                        reclaimed_ranges,
                        resident_before,
                        resident_after: None,
                    });
                }
            };

            resident_before = match resident_before.checked_add(resident) {
                Some(value) => value,
                None => {
                    return Err(InstanceReclaimFailure {
                        error: "resident memory counter overflow before reclamation".into(),
                        reclaimed_ranges,
                        resident_before,
                        resident_after: None,
                    });
                }
            };
        }

        // Reclaim guest-declared free pages, preserving partial progress.
        for record in &records {
            match unsafe { record.reclaim_reclaimable_pages() } {
                Ok(ranges) => {
                    reclaimed_ranges.extend(ranges);
                }
                Err(failure) => {
                    reclaimed_ranges.extend(failure.reclaimed_ranges);

                    // Measure resident memory even after a partial failure.
                    let mut resident_after = Some(0usize);

                    for record in &records {
                        match record.resident_bytes() {
                            Ok(value) => {
                                resident_after =
                                    resident_after.and_then(|total| total.checked_add(value));
                            }
                            Err(_) => {
                                resident_after = None;
                                break;
                            }
                        }

                        if resident_after.is_none() {
                            break;
                        }
                    }

                    return Err(InstanceReclaimFailure {
                        error: failure.error,
                        reclaimed_ranges,
                        resident_before,
                        resident_after,
                    });
                }
            }
        }

        // Measure resident memory after reclamation.
        let mut resident_after = 0usize;

        for record in &records {
            let resident = match record.resident_bytes() {
                Ok(value) => value,
                Err(error) => {
                    return Err(InstanceReclaimFailure {
                        error: format!("resident memory measurement failed: {error}"),
                        reclaimed_ranges,
                        resident_before,
                        resident_after: None,
                    });
                }
            };

            resident_after = match resident_after.checked_add(resident) {
                Some(value) => value,
                None => {
                    return Err(InstanceReclaimFailure {
                        error: "resident memory counter overflow after reclamation".into(),
                        reclaimed_ranges,
                        resident_before,
                        resident_after: None,
                    });
                }
            };
        }

        Ok((reclaimed_ranges, resident_before, resident_after))
    }

    /// Shrinks the single guest linear memory in place.
    ///
    /// The runtime mutex prevents guest execution while memory is
    /// being reconfigured. The guest allocator must have confirmed
    /// that the removed tail contains no live data.
    ///
    /// Returns:
    /// (logical_bytes_removed, resident_bytes_before, resident_bytes_after)
    pub async fn shrink_linear_memory(
        &self,
        new_size: usize,
    ) -> Result<(usize, usize, usize), String> {
        let mut runtime = self.runtime.lock().await;

        // Snapshot memory records only after obtaining the runtime lock.
        let records = self
            .memory_records
            .lock()
            .map_err(|_| "memory records lock poisoned".to_string())?
            .clone();

        if records.len() != 1 {
            return Err(format!(
                "expected exactly one guest memory, found {}",
                records.len()
            ));
        }

        let record = &records[0];

        // Do not reconfigure an instance while it is unhealthy
        // or undergoing runtime recovery.
        if !self.is_healthy() {
            return Err("instance is unhealthy; memory shrink deferred".into());
        }

        // Wasmtime memory sizes must be aligned to WASM pages.
        if new_size % WASM_PAGE_SIZE != 0 {
            return Err(format!(
                "new size is not aligned to WASM page size: new={} page_size={}",
                new_size, WASM_PAGE_SIZE
            ));
        }

        // Revalidate the guest-declared safe tail while holding
        // the runtime lock. The maintenance worker's earlier
        // snapshot may be stale after runtime replacement.
        let safe_tail_target = record.reclaimable_tail_shrink_target().ok_or_else(|| {
            "no currently reclaimable linear-memory tail; shrink deferred".to_string()
        })?;

        if new_size < safe_tail_target {
            return Err(format!(
                "requested shrink exceeds currently reclaimable tail: requested={} safe_target={}",
                new_size, safe_tail_target
            ));
        }

        let base = record.base_address();

        if base == 0 {
            return Err("memory mapping has been released".into());
        }

        let current_size = record.current_bytes();

        if new_size >= current_size {
            return Err(format!(
                "new size must be smaller than current size: current={} new={}",
                current_size, new_size
            ));
        }

        // Do not shrink below the guest memory's declared minimum.
        let minimum_size = record.minimum_bytes();

        if new_size < minimum_size {
            return Err(format!(
                "new size is below declared memory minimum: minimum={} new={}",
                minimum_size, new_size
            ));
        }

        let resident_before = record
            .resident_bytes()
            .map_err(|error| format!("resident memory measurement failed: {error}"))?;

        let component_instance = runtime.component_instance;

        let matched = unsafe {
            component_instance.shrink_memory_matching(
                &mut runtime.store,
                base,
                current_size,
                new_size,
            )
        }
        .map_err(|error| format!("Wasmtime memory shrink failed: {error}"))?;

        if !matched {
            return Err(format!(
                "no component runtime memory matched base=0x{base:x}, size={current_size}"
            ));
        }

        let actual_size = record.current_bytes();

        if actual_size != new_size {
            return Err(format!(
                "memory shrink size mismatch: expected={} actual={}",
                new_size, actual_size
            ));
        }

        let resident_after = record
            .resident_bytes()
            .map_err(|error| format!("resident memory measurement failed: {error}"))?;

        if let Some((previous_limit, new_limit)) = self
            .memory_metrics
            .reduce_limit_after_shrink(actual_size as u64)
        {
            eprintln!(
                "Adaptive memory limit reduced: {} MiB -> {} MiB; logical_memory={} MiB",
                previous_limit / (1024 * 1024),
                new_limit / (1024 * 1024),
                actual_size / (1024 * 1024),
            );
        }

        self.memory_metrics
            .complete_pending_shrink_if_reached(actual_size as u64);

        Ok((current_size - actual_size, resident_before, resident_after))
    }

    pub fn reclaimable_tail_shrink_target(&self) -> Option<usize> {
        let records = self.memory_records.lock().ok()?;

        if records.len() != 1 {
            return None;
        }

        records[0].reclaimable_tail_shrink_target()
    }

    pub fn request_baseline_memory_shrink(&self) -> u64 {
        let target = self.memory_metrics.minimum_limit_bytes;

        self.memory_metrics.request_shrink(target);
        target
    }

    pub fn pending_shrink_target(&self) -> Option<u64> {
        self.memory_metrics.pending_shrink_target()
    }

    pub fn update_shrink_eligibility(&self, safe_target: Option<usize>) {
        self.memory_metrics.update_shrink_eligibility(safe_target);
    }

    pub fn current_linear_memory_bytes(&self) -> usize {
        self.memory_records
            .lock()
            .ok()
            .and_then(|records| records.first().map(|record| record.current_bytes()))
            .unwrap_or(0)
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }
}

/// Create a fresh persistent Wasmtime runtime for one logical instance.
///
/// The caller supplies the host-managed metrics and shared memory-record
/// collection so a replacement runtime can retain the logical instance's
/// resource history while receiving fresh Wasmtime execution resources.
async fn create_runtime_instance(
    pre: &ProxyPre<HostState>,
    workload_name: &str,
    instance_id: &str,
    telemetry: Arc<Telemetry>,
    memory_registry: Arc<MemoryRegistry>,
    memory_metrics: Arc<MemoryMetrics>,
    fuel_metrics: Arc<FuelMetrics>,
    instance_memory_records: Arc<StdMutex<Vec<Arc<MemoryRecord>>>>,
    memory_registration_lock: Arc<Mutex<()>>,
    network_config: Option<(Arc<ServiceRegistry>, Arc<String>)>,
) -> wasmtime::Result<RuntimeInstance> {
    let request_context = Arc::new(StdMutex::new(None));

    let limits = MemoryLimiter::new(Arc::clone(&memory_metrics));

    let hooks = RuntimeHttpHooks::new(
        workload_name.to_string(),
        instance_id.to_string(),
        Arc::clone(&telemetry),
        Arc::clone(&request_context),
    );

    let mut host_state = HostState {
        table: ResourceTable::new(),
        wasi: WasiCtx::builder().inherit_stdio().build(),
        http: WasiHttpCtx::new(),
        limits,
        hooks,
        request_context,
        memory_records: Arc::clone(&instance_memory_records),
    };

    // Restore network configuration when creating a replacement runtime.
    if let Some((registry, internal_token)) = network_config {
        host_state.configure_network(registry, internal_token);
    }

    let mut store = Store::new(pre.engine(), host_state);

    store.limiter(|state| &mut state.limits);
    store.set_epoch_deadline(EPOCH_DEADLINE_TICKS as u64);
    // Preserve the logical instance's current adaptive fuel budget.
    store.set_fuel(fuel_metrics.current_budget())?;

    // Identify memory records created by this instantiation.
    let _registration_guard = memory_registration_lock.lock().await;

    let records_before = memory_registry.records();

    let component_instance = pre.instance_pre().instantiate_async(&mut store).await?;

    let proxy = Proxy::new(&mut store, &component_instance)?;

    let records_after = memory_registry.records();

    let new_records: Vec<Arc<MemoryRecord>> = records_after
        .into_iter()
        .filter(|record| {
            !records_before
                .iter()
                .any(|previous| Arc::ptr_eq(previous, record))
        })
        .collect();

    {
        let mut records = instance_memory_records
            .lock()
            .map_err(|_| wasmtime::Error::msg("memory records mutex poisoned"))?;

        *records = new_records;

        println!(
            "[memory] instance={} registered_memories={}",
            instance_id,
            records.len()
        );
    }

    Ok(RuntimeInstance {
        store,
        component_instance,
        proxy,
    })
}

/// A workload owns a pool of persistent instances.
pub struct InstancePool {
    pub slots: Vec<Arc<InstanceSlot>>,
    cursor: AtomicUsize,

    // Retained dependencies for runtime recovery.
    pre: Arc<ProxyPre<HostState>>,
    workload_name: String,
    telemetry: Arc<Telemetry>,
    memory_registry: Arc<MemoryRegistry>,
    memory_registration_lock: Arc<Mutex<()>>,

    // Set after all services have been registered.
    network_config: RwLock<Option<(Arc<ServiceRegistry>, Arc<String>)>>,
}

const RECOVERY_READINESS_TIMEOUT: Duration = Duration::from_secs(5);

struct ReadinessResult {
    status_code: u16,
    body_verified: bool,
    duration_ms: u128,
}

/// Aborts the temporary readiness server if the probe exits early.
///
/// This prevents a failed or cancelled readiness check from leaving
/// a detached listener task behind.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn verify_runtime_readiness(
    runtime: &mut RuntimeInstance,
    fuel_metrics: &FuelMetrics,
) -> wasmtime::Result<ReadinessResult> {
    let started_at = Instant::now();
    // ---------------------------------------------------------
    // 1. Create a temporary loopback HTTP server.
    //
    // This gives us a genuine hyper::Request<Incoming>,
    // which is required by WasiHttpCtx::new_incoming_request().
    // ---------------------------------------------------------
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.map_err(|error| {
        wasmtime::Error::msg(format!("readiness listener creation failed: {error}"))
    })?;

    let address = listener.local_addr().map_err(|error| {
        wasmtime::Error::msg(format!("readiness listener address failed: {error}"))
    })?;

    let (request_tx, request_rx) = oneshot::channel::<Request<Incoming>>();

    let request_tx = Arc::new(StdMutex::new(Some(request_tx)));

    // ---------------------------------------------------------
    // 2. Serve one internal HTTP request and forward it to
    //    the readiness probe.
    // ---------------------------------------------------------

    let mut server_task = AbortOnDrop(tokio::spawn(async move {
        let (stream, _) = listener.accept().await.map_err(|error| error.to_string())?;

        let request_sender = Arc::clone(&request_tx);

        let service = service_fn(move |request: Request<Incoming>| {
            let request_sender = Arc::clone(&request_sender);

            async move {
                let sender = request_sender.lock().unwrap().take();

                if let Some(sender) = sender {
                    let _ = sender.send(request);
                }

                let response = Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(Full::new(Bytes::new()))
                    .expect("valid internal readiness response");

                Ok::<_, Infallible>(response)
            }
        });

        http1::Builder::new()
            .serve_connection(TokioIo::new(stream), service)
            .await
            .map_err(|error| error.to_string())?;

        Ok::<(), String>(())
    }));

    // ---------------------------------------------------------
    // 3. Generate a real GET /health request.
    // ---------------------------------------------------------

    let url = format!("http://{address}/health");

    let client_result = tokio::time::timeout(
        RECOVERY_READINESS_TIMEOUT,
        reqwest::Client::new().get(&url).send(),
    )
    .await
    .map_err(|_| wasmtime::Error::msg("readiness HTTP request timed out"))?
    .map_err(|error| wasmtime::Error::msg(format!("readiness HTTP request failed: {error}")))?;

    // The internal transport should receive the HTTP 204
    // response from the temporary Hyper server.
    if !client_result.status().is_success() {
        return Err(wasmtime::Error::msg(format!(
            "readiness transport returned HTTP {}",
            client_result.status()
        )));
    }

    // Obtain the genuine Incoming request.
    let request = tokio::time::timeout(RECOVERY_READINESS_TIMEOUT, request_rx)
        .await
        .map_err(|_| wasmtime::Error::msg("readiness request forwarding timed out"))?
        .map_err(|_| wasmtime::Error::msg("readiness request channel closed"))?;

    // The temporary HTTP server should now have completed.
    let server_result = tokio::time::timeout(RECOVERY_READINESS_TIMEOUT, &mut server_task.0)
        .await
        .map_err(|_| wasmtime::Error::msg("readiness HTTP server timed out"))?
        .map_err(|error| {
            wasmtime::Error::msg(format!("readiness HTTP server task failed: {error}"))
        })?;

    server_result
        .map_err(|error| wasmtime::Error::msg(format!("readiness HTTP server failed: {error}")))?;

    // ---------------------------------------------------------
    // 4. Convert the HTTP request into a WASI HTTP request.
    // ---------------------------------------------------------

    runtime.store.set_fuel(fuel_metrics.current_budget())?;

    let incoming = runtime
        .store
        .data_mut()
        .http()
        .new_incoming_request(Scheme::Http, request)
        .map_err(|error| {
            wasmtime::Error::msg(format!("failed to create WASI readiness request: {error}"))
        })?;

    let (response_tx, mut response_rx) = oneshot::channel();

    let out = runtime
        .store
        .data_mut()
        .http()
        .new_response_outparam(response_tx)
        .map_err(|error| {
            wasmtime::Error::msg(format!("failed to create WASI readiness response: {error}"))
        })?;

    // ---------------------------------------------------------
    // 5. Execute the guest's actual /health handler.
    // ---------------------------------------------------------

    let handler = runtime.proxy.wasi_http_incoming_handler();

    let execution = handler.call_handle(&mut runtime.store, incoming, out);

    let execution_result = tokio::time::timeout(RECOVERY_READINESS_TIMEOUT, execution).await;

    runtime.store.data_mut().clear_request_context();

    match execution_result {
        Ok(Ok(())) => {}

        Ok(Err(error)) => {
            return Err(wasmtime::Error::msg(format!(
                "readiness guest execution failed: {error}"
            )));
        }

        Err(_) => {
            return Err(wasmtime::Error::msg("readiness guest execution timed out"));
        }
    }

    // ---------------------------------------------------------
    // 6. Retrieve the guest-generated HTTP response.
    // ---------------------------------------------------------

    let response = tokio::time::timeout(RECOVERY_READINESS_TIMEOUT, &mut response_rx)
        .await
        .map_err(|_| wasmtime::Error::msg("readiness response timed out"))?
        .map_err(|error| {
            wasmtime::Error::msg(format!("readiness response channel failed: {error}"))
        })?
        .map_err(|error| {
            wasmtime::Error::msg(format!("guest readiness response failed: {error}"))
        })?;

    let status_code = response.status().as_u16();

    let (_, body) = response.into_parts();

    let collected = tokio::time::timeout(RECOVERY_READINESS_TIMEOUT, body.collect())
        .await
        .map_err(|_| wasmtime::Error::msg("readiness response body timed out"))?
        .map_err(|error| {
            wasmtime::Error::msg(format!(
                "readiness response body collection failed: {error}"
            ))
        })?;

    let body_bytes = collected.to_bytes();

    // ---------------------------------------------------------
    // 7. Verify HTTP status and application-level health.
    // ---------------------------------------------------------

    if status_code != StatusCode::OK.as_u16() {
        return Err(wasmtime::Error::msg(format!(
            "readiness verification returned HTTP {status_code}"
        )));
    }

    let body_json: serde_json::Value = serde_json::from_slice(&body_bytes).map_err(|error| {
        wasmtime::Error::msg(format!("readiness response is not valid JSON: {error}"))
    })?;

    let body_verified =
        body_json.get("status").and_then(serde_json::Value::as_str) == Some("healthy");

    if !body_verified {
        return Err(wasmtime::Error::msg(format!(
            "readiness body verification failed: {}",
            String::from_utf8_lossy(&body_bytes)
        )));
    }

    Ok(ReadinessResult {
        status_code,
        body_verified,
        duration_ms: started_at.elapsed().as_millis(),
    })
}

impl InstancePool {
    pub async fn create(
        pre: Arc<ProxyPre<HostState>>,
        workload_name: &str,
        instance_count: usize,
        memory_limit_bytes: u64,
        telemetry: Arc<Telemetry>,
        memory_registry: Arc<MemoryRegistry>,
        memory_registration_lock: Arc<Mutex<()>>,
    ) -> wasmtime::Result<Self> {
        let _memory_limit = usize::try_from(memory_limit_bytes).map_err(|_| {
            wasmtime::Error::msg(format!(
                "Memory limit for workload '{}' exceeds this platform's addressable size",
                workload_name
            ))
        })?;

        let mut slots = Vec::with_capacity(instance_count);

        for index in 0..instance_count {
            let instance_id = format!("{}-inst-{:03}", workload_name, index + 1);

            telemetry.record(
                "instance.created",
                workload_name,
                Some(&instance_id),
                None,
                json!({
                    "creation_reason": "runtime_startup",
                    "instance_index": index + 1,
                    "memory_limit_bytes": memory_limit_bytes
                }),
            );

            let memory_metrics = Arc::new(MemoryMetrics::new(memory_limit_bytes));
            let fuel_metrics = Arc::new(FuelMetrics::new(WASM_FUEL_BUDGET));

            let instance_memory_records = Arc::new(StdMutex::new(Vec::<Arc<MemoryRecord>>::new()));

            let runtime = create_runtime_instance(
                &pre,
                workload_name,
                &instance_id,
                Arc::clone(&telemetry),
                Arc::clone(&memory_registry),
                Arc::clone(&memory_metrics),
                Arc::clone(&fuel_metrics),
                Arc::clone(&instance_memory_records),
                Arc::clone(&memory_registration_lock),
                None,
            )
            .await?;

            let slot_memory_records = instance_memory_records
                .lock()
                .expect("memory records mutex poisoned")
                .clone();

            println!(
                "[memory] instance={} registered_memories={}",
                instance_id,
                slot_memory_records.len()
            );

            let memory = memory_metrics.snapshot();

            telemetry.record(
                "instance.ready",
                workload_name,
                Some(&instance_id),
                None,
                json!({
                    "lifecycle": "persistent",
                    "instance_index": index + 1,
                    "memory_limit_bytes": memory_limit_bytes,
                    "largest_observed_linear_memory_bytes":
                        memory.largest_observed_linear_memory_bytes
                }),
            );

            let (request_tx, request_rx) = mpsc::channel::<RequestJob>(MAX_QUEUED_REQUESTS);

            slots.push(Arc::new(InstanceSlot {
                id: instance_id,
                runtime: Arc::new(Mutex::new(runtime)),
                memory_metrics,
                memory_records: Arc::clone(&instance_memory_records),
                fuel_metrics,
                healthy: AtomicBool::new(true),
                requests_completed: AtomicU64::new(0),
                requests_failed: AtomicU64::new(0),
                fuel_exhaustions: AtomicU64::new(0),
                last_observed_requests_failed: AtomicU64::new(0),
                last_observed_fuel_exhaustions: AtomicU64::new(0),
                request_tx,
                request_rx: Mutex::new(Some(request_rx)),
                generation: AtomicU64::new(1),
                recovery_lock: Mutex::new(()),
            }));
        }

        Ok(Self {
            slots,
            cursor: AtomicUsize::new(0),

            pre,
            workload_name: workload_name.to_string(),
            telemetry,
            memory_registry,
            memory_registration_lock,

            network_config: RwLock::new(None),
        })
    }

    /// Configure the internal network after all workload listeners
    /// have been registered.
    pub async fn configure_network(
        &self,
        registry: Arc<ServiceRegistry>,
        internal_token: Arc<String>,
    ) {
        // Retain configuration for future replacement runtimes.
        {
            let mut config = self.network_config.write().await;

            *config = Some((Arc::clone(&registry), Arc::clone(&internal_token)));
        }

        // Configure currently running instances.
        for slot in &self.slots {
            let mut runtime = slot.runtime.lock().await;

            runtime
                .store
                .data_mut()
                .configure_network(Arc::clone(&registry), Arc::clone(&internal_token));
        }
    }
    /// Round-robin selection among healthy instances.
    pub fn select(&self) -> Option<Arc<InstanceSlot>> {
        if self.slots.is_empty() {
            return None;
        }

        let slot_count = self.slots.len();
        let start = self.cursor.fetch_add(1, Ordering::Relaxed) % slot_count;

        for offset in 0..slot_count {
            let index = start.wrapping_add(offset) % slot_count;
            let slot = &self.slots[index];

            if slot.is_healthy() {
                return Some(Arc::clone(slot));
            }
        }

        None
    }

    pub fn len(&self) -> usize {
        self.slots.len()
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    async fn current_network_config(&self) -> Option<(Arc<ServiceRegistry>, Arc<String>)> {
        self.network_config.read().await.clone()
    }

    pub async fn recover_slot(&self, slot: &Arc<InstanceSlot>) -> wasmtime::Result<bool> {
        // Prevent concurrent recovery attempts for this instance.
        let _recovery_guard = slot.recovery_lock.lock().await;

        // Another recovery may already have restored this slot.
        if slot.is_healthy() {
            return Ok(true);
        }

        let recovery_started_at = Instant::now();
        let previous_generation = slot.generation();

        self.telemetry.record(
            "service.recovery.started",
            &self.workload_name,
            Some(&slot.id),
            None,
            json!({
                "previous_generation": previous_generation,
                "recovery_strategy": "transactional_runtime_reinitialization",
                "preserve_service_identity": true,
                "preserve_request_queue": true,
                "readiness_verification_required": true
            }),
        );

        let network_config = self.current_network_config().await;

        // ---------------------------------------------------------
        // 1. Build replacement using temporary memory records.
        //
        // Do not modify the active slot's memory records yet.
        // ---------------------------------------------------------

        let temporary_memory_records = Arc::new(StdMutex::new(Vec::new()));

        let mut replacement = match create_runtime_instance(
            &self.pre,
            &self.workload_name,
            &slot.id,
            Arc::clone(&self.telemetry),
            Arc::clone(&self.memory_registry),
            Arc::clone(&slot.memory_metrics),
            Arc::clone(&slot.fuel_metrics),
            Arc::clone(&temporary_memory_records),
            Arc::clone(&self.memory_registration_lock),
            network_config,
        )
        .await
        {
            Ok(runtime) => runtime,

            Err(error) => {
                self.telemetry.record(
                    "service.recovery.failed",
                    &self.workload_name,
                    Some(&slot.id),
                    None,
                    json!({
                        "previous_generation": previous_generation,
                        "failure_stage": "runtime_initialization",
                        "error": error.to_string(),
                        "instance_health": "unhealthy"
                    }),
                );

                return Err(error);
            }
        };

        self.telemetry.record(
            "service.recovery.runtime_initialized",
            &self.workload_name,
            Some(&slot.id),
            None,
            json!({
                "previous_generation": previous_generation,
                "runtime_initialized": true,
                "runtime_activated": false
            }),
        );

        // ---------------------------------------------------------
        // 2. Verify the replacement before activating it.
        // ---------------------------------------------------------

        let readiness_started_at = Instant::now();

        self.telemetry.record(
            "service.recovery.readiness_check.started",
            &self.workload_name,
            Some(&slot.id),
            None,
            json!({
                "previous_generation": previous_generation,
                "probe": "GET /health",
                "expected_status": 200,
                "expected_body_status": "healthy"
            }),
        );

        let readiness_result = match tokio::time::timeout(
            RECOVERY_READINESS_TIMEOUT,
            verify_runtime_readiness(&mut replacement, &slot.fuel_metrics),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(wasmtime::Error::msg(
                "total runtime readiness deadline exceeded",
            )),
        };

        // Test-only fault injection.
        //
        // The real guest GET /health probe always executes first.
        // The first N successful readiness probes are deliberately rejected.
        // Subsequent probes are allowed to pass.
        let target_instance = self.workload_name == "users" && slot.id.as_str() == "users-inst-001";

        let readiness_failure_limit = std::env::var("RUNTIME_HOST_TEST_FORCE_READINESS_FAILURES")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);

        let inject_readiness_failure = readiness_result.is_ok()
            && target_instance
            && readiness_failure_limit > 0
            && READINESS_FAILURES_INJECTED
                .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                    if current < readiness_failure_limit {
                        Some(current + 1)
                    } else {
                        None
                    }
                })
                .is_ok();

        let readiness_result = if inject_readiness_failure {
            eprintln!(
                "[test] Injecting readiness rejection: workload={} instance={} injected={}/{}",
                self.workload_name,
                slot.id,
                READINESS_FAILURES_INJECTED.load(Ordering::Acquire),
                readiness_failure_limit,
            );

            Err(wasmtime::Error::msg(
                "test-only readiness rejection after successful guest health probe",
            ))
        } else {
            readiness_result
        };

        let readiness = match readiness_result {
            Ok(result) => result,

            Err(error) => {
                let readiness_duration_ms = readiness_started_at.elapsed().as_millis();

                self.telemetry.record(
                    "service.recovery.readiness_check.failed",
                    &self.workload_name,
                    Some(&slot.id),
                    None,
                    json!({
                        "previous_generation": previous_generation,
                        "probe": "GET /health",
                        "duration_ms": readiness_duration_ms,
                        "error": error.to_string()
                    }),
                );

                self.telemetry.record(
                    "service.recovery.failed",
                    &self.workload_name,
                    Some(&slot.id),
                    None,
                    json!({
                        "previous_generation": previous_generation,
                        "failure_stage": "readiness_verification",
                        "error": error.to_string(),
                        "instance_health": "unhealthy",
                        "replacement_activated": false
                    }),
                );

                // The replacement is dropped here.
                // The existing slot remains unhealthy.
                // Its generation and active runtime are unchanged.
                return Err(error);
            }
        };

        self.telemetry.record(
            "service.recovery.readiness_check.completed",
            &self.workload_name,
            Some(&slot.id),
            None,
            json!({
                "previous_generation": previous_generation,
                "probe": "GET /health",
                "status_code": readiness.status_code,
                "body_verified": readiness.body_verified,
                "duration_ms": readiness.duration_ms,
                "readiness": "ready"
            }),
        );

        // ---------------------------------------------------------
        // 3. Commit the replacement transaction.
        //
        // Readiness has passed. We can now update the active slot.
        // ---------------------------------------------------------

        {
            // Acquire the runtime lock before modifying the active
            // memory-record collection.
            let mut current_runtime = slot.runtime.lock().await;

            // Copy the newly registered memory records.
            let new_memory_records = {
                let temporary_records = temporary_memory_records
                    .lock()
                    .map_err(|_| wasmtime::Error::msg("temporary memory-record lock poisoned"))?;

                temporary_records.clone()
            };

            // Commit the new records to the persistent slot.
            {
                let mut active_records = slot
                    .memory_records
                    .lock()
                    .map_err(|_| wasmtime::Error::msg("active memory-record lock poisoned"))?;

                *active_records = new_memory_records;
            }

            // Rebind the replacement HostState to the persistent
            // memory-record collection owned by the logical slot.
            replacement.store.data_mut().memory_records = Arc::clone(&slot.memory_records);

            // Activate the replacement runtime.
            *current_runtime = replacement;
        }

        // ---------------------------------------------------------
        // 4. Publish the new generation and restore availability.
        // ---------------------------------------------------------

        let new_generation = slot.generation.fetch_add(1, Ordering::SeqCst) + 1;

        slot.mark_healthy();

        let total_recovery_duration_ms = recovery_started_at.elapsed().as_millis();

        self.telemetry.record(
            "instance.generation.changed",
            &self.workload_name,
            Some(&slot.id),
            None,
            json!({
                "previous_generation": previous_generation,
                "new_generation": new_generation
            }),
        );

        self.telemetry.record(
            "service.recovery.completed",
            &self.workload_name,
            Some(&slot.id),
            None,
            json!({
                "generation": new_generation,
                "recovery_strategy": "transactional_runtime_reinitialization",
                "instance_health": "healthy",
                "store_replaced": true,
                "component_replaced": true,
                "readiness_verified": true,
                "readiness_status_code": readiness.status_code,
                "readiness_body_verified": readiness.body_verified,
                "readiness_duration_ms": readiness.duration_ms,
                "total_recovery_duration_ms": total_recovery_duration_ms,
                "logical_instance_preserved": true,
                "request_queue_preserved": true,
                "failed_request_replayed": false
            }),
        );

        println!(
            "[recovery] workload={} instance={} generation={} status=healthy readiness={}ms total={}ms",
            self.workload_name,
            slot.id,
            new_generation,
            readiness.duration_ms,
            total_recovery_duration_ms
        );

        Ok(true)
    }
}
