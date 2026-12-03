use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use serde_json::json;
use tokio::sync::Mutex;

use wasmtime::component::ResourceTable;
use wasmtime::{ResourceLimiter, Store};

use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};
use wasmtime_wasi_http::{
    WasiHttpCtx, WasiHttpCtxView, WasiHttpView,
    p2::bindings::{Proxy, ProxyPre},
};

use crate::telemetry::Telemetry;

pub const WASM_FUEL_BUDGET: u64 = 1_000_000_000;
pub const EPOCH_DEADLINE_TICKS: u8 = 40;

#[derive(Debug, Clone, Copy)]
pub struct MemoryMetricsSnapshot {
    pub configured_limit_bytes: u64,
    pub largest_observed_linear_memory_bytes: u64,
    pub peak_linear_memory_bytes: u64,
    pub growth_attempts: u64,
    pub denied_growth_attempts: u64,
    pub allocation_failures: u64,
    pub last_denied_current_bytes: u64,
    pub last_denied_requested_bytes: u64,
}

pub struct MemoryMetrics {
    configured_limit_bytes: AtomicU64,
    largest_observed_linear_memory_bytes: AtomicU64,
    peak_linear_memory_bytes: AtomicU64,
    growth_attempts: AtomicU64,
    denied_growth_attempts: AtomicU64,
    allocation_failures: AtomicU64,
    last_denied_current_bytes: AtomicU64,
    last_denied_requested_bytes: AtomicU64,
}

impl MemoryMetrics {
    pub fn new(configured_limit_bytes: u64) -> Self {
        Self {
            configured_limit_bytes: AtomicU64::new(configured_limit_bytes),
            largest_observed_linear_memory_bytes: AtomicU64::new(0),
            peak_linear_memory_bytes: AtomicU64::new(0),
            growth_attempts: AtomicU64::new(0),
            denied_growth_attempts: AtomicU64::new(0),
            allocation_failures: AtomicU64::new(0),
            last_denied_current_bytes: AtomicU64::new(0),
            last_denied_requested_bytes: AtomicU64::new(0),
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
            last_denied_current_bytes: self.last_denied_current_bytes.load(Ordering::Acquire),
            last_denied_requested_bytes: self.last_denied_requested_bytes.load(Ordering::Acquire),
        }
    }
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
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        let current_bytes = current as u64;
        let desired_bytes = desired as u64;

        self.metrics.growth_attempts.fetch_add(1, Ordering::Relaxed);

        self.metrics
            .largest_observed_linear_memory_bytes
            .fetch_max(current_bytes, Ordering::AcqRel);

        let configured_limit = self.metrics.configured_limit_bytes.load(Ordering::Acquire);

        if desired_bytes > configured_limit {
            self.metrics
                .denied_growth_attempts
                .fetch_add(1, Ordering::Relaxed);

            self.metrics
                .last_denied_current_bytes
                .store(current_bytes, Ordering::Release);

            self.metrics
                .last_denied_requested_bytes
                .store(desired_bytes, Ordering::Release);

            return Ok(false);
        }

        self.metrics
            .largest_observed_linear_memory_bytes
            .fetch_max(desired_bytes, Ordering::AcqRel);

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

    fn memory_grow_failed(&mut self, _error: wasmtime::Error) -> wasmtime::Result<()> {
        self.metrics
            .allocation_failures
            .fetch_add(1, Ordering::Relaxed);

        Ok(())
    }
}

pub struct HostState {
    table: ResourceTable,
    wasi: WasiCtx,
    http: WasiHttpCtx,
    limits: MemoryLimiter,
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
            hooks: Default::default(),
        }
    }
}

/// One persistent Wasmtime execution environment.
pub struct RuntimeInstance {
    pub store: Store<HostState>,
    pub proxy: Proxy,
}

/// A slot represents one independently managed instance.
pub struct InstanceSlot {
    pub id: String,
    pub runtime: Arc<Mutex<RuntimeInstance>>,
    pub memory_metrics: Arc<MemoryMetrics>,
    healthy: AtomicBool,
}

impl InstanceSlot {
    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Acquire)
    }

    pub fn mark_unhealthy(&self) {
        self.healthy.store(false, Ordering::Release);
    }
}

/// A workload owns a pool of persistent instances.
pub struct InstancePool {
    slots: Vec<Arc<InstanceSlot>>,
    cursor: AtomicUsize,
}

impl InstancePool {
    pub async fn create(
        pre: &ProxyPre<HostState>,
        workload_name: &str,
        instance_count: usize,
        memory_limit_bytes: u64,
        telemetry: Arc<Telemetry>,
    ) -> wasmtime::Result<Self> {
        // Validate that the configured value is addressable on this platform.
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
            let limits = MemoryLimiter::new(Arc::clone(&memory_metrics));

            let mut store = Store::new(
                pre.engine(),
                HostState {
                    table: ResourceTable::new(),
                    wasi: WasiCtx::builder().inherit_stdio().build(),
                    http: WasiHttpCtx::new(),
                    limits,
                },
            );

            store.limiter(|state| &mut state.limits);

            store.set_epoch_deadline(EPOCH_DEADLINE_TICKS as u64);
            store.set_fuel(WASM_FUEL_BUDGET)?;

            // Instantiate once. Requests reuse this Store and Proxy.
            let proxy = pre.instantiate_async(&mut store).await?;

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

            let runtime = RuntimeInstance { store, proxy };

            slots.push(Arc::new(InstanceSlot {
                id: instance_id,
                runtime: Arc::new(Mutex::new(runtime)),
                memory_metrics,
                healthy: AtomicBool::new(true),
            }));
        }

        Ok(Self {
            slots,
            cursor: AtomicUsize::new(0),
        })
    }

    /// Round-robin selection among healthy instances.
    pub fn select(&self) -> Option<Arc<InstanceSlot>> {
        if self.slots.is_empty() {
            return None;
        }

        let start = self.cursor.fetch_add(1, Ordering::Relaxed);

        for offset in 0..self.slots.len() {
            let index = (start + offset) % self.slots.len();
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
}
