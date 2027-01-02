mod artifact;
mod config;
mod diagnosis;
mod gateway;
mod host_resources;
mod instance;
mod memory;
mod network;
mod telemetry;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Response, StatusCode, body::Incoming, server::conn::http1};
use serde_json::json;

use instance::{
    HostState, InstancePool, QueuedResponse, RequestCausalContext, RequestJob,
    mark_instance_memory_allocated, mark_instance_memory_reclaimable,
};

use std::{
    io::Read,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use telemetry::Telemetry;
use tokio::net::TcpListener;
use wasmtime::{Config, Engine, Result, component::Linker};

use memory::{MemoryRegistry, RuntimeMemoryCreator};

use wasmtime_wasi_http::{
    WasiHttpView,
    io::TokioIo,
    p2::bindings::{ProxyPre, http::types::Scheme},
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const EPOCH_TICK: Duration = Duration::from_millis(100);

const MEMORY_SHRINK_IDLE_THRESHOLD: std::time::Duration = std::time::Duration::from_secs(40);
const WORKER_IDLE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

type HostResponse = QueuedResponse;

fn classify_runtime_error(err: &wasmtime::Error) -> &'static str {
    match err.downcast_ref::<wasmtime::Trap>() {
        Some(wasmtime::Trap::Interrupt) => "runtime.epoch_interrupted",
        Some(wasmtime::Trap::OutOfFuel) => "resource.cpu.fuel_exhausted",
        Some(_) => "runtime.trap",
        None => "runtime.error",
    }
}

#[derive(Debug, Clone, Copy)]
struct CgroupPsiSample {
    memory_some_avg10: Option<f64>,
    memory_full_avg10: Option<f64>,
    cpu_some_avg10: Option<f64>,
    cpu_full_avg10: Option<f64>,
}

fn current_cgroup_directory() -> Option<std::path::PathBuf> {
    let contents = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let relative = contents.lines().find_map(|line| {
        let (hierarchy, path) = line.split_once("::")?;
        (hierarchy == "0").then_some(path)
    })?;
    Some(std::path::PathBuf::from("/sys/fs/cgroup").join(relative.trim_start_matches('/')))
}

fn parse_psi_avg10(contents: &str, category: &str) -> Option<f64> {
    let line = contents
        .lines()
        .find(|line| line.split_whitespace().next() == Some(category))?;
    line.split_whitespace()
        .find_map(|field| field.strip_prefix("avg10=")?.parse::<f64>().ok())
}

fn read_cgroup_psi_sample() -> CgroupPsiSample {
    let directory = current_cgroup_directory();
    let read_avg = |file: &str, category: &str| -> Option<f64> {
        let path = directory.as_ref()?.join(file);
        let contents = std::fs::read_to_string(path).ok()?;
        parse_psi_avg10(&contents, category)
    };

    CgroupPsiSample {
        memory_some_avg10: read_avg("memory.pressure", "some"),
        memory_full_avg10: read_avg("memory.pressure", "full"),
        cpu_some_avg10: read_avg("cpu.pressure", "some"),
        cpu_full_avg10: read_avg("cpu.pressure", "full"),
    }
}

fn pressure_level(
    some_avg10: Option<f64>,
    full_avg10: Option<f64>,
    thresholds: (f64, f64, f64),
) -> &'static str {
    let (elevated, high, critical) = thresholds;
    let Some(some) = some_avg10 else {
        return "unavailable";
    };
    let full = full_avg10.unwrap_or(0.0);

    if some >= critical || full >= 2.0 {
        "critical"
    } else if some >= high || full >= 0.5 {
        "high"
    } else if some >= elevated || full > 0.0 {
        "elevated"
    } else {
        "normal"
    }
}

/// Emit a read-only correlation snapshot for one instance.
/// Host PSI is sampled from the runtime-host's own cgroup; it is not
/// per-instance accounting and must not be interpreted as proof of causality.
fn record_instance_host_correlation(server: &Server, slot: &instance::InstanceSlot) {
    let memory = slot.memory_metrics.snapshot();
    let fuel = slot.fuel_metrics.snapshot();
    let fuel_utilization_percent = if fuel.last_execution_budget > 0 {
        fuel.last_consumed as f64 / fuel.last_execution_budget as f64 * 100.0
    } else {
        0.0
    };
    let fuel_trend_active = fuel.rising_samples >= 2;
    let current_memory_bytes = slot.current_linear_memory_bytes() as u64;
    let memory_utilization_percent = if memory.configured_limit_bytes > 0 {
        Some(current_memory_bytes as f64 / memory.configured_limit_bytes as f64 * 100.0)
    } else {
        None
    };

    let queue_capacity = slot.queue_capacity();
    let queue_depth = slot.queue_depth();
    let queue_utilization_percent = if queue_capacity > 0 {
        Some(queue_depth as f64 / queue_capacity as f64 * 100.0)
    } else {
        None
    };

    let (requests_completed, requests_failed, fuel_exhaustions) = slot.request_counters();
    let (failed_delta, fuel_exhaustions_delta) = slot.take_request_counter_deltas();

    // Keep historical failure detection separate from the per-sample delta.
    // The delta is consumed by this observer and becomes zero on later samples;
    // the cumulative counters preserve evidence that this instance has failed.
    let instance_failure_detected = requests_failed > 0;
    let instance_cpu_failure_detected = fuel_exhaustions > 0;
    let instance_cpu_failure_since_previous_sample = fuel_exhaustions_delta > 0;

    let psi = read_cgroup_psi_sample();
    let host_memory_level = pressure_level(
        psi.memory_some_avg10,
        psi.memory_full_avg10,
        (1.0, 5.0, 10.0),
    );
    let host_cpu_level = pressure_level(psi.cpu_some_avg10, psi.cpu_full_avg10, (5.0, 10.0, 20.0));

    let memory_util = memory_utilization_percent.unwrap_or(0.0);
    let queue_util = queue_utilization_percent.unwrap_or(0.0);

    let instance_pressure =
        if memory_util >= 95.0 || queue_util >= 95.0 || fuel_utilization_percent >= 95.0 {
            "critical"
        } else if memory_util >= 90.0
            || queue_util >= 85.0
            || fuel_utilization_percent >= 70.0
            || fuel_trend_active
            || fuel_exhaustions_delta > 0
        {
            "high"
        } else if memory_util >= 80.0
            || queue_util >= 70.0
            || fuel_utilization_percent >= 50.0
            || failed_delta > 0
        {
            "elevated"
        } else {
            "normal"
        };

    let host_memory_active = matches!(host_memory_level, "elevated" | "high" | "critical");
    let host_cpu_active = matches!(host_cpu_level, "elevated" | "high" | "critical");

    let possible_memory_contributor = host_memory_active && memory_util >= 80.0;
    let possible_cpu_contributor = host_cpu_active
        && (queue_util >= 70.0
            || fuel_utilization_percent >= 70.0
            || fuel_trend_active
            || fuel_exhaustions_delta > 0);

    let host_pressure_available = psi.memory_some_avg10.is_some() || psi.cpu_some_avg10.is_some();
    let host_correlated = host_pressure_available
        && instance_pressure != "normal"
        && (host_memory_active || host_cpu_active);

    let mut reasons = Vec::new();
    if memory_util >= 80.0 {
        reasons.push("instance_memory_utilization_elevated");
    }
    if queue_util >= 70.0 {
        reasons.push("instance_queue_utilization_elevated");
    }
    if instance_failure_detected {
        reasons.push("instance_request_failure_observed");
    }
    if failed_delta > 0 {
        reasons.push("instance_failed_requests_since_previous_sample");
    }
    if instance_cpu_failure_detected {
        reasons.push("instance_cpu_fuel_exhaustion_observed");
    }
    if instance_cpu_failure_since_previous_sample {
        reasons.push("instance_cpu_fuel_exhaustion_since_previous_sample");
    }
    if fuel_trend_active {
        reasons.push("instance_fuel_consumption_rising");
    }
    if fuel_utilization_percent >= 70.0 {
        reasons.push("instance_fuel_budget_utilization_high");
    }
    if host_memory_active {
        reasons.push("host_cgroup_memory_pressure");
    }
    if host_cpu_active {
        reasons.push("host_cgroup_cpu_pressure");
    }

    server.telemetry.record(
        "resource.instance_host_correlation",
        &server.component,
        Some(&slot.id),
        None,
        json!({
            "instance_health": if slot.is_healthy() { "healthy" } else { "unhealthy" },
            "instance_failure_detected": instance_failure_detected,
            "instance_cpu_failure_detected": instance_cpu_failure_detected,
            "instance_cpu_failure_since_previous_sample": instance_cpu_failure_since_previous_sample,
            "instance_pressure_level": instance_pressure,
            "current_linear_memory_bytes": current_memory_bytes,
            "configured_memory_limit_bytes": memory.configured_limit_bytes,
            "peak_linear_memory_bytes": memory.peak_linear_memory_bytes,
            "memory_utilization_percent": memory_utilization_percent,
            "queue_depth": queue_depth,
            "queue_capacity": queue_capacity,
            "queue_utilization_percent": queue_utilization_percent,
            "requests_completed_total": requests_completed,
            "requests_failed_total": requests_failed,
            "fuel_exhaustions_total": fuel_exhaustions,
            "configured_fuel_budget": fuel.configured_budget,
            "last_execution_fuel_budget": fuel.last_execution_budget,
            "last_request_fuel_consumed": fuel.last_consumed,
            "ewma_fuel_consumed": fuel.ewma_consumed,
            "fuel_observation_samples": fuel.samples,
            "fuel_rising_samples": fuel.rising_samples,
            "fuel_reconfigurations_total": fuel.reconfigurations,
            "fuel_exhaustions_observed": fuel.exhaustions,
            "fuel_utilization_percent": fuel_utilization_percent,
            "fuel_trend_active": fuel_trend_active,
            "failed_requests_since_previous_sample": failed_delta,
            "fuel_exhaustions_since_previous_sample": fuel_exhaustions_delta,
            "host_memory_pressure_level": host_memory_level,
            "host_cpu_pressure_level": host_cpu_level,
            "host_memory_psi_some_avg10": psi.memory_some_avg10,
            "host_memory_psi_full_avg10": psi.memory_full_avg10,
            "host_cpu_psi_some_avg10": psi.cpu_some_avg10,
            "host_cpu_psi_full_avg10": psi.cpu_full_avg10,
            "host_pressure_available": host_pressure_available,
            "host_correlated": host_correlated,
            "possible_memory_contributor": possible_memory_contributor,
            "possible_cpu_contributor": possible_cpu_contributor,
            "host_cpu_pressure_correlated_with_instance": host_cpu_active
                && instance_cpu_failure_since_previous_sample,
            "correlation_is_heuristic_not_causal_proof": true,
            "reasons": reasons
        }),
    );
}

fn service_unavailable(message: &'static str) -> HostResponse {
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header("content-type", "application/json")
        .body(Full::new(Bytes::from(format!(
            r#"{{"error":"{}"}}"#,
            message
        ))))
        .expect("valid 503 response")
}

struct Server {
    pool: Arc<InstancePool>,
    requests: AtomicU64,
    request_sequence: AtomicU64,
    telemetry: Arc<Telemetry>,
    component: String,
    internal_token: Arc<String>,
}

impl Server {
    // ------------------------------------------------------------
    // REQUEST ADMISSION
    //
    // This function does not execute WASM.
    // It authenticates the request, selects an instance,
    // and inserts the request into that instance's bounded queue.
    // ------------------------------------------------------------
    async fn handle(
        &self,
        req: hyper::Request<Incoming>,
        peer_addr: SocketAddr,
        local_addr: SocketAddr,
    ) -> Result<HostResponse> {
        let provided_token = req
            .headers()
            .get("x-runtime-internal-token")
            .and_then(|value| value.to_str().ok());

        // Authenticate before consuming queue capacity.
        if provided_token != Some(self.internal_token.as_str()) {
            return Ok(Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(Full::new(Bytes::new()))
                .expect("valid 403 response"));
        }

        let method = req.method().to_string();
        let path = req.uri().path().to_string();

        let Some(slot) = self.pool.select() else {
            self.telemetry.record(
                "request.failed",
                &self.component,
                None,
                None,
                json!({
                    "method": method,
                    "path": path,
                    "reason": "no_healthy_instances"
                }),
            );

            return Ok(service_unavailable("no healthy instances available"));
        };

        let instance_id = slot.id.clone();

        // Assign a stable request identity at admission, before queueing.
        let request_number = self.request_sequence.fetch_add(1, Ordering::Relaxed) + 1;

        let request_id = format!("{}-req-{:06}", self.component, request_number);
        let admitted_generation = slot.generation();

        let (response_tx, response_rx) =
            tokio::sync::oneshot::channel::<std::result::Result<HostResponse, String>>();

        let job = RequestJob {
            request: req,
            peer_addr,
            local_addr,
            request_id: request_id.clone(),
            admitted_generation,
            response_tx,
        };

        // Non-blocking bounded admission.
        // Full queue or closed worker means immediate rejection.
        if slot.enqueue(job).is_err() {
            self.telemetry.record(
                "request.failed",
                &self.component,
                Some(&instance_id),
                Some(&request_id),
                json!({
                    "method": method,
                    "path": path,
                    "reason": "request_queue_full",
                    "admitted_generation": admitted_generation,
                    "queue_capacity": instance::MAX_QUEUED_REQUESTS
                }),
            );

            return Ok(service_unavailable("instance request queue full"));
        }

        self.telemetry.record(
            "request.queued",
            &self.component,
            Some(&instance_id),
            Some(&request_id),
            json!({
                "method": method,
                "path": path,
                "request_id": request_id,
                "admitted_generation": admitted_generation,
                "queue_depth": slot.queue_depth(),
                "queue_capacity": instance::MAX_QUEUED_REQUESTS
            }),
        );

        // Wait for this queued request to be processed by its worker.
        match response_rx.await {
            Ok(Ok(response)) => Ok(response),

            Ok(Err(error)) => {
                eprintln!(
                    "Queued request execution failed: workload={} instance={} error={}",
                    self.component, instance_id, error
                );

                Ok(Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body(Full::new(Bytes::new()))
                    .expect("valid 500 response"))
            }

            Err(_) => {
                eprintln!(
                    "Request worker stopped before responding: workload={} instance={}",
                    self.component, instance_id
                );

                Ok(service_unavailable("request worker unavailable"))
            }
        }
    }

    // ------------------------------------------------------------
    // WORKER STARTUP
    //
    // One worker per persistent instance.
    // Each worker consumes its instance's FIFO request queue.
    // ------------------------------------------------------------
    fn start_workers(self: &Arc<Self>) {
        for slot in &self.pool.slots {
            let server = Arc::clone(self);
            let slot = Arc::clone(slot);

            tokio::spawn(async move {
                let Some(mut receiver) = slot.take_request_receiver().await else {
                    eprintln!("Request worker receiver already taken: {}", slot.id);
                    return;
                };

                println!(
                    "Request queue worker started: instance={} capacity={}",
                    slot.id,
                    instance::MAX_QUEUED_REQUESTS
                );

                // Measures idle time from the last completed request
                // or maintenance attempt.
                let mut last_activity = tokio::time::Instant::now();

                loop {
                    let job = match tokio::time::timeout(WORKER_IDLE_POLL_INTERVAL, receiver.recv())
                        .await
                    {
                        Ok(Some(job)) => {
                            //last_activity = tokio::time::Instant::now();
                            job
                        }

                        Ok(None) => break,

                        Err(_) => {
                            // Sample this instance even while it is idle so Layer 1
                            // retains host/instance observations between requests.
                            record_instance_host_correlation(&server, &slot);

                            let idle_duration = last_activity.elapsed();

                            if idle_duration >= MEMORY_SHRINK_IDLE_THRESHOLD
                                && receiver.is_empty()
                                && slot.is_healthy()
                            {
                                // Create a pending target only if one does not
                                // already exist. Do not overwrite an existing target.
                                if slot.pending_shrink_target().is_none() {
                                    let target = slot.request_baseline_memory_shrink();

                                    println!(
                                        "Memory shrink requested: instance={} target={} MiB",
                                        slot.id,
                                        target / (1024 * 1024),
                                    );
                                }

                                let pending_target = slot.pending_shrink_target();

                                let safe_tail_target = slot.reclaimable_tail_shrink_target();

                                slot.update_shrink_eligibility(safe_tail_target);

                                match (pending_target, safe_tail_target) {
                                    (Some(pending), Some(safe_target)) => {
                                        let pending = pending as usize;

                                        // safe_tail_target is the lowest logical
                                        // size currently safe to shrink to.
                                        //
                                        // Never shrink below the pending host target.
                                        // If the safe boundary is above that target,
                                        // perform only a partial shrink.
                                        let shrink_target = safe_target.max(pending);

                                        let current_size = slot.current_linear_memory_bytes();

                                        if shrink_target < current_size && shrink_target >= pending
                                        {
                                            match slot.shrink_linear_memory(shrink_target).await {
                                                Ok((
                                                    logical_removed,
                                                    resident_before,
                                                    resident_after,
                                                )) => {
                                                    if logical_removed > 0 {
                                                        let resident_reduction = resident_before
                                                            .saturating_sub(resident_after);

                                                        server.telemetry.record(
                                                                    "resource.memory.shrunk",
                                                                    &server.component,
                                                                    Some(&slot.id),
                                                                    None,
                                                                    json!({
                                                                        "previous_size_bytes": current_size,
                                                                        "new_size_bytes": shrink_target,
                                                                        "logical_bytes_removed": logical_removed,
                                                                        "resident_bytes_before": resident_before,
                                                                        "resident_bytes_after": resident_after,
                                                                        "resident_reduction_bytes": resident_reduction,
                                                                        "pending_target_bytes": pending,
                                                                        "safe_tail_target_bytes": safe_target,
                                                                        "reason": "idle_reclaimable_tail",
                                                                        "instance_replaced": false,
                                                                        "store_replaced": false,
                                                                        "component_replaced": false
                                                                    }),
                                                                );

                                                        if let Some(pending_target) =
                                                            slot.pending_shrink_target()
                                                        {
                                                            let current_size =
                                                                slot.current_linear_memory_bytes();

                                                            server.telemetry.record(
                                                                "resource.memory.shrink_pending",
                                                                &server.component,
                                                                Some(&slot.id),
                                                                None,
                                                                json!({
                                                                    "pending_target_bytes": pending_target,
                                                                    "current_linear_memory_bytes": current_size,
                                                                    "safe_tail_target_bytes": shrink_target,
                                                                    "reason": "target_not_reached",
                                                                    "last_shrink_logical_bytes_removed": logical_removed,
                                                                }),
                                                            );

                                                            println!(
                                                                "Memory shrink still pending: instance={} target={} MiB current={} MiB reason=target_not_reached",
                                                                slot.id,
                                                                pending_target / (1024 * 1024),
                                                                current_size / (1024 * 1024),
                                                            );
                                                        }

                                                        println!(
                                                            "Memory shrink completed: instance={} target={} MiB logical_removed={} MiB resident_before={} MiB resident_after={} MiB",
                                                            slot.id,
                                                            shrink_target / (1024 * 1024),
                                                            logical_removed / (1024 * 1024),
                                                            resident_before / (1024 * 1024),
                                                            resident_after / (1024 * 1024),
                                                        );
                                                    }
                                                }

                                                Err(error) => {
                                                    eprintln!(
                                                        "Memory shrink deferred: instance={} target={} MiB error={}",
                                                        slot.id,
                                                        shrink_target / (1024 * 1024),
                                                        error,
                                                    );
                                                }
                                            }
                                        } else {
                                            println!(
                                                "Memory shrink deferred: instance={} current={} MiB safe_target={} MiB pending_target={} MiB reason=no_shrinkable_range",
                                                slot.id,
                                                current_size / (1024 * 1024),
                                                safe_target / (1024 * 1024),
                                                pending / (1024 * 1024),
                                            );
                                        }
                                    }

                                    (Some(pending), None) => {
                                        println!(
                                            "Memory shrink pending: instance={} target={} MiB reason=insufficient_reclaimable_tail",
                                            slot.id,
                                            pending / (1024 * 1024),
                                        );

                                        server.telemetry.record(
                                            "resource.memory.shrink_pending",
                                            &server.component,
                                            Some(&slot.id),
                                            None,
                                            json!({
                                                "pending_target_bytes": pending,
                                                "reason": "insufficient_reclaimable_tail"
                                            }),
                                        );
                                    }

                                    (None, _) => {}
                                }

                                // Throttle maintenance checks. If no request arrives,
                                // the next shrink evaluation happens after another
                                // idle threshold. Incoming requests reset this timer.
                                last_activity = tokio::time::Instant::now();
                            }

                            continue;
                        }
                    };

                    // Recover before accepting another queued request.
                    // Requests already in the bounded channel remain queued.
                    if !slot.is_healthy() {
                        server.recover_slot_with_retry(&slot).await;
                        last_activity = tokio::time::Instant::now();
                    }

                    // TEST ONLY: hold /test-timeout before guest execution
                    // so concurrent requests can enter the FIFO queue.
                    if job.request.uri().path() == "/test-timeout" {
                        let delay_ms = std::env::var("RUNTIME_HOST_TEST_PRE_EXECUTION_DELAY_MS")
                            .ok()
                            .and_then(|value| value.parse::<u64>().ok())
                            .unwrap_or(0)
                            .min(5_000);

                        if delay_ms > 0 {
                            server.telemetry.record(
                                "test.queue_gate.started",
                                &server.component,
                                Some(&slot.id),
                                Some(&job.request_id),
                                json!({
                                    "delay_ms": delay_ms,
                                    "admitted_generation": job.admitted_generation,
                                    "execution_generation": slot.generation(),
                                    "queue_depth": slot.queue_depth(),
                                    "path": "/test-timeout"
                                }),
                            );

                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;

                            server.telemetry.record(
                                "test.queue_gate.completed",
                                &server.component,
                                Some(&slot.id),
                                Some(&job.request_id),
                                json!({
                                    "delay_ms": delay_ms,
                                    "admitted_generation": job.admitted_generation,
                                    "execution_generation": slot.generation(),
                                    "queue_depth": slot.queue_depth()
                                }),
                            );
                        }
                    }

                    // The request and request_id are moved only after
                    // the test gate has finished.
                    let response = server
                        .process_request(
                            Arc::clone(&slot),
                            job.request,
                            job.peer_addr,
                            job.local_addr,
                            job.request_id,
                            job.admitted_generation,
                        )
                        .await
                        .map_err(|error| error.to_string());

                    record_instance_host_correlation(&server, &slot);

                    // Return the original request result before background maintenance.
                    // Never replay a request that may have partially executed.
                    let _ = job.response_tx.send(response);

                    // Reset idle tracking after request completion.
                    last_activity = tokio::time::Instant::now();

                    if slot.is_healthy() {
                        let reclaim_result = slot.reclaim_reclaimable_memory().await;

                        match reclaim_result {
                            Ok((reclaimed_ranges, resident_before, resident_after)) => {
                                if !reclaimed_ranges.is_empty() {
                                    let reclaimed_bytes: usize =
                                        reclaimed_ranges.iter().map(|range| range.length).sum();

                                    let resident_reduction =
                                        resident_before.saturating_sub(resident_after);

                                    server.telemetry.record(
                                        "resource.memory.pages_reclaimed",
                                        &server.component,
                                        Some(&slot.id),
                                        None,
                                        json!({
                                            "reclaimed_bytes": reclaimed_bytes,
                                            "reclaimed_mib": reclaimed_bytes as f64 / (1024.0 * 1024.0),
                                            "reclaimed_ranges": reclaimed_ranges.iter().map(|range| {
                                                json!({
                                                    "offset": range.offset,
                                                    "length": range.length,
                                                    "page_count": range.page_count
                                                })
                                            }).collect::<Vec<_>>(),
                                            "resident_bytes_before": resident_before,
                                            "resident_bytes_after": resident_after,
                                            "resident_reduction_bytes": resident_reduction,
                                            "resident_reduction_mib":
                                                resident_reduction as f64 / (1024.0 * 1024.0),
                                                "mechanism": "MADV_DONTNEED",
                                                "measurement": "mincore",
                                                "instance_replaced": false
                                        }),
                                        );

                                    println!(
                                        "Memory reclamation: instance={} reclaimed={:.2} MiB resident_before={:.2} MiB resident_after={:.2} MiB",
                                        slot.id,
                                        reclaimed_bytes as f64 / (1024.0 * 1024.0),
                                        resident_before as f64 / (1024.0 * 1024.0),
                                        resident_after as f64 / (1024.0 * 1024.0),
                                    );
                                }
                            }

                            Err(failure) => {
                                // Record successful reclamation even if a later range failed.
                                if !failure.reclaimed_ranges.is_empty() {
                                    let reclaimed_bytes: usize = failure
                                        .reclaimed_ranges
                                        .iter()
                                        .map(|range| range.length)
                                        .sum();

                                    server.telemetry.record(
                                        "resource.memory.pages_reclaimed",
                                        &server.component,
                                        Some(&slot.id),
                                        None,
                                        json!({
                                            "reclaimed_bytes": reclaimed_bytes,
                                            "reclaimed_ranges": failure.reclaimed_ranges.iter().map(|range| {
                                                json!({
                                                    "offset": range.offset,
                                                    "length": range.length,
                                                    "page_count": range.page_count
                                                })
                                            }).collect::<Vec<_>>(),
                                            "resident_bytes_before": failure.resident_before,
                                            "resident_bytes_after": failure.resident_after,
                                            "partial_success": true,
                                            "mechanism": "MADV_DONTNEED",
                                            "measurement": "mincore",
                                            "instance_replaced": false
                                        }),
                                        );
                                }

                                server.telemetry.record(
                                    "resource.memory.reclaim_failed",
                                    &server.component,
                                    Some(&slot.id),
                                    None,
                                    json!({
                                        "error": failure.error.clone(),
                                        "partial_success": !failure.reclaimed_ranges.is_empty(),
                                        "reclaimed_ranges_count": failure.reclaimed_ranges.len(),
                                        "reclaimed_bytes": failure.reclaimed_ranges.iter()
                                            .map(|range| range.length)
                                            .sum::<usize>(),
                                            "resident_bytes_before": failure.resident_before,
                                            "resident_bytes_after": failure.resident_after,
                                            "instance_replaced": false
                                    }),
                                );

                                eprintln!(
                                    "Memory reclamation failed: instance={} error={} partial_ranges={}",
                                    slot.id,
                                    failure.error,
                                    failure.reclaimed_ranges.len()
                                );
                            }
                        }
                    }
                }

                eprintln!("Request queue worker stopped: {}", slot.id);
            });
        }
    }

    // ------------------------------------------------------------
    // REQUEST EXECUTION
    async fn recover_slot_with_retry(&self, slot: &Arc<instance::InstanceSlot>) {
        const MAX_RECOVERY_ATTEMPTS: u32 = 5;
        const INITIAL_BACKOFF: std::time::Duration = std::time::Duration::from_secs(1);
        const MAX_BACKOFF: std::time::Duration = std::time::Duration::from_secs(30);
        const CIRCUIT_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(60);

        println!(
            "[recovery] instance={} unhealthy; starting autonomous recovery",
            slot.id
        );

        loop {
            let mut retry_delay = INITIAL_BACKOFF;
            let mut recovered = false;

            for attempt in 1..=MAX_RECOVERY_ATTEMPTS {
                println!(
                    "[recovery] instance={} attempt={}/{}",
                    slot.id, attempt, MAX_RECOVERY_ATTEMPTS
                );

                match self.pool.recover_slot(slot).await {
                    Ok(true) => {
                        println!(
                            "[recovery] instance={} successfully recovered; resuming queue",
                            slot.id
                        );

                        self.telemetry.record(
                            "service.recovery.cycle_completed",
                            &self.component,
                            Some(&slot.id),
                            None,
                            json!({
                                "attempt": attempt,
                                "max_attempts": MAX_RECOVERY_ATTEMPTS,
                                "instance_health": "healthy"
                            }),
                        );

                        recovered = true;
                        break;
                    }

                    Ok(false) => {
                        eprintln!(
                            "[recovery] instance={} attempt={} did not restore health",
                            slot.id, attempt
                        );
                    }

                    Err(error) => {
                        eprintln!(
                            "[recovery] instance={} attempt={} failed: {}",
                            slot.id, attempt, error
                        );
                    }
                }

                if attempt < MAX_RECOVERY_ATTEMPTS {
                    self.telemetry.record(
                        "service.recovery.retry",
                        &self.component,
                        Some(&slot.id),
                        None,
                        json!({
                            "attempt": attempt,
                            "next_attempt": attempt + 1,
                            "max_attempts": MAX_RECOVERY_ATTEMPTS,
                            "backoff_ms": retry_delay.as_millis() as u64
                        }),
                    );

                    tokio::time::sleep(retry_delay).await;

                    retry_delay = std::cmp::min(retry_delay.saturating_mul(2), MAX_BACKOFF);
                }
            }

            if recovered {
                return;
            }

            self.telemetry.record(
                "service.recovery.circuit_open",
                &self.component,
                Some(&slot.id),
                None,
                json!({
                    "attempts": MAX_RECOVERY_ATTEMPTS,
                    "cooldown_ms": CIRCUIT_COOLDOWN.as_millis() as u64,
                    "instance_health": "unhealthy",
                    "queued_requests_preserved": true
                }),
            );

            eprintln!(
                "[recovery] instance={} circuit open; cooling down for {} seconds",
                slot.id,
                CIRCUIT_COOLDOWN.as_secs()
            );

            tokio::time::sleep(CIRCUIT_COOLDOWN).await;

            self.telemetry.record(
                "service.recovery.circuit_half_open",
                &self.component,
                Some(&slot.id),
                None,
                json!({
                    "next_recovery_cycle": true,
                    "max_attempts": MAX_RECOVERY_ATTEMPTS
                }),
            );

            println!(
                "[recovery] instance={} circuit half-open; retrying recovery",
                slot.id
            );
        }
    }

    // This contains the original WASM execution logic.
    // It is called only by the instance's queue worker.
    // ------------------------------------------------------------
    async fn process_request(
        &self,
        slot: Arc<instance::InstanceSlot>,
        req: hyper::Request<Incoming>,
        peer_addr: SocketAddr,
        local_addr: SocketAddr,
        request_id: String,
        admitted_generation: u64,
    ) -> Result<HostResponse> {
        let trace_id = req
            .headers()
            .get("x-runtime-trace-id")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("missing-trace")
            .to_string();

        let parent_span_id = req
            .headers()
            .get("x-runtime-parent-span-id")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("missing-parent")
            .to_string();

        let caller_service = req
            .headers()
            .get("x-runtime-caller-service")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("external")
            .to_string();

        let caller_instance = req
            .headers()
            .get("x-runtime-caller-instance")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("external")
            .to_string();

        let started = Instant::now();
        let method = req.method().to_string();
        let path = req.uri().path().to_string();

        let span_id = format!(
            "{}-span-{}",
            self.component,
            request_id.rsplit('-').next().unwrap_or("000000")
        );

        let instance_id = slot.id.clone();

        self.telemetry.record(
            "request.started",
            &self.component,
            Some(&instance_id),
            Some(&request_id),
            json!({
                "method": method,
                "path": path,
                "source_ip": peer_addr.ip().to_string(),
                "source_port": peer_addr.port(),
                "destination_ip": local_addr.ip().to_string(),
                "destination_port": local_addr.port(),
                "trace_id": &trace_id,
                "span_id": &span_id,
                "parent_span_id": &parent_span_id,
                "caller_service": &caller_service,
                "caller_instance": &caller_instance,
                "admitted_generation": admitted_generation,
                "execution_generation": slot.generation(),
            }),
        );

        // Persistent Store: one request at a time per instance.
        // FIFO worker execution prevents concurrent access to this Store.
        let mut runtime = Arc::clone(&slot.runtime).lock_owned().await;

        runtime
            .store
            .data_mut()
            .set_request_context(RequestCausalContext {
                request_id: request_id.clone(),
                trace_id: trace_id.clone(),
                span_id: span_id.clone(),
                parent_span_id: parent_span_id.clone(),
                caller_service: caller_service.clone(),
                caller_instance: caller_instance.clone(),
            });

        // Fuel is a per-execution budget. The instance controller adjusts it
        // between requests while preserving this Store and Component Instance.
        slot.fuel_metrics.begin_request();
        let fuel_budget = slot.fuel_metrics.current_budget();
        runtime.store.set_fuel(fuel_budget)?;

        let incoming = runtime
            .store
            .data_mut()
            .http()
            .new_incoming_request(Scheme::Http, req)?;

        let (sender, mut receiver) = tokio::sync::oneshot::channel();

        let out = runtime
            .store
            .data_mut()
            .http()
            .new_response_outparam(sender)?;

        let memory_metrics = Arc::clone(&slot.memory_metrics);
        let memory_before = memory_metrics.snapshot();
        let fuel_metrics = Arc::clone(&slot.fuel_metrics);

        let execution_slot = Arc::clone(&slot);
        let execution_telemetry = Arc::clone(&self.telemetry);

        let execution_component = self.component.clone();
        let execution_instance_id = instance_id.clone();
        let execution_request_id = request_id.clone();

        let execution_trace_id = trace_id.clone();
        let execution_span_id = span_id.clone();
        let execution_parent_span_id = parent_span_id.clone();
        let execution_caller_service = caller_service.clone();
        let execution_caller_instance = caller_instance.clone();

        let mut task = tokio::spawn(async move {
            let execution_started = Instant::now();

            let runtime = &mut *runtime;
            let store = &mut runtime.store;
            let proxy = &runtime.proxy;

            store.set_epoch_deadline(instance::EPOCH_DEADLINE_TICKS as u64);

            let execution_result = proxy
                .wasi_http_incoming_handler()
                .call_handle(&mut *store, incoming, out)
                .await;

            store.data_mut().clear_request_context();

            let execution_wall_duration_us = execution_started.elapsed().as_micros();

            let fuel_remaining = store.get_fuel().ok();

            let fuel_exhausted = execution_result
                .as_ref()
                .err()
                .map(|error| {
                    matches!(
                        error.downcast_ref::<wasmtime::Trap>(),
                        Some(wasmtime::Trap::OutOfFuel)
                    )
                })
                .unwrap_or(false);

            // On OutOfFuel, the execution consumed at least its configured budget.
            // This is a lower bound, not an exact measurement of work beyond the budget.
            let fuel_consumed = match fuel_remaining {
                Some(remaining) => Some(fuel_budget.saturating_sub(remaining)),
                None if fuel_exhausted => Some(fuel_budget),
                None => None,
            };

            let fuel_measurement_status = if fuel_exhausted {
                "budget_exhausted_lower_bound"
            } else if let Some(_) = fuel_remaining {
                if execution_result.is_ok() {
                    "exact_remaining_fuel"
                } else {
                    "measured_before_other_trap"
                }
            } else {
                "unavailable"
            };

            let fuel_measurement_reliable = execution_result.is_ok() && fuel_remaining.is_some();

            let fuel_reconfiguration_verified =
                execution_result.is_ok() && fuel_metrics.take_verification_pending();

            // Only successful executions are predictor samples.
            // A fuel trap is recorded separately and does not update the EWMA.
            let fuel_adjustment = if execution_result.is_ok() {
                fuel_consumed.and_then(|consumed| fuel_metrics.observe_success(consumed))
            } else if fuel_exhausted {
                fuel_metrics.record_exhaustion(fuel_consumed.unwrap_or(fuel_budget));
                None
            } else {
                None
            };

            if let Some(adjustment) = fuel_adjustment {
                diagnosis::DiagnosisEngine::new().diagnose_and_record(
                    &execution_telemetry,
                    "resource.cpu.fuel_pressure_detected",
                    &execution_component,
                    Some(&execution_instance_id),
                    Some(&execution_request_id),
                    json!({
                        "diagnosis": adjustment.reason,
                        "observed_fuel_consumed": adjustment.observed_consumed,
                        "projected_fuel_consumed": adjustment.projected_consumed,
                        "ewma_fuel_consumed": adjustment.ewma_consumed,
                        "rising_samples": adjustment.rising_samples,
                        "previous_budget": adjustment.previous_budget,
                        "proposed_budget": adjustment.new_budget,
                        "trace_id": &execution_trace_id,
                        "span_id": &execution_span_id
                    }),
                );

                execution_telemetry.record(
                    "resource.cpu.fuel_reconfigured",
                    &execution_component,
                    Some(&execution_instance_id),
                    Some(&execution_request_id),
                    json!({
                        "reconfiguration_type": "per_instance_adaptive_fuel_budget",
                        "reason": adjustment.reason,
                        "previous_budget": adjustment.previous_budget,
                        "new_budget": adjustment.new_budget,
                        "observed_fuel_consumed": adjustment.observed_consumed,
                        "projected_fuel_consumed": adjustment.projected_consumed,
                        "ewma_fuel_consumed": adjustment.ewma_consumed,
                        "rising_samples": adjustment.rising_samples,
                        "reconfiguration_index": adjustment.reconfiguration_index,
                        "maximum_reconfigurations": instance::MAX_FUEL_RECONFIGURATIONS,
                        "maximum_fuel_budget": instance::MAX_ADAPTIVE_FUEL_BUDGET,
                        "store_replaced": false,
                        "component_replaced": false,
                        "instance_replaced": false,
                        "trace_id": &execution_trace_id,
                        "span_id": &execution_span_id
                    }),
                );

                println!(
                    "Adaptive CPU fuel budget increased: instance={} {} -> {} fuel reason={}",
                    execution_instance_id,
                    adjustment.previous_budget,
                    adjustment.new_budget,
                    adjustment.reason
                );
            }

            let fuel_after = fuel_metrics.snapshot();

            if fuel_reconfiguration_verified {
                execution_telemetry.record(
                    "resource.cpu.fuel_reconfiguration_verified",
                    &execution_component,
                    Some(&execution_instance_id),
                    Some(&execution_request_id),
                    json!({
                        "verified_fuel_budget": fuel_budget,
                        "fuel_consumed": fuel_consumed,
                        "verification": "successful_execution_under_reconfigured_budget",
                        "store_replaced": false,
                        "component_replaced": false,
                        "instance_replaced": false,
                        "trace_id": &execution_trace_id,
                        "span_id": &execution_span_id
                    }),
                );

                println!(
                    "Adaptive CPU fuel budget verified: instance={} budget={}",
                    execution_instance_id, fuel_budget
                );
            }

            execution_telemetry.record(
                "resource.execution.observed",
                &execution_component,
                Some(&execution_instance_id),
                Some(&execution_request_id),
                json!({
                    "fuel_budget": fuel_budget,
                    "fuel_remaining": fuel_remaining,
                    "fuel_consumed": fuel_consumed,
                    "fuel_measurement_status": fuel_measurement_status,
                    "fuel_measurement_reliable": fuel_measurement_reliable,
                    "fuel_reconfiguration_verified": fuel_reconfiguration_verified,
                    "configured_fuel_budget_after_request": fuel_after.configured_budget,
                    "fuel_ewma_consumed": fuel_after.ewma_consumed,
                    "fuel_observation_samples": fuel_after.samples,
                    "fuel_rising_samples": fuel_after.rising_samples,
                    "fuel_reconfigurations_total": fuel_after.reconfigurations,
                    "fuel_exhaustions_total": fuel_after.exhaustions,
                    "execution_wall_duration_us": execution_wall_duration_us,
                    "trace_id": &execution_trace_id,
                    "span_id": &execution_span_id,
                    "parent_span_id": &execution_parent_span_id,
                    "caller_service": &execution_caller_service,
                    "caller_instance": &execution_caller_instance,
                    "fuel_low_utilization_samples": fuel_after.low_utilization_samples,
                    "fuel_scale_up_reconfigurations": fuel_after.scale_up_reconfigurations,
                    "fuel_scale_down_reconfigurations": fuel_after.scale_down_reconfigurations,
                }),
            );

            let memory_after = memory_metrics.snapshot();

            let adaptive_growth_delta = memory_after
                .adaptive_growths
                .saturating_sub(memory_before.adaptive_growths);

            if adaptive_growth_delta > 0 {
                execution_telemetry.record(
                    "resource.memory.reconfigured",
                    &execution_component,
                    Some(&execution_instance_id),
                    Some(&execution_request_id),
                    json!({
                        "reconfiguration_type": "pre_growth_adaptive_memory_expansion",
                        "intervention_timing": "before_guest_memory_growth",

                        "previous_limit_bytes":
                            memory_after.last_growth_previous_limit_bytes,

                            "new_limit_bytes":
                                memory_after.last_growth_new_limit_bytes,

                                "growth_bytes":
                                    memory_after.last_growth_new_limit_bytes
                                    .saturating_sub(
                                        memory_after.last_growth_previous_limit_bytes
                                    ),

                                    "guest_requested_bytes":
                                        memory_after.last_growth_requested_bytes,

                                        "adaptive_growths_during_request":
                                            adaptive_growth_delta,

                                            "instance_id": &execution_instance_id,
                                            "instance_replaced": false,
                                            "store_replaced": false,
                                            "component_replaced": false,

                                            "growth_approved_before_guest_operation": true
                    }),
                );

                eprintln!(
                    "Instance {} adaptive memory allowance increased: {} MiB -> {} MiB",
                    execution_instance_id,
                    memory_after.last_growth_previous_limit_bytes / (1024 * 1024),
                    memory_after.last_growth_new_limit_bytes / (1024 * 1024)
                );
            }

            execution_telemetry.record(
                "resource.memory.observed",
                &execution_component,
                Some(&execution_instance_id),
                Some(&execution_request_id),
                json!({
                    "configured_limit_bytes":
                        memory_after.configured_limit_bytes,
                    "largest_observed_linear_memory_bytes":
                        memory_after.largest_observed_linear_memory_bytes,
                    "peak_linear_memory_bytes":
                        memory_after.peak_linear_memory_bytes,
                    "growth_attempts_total":
                        memory_after.growth_attempts,
                    "denied_growth_attempts_total":
                        memory_after.denied_growth_attempts,
                    "allocation_failures_total":
                        memory_after.allocation_failures,
                    "trace_id": &execution_trace_id,
                    "span_id": &execution_span_id,
                    "parent_span_id": &execution_parent_span_id,
                    "caller_service": &execution_caller_service,
                    "caller_instance": &execution_caller_instance,
                    "adaptive_growths_total": memory_after.adaptive_growths,
                    "last_growth_previous_limit_bytes": memory_after.last_growth_previous_limit_bytes,
                    "last_growth_new_limit_bytes": memory_after.last_growth_new_limit_bytes,
                    "last_growth_requested_bytes": memory_after.last_growth_requested_bytes,
                }),
            );

            let denied_delta = memory_after
                .denied_growth_attempts
                .saturating_sub(memory_before.denied_growth_attempts);

            if denied_delta > 0 {
                diagnosis::DiagnosisEngine::new().diagnose_and_record(
                    &execution_telemetry,
                    "resource.memory.growth_denied",
                    &execution_component,
                    Some(&execution_instance_id),
                    Some(&execution_request_id),
                    json!({
                        "denied_attempts_during_request": denied_delta,
                        "configured_limit_bytes":
                            memory_after.configured_limit_bytes,
                        "last_denied_current_bytes":
                            memory_after.last_denied_current_bytes,
                        "last_denied_requested_bytes":
                            memory_after.last_denied_requested_bytes,
                        "trace_id": &execution_trace_id,
                        "span_id": &execution_span_id
                    }),
                );
            }

            let host_limit_exceeded_delta = memory_after
                .host_limit_exceeded_attempts
                .saturating_sub(memory_before.host_limit_exceeded_attempts);

            if host_limit_exceeded_delta > 0 {
                // Immediately stop admitting new requests to this instance.
                execution_slot.mark_unhealthy();

                execution_telemetry.record(
                    "instance.quarantined",
                    &execution_component,
                    Some(&execution_instance_id),
                    Some(&execution_request_id),
                    json!({
                        "reason": "adaptive_memory_limit_exceeded",
                        "instance_health": "unhealthy",
                        "fuel_recovery_available": false,
                        "recovery_action": "quarantine_instance",
                        "configured_limit_bytes": memory_after.configured_limit_bytes,
                        "maximum_memory_bytes": instance::MAX_ADAPTIVE_MEMORY_BYTES,
                        "last_denied_current_bytes": memory_after.last_denied_current_bytes,
                        "last_denied_requested_bytes": memory_after.last_denied_requested_bytes,
                        "host_limit_exceeded_attempts": host_limit_exceeded_delta,
                        "instance_replaced": false,
                        "store_replaced": false,
                        "component_replaced": false,
                        "trace_id": &execution_trace_id,
                        "span_id": &execution_span_id,
                        "parent_span_id": &execution_parent_span_id
                    }),
                );

                eprintln!(
                    "INSTANCE QUARANTINED: workload={} instance={} requested={} MiB maximum={} MiB",
                    execution_component,
                    execution_instance_id,
                    memory_after.last_denied_requested_bytes / (1024 * 1024),
                    instance::MAX_ADAPTIVE_MEMORY_BYTES / (1024 * 1024)
                );
            }

            let allocation_failure_delta = memory_after
                .allocation_failures
                .saturating_sub(memory_before.allocation_failures);

            if allocation_failure_delta > 0 {
                diagnosis::DiagnosisEngine::new().diagnose_and_record(
                    &execution_telemetry,
                    "resource.memory.allocation_failed",
                    &execution_component,
                    Some(&execution_instance_id),
                    Some(&execution_request_id),
                    json!({
                        "allocation_failures_during_request":
                            allocation_failure_delta,
                        "configured_limit_bytes":
                            memory_after.configured_limit_bytes,
                        "trace_id": &execution_trace_id,
                        "span_id": &execution_span_id
                    }),
                );
            }

            (execution_result, fuel_remaining, fuel_consumed)
        });

        let abort_handle = task.abort_handle();

        let result = tokio::time::timeout(REQUEST_TIMEOUT, async {
            let response = tokio::select! {
                biased;

                response_result = &mut receiver => {
                    match response_result {
                        Ok(Ok(response)) => response,

                        Ok(Err(response_error)) => {
                            match task.await {
                                Ok((Err(execution_error), _, _)) => {
                                    return Err(execution_error);
                                }

                                Ok((Ok(()), _, _)) => {
                                    return Err(wasmtime::Error::msg(
                                        format!(
                                            "Guest HTTP response error: {response_error:?}"
                                        )
                                    ));
                                }

                                Err(join_error) => {
                                    return Err(wasmtime::Error::msg(
                                        format!(
                                            "Guest execution task failed: {join_error}"
                                        )
                                    ));
                                }
                            }
                        }

                        Err(_) => {
                            match task.await {
                                Ok((Err(execution_error), _, _)) => {
                                    return Err(execution_error);
                                }

                                Ok((Ok(()), _, _)) => {
                                    return Err(wasmtime::Error::msg(
                                        "Guest finished without setting an HTTP response"
                                    ));
                                }

                                Err(join_error) => {
                                    return Err(wasmtime::Error::msg(
                                        format!(
                                            "Guest execution task failed: {join_error}"
                                        )
                                    ));
                                }
                            }
                        }
                    }
                }

                execution_result = &mut task => {
                    match execution_result {
                        Ok((Err(execution_error), _, _)) => {
                            return Err(execution_error);
                        }

                        Ok((Ok(()), _, _)) => {
                            return Err(wasmtime::Error::msg(
                                "Guest execution completed without an HTTP response"
                            ));
                        }

                        Err(join_error) => {
                            return Err(wasmtime::Error::msg(
                                format!(
                                    "Guest execution task failed: {join_error}"
                                )
                            ));
                        }
                    }
                }
            };

            let (parts, body) = response.into_parts();

            let collected = match body.collect().await {
                Ok(body) => body,

                Err(body_error) => {
                    task.abort();
                    let _ = task.await;

                    return Err(wasmtime::Error::msg(format!(
                        "Failed to collect guest response body: {body_error}"
                    )));
                }
            };

            match task.await {
                Ok((Ok(()), _, _)) => {}

                Ok((Err(execution_error), _, _)) => {
                    return Err(execution_error);
                }

                Err(join_error) => {
                    return Err(wasmtime::Error::msg(format!(
                        "Guest task join error: {join_error}"
                    )));
                }
            }

            Ok(Response::from_parts(parts, Full::new(collected.to_bytes())))
        })
        .await;

        match result {
            Ok(Ok(response)) => {
                let count = self.requests.fetch_add(1, Ordering::Relaxed) + 1;

                let status = response.status().as_u16();
                if status >= 500 {
                    slot.record_request_failed(false);
                } else {
                    slot.record_request_completed();
                }
                let duration_us = started.elapsed().as_micros();

                println!(
                    "host_observation request_count={} request_id={} instance_id={} method={} path={} status={} duration_us={}",
                    count, request_id, instance_id, method, path, status, duration_us
                );

                self.telemetry.record(
                    "request.completed",
                    &self.component,
                    Some(&instance_id),
                    Some(&request_id),
                    json!({
                        "method": method,
                        "path": path,
                        "status": status,
                        "duration_us": duration_us,
                        "outcome": if status >= 500 {
                            "server_error"
                        } else if status >= 400 {
                            "client_error"
                        } else {
                            "success"
                        },
                        "trace_id": &trace_id,
                        "span_id": &span_id,
                        "parent_span_id": &parent_span_id,
                        "caller_service": &caller_service,
                        "caller_instance": &caller_instance
                    }),
                );

                Ok(response)
            }

            Ok(Err(err)) => {
                let event_type = classify_runtime_error(&err);
                slot.record_request_failed(event_type == "resource.cpu.fuel_exhausted");
                let message = err.to_string();

                diagnosis::DiagnosisEngine::new().diagnose_and_record(
                    &self.telemetry,
                    event_type,
                    &self.component,
                    Some(&instance_id),
                    Some(&request_id),
                    json!({
                        "error": message,
                        "trace_id": &trace_id,
                        "span_id": &span_id,
                        "parent_span_id": &parent_span_id
                    }),
                );

                slot.mark_unhealthy();

                self.telemetry.record(
                    "instance.quarantined",
                    &self.component,
                    Some(&instance_id),
                    Some(&request_id),
                    json!({
                        "reason": event_type,
                        "instance_health": "unhealthy",
                        "fuel_budget": slot.fuel_metrics.current_budget(),
                        "recovery_action": "quarantine_instance",
                        "instance_replaced": false,
                        "store_replaced": false,
                        "component_replaced": false,
                        "trace_id": &trace_id,
                        "span_id": &span_id,
                        "parent_span_id": &parent_span_id
                    }),
                );

                self.telemetry.record(
                    event_type,
                    &self.component,
                    Some(&instance_id),
                    Some(&request_id),
                    json!({
                        "error": message,
                        "instance_health": "unhealthy",
                        "fuel_recovery_available": false,
                        "recovery_action": "quarantine_instance",
                        "trace_id": &trace_id,
                        "span_id": &span_id,
                        "parent_span_id": &parent_span_id,
                        "caller_service": &caller_service,
                        "caller_instance": &caller_instance
                    }),
                );
                self.telemetry.record(
                    "request.failed",
                    &self.component,
                    Some(&instance_id),
                    Some(&request_id),
                    json!({
                        "method": method,
                        "path": path,
                        "error": message,
                        "trace_id": &trace_id,
                        "span_id": &span_id,
                        "parent_span_id": &parent_span_id,
                        "caller_service": &caller_service,
                        "caller_instance": &caller_instance
                    }),
                );

                eprintln!(
                    "Instance {} quarantined after runtime execution failure: {}",
                    instance_id, message
                );

                Ok(Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .body(Full::new(Bytes::new()))
                    .expect("valid 500 response"))
            }

            Err(_) => {
                abort_handle.abort();
                slot.record_request_failed(false);
                slot.mark_unhealthy();

                let duration_us = started.elapsed().as_micros();

                self.telemetry.record(
                    "request.timeout",
                    &self.component,
                    Some(&instance_id),
                    Some(&request_id),
                    json!({
                        "method": method,
                        "path": path,
                        "timeout_ms": REQUEST_TIMEOUT.as_millis(),
                        "duration_us": duration_us,
                        "reason": "wall_clock_timeout",
                        "instance_health": "unhealthy",
                        "trace_id": &trace_id,
                        "span_id": &span_id,
                        "parent_span_id": &parent_span_id,
                        "caller_service": &caller_service,
                        "caller_instance": &caller_instance
                    }),
                );

                eprintln!(
                    "Instance {} marked unhealthy after request timeout.",
                    instance_id
                );

                Ok(Response::builder()
                    .status(StatusCode::GATEWAY_TIMEOUT)
                    .body(Full::new(Bytes::new()))
                    .expect("valid 504 response"))
            }
        }
    }
}

// ------------------------------------------------------------
// HTTP LISTENER
// ------------------------------------------------------------
async fn serve_listener(listener: TcpListener, server: Arc<Server>) -> Result<()> {
    loop {
        let local_addr = listener.local_addr()?;
        let (stream, peer_addr) = listener.accept().await?;

        let server = Arc::clone(&server);

        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req| {
                let server = Arc::clone(&server);

                async move {
                    let response = match server.handle(req, peer_addr, local_addr).await {
                        Ok(response) => response,

                        Err(err) => {
                            eprintln!("component request failed: {err:#}");

                            Response::builder()
                                .status(StatusCode::INTERNAL_SERVER_ERROR)
                                .body(Full::new(Bytes::new()))
                                .expect("valid 500 response")
                        }
                    };

                    Ok::<_, std::io::Error>(response)
                }
            });

            if let Err(err) = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await
            {
                eprintln!("connection {peer_addr} failed: {err}");
            }
        });
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "wasm-services.toml".to_string());

    println!("Loading runtime configuration: {}", config_path);

    let runtime_config = config::RuntimeConfig::load(&config_path)
        .map_err(|err| wasmtime::Error::msg(format!("Failed to load configuration: {err}")))?;

    std::fs::create_dir_all("telemetry")?;

    let telemetry = Arc::new(Telemetry::open("telemetry/events.jsonl")?);

    let mut token_bytes = [0u8; 32];

    std::fs::File::open("/dev/urandom")?.read_exact(&mut token_bytes)?;

    let internal_token = Arc::new(
        token_bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
    );

    println!("Internal service access token initialized.");

    // ------------------------------------------------------------
    // WASMTIME ENGINE + HOST MEMORY MANAGEMENT
    // ------------------------------------------------------------

    let memory_registry = Arc::new(MemoryRegistry::new());

    let memory_creator = Arc::new(RuntimeMemoryCreator::new(Arc::clone(&memory_registry)));

    let mut wasmtime_config = Config::new();

    wasmtime_config.consume_fuel(true);
    wasmtime_config.epoch_interruption(true);

    // Custom host memory does not support Wasmtime's mmap-based CoW image path.
    wasmtime_config.memory_init_cow(false);

    wasmtime_config.with_host_memory(memory_creator);

    let engine = Engine::new(&wasmtime_config)?;

    // PHASE 1: HOST-MANAGED ARTIFACT BUILD
    let artifacts = artifact::build_configured_artifacts(&runtime_config)?;

    let preflighted_workloads =
        artifact::preflight_components(&engine, &runtime_config, &artifacts)?;

    println!(
        "Artifact preflight passed for {} workload(s).",
        preflighted_workloads.len()
    );

    // PHASE 2: COMPONENT LINKER PREFLIGHT
    let mut prepared_workloads = Vec::new();

    for workload in preflighted_workloads {
        println!(
            "Checking component linker compatibility: workload={}",
            workload.workload_name
        );

        let mut linker = Linker::new(&engine);

        wasmtime_wasi::p2::add_to_linker_async(&mut linker).map_err(|err| {
            wasmtime::Error::msg(format!(
                "WASI linker setup failed for '{}': {}",
                workload.workload_name, err
            ))
        })?;

        let mut memory_reclaimer =
            linker.instance("component:sample-wasi-http-rust/memory-reclaimer")?;

        memory_reclaimer.func_wrap(
            "mark-reclaimable",
            |store: wasmtime::StoreContextMut<'_, HostState>,
             (offset, length): (u64, u64)|
             -> wasmtime::Result<(Result<(), String>,)> {
                let result = match store.data().memory_records.lock() {
                    Ok(records) => mark_instance_memory_reclaimable(&records, offset, length),
                    Err(_) => Err("memory records mutex poisoned".to_string()),
                };

                Ok((result,))
            },
        )?;

        memory_reclaimer.func_wrap(
            "mark-allocated",
            |store: wasmtime::StoreContextMut<'_, HostState>,
             (offset, length): (u64, u64)|
             -> wasmtime::Result<(Result<bool, String>,)> {
                let result = match store.data().memory_records.lock() {
                    Ok(records) => mark_instance_memory_allocated(&records, offset, length),
                    Err(_) => Err("memory records mutex poisoned".to_string()),
                };

                Ok((result,))
            },
        )?;

        wasmtime_wasi_http::p2::add_only_http_to_linker_async(&mut linker).map_err(|err| {
            wasmtime::Error::msg(format!(
                "WASI HTTP linker setup failed for '{}': {}",
                workload.workload_name, err
            ))
        })?;

        let instance_pre = linker.instantiate_pre(&workload.component).map_err(|err| {
            wasmtime::Error::msg(format!(
                "Component linker preflight failed for '{}': {}",
                workload.workload_name, err
            ))
        })?;

        let pre = ProxyPre::new(instance_pre).map_err(|err| {
            wasmtime::Error::msg(format!(
                "Proxy pre-instantiation failed for '{}': {}",
                workload.workload_name, err
            ))
        })?;

        prepared_workloads.push((
            workload.workload_name,
            workload.artifact_path,
            workload.instances,
            workload.memory_limit,
            pre,
        ));
    }

    println!(
        "Component linker preflight completed: {} workload(s).",
        prepared_workloads.len()
    );

    // PHASE 3: CREATE PERSISTENT INSTANCE POOLS
    let mut services = Vec::new();

    let mut service_registry = network::ServiceRegistry::new();
    let memory_registration_lock = Arc::new(tokio::sync::Mutex::new(()));

    for (workload_name, artifact_path, instance_count, memory_limit, pre) in prepared_workloads {
        let pool = Arc::new(
            InstancePool::create(
                Arc::new(pre),
                &workload_name,
                instance_count,
                memory_limit,
                Arc::clone(&telemetry),
                Arc::clone(&memory_registry),
                Arc::clone(&memory_registration_lock),
            )
            .await?,
        );

        println!(
            "Initializing workload '{}' with {} persistent instance(s), memory_limit={} MiB.",
            workload_name,
            instance_count,
            memory_limit / (1024 * 1024)
        );

        let listener = TcpListener::bind("127.0.0.1:0").await?;

        let address = listener.local_addr()?;

        let server = Arc::new(Server {
            pool: Arc::clone(&pool),
            requests: AtomicU64::new(0),
            request_sequence: AtomicU64::new(0),
            telemetry: Arc::clone(&telemetry),
            component: workload_name.clone(),
            internal_token: Arc::clone(&internal_token),
        });

        // IMPORTANT: Start one queue worker for each instance.
        server.start_workers();

        service_registry
            .register(workload_name.clone(), address)
            .map_err(|err| wasmtime::Error::msg(format!("Workload registration failed: {err}")))?;

        telemetry.record(
            "runtime.started",
            &workload_name,
            None,
            None,
            json!({
                "host": "runtime-host",
                "wasmtime_version": "53.0.0-dev",
                "artifact_path": artifact_path.display().to_string(),
                "instance_count": pool.len(),
                "listener_address": address.to_string(),
                "request_queue_capacity_per_instance":
                    instance::MAX_QUEUED_REQUESTS
            }),
        );

        println!(
            "Workload '{}' ready: listener={} instances={} queue_capacity_per_instance={}",
            workload_name,
            address,
            pool.len(),
            instance::MAX_QUEUED_REQUESTS
        );

        services.push((workload_name, listener, server));
    }

    // PHASE 4: CONFIGURE INTERNAL NETWORK

    let service_registry = Arc::new(service_registry);

    for (_, _, server) in &services {
        server
            .pool
            .configure_network(Arc::clone(&service_registry), Arc::clone(&internal_token))
            .await;
    }

    println!(
        "Internal service registry initialized: {} workload(s).",
        service_registry.len()
    );

    // Host-level observer remains active. Per-instance correlation samples
    // are emitted by each instance worker via record_instance_host_correlation.
    host_resources::spawn_periodic_observer(std::time::Duration::from_secs(1));

    // PHASE 5: DEFAULT GATEWAY
    let gateway_listener = if let Some(gateway_config) = &runtime_config.gateway {
        if gateway_config.enabled {
            let gateway =
                gateway::Gateway::new(Arc::clone(&service_registry), Arc::clone(&internal_token))?;

            let listener =
                TcpListener::bind((gateway_config.host.as_str(), gateway_config.port)).await?;

            println!(
                "Default gateway listening on http://{}:{}",
                gateway_config.host, gateway_config.port
            );

            Some((gateway, listener))
        } else {
            println!("Default gateway is disabled.");
            None
        }
    } else {
        println!("Gateway configuration not found. Gateway disabled.");
        None
    };

    // PHASE 6: WASMTIME EPOCH TICKER
    let epoch_engine = engine.clone();

    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(EPOCH_TICK);

        loop {
            ticker.tick().await;
            epoch_engine.increment_epoch();
        }
    });

    // PHASE 7: START INTERNAL WORKLOAD LISTENERS
    for (workload_name, listener, server) in services {
        tokio::spawn(async move {
            if let Err(err) = serve_listener(listener, server).await {
                eprintln!("Workload '{}' listener stopped: {err:#}", workload_name);
            }
        });
    }

    // PHASE 8: START DEFAULT GATEWAY
    if let Some((gateway, listener)) = gateway_listener {
        tokio::spawn(async move {
            if let Err(err) = gateway::serve(gateway, listener).await {
                eprintln!("Default gateway stopped: {err:#}");
            }
        });
    }

    let active_workloads = runtime_config
        .workloads
        .values()
        .filter(|workload| workload.enabled)
        .count();

    let total_instances: usize = runtime_config
        .workloads
        .values()
        .filter(|workload| workload.enabled)
        .map(|workload| workload.instances)
        .sum();

    println!("==========================================");
    println!("Runtime host initialized successfully.");
    println!("Active workloads: {}", active_workloads);
    println!("Persistent instances: {}", total_instances);
    println!("Bounded FIFO request queues: enabled");
    println!(
        "Queue capacity per instance: {}",
        instance::MAX_QUEUED_REQUESTS
    );
    println!("Layer 1 resource observation: enabled");
    println!("==========================================");

    std::future::pending::<()>().await;

    Ok(())
}
