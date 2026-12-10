mod artifact;
mod config;
mod diagnosis;
mod gateway;
mod instance;
mod network;
mod telemetry;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Response, body::Incoming, server::conn::http1};
use serde_json::json;

<<<<<<< Updated upstream
use instance::{InstancePool, RequestCausalContext};
=======
use instance::{InstancePool, QueuedResponse, RequestCausalContext, RequestJob};
>>>>>>> Stashed changes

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

use wasmtime::{Engine, Result, component::Linker};

use wasmtime_wasi_http::{
    WasiHttpView,
    io::TokioIo,
    p2::bindings::{ProxyPre, http::types::Scheme},
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const EPOCH_TICK: Duration = Duration::from_millis(100);

type HostResponse = Response<Full<Bytes>>;

fn classify_runtime_error(err: &wasmtime::Error) -> &'static str {
    match err.downcast_ref::<wasmtime::Trap>() {
        Some(wasmtime::Trap::Interrupt) => "runtime.epoch_interrupted",
        Some(wasmtime::Trap::OutOfFuel) => "resource.cpu.fuel_exhausted",
        Some(_) => "runtime.trap",
        None => "runtime.error",
    }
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
    async fn handle(
        &self,
        req: hyper::Request<Incoming>,
        peer_addr: SocketAddr,
        local_addr: SocketAddr,
    ) -> Result<HostResponse> {
        // Only the gateway may access internal workload listeners.

<<<<<<< Updated upstream
=======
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

        let (response_tx, response_rx) =
            tokio::sync::oneshot::channel::<std::result::Result<HostResponse, String>>();

        let job = RequestJob {
            request: req,
            peer_addr,
            local_addr,
            response_tx,
        };

        // Non-blocking bounded admission.
        // Full queue or closed worker means immediate rejection.
        if slot.enqueue(job).is_err() {
            self.telemetry.record(
                "request.failed",
                &self.component,
                Some(&instance_id),
                None,
                json!({
                    "method": method,
                    "path": path,
                    "reason": "request_queue_full",
                    "queue_capacity": instance::MAX_QUEUED_REQUESTS
                }),
            );

            return Ok(service_unavailable("instance request queue full"));
        }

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

                while let Some(job) = receiver.recv().await {
                    let response = server
                        .process_request(
                            Arc::clone(&slot),
                            job.request,
                            job.peer_addr,
                            job.local_addr,
                        )
                        .await
                        .map_err(|error| error.to_string());

                    let _ = job.response_tx.send(response);
                }

                eprintln!("Request queue worker stopped: {}", slot.id);
            });
        }
    }

    // ------------------------------------------------------------
    // REQUEST EXECUTION
    //
    // This contains the original WASM execution logic.
    // It is called only by the instance's queue worker.
    // ------------------------------------------------------------

    async fn process_request(
        &self,
        slot: Arc<instance::InstanceSlot>,
        req: hyper::Request<Incoming>,
        peer_addr: SocketAddr,
        local_addr: SocketAddr,
    ) -> Result<HostResponse> {
>>>>>>> Stashed changes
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

        let provided_token = req
            .headers()
            .get("x-runtime-internal-token")
            .and_then(|value| value.to_str().ok());

        if provided_token != Some(self.internal_token.as_str()) {
            return Ok(Response::builder()
                .status(hyper::StatusCode::FORBIDDEN)
                .body(Full::new(Bytes::new()))
                .expect("valid 403 response"));
        }

        let started = Instant::now();
        let method = req.method().to_string();
        let path = req.uri().path().to_string();

        let request_number = self.request_sequence.fetch_add(1, Ordering::Relaxed) + 1;

        let request_id = format!("{}-req-{:06}", self.component, request_number);

        let span_id = format!(
            "{}-span-{}",
            self.component,
            request_id.rsplit('-').next().unwrap_or("000000")
        );

        let Some(slot) = self.pool.select() else {
            self.telemetry.record(
                "request.failed",
                &self.component,
                None,
                Some(&request_id),
                json!({
                    "method": method,
                    "path": path,
                    "reason": "no_healthy_instances",

                    // Layer 2: Causal context
                    "trace_id": &trace_id,
                    "span_id": &span_id,
                    "parent_span_id": &parent_span_id,
                    "caller_service": &caller_service,
                    "caller_instance": &caller_instance
                }),
            );

            return Ok(Response::builder()
                .status(hyper::StatusCode::SERVICE_UNAVAILABLE)
                .body(Full::new(Bytes::new()))
                .expect("valid 503 response"));
        };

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

                // Layer 2: Causal context
                "trace_id": &trace_id,
                "span_id": &span_id,
                "parent_span_id": &parent_span_id,
                "caller_service": &caller_service,
                "caller_instance": &caller_instance
            }),
        );

<<<<<<< Updated upstream
        // Requests assigned to the same persistent instance are serialized.
        // Other instances can continue executing independently.
=======
        // Persistent Store: one request at a time per instance.
        // FIFO worker execution prevents concurrent access to this Store.
>>>>>>> Stashed changes
        let mut runtime = Arc::clone(&slot.runtime).lock_owned().await;

        // Make the current request's causal context available to WASI HTTP hooks.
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
        runtime.store.set_fuel(instance::WASM_FUEL_BUDGET)?;

        // Create request resources inside the existing Store.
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

        // Capture the per-instance metrics before guest execution.
        let memory_metrics = Arc::clone(&slot.memory_metrics);
        let memory_before = memory_metrics.snapshot();
        let execution_slot = Arc::clone(&slot);

        let execution_telemetry = Arc::clone(&self.telemetry);
        let execution_component = self.component.clone();
        let execution_instance_id = instance_id.clone();
        let execution_request_id = request_id.clone();

        // Layer 2: Preserve causal context inside the execution task.
        let execution_trace_id = trace_id.clone();
        let execution_span_id = span_id.clone();
        let execution_parent_span_id = parent_span_id.clone();
        let execution_caller_service = caller_service.clone();
        let execution_caller_instance = caller_instance.clone();

        // This task owns the Store lock for the entire guest execution.
        // It returns the original Wasmtime error without converting it
        // into a generic oneshot error.

        let mut task = tokio::spawn(async move {
            let execution_started = Instant::now();

            let runtime = &mut *runtime;
            let store = &mut runtime.store;
            let proxy = &runtime.proxy;

<<<<<<< Updated upstream
            // Refresh the epoch deadline for every request on this persistent Store.
=======
>>>>>>> Stashed changes
            store.set_epoch_deadline(instance::EPOCH_DEADLINE_TICKS as u64);

            let execution_result = proxy
                .wasi_http_incoming_handler()
                .call_handle(&mut *store, incoming, out)
                .await;
            store.data_mut().clear_request_context();

            let execution_wall_duration_us = execution_started.elapsed().as_micros();
<<<<<<< Updated upstream
=======

>>>>>>> Stashed changes
            let fuel_remaining = store.get_fuel().ok();

            let fuel_consumed = if execution_result.is_ok() {
                fuel_remaining.map(|remaining| instance::WASM_FUEL_BUDGET.saturating_sub(remaining))
            } else {
                None
            };

            execution_telemetry.record(
                "resource.execution.observed",
                &execution_component,
                Some(&execution_instance_id),
                Some(&execution_request_id),
                json!({
                    "fuel_budget": instance::WASM_FUEL_BUDGET,
                    "fuel_remaining": fuel_remaining,
                    "fuel_consumed": fuel_consumed,
                    "fuel_measurement_reliable": execution_result.is_ok(),
                    "execution_wall_duration_us": execution_wall_duration_us,

                    // Layer 2: Causal context
                    "trace_id": &execution_trace_id,
                    "span_id": &execution_span_id,
                    "parent_span_id": &execution_parent_span_id,
                    "caller_service": &execution_caller_service,
                    "caller_instance": &execution_caller_instance
                }),
            );

            let memory_after = memory_metrics.snapshot();

<<<<<<< Updated upstream
            let memory_growth_denied =
                memory_after.denied_growth_attempts > memory_before.denied_growth_attempts;

            if memory_growth_denied {
                // Quarantine the existing instance while its resource limit
                // is being reconfigured.
                execution_slot.mark_unhealthy();

                let next_limit = instance::calculate_next_memory_limit(
                    memory_after.configured_limit_bytes,
                    memory_after.last_denied_requested_bytes,
                );

                match next_limit {
                    Some(new_limit_bytes) => {
                        // Update the limiter used by this existing Store.
                        // No Store or Component Instance replacement occurs.
                        memory_metrics.set_configured_limit(new_limit_bytes);

                        execution_telemetry.record(
                            "resource.memory.reconfigured",
                            &execution_component,
                            Some(&execution_instance_id),
                            Some(&execution_request_id),
                            json!({
                                "reconfiguration_type": "in_place_memory_limit_growth",
                                "previous_limit_bytes": memory_after.configured_limit_bytes,
                                "new_limit_bytes": new_limit_bytes,
                                "growth_bytes": new_limit_bytes
                                    - memory_after.configured_limit_bytes,
                                    "denied_requested_bytes":
                                        memory_after.last_denied_requested_bytes,
                                        "instance_id": &execution_instance_id,
                                        "instance_replaced": false,
                                        "store_replaced": false
                            }),
                        );

                        // The new limit is active for future memory growth.
                        // Restore the same instance to service.
                        execution_slot.mark_healthy();

                        eprintln!(
                            "Instance {} memory limit reconfigured in-place: {} MiB -> {} MiB",
                            execution_instance_id,
                            memory_after.configured_limit_bytes / (1024 * 1024),
                            new_limit_bytes / (1024 * 1024)
                        );
                    }

                    None => {
                        // Do not restore an instance when the requested size
                        // exceeds the adaptive memory ceiling.
                        execution_telemetry.record(
                            "instance.unhealthy",
                            &execution_component,
                            Some(&execution_instance_id),
                            Some(&execution_request_id),
                            json!({
                                "reason": "memory_limit_exceeded",
                                "configured_limit_bytes": memory_after.configured_limit_bytes,
                                "requested_bytes":
                                    memory_after.last_denied_requested_bytes,
                                    "adaptive_memory_ceiling_bytes":
                                        instance::MAX_ADAPTIVE_MEMORY_BYTES
                            }),
                        );
=======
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
>>>>>>> Stashed changes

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
                    "configured_limit_bytes": memory_after.configured_limit_bytes,
                    "largest_observed_linear_memory_bytes":
                        memory_after.largest_observed_linear_memory_bytes,
<<<<<<< Updated upstream
                        "peak_linear_memory_bytes":
                            memory_after.peak_linear_memory_bytes,
                            "growth_attempts_total": memory_after.growth_attempts,
                            "denied_growth_attempts_total":
                                memory_after.denied_growth_attempts,
                                "allocation_failures_total":
                                    memory_after.allocation_failures,

                                    // Layer 2: Causal context
                                    "trace_id": &execution_trace_id,
                                    "span_id": &execution_span_id,
                                    "parent_span_id": &execution_parent_span_id,
                                    "caller_service": &execution_caller_service,
                                    "caller_instance": &execution_caller_instance
=======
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
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream
                        "configured_limit_bytes": memory_after.configured_limit_bytes,
                        "last_denied_current_bytes": memory_after.last_denied_current_bytes,
                        "last_denied_requested_bytes": memory_after.last_denied_requested_bytes,
=======
                        "configured_limit_bytes":
                            memory_after.configured_limit_bytes,
                        "last_denied_current_bytes":
                            memory_after.last_denied_current_bytes,
                        "last_denied_requested_bytes":
                            memory_after.last_denied_requested_bytes,
>>>>>>> Stashed changes
                        "trace_id": &execution_trace_id,
                        "span_id": &execution_span_id
                    }),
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
<<<<<<< Updated upstream
                        "allocation_failures_during_request": allocation_failure_delta,
                        "configured_limit_bytes": memory_after.configured_limit_bytes,
=======
                        "allocation_failures_during_request":
                            allocation_failure_delta,
                        "configured_limit_bytes":
                            memory_after.configured_limit_bytes,
>>>>>>> Stashed changes
                        "trace_id": &execution_trace_id,
                        "span_id": &execution_span_id
                    }),
                );
            }

            (execution_result, fuel_remaining, fuel_consumed)
        });

        let abort_handle = task.abort_handle();

        let result = tokio::time::timeout(REQUEST_TIMEOUT, async {
<<<<<<< Updated upstream
            // Monitor both events. If the guest execution fails before producing
            // an HTTP response, handle the Wasmtime error immediately.
=======
>>>>>>> Stashed changes
            let response = tokio::select! {
                biased;

                response_result = &mut receiver => {
                    match response_result {
                        Ok(Ok(response)) => response,

                        Ok(Err(response_error)) => {
                            match task.await {
                                Ok((Err(execution_error), _, _)) => {
                                    return Err(execution_error);
<<<<<<< Updated upstream
                                }

                                Ok((Ok(()), _, _)) => {
                                    return Err(wasmtime::Error::msg(format!(
                                                "Guest HTTP response error: {response_error:?}"
                                    )));
                                }

                                Err(join_error) => {
                                    return Err(wasmtime::Error::msg(format!(
                                                "Guest execution task failed: {join_error}"
                                    )));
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
                                    return Err(wasmtime::Error::msg(format!(
                                                "Guest execution task failed: {join_error}"
                                    )));
                                }
                            }
                        }
=======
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
>>>>>>> Stashed changes
                    }
                }

                execution_result = &mut task => {
                    match execution_result {
                        Ok((Err(execution_error), _, _)) => {
                            return Err(execution_error);
                        }

                        Ok((Ok(()), _, _)) => {
                            return Err(wasmtime::Error::msg(
<<<<<<< Updated upstream
                                    "Guest execution completed without an HTTP response"
=======
                                "Guest execution completed without an HTTP response"
>>>>>>> Stashed changes
                            ));
                        }

                        Err(join_error) => {
<<<<<<< Updated upstream
                            return Err(wasmtime::Error::msg(format!(
                                        "Guest execution task failed: {join_error}"
                            )));
=======
                            return Err(wasmtime::Error::msg(
                                format!(
                                    "Guest execution task failed: {join_error}"
                                )
                            ));
>>>>>>> Stashed changes
                        }
                    }
                }
            };

<<<<<<< Updated upstream
            // Collect the response body while the execution task still owns
            // exclusive access to the persistent Store.
=======
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream
=======

>>>>>>> Stashed changes
                let status = response.status().as_u16();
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

                        // Layer 2: Causal context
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
                let message = err.to_string();

<<<<<<< Updated upstream
                // Layer 2: Diagnose the runtime failure.
=======
>>>>>>> Stashed changes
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
<<<<<<< Updated upstream

                // Layer 3 investigate instance failure (initiate reconfiguration)
                // create a vec for bound buffer request queue (for incoming request)
                // get metadata and states by instance id
                // pre-allocate / deallocate ram memory based on detection
                // assert madvise (free | dontneed memory) (note this will panic the runtime engine(MUST AVOID)
                // verify recovery validation
                // process bound buffer requests thru concurrent async futures
=======
>>>>>>> Stashed changes

                slot.mark_unhealthy();

                self.telemetry.record(
                    event_type,
                    &self.component,
                    Some(&instance_id),
                    Some(&request_id),
                    json!({
                        "error": message,
                        "instance_health": "unhealthy",

                        // Layer 2: Causal context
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

                        // Layer 2: Causal context
                        "trace_id": &trace_id,
                        "span_id": &span_id,
                        "parent_span_id": &parent_span_id,
                        "caller_service": &caller_service,
                        "caller_instance": &caller_instance
                    }),
                );

                eprintln!("Instance {} marked unhealthy: {}", instance_id, message);

                Ok(Response::builder()
                    .status(hyper::StatusCode::INTERNAL_SERVER_ERROR)
                    .body(Full::new(Bytes::new()))
                    .expect("valid 500 response"))
            }

            Err(_) => {
                // Never reuse an instance whose execution was cancelled
                // by the request timeout.
                abort_handle.abort();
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

                        // Layer 2: Causal context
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
                    .status(hyper::StatusCode::GATEWAY_TIMEOUT)
                    .body(Full::new(Bytes::new()))
                    .expect("valid 504 response"))
            }
        }
    }
}

<<<<<<< Updated upstream
=======
// ------------------------------------------------------------
// HTTP LISTENER
// ------------------------------------------------------------

>>>>>>> Stashed changes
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
                                .status(hyper::StatusCode::INTERNAL_SERVER_ERROR)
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

    // Initialize internal gateway access token.
    let mut token_bytes = [0u8; 32];
<<<<<<< Updated upstream
=======

>>>>>>> Stashed changes
    std::fs::File::open("/dev/urandom")?.read_exact(&mut token_bytes)?;

    let internal_token = Arc::new(
        token_bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>(),
    );

    println!("Internal service access token initialized.");

    let mut wasmtime_config = wasmtime::Config::new();
    wasmtime_config.consume_fuel(true);
    wasmtime_config.epoch_interruption(true);

    let engine = Engine::new(&wasmtime_config)?;

    println!("Wasmtime engine initialized successfully.");

    // PHASE 1: HOST-MANAGED ARTIFACT BUILD
    artifact::build_configured_artifacts(&runtime_config)?;

<<<<<<< Updated upstream
    // PHASE 2: COMPONENT ARTIFACT PREFLIGHT
    let preflighted_workloads = artifact::preflight_components(&engine, &runtime_config)?;
=======
    let artifacts = artifact::build_configured_artifacts(&runtime_config)?;

    let preflighted_workloads =
        artifact::preflight_components(&engine, &runtime_config, &artifacts)?;
>>>>>>> Stashed changes

    println!(
        "Artifact preflight passed for {} workload(s).",
        preflighted_workloads.len()
    );

    // PHASE 3: COMPONENT LINKER PREFLIGHT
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

    // PHASE 4: CREATE PERSISTENT INSTANCE POOLS AND LISTENERS
    let mut services = Vec::new();
    let mut service_registry = network::ServiceRegistry::new();

<<<<<<< Updated upstream
=======
    let mut service_registry = network::ServiceRegistry::new();

>>>>>>> Stashed changes
    for (workload_name, artifact_path, instance_count, memory_limit, pre) in prepared_workloads {
        let pool = Arc::new(
            InstancePool::create(
                &pre,
                &workload_name,
                instance_count,
                memory_limit,
                Arc::clone(&telemetry),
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
<<<<<<< Updated upstream
=======

>>>>>>> Stashed changes
        let address = listener.local_addr()?;

        let server = Arc::new(Server {
            pool: Arc::clone(&pool),
            requests: AtomicU64::new(0),
            request_sequence: AtomicU64::new(1),
            telemetry: Arc::clone(&telemetry),
            component: workload_name.clone(),
            internal_token: Arc::clone(&internal_token),
        });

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
                "wasmtime_version": "50",
                "artifact_path": artifact_path.display().to_string(),
                "instance_count": pool.len(),
                "listener_address": address.to_string()
            }),
        );

        println!(
            "Workload '{}' ready: listener={} instances={}",
            workload_name,
            address,
            pool.len()
        );

        services.push((workload_name, listener, server));
    }

    let service_registry = Arc::new(service_registry);

    // Configure every persistent instance with the completed service registry.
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

    // PHASE 5: DEFAULT GATEWAY
    let gateway_listener = if let Some(gateway_config) = &runtime_config.gateway {
        if gateway_config.enabled {
            let gateway =
                gateway::Gateway::new(Arc::clone(&service_registry), Arc::clone(&internal_token))?;

<<<<<<< Updated upstream
            let listener =
                TcpListener::bind((gateway_config.host.as_str(), gateway_config.port)).await?;

=======
    let gateway_listener = if let Some(gateway_config) = &runtime_config.gateway {
        if gateway_config.enabled {
            let gateway =
                gateway::Gateway::new(Arc::clone(&service_registry), Arc::clone(&internal_token))?;

            let listener =
                TcpListener::bind((gateway_config.host.as_str(), gateway_config.port)).await?;

>>>>>>> Stashed changes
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
    println!("Layer 1 resource observation: enabled");
    println!("==========================================");

    std::future::pending::<()>().await;

    Ok(())
}
