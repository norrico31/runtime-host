
use serde_json::{Value, json};

use crate::telemetry::Telemetry;

/// Structured diagnosis produced from Layer 1 resource/runtime events.
#[derive(Debug, Clone)]
pub struct Diagnosis {
    pub cause: &'static str,
    pub resource: &'static str,
    pub confidence: &'static str,
    pub explanation: &'static str,
    pub recommended_action: &'static str,
}

/// Stateless diagnosis engine.
///
/// It interprets observed runtime events. It does not modify resources
/// or reconfigure instances; that belongs to Layer 3.
pub struct DiagnosisEngine;

impl DiagnosisEngine {
    pub fn new() -> Self {
        Self
    }

    /// Diagnose a failure or resource-limit event.
    ///
    /// Returns None for events that do not provide actionable
    /// failure evidence.
    pub fn analyze(event_type: &str) -> Option<Diagnosis> {
        match event_type {
            "resource.cpu.fuel_exhausted" => Some(Diagnosis {
                cause: "cpu_fuel_exhaustion",
                resource: "cpu",
                confidence: "high",
                explanation:
                    "The WASM execution exhausted its configured fuel budget.",
                recommended_action:
                    "Evaluate increasing the instance CPU fuel budget.",
            }),

            "resource.memory.growth_denied" => Some(Diagnosis {
                cause: "memory_limit_reached",
                resource: "memory",
                confidence: "high",
                explanation:
                    "A WASM linear-memory growth request exceeded the configured memory limit.",
                recommended_action:
                    "Evaluate increasing the instance memory limit.",
            }),

            "resource.memory.allocation_failed" => Some(Diagnosis {
                cause: "memory_allocation_failure",
                resource: "memory",
                confidence: "medium",
                explanation:
                    "A memory allocation failed. The available evidence does not establish whether the cause was the configured limit or host memory pressure.",
                recommended_action:
                    "Inspect memory usage and allocation limits before changing the memory budget.",
            }),

            "runtime.epoch_interrupted" => Some(Diagnosis {
                cause: "execution_interrupted",
                resource: "execution",
                confidence: "low",
                explanation:
                    "Execution was interrupted by the Wasmtime epoch deadline. This event alone does not prove CPU exhaustion.",
                recommended_action:
                    "Inspect execution duration and interruption policy before adjusting resource limits.",
            }),

            _ => None,
        }
    }

    /// Analyze an event and emit a diagnosis.completed telemetry event
    /// when the event contains actionable evidence.
    pub fn diagnose_and_record(
        &self,
        telemetry: &Telemetry,
        event_type: &str,
        component: &str,
        instance_id: Option<&str>,
        request_id: Option<&str>,
        evidence: Value,
    ) -> Option<Diagnosis> {
        let diagnosis = Self::analyze(event_type)?;

        telemetry.record(
            "diagnosis.completed",
            component,
            instance_id,
            request_id,
            json!({
                "source_event": event_type,
                "cause": diagnosis.cause,
                "resource": diagnosis.resource,
                "confidence": diagnosis.confidence,
                "explanation": diagnosis.explanation,
                "recommended_action": diagnosis.recommended_action,
                "evidence": evidence
            }),
        );

        Some(diagnosis)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_cpu_fuel_exhaustion() {
        let result =
            DiagnosisEngine::analyze("resource.cpu.fuel_exhausted").unwrap();

        assert_eq!(result.cause, "cpu_fuel_exhaustion");
        assert_eq!(result.resource, "cpu");
        assert_eq!(result.confidence, "high");
    }

    #[test]
    fn detects_memory_limit_reached() {
        let result =
            DiagnosisEngine::analyze("resource.memory.growth_denied").unwrap();

        assert_eq!(result.cause, "memory_limit_reached");
        assert_eq!(result.resource, "memory");
        assert_eq!(result.confidence, "high");
    }

    #[test]
    fn does_not_assume_epoch_interruption_is_cpu_exhaustion() {
        let result =
            DiagnosisEngine::analyze("runtime.epoch_interrupted").unwrap();

        assert_eq!(result.cause, "execution_interrupted");
        assert_eq!(result.confidence, "low");
    }

    #[test]
    fn ignores_unrelated_events() {
        assert!(
            DiagnosisEngine::analyze("request.completed").is_none()
        );
    }
}

