//! What `/info` says of OpenTelemetry: semaphore `model.OpenTelemetryInfo`.
//!
//! Same names and same omission rules (`omitempty` on the strings, `omitzero` on the signals; `enabled` and a signal's `exporter` and
//! `source` are always there). It holds no path, query, header or credential.

use serde::Serialize;

/// One signal (traces or metrics) that is on.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct SignalInfo {
    /// `otlp`, or another exporter that `OTEL_*_EXPORTER` names.
    pub exporter: String,
    /// The protocol of the OTLP exporter; empty for another exporter.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub protocol: String,
    /// The host and port of the collector, nothing else.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub endpoint: String,
    /// The sampler of the traces that runs.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub sampler: String,
    /// Where the sampler comes from: `bootstrap`, `environment` or `default`.
    #[serde(rename = "samplerSource", skip_serializing_if = "String::is_empty")]
    pub sampler_source: String,
    /// The sampler setting as it was written, when the sampler did not take it as it is (an unknown name, a bad ratio).
    #[serde(rename = "samplerConfigured", skip_serializing_if = "String::is_empty")]
    pub sampler_configured: String,
    /// Where the exporter and the endpoint come from: `environment`, `bootstrap` or `default`.
    pub source: String,
}

/// The state of OpenTelemetry of the relay.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct OpenTelemetryInfo {
    /// The traces, when they are on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub traces: Option<SignalInfo>,
    /// The metrics, when they are on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<SignalInfo>,
    /// Why OpenTelemetry is off; empty when it is on.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub reason: String,
    /// The service name of the resource.
    #[serde(rename = "serviceName", skip_serializing_if = "String::is_empty")]
    pub service_name: String,
    /// Where the service name comes from: `bootstrap`, `environment` or `default`.
    #[serde(rename = "serviceNameSource", skip_serializing_if = "String::is_empty")]
    pub service_name_source: String,
    /// The headers the propagator reads and writes.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub propagators: Vec<String>,
    /// Whether at least one signal is on.
    pub enabled: bool,
}
