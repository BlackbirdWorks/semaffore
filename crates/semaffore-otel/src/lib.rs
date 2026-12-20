//! The OpenTelemetry adapter: OTLP traces behind the core's tracing port, and process and tokio runtime metrics.
//!
//! Go to Rust map: `internal/relay/api/opentelemetry` (`OtelService.InitTracing`, `InitMetrics`, `Shutdown`),
//! `pkgs/tracing` (`Background`, `RequestSpanOptions`) and the server span of `huma-middleware/middleware/tracing`
//! (`server.serve`, `startAttrs`, `spanStatus`).

mod metrics;
mod tracer;

pub use metrics::{RuntimeMetrics, metrics_enabled};
pub use tracer::{OtelTracer, Settings, enabled};

use opentelemetry::KeyValue;
use opentelemetry_sdk::Resource;
use thiserror::Error;

/// Why the OpenTelemetry setup failed.
#[derive(Debug, Error)]
pub enum OtelError {
    /// The OTLP exporter could not be built.
    #[error("building the OTLP exporter: {0}")]
    Exporter(String),
    /// The runtime metrics could not be started.
    #[error("starting the runtime metrics: {0}")]
    Metrics(String),
}

const DEFAULT_SERVICE: &str = "semaffore";

pub(crate) fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// The resource of the relay: the service name (file, then `OTEL_SERVICE_NAME`, then the default) and version.
pub(crate) fn resource(service_name: Option<&str>, version: &str) -> Resource {
    let name = service_name
        .map(str::to_owned)
        .or_else(|| env("OTEL_SERVICE_NAME"))
        .unwrap_or_else(|| DEFAULT_SERVICE.to_owned());
    Resource::builder()
        .with_service_name(name)
        .with_attribute(KeyValue::new("service.version", version.to_owned()))
        .build()
}

/// The URL of an OTLP signal for the base endpoint of the file (`/v1/traces`, `/v1/metrics`).
pub(crate) fn signal_url(base: &str, path: &str) -> String {
    format!("{}/{path}", base.trim_end_matches('/'))
}
