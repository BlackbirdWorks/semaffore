//! Runtime metrics over OTLP: process memory, CPU, threads and the tokio runtime. No application metrics, no
//! Prometheus (Go `OtelService.InitMetrics` starts the Go runtime metrics the same way).

use std::time::Duration;

use opentelemetry::metrics::MeterProvider as _;
use opentelemetry_otlp::{MetricExporter, WithExportConfig};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use semaffore_config::Tracing;

use crate::OtelError;
use crate::tracer::Settings;
use crate::{resource, signal_url};

const USER_HZ: f64 = 100.0;

/// Whether the metrics go out: the same condition as the traces, and `OTEL_METRICS_EXPORTER` not `none`.
#[must_use]
pub fn metrics_enabled(tracing: Option<&Tracing>) -> bool {
    crate::tracer::enabled(tracing)
        && std::env::var("OTEL_METRICS_EXPORTER").map_or(true, |v| !v.eq_ignore_ascii_case("none"))
}

/// The meter provider of the runtime metrics.
#[derive(Debug)]
pub struct RuntimeMetrics {
    provider: SdkMeterProvider,
}

fn proc_status_kib(field: &str) -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    text.lines()
        .find_map(|line| line.strip_prefix(field))
        .and_then(|rest| {
            rest.trim_start_matches(':')
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
}

fn cpu_seconds() -> Option<(f64, f64)> {
    let text = std::fs::read_to_string("/proc/self/stat").ok()?;
    // the command name is in parentheses and may hold spaces: the fields count from the last `)`
    let after = text.rsplit_once(')')?.1;
    let mut fields = after.split_whitespace().skip(11);
    let user: u32 = fields.next()?.parse().ok()?;
    let system: u32 = fields.next()?.parse().ok()?;
    Some((f64::from(user) / USER_HZ, f64::from(system) / USER_HZ))
}

impl RuntimeMetrics {
    /// Export over OTLP/HTTP every interval of the SDK.
    ///
    /// # Errors
    /// [`OtelError::Exporter`] when the exporter cannot be built, [`OtelError::Metrics`] for an instrument.
    pub fn otlp(settings: &Settings, runtime: &tokio::runtime::Handle) -> Result<Self, OtelError> {
        let mut builder = MetricExporter::builder().with_http();
        if let Some(endpoint) = &settings.endpoint {
            builder = builder.with_endpoint(signal_url(endpoint, "v1/metrics"));
        }
        let exporter = builder
            .build()
            .map_err(|error| OtelError::Exporter(error.to_string()))?;
        Self::with_exporter(settings, exporter, None, runtime)
    }

    /// Export through `exporter`, every `interval` when given.
    ///
    /// # Errors
    /// [`OtelError::Metrics`] for an instrument that cannot be built.
    pub fn with_exporter<E: PushMetricExporter + 'static>(
        settings: &Settings,
        exporter: E,
        interval: Option<Duration>,
        runtime: &tokio::runtime::Handle,
    ) -> Result<Self, OtelError> {
        let mut reader = PeriodicReader::builder(exporter);
        if let Some(interval) = interval {
            reader = reader.with_interval(interval);
        }
        let provider = SdkMeterProvider::builder()
            .with_reader(reader.build())
            .with_resource(resource(
                settings.service_name.as_deref(),
                &settings.version,
            ))
            .build();
        let meter = provider.meter("semaffore.runtime");
        meter
            .u64_observable_gauge("process.memory.usage")
            .with_unit("By")
            .with_description("Resident set size of the process")
            .with_callback(|observer| {
                if let Some(kib) = proc_status_kib("VmRSS") {
                    observer.observe(kib.saturating_mul(1024), &[]);
                }
            })
            .build();
        meter
            .u64_observable_gauge("process.memory.virtual")
            .with_unit("By")
            .with_description("Virtual memory size of the process")
            .with_callback(|observer| {
                if let Some(kib) = proc_status_kib("VmSize") {
                    observer.observe(kib.saturating_mul(1024), &[]);
                }
            })
            .build();
        meter
            .f64_observable_counter("process.cpu.time")
            .with_unit("s")
            .with_description("CPU time of the process, by state")
            .with_callback(|observer| {
                if let Some((user, system)) = cpu_seconds() {
                    observer.observe(
                        user,
                        &[opentelemetry::KeyValue::new("process.cpu.state", "user")],
                    );
                    observer.observe(
                        system,
                        &[opentelemetry::KeyValue::new("process.cpu.state", "system")],
                    );
                }
            })
            .build();
        meter
            .u64_observable_gauge("process.thread.count")
            .with_unit("{thread}")
            .with_description("Threads of the process")
            .with_callback(|observer| {
                if let Some(threads) = proc_status_kib("Threads") {
                    observer.observe(threads, &[]);
                }
            })
            .build();
        // the stable tokio metrics only: the rest need `tokio_unstable`, which this build does not set
        let handle = runtime.clone();
        meter
            .u64_observable_gauge("tokio.runtime.workers")
            .with_unit("{thread}")
            .with_description("Worker threads of the tokio runtime")
            .with_callback(move |observer| {
                observer.observe(
                    u64::try_from(handle.metrics().num_workers()).unwrap_or(u64::MAX),
                    &[],
                );
            })
            .build();
        let handle = runtime.clone();
        meter
            .u64_observable_gauge("tokio.runtime.alive_tasks")
            .with_unit("{task}")
            .with_description("Tasks that were spawned and have not finished")
            .with_callback(move |observer| {
                observer.observe(
                    u64::try_from(handle.metrics().num_alive_tasks()).unwrap_or(u64::MAX),
                    &[],
                );
            })
            .build();
        let handle = runtime.clone();
        meter
            .u64_observable_gauge("tokio.runtime.global_queue_depth")
            .with_unit("{task}")
            .with_description("Tasks in the global queue of the tokio runtime")
            .with_callback(move |observer| {
                observer.observe(
                    u64::try_from(handle.metrics().global_queue_depth()).unwrap_or(u64::MAX),
                    &[],
                );
            })
            .build();
        Ok(Self { provider })
    }

    /// Export what is queued and stop, within `bound`. Blocking: call it off the runtime.
    ///
    /// # Errors
    /// The text of the SDK error.
    pub fn shutdown(&self, bound: Duration) -> Result<(), String> {
        self.provider
            .shutdown_with_timeout(bound)
            .map_err(|error| error.to_string())
    }
}
