//! Runtime metrics over OTLP: process memory, CPU, threads and the tokio runtime. No application metrics, no
//! Prometheus (Go `OtelService.InitMetrics` starts the Go runtime metrics the same way).

use std::time::Duration;

use crate::export_state::StateMetricExporter;
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry_otlp::{MetricExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use semaffore_config::Tracing;

use crate::OtelError;
use crate::tracer::Settings;
use crate::{BUILD_FAILED, Variables, resource};

const USER_HZ: f64 = 100.0;

/// Whether the metrics go out (Go `metricsEnabled`: the same rule as the traces with the metrics variables).
#[must_use]
pub fn metrics_enabled(tracing: Option<&Tracing>, variables: &Variables) -> bool {
    crate::tracer::signal_on(
        tracing,
        variables,
        (
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            "OTEL_METRICS_EXPORTER",
        ),
    )
}

/// The meter provider of the runtime metrics.
#[derive(Debug)]
pub struct RuntimeMetrics {
    provider: SdkMeterProvider,
    export_timeout: Duration,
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
    let user: u64 = fields.next()?.parse().ok()?;
    let system: u64 = fields.next()?.parse().ok()?;
    Some((ticks(user) / USER_HZ, ticks(system) / USER_HZ))
}

/// Clock ticks as a float: the counters of `/proc` are 64 bit, so they go in two halves.
fn ticks(count: u64) -> f64 {
    let high = u32::try_from(count >> 32).unwrap_or(u32::MAX);
    let low = u32::try_from(count & u64::from(u32::MAX)).unwrap_or(u32::MAX);
    f64::from(high).mul_add(4_294_967_296.0, f64::from(low))
}

fn process_instruments(meter: &opentelemetry::metrics::Meter) {
    meter
        .i64_observable_up_down_counter("process.memory.usage")
        .with_unit("By")
        .with_description("Resident set size of the process")
        .with_callback(|observer| {
            if let Some(kib) = proc_status_kib("VmRSS") {
                observer.observe(
                    i64::try_from(kib.saturating_mul(1024)).unwrap_or(i64::MAX),
                    &[],
                );
            }
        })
        .build();
    meter
        .i64_observable_up_down_counter("process.memory.virtual")
        .with_unit("By")
        .with_description("Virtual memory size of the process")
        .with_callback(|observer| {
            if let Some(kib) = proc_status_kib("VmSize") {
                observer.observe(
                    i64::try_from(kib.saturating_mul(1024)).unwrap_or(i64::MAX),
                    &[],
                );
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
        .i64_observable_up_down_counter("process.thread.count")
        .with_unit("{thread}")
        .with_description("Threads of the process")
        .with_callback(|observer| {
            if let Some(threads) = proc_status_kib("Threads") {
                observer.observe(i64::try_from(threads).unwrap_or(i64::MAX), &[]);
            }
        })
        .build();
}

impl RuntimeMetrics {
    /// Export over OTLP/HTTP every interval of the SDK.
    ///
    /// # Errors
    /// [`OtelError::Exporter`] when the exporter cannot be built, [`OtelError::Metrics`] for an instrument.
    pub fn otlp(settings: &Settings, runtime: &tokio::runtime::Handle) -> Result<Self, OtelError> {
        let timeout = crate::timeout_of("METRICS", &settings.variables);
        let (client, observed) = crate::http_client(settings.ca_pem.as_deref(), timeout)?;
        let mut builder = MetricExporter::builder()
            .with_http()
            .with_timeout(timeout)
            .with_http_client(client);
        let headers = crate::export_headers("METRICS", &settings.variables);
        if !headers.is_empty() {
            builder = builder.with_headers(headers.into_iter().collect());
        }
        if let Some(endpoint) = crate::signal_endpoint(
            settings.endpoint.as_deref(),
            ("METRICS", "v1/metrics"),
            &settings.variables,
        ) {
            builder = builder.with_endpoint(endpoint);
        }
        let exporter = builder
            .build()
            .map_err(|_| OtelError::Exporter(BUILD_FAILED.to_owned()))?;
        let mut metrics = Self::with_exporter(
            settings,
            StateMetricExporter::new(exporter, observed),
            None,
            runtime,
        )?;
        metrics.export_timeout = timeout;
        Ok(metrics)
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
                &settings.variables,
            ))
            .build();
        let meter = provider.meter("semaffore.runtime");
        process_instruments(&meter);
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
        Ok(Self {
            provider,
            export_timeout: crate::DEFAULT_EXPORT_TIMEOUT,
        })
    }

    /// The export timeout configured on the metrics OTLP client and exporter.
    ///
    /// ```
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_otel::{DEFAULT_EXPORT_TIMEOUT, RuntimeMetrics, Settings, Variables};
    ///
    /// let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// let settings = Settings {
    ///     endpoint: None,
    ///     service_name: None,
    ///     sampler: None,
    ///     skip_paths: Vec::new(),
    ///     trusted_caller: false,
    ///     version: "test".to_owned(),
    ///     ca_pem: None,
    ///     variables: Variables::default(),
    /// };
    /// let metrics = RuntimeMetrics::with_exporter(
    ///     &settings,
    ///     InMemoryMetricExporter::default(),
    ///     None,
    ///     rt.handle(),
    /// )
    /// .unwrap();
    /// assert_eq!(metrics.export_timeout(), DEFAULT_EXPORT_TIMEOUT);
    /// ```
    #[must_use]
    pub const fn export_timeout(&self) -> Duration {
        self.export_timeout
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
