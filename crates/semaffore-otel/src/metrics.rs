//! Runtime metrics over OTLP: process memory, CPU, threads and the tokio runtime. No application metrics, no
//! Prometheus (Go `OtelService.InitMetrics` starts the Go runtime metrics the same way).

use std::time::Duration;

use crate::export_state::StateMetricExporter;
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry_otlp::{MetricExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use semaffore_config::Tracing;

use crate::tracer::Settings;
use crate::{BUILD_FAILED, Variables, resource};
use crate::{OtelError, ShutdownError};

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

fn process_status() -> Option<procfs::process::Status> {
    procfs::process::Process::myself().ok()?.status().ok()
}

/// Parse user and system CPU time in seconds from Linux `/proc/self/stat` content.
///
/// Uses `procfs` to handle command names containing spaces and parentheses, and converts 64-bit
/// tick counters via [`ticks_to_f64`]. Returns `None` when `ticks_per_second` is zero or the
/// stat text cannot be parsed.
///
/// ```
/// let tail = vec!["0"; 37].join(" ");
/// let stat = format!("42 (semaffore) S 1 1 1 0 -1 0 0 0 0 0 150 25 {tail}");
/// assert_eq!(semaffore_otel::parse_cpu_seconds(&stat, 100), Some((1.5, 0.25)));
/// assert_eq!(semaffore_otel::parse_cpu_seconds(&stat, 0), None);
/// ```
#[must_use]
pub fn parse_cpu_seconds(stat_text: &str, ticks_per_second: u64) -> Option<(f64, f64)> {
    if ticks_per_second == 0 {
        return None;
    }
    let trimmed = stat_text.trim();
    let start_paren = trimmed.find('(')?;
    let end_paren = trimmed.rfind(')')?;
    let pid_part = trimmed.get(..start_paren)?;
    if !pid_part.ends_with(' ') || pid_part.len() < 2 || start_paren >= end_paren {
        return None;
    }
    let after_paren = trimmed.get(end_paren.checked_add(1)?..)?;
    if !after_paren.starts_with(' ') || after_paren.len() < 2 {
        return None;
    }
    let stat = <procfs::process::Stat as procfs::FromRead>::from_read(trimmed.as_bytes()).ok()?;
    let hz = ticks_to_f64(ticks_per_second);
    Some((ticks_to_f64(stat.utime) / hz, ticks_to_f64(stat.stime) / hz))
}

fn cpu_seconds() -> Option<(f64, f64)> {
    let hz = procfs::ticks_per_second();
    if hz == 0 {
        return None;
    }
    let stat = procfs::process::Process::myself().ok()?.stat().ok()?;
    let hz_f64 = ticks_to_f64(hz);
    Some((
        ticks_to_f64(stat.utime) / hz_f64,
        ticks_to_f64(stat.stime) / hz_f64,
    ))
}

/// Clock ticks as a float: the counters of `/proc` are 64 bit, so they go in two halves without `as` casts.
///
/// ```
/// assert_eq!(semaffore_otel::ticks_to_f64(250), 250.0);
/// assert_eq!(semaffore_otel::ticks_to_f64(1_u64 << 32), 4_294_967_296.0);
/// ```
#[must_use]
pub fn ticks_to_f64(count: u64) -> f64 {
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
            if let Some(kib) = process_status().and_then(|s| s.vmrss) {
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
            if let Some(kib) = process_status().and_then(|s| s.vmsize) {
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
            if let Some(threads) = process_status().map(|s| s.threads) {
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

    /// Return a clone of the underlying [`SdkMeterProvider`] so request metrics can share the pipeline.
    ///
    /// # Examples
    ///
    /// ```
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_otel::{RuntimeMetrics, Settings, Variables};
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
    /// let _provider = metrics.meter_provider();
    /// ```
    #[must_use]
    pub fn meter_provider(&self) -> SdkMeterProvider {
        self.provider.clone()
    }

    /// Export what is queued and stop, within `bound`. Blocking: call it off the runtime.
    ///
    /// # Errors
    /// [`ShutdownError::Provider`] with the text of the SDK error.
    pub fn shutdown(&self, bound: Duration) -> Result<(), ShutdownError> {
        self.provider
            .shutdown_with_timeout(bound)
            .map_err(|error| ShutdownError::Provider(error.to_string()))
    }
}
