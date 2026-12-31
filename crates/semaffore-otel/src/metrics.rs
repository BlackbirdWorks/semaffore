//! Metrics over OTLP: process memory, CPU, threads and the tokio runtime, and the meter provider on which the tracer
//! records `http.server.request.duration` when traces are on too. No Prometheus (Go `OtelService.InitMetrics`).

use std::sync::Arc;
use std::time::Duration;

use crate::export_state::StateMetricExporter;
use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter, MeterProvider as _};
use opentelemetry_otlp::{MetricExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use semaffore_config::Tracing;
use semaffore_core::{CallTimer, EventIntake, Stores, SystemTicker, Ticker, TimedCall};
use semaffore_stream::limiter::{Limiter, Reason, Transport};

use crate::{BUILD_FAILED, OtelError, ShutdownError, Variables, resource, tracer::Settings};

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

fn process_instruments(meter: &Meter) {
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
                observer.observe(user, &[KeyValue::new("process.cpu.state", "user")]);
                observer.observe(system, &[KeyValue::new("process.cpu.state", "system")]);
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

    /// Export the counts of the events of the data collector as `semaffore.collector.events`, one series for each
    /// `outcome`: `received` holds all of them, the others name what became of a part.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_core::EventIntake;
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
    /// metrics.observe_events(Arc::new(EventIntake::default()));
    /// ```
    pub fn observe_events(&self, events: Arc<EventIntake>) {
        self.provider
            .meter("semaffore.collector")
            .u64_observable_counter("semaffore.collector.events")
            .with_unit("{event}")
            .with_description("Events that clients sent to the data collector")
            .with_callback(move |observer| {
                let counts = events.counts();
                for (outcome, count) in [
                    ("received", counts.received),
                    ("ingested", counts.ingested),
                    ("invalid", counts.invalid),
                    ("not_public", counts.not_public),
                    ("oversized", counts.oversized),
                ] {
                    observer.observe(count, &[KeyValue::new("outcome", outcome)]);
                }
            })
            .build();
    }

    /// Where the adapters tell how long their calls to the stores take: `http.client.request.duration` and
    /// `valkey_command_duration_seconds` with `valkey_command_errors`.
    ///
    /// ```
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_core::TimedCall;
    /// use semaffore_otel::{RuntimeMetrics, Settings, Variables};
    ///
    /// # let settings = Settings {
    /// #     endpoint: None, service_name: None, sampler: None, skip_paths: Vec::new(),
    /// #     trusted_caller: false, version: "test".to_owned(), ca_pem: None, variables: Variables::default(),
    /// # };
    /// # let runtime = tokio::runtime::Runtime::new().unwrap();
    /// let metrics = RuntimeMetrics::with_exporter(
    ///     &settings,
    ///     InMemoryMetricExporter::default(),
    ///     None,
    ///     runtime.handle(),
    /// )
    /// .unwrap();
    /// let timer = metrics.call_timer();
    /// let started = timer.now();
    /// timer.ran(&TimedCall::Command { failed: false }, timer.now() - started);
    /// ```
    #[must_use]
    pub fn call_timer(&self) -> Arc<dyn CallTimer> {
        timer(&self.provider.meter("semaffore.calls"))
    }

    /// Export the counts of the change streams: the open ones by `transport`, the refused ones by `transport` and
    /// `reason`, and the cap (0 for none). Semaphore has the same three in its Prometheus metrics.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_core::Monotonic;
    /// use semaffore_otel::{RuntimeMetrics, Settings, Variables};
    /// use semaffore_stream::limiter::{Caps, Limiter, random_jitter};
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
    /// let exporter = InMemoryMetricExporter::default();
    /// let metrics = RuntimeMetrics::with_exporter(&settings, exporter, None, rt.handle()).unwrap();
    /// let clock = Arc::new(Monotonic::start());
    /// metrics.observe_streams(&Arc::new(Limiter::new(Caps::default(), clock, random_jitter())));
    /// ```
    pub fn observe_streams(&self, limiter: &Arc<Limiter>) {
        let meter = self.provider.meter("semaffore.streams");
        let streams = Arc::clone(limiter);
        meter
            .u64_observable_gauge("semaphore.streams.open")
            .with_unit("{stream}")
            .with_description("Change streams open on this replica, by transport")
            .with_callback(move |observer| {
                let stats = streams.stats();
                for transport in Transport::ALL {
                    let label = KeyValue::new("transport", transport.label());
                    observer.observe(*stats.open.of(transport), &[label]);
                }
            })
            .build();
        let streams = Arc::clone(limiter);
        meter
            .u64_observable_counter("semaphore.streams.refused")
            .with_unit("{stream}")
            .with_description("Change streams refused with 503, by transport and reason")
            .with_callback(move |observer| {
                let stats = streams.stats();
                for transport in Transport::ALL {
                    for reason in Reason::ALL {
                        observer.observe(
                            *stats.refused.of(transport).of(reason),
                            &[
                                KeyValue::new("transport", transport.label()),
                                KeyValue::new("reason", reason.label()),
                            ],
                        );
                    }
                }
            })
            .build();
        let cap = limiter.caps().max.unwrap_or(0);
        meter
            .u64_observable_gauge("semaphore.streams.max")
            .with_unit("{stream}")
            .with_description("The cap on open change streams of this replica, 0 for none")
            .with_callback(move |observer| observer.observe(cap, &[]))
            .build();
    }

    /// Export the lookups that the segment stores refused while their connections were being dialled, summed over the
    /// stores, with no attribute.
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
    /// let exporter = InMemoryMetricExporter::default();
    /// let metrics = RuntimeMetrics::with_exporter(&settings, exporter, None, rt.handle()).unwrap();
    /// metrics.observe_segment_stores(semaffore_core::Stores::default());
    /// ```
    pub fn observe_segment_stores(&self, stores: Stores) {
        let meter = self.provider.meter("semaffore.segments");
        crate::store_metrics::observe(&meter, &stores);
        meter
            .u64_observable_counter("semaffore.segment.refused_while_dialing")
            .with_unit("{lookup}")
            .with_description(
                "Store calls for segment lookups refused at once while the store connection was being dialled",
            )
            .with_callback(move |observer| {
                let refused = stores
                    .0
                    .values()
                    .map(|store| store.refused_while_dialing())
                    .fold(0_u64, u64::saturating_add);
                observer.observe(refused, &[]);
            })
            .build();
    }

    /// The export timeout configured on the OTLP client and exporter of the metrics, from the
    /// `OTEL_EXPORTER_OTLP_*TIMEOUT` variables. A caller reads it to size the bound of its shutdown so that one last
    /// export can end.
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

// The durations of the calls to the stores, under the names that semaphore's client libraries write: `otelhttp` for
// HTTP (the OpenTelemetry semantic conventions) and `valkeyotel` for Valkey.

/// The buckets of `otelhttp`, in seconds.
const HTTP_BOUNDARIES: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

/// The default buckets of `valkeyotel`, in seconds.
const COMMAND_BOUNDARIES: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

#[derive(Debug)]
struct Instruments {
    http: Histogram<f64>,
    command: Histogram<f64>,
    errors: Counter<u64>,
    clock: SystemTicker,
}

fn timer(meter: &Meter) -> Arc<dyn CallTimer> {
    Arc::new(Instruments {
        http: meter
            .f64_histogram("http.client.request.duration")
            .with_unit("s")
            .with_description("Duration of HTTP client requests.")
            .with_boundaries(HTTP_BOUNDARIES.to_vec())
            .build(),
        command: meter
            .f64_histogram("valkey_command_duration_seconds")
            .with_unit("s")
            .with_boundaries(COMMAND_BOUNDARIES.to_vec())
            .build(),
        errors: meter.u64_counter("valkey_command_errors").build(),
        clock: SystemTicker::start(),
    })
}

impl CallTimer for Instruments {
    fn now(&self) -> Duration {
        self.clock.elapsed()
    }

    fn ran(&self, call: &TimedCall<'_>, took: Duration) {
        match *call {
            TimedCall::Http {
                method,
                status,
                scheme,
                host,
                port,
            } => {
                let mut labels = vec![
                    KeyValue::new("http.request.method", method.to_owned()),
                    KeyValue::new("url.scheme", scheme.to_owned()),
                    KeyValue::new("server.address", host.to_owned()),
                ];
                if let Some(port) = port {
                    labels.push(KeyValue::new("server.port", i64::from(port)));
                }
                if let Some(status) = status {
                    labels.push(KeyValue::new(
                        "http.response.status_code",
                        i64::from(status),
                    ));
                }
                self.http.record(took.as_secs_f64(), &labels);
            }
            TimedCall::Command { failed } => {
                self.command.record(took.as_secs_f64(), &[]);
                if failed {
                    self.errors.add(1, &[]);
                }
            }
        }
    }
}
