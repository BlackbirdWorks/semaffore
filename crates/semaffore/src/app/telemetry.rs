//! Telemetry: the log subscriber, the span and metric exporters and the panic log.

use semaffore_config::{Bootstrap, LogFormat, LogLevel, Tracing};
use semaffore_core::{Monotonic, Registry, SharedTracer, Status, Stores, TimerWaiter};
use semaffore_http::Budget;
use semaffore_http::ListenerConnections;
use semaffore_http::OpenTelemetryInfo;
use semaffore_http::Settings;
use semaffore_loader::BoundedCheck;
use semaffore_otel::{
    CollectorCounts, ListenerCounts, OtelError, OtelTracer, RuntimeMetrics, S3Counts, Variables,
};
use semaffore_s3::S3Stats;
use std::collections::BTreeMap;
use std::io;
use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use thiserror::Error;
use tracing_appender::non_blocking::NonBlocking;
use tracing_subscriber::Layer;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::fmt::writer::EitherWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use super::{Program, WallClock};
use crate::{describe, logs, wire::Parts};

/// The log filter of the relay: its own crates log at `level`, every other crate never below `warn`.
///
/// The other crates are the Valkey client, `hyper`, `h2` and `rustls`, whatever the
/// file asks for; the AWS SDK and the OpenTelemetry libraries are held at `error`. The client
/// libraries log what they send at `debug` and `trace`: the signed request of the AWS SDK holds the access key id, a
/// Valkey `AUTH` the password, an OTLP request its headers. Go parity: semaphore never turns the request logging of
/// its clients on, so no wire log of a client appears at any level. One place, so no level can open the door.
#[must_use]
pub fn log_filter(level: tracing::Level) -> tracing_subscriber::filter::Targets {
    let mut filter =
        tracing_subscriber::filter::Targets::new().with_default(tracing::Level::WARN.min(level));
    for krate in [
        "semaffore",
        "semaffore_config",
        "semaffore_core",
        "semaffore_eval",
        "semaffore_file",
        "semaffore_http",
        "semaffore_loader",
        "semaffore_otel",
        "semaffore_rules",
        "semaffore_s3",
        "semaffore_segments",
        "semaffore_usage",
        "semaffore_valkey",
    ] {
        filter = filter.with_target(krate, level);
    }
    // an STS refusal, which quotes the role and the external id, and the provider of a shared profile are `warn` lines
    // of the AWS SDK: only `error` passes. A target is matched by its prefix, so `aws_smithy` covers `aws_smithy_*`
    for krate in AWS_TARGETS {
        filter = filter.with_target(krate, tracing::Level::ERROR);
    }
    // the OpenTelemetry libraries log under targets of their own (`opentelemetry-otlp` with a hyphen: the library sets
    // it by hand). The exporter quotes the text a collector puts in `partial_success.error_message` at `warn`, inside
    // the library, where the wrapper of the exporter cannot redact it: only `error` passes, and the relay tells the
    // state of the export itself with its own static lines (`export is failing`).
    for krate in OTEL_TARGETS {
        filter = filter.with_target(krate, tracing::Level::ERROR);
    }
    filter
}

/// The log targets of the AWS SDK.
const AWS_TARGETS: [&str; 6] = [
    "aws_config",
    "aws_credential_types",
    "aws_runtime",
    "aws_sdk",
    "aws_sigv4",
    "aws_smithy",
];

/// The log targets of the OpenTelemetry libraries.
const OTEL_TARGETS: [&str; 7] = [
    "opentelemetry",
    "opentelemetry-otlp",
    "opentelemetry_otlp",
    "opentelemetry-http",
    "opentelemetry_http",
    "opentelemetry_sdk",
    "opentelemetry_proto",
];

/// The writer of the log: the queue of `queued` while the relay runs, standard error itself once `returned` says that
/// the run is over and its writer thread is stopped.
struct LogWriter {
    queued: NonBlocking,
    returned: Arc<AtomicBool>,
}

impl<'a> MakeWriter<'a> for LogWriter {
    type Writer = EitherWriter<NonBlocking, io::Stderr>;

    fn make_writer(&'a self) -> Self::Writer {
        if self.returned.load(Ordering::Acquire) {
            EitherWriter::B(io::stderr())
        } else {
            EitherWriter::A(self.queued.clone())
        }
    }
}

/// Sets `returned` when the run ends, also one that its caller drops.
pub(super) struct Return(pub(super) Arc<AtomicBool>);

impl Drop for Return {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

pub(super) fn logging(bootstrap: &Bootstrap, returned: Arc<AtomicBool>, program: &mut Program) {
    let level = match bootstrap
        .observability
        .logging
        .and_then(|l| l.level)
        .unwrap_or(LogLevel::Info)
    {
        LogLevel::Debug => tracing::Level::DEBUG,
        LogLevel::Info => tracing::Level::INFO,
        LogLevel::Warn => tracing::Level::WARN,
        LogLevel::Error => tracing::Level::ERROR,
    };
    let format = bootstrap
        .observability
        .logging
        .and_then(|l| l.format)
        .unwrap_or(LogFormat::Json);
    // semaphore writes its log on standard error; a logger is set once, and a second set (tests) is not an error
    // the line is queued and written by a thread of the writer, so that no request waits for the reader
    let output = logs::Output::new(io::stderr(), logs::QUEUED_LINES);
    let writer = LogWriter {
        queued: output.writer(),
        returned,
    };
    let layer = logs::layer(format, writer).with_filter(log_filter(level));
    if tracing_subscriber::registry()
        .with(layer)
        .try_init()
        .is_ok()
    {
        program.log = Some(output);
    }
    if let Some(allocator) = program.allocator {
        tracing::info!(allocator, "memory allocator");
    }
}

/// `/info` and the metrics tell the lines that the writer of the log dropped.
pub(super) fn count_drops(status: &Status, program: &Program) {
    if let Some(output) = &program.log {
        status.set_line_drops(output.drops());
    }
}

/// The usage flusher starts its spans in the tracer of the relay, and the counts of the change streams go out with its
/// metrics, when these are on.
pub(super) fn report_to(
    telemetry: &Telemetry,
    parts: &Parts,
    streams: Option<&crate::streaming::Clients>,
) {
    if let (Some(metrics), Some(clients)) = (&telemetry.metrics, streams) {
        crate::streaming::report(metrics, clients);
    }
    if let Some(metrics) = &telemetry.metrics {
        parts.pass_trace.calls().set(metrics.call_timer());
    }
    if let Some(metrics) = &telemetry.metrics {
        metrics.observe_lookups(&parts.segment_setup.states);
    }
    if let Some(metrics) = &telemetry.metrics
        && !parts.s3_stats.is_empty()
    {
        let stats = parts.s3_stats.clone();
        metrics.observe_s3(Arc::new(move || s3_counts(&stats)));
    }
    if let Some(tracer) = &telemetry.tracer {
        for flusher in &parts.flushers {
            flusher.set_tracer(Arc::clone(tracer));
        }
    }
    if let Some(limiter) = &parts.settings.streams
        && let Some(metrics) = &telemetry.metrics
    {
        metrics.observe_streams(limiter);
    }
    if let Some(metrics) = &telemetry.metrics
        && !parts.segment_setup.stores.is_empty()
    {
        metrics.observe_segment_stores(Stores(parts.segment_setup.stores.clone()));
    }
    if let Some(metrics) = &telemetry.metrics {
        report_surfaces(metrics, &parts.settings);
    }
}

/// The counts of the HTTP surface that are there before its listeners.
fn report_surfaces(metrics: &RuntimeMetrics, settings: &Settings) {
    if let Some(ledger) = &settings.usage {
        metrics.observe_usage_ledger(ledger);
    }
}

fn collector_counts(budget: &Budget, body_bytes: u64) -> CollectorCounts {
    CollectorCounts {
        refused: budget.refused(),
        waited: budget.waited(),
        free_bytes: budget.free(body_bytes),
        shares: wide(budget.shares()),
        share_writes: budget.rewrites(),
    }
}

fn wide(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

fn s3_counts(connections: &[(String, Arc<S3Stats>)]) -> Vec<S3Counts> {
    connections
        .iter()
        .map(|(connection, stats)| S3Counts {
            connection: connection.clone(),
            lists: stats.lists(),
            gets: stats.gets(),
            heads: stats.heads(),
            retries: stats.retries(),
            holds: stats.holds(),
        })
        .collect()
}

/// The state of the relay goes out with its metrics, when these are on.
pub(super) fn report_state(telemetry: &Telemetry, registry: &Arc<Registry>, status: &Arc<Status>) {
    if let Some(metrics) = &telemetry.metrics {
        metrics.observe_relay(registry, status, Arc::new(WallClock));
    }
}

/// Runs `run` with the hook of [`log_panics`] installed first: the whole of the program runs under it, `check` too.
///
/// ```
/// use semaffore::app::under_panic_hook;
///
/// assert_eq!(under_panic_hook(|| 7), 7);
/// ```
pub fn under_panic_hook<T>(run: impl FnOnce() -> T) -> T {
    log_panics();
    run()
}

/// Makes a panic one log line with its location and its thread or task, never its message.
///
/// A message can quote what a client sent. This holds also before a logger is set, so the hook that was there before is
/// not called.
pub fn log_panics() {
    std::panic::set_hook(Box::new(|panic| {
        let location = panic
            .location()
            .map_or_else(String::new, ToString::to_string);
        let thread = std::thread::current();
        let thread = thread.name().unwrap_or("unnamed");
        if !tracing::dispatcher::has_been_set() {
            let _ = writeln!(io::stderr(), "panic at {location} in thread {thread}");
            return;
        }
        let task = tokio::task::try_id().map(tracing::field::display);
        tracing::error!(location = %location, thread, task, "panic");
    }));
}

/// The OpenTelemetry parts that are on: none when no endpoint is set (Go `OtelService.Enabled`).
pub(super) struct Telemetry {
    pub(super) tracer: Option<SharedTracer>,
    otel: Option<Arc<OtelTracer>>,
    metrics: Option<RuntimeMetrics>,
    /// What runs, for `/info`.
    info: OpenTelemetryInfo,
}

impl Telemetry {
    /// The tracer of the requests, when traces are on.
    pub(super) fn tracer(&self) -> Option<SharedTracer> {
        self.tracer.clone()
    }

    /// Export the connections of the listeners; `handshakes` are the failure counts of the main and the ops listener,
    /// none without TLS.
    pub(super) fn report_listeners(
        &self,
        connections: &ListenerConnections,
        handshakes: [Option<Arc<AtomicU64>>; 2],
    ) {
        let Some(metrics) = &self.metrics else {
            return;
        };
        let connections = connections.clone();
        metrics.observe_listeners(Arc::new(move || {
            let sides = [("api", &connections.api), ("ops", &connections.ops)];
            sides
                .into_iter()
                .zip(&handshakes)
                .map(|((listener, connections), failures)| ListenerCounts {
                    listener,
                    no_delay: wide(connections.accepted_without_delay()),
                    handshake_failures: failures
                        .as_ref()
                        .map(|count| count.load(Ordering::Relaxed)),
                })
                .collect()
        }));
    }

    /// Export the checks that clients asked for and that run.
    pub(super) fn report_config_checks(&self, checks: &Arc<BoundedCheck>) {
        if let Some(metrics) = &self.metrics {
            metrics.observe_config_checks(Arc::<BoundedCheck>::clone(checks));
        }
    }

    /// Give the HTTP surface what `/info` says of OpenTelemetry, and export the counts that it keeps.
    pub(super) fn attach(&self, settings: &mut Settings) {
        settings.open_telemetry = Some(Arc::new(self.info.clone()));
        // the data collector is there with in-process evaluation alone, and so are its counts
        if let Some(metrics) = &self.metrics
            && settings.in_process.is_some()
        {
            metrics.observe_events(Arc::clone(&settings.events));
            let budget = Arc::clone(&settings.collector_budget);
            let body_bytes = settings.collector.body_bytes;
            metrics.observe_collector(move || collector_counts(&budget, body_bytes));
        }
    }

    pub(super) async fn start(bootstrap: &Bootstrap, version: &str, variables: &Variables) -> Self {
        let tracing = bootstrap.observability.tracing.as_ref();
        let traces_on = semaffore_otel::enabled(tracing, variables);
        let metrics_on = semaffore_otel::metrics_enabled(tracing, variables);
        let info = describe::of_bootstrap(bootstrap, variables);
        if !traces_on && !metrics_on {
            describe::log_start(&info, tracing, variables);
            return Self {
                tracer: None,
                otel: None,
                metrics: None,
                info,
            };
        }
        describe::warn_unsupported(tracing, variables);
        let Exporters {
            otel,
            metrics,
            failures,
        } = build_exporters(tracing, version, variables, (traces_on, metrics_on)).await;
        for (cause, mut signals) in failures {
            // the traces first, whatever was built first
            signals.sort_unstable_by(|a, b| b.cmp(a));
            tracing::error!(
                signals = %signals.join(" and "),
                cause = %cause,
                "the OpenTelemetry exporter cannot be built: the relay serves without these signals"
            );
        }
        // what runs, not what was asked for (semaphore `Describe` reads the providers)
        let info = describe::describe(tracing, (otel.is_some(), metrics.is_some()), variables);
        describe::log_start(&info, tracing, variables);
        let tracer: Option<SharedTracer> = otel.clone().map(|otel| {
            let shared: SharedTracer = otel;
            shared
        });
        Self {
            tracer,
            otel,
            metrics,
            info,
        }
    }

    /// Flush and stop the exporters within `bound`; the SDK blocks, so it runs off the runtime.
    pub(super) async fn shutdown(mut self, bound: Duration) {
        match semaffore_otel::shutdown_bounded(
            self.otel.take(),
            self.metrics.take(),
            bound,
            Arc::new(Monotonic::start()),
            &TimerWaiter,
        )
        .await
        {
            semaffore_otel::ShutdownOutcome::NoThread => {
                tracing::warn!("the exporters were not stopped: no thread for it");
            }
            semaffore_otel::ShutdownOutcome::WorkerFailed => {
                tracing::warn!("the exporters were not stopped: the shutdown worker failed");
            }
            semaffore_otel::ShutdownOutcome::TimedOut => {
                tracing::warn!(
                    "the exporters did not stop within the shutdown bound: given up, the last telemetry may be lost"
                );
            }
            semaffore_otel::ShutdownOutcome::Completed { traces, metrics } => {
                if let Some(Err(error)) = traces {
                    tracing::warn!(error = %error, "the last spans were not all exported");
                }
                if let Some(Err(error)) = metrics {
                    tracing::warn!(error = %error, "the last runtime metrics were not all exported");
                }
            }
        }
    }
}

impl Drop for Telemetry {
    /// A provider that is dropped as its last owner shuts down by itself and blocks (the SDK waits up to five seconds
    /// for the collector), so a cut shutdown hands the parts to a thread and does not drop them on the runtime.
    fn drop(&mut self) {
        let parts = (self.tracer.take(), self.otel.take(), self.metrics.take());
        if parts.0.is_none() && parts.1.is_none() && parts.2.is_none() {
            return;
        }
        let _ = std::thread::Builder::new()
            .name("telemetry-drop".to_owned())
            .spawn(move || drop(parts));
    }
}

/// A random seed for the spread of the poll delays: the keys of a new `RandomState`, no clock needed.
pub(super) fn seed() -> u64 {
    std::hash::BuildHasher::hash_one(&std::collections::hash_map::RandomState::new(), 0_u8)
}

/// The CA certificate of the collector, from `OTEL_EXPORTER_OTLP_CERTIFICATE` (a PEM file, as the Go exporter reads it).
async fn ca_pem(variables: &Variables) -> Result<Option<Vec<u8>>, Cause> {
    let Some(path) = variables.get("OTEL_EXPORTER_OTLP_CERTIFICATE") else {
        return Ok(None);
    };
    tokio::fs::read(path)
        .await
        .map(Some)
        .map_err(|_| Cause::Certificate)
}

/// Why the exporter of a signal is not there.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Error)]
enum Cause {
    #[error("OTEL_EXPORTER_OTLP_CERTIFICATE cannot be read")]
    Certificate,
    #[error(transparent)]
    Exporter(#[from] OtelError),
    #[error("building the exporters did not finish")]
    Unfinished,
}

/// The exporters that could be built, and the causes of those that could not, each with its signals.
struct Exporters {
    otel: Option<Arc<OtelTracer>>,
    metrics: Option<RuntimeMetrics>,
    failures: BTreeMap<Cause, Vec<&'static str>>,
}

impl Exporters {
    fn failed(&mut self, cause: Cause, signal: &'static str) {
        self.failures.entry(cause).or_default().push(signal);
    }
}

/// Build the exporters of the signals that are on. One that cannot be built is left out, never a failed start
/// (semaphore `startTelemetry`: OpenTelemetry is not mandatory).
async fn build_exporters(
    tracing: Option<&Tracing>,
    version: &str,
    variables: &Variables,
    (traces_on, metrics_on): (bool, bool),
) -> Exporters {
    let mut built = Exporters {
        otel: None,
        metrics: None,
        failures: BTreeMap::new(),
    };
    let on: Vec<&'static str> = [(traces_on, "traces"), (metrics_on, "metrics")]
        .into_iter()
        .filter_map(|(on, signal)| on.then_some(signal))
        .collect();
    let mut settings =
        semaffore_otel::Settings::from_bootstrap(tracing, version, variables.clone());
    settings.ca_pem = match ca_pem(variables).await {
        Ok(pem) => pem,
        Err(cause) => {
            built.failures.insert(cause, on);
            return built;
        }
    };
    // the exporters hold a blocking HTTP client: it is built (and, on a failed build, dropped) off the runtime
    let handle = tokio::runtime::Handle::current();
    let joined = tokio::task::spawn_blocking(move || {
        if metrics_on {
            match RuntimeMetrics::otlp(&settings, &handle) {
                Ok(metrics) => built.metrics = Some(metrics),
                Err(error) => built.failed(error.into(), "metrics"),
            }
        }
        if traces_on {
            match OtelTracer::otlp(&settings) {
                // the request duration is recorded by the server span, so only a traced relay has it, as semaphore
                Ok(tracer) => {
                    built.otel = Some(Arc::new(match &built.metrics {
                        Some(metrics) => tracer.with_meter_provider(&metrics.meter_provider()),
                        None => tracer,
                    }));
                }
                Err(error) => built.failed(error.into(), "traces"),
            }
        }
        built
    })
    .await;
    joined.unwrap_or_else(|_| Exporters {
        otel: None,
        metrics: None,
        failures: BTreeMap::from([(Cause::Unfinished, on)]),
    })
}
