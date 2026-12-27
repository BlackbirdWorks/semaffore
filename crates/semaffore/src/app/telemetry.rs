//! Telemetry: the log subscriber, the span and metric exporters and the panic log.

use semaffore_config::{Bootstrap, LogFormat, LogLevel, Tracing};
use semaffore_core::{Monotonic, Registry, Scrubber, SharedTracer, Status, TimerWaiter};
use semaffore_http::OpenTelemetryInfo;
use semaffore_http::Settings;
use semaffore_otel::{OtelError, OtelTracer, RuntimeMetrics, Variables};
use std::collections::BTreeMap;
use std::io;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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
        "semaffore_otel",
        "semaffore_rules",
        "semaffore_s3",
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

/// Sets up the log and gives the set of secret values that it takes out of the line of a panic: built here, at the
/// start, and handed to whoever reads a secret.
pub(super) fn logging(
    bootstrap: &Bootstrap,
    returned: Arc<AtomicBool>,
    program: &mut Program,
) -> Scrubber {
    let scrubber = Scrubber::default();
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
    let layer = logs::layer(format, logs::Scrubbing::new(scrubber.clone(), writer))
        .with_filter(log_filter(level));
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
    scrubber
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
    if let Some(flusher) = &parts.flusher
        && let Some(tracer) = &telemetry.tracer
    {
        flusher.set_tracer(Arc::clone(tracer));
    }
    if let Some(limiter) = &parts.settings.streams
        && let Some(metrics) = &telemetry.metrics
    {
        metrics.observe_streams(limiter);
    }
    if let Some(metrics) = &telemetry.metrics
        && !parts.segment_setup.stores.is_empty()
    {
        metrics.observe_segment_stores(parts.segment_setup.stores.values().cloned().collect());
    }
}

/// The state of the relay goes out with its metrics, when these are on.
pub(super) fn report_state(telemetry: &Telemetry, registry: &Arc<Registry>, status: &Arc<Status>) {
    if let Some(metrics) = &telemetry.metrics {
        metrics.observe_relay(registry, status, Arc::new(WallClock));
    }
}

/// Makes a panic one log line with its location and its thread or task, never its message.
///
/// The hook sees every panic of the process, also one of code that holds a document whose secrets are not registered.
/// The message is logged where the panic is caught, by the callers that know their input is safe.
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

/// Hands the collectors' credentials, which only the variables can carry (the file refuses them), to `scrubber`.
///
/// ```
/// use semaffore::app::hold_exporter_secrets;
/// use semaffore_core::Scrubber;
/// use semaffore_otel::Variables;
///
/// let scrubber = Scrubber::default();
/// let headers = |name: &str| (name == "OTEL_EXPORTER_OTLP_HEADERS").then(|| "team=platform".to_owned());
/// hold_exporter_secrets(&Variables::read(headers), &scrubber);
/// assert_eq!(scrubber.scrub("platform"), "[redacted]");
/// ```
pub fn hold_exporter_secrets(variables: &Variables, scrubber: &Scrubber) {
    for signal in ["", "TRACES_", "METRICS_"] {
        if let Some(endpoint) = variables.get(&format!("OTEL_EXPORTER_OTLP_{signal}ENDPOINT")) {
            scrubber.add_url_password(endpoint);
        }
        let Some(headers) = variables.get(&format!("OTEL_EXPORTER_OTLP_{signal}HEADERS")) else {
            continue;
        };
        scrubber.add(headers);
        // a value whole and without its scheme (`Bearer <token>`)
        for value in semaffore_otel::parse_headers(headers).into_values() {
            scrubber.add(&value);
            if let Some((_, token)) = value.split_once(' ') {
                scrubber.add(token.trim());
            }
        }
    }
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
    /// Give the HTTP surface what `/info` says of OpenTelemetry, and export the counts that it keeps.
    pub(super) fn attach(&self, settings: &mut Settings) {
        settings.open_telemetry = Some(Arc::new(self.info.clone()));
        // the data collector is there with in-process evaluation alone, and so are its counts
        if let Some(metrics) = &self.metrics
            && settings.in_process.is_some()
        {
            metrics.observe_events(Arc::clone(&settings.events));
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
