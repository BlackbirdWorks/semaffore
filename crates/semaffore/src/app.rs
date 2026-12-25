//! The run of the relay: bootstrap, loader, poll loop, server, shutdown by signal.

use socket2::{Domain, Protocol, Socket, Type};
use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::describe;

use crate::logs;
use crate::reload::{ReloadFile, ReloadTarget, Reloader};
use crate::signals::{Drain, Signals, spawn_signals};
use crate::wire::{Parts, WireError, check_roots, from_bootstrap, offline_rules, with_cache};
use semaffore_config::{Bootstrap, ConfigError, LogFormat, LogLevel, Overrides, Tracing};
use semaffore_core::flush::Flusher;
use semaffore_core::guard::{guarded, pause};
use semaffore_core::inprocess::Builds;
use semaffore_core::loader::{Loader, LoaderConfig, ReloadedPlaces};
use semaffore_core::poll::{
    Awaited, CHECK_BOUND, Checked, MetaWatch, PollSettings, Polling, Spread, StartFailed,
    StartGate, Tally, TimerWaiter, Waiter, run_after_connections_refreshable, run_check,
    run_holder_traced, run_meta_watch,
};
use semaffore_core::ratelimit::{Elapsed, Monotonic};
use semaffore_core::refresh::{BoundedCheck, Places, WAIT};
use semaffore_core::secret::Lookup;
use semaffore_core::segments::SegmentSetup;
use semaffore_core::segments::Stores;
use semaffore_core::source::Source;
use semaffore_core::state::{Registry, START_CUT, Status};
use semaffore_core::trace::{PassTrace, SharedTracer};
use semaffore_eval::Clock;
use semaffore_http::listen::{Counted, Limits, TlsListener, serve_any};
use semaffore_http::otel_info::OpenTelemetryInfo;
use semaffore_http::server::Settings;
use semaffore_http::server::VERSION;
use semaffore_http::server::{AppState, ops_router, router};
use semaffore_http::tls::Identity;
use semaffore_http::traced::Traced;
use semaffore_otel::{OtelTracer, RuntimeMetrics, Variables};
use semaffore_stream::limiter::Limiter;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing_appender::non_blocking::NonBlocking;
use tracing_subscriber::Layer;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::fmt::writer::EitherWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// Why the relay stopped with an error.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RunError {
    /// The bootstrap file could not be read.
    #[error("reading the bootstrap file: {0}")]
    Read(#[from] io::Error),
    /// The bootstrap file is not valid.
    #[error("bootstrap file: {0}")]
    Config(#[from] ConfigError),
    /// The bootstrap file asks for something this relay cannot do.
    #[error("bootstrap file: {0}")]
    Wire(#[from] WireError),
    /// A listener could not bind or failed while serving; `role` is `main` or `ops`.
    #[error("{role} listener {address}: {source}")]
    Listen {
        /// Which listener.
        role: &'static str,
        /// Its address.
        address: String,
        /// The I/O error.
        source: io::Error,
    },
    /// A source of `flagSets.sources` was not read inside `startTimeout`: the start ends with this, as semaphore's does
    /// (`Core.failStart` wraps `ErrStartFailed` around `flagdata.StartError`).
    #[error("the start failed: the start timeout is over and a flag source was never read")]
    StartTimeout,
    /// A connection that the start waits for did not connect (`connectcheck.Gate.Record`): the text names the
    /// connection, its kind and endpoint, the class and what to check.
    #[error("the start failed: {0}")]
    ConnectionFailed(String),
    /// A second SIGTERM or SIGINT ended the shutdown at once (semaphore `hardStop`): the exit code is 1.
    #[error("shutdown: stopped hard by a second signal")]
    HardStop,
    /// A background task outlived the shutdown bound and was aborted.
    #[error("the background tasks of the relay did not stop within the shutdown bound")]
    TasksNotStopped,
}

impl RunError {
    /// The text for the operator on stderr. It names the key path and, for a YAML error, what was expected and the
    /// position; it holds no value of the file.
    #[must_use]
    pub fn report(&self) -> String {
        match self {
            // the text names the key and what was expected, never a value of the file
            Self::Config(error @ ConfigError::Yaml(_)) => format!("bootstrap file: {error}"),
            Self::Read(_)
            | Self::Config(_)
            | Self::Wire(_)
            | Self::Listen { .. }
            | Self::StartTimeout
            | Self::ConnectionFailed(_)
            | Self::HardStop
            | Self::TasksNotStopped => self.to_string(),
        }
    }
}

/// The wall clock, in UTC.
pub struct WallClock;

impl Clock for WallClock {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::now()
    }
}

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
struct Return(Arc<AtomicBool>);

impl Drop for Return {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn logging(bootstrap: &Bootstrap, returned: Arc<AtomicBool>, program: &mut Program) {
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
fn count_drops(status: &Status, program: &Program) {
    if let Some(output) = &program.log {
        status.set_line_drops(output.drops());
    }
}

/// The gate of the checks that clients ask for, on the real clock and timer; the poll loop runs it and the HTTP
/// surface asks it through [`BoundedCheck`].
fn timed_places(count: usize, interval: Duration) -> (Places, Arc<dyn Elapsed>) {
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    (Places::new(count, interval, &clock, &waiter), clock)
}

/// The registry and the probe facts that the tasks share.
fn shared_state(parts: &Parts, telemetry: &Telemetry) -> (Arc<Registry>, Arc<Status>) {
    let status = Arc::new(Status::new());
    status.set_request_limits(parts.request_limits.clone());
    status.set_adapters(
        Stores(parts.segment_setup.stores.clone()),
        parts.flusher.clone(),
    );
    let registry = Registry::guarded(parts.admin_keys.clone(), Arc::clone(&status));
    // `startup: wait`: the probes answer 503 `waiting-for-connections` until every such store answered
    status.waiting_for_connections(!parts.waits.is_empty());
    status.bootstrapped();
    let registry = Arc::new(registry);
    report_state(telemetry, &registry, &status);
    (registry, status)
}

/// The loader of the flag sources, with the gate of the checks that clients ask for.
fn make_loader(
    (config, sources, segments): (
        LoaderConfig,
        BTreeMap<String, Arc<dyn Source>>,
        SegmentSetup,
    ),
    interval: Duration,
    (registry, status): (&Arc<Registry>, &Arc<Status>),
    (tracer, pass_trace): (Option<&SharedTracer>, &PassTrace),
) -> (
    Loader,
    Arc<Places>,
    Arc<dyn Elapsed>,
    watch::Sender<ReloadedPlaces>,
) {
    let (sender, changes) = watch::channel(ReloadedPlaces {
        set_sources: config.set_sources.clone(),
        default_set: config.default_set.clone(),
    });
    let loader = Loader::new(config, sources, Arc::clone(registry), Arc::clone(status))
        .with_clock(Arc::new(WallClock))
        .with_segments(segments)
        .with_read_bound(Arc::new(TimerWaiter), interval)
        .with_reload(changes);
    let (places, clock) = timed_places(loader.places(), interval);
    let places = Arc::new(places);
    let loader = loader.with_place_map(places.map());
    let loader = match tracer {
        Some(tracer) => loader.with_tracer(pass_trace.follow(Arc::clone(tracer))),
        None => loader,
    };
    (loader, places, clock, sender)
}

/// The loader with what the bootstrap file bounds: flag set files of a place, and span attribute headers of a flag.
pub(crate) fn bounded(
    loader: Loader,
    max_objects: Option<usize>,
    refused_headers: &[String],
) -> Loader {
    loader
        .with_max_objects(max_objects)
        .with_refused_span_headers(refused_headers)
}

/// Telemetry, then the parts of the relay: the first dial of a connection starts in the wiring, and its span needs the
/// tracer.
async fn wired(
    bootstrap: &Bootstrap,
    variables: &Variables,
    var: &Lookup,
) -> Result<(Telemetry, Parts, Option<crate::streaming::Clients>), RunError> {
    let version = format!("v{VERSION}");
    let telemetry = Telemetry::start(bootstrap, &version, variables).await;
    match Box::pin(from_bootstrap(bootstrap, var, telemetry.tracer.as_ref())).await {
        Ok(mut parts) => {
            let hub = crate::streaming::prepare(bootstrap, &mut parts.settings);
            Ok((telemetry, parts, hub))
        }
        Err(error) => {
            // the exporters hold a blocking client: they end off the runtime, and send what the dials traced
            telemetry.shutdown(TELEMETRY_BOUND).await;
            Err(error.into())
        }
    }
}

/// Run until SIGTERM or SIGINT.
///
/// The signal context runs the server, and a fresh timeout bounds the shutdown. A second signal during the shutdown
/// stops the relay at once. SIGHUP reads the bootstrap file again.
///
/// ```no_run
/// use semaffore_config::Overrides;
/// use semaffore_otel::Variables;
///
/// # async fn serve() -> Result<(), semaffore::app::RunError> {
/// semaffore::app::run_with(
///     std::path::Path::new("bootstrap.yaml"),
///     &Overrides::default(),
///     &Variables::default(),
///     std::sync::Arc::new(|_: &str| None),
/// )
/// .await
/// # }
/// ```
///
/// # Errors
/// [`RunError`] for a bootstrap file that cannot be used, a listener that fails, a start that times out, or a hard
/// stop.
pub async fn run_with(
    config: &Path,
    overrides: &Overrides,
    variables: &Variables,
    var: Arc<Lookup>,
) -> Result<(), RunError> {
    // a caller of the library chose its own allocator, which the relay cannot see
    let mut program = Program::default();
    // the logger of the process stays after this returns: the writer thread is stopped with what is queued written, and
    // every later line of the caller goes to standard error itself. Declared after `program`, so it is dropped first
    let returned = Arc::new(AtomicBool::new(false));
    let _return = Return(Arc::clone(&returned));
    Box::pin(run_logged(
        (&mut program, returned),
        config,
        overrides,
        variables,
        var,
    ))
    .await
}

/// [`run_with`] for a program: the start log names its allocator, its lines are queued for a writer thread, and the
/// program keeps that writer.
///
/// ```no_run
/// use semaffore_config::Overrides;
/// use semaffore_otel::Variables;
///
/// # async fn serve() -> Result<(), semaffore::app::RunError> {
/// let mut program = semaffore::app::Program {
///     allocator: Some("system"),
///     log: None,
/// };
/// semaffore::app::run_announcing(
///     &mut program,
///     std::path::Path::new("bootstrap.yaml"),
///     &Overrides::default(),
///     &Variables::default(),
///     std::sync::Arc::new(|_: &str| None),
/// )
/// .await
/// # }
/// ```
///
/// # Errors
/// As [`run_with`].
pub async fn run_announcing(
    program: &mut Program,
    config: &Path,
    overrides: &Overrides,
    variables: &Variables,
    var: Arc<Lookup>,
) -> Result<(), RunError> {
    Box::pin(run_logged(
        (program, Arc::default()),
        config,
        overrides,
        variables,
        var,
    ))
    .await
}

/// What the program that runs the relay says of itself, and what the relay hands back to it.
///
/// ```
/// assert!(semaffore::app::Program::default().log.is_none());
/// ```
#[derive(Default)]
pub struct Program {
    /// The global allocator, for the start log; none when the caller did not say.
    pub allocator: Option<&'static str>,
    /// The writer of the log, once the relay set the log up. Keep it until nothing logs any more: dropping it writes the
    /// lines that are still queued.
    pub log: Option<logs::Output>,
}

/// The run of [`run_with`] and [`run_announcing`].
async fn run_logged(
    (program, returned): (&mut Program, Arc<AtomicBool>),
    config: &Path,
    overrides: &Overrides,
    variables: &Variables,
    var: Arc<Lookup>,
) -> Result<(), RunError> {
    let text = tokio::fs::read_to_string(config).await?;
    let bootstrap = Bootstrap::from_yaml_with(&text, overrides)?;
    logging(&bootstrap, returned, program);
    // registered before the relay serves, so a SIGHUP that comes early reloads and does not end the process
    let hangup = signal(SignalKind::hangup());
    offline_rules(&bootstrap).await?;
    // semaphore builds every file store at the start and refuses a root that is not a directory
    check_roots(&bootstrap).await?;
    let (telemetry, parts, hub) = wired(&bootstrap, variables, var.as_ref()).await?;
    report_to(&telemetry, &parts, hub.as_ref());
    tell_bounds(bounds_of(&parts));
    let ((registry, status), held) = (shared_state(&parts, &telemetry), held_stores(&parts));
    count_drops(&status, program);
    let (connections, members) = segment_followers(&parts);
    let (loader, places, clock, sources) = make_loader(
        (parts.loader, parts.sources, parts.segment_setup),
        parts.config_sync_interval,
        (&registry, &status),
        (telemetry.tracer.as_ref(), &parts.pass_trace),
    );
    let loader = bounded(loader, parts.max_objects, &parts.refused_span_headers)
        .with_in_process(parts.settings.in_process.clone());
    let (listeners, telemetry) = bind_or_stop(
        Wanted {
            address: &parts.address,
            ops_address: parts.ops_address.as_deref(),
            tls: (parts.main_tls, parts.ops_tls),
            limits: limits(&parts.settings, parts.h2c, parts.shutdown_timeout),
        },
        telemetry,
    )
    .await?;
    let (stop, stopped) = watch::channel(false);
    let traced = (telemetry.tracer.as_ref(), &parts.pass_trace);
    let streams = crate::streaming::start(hub, members, &registry, traced.0, &stopped);
    let (watchers, holder) = spawn_segment_work((connections, &registry), &stopped, traced);
    // `startup: wait`: the passes run while the wait lasts and `/readyz` needs both; a store that does not answer fails
    // the start
    let (failed_tx, failed_rx) = tokio::sync::oneshot::channel::<StartFailed>();
    let (start_gate, tally) = start_gate(
        parts.waits,
        parts.checks.len(),
        parts.start_timeout,
        Arc::clone(&status),
    );
    let mut settings = parts.settings;
    telemetry.attach(&mut settings);
    let check = (&places, clock, parts.config_sync_interval);
    let checks_end = own_config_checks(&mut settings, check, &telemetry, stop.subscribe());
    let poller = spawn_poller(
        Pass {
            gate: start_gate,
            loader: with_cache(loader, parts.cache_dir),
            poll: parts.poll,
            places,
        },
        stopped,
        failed_tx,
    );
    let mut checkers = spawn_checkers(parts.checks, &stop, &tally);
    checkers.extend(streams.into_iter().chain([checks_end]));
    // moved, not borrowed: the sink and its store connection end with the flush task, before the telemetry stage
    let flusher = start_flusher(parts.flusher, &stop);
    let (state, builds) = app_state(registry, &status, settings);
    let signals = spawn_signal(&state, parts.drain_delay);
    let mut hard_rx = signals.hard.clone();
    let to = (sources, &stop, &signals, &state);
    let reload_task = spawn_reload(hangup, (config, overrides, bootstrap, var), to);
    let watchdog = start_watchdog(
        Arc::clone(&status),
        signals.signalled.clone(),
        parts.start_timeout,
        &TimerWaiter,
    );
    let gate = start_failure(failed_rx, signals.signalled);
    let outcome = tokio::select! {
        result = serve_listeners(listeners, state, signals.drained, telemetry.tracer.clone()) => result,
        ended = first_start_end(gate, watchdog) => ended,
        _ = hard_rx.wait_for(|hard| *hard) => Err(RunError::HardStop),
    };
    let _ = stop.send(true);
    reload_task.abort();
    let ended = Ended {
        poller,
        holder,
        watchers,
        checkers,
        flusher,
        held,
        builds,
    };
    finish(
        outcome,
        Shutdown {
            ended,
            telemetry,
            bound: parts.shutdown_timeout,
            drained_at: Arc::<OnceLock<tokio::time::Instant>>::clone(&signals.drained_at),
        },
        hard_rx,
        signals.task,
    )
    .await
}

/// What the handlers share, and the owner of the builds that its requests start.
fn app_state(
    registry: Arc<Registry>,
    status: &Arc<Status>,
    settings: Settings,
) -> (AppState, Builds) {
    let builds = settings.builds.clone();
    let state = AppState {
        registry,
        status: Arc::clone(status),
        clock: Arc::new(WallClock),
        settings: Arc::new(settings),
    };
    (state, builds)
}

/// Where the listeners bind and how they speak.
struct Wanted<'a> {
    address: &'a str,
    ops_address: Option<&'a str>,
    tls: (Option<Identity>, Option<Identity>),
    limits: (Limits, Limits),
}

/// Bind the listeners; when one cannot bind, the exporters are stopped on the bounded shutdown first.
async fn bind_or_stop(
    wanted: Wanted<'_>,
    telemetry: Telemetry,
) -> Result<(Listeners, Telemetry), RunError> {
    let Wanted {
        address,
        ops_address,
        tls,
        limits,
    } = wanted;
    match bind_all(address, ops_address, tls, limits).await {
        Ok(listeners) => Ok((listeners, telemetry)),
        Err(error) => {
            // every exit after the exporters started goes through the bounded shutdown: dropped on a runtime worker,
            // the provider would block it
            telemetry.shutdown(TELEMETRY_BOUND).await;
            Err(error)
        }
    }
}

/// The bounds in force, as the start line names them.
/// The names of the segment connections, and what follows the members that their loads install.
fn segment_followers(parts: &Parts) -> (Vec<String>, crate::streaming::Members) {
    let setup = &parts.segment_setup;
    let members = crate::streaming::Members {
        in_process: parts.settings.in_process.clone(),
        connections: setup.states.clone(),
    };
    (setup.stores.keys().cloned().collect(), members)
}

fn bounds_of(parts: &Parts) -> Bounds {
    Bounds {
        start_timeout: parts.start_timeout,
        drain_delay: parts.drain_delay,
        shutdown_timeout: parts.shutdown_timeout,
        drain_timeout: parts
            .flusher
            .as_ref()
            .map_or(Duration::ZERO, |flusher| flusher.drain_timeout()),
    }
}

/// The usage flusher starts its spans in the tracer of the relay, and the counts of the change streams go out with its
/// metrics, when these are on.
fn report_to(telemetry: &Telemetry, parts: &Parts, streams: Option<&crate::streaming::Clients>) {
    if let (Some(metrics), Some(clients)) = (&telemetry.metrics, streams) {
        crate::streaming::report(metrics, clients);
    }
    if let Some(metrics) = &telemetry.metrics {
        parts.pass_trace.calls().set(metrics.call_timer());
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
fn report_state(telemetry: &Telemetry, registry: &Arc<Registry>, status: &Arc<Status>) {
    if let Some(metrics) = &telemetry.metrics {
        metrics.observe_relay(registry, status, Arc::new(WallClock));
    }
}

/// The limits of the main and the ops listener; `h2c` is in the same order.
const fn limits(settings: &Settings, h2c: (bool, bool), bound: Duration) -> (Limits, Limits) {
    let main = Limits::api(h2c.0, bound);
    let main = if settings.streams.is_some() {
        main.with_streams()
    } else {
        main
    };
    (main, Limits::ops(h2c.1, bound))
}

/// The stores with a start-up check: the shutdown closes the tasks they own.
fn held_stores(parts: &Parts) -> Vec<Arc<dyn Awaited>> {
    parts
        .waits
        .iter()
        .chain(&parts.checks)
        .map(|(_, store)| Arc::clone(store))
        .collect()
}

/// What the end of the run waits for.
struct Shutdown {
    ended: Ended,
    telemetry: Telemetry,
    bound: Duration,
    drained_at: Arc<OnceLock<tokio::time::Instant>>,
}

/// The bound of the last stage, the stop of OpenTelemetry.
///
/// Its own, not taken from the shutdown timeout (semaphore `stopTelemetryBound`), so a collector that does not answer
/// holds the exit for this long at most.
///
/// ```
/// assert_eq!(semaffore::app::TELEMETRY_BOUND, std::time::Duration::from_secs(3));
/// ```
pub const TELEMETRY_BOUND: Duration = Duration::from_secs(3);

/// How long `main` waits for the threads of the runtime after the run ended: a lane stuck in a blocking call cannot be
/// stopped, and must not hold the process.
///
/// ```
/// assert_eq!(semaffore::app::RUNTIME_SHUTDOWN, std::time::Duration::from_secs(5));
/// ```
pub const RUNTIME_SHUTDOWN: Duration = Duration::from_secs(5);

/// The end of the run, stage by stage as semaphore `Shutdown`: the servers are down; the usage exporter drains in a
/// window of its own; the other tasks are joined within what the timeout had left when the servers stopped (the window
/// takes none of it); OpenTelemetry stops last.
async fn finish(
    outcome: Result<(), RunError>,
    shutdown: Shutdown,
    hard: watch::Receiver<bool>,
    signal_task: JoinHandle<()>,
) -> Result<(), RunError> {
    let Shutdown {
        ended,
        telemetry,
        bound,
        drained_at,
    } = shutdown;
    // what the servers left of the timeout: the drain delay is not part of it
    let spent = drained_at
        .get()
        .map_or(Duration::ZERO, tokio::time::Instant::elapsed);
    let remaining = bound.saturating_sub(spent);
    end_run(
        outcome,
        ended.stop(remaining),
        |bound| telemetry.shutdown(bound),
        hard,
        signal_task,
    )
    .await
}

/// The stages after the servers: `tasks` stops the exporter and the loops and says whether every loop ended by itself;
/// `telemetry` stops OpenTelemetry within the bound it is given ([`TELEMETRY_BOUND`]).
///
/// The second signal ends either stage at once. Cut in `tasks` it is an error of the shutdown (Go: the core stop
/// returns the cancelled context); cut in the last stage it is not (Go `stopTelemetry` returns nothing).
///
/// ```
/// use std::time::Duration;
///
/// use semaffore::app::end_run;
/// use tokio::sync::watch;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # runtime.block_on(async {
/// let (_hard, hard_rx) = watch::channel(false);
/// let signal_task = tokio::spawn(async {});
/// let ended = end_run(
///     Ok(()),
///     async { true },
///     |_bound: Duration| async {},
///     hard_rx,
///     signal_task,
/// )
/// .await;
/// assert!(ended.is_ok());
/// # });
/// ```
///
/// # Errors
/// [`RunError::HardStop`] when the second signal came before `tasks` ended, [`RunError::TasksNotStopped`] when a loop
/// outlived its bound, else `outcome`.
pub async fn end_run<T: std::future::Future<Output = ()>>(
    outcome: Result<(), RunError>,
    tasks: impl std::future::Future<Output = bool>,
    telemetry: impl FnOnce(Duration) -> T,
    mut hard: watch::Receiver<bool>,
    signal_task: JoinHandle<()>,
) -> Result<(), RunError> {
    if outcome.is_ok() {
        tracing::info!("shutdown: API server stopped");
    }
    let Some(joined) = cut_by_hard_stop(tasks, &mut hard).await else {
        signal_task.abort();
        tracing::error!(
            "shutdown: stopped hard by a second signal, what was cut is not waited for"
        );
        return Err(RunError::HardStop);
    };
    // the tasks are gone, aborted ones included: the last spans go out on a fresh bound, off the runtime
    tracing::info!("shutdown: OpenTelemetry is stopping, last");
    let _ = cut_by_hard_stop(telemetry(TELEMETRY_BOUND), &mut hard).await;
    signal_task.abort();
    if !joined && outcome.is_ok() {
        // semaphore `errLoopsNotStopped`: a loop that outlived the bound is an error of the shutdown
        return Err(RunError::TasksNotStopped);
    }
    outcome
}

/// Run `stage` until it ends or the second signal comes; the second signal drops it and returns none. A second signal
/// that is already there wins.
///
/// ```
/// use semaffore::app::cut_by_hard_stop;
/// use tokio::sync::watch;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # runtime.block_on(async {
/// let (hard, mut hard_rx) = watch::channel(false);
/// assert_eq!(cut_by_hard_stop(async { 7 }, &mut hard_rx).await, Some(7));
/// hard.send(true).unwrap();
/// assert_eq!(cut_by_hard_stop(async { 7 }, &mut hard_rx).await, None);
/// # });
/// ```
pub async fn cut_by_hard_stop<T>(
    stage: impl std::future::Future<Output = T>,
    hard: &mut watch::Receiver<bool>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = hard.wait_for(|hard| *hard) => None,
        done = stage => Some(done),
    }
}

/// The drain delay: the relay keeps serving while the load balancers notice `/readyz`.
///
/// New change streams are refused from the start of it, and the open ones end one by one inside it (semaphore
/// `relay.drain`). It lasts `delay`, whatever the number of open streams, so the shutdown from the first signal takes
/// at most `drainDelay + timeout + exporter drain window + TELEMETRY_BOUND` in this function; `main` may then wait
/// [`RUNTIME_SHUTDOWN`] for blocked threads.
///
/// ```
/// use std::time::Duration;
///
/// use semaffore::app::drain_delay;
/// use semaffore_core::poll::TimerWaiter;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # runtime.block_on(async {
/// drain_delay(None, Duration::ZERO, &TimerWaiter).await;
/// # });
/// ```
pub async fn drain_delay(streams: Option<&Limiter>, delay: Duration, waiter: &dyn Waiter) {
    match streams {
        Some(streams) => streams.drain(delay, waiter).await,
        None => waiter.wait(delay).await,
    }
}

/// The signal task over the two stop signals of the process.
fn spawn_signal(state: &AppState, delay: Duration) -> Signals {
    // both streams are registered here, before the task runs: a signal that comes at once is not lost
    let streams = signal(SignalKind::terminate())
        .and_then(|term| signal(SignalKind::interrupt()).map(|interrupt| (term, interrupt)));
    spawn_signals(
        streams,
        Drain {
            status: Arc::clone(&state.status),
            limiter: state.settings.streams.clone(),
            delay,
            waiter: Arc::new(TimerWaiter),
        },
    )
}

/// The reload task: every SIGHUP reads the bootstrap file again (semaphore `relay.reload`). Once a stop signal came,
/// a SIGHUP is neither read nor logged, as in semaphore.
fn spawn_reload(
    hangup: io::Result<tokio::signal::unix::Signal>,
    (config, overrides, running, var): (&Path, &Overrides, Bootstrap, Arc<Lookup>),
    (sources, stop, signals, state): (
        watch::Sender<ReloadedPlaces>,
        &watch::Sender<bool>,
        &Signals,
        &AppState,
    ),
) -> JoinHandle<()> {
    let (mut stop, mut signalled) = (stop.subscribe(), signals.signalled.clone());
    let mut reloader = Reloader::new(
        ReloadFile {
            config: Arc::from(config),
            overrides: Arc::new(overrides.clone()),
            running: Arc::new(running),
            var,
        },
        ReloadTarget {
            sources,
            registry: Arc::clone(&state.registry),
            status: Arc::clone(&state.status),
            clock: Arc::clone(&state.clock),
        },
    );
    tokio::spawn(async move {
        let Ok(mut hangup) = hangup else {
            tracing::warn!("the reload on SIGHUP is off: the signal could not be registered");
            return;
        };
        loop {
            tokio::select! {
                got = hangup.recv() => if got.is_none() { return },
                _ = stop.wait_for(|stopped| *stopped) => return,
                _ = signalled.wait_for(|signalled| *signalled) => return,
            }
            // a stop drops the reload, which aborts its read
            tokio::select! {
                () = reloader.reload() => {}
                _ = stop.wait_for(|stopped| *stopped) => return,
                _ = signalled.wait_for(|signalled| *signalled) => return,
            }
        }
    })
}

/// The usage flusher and its task.
struct Flushing {
    task: JoinHandle<()>,
    flusher: Arc<Flusher>,
}

fn start_flusher(flusher: Option<Arc<Flusher>>, stop: &watch::Sender<bool>) -> Option<Flushing> {
    let flusher = flusher?;
    let task = spawn_flusher(
        Arc::clone(&flusher),
        Arc::new(TimerWaiter),
        stop.subscribe(),
    );
    Some(Flushing { task, flusher })
}

/// Aborts the tasks it holds when it is dropped.
struct AbortOnDrop(Vec<tokio::task::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

/// The background tasks that end after the listeners.
struct Ended {
    poller: JoinHandle<()>,
    holder: JoinHandle<()>,
    watchers: Vec<JoinHandle<()>>,
    checkers: Vec<JoinHandle<()>>,
    flusher: Option<Flushing>,
    /// The stores whose own tasks end here (a Valkey connection's dial task).
    held: Vec<Arc<dyn Awaited>>,
    /// The builds of in-process answers that requests started, which may outlive them.
    builds: Builds,
}

impl Ended {
    /// Not `async`: the tasks have their owner before the first poll, see [`stop_tasks`].
    fn stop(self, remaining: Duration) -> impl std::future::Future<Output = bool> {
        let builds = self.builds;
        // the listeners are down, so no build is started any more
        let built = tokio::spawn(async move { builds.ended().await });
        let tasks = [self.poller, self.holder, built]
            .into_iter()
            .chain(self.watchers)
            .chain(self.checkers)
            .collect();
        let flushing = self
            .flusher
            .map(|flushing| (flushing.task, flushing.flusher));
        stop_tasks(flushing, tasks, self.held, remaining)
    }
}

/// The stages of semaphore `Shutdown` after the servers.
///
/// The usage exporter drains first, in a window of its own (its `drainTimeout`, `drainEvents`), which takes nothing from the timeout; a flush that outlives the window is cut with
/// a warning and the exit code stays what the rest of the shutdown made it. The other `tasks` are then joined all
/// within `remaining`, the part of the timeout the servers left (`joinLoops`); a task still running then is aborted
/// and awaited, so nothing of it runs once the telemetry stage starts. The `held` stores are closed after the loops,
/// within the same bound. Returns whether every task ended by itself.
///
/// A second signal drops this future: every task that was not joined yet is aborted with it, none is left detached.
/// That holds from the call on, also for a future that is never polled.
///
/// ```
/// use std::time::Duration;
///
/// use semaffore::app::stop_tasks;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # runtime.block_on(async {
/// let ends = tokio::spawn(async {});
/// assert!(stop_tasks(None, vec![ends], Vec::new(), Duration::from_secs(1)).await);
/// # });
/// ```
pub fn stop_tasks(
    flushing: Option<(JoinHandle<()>, Arc<Flusher>)>,
    tasks: Vec<JoinHandle<()>>,
    held: Vec<Arc<dyn Awaited>>,
    remaining: Duration,
) -> impl std::future::Future<Output = bool> {
    let owner = AbortOnDrop(
        tasks
            .iter()
            .chain(flushing.as_ref().map(|(task, _)| task))
            .map(JoinHandle::abort_handle)
            .collect(),
    );
    async move {
        let _owner = owner;
        join_stages(flushing, tasks, held, remaining).await
    }
}

async fn join_stages(
    flushing: Option<(JoinHandle<()>, Arc<Flusher>)>,
    tasks: Vec<JoinHandle<()>>,
    held: Vec<Arc<dyn Awaited>>,
    remaining: Duration,
) -> bool {
    if let Some((task, flusher)) = flushing {
        // the listener is down, so every answer is counted
        let ended = join_bounded(task, flusher.drain_timeout()).await;
        let owed = flusher.owed_count();
        if ended && owed == 0 {
            tracing::info!("shutdown: exporters drained");
        } else {
            tracing::warn!(
                exporters_cut = u8::from(!ended),
                not_confirmed_delivered = owed,
                "shutdown finished with undelivered events"
            );
        }
    }
    let deadline = deadline_in(remaining);
    let mut all = true;
    for task in tasks {
        all &= join_until(task, deadline).await;
    }
    // after the loops: nothing of the relay asks a store any more; on what is left of the same bound
    for store in held {
        let _ = tokio::time::timeout_at(deadline, store.close()).await;
    }
    if all {
        tracing::info!("shutdown: core stopped, events flushed and state written");
    } else {
        tracing::error!(
            "the loops of the relay did not stop within the shutdown deadline, the process exits without them"
        );
    }
    all
}

/// Wait for `task` at most `bound`; a task still running then is aborted and awaited, so it does not run on.
///
/// Returns whether the task ended by itself.
///
/// ```
/// use std::time::Duration;
///
/// use semaffore::app::join_bounded;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # runtime.block_on(async {
/// let ends = tokio::spawn(async {});
/// assert!(join_bounded(ends, Duration::from_secs(1)).await);
/// let stuck = tokio::spawn(std::future::pending::<()>());
/// assert!(!join_bounded(stuck, Duration::from_millis(10)).await);
/// # });
/// ```
pub async fn join_bounded(task: JoinHandle<()>, bound: Duration) -> bool {
    join_until(task, deadline_in(bound)).await
}

fn deadline_in(bound: Duration) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now.checked_add(bound).unwrap_or(now)
}

async fn join_until(mut task: JoinHandle<()>, deadline: tokio::time::Instant) -> bool {
    if tokio::time::timeout_at(deadline, &mut task).await.is_ok() {
        return true;
    }
    // the abort drops the task and what it holds; awaiting it ends it before the next stage
    task.abort();
    let _ = task.await;
    false
}

/// The background work of the segments, traced under `pass_trace` so that the stores tell of their calls.
fn spawn_segment_work(
    (connections, registry): (Vec<String>, &Arc<Registry>),
    stopped: &watch::Receiver<bool>,
    (tracer, pass_trace): (Option<&SharedTracer>, &PassTrace),
) -> (Vec<JoinHandle<()>>, JoinHandle<()>) {
    let tracer = tracer.map(|tracer| pass_trace.follow(Arc::clone(tracer)));
    let watchers = spawn_meta_watchers(connections, registry, stopped, tracer.as_ref());
    (watchers, spawn_holder(registry, stopped, tracer))
}

/// The versions and the metadata of the segment writer: one task for each connection, at the shortest `version.interval`
/// of its segments (5 s by default), off the flag pass.
fn spawn_meta_watchers(
    connections: Vec<String>,
    registry: &Arc<Registry>,
    stopped: &watch::Receiver<bool>,
    tracer: Option<&SharedTracer>,
) -> Vec<JoinHandle<()>> {
    connections
        .into_iter()
        .map(|connection| {
            let registry = Arc::clone(registry);
            let stop = stopped.clone();
            let tracer = tracer.cloned();
            // the spread of the first poll of a binding: random in [0, limit), as semaphore `RandomSpread`
            let mut spread = Spread::new(seed());
            tokio::spawn(async move {
                let watch = MetaWatch {
                    connection,
                    registry,
                    on_pass: Arc::new(|_| {}),
                    tracer,
                };
                run_meta_watch(
                    watch,
                    &TimerWaiter,
                    move |limit| limit.mul_f64(spread.next_unit()),
                    stop,
                )
                .await;
            })
        })
        .collect()
}

/// One task for each `startup: skip` connection: it checks the store beside the start and only reports.
fn spawn_checkers(
    checks: Vec<(String, Arc<dyn Awaited>)>,
    stop: &watch::Sender<bool>,
    tally: &Arc<Tally>,
) -> Vec<JoinHandle<()>> {
    checks
        .into_iter()
        .map(|(name, store)| {
            let stopped = stop.subscribe();
            let tally = Arc::clone(tally);
            // the bound of a check that does not wait: the dial bound of the connection and the default bound
            // (`storecheck.go`: `Bound: conn.dialBound + connectcheck.DefaultBound`)
            let bound = store.target().dial_bound.saturating_add(CHECK_BOUND);
            tokio::spawn(async move {
                let checked = Checked {
                    name: &name,
                    store: store.as_ref(),
                    bound,
                };
                run_check(checked, &TimerWaiter, stopped, &tally).await;
            })
        })
        .collect()
}

/// The grace period that Kubernetes gives a pod by default: a stop that can take longer may be killed.
const DEFAULT_GRACE_PERIOD: Duration = Duration::from_secs(30);

/// The bounds of the start and of the stop, as they are in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// `startTimeout`.
    pub start_timeout: Duration,
    /// `server.shutdown.drainDelay`.
    pub drain_delay: Duration,
    /// `server.shutdown.timeout`.
    pub shutdown_timeout: Duration,
    /// The `drainTimeout` of the usage exporter; zero without one.
    pub drain_timeout: Duration,
}

/// Tell the bounds at the start, with the longest a stop can take.
///
/// The stages of a stop add up (drain delay, listeners, exporter drain, [`TELEMETRY_BOUND`], [`RUNTIME_SHUTDOWN`]). No
/// value of the bootstrap file but these durations is in the lines.
///
/// ```
/// use std::time::Duration;
///
/// use semaffore::app::{Bounds, tell_bounds};
///
/// tell_bounds(Bounds {
///     start_timeout: Duration::from_secs(60),
///     drain_delay: Duration::ZERO,
///     shutdown_timeout: Duration::from_secs(15),
///     drain_timeout: Duration::ZERO,
/// });
/// ```
pub fn tell_bounds(bounds: Bounds) {
    let worst = bounds
        .drain_delay
        .saturating_add(bounds.shutdown_timeout)
        .saturating_add(bounds.drain_timeout)
        .saturating_add(TELEMETRY_BOUND)
        .saturating_add(RUNTIME_SHUTDOWN);
    tracing::info!(
        version = VERSION,
        startTimeout = ?bounds.start_timeout,
        drainDelay = ?bounds.drain_delay,
        shutdownTimeout = ?bounds.shutdown_timeout,
        drainTimeout = ?bounds.drain_timeout,
        worstCaseStop = ?worst,
        "relay: starting"
    );
    if worst > DEFAULT_GRACE_PERIOD {
        tracing::warn!(
            worstCaseStop = ?worst,
            "relay: a stop can take longer than 30s, the default grace period of Kubernetes"
        );
    }
    if bounds.drain_delay.is_zero() {
        tracing::info!(
            "relay: the drain delay is 0, the listeners close as soon as a stop is asked"
        );
    }
}

/// semaphore `Consumer.expire`: the start bound is over with the first pull still open.
fn end_at_bound(status: &Status, deadline: Duration) -> Result<(), RunError> {
    let places = status.start_places();
    status.time_out_start();
    match places.as_deref() {
        // every flag set source was read: the `flags` block is waited for no longer
        Some(places) if places.never_read.is_empty() => {
            if let Some(read) = &places.block_waiting {
                // semaphore cuts the read at the bound and reports the flag set as not usable
                tracing::warn!(
                    file = "the flags section of the bootstrap file",
                    reason = %format_args!("{read}: {START_CUT}"),
                    keptPrevious = false,
                    serving = "the flag set is not served until the file is fixed",
                    flagSet = "default",
                    "flag data: a flag set file is not usable"
                );
            }
            status.end_first_pull_at_bound();
            Ok(())
        }
        places => {
            // semaphore `Consumer.noteTimeout`: the one line of the bound, with the bound in force, so that an
            // operator sees which value ended the start, and the sources by their configured names
            // semaphore logs a list of objects; a field of this log holds no list, so it is their JSON text
            let causes = places.map_or(&[][..], |places| &places.causes);
            let causes = serde_json::to_string(causes).unwrap_or_default();
            tracing::error!(
                startTimeout = ?deadline,
                sources = ?places.map_or(&[][..], |places| &places.never_read),
                causes = %causes,
                "flag data: the start timeout is over and a flag source was never read: the relay is not ready"
            );
            Err(RunError::StartTimeout)
        }
    }
}

/// The start fails at `startTimeout` when a source of `flagSets.sources` was never read.
///
/// A `flags` block that has not answered by then fails nothing: the relay is ready without it. After that this never
/// resolves.
///
/// It covers only the first read of the flag sources (semaphore `flagdata` `Consumer`): it never reports a connection.
/// The wait for the connections owns its own deadline (`Gate`): while it waits, the connection that does not answer
/// ends the start at its own bound with its own text, so this deadline does not fall before it.
///
/// # Errors
/// [`RunError::StartTimeout`] when the deadline fell and a flag set source was never read, or no place was looked at,
/// and no stop was asked.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use std::time::Duration;
///
/// use semaffore::app::start_watchdog;
/// use semaffore_core::poll::TimerWaiter;
/// use semaffore_core::state::Status;
///
/// let (_stop, signal) = tokio::sync::watch::channel(false);
/// let watchdog = start_watchdog(Arc::new(Status::new()), signal, Duration::from_secs(30), &TimerWaiter);
/// drop(watchdog);
/// ```
pub async fn start_watchdog(
    status: Arc<Status>,
    mut signal_rx: watch::Receiver<bool>,
    deadline: Duration,
    waiter: &dyn Waiter,
) -> Result<(), RunError> {
    // subscribed before the first look, so no pass is missed
    let mut passes = status.subscribe();
    let read = async {
        while !status.flag_sources_read() {
            if passes.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    };
    let expired = async {
        waiter.wait(deadline).await;
        // a place that was never read fails the start, and the restore may still bring its copy
        let restoring = || {
            let places = status.start_places();
            status.is_restoring() && places.is_none_or(|places| !places.never_read.is_empty())
        };
        while status.is_waiting() || restoring() {
            waiter.wait(Duration::from_millis(20)).await;
        }
    };
    tokio::pin!(expired);
    tokio::select! {
        // a stop wins over the deadline (semaphore: a run that ends is a stop, not a start timeout); the deadline wins
        // over the read: with both ready, the check below decides, and its row runs it every time
        biased;
        _ = signal_rx.changed() => {}
        () = &mut expired => {
            // a source read just as the deadline fell made the start
            if !status.flag_sources_read() {
                end_at_bound(&status, deadline)?;
            }
            status.pass_start_deadline();
        }
        () = read => {
            // the start is over; a pass that a reload begins after the deadline is still to be told that it passed
            expired.await;
            status.pass_start_deadline();
        }
    }
    std::future::pending().await
}

/// Bind a listener; the error names the role and the address.
async fn bind(role: &'static str, address: &str) -> Result<TcpListener, RunError> {
    listen(address).await.map_err(|source| RunError::Listen {
        role,
        address: address.to_owned(),
        source,
    })
}

/// The connections that wait to be accepted, as `TcpListener::bind` asks for.
const BACKLOG: i32 = 1024;

/// Listen on `address`. An address with no host (`:1031`, the form of Go's documentation and of semaphore's default) or
/// with the host `[::]` or `0.0.0.0` takes every address of both families, as Go's `net.Listen` does; any other goes to
/// the standard resolver.
async fn listen(address: &str) -> io::Result<TcpListener> {
    match port_of_every_host(address) {
        Some(port) => listen_everywhere(port),
        None => TcpListener::bind(address).await,
    }
}

/// The last colon ends the host in every form that the bootstrap check accepts (an IPv6 host is in brackets).
fn port_of_every_host(address: &str) -> Option<u16> {
    match address.rsplit_once(':')? {
        ("" | "[::]" | "0.0.0.0", port) => port.parse().ok(),
        _ => None,
    }
}

/// One socket on `[::]` that takes IPv4 too, or `0.0.0.0` where the host has no IPv6.
fn listen_everywhere(port: u16) -> io::Result<TcpListener> {
    let stream = |domain| Socket::new(domain, Type::STREAM, Some(Protocol::TCP));
    let both = stream(Domain::IPV6).and_then(|socket| socket.set_only_v6(false).map(|()| socket));
    let (socket, host) = match both {
        Ok(socket) => (socket, IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
        Err(_) => (stream(Domain::IPV4)?, IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
    };
    // what `TcpListener::bind` sets: a restart is not held up by the connections of the process before
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&SocketAddr::new(host, port).into())?;
    socket.listen(BACKLOG)?;
    TcpListener::from_std(socket.into())
}

/// What a start line says of a listener: TLS on or off, and the protocols it speaks.
const fn protocols_of(tls: Option<&Identity>, h2c: bool) -> (bool, &'static str) {
    match tls {
        None if h2c => (false, "h2c,http1"),
        None => (false, "http1"),
        Some(identity) if identity.http2() => (true, "h2,http1"),
        Some(_) => (true, "http1"),
    }
}

/// Bind the main listener and, when the file defines one, the ops listener; each keeps its certificate.
async fn bind_all(
    address: &str,
    ops_address: Option<&str>,
    (main_tls, ops_tls): (Option<Identity>, Option<Identity>),
    (main_limits, ops_limits): (Limits, Limits),
) -> Result<Listeners, RunError> {
    let listener = bind("main", address).await?;
    let (tls, protocols) = protocols_of(main_tls.as_ref(), main_limits.h2c);
    tracing::info!(address = %address, tls, protocols, "listening");
    let ops = bind_ops(ops_address, ops_tls.as_ref(), ops_limits.h2c).await?;
    Ok(Listeners {
        main: (listener, address.to_owned(), main_tls, main_limits),
        ops: ops
            .zip(ops_address)
            .map(|(listener, address)| (listener, address.to_owned(), ops_tls, ops_limits)),
    })
}

/// The check that a client's newer configuration asks for, on the real timer.
fn config_check(
    (places, clock, interval): (&Arc<Places>, Arc<dyn Elapsed>, Duration),
    telemetry: &Telemetry,
) -> Arc<BoundedCheck> {
    let check = BoundedCheck::new(
        Arc::clone(places),
        WAIT,
        (Arc::new(TimerWaiter), Arc::new(TimerWaiter)),
        clock,
        interval,
    );
    Arc::new(check.with_tracer(telemetry.tracer.clone()))
}

/// The checks that clients ask for, put into `settings`, and their owner: at the stop it ends them and waits for them.
fn own_config_checks(
    settings: &mut Settings,
    check: (&Arc<Places>, Arc<dyn Elapsed>, Duration),
    telemetry: &Telemetry,
    mut stopped: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let checks = config_check(check, telemetry);
    settings.config_check = Some(Arc::<BoundedCheck>::clone(&checks));
    tokio::spawn(async move {
        // an error is the sender gone, which is a stop too
        let _ = stopped.wait_for(|stop| *stop).await;
        checks.stop().await;
    })
}

/// The gate of the start and the count of every checked connection (the ones that wait and the ones that do not).
fn start_gate(
    waits: Vec<(String, Arc<dyn Awaited>)>,
    checks: usize,
    limit: Duration,
    status: Arc<Status>,
) -> (StartGate, Arc<Tally>) {
    let tally = Arc::new(Tally::new(
        u32::try_from(waits.len().saturating_add(checks)).unwrap_or(u32::MAX),
    ));
    let gate = StartGate {
        tally: Arc::clone(&tally),
        waits,
        limit,
        status,
    };
    (gate, tally)
}

/// The task that keeps the published snapshot fresh.
fn spawn_holder(
    registry: &Arc<Registry>,
    stopped: &watch::Receiver<bool>,
    tracer: Option<SharedTracer>,
) -> JoinHandle<()> {
    let registry = Arc::clone(registry);
    let stopped = stopped.clone();
    tokio::spawn(async move {
        run_holder_traced(registry, &TimerWaiter, stopped, tracer).await;
    })
}

/// What the poll loop runs.
struct Pass {
    gate: StartGate,
    loader: Loader,
    poll: PollSettings,
    places: Arc<Places>,
}

/// The poll loop with the start wait; a connection that fails the start is told on `failed`.
fn spawn_poller(
    pass: Pass,
    stopped: watch::Receiver<bool>,
    failed: tokio::sync::oneshot::Sender<StartFailed>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let polling = Polling {
            loader: pass.loader,
            settings: pass.poll,
            waiter: Arc::new(TimerWaiter),
            spread: Spread::new(seed()),
            stop: stopped,
        };
        let started =
            run_after_connections_refreshable(pass.gate, polling, Some(pass.places)).await;
        if let Err(failure) = started {
            let _ = failed.send(failure);
        }
    })
}

/// Bind the ops listener when the bootstrap file defines one.
async fn bind_ops(
    address: Option<&str>,
    identity: Option<&Identity>,
    h2c: bool,
) -> Result<Option<TcpListener>, RunError> {
    let Some(address) = address else {
        return Ok(None);
    };
    let bound = bind("ops", address).await?;
    let (tls, protocols) = protocols_of(identity, h2c);
    tracing::info!(address = %address, tls, protocols, "ops listening");
    Ok(Some(bound))
}

/// The bound listeners with their addresses, for the error text.
struct Listeners {
    main: (TcpListener, String, Option<Identity>, Limits),
    ops: Option<(TcpListener, String, Option<Identity>, Limits)>,
}

/// Serve the main listener and, when there is one, the ops listener; both drain on the one signal. When either fails,
/// the relay stops with that error: the other listener is drained first.
async fn serve_listeners(
    listeners: Listeners,
    state: AppState,
    drain: watch::Receiver<bool>,
    tracer: Option<SharedTracer>,
) -> Result<(), RunError> {
    let (halt, halted) = watch::channel(false);
    let stop_on = |mut drain: watch::Receiver<bool>, mut halted: watch::Receiver<bool>| async move {
        tokio::select! {
            _ = drain.wait_for(|done| *done) => {}
            _ = halted.wait_for(|stop| *stop) => {}
        }
    };
    let (main_listener, main_address, main_tls, main_limits) = listeners.main;
    let connections = state.settings.connections.clone();
    if listeners.ops.is_none() && connections.api.max().is_some() {
        tracing::warn!(
            "maxConnections is set on the only listener: at the limit the health probes wait too; add a listener with the role ops"
        );
    }
    if listeners.ops.is_none() {
        // Go `logOpsListener`
        tracing::info!(
            notServed = "/info",
            "The ops listener is not configured: the main listener serves the client APIs, the health and the probes only, the other ops endpoints are not served (define a listener with the role ops to serve them)"
        );
    }
    let main_listener = Counted::new(main_listener, connections.api);
    let server = Box::pin(async {
        // no tracer: the bare service is served, with no wrapper and no span
        let result = match tracer {
            Some(tracer) => {
                serve_any(
                    main_listener,
                    Traced::new(router(state.clone()), tracer)
                        .in_process(state.settings.in_process.is_some())
                        .streams(state.settings.sse.is_some(), state.settings.ws.is_some()),
                    main_tls.map(tls_listener),
                    main_limits,
                    stop_on(drain.clone(), halted.clone()),
                )
                .await
            }
            None => {
                serve_any(
                    main_listener,
                    router(state.clone()),
                    main_tls.map(tls_listener),
                    main_limits,
                    stop_on(drain.clone(), halted.clone()),
                )
                .await
            }
        };
        result.map_err(|source| RunError::Listen {
            role: "main",
            address: main_address.clone(),
            source,
        })
    });
    let Some((ops_listener, ops_address, ops_tls, ops_limits)) = listeners.ops else {
        return server.await;
    };
    let ops = Box::pin(async {
        serve_any(
            Counted::new(ops_listener, connections.ops),
            ops_router(state.clone()),
            ops_tls.map(tls_listener),
            ops_limits,
            stop_on(drain.clone(), halted.clone()),
        )
        .await
        .map_err(|source| RunError::Listen {
            role: "ops",
            address: ops_address.clone(),
            source,
        })
    });
    join_listeners(server, ops, &halt).await
}

/// The listener that serves TLS: the certificate files are looked at again every 30 seconds, on a timer.
fn tls_listener(identity: Identity) -> TlsListener {
    TlsListener::new(identity, Arc::new(TimerWaiter))
}

/// Run two listener futures to the end; the seam of `serve_listeners`, so a test can pass one that fails.
///
/// When one ends first, `halt` is sent so the other drains, and both are awaited; the relay stops with the first error.
/// A second error is not dropped: it is logged at error level, with the listener name and address its error carries.
///
/// # Errors
/// The [`RunError`] of the listener that failed first, or of the other one when only it failed.
pub async fn join_listeners(
    server: impl Future<Output = Result<(), RunError>>,
    ops: impl Future<Output = Result<(), RunError>>,
    halt: &watch::Sender<bool>,
) -> Result<(), RunError> {
    let mut server = std::pin::pin!(server);
    let mut ops = std::pin::pin!(ops);
    let (first, other) = tokio::select! {
        done = &mut server => {
            let _ = halt.send(true);
            (done, ops.await)
        }
        done = &mut ops => {
            let _ = halt.send(true);
            (done, server.await)
        }
    };
    match (first, other) {
        (Err(first), Err(second)) => {
            tracing::error!(error = %second, "a second listener failed while the relay was stopping");
            Err(first)
        }
        (Err(failed), Ok(())) | (Ok(()), Err(failed)) => Err(failed),
        (Ok(()), Ok(())) => Ok(()),
    }
}

/// Run the usage flusher as a watched task.
///
/// A panic inside it is logged and the flusher runs again after one flush interval; only the counts it had in hand are
/// given up. The handle ends when the flusher has ended.
pub fn spawn_flusher(
    flusher: Arc<Flusher>,
    waiter: Arc<dyn Waiter>,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    // made before the task, so that an abort before its first poll marks the flusher stopped too
    let task = FlusherTask(flusher);
    // one task, no inner one: an abort of this handle drops the flusher with it
    tokio::spawn(async move {
        let flusher = &task.0;
        loop {
            // a run that starts after the stop is the last flush alone: one that panics is not tried again
            let last = *stop.borrow();
            if guarded("usage flusher", flusher.run(&*waiter, stop.clone()))
                .await
                .is_some()
            {
                return;
            }
            flusher.recover();
            if last {
                return;
            }
            let interval = flusher.settings().interval;
            // a stop ends the pause at once, and the next run drains
            tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => {}
                () = pause("usage flusher", waiter.as_ref(), interval) => {}
            }
        }
    })
}

/// Marks the flusher stopped however its task ends.
struct FlusherTask(Arc<Flusher>);

impl Drop for FlusherTask {
    fn drop(&mut self) {
        self.0.stopped();
    }
}

/// Makes a panic one log line with its location and without its text, which may hold request or file content.
///
/// Until a logger is set, the hook that was there before tells the panic.
pub fn log_panics() {
    let before = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        if !tracing::dispatcher::has_been_set() {
            before(panic);
            return;
        }
        let location = panic
            .location()
            .map_or_else(String::new, ToString::to_string);
        tracing::error!(location = %location, "panic");
    }));
}

/// The first end of the start: when the watchdog and the failure of a store are both ready in one poll, the failure
/// wins, so the log names the store (the same error is returned either way).
///
/// # Errors
/// [`RunError::StartTimeout`] when either end comes.
pub async fn first_start_end(
    gate: impl std::future::Future<Output = Result<(), RunError>>,
    watchdog: impl std::future::Future<Output = Result<(), RunError>>,
) -> Result<(), RunError> {
    tokio::select! {
        biased;
        gated = gate => gated,
        checked = watchdog => checked,
    }
}

/// The OpenTelemetry parts that are on: none when no endpoint is set (Go `OtelService.Enabled`).
struct Telemetry {
    tracer: Option<SharedTracer>,
    otel: Option<Arc<OtelTracer>>,
    metrics: Option<RuntimeMetrics>,
    /// What runs, for `/info`.
    info: OpenTelemetryInfo,
}

impl Telemetry {
    /// Give the HTTP surface what `/info` says of OpenTelemetry, and export the counts that it keeps.
    fn attach(&self, settings: &mut Settings) {
        settings.open_telemetry = Some(Arc::new(self.info.clone()));
        if let Some(metrics) = &self.metrics {
            metrics.observe_events(Arc::clone(&settings.events));
        }
    }

    async fn start(bootstrap: &Bootstrap, version: &str, variables: &Variables) -> Self {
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
    async fn shutdown(mut self, bound: Duration) {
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

/// The start failure of a store that did not answer within `startTimeout`.
///
/// It resolves with the error only while no signal has arrived: after one the drain delay is kept and the end is clean,
/// as the watchdog treats the flag sources (a stop ends the wait, it is not a failed start). Without a failure it never
/// resolves.
///
/// # Errors
/// [`RunError::StartTimeout`] when a store did not answer and no signal arrived before.
pub async fn start_failure(
    failed: tokio::sync::oneshot::Receiver<StartFailed>,
    signal: watch::Receiver<bool>,
) -> Result<(), RunError> {
    if let Ok(failure) = failed.await
        && !*signal.borrow()
    {
        tracing::error!(connection = %failure.name, error = failure.class.word(), "connection did not connect: the start fails");
        return Err(RunError::ConnectionFailed(failure.text()));
    }
    std::future::pending::<Result<(), RunError>>().await
}

/// A random seed for the spread of the poll delays: the keys of a new `RandomState`, no clock needed.
fn seed() -> u64 {
    std::hash::BuildHasher::hash_one(&std::collections::hash_map::RandomState::new(), 0_u8)
}

/// The CA certificate of the collector, from `OTEL_EXPORTER_OTLP_CERTIFICATE` (a PEM file, as the Go exporter reads it).
async fn ca_pem(variables: &Variables) -> Result<Option<Vec<u8>>, &'static str> {
    let Some(path) = variables.get("OTEL_EXPORTER_OTLP_CERTIFICATE") else {
        return Ok(None);
    };
    tokio::fs::read(path)
        .await
        .map(Some)
        .map_err(|_| "OTEL_EXPORTER_OTLP_CERTIFICATE cannot be read")
}

/// The exporters that could be built, and the causes of those that could not, each with its signals.
struct Exporters {
    otel: Option<Arc<OtelTracer>>,
    metrics: Option<RuntimeMetrics>,
    failures: BTreeMap<String, Vec<&'static str>>,
}

impl Exporters {
    fn failed(&mut self, cause: String, signal: &'static str) {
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
            built.failures.insert(cause.to_owned(), on);
            return built;
        }
    };
    // the exporters hold a blocking HTTP client: it is built (and, on a failed build, dropped) off the runtime
    let handle = tokio::runtime::Handle::current();
    let joined = tokio::task::spawn_blocking(move || {
        if metrics_on {
            match RuntimeMetrics::otlp(&settings, &handle) {
                Ok(metrics) => built.metrics = Some(metrics),
                Err(error) => built.failed(error.to_string(), "metrics"),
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
                Err(error) => built.failed(error.to_string(), "traces"),
            }
        }
        built
    })
    .await;
    joined.unwrap_or_else(|_| Exporters {
        otel: None,
        metrics: None,
        failures: BTreeMap::from([("building the exporters did not finish".to_owned(), on)]),
    })
}
