//! The run of the relay: bootstrap, loader, poll loop, server, shutdown by signal.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::{
    logs,
    wire::{Parts, WireError, check_roots, from_bootstrap, offline_rules, with_cache},
};
use semaffore_config::{Bootstrap, ConfigError, Overrides};
use semaffore_core::{
    Awaited, Builds, CheckTally, Elapsed, ExporterStatus, Lookup, Monotonic, PassTrace, Registry,
    ReloadedPlaces, SegmentSetup, SharedTracer, Source, StartFailed, StartGate, Status, Stores,
    TimerWaiter, Waiter,
};
use semaffore_eval::Clock;
use semaffore_http::AppState;
use semaffore_http::Identity;
use semaffore_http::ListenLimits;
use semaffore_http::Settings;
use semaffore_http::VERSION;
use semaffore_loader::{BoundedCheck, Loader, LoaderConfig, Places, WAIT};
use semaffore_otel::Variables;
use semaffore_usage::Flusher;
use thiserror::Error;
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;

mod listeners;
mod shutdown;
mod tasks;
mod telemetry;

use listeners::{Listeners, bind_all, limits, serve_listeners};
pub use listeners::{join_listeners, listen_queue};
pub use shutdown::{
    Bounds, HARD_STOP_LOG_WAIT, Held, LogWait, RUNTIME_SHUTDOWN, TELEMETRY_BOUND, cut_by_hard_stop,
    drain_delay, end_run, last_lines_written, start_watchdog, stop_tasks, stopped_for, tell_bounds,
};
use shutdown::{Ended, OpenStreams, Shutdown, bounds_of, finish};
pub use tasks::spawn_flusher;
use tasks::{
    Pass, spawn_checkers, spawn_poller, spawn_reload, spawn_segment_work, spawn_signal,
    start_flushers,
};
use telemetry::{Return, Telemetry, count_drops, logging, report_state, report_to};
pub use telemetry::{log_filter, log_panics, under_panic_hook};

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
    /// The source of the stop signals was lost before a first signal, so the relay stopped by itself
    /// ([`stopped_for`]): the exit code is 1.
    ///
    /// ```
    /// let error = semaffore::app::RunError::SignalsLost;
    /// assert_eq!(error.report(), "shutdown: the source of stop signals was lost");
    /// ```
    #[error("shutdown: the source of stop signals was lost")]
    SignalsLost,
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
            | Self::SignalsLost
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
        parts
            .flushers
            .iter()
            .map(|one| -> Arc<dyn ExporterStatus> { Arc::<Flusher>::clone(one) })
            .collect(),
    );
    let registry = Registry::guarded(parts.admin_keys.clone(), Arc::clone(&status));
    // `startup: wait`: the probes answer 503 `waiting-for-connections` until every such store answered
    status.waiting_for_connections(!parts.waits.is_empty());
    status.bootstrapped();
    let registry = Arc::new(registry);
    report_state(telemetry, &registry, &status);
    (registry, status)
}

/// The intervals and start bound of the flag loader and its client-requested checks.
#[derive(Clone, Copy)]
struct LoaderBounds {
    poll_interval: Duration,
    config_sync_interval: Duration,
    start_timeout: Duration,
}

/// The loader of the flag sources, with the gate of the checks that clients ask for.
fn make_loader(
    (config, sources, segments): (
        LoaderConfig,
        BTreeMap<String, Arc<dyn Source>>,
        SegmentSetup,
    ),
    bounds: LoaderBounds,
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
        .with_read_bound(Arc::new(TimerWaiter), bounds.poll_interval)
        .with_start_timeout(bounds.start_timeout)
        .with_reload(changes);
    let (places, clock) = timed_places(loader.places(), bounds.config_sync_interval);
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
/// The entry point of an application that embeds the relay: it keeps its own allocator and takes nothing back. The
/// relay program uses [`run_announcing`].
///
/// The signal context runs the server, and a fresh timeout bounds the shutdown. A second signal during the shutdown
/// stops the relay at once. SIGHUP reads the bootstrap file again.
///
/// It waits about a second at most for the queued log lines, off the runtime thread, however the run ends: a reader of
/// standard error that takes nothing does not hold it. A caller that needs every line written runs [`run_announcing`]
/// and calls [`logs::Output::write_out`] on [`Program::log`].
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
    // every later line of the caller goes to standard error itself. Declared after `program`, so a future that is
    // dropped drops it first
    let returned = Arc::new(AtomicBool::new(false));
    let return_log = Return(Arc::clone(&returned));
    let result = Box::pin(run_logged(
        (&mut program, returned),
        config,
        overrides,
        variables,
        var,
    ))
    .await;
    // first the later lines of the caller go to standard error, then the queued ones are waited for
    drop(return_log);
    if let Some(log) = program.log.take() {
        // the bounded wait of a drop, however the run ended: nothing listens for a signal that could end a longer one
        let _ = tokio::task::spawn_blocking(move || drop(log)).await;
    }
    result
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
///     ..semaffore::app::Program::default()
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
    /// The writer of the log, once the relay set the log up. Keep it until nothing logs any more, then call
    /// [`logs::Output::write_out`]: a plain drop waits about a second at most for the queued lines.
    pub log: Option<logs::Output>,
    /// A second SIGTERM or SIGINT arrived during the run, at whatever stage of the shutdown, whether or not the run
    /// ends in [`RunError::HardStop`]: whoever sent it asked for the end at once, so nothing should be waited for long.
    pub second_signal: bool,
    /// Called once, when the servers are down and the run still listens for signals: what it registers hears every
    /// signal that the run no longer will. Not called when the run fails before it serves.
    pub stopping: Option<Box<dyn FnOnce() + Send>>,
    /// The bound of the stop of OpenTelemetry, the last stage of a run that served; none for [`TELEMETRY_BOUND`]. The
    /// other bounds of a stop, the watchdog among them, do not move with it.
    ///
    /// ```
    /// assert!(semaffore::app::Program::default().telemetry_bound.is_none());
    /// ```
    pub telemetry_bound: Option<Duration>,
}

/// The bootstrap file, read and checked, with the log set up from it, and the signal that reloads it.
async fn read_bootstrap(
    config: &Path,
    overrides: &Overrides,
    (returned, program): (Arc<AtomicBool>, &mut Program),
) -> Result<(Bootstrap, io::Result<Signal>), RunError> {
    let text = tokio::fs::read_to_string(config).await?;
    let bootstrap = Bootstrap::from_yaml_with(&text, overrides)?;
    logging(&bootstrap, returned, program);
    crate::unapplied::warn(&bootstrap.ignored, config);
    // registered before the relay serves, so a SIGHUP that comes early reloads and does not end the process
    let hangup = signal(SignalKind::hangup());
    offline_rules(&bootstrap).await?;
    // semaphore builds every file store at the start and refuses a root that is not a directory
    check_roots(&bootstrap).await?;
    Ok((bootstrap, hangup))
}

/// What the end of the run waits for of the change streams.
fn waited_at_the_end(settings: &Settings) -> Option<OpenStreams> {
    let sockets = settings.ws.as_ref().map(|ws| Arc::clone(&ws.broadcaster));
    settings.streams.clone().map(|limiter| (limiter, sockets))
}

/// The run of [`run_with`] and [`run_announcing`].
async fn run_logged(
    (program, returned): (&mut Program, Arc<AtomicBool>),
    config: &Path,
    overrides: &Overrides,
    variables: &Variables,
    var: Arc<Lookup>,
) -> Result<(), RunError> {
    let (bootstrap, hangup) = read_bootstrap(config, overrides, (returned, program)).await?;
    let (telemetry, parts, hub) = wired(&bootstrap, variables, var.as_ref()).await?;
    report_to(&telemetry, &parts, hub.as_ref());
    tell_bounds(bounds_of(&parts));
    let ((registry, status), held) = (shared_state(&parts, &telemetry), held_stores(&parts));
    count_drops(&status, program);
    let ((connections, members), bounds) = (segment_followers(&parts), loader_bounds(&parts));
    let (loader, places, clock, sources) = make_loader(
        (parts.loader, parts.sources, parts.segment_setup),
        bounds,
        (&registry, &status),
        (telemetry.tracer.as_ref(), &parts.pass_trace),
    );
    let loader = bounded(loader, parts.max_objects, &parts.refused_span_headers)
        .with_declared_connections(parts.declared_connections)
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
    let stop = CancellationToken::new();
    // a run that is dropped stops its tasks too
    let _stop_on_drop = stop.clone().drop_guard();
    let traced = (telemetry.tracer.as_ref(), &parts.pass_trace);
    let streams = crate::streaming::start(hub, members, &registry, traced.0, &stop);
    let (watchers, holder) = spawn_segment_work((connections, &registry), &stop, traced);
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
    let checks_end = own_config_checks(&mut settings, check, &telemetry, stop.clone());
    let poller = spawn_poller(
        Pass {
            gate: start_gate,
            loader: with_cache(loader, parts.cache_dir),
            poll: parts.poll,
            places,
        },
        stop.clone(),
        failed_tx,
    );
    let mut checkers = spawn_checkers(parts.checks, &parts.exporter_connections, &stop, &tally);
    checkers.extend(streams.into_iter().chain([checks_end]));
    // moved, not borrowed: the sink and its store connection end with the flush task, before the telemetry stage
    let flushers = start_flushers(parts.flushers, &stop);
    let (state, builds) = app_state(registry, &status, settings);
    let signals = spawn_signal(&state, parts.drain_delay);
    let to = (sources, &stop, &signals, &state);
    let reload_task = spawn_reload(hangup, (config, overrides, bootstrap, var), to);
    let watchdog = start_watchdog(
        Arc::clone(&status),
        signals.signalled.clone(),
        parts.start_timeout,
        &TimerWaiter,
    );
    let gate = start_failure(failed_rx, signals.signalled);
    let open_streams = waited_at_the_end(&state.settings);
    let outcome = tokio::select! {
        result = serve_listeners(listeners, state, signals.drained, &telemetry) => result,
        ended = first_start_end(gate, watchdog) => ended,
        () = signals.hard.cancelled() => Err(RunError::HardStop),
    };
    stop.cancel();
    reload_task.abort();
    let ended = Ended {
        poller,
        holder,
        watchers,
        checkers,
        flushers,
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
            streams: open_streams,
            program,
        },
        (signals.hard.clone(), signals.lost),
        signals.task,
    )
    .await
}

const fn loader_bounds(parts: &Parts) -> LoaderBounds {
    LoaderBounds {
        poll_interval: parts.poll.interval,
        config_sync_interval: parts.config_sync_interval,
        start_timeout: parts.start_timeout,
    }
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
    limits: (ListenLimits, ListenLimits),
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

/// The names of the segment connections, and what follows the members that their loads install.
fn segment_followers(parts: &Parts) -> (Vec<String>, crate::streaming::Members) {
    let setup = &parts.segment_setup;
    let members = crate::streaming::Members {
        in_process: parts.settings.in_process.clone(),
        connections: setup.states.clone(),
    };
    (setup.stores.keys().cloned().collect(), members)
}

/// The stores with a start-up check: the shutdown closes the tasks they own.
fn held_stores(parts: &Parts) -> Held {
    let stores = parts
        .waits
        .iter()
        .chain(&parts.checks)
        .map(|(_, store)| Arc::clone(store))
        .collect();
    Held {
        stores,
        lookups: parts.segment_setup.states.clone(),
    }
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
    stopped: CancellationToken,
) -> JoinHandle<()> {
    let checks = config_check(check, telemetry);
    telemetry.report_config_checks(&checks);
    settings.config_check = Some(Arc::<BoundedCheck>::clone(&checks));
    tokio::spawn(async move {
        stopped.cancelled().await;
        checks.stop().await;
    })
}

/// The gate of the start and the count of every checked connection (the ones that wait and the ones that do not).
fn start_gate(
    waits: Vec<(String, Arc<dyn Awaited>)>,
    checks: usize,
    limit: Duration,
    status: Arc<Status>,
) -> (StartGate, Arc<CheckTally>) {
    let tally = Arc::new(CheckTally::new(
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

/// The first end of the start: when the watchdog and the failure of a store are both ready in one poll, the failure
/// wins, so the log names the store (the same error is returned either way).
///
/// # Errors
/// [`RunError::StartTimeout`] when either end comes.
pub async fn first_start_end(
    gate: impl Future<Output = Result<(), RunError>>,
    watchdog: impl Future<Output = Result<(), RunError>>,
) -> Result<(), RunError> {
    tokio::select! {
        biased;
        gated = gate => gated,
        checked = watchdog => checked,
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
    signal: CancellationToken,
) -> Result<(), RunError> {
    if let Ok(failure) = failed.await
        && !signal.is_cancelled()
    {
        tracing::error!(connection = %failure.name, error = failure.class.word(), "connection did not connect: the start fails");
        return Err(RunError::ConnectionFailed(failure.text()));
    }
    std::future::pending::<Result<(), RunError>>().await
}
