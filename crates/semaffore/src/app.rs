//! The run of the relay: bootstrap, loader, poll loop, server, shutdown by signal.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::wire::{WireError, from_bootstrap};
use semaffore_config::{Bootstrap, ConfigError, LogFormat, LogLevel};
use semaffore_core::flush::Flusher;
use semaffore_core::loader::Loader;
use semaffore_core::poll::{
    Spread, StartGate, TimerWaiter, Waiter, run_after_connections, run_holder,
};
use semaffore_core::state::{Readiness, Registry, Status};
use semaffore_core::trace::SharedTracer;
use semaffore_eval::Clock;
use semaffore_http::server::{AppState, ops_router, router, serve};
use semaffore_http::traced::Traced;
use semaffore_otel::{OtelTracer, RuntimeMetrics, Settings as OtelSettings};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Why the relay stopped with an error.
#[derive(Debug, Error)]
pub enum RunError {
    /// The bootstrap file could not be read.
    #[error("reading the bootstrap file: {0}")]
    Read(#[from] std::io::Error),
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
        source: std::io::Error,
    },
    /// The flag sources were not all read inside `startTimeout`.
    #[error("the flag sources were not read within the start timeout")]
    StartTimeout,
}

impl RunError {
    /// The text for the operator on stderr. A YAML error is shown by its position only: serde quotes the offending
    /// value, which could be a secret. Every other error names the key path and holds no value.
    #[must_use]
    pub fn report(&self) -> String {
        match self {
            Self::Config(ConfigError::Yaml(error)) => error.location().map_or_else(
                || "bootstrap file: not valid YAML or does not fit the model".to_owned(),
                |at| {
                    format!(
                        "bootstrap file: yaml: not valid at line {} column {} (the value is not shown)",
                        at.line(),
                        at.column()
                    )
                },
            ),
            other => other.to_string(),
        }
    }
}

struct WallClock;

impl Clock for WallClock {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::now()
    }
}

fn logging(bootstrap: &Bootstrap) {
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
    let builder = tracing_subscriber::fmt().with_max_level(level);
    // a logger is set once; a second set (tests) is not an error
    let _ = match bootstrap
        .observability
        .logging
        .and_then(|l| l.format)
        .unwrap_or(LogFormat::Json)
    {
        LogFormat::Json => builder.json().try_init(),
        LogFormat::Text => builder.try_init(),
    };
}

/// Run until SIGTERM or SIGINT: the signal context runs the server, and a fresh timeout bounds the shutdown.
///
/// # Errors
/// [`RunError`] for a bootstrap file that cannot be used, a listener that fails, or a start that times out.
pub async fn run(config: &Path) -> Result<(), RunError> {
    let text = tokio::fs::read_to_string(config).await?;
    let bootstrap = Bootstrap::from_yaml(&text)?;
    logging(&bootstrap);
    let parts = from_bootstrap(&bootstrap).await?;
    let telemetry = Telemetry::start(&bootstrap, &parts.settings.version).await?;
    if let Some(flusher) = &parts.flusher
        && let Some(tracer) = &telemetry.tracer
    {
        flusher.set_tracer(Arc::clone(tracer));
    }
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    // `startup: wait`: the probes answer 503 `waiting-for-connections` until every such store answered
    status.waiting_for_connections(!parts.waits.is_empty());
    let loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(parts.segment_setup);
    let loader = match &telemetry.tracer {
        Some(tracer) => loader.with_tracer(Arc::clone(tracer)),
        None => loader,
    };
    let listener = bind("main", &parts.address).await?;
    tracing::info!(address = %parts.address, "listening");
    let ops_listener = bind_ops(parts.ops_address.as_deref()).await?;
    let (stop, stopped) = watch::channel(false);
    let holder_registry = Arc::clone(&registry);
    let holder_stop = stopped.clone();
    let holder = tokio::spawn(async move {
        run_holder(holder_registry, &TimerWaiter, holder_stop).await;
    });
    // `startup: wait`: the passes run while the wait lasts and `/readyz` needs both; a store that does not answer fails
    // the start
    let (failed_tx, failed_rx) = tokio::sync::oneshot::channel::<String>();
    let start_gate = StartGate {
        waits: parts.waits,
        limit: parts.start_timeout,
        status: Arc::clone(&status),
    };
    let poller = tokio::spawn(async move {
        let started = run_after_connections(
            start_gate,
            loader,
            parts.poll,
            &TimerWaiter,
            Spread::new(seed()),
            stopped,
        )
        .await;
        if let Err(name) = started {
            let _ = failed_tx.send(name);
        }
    });
    let flusher = parts
        .flusher
        .map(|flusher| spawn_flusher(flusher, Arc::new(TimerWaiter), stop.subscribe()));
    let state = AppState {
        registry,
        status: Arc::clone(&status),
        clock: Arc::new(WallClock),
        settings: Arc::new(parts.settings),
    };
    let (signalled, signal_rx) = watch::channel(false);
    let (drained, drain_rx) = watch::channel(false);
    let status_for_signal = Arc::clone(&status);
    let drain_delay = parts.drain_delay;
    let signal_task = tokio::spawn(async move {
        wait_for_signal().await;
        status_for_signal.shutting_down();
        let _ = signalled.send(true);
        // keep serving while the load balancer notices `/readyz`
        tokio::time::sleep(drain_delay).await;
        let _ = drained.send(true);
    });
    let watchdog = start_watchdog(Arc::clone(&status), signal_rx.clone(), parts.start_timeout);
    let gate = start_failure(failed_rx, signal_rx);
    let both = serve_listeners(
        Listeners {
            main: (listener, parts.address.clone()),
            ops: ops_listener.zip(parts.ops_address.clone()),
        },
        state,
        drain_rx,
        telemetry.tracer.clone(),
    );
    let outcome = tokio::select! {
        result = both => result,
        ended = first_start_end(gate, watchdog) => ended,
    };
    let _ = stop.send(true);
    signal_task.abort();
    let shutdown_timeout = parts.shutdown_timeout;
    // a fresh timeout for the end of the poller, not the cancelled signal context
    let _ = tokio::time::timeout(parts.shutdown_timeout, poller).await;
    let _ = tokio::time::timeout(parts.shutdown_timeout, holder).await;
    if let Some(flusher) = flusher {
        // the last flush: the listener is down, so every answer is counted
        let _ = tokio::time::timeout(parts.shutdown_timeout, flusher).await;
    }
    // the listeners drained and the flusher ended: the last spans go out on a fresh bound, off the runtime
    telemetry.shutdown(shutdown_timeout).await;
    outcome
}

/// The start fails at `startTimeout` when the flag sources were not all read; after that this never resolves.
async fn start_watchdog(
    status: Arc<Status>,
    mut signal_rx: watch::Receiver<bool>,
    deadline: Duration,
) -> Result<(), RunError> {
    let ready = async {
        while !matches!(status.readiness(), Readiness::Ready(_)) {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    tokio::select! {
        () = ready => std::future::pending::<Result<(), RunError>>().await,
        () = tokio::time::sleep(deadline) => Err(RunError::StartTimeout),
        _ = signal_rx.changed() => std::future::pending::<Result<(), RunError>>().await,
    }
}

/// Bind a listener; the error names the role and the address.
async fn bind(role: &'static str, address: &str) -> Result<TcpListener, RunError> {
    TcpListener::bind(address)
        .await
        .map_err(|source| RunError::Listen {
            role,
            address: address.to_owned(),
            source,
        })
}

/// Bind the ops listener when the bootstrap file defines one.
async fn bind_ops(address: Option<&str>) -> Result<Option<TcpListener>, RunError> {
    let Some(address) = address else {
        return Ok(None);
    };
    let bound = bind("ops", address).await?;
    tracing::info!(address = %address, "ops listening");
    Ok(Some(bound))
}

/// The bound listeners with their addresses, for the error text.
struct Listeners {
    main: (TcpListener, String),
    ops: Option<(TcpListener, String)>,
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
    let (main_listener, main_address) = listeners.main;
    let server = Box::pin(async {
        // no tracer: the bare service is served, with no wrapper and no span
        let result = match tracer {
            Some(tracer) => {
                serve(
                    main_listener,
                    Traced::new(router(state.clone()), tracer),
                    stop_on(drain.clone(), halted.clone()),
                )
                .await
            }
            None => {
                serve(
                    main_listener,
                    router(state.clone()),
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
    let Some((ops_listener, ops_address)) = listeners.ops else {
        return server.await;
    };
    let ops = Box::pin(async {
        serve(
            ops_listener,
            ops_router(state.clone()),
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
/// A panic inside it is logged once, when it happens, and ends only usage writing; the relay keeps serving. The handle ends when the flusher has ended.
pub fn spawn_flusher(
    flusher: Arc<Flusher>,
    waiter: Arc<dyn Waiter>,
    stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let task = tokio::spawn(async move { flusher.run(&*waiter, stop).await });
    tokio::spawn(async move {
        if let Err(ended) = task.await
            && ended.is_panic()
        {
            tracing::error!("the usage flusher panicked: usage counts are no longer written");
        }
    })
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
}

impl Telemetry {
    async fn start(bootstrap: &Bootstrap, version: &str) -> Result<Self, WireError> {
        let tracing = bootstrap.observability.tracing.as_ref();
        let traces_on = semaffore_otel::enabled(tracing);
        let metrics_on = semaffore_otel::metrics_enabled(tracing);
        if !traces_on && !metrics_on {
            return Ok(Self {
                tracer: None,
                otel: None,
                metrics: None,
            });
        }
        let mut settings = OtelSettings::from_bootstrap(tracing, version);
        settings.ca_pem = ca_pem().await?;
        let otel = if traces_on {
            Some(Arc::new(
                OtelTracer::otlp(&settings)
                    .map_err(|error| WireError::Telemetry(error.to_string()))?,
            ))
        } else {
            None
        };
        let metrics = if metrics_on {
            Some(
                RuntimeMetrics::otlp(&settings, &tokio::runtime::Handle::current())
                    .map_err(|error| WireError::Telemetry(error.to_string()))?,
            )
        } else {
            None
        };
        let tracer: Option<SharedTracer> = otel.clone().map(|otel| {
            let shared: SharedTracer = otel;
            shared
        });
        Ok(Self {
            tracer,
            otel,
            metrics,
        })
    }

    /// Flush and stop the exporters within `bound`; the SDK blocks, so it runs off the runtime.
    async fn shutdown(self, bound: Duration) {
        let Self { otel, metrics, .. } = self;
        let ended = tokio::task::spawn_blocking(move || {
            // one bound for both: the metrics get the time the traces left
            let started = std::time::Instant::now();
            let traces = otel.map(|otel| otel.shutdown(bound));
            let measures =
                metrics.map(|metrics| metrics.shutdown(bound.saturating_sub(started.elapsed())));
            (traces, measures)
        })
        .await;
        if let Ok((traces, measures)) = ended {
            if let Some(Err(error)) = traces {
                tracing::warn!(error = %error, "the last spans were not all exported");
            }
            if let Some(Err(error)) = measures {
                tracing::warn!(error = %error, "the last runtime metrics were not all exported");
            }
        }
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
    failed: tokio::sync::oneshot::Receiver<String>,
    signal: watch::Receiver<bool>,
) -> Result<(), RunError> {
    if let Ok(name) = failed.await
        && !*signal.borrow()
    {
        tracing::error!(connection = %name, "segment store did not answer within startTimeout");
        return Err(RunError::StartTimeout);
    }
    std::future::pending::<Result<(), RunError>>().await
}

fn seed() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(1, |d| {
            u64::try_from(d.as_nanos() & u128::from(u64::MAX)).unwrap_or(1)
        })
}

async fn wait_for_signal() {
    let (Ok(mut term), Ok(mut int)) = (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) else {
        std::future::pending::<()>().await;
        return;
    };
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
}

/// The CA certificate of the collector, from `OTEL_EXPORTER_OTLP_CERTIFICATE` (a PEM file, as the Go exporter reads it).
async fn ca_pem() -> Result<Option<Vec<u8>>, WireError> {
    let Some(path) = std::env::var_os("OTEL_EXPORTER_OTLP_CERTIFICATE").filter(|p| !p.is_empty())
    else {
        return Ok(None);
    };
    tokio::fs::read(path).await.map(Some).map_err(|_| {
        WireError::Telemetry("OTEL_EXPORTER_OTLP_CERTIFICATE cannot be read".to_owned())
    })
}
