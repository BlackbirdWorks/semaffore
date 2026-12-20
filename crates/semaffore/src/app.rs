//! The run of the relay: bootstrap, loader, poll loop, server, shutdown by signal.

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
use semaffore_eval::Clock;
use semaffore_http::server::{AppState, ops_router, router, serve};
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
    /// The listener failed.
    #[error("listener: {0}")]
    Listen(std::io::Error),
    /// The flag sources were not all read inside `startTimeout`.
    #[error("the flag sources were not read within the start timeout")]
    StartTimeout,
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
    let listener = TcpListener::bind(&parts.address)
        .await
        .map_err(RunError::Listen)?;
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
    let start_deadline = parts.start_timeout;
    // the start fails at `startTimeout` when the flag sources were not all read; after that this never resolves
    let watchdog = {
        let status = Arc::clone(&status);
        let mut signal_rx = signal_rx.clone();
        async move {
            let ready = async {
                while !matches!(status.readiness(), Readiness::Ready(_)) {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            };
            tokio::select! {
                () = ready => std::future::pending::<Result<(), RunError>>().await,
                () = tokio::time::sleep(start_deadline) => Err(RunError::StartTimeout),
                _ = signal_rx.changed() => std::future::pending::<Result<(), RunError>>().await,
            }
        }
    };
    let gate = start_failure(failed_rx, signal_rx);
    let both = serve_listeners(listener, ops_listener, state, drain_rx);
    let outcome = tokio::select! {
        result = both => result.map_err(RunError::Listen),
        ended = first_start_end(gate, watchdog) => ended,
    };
    let _ = stop.send(true);
    signal_task.abort();
    // a fresh timeout for the end of the poller, not the cancelled signal context
    let _ = tokio::time::timeout(parts.shutdown_timeout, poller).await;
    let _ = tokio::time::timeout(parts.shutdown_timeout, holder).await;
    if let Some(flusher) = flusher {
        // the last flush: the listener is down, so every answer is counted
        let _ = tokio::time::timeout(parts.shutdown_timeout, flusher).await;
    }
    outcome
}

/// Bind the ops listener when the bootstrap file defines one.
async fn bind_ops(address: Option<&str>) -> Result<Option<TcpListener>, RunError> {
    let Some(address) = address else {
        return Ok(None);
    };
    let bound = TcpListener::bind(address).await.map_err(RunError::Listen)?;
    tracing::info!(address = %address, "ops listening");
    Ok(Some(bound))
}

/// Serve the main listener and, when there is one, the ops listener; both drain on the one signal.
async fn serve_listeners(
    listener: TcpListener,
    ops_listener: Option<TcpListener>,
    state: AppState,
    drain: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let ops_server = ops_listener.map(|ops| {
        let mut drain = drain.clone();
        serve(ops, ops_router(state.clone()), async move {
            let _ = drain.wait_for(|done| *done).await;
        })
    });
    let mut drain = drain;
    let server = serve(listener, router(state), async move {
        let _ = drain.wait_for(|done| *done).await;
    });
    match ops_server {
        Some(ops) => {
            let (main, ops) = tokio::join!(server, ops);
            main.and(ops)
        }
        None => server.await,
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
