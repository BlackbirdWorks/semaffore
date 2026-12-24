//! SIGTERM and SIGINT: the drain delay, then the shutdown; a second signal ends both at once (semaphore `hardStop`).

use std::io;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use semaffore_core::guard::{guarded, guarded_call};
use semaffore_core::poll::Waiter;
use semaffore_core::source::BoxFuture;
use semaffore_core::state::Status;
use semaffore_stream::limiter::Limiter;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::app::drain_delay;

const TASK: &str = "signals";

/// The stop signals of the process, as the signal task hears them.
pub trait StopSignals: Send + 'static {
    /// Ends at the next stop signal.
    fn next(&mut self) -> BoxFuture<'_, ()>;
}

impl StopSignals for (tokio::signal::unix::Signal, tokio::signal::unix::Signal) {
    fn next(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            tokio::select! {
                _ = self.0.recv() => {}
                _ = self.1.recv() => {}
            }
        })
    }
}

/// What the first signal turns off and waits for.
pub struct Drain {
    /// Turns `/readyz` to shutting down.
    pub status: Arc<Status>,
    /// The open change streams, when streams are on.
    pub limiter: Option<Arc<Limiter>>,
    /// How long the listeners keep serving.
    pub delay: Duration,
    /// Waits the delay.
    pub waiter: Arc<dyn Waiter>,
}

/// What the signal task tells: the first signal, the end of the drain delay, and the second signal.
pub struct Signals {
    /// The task; it listens until it is aborted.
    pub task: JoinHandle<()>,
    /// True from the first signal.
    pub signalled: watch::Receiver<bool>,
    /// True once the drain delay ended.
    pub drained: watch::Receiver<bool>,
    /// True from the second signal.
    pub hard: watch::Receiver<bool>,
    /// When the drain delay ended: the clock of the shutdown timeout starts there.
    pub drained_at: Arc<OnceLock<tokio::time::Instant>>,
}

/// Run the signal task: on the first signal the probes turn to shutting down and the listeners keep serving for the
/// drain delay. A second signal ends the drain and the shutdown at once.
///
/// A panic in a step of the drain is logged and the task goes on with the next step: the shutdown still happens and a
/// later signal is still heard. Signals that could not be registered are never heard.
///
/// # Examples
///
/// ```no_run
/// use std::sync::Arc;
/// use std::time::Duration;
///
/// use semaffore::signals::{Drain, spawn_signals};
/// use semaffore_core::poll::TimerWaiter;
/// use semaffore_core::state::Status;
/// use tokio::signal::unix::{SignalKind, signal};
///
/// # fn run() {
/// let streams = signal(SignalKind::terminate())
///     .and_then(|term| signal(SignalKind::interrupt()).map(|interrupt| (term, interrupt)));
/// let signals = spawn_signals(
///     streams,
///     Drain {
///         status: Arc::new(Status::new()),
///         limiter: None,
///         delay: Duration::ZERO,
///         waiter: Arc::new(TimerWaiter),
///     },
/// );
/// # }
/// ```
pub fn spawn_signals<S: StopSignals>(signals: io::Result<S>, drain: Drain) -> Signals {
    let (signalled, signal_rx) = watch::channel(false);
    let (drained, drain_rx) = watch::channel(false);
    let (hard, hard_rx) = watch::channel(false);
    let drained_at = Arc::new(OnceLock::new());
    let stamp = Arc::clone(&drained_at);
    let task = tokio::spawn(async move {
        let Ok(mut signals) = signals else {
            std::future::pending::<()>().await;
            return;
        };
        let Drain {
            status,
            limiter,
            delay,
            waiter,
        } = drain;
        signals.next().await;
        let _ = guarded_call(TASK, || status.shutting_down());
        tracing::info!("shutdown: readiness off, /readyz answers 503");
        let _ = signalled.send(true);
        if !delay.is_zero() {
            tracing::info!("shutdown: draining, still serving");
        }
        // keep serving while the load balancer notices `/readyz`
        tokio::select! {
            _ = guarded(TASK, drain_delay(limiter.as_deref(), delay, waiter.as_ref())) => {}
            () = signals.next() => {
                tracing::warn!("shutdown: the drain delay was cut short by a second signal");
                let _ = hard.send(true);
            }
        }
        // the streams that are left end together, so that the listeners can (semaphore `closeStreams`)
        if let Some(limiter) = &limiter {
            let _ = guarded_call(TASK, || limiter.end_all());
        }
        let _ = stamp.set(tokio::time::Instant::now());
        let _ = drained.send(true);
        signals.next().await;
        let _ = hard.send(true);
    });
    Signals {
        task,
        signalled: signal_rx,
        drained: drain_rx,
        hard: hard_rx,
        drained_at,
    }
}
