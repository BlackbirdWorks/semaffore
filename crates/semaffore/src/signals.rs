//! SIGTERM and SIGINT: the drain delay, then the shutdown; a second signal ends both at once (semaphore `hardStop`).

use std::io;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use semaffore_core::{BoxFuture, Status, Waiter, guarded, guarded_call};
use semaffore_stream::limiter::Limiter;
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
    /// Cancelled at the first signal, or when the signal task is gone.
    pub signalled: CancellationToken,
    /// Cancelled once the drain delay ended, or when the signal task is gone.
    pub drained: CancellationToken,
    /// True from the second signal.
    pub hard: CancellationToken,
    /// Cancelled when the source of signals panicked before the first one: the relay stops as for a signal and the run
    /// fails, see [`crate::app::stopped_for`].
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use semaffore::signals::{Drain, StopSignals, spawn_signals};
    /// use semaffore_core::{BoxFuture, Status, TimerWaiter};
    ///
    /// struct Broken;
    ///
    /// impl StopSignals for Broken {
    ///     fn next(&mut self) -> BoxFuture<'_, ()> {
    ///         Box::pin(async { panic!("the source of signals is gone") })
    ///     }
    /// }
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// let drain = Drain {
    ///     status: Arc::new(Status::new()),
    ///     limiter: None,
    ///     delay: Duration::ZERO,
    ///     waiter: Arc::new(TimerWaiter),
    /// };
    /// let signals = spawn_signals(Ok(Broken), drain);
    /// // the shutdown starts as for a signal, and `lost` says why
    /// signals.signalled.cancelled().await;
    /// assert!(signals.lost.is_cancelled());
    /// signals.task.abort();
    /// # });
    /// ```
    pub lost: CancellationToken,
    /// When the drain delay ended: the clock of the shutdown timeout starts there.
    pub drained_at: Arc<OnceLock<tokio::time::Instant>>,
}

/// Run the signal task: on the first signal the probes turn to shutting down and the listeners keep serving for the
/// drain delay. A second signal ends the drain and the shutdown at once.
///
/// A panic in a step of the drain is logged and the task goes on with the next step: the shutdown still happens and a
/// later signal is still heard. A source that panics is logged and not asked again; before the first signal that
/// starts the same shutdown and cancels [`Signals::lost`]. After the first signal the shutdown is already under way and
/// each of its stages has a time limit, so the result is not changed: a `warn` line says that a second signal can no
/// longer be heard, and so none can cut the shutdown short. Signals that could not be registered are never heard.
///
/// # Examples
///
/// ```no_run
/// use std::sync::Arc;
/// use std::time::Duration;
///
/// use semaffore::signals::{Drain, spawn_signals};
/// use semaffore_core::TimerWaiter;
/// use semaffore_core::Status;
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
    let signalled = CancellationToken::new();
    let drained = CancellationToken::new();
    let hard = CancellationToken::new();
    let lost = CancellationToken::new();
    let (signal_rx, drain_rx, hard_rx) = (signalled.clone(), drained.clone(), hard.clone());
    let (lost_rx, lost) = (lost.clone(), lost);
    // a task that is gone can hear no signal: the relay stops then. `hard` is left as it is, it says that a second
    // signal came
    let on_end = (signalled.clone().drop_guard(), drained.clone().drop_guard());
    let drained_at = Arc::new(OnceLock::new());
    let stamp = Arc::clone(&drained_at);
    let task = tokio::spawn(async move {
        let _on_end = on_end;
        let Ok(signals) = signals else {
            std::future::pending::<()>().await;
            return;
        };
        let Drain {
            status,
            limiter,
            delay,
            waiter,
        } = drain;
        let mut source = Some(signals);
        first_of(&mut source, &lost).await;
        let _ = guarded_call(TASK, || status.shutting_down());
        tracing::info!("shutdown: readiness off, /readyz answers 503");
        signalled.cancel();
        if !delay.is_zero() {
            tracing::info!("shutdown: draining, still serving");
        }
        // keep serving while the load balancer notices `/readyz`
        tokio::select! {
            _ = guarded(TASK, drain_delay(limiter.as_deref(), delay, waiter.as_ref())) => {}
            () = next_of(&mut source) => {
                tracing::warn!("shutdown: the drain delay was cut short by a second signal");
                hard.cancel();
            }
        }
        // the streams that are left end together, so that the listeners can (semaphore `closeStreams`)
        if let Some(limiter) = &limiter {
            let _ = guarded_call(TASK, || limiter.end_all());
        }
        let _ = stamp.set(tokio::time::Instant::now());
        drained.cancel();
        next_of(&mut source).await;
        hard.cancel();
    });
    Signals {
        task,
        signalled: signal_rx,
        drained: drain_rx,
        hard: hard_rx,
        lost: lost_rx,
        drained_at,
    }
}

/// The first stop signal; a source that panics instead is `lost`, which ends the wait too.
async fn first_of<S: StopSignals>(source: &mut Option<S>, lost: &CancellationToken) {
    let Some(signals) = source else {
        return;
    };
    if guarded(TASK, signals.next()).await.is_some() {
        return;
    }
    *source = None;
    tracing::error!("shutdown: the stop signals can no longer be heard, the relay stops");
    lost.cancel();
}

/// The stop signal after the first; never for a source that panicked, which is dropped and not asked again.
async fn next_of<S: StopSignals>(source: &mut Option<S>) {
    if let Some(signals) = source {
        if guarded(TASK, signals.next()).await.is_some() {
            return;
        }
        *source = None;
        tracing::warn!("shutdown: a second signal can no longer be heard, the stop goes on");
    }
    std::future::pending::<()>().await;
}
