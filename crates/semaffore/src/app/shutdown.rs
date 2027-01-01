//! Shutdown: the bounds, the join of the tasks and the hard stop.

use crate::signals::StopSignals;
use semaffore_core::{Awaited, Builds, ConnStates, START_CUT, Status, Waiter};
use semaffore_http::Broadcaster;
use semaffore_http::VERSION;
use semaffore_stream::limiter::Limiter;
use semaffore_usage::Flusher;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::task::{JoinError, JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

use super::{RunError, tasks::Flushing, telemetry::Telemetry};
use crate::wire::Parts;

/// The bounds in force, as the start line names them.
pub(super) fn bounds_of(parts: &Parts) -> Bounds {
    Bounds {
        start_timeout: parts.start_timeout,
        drain_delay: parts.drain_delay,
        shutdown_timeout: parts.shutdown_timeout,
        drain_timeout: parts
            .flushers
            .iter()
            .map(|flusher| flusher.drain_timeout())
            .max()
            .unwrap_or_default(),
    }
}

/// The cap on change streams, and the clients of the WebSocket stream when it is on.
pub(super) type OpenStreams = (Arc<Limiter>, Option<Arc<Broadcaster>>);

/// What the end of the run waits for.
pub(super) struct Shutdown<'a> {
    pub(super) ended: Ended,
    pub(super) telemetry: Telemetry,
    pub(super) bound: Duration,
    pub(super) drained_at: Arc<OnceLock<tokio::time::Instant>>,
    /// The change streams, when streams are on.
    pub(super) streams: Option<OpenStreams>,
    /// Set when a second signal arrived, also one that only cut the last stage and left the outcome of the run.
    pub(super) second_signal: &'a mut bool,
    /// [`super::Program::stopping`].
    pub(super) stopping: Option<Box<dyn FnOnce() + Send>>,
    /// The bound of the last stage, where the caller set one.
    pub(super) telemetry_bound: Option<Duration>,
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

/// How long the last lines have after a signal.
///
/// ```
/// assert_eq!(semaffore::app::HARD_STOP_LOG_WAIT, std::time::Duration::from_secs(1));
/// ```
pub const HARD_STOP_LOG_WAIT: Duration = Duration::from_secs(1);

/// Whether the last lines have a bound from the start of their wait.
///
/// Only [`super::Program::log_wait`] makes one, so no plain `bool` can be passed for it. The type holds no more than that:
/// [`super::Program`] is public, so review holds that the binary passes the wait of its own run and sets no bound of its
/// own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogWait {
    hard_stop: bool,
}

impl super::Program {
    /// The wait for the last lines of this run: bounded from its start when a second signal ended the run.
    ///
    /// ```
    /// let cut = semaffore::app::Program {
    ///     second_signal: true,
    ///     ..Default::default()
    /// };
    /// assert_ne!(cut.log_wait(), semaffore::app::Program::default().log_wait());
    /// ```
    #[must_use]
    pub const fn log_wait(&self) -> LogWait {
        LogWait {
            hard_stop: self.second_signal,
        }
    }
}

/// Wait for `written`, the writes of the last lines, and say whether they ended well.
///
/// They have all the time the reader takes, as in semaphore, which writes each line before it goes on. After a hard
/// stop (`wait`), or a signal of `stops`, they have [`HARD_STOP_LOG_WAIT`] more on `waiter`, so that a reader that takes
/// nothing does not leave a process that only SIGKILL ends.
///
/// ```
/// use semaffore::app::{Program, last_lines_written};
/// use semaffore::signals::StopSignals;
/// use semaffore_core::TimerWaiter;
/// use tokio::signal::unix::Signal;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # runtime.block_on(async {
/// let no_stops: Option<(Signal, Signal)> = None;
/// let wait = Program::default().log_wait();
/// assert!(last_lines_written(wait, no_stops, &TimerWaiter, async { true }).await);
/// # });
/// ```
pub async fn last_lines_written(
    wait: LogWait,
    stops: Option<impl StopSignals>,
    waiter: &dyn Waiter,
    written: impl Future<Output = bool>,
) -> bool {
    let stop = async {
        match stops {
            _ if wait.hard_stop => {}
            Some(mut stops) => stops.next().await,
            None => std::future::pending().await,
        }
    };
    let mut written = std::pin::pin!(written);
    tokio::select! {
        ended = &mut written => return ended,
        () = stop => {}
    }
    tokio::select! {
        biased;
        ended = &mut written => ended,
        () = waiter.wait(HARD_STOP_LOG_WAIT) => false,
    }
}

/// The end of the run, stage by stage as semaphore `Shutdown`: the servers are down; the usage exporter drains in a
/// window of its own; the other tasks are joined within what the timeout had left when the servers stopped (the window
/// takes none of it); OpenTelemetry stops last.
pub(super) async fn finish(
    outcome: Result<(), RunError>,
    shutdown: Shutdown<'_>,
    (hard, lost): (CancellationToken, CancellationToken),
    signal_task: JoinHandle<()>,
) -> Result<(), RunError> {
    let Shutdown {
        ended,
        telemetry,
        bound,
        drained_at,
        streams,
        second_signal,
        stopping,
        telemetry_bound,
    } = shutdown;
    // before the signal task stops, so that no signal falls between it and what the program registers here
    if let Some(stopping) = stopping {
        stopping();
    }
    // a run that ends with no drain, a failed start for one, has its streams still to end
    let stopped_at = *drained_at.get_or_init(|| {
        if let Some((limiter, _)) = &streams {
            limiter.end_all();
        }
        tokio::time::Instant::now()
    });
    // an upgraded WebSocket is no longer a connection of its listener: its close frame is waited for here
    if let Some((limiter, sockets)) = &streams {
        let left = bound.saturating_sub(stopped_at.elapsed());
        streams_closed(limiter, sockets.as_deref(), left, hard.clone()).await;
    }
    // what the servers left of the timeout: the drain delay is not part of it
    let remaining = bound.saturating_sub(stopped_at.elapsed());
    let watching = hard.clone();
    let result = end_run(
        outcome,
        ended.stop(remaining),
        |bound| telemetry.shutdown(telemetry_bound.unwrap_or(bound)),
        hard,
        signal_task,
    )
    .await;
    *second_signal = watching.is_cancelled();
    stopped_for(result, &lost)
}

/// Waits for the open change streams to end, and for the WebSocket clients to have had the time to read their close
/// frames, no longer than `left` and not past a second signal.
async fn streams_closed(
    streams: &Limiter,
    sockets: Option<&Broadcaster>,
    left: Duration,
    hard: CancellationToken,
) {
    let second_signal = async {
        hard.cancelled().await;
    };
    let ended = async {
        streams.all_closed().await;
        if let Some(sockets) = sockets {
            sockets.connections_ended().await;
        }
    };
    tokio::select! {
        closed = tokio::time::timeout(left, ended) => {
            if closed.is_err() {
                tracing::warn!(open = streams.open(), "shutdown: change streams still open at the timeout");
            }
        }
        () = second_signal => {}
    }
}

/// The stages after the servers: `tasks` stops the exporter and the loops and says whether every loop ended by itself;
/// `telemetry` stops OpenTelemetry within the bound it is given ([`TELEMETRY_BOUND`]).
///
/// The second signal ends either stage at once, and the run is then a hard stop whatever it found left to cut (Go
/// `errStoppedByRequest`).
///
/// ```
/// use std::time::Duration;
///
/// use semaffore::app::end_run;
/// use tokio_util::sync::CancellationToken;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # runtime.block_on(async {
/// let hard = CancellationToken::new();
/// let signal_task = tokio::spawn(async {});
/// let ended = end_run(
///     Ok(()),
///     async { true },
///     |_bound: Duration| async {},
///     hard,
///     signal_task,
/// )
/// .await;
/// assert!(ended.is_ok());
/// # });
/// ```
///
/// # Errors
/// [`RunError::HardStop`] when the second signal came before the last stage ended, [`RunError::TasksNotStopped`] when a loop
/// outlived its bound, else `outcome`.
pub async fn end_run<T: Future<Output = ()>>(
    outcome: Result<(), RunError>,
    tasks: impl Future<Output = bool>,
    telemetry: impl FnOnce(Duration) -> T,
    hard: CancellationToken,
    signal_task: JoinHandle<()>,
) -> Result<(), RunError> {
    if outcome.is_ok() {
        tracing::info!("shutdown: API server stopped");
    }
    let Some(joined) = cut_by_hard_stop(tasks, &hard).await else {
        signal_task.abort();
        return Err(stopped_hard());
    };
    // the tasks are gone, aborted ones included: the last spans go out on a fresh bound, off the runtime
    tracing::info!("shutdown: OpenTelemetry is stopping, last");
    let _ = cut_by_hard_stop(telemetry(TELEMETRY_BOUND), &hard).await;
    signal_task.abort();
    // with an idle relay every stage can end by itself after the signal: the exit code must not depend on which did
    if hard.is_cancelled() {
        return Err(stopped_hard());
    }
    if !joined && outcome.is_ok() {
        // semaphore `errLoopsNotStopped`: a loop that outlived the bound is an error of the shutdown
        return Err(RunError::TasksNotStopped);
    }
    outcome
}

/// What a run that ended with `outcome` returns.
///
/// One stopped because the source of its stop signals was `lost` fails, however clean the shutdown was; an error it
/// already had, [`RunError::TasksNotStopped`] for one, stays. It is asked after [`end_run`], so that a lost source
/// changes nothing of the stages.
///
/// ```
/// use semaffore::app::{RunError, stopped_for};
/// use tokio_util::sync::CancellationToken;
///
/// let lost = CancellationToken::new();
/// assert!(stopped_for(Ok(()), &lost).is_ok());
/// lost.cancel();
/// assert!(matches!(stopped_for(Ok(()), &lost), Err(RunError::SignalsLost)));
/// let late = stopped_for(Err(RunError::TasksNotStopped), &lost);
/// assert!(matches!(late, Err(RunError::TasksNotStopped)));
/// ```
///
/// # Errors
/// [`RunError::SignalsLost`] when `lost` is cancelled and `outcome` was clean, else `outcome`.
pub fn stopped_for(
    outcome: Result<(), RunError>,
    lost: &CancellationToken,
) -> Result<(), RunError> {
    if lost.is_cancelled() {
        return outcome.and(Err(RunError::SignalsLost));
    }
    outcome
}

fn stopped_hard() -> RunError {
    tracing::error!("shutdown: stopped hard by a second signal, what was cut is not waited for");
    RunError::HardStop
}

/// Run `stage` until it ends or the second signal comes; the second signal drops it and returns none. A second signal
/// that is already there wins.
///
/// ```
/// use semaffore::app::cut_by_hard_stop;
/// use tokio_util::sync::CancellationToken;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # runtime.block_on(async {
/// let hard = CancellationToken::new();
/// assert_eq!(cut_by_hard_stop(async { 7 }, &hard).await, Some(7));
/// hard.cancel();
/// assert_eq!(cut_by_hard_stop(async { 7 }, &hard).await, None);
/// # });
/// ```
pub async fn cut_by_hard_stop<T>(
    stage: impl Future<Output = T>,
    hard: &CancellationToken,
) -> Option<T> {
    tokio::select! {
        biased;
        () = hard.cancelled() => None,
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
/// use semaffore_core::TimerWaiter;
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

/// Aborts the tasks it holds when it is dropped.
struct AbortOnDrop(Vec<tokio::task::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

/// What the run keeps of the stores until its end.
///
/// ```
/// assert!(semaffore::app::Held::default().stores.is_empty());
/// ```
#[derive(Default)]
pub struct Held {
    /// The stores whose own tasks end here (a Valkey connection's dial task).
    pub stores: Vec<Arc<dyn Awaited>>,
    /// The owner of the store calls of lookups, which may outlive their requests.
    pub lookups: ConnStates,
}

/// The background tasks that end after the listeners.
pub(super) struct Ended {
    pub(super) poller: JoinHandle<()>,
    pub(super) holder: JoinHandle<()>,
    pub(super) watchers: Vec<JoinHandle<()>>,
    pub(super) checkers: Vec<JoinHandle<()>>,
    pub(super) flushers: Vec<Flushing>,
    pub(super) held: Held,
    /// The builds of in-process answers that requests started, which may outlive them.
    pub(super) builds: Builds,
}

impl Ended {
    /// Not `async`: the tasks have their owner before the first poll, see [`stop_tasks`].
    fn stop(self, remaining: Duration) -> impl Future<Output = bool> {
        let builds = self.builds;
        // the listeners are down, so no build is started any more
        let built = tokio::spawn(async move { builds.ended().await });
        let tasks = [self.poller, self.holder, built]
            .into_iter()
            .chain(self.watchers)
            .chain(self.checkers)
            .collect();
        let flushing = self
            .flushers
            .into_iter()
            .map(|flushing| (flushing.task, flushing.flusher))
            .collect();
        stop_tasks(flushing, tasks, self.held, remaining)
    }
}

/// The stages of semaphore `Shutdown` after the servers.
///
/// The usage exporter drains first, in a window of its own (its `drainTimeout`, `drainEvents`), which takes nothing from the timeout; a flush that outlives the window is cut with
/// a warning and the exit code stays what the rest of the shutdown made it. The other `tasks` are then joined all
/// within `remaining`, the part of the timeout the servers left (`joinLoops`); a task still running then is aborted
/// and awaited, so nothing of it runs once the telemetry stage starts. The store calls of lookups that outlived their
/// requests have what is left of the same bound; those still running then are ended and joined. Only then are the
/// `held` stores closed, within the same bound, so no call uses a store that is closing. Returns whether every task and
/// call ended by itself.
///
/// A second signal drops this future: every task that was not joined yet is aborted with it, none is left detached.
/// That holds from the call on, also for a future that is never polled.
///
/// ```
/// use std::time::Duration;
///
/// use semaffore::app::{Held, stop_tasks};
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # runtime.block_on(async {
/// let ends = tokio::spawn(async {});
/// assert!(stop_tasks(Vec::new(), vec![ends], Held::default(), Duration::from_secs(1)).await);
/// # });
/// ```
pub fn stop_tasks(
    flushing: Vec<(JoinHandle<()>, Arc<Flusher>)>,
    tasks: Vec<JoinHandle<()>>,
    held: Held,
    remaining: Duration,
) -> impl Future<Output = bool> {
    let owner = AbortOnDrop(
        tasks
            .iter()
            .chain(flushing.iter().map(|(task, _)| task))
            .map(JoinHandle::abort_handle)
            .collect(),
    );
    async move {
        let _owner = owner;
        join_stages(flushing, tasks, held, remaining).await
    }
}

/// The listener is down, so every answer is counted. Each exporter drains in its own window, all at the same time.
async fn drain_exporters(flushing: Vec<(JoinHandle<()>, Arc<Flusher>)>) {
    if flushing.is_empty() {
        return;
    }
    // every window starts now and runs beside the others: each exporter is cut at its own bound
    let mut waits = JoinSet::new();
    for (task, flusher) in flushing {
        let deadline = deadline_in(flusher.drain_timeout());
        waits.spawn(async move { (join_until(task, deadline).await, flusher) });
    }
    let mut cut = 0_u32;
    let mut flushers = Vec::with_capacity(waits.len());
    while let Some(ended) = waits.join_next().await {
        let Ok((ended, flusher)) = ended else {
            continue;
        };
        cut = cut.saturating_add(u32::from(!ended));
        flushers.push(flusher);
    }
    // counted when every task has ended: one that ends late may still drain the ledger into the other queues
    let owed = flushers
        .iter()
        .map(|flusher| flusher.owed_count())
        .fold(0_i64, i64::saturating_add);
    if cut == 0 && owed == 0 {
        tracing::info!("shutdown: exporters drained");
    } else {
        tracing::warn!(
            exporters_cut = cut,
            not_confirmed_delivered = owed,
            "shutdown finished with undelivered events"
        );
    }
}

async fn join_stages(
    flushing: Vec<(JoinHandle<()>, Arc<Flusher>)>,
    tasks: Vec<JoinHandle<()>>,
    held: Held,
    remaining: Duration,
) -> bool {
    drain_exporters(flushing).await;
    let deadline = deadline_in(remaining);
    let mut all = true;
    for task in tasks {
        all &= join_until(task, deadline).await;
    }
    // after the loops no new call is asked for: those that outlived their requests have what is left of the same bound
    if tokio::time::timeout_at(deadline, held.lookups.calls_ended())
        .await
        .is_err()
    {
        // ended, not left to run: none may use a store that is closing
        held.lookups.end_calls().await;
        all = false;
    }
    for store in held.stores {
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

fn deadline_in(bound: Duration) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now.checked_add(bound).unwrap_or(now)
}

async fn join_until(mut task: JoinHandle<()>, deadline: tokio::time::Instant) -> bool {
    if let Ok(joined) = tokio::time::timeout_at(deadline, &mut task).await {
        discard(joined);
        return true;
    }
    // the abort drops the task and what it holds; awaiting it ends it before the next stage
    task.abort();
    discard(task.await);
    false
}

/// Drops the payload of a task that panicked where its panicking `Drop` is caught.
fn discard(joined: Result<(), JoinError>) {
    if let Err(ended) = joined {
        let _ = ended.try_into_panic().map(semaffore_core::discard_panic);
    }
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
    // read before the places: a restore that ends between the two reads has then already published its copy
    let restoring = status.is_restoring();
    let places = status.start_places();
    status.time_out_start();
    match places.as_deref() {
        // every flag set source was read: the `flags` block is waited for no longer
        Some(places) if places.never_read.is_empty() => {
            if let Some(read) = &places.block_waiting {
                // semaphore cuts the read at the bound and reports the flag set as not usable: with what was restored
                // for it kept, when there is a copy (semaphore `servingOf`). semaphore restores before it times the start,
                // so it has no words for a restore that still runs: the copy may arrive and is then served
                let kept = places.block_restored > 0;
                let serving = if kept {
                    "the flag set keeps serving its last good version"
                } else if restoring {
                    "the cache directory is still being restored, its copy of the flag set is served if it holds one"
                } else {
                    "the flag set is not served until the file is fixed"
                };
                tracing::warn!(
                    file = "the flags section of the bootstrap file",
                    reason = %format_args!("{read}: {START_CUT}"),
                    keptPrevious = kept,
                    serving,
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
/// use semaffore_core::TimerWaiter;
/// use semaffore_core::Status;
///
/// let signal = tokio_util::sync::CancellationToken::new();
/// let watchdog = start_watchdog(Arc::new(Status::new()), signal, Duration::from_secs(30), &TimerWaiter);
/// drop(watchdog);
/// ```
pub async fn start_watchdog(
    status: Arc<Status>,
    signal_rx: CancellationToken,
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
        status.elapse_start_timeout();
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
        () = signal_rx.cancelled() => {}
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
