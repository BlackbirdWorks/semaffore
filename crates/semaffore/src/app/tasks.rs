//! The background tasks of a run.

use semaffore_config::{Bootstrap, Overrides};
use semaffore_core::{
    Awaited, CHECK_BOUND, CheckTally, Checked, Lookup, PassTrace, Registry, ReloadedPlaces,
    SharedTracer, Spread, StartFailed, StartGate, TimerWaiter, Waiter, guarded, pause, run_check,
};
use semaffore_http::AppState;
use semaffore_loader::{Loader, Places, PollSettings, Polling, run_after_connections_refreshable};
use semaffore_segments::{MetaWatch, run_holder_traced, run_meta_watch};
use semaffore_usage::Flusher;
use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::telemetry::seed;
use crate::{
    reload::{ReloadFile, ReloadTarget, Reloader},
    signals::{Drain, Signals, spawn_signals},
};

/// The signal task over the two stop signals of the process.
pub(super) fn spawn_signal(state: &AppState, delay: Duration) -> Signals {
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
pub(super) fn spawn_reload(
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
pub(super) struct Flushing {
    pub(super) task: JoinHandle<()>,
    pub(super) flusher: Arc<Flusher>,
}

/// One task for each exporter, so that one that waits for its store holds back no other.
pub(super) fn start_flushers(
    flushers: Vec<Arc<Flusher>>,
    stop: &watch::Sender<bool>,
) -> Vec<Flushing> {
    flushers
        .into_iter()
        .map(|flusher| {
            let task = spawn_flusher(
                Arc::clone(&flusher),
                Arc::new(TimerWaiter),
                stop.subscribe(),
            );
            Flushing { task, flusher }
        })
        .collect()
}

/// The background work of the segments, traced under `pass_trace` so that the stores tell of their calls.
pub(super) fn spawn_segment_work(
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
pub(super) fn spawn_checkers(
    checks: Vec<(String, Arc<dyn Awaited>)>,
    exporters: &BTreeSet<String>,
    stop: &watch::Sender<bool>,
    tally: &Arc<CheckTally>,
) -> Vec<JoinHandle<()>> {
    checks
        .into_iter()
        .map(|(name, store)| {
            let stopped = stop.subscribe();
            let tally = Arc::clone(tally);
            let used_elsewhere = exporters.contains(&name);
            // the bound of a check that does not wait: the dial bound of the connection and the default bound
            // (`storecheck.go`: `Bound: conn.dialBound + connectcheck.DefaultBound`)
            let bound = store.target().dial_bound.saturating_add(CHECK_BOUND);
            tokio::spawn(async move {
                let checked = Checked {
                    name: &name,
                    store: store.as_ref(),
                    bound,
                    used_elsewhere,
                };
                run_check(checked, &TimerWaiter, stopped, &tally).await;
            })
        })
        .collect()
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
pub(super) struct Pass {
    pub(super) gate: StartGate,
    pub(super) loader: Loader,
    pub(super) poll: PollSettings,
    pub(super) places: Arc<Places>,
}

/// The poll loop with the start wait; a connection that fails the start is told on `failed`.
pub(super) fn spawn_poller(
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
