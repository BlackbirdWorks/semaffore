//! The watcher of what the segments of one connection follow.

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::watch;

use super::Waiter;
use super::served::{Resting, bindings, connection_down};
use crate::{
    segments::{PassLines, Segments, StoreCheck},
    source::BoxFuture,
    state::{Registry, Snapshot},
};

/// The [`bindings`] of the snapshot served, gathered once for each snapshot: most ticks find the last one, and then
/// walk no flag set.
#[derive(Default)]
struct Gathered {
    /// Weak: a replaced snapshot is not kept alive until the next tick; its address is not reused while this is held.
    of: Option<Weak<Snapshot>>,
    bindings: Vec<Arc<Segments>>,
}

impl Gathered {
    fn of(&mut self, snapshot: &Arc<Snapshot>) -> &[Arc<Segments>] {
        if !self
            .of
            .as_ref()
            .is_some_and(|held| std::ptr::eq(held.as_ptr(), Arc::as_ptr(snapshot)))
        {
            self.bindings = bindings(snapshot).cloned().collect();
            self.of = Some(Arc::downgrade(snapshot));
        }
        &self.bindings
    }
}

/// The resolution of the watcher of the versions: a binding is read when its due time has come (semaphore
/// `segmentVersionTick`).
const META_TICK: Duration = Duration::from_millis(100);

/// The deadline of one refresh of a snapshot set (semaphore `DefaultPullTimeout`): the bound of the hung rule.
const PULL_TIMEOUT: Duration = Duration::from_mins(1);

/// How many pull deadlines a pass may go without ending before it is hung (semaphore `hungFactor`).
const HUNG_FACTOR: u32 = 2;

/// The pass of a connection that runs: the work (polled by the loop beside the tick) and the watcher time it started at.
struct Running {
    work: BoxFuture<'static, ()>,
    since: Duration,
    /// The bindings of the pass that ended (every step that tells the pass is alive: `pollEnv.alive`).
    progress: Arc<std::sync::atomic::AtomicU64>,
    /// The count of `progress` at `since`.
    seen: u64,
    warned: bool,
}

impl Running {
    /// A binding that ended tells the pass is alive: the hung time counts from there (`segpoll.go` `progress`). A pass
    /// that is hung is logged once; returns whether it is hung now (`checkHung`): progress ends the hang.
    fn hung(&mut self, connection: &str, now: Duration) -> bool {
        let done = self.progress.load(std::sync::atomic::Ordering::Relaxed);
        if done != self.seen {
            self.seen = done;
            self.since = now;
        }
        let hung = now.saturating_sub(self.since) > PULL_TIMEOUT.saturating_mul(HUNG_FACTOR);
        if hung && !self.warned {
            self.warned = true;
            tracing::warn!(
                connection = %connection,
                "a segment pass is hung: a store call does not return, its sets go stale"
            );
        }
        hung
    }
}

/// Configuration for [`run_meta_watch`].
pub struct MetaWatch {
    /// Bootstrap connection name watched by this loop.
    pub connection: String,
    /// Active flag-set registry containing segment bindings.
    pub registry: Arc<Registry>,
    /// Hook invoked with `true` when a pass starts and `false` when it finishes.
    pub on_pass: Arc<dyn Fn(bool) + Send + Sync>,
    /// Optional tracer used to start segment background root spans.
    pub tracer: Option<crate::trace::SharedTracer>,
}

impl std::fmt::Debug for MetaWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetaWatch")
            .field("connection", &self.connection)
            .field("has_tracer", &self.tracer.is_some())
            .finish_non_exhaustive()
    }
}

/// Read what the segments of one connection follow, off the flag pass, until `stop` turns true.
///
/// Port of semaphore `segmentruntime` `RunVersions`: the loop wakes at a constant tick (100 ms); time is the sum
/// of the ticks it waited (so a test that drives the [`Waiter`] drives the reads, and the time goes on while a read
/// runs). Each tick it marks the sets that no refresh reached for three intervals (they answer STALE), and, when no
/// pass of the connection runs, starts ONE pass in a task of its own for the bindings that are due: the loop never
/// waits for a pass, and a connection whose pass still runs is skipped, so a store that hangs delays no other
/// connection and there is at most one pass for each connection. A pass that runs for more than twice
/// one minute is hung: it is logged once. Each binding is one [`crate::segments::Segments`] object (one flag set's segments); a
/// pass reads its bindings in order, with ONE call each. The due times are absolute and live with the segments
/// ([`crate::segments::Segments::watch_due`]), so a reload that keeps the segments moves nothing. `jitter(limit)` is the spread of the
/// first poll of a binding, in `[0, limit)`; `on_pass(true)` is called when a pass starts and `on_pass(false)` when it
/// ends (for a test or a metric).
///
/// Each pass starts a segment background root span when `watch.tracer` is set.
pub async fn run_meta_watch(
    watch: MetaWatch,
    waiter: &dyn Waiter,
    mut jitter: impl FnMut(Duration) -> Duration,
    mut stop: watch::Receiver<bool>,
) {
    let mut now = Duration::ZERO;
    let mut running: Option<Running> = None;
    let mut down = false;
    let mut resting = Resting::default();
    let mut gathered = Gathered::default();
    let mut tick = waiter.wait(META_TICK);
    loop {
        let ended = tokio::select! {
            () = &mut tick => {
                tick = waiter.wait(META_TICK);
                false
            }
            _ = stop.changed() => false,
            () = async {
                match running.as_mut() {
                    Some(pass) => pass.work.as_mut().await,
                    None => std::future::pending().await,
                }
            } => true,
        };
        if *stop.borrow() {
            // dropping the pass ends a read that hangs
            return;
        }
        if ended {
            running = None;
            continue;
        }
        // a tick that panics is left: `now` has moved on, and `running` is set only by a whole tick
        crate::guard::guarded_call("segment watcher", || {
            now = now.saturating_add(META_TICK);
            resting.round();
            let served = gathered.of(&watch.registry.load());
            look_after(&watch.connection, served, &mut resting);
            if running.is_none() {
                running = due_pass(&watch, served, now, &mut resting, &mut jitter);
            }
            let hung = running
                .as_mut()
                .is_some_and(|pass| pass.hung(&watch.connection, now));
            report(
                &watch.connection,
                &mut down,
                hung || connection_down(&watch.connection, served),
            );
        });
    }
}

/// Drop what the bindings hold no more and mark the overdue sets; one that panics rests.
fn look_after(connection: &str, served: &[Arc<Segments>], resting: &mut Resting) {
    for set in served {
        if !resting.holds(set)
            && crate::guard::guarded_call("segment watcher", || {
                set.release_unheld();
                set.watch_overdue(connection);
            })
            .is_none()
        {
            resting.add(set);
        }
    }
}

/// Start the pass of what is due at `now`; none when no binding has work.
fn due_pass(
    watch: &MetaWatch,
    served: &[Arc<Segments>],
    now: Duration,
    resting: &mut Resting,
    jitter: &mut impl FnMut(Duration) -> Duration,
) -> Option<Running> {
    let connection = &watch.connection;
    let mut asked_sets = Vec::new();
    for set in served {
        if resting.holds(set) {
            continue;
        }
        let due = crate::guard::guarded_call("segment watcher", || {
            set.watch_due(connection, now, &mut *jitter)
        });
        let Some(due) = due else {
            resting.add(set);
            continue;
        };
        asked_sets.push((Arc::clone(set), due));
    }
    let due_sets = joined(connection, asked_sets);
    let work = checked(connection, now, due_sets, resting);
    if work.is_empty() {
        return None;
    }
    (watch.on_pass)(true);
    let (name, done, pass_tracer) = (
        connection.clone(),
        Arc::clone(&watch.on_pass),
        watch.tracer.clone(),
    );
    let served = Arc::clone(&watch.registry);
    let progress = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let alive = Arc::clone(&progress);
    Some(Running {
        work: watch_work(work, (name, served), (done, pass_tracer), alive),
        since: now,
        progress,
        seen: 0,
        warned: false,
    })
}

/// What each binding reads at this tick: its own due groups, and those that a due one reads too.
fn joined(connection: &str, mut asked: Vec<DueSet>) -> Vec<DueSet> {
    for at in 0..asked.len() {
        let Some((set, due)) = asked.get(at) else {
            continue;
        };
        let leads = asked.iter().map(|(set, due)| (set.as_ref(), *due));
        let due = set.join_shared(connection, *due, leads);
        if let Some(entry) = asked.get_mut(at) {
            entry.1 = due;
        }
    }
    asked
}

/// The bindings that this tick has work for, with the checks of their stores. Asked after [`joined`]: a join ends
/// the wait for the first poll, so the check comes before the reads in that same pass.
fn checked(
    connection: &str,
    now: Duration,
    asked: Vec<DueSet>,
    resting: &mut Resting,
) -> Vec<Work> {
    let mut work = Vec::new();
    for (set, due) in asked {
        let checks =
            crate::guard::guarded_call("segment watcher", || set.watch_probe(connection, now));
        let Some(checks) = checks else {
            resting.add(&set);
            continue;
        };
        if due.snapshots || due.lookups || !checks.is_empty() {
            work.push((set, due, checks));
        }
    }
    work
}

/// One binding and what is due of it.
type DueSet = (Arc<Segments>, crate::segments::Due);

/// What one binding of a pass reads: its segments, what is due and the checks of its store.
type Work = (Arc<Segments>, crate::segments::Due, Vec<StoreCheck>);

/// The work of one pass. It is guarded whole, so a panic ends the pass and never the watcher.
fn watch_work(
    work: Vec<Work>,
    (name, served): (String, Arc<Registry>),
    (done, pass_tracer): (
        Arc<dyn Fn(bool) + Send + Sync>,
        Option<crate::trace::SharedTracer>,
    ),
    alive: Arc<std::sync::atomic::AtomicU64>,
) -> BoxFuture<'static, ()> {
    Box::pin(
        crate::guard::guarded("segment watcher", async move {
                        let mut lines = PassLines::default();
                        let mut share = crate::segments::PassShare::default();
                        for (segments, due, checks) in work {
                            // the check of the store first, then the reads (semaphore `poll`)
                            let read = AssertUnwindSafe(async {
                                let tracer = pass_tracer.as_ref();
                                lines
                                    .0
                                    .extend(segments.check_lines(&name, checks, tracer).await);
                                segments
                                    .watch_pass_shared((&name, due), tracer, &mut lines, &mut share)
                                    .await;
                            });
                            if let Err(payload) = read.catch_unwind().await {
                                crate::guard::discard_panic(payload);
                                tracing::error!(connection = %name, "a segment pass panicked; the next due tick reads again");
                            }
                            alive.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        // the lines after every read, by the state of the whole connection (`reportErrors`)
                        if !lines.is_empty() {
                            let now = served.load();
                            let down = connection_down(&name, bindings(&now));
                            lines.write(&name, down);
                        }
                        done(false);
                    })
        .map(drop),
    )
}

/// The state line of a connection, once for each change (semaphore `report`).
fn report(connection: &str, down: &mut bool, now: bool) {
    if *down == now {
        return;
    }
    *down = now;
    if now {
        tracing::warn!(connection = %connection, "a segment store fails: its segments are STORE_ERROR or STALE");
    } else {
        tracing::info!(connection = %connection, "a segment store works again");
    }
}
