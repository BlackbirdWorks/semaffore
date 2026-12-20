//! The poll loop: a pass of the loader, then a wait of the interval with jitter, or a backoff after a failed pass.
//! The wait is a [`Waiter`], so a test drives the loop tick by tick without a timer.

use std::time::Duration;

use semaffore_config::FlagSets;
use tokio::sync::watch;

use crate::loader::Loader;
use crate::segments::{Due, Plan, Segments};
use crate::source::BoxFuture;
use crate::state::{Registry, Status};
use std::sync::Arc;

/// Default time between two looks (semaphore `polling.DefaultPollInterval`).
pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(60);
/// Default spread of the interval (semaphore `polling.DefaultJitter`).
pub const DEFAULT_JITTER: f64 = 0.1;
/// Cap of the wait after failed passes (semaphore `polling.DefaultBackoffMax`).
pub const DEFAULT_BACKOFF_MAX: Duration = Duration::from_secs(300);
/// The share of the backoff that the jitter never takes.
const BACKOFF_FLOOR: f64 = 0.5;

/// The schedule of the passes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PollSettings {
    /// Time between two passes.
    pub interval: Duration,
    /// Spread of the interval, `0` up to (not including) `1`.
    pub jitter: f64,
    /// Cap of the wait after failed passes.
    pub backoff_max: Duration,
}

impl Default for PollSettings {
    fn default() -> Self {
        Self {
            interval: DEFAULT_INTERVAL,
            jitter: DEFAULT_JITTER,
            backoff_max: DEFAULT_BACKOFF_MAX,
        }
    }
}

impl PollSettings {
    /// The settings of the `flagSets` block of the bootstrap file, defaults for what it leaves out.
    #[must_use]
    pub fn from_bootstrap(flag_sets: Option<&FlagSets>) -> Self {
        let defaults = Self::default();
        let Some(block) = flag_sets else {
            return defaults;
        };
        Self {
            interval: block
                .poll_interval
                .map_or(defaults.interval, semaffore_config::Duration::get),
            jitter: block
                .jitter
                .filter(|j| (0.0..1.0).contains(j))
                .unwrap_or(defaults.jitter),
            backoff_max: defaults.backoff_max,
        }
    }

    /// The wait before the next pass. `failures` is the number of failed passes in a row; `unit` is a number in
    /// `[0, 1]` that spreads the wait (the jitter source of the caller).
    ///
    /// A good pass waits the interval, spread by plus or minus the jitter. After failures the wait doubles from
    /// twice the interval up to `backoff_max`, and the jitter takes up to half of it.
    #[must_use]
    pub fn delay(&self, failures: u32, unit: f64) -> Duration {
        let unit = unit.clamp(0.0, 1.0);
        if failures == 0 {
            let spread = self.jitter.mul_add(unit.mul_add(2.0, -1.0), 1.0);
            return self.interval.mul_f64(spread.max(0.0));
        }
        let mut wait = self.interval.saturating_mul(2).min(self.backoff_max);
        for _ in 1..failures.min(32) {
            wait = wait.saturating_mul(2).min(self.backoff_max);
        }
        wait.mul_f64((1.0 - BACKOFF_FLOOR).mul_add(unit, BACKOFF_FLOOR))
    }
}

/// Waits for the next pass.
pub trait Waiter: Send + Sync {
    /// Resolves when the pass that follows should start.
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()>;
}

/// The waiter of a running relay: a timer.
#[derive(Debug, Clone, Copy, Default)]
pub struct TimerWaiter;

impl Waiter for TimerWaiter {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(delay))
    }
}

/// A small generator of the jitter: xorshift, seeded by the caller. The jitter spreads the polls of many replicas, it
/// is not a secret.
#[derive(Debug, Clone, Copy)]
pub struct Spread(u64);

impl Spread {
    /// A generator from a seed (zero is replaced).
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9E37_79B9_7F4A_7C15
        } else {
            seed
        })
    }

    /// The next number in `[0, 1]`.
    pub fn next_unit(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        f64::from(u32::try_from(self.0 >> 32).unwrap_or(u32::MAX)) / f64::from(u32::MAX)
    }
}

/// The outcome of the start-up check of a connection (semaphore `connectcheck`: a pass, a failure that waiting may cure,
/// or one that it does not).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    /// The store answers and the user may run what the lookups need.
    Passed,
    /// The store did not answer (down, slow, a failure that waiting may cure).
    Down,
    /// The store answered and refused: waiting does not cure it. The text names what to change and holds no value.
    Refused(&'static str),
}

/// A connection with a start-up check (`startup: wait` holds the start for it, `startup: skip` only reports it).
pub trait Awaited: Send + Sync {
    /// One try of the check: the store is asked once, bounded by its own timeouts.
    fn check(&self) -> BoxFuture<'_, Check>;

    /// Tries again until the check passes or is refused, or until `limit`: `Down` then means the limit ended.
    fn wait_up(&self, limit: Duration) -> BoxFuture<'_, Check>;
}

/// Why the start failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartFailed {
    /// The connection did not pass within `startTimeout` (the name).
    TimedOut(String),
    /// The connection answered and refused (the name and what to change).
    Refused(String, &'static str),
}

/// What the start waits for: the connections, how long for each, and the status whose probes say so meanwhile.
pub struct StartGate {
    /// The connections that say `startup: wait`, by name.
    pub waits: Vec<(String, Arc<dyn Awaited>)>,
    /// The longest wait for one connection (`startTimeout`).
    pub limit: Duration,
    /// The status that tells `waiting-for-connections`.
    pub status: Arc<Status>,
}

/// Run the passes while the start waits for the connections of `startup: wait`.
///
/// As semaphore does, the passes and the wait run together: the first pass reads the flag sources while a connection
/// is down, and `/readyz` needs both (`Readiness.Ready`: the reason of the flag sources until the first pull is
/// complete, `waiting-for-connections` from then on, `firstPullWait`). A first pass that failed is not final: the poll
/// loop goes on and the next pass reads again. Each connection is waited for at most `limit` (`startTimeout`); the
/// wait of the probes is cleared when every one answered (`connectcheck.Gate.Waiting`). A connection that does not
/// answer fails the start (`connectcheck.Gate.Record`). Returns when `stop` turns true.
///
/// # Errors
/// [`StartFailed`]: the first connection that did not pass within `limit`, or that refused.
pub async fn run_after_connections(
    gate: StartGate,
    loader: Loader,
    settings: PollSettings,
    waiter: &dyn Waiter,
    spread: Spread,
    stop: watch::Receiver<bool>,
) -> Result<(), StartFailed> {
    let StartGate {
        waits,
        limit,
        status,
    } = gate;
    let mut passes = std::pin::pin!(run(loader, settings, waiter, spread, stop.clone()));
    let mut connections = std::pin::pin!(wait_for_connections(&waits, limit, stop));
    let mut waiting = true;
    loop {
        tokio::select! {
            () = &mut passes => return Ok(()),
            outcome = &mut connections, if waiting => {
                outcome?;
                status.waiting_for_connections(false);
                waiting = false;
            }
        }
    }
}

/// Wait for each connection in turn, at most `limit` for one; a stop ends the wait at once.
async fn wait_for_connections(
    waits: &[(String, Arc<dyn Awaited>)],
    limit: Duration,
    mut stop: watch::Receiver<bool>,
) -> Result<(), StartFailed> {
    for (name, store) in waits {
        if *stop.borrow() {
            return Ok(());
        }
        tokio::select! {
            outcome = store.wait_up(limit) => match outcome {
                Check::Passed => {}
                Check::Down => return Err(StartFailed::TimedOut(name.clone())),
                Check::Refused(what) => return Err(StartFailed::Refused(name.clone(), what)),
            },
            _ = stop.changed() => return Ok(()),
        }
        tracing::info!(connection = %name, connected = true, "segment store");
    }
    Ok(())
}

/// Run passes until `stop` turns true: a pass, then a wait. Returns when stopped.
pub async fn run(
    mut loader: Loader,
    settings: PollSettings,
    waiter: &dyn Waiter,
    mut spread: Spread,
    mut stop: watch::Receiver<bool>,
) {
    let mut failures: u32 = 0;
    loop {
        let report = loader.pass().await;
        failures = if report.failures > 0 {
            failures.saturating_add(1)
        } else {
            0
        };
        let delay = settings.delay(failures, spread.next_unit());
        tokio::select! {
            () = waiter.wait(delay) => {}
            _ = stop.changed() => {}
        }
        if *stop.borrow() {
            return;
        }
    }
}

/// How often the holder looks for a held set that is due (semaphore wakes its poll loop every 100 ms).
pub const HOLD_STEP: Duration = Duration::from_millis(100);

/// Read again the held sets of lookup segments until `stop` turns true.
///
/// Each set is read when it is due. A step that fails is retried at the next due time; the failure is logged once per step, with no names or ids.
pub async fn run_holder(
    registry: Arc<Registry>,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        let snapshot = registry.load();
        let mut failed = 0_usize;
        for state in snapshot.sets() {
            if let Some(handle) = &state.segments {
                failed = failed.saturating_add(handle.0.refresh_held().await);
            }
        }
        if failed > 0 {
            tracing::warn!(
                failed,
                "held segment sets could not be read, the last set keeps answering until its ttl"
            );
        }
        tokio::select! {
            () = waiter.wait(HOLD_STEP) => {}
            _ = stop.changed() => {}
        }
        if *stop.borrow() {
            return;
        }
    }
}

/// Read what the segments of one connection follow, off the flag pass, until `stop` turns true: the declared version keys
/// and the metadata of the segment writer, ONE call for each tick.
///
/// Semaphore (`segmentruntime` `RunVersions`, `segBinding.poll`): the loop wakes at the shortest interval of the
/// connection (the interval of a version is `version.interval`, 5 s when the definition has none), the snapshot segments
/// are read when their own due time has come and the lookup segments when theirs has, and both go in one call. Time here
/// is the sum of the ticks that were waited, as in semaphore, so a test that drives the [`Waiter`] drives the reads. The
/// segments are those of every flag set of the current snapshot, so a reload that changes them (and their intervals)
/// needs no restart: the wait that runs is cut and begins again with the new tick. A slow or failing read delays only this
/// connection's next tick: the flag passes and the other connections have their own tasks.
pub async fn run_meta_watch(
    connection: &str,
    registry: Arc<Registry>,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
) {
    let mut reloads = registry.subscribe();
    let mut now = Duration::ZERO;
    let mut snapshots_at = Duration::ZERO;
    let mut lookups_at = Duration::ZERO;
    loop {
        let snapshot = registry.load();
        let sets: Vec<&Segments> = snapshot
            .sets()
            .filter_map(|state| state.segments.as_ref().map(|handle| handle.0.as_ref()))
            .collect();
        let plan = sets.iter().fold(Plan::default(), |plan, set| {
            plan.merge(set.watch_plan(connection))
        });
        let tick = plan.tick();
        tokio::select! {
            () = async {
                match tick {
                    Some(tick) => waiter.wait(tick).await,
                    None => std::future::pending().await,
                }
            } => {}
            _ = reloads.changed() => continue,
            _ = stop.changed() => {}
        }
        if *stop.borrow() {
            return;
        }
        let Some(tick) = tick else {
            continue;
        };
        now = now.saturating_add(tick);
        let due = Due {
            snapshots: plan.snapshots.is_some() && now >= snapshots_at,
            lookups: plan.lookups.is_some() && now >= lookups_at,
        };
        if let Some(every) = plan.snapshots.filter(|_| due.snapshots) {
            snapshots_at = now.saturating_add(every);
        }
        if let Some(every) = plan.lookups.filter(|_| due.lookups) {
            lookups_at = now.saturating_add(every);
        }
        // a stop ends a read that hangs
        let unread = tokio::select! {
            unread = Segments::watch_pass(&sets, connection, due) => unread,
            _ = stop.changed() => return,
        };
        if unread > 0 {
            tracing::warn!(connection = %connection, unread, "the version or the metadata of segments could not be read, they keep their version: the cached answers live until their ttl");
        }
    }
}

/// The check of a `startup: skip` connection: it never holds the start, it only reports.
///
/// Semaphore: the check of a connection without `startup: wait` only logs. The store is tried again at `every` until it passes or refuses, and each
/// change of the outcome is told once; a refusal ends the tries. Returns when `stop` turns true.
pub async fn run_check(
    name: &str,
    store: &dyn Awaited,
    every: Duration,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
) {
    let mut down = false;
    loop {
        match store.check().await {
            Check::Passed => {
                tracing::info!(connection = %name, "segment store check passed");
                return;
            }
            Check::Refused(what) => {
                tracing::error!(connection = %name, "segment store check failed: {what}");
                return;
            }
            Check::Down => {
                if !down {
                    tracing::warn!(connection = %name, "segment store check: the store did not answer, it is tried again");
                }
                down = true;
            }
        }
        tokio::select! {
            () = waiter.wait(every) => {}
            _ = stop.changed() => {}
        }
        if *stop.borrow() {
            return;
        }
    }
}
