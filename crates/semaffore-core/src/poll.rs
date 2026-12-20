//! The poll loop: a pass of the loader, then a wait of the interval with jitter, or a backoff after a failed pass.
//! The wait is a [`Waiter`], so a test drives the loop tick by tick without a timer.

use std::time::Duration;

use semaffore_config::FlagSets;
use tokio::sync::watch;

use crate::loader::Loader;
use crate::refresh::Places;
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

/// A connection that the start waits for (`startup: wait`).
pub trait Awaited: Send + Sync {
    /// Resolves with `true` once the connection answers, or with `false` after `limit`.
    fn wait_up(&self, limit: Duration) -> BoxFuture<'_, bool>;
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
/// The name of the first connection that did not answer within `limit`.
pub async fn run_after_connections(
    gate: StartGate,
    loader: Loader,
    settings: PollSettings,
    waiter: &dyn Waiter,
    spread: Spread,
    stop: watch::Receiver<bool>,
) -> Result<(), String> {
    run_after_connections_refreshable(gate, loader, settings, waiter, spread, stop, None).await
}

/// [`run_after_connections`] with the checks that clients ask for ([`run_refreshable`]).
///
/// # Errors
/// The name of the first connection that did not answer within `limit`.
pub async fn run_after_connections_refreshable(
    gate: StartGate,
    loader: Loader,
    settings: PollSettings,
    waiter: &dyn Waiter,
    spread: Spread,
    stop: watch::Receiver<bool>,
    places: Option<&Places>,
) -> Result<(), String> {
    let StartGate {
        waits,
        limit,
        status,
    } = gate;
    let mut passes = std::pin::pin!(run_refreshable(
        loader,
        settings,
        waiter,
        spread,
        stop.clone(),
        places
    ));
    let mut connections = std::pin::pin!(wait_for_connections(&waits, limit, stop));
    let mut waiting = true;
    loop {
        tokio::select! {
            () = &mut passes => return Ok(()),
            outcome = &mut connections, if waiting => {
                if let Err(name) = outcome {
                    if let Some(places) = places {
                        places.stop();
                    }
                    return Err(name);
                }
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
) -> Result<(), String> {
    for (name, store) in waits {
        if *stop.borrow() {
            return Ok(());
        }
        tokio::select! {
            up = store.wait_up(limit) => {
                if !up {
                    return Err(name.clone());
                }
            }
            _ = stop.changed() => return Ok(()),
        }
        tracing::info!(connection = %name, connected = true, "segment store");
    }
    Ok(())
}

/// Run passes until `stop` turns true: a pass, then a wait. Returns when stopped.
pub async fn run(
    loader: Loader,
    settings: PollSettings,
    waiter: &dyn Waiter,
    spread: Spread,
    stop: watch::Receiver<bool>,
) {
    run_refreshable(loader, settings, waiter, spread, stop, None).await;
}

/// [`run`] with the checks that clients ask for (`server.configSync`).
///
/// A pass of a place runs at once when a call of `places` asks for one. The first pass and the passes of the schedule never wait for the interval of a place, and cover every place; an asked
/// pass covers its own place and does not move the next scheduled pass, which stays counted from the end of the last full pass.
pub async fn run_refreshable(
    mut loader: Loader,
    settings: PollSettings,
    waiter: &dyn Waiter,
    mut spread: Spread,
    mut stop: watch::Receiver<bool>,
    places: Option<&Places>,
) {
    let mut failures: u32 = 0;
    loop {
        if let Some(places) = places {
            places.begin_all();
        }
        let report = Box::pin(loader.pass()).await;
        if let Some(places) = places {
            places.end_all(loader.place_failures());
        }
        failures = if report.failures > 0 {
            failures.saturating_add(1)
        } else {
            0
        };
        let delay = settings.delay(failures, spread.next_unit());
        // The interval is counted from the end of the full pass: an asked pass never pushes the scheduled deadline later,
        // so steady asks for one place cannot starve the scheduled reads of the others.
        let due = tokio::time::Instant::now()
            .checked_add(delay)
            .unwrap_or_else(tokio::time::Instant::now);
        let mut wait = delay;
        loop {
            tokio::select! {
                () = waiter.wait(wait) => break,
                () = async {
                    match places {
                        Some(places) => places.asked().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if let Some(places) = places {
                        for place in places.asked_places() {
                            places.begin(place);
                            Box::pin(loader.pass_place(Some(place))).await;
                            places.end(place, loader.place_failures());
                        }
                    }
                    wait = due.saturating_duration_since(tokio::time::Instant::now());
                }
                _ = stop.changed() => break,
            }
            if *stop.borrow() {
                break;
            }
        }
        if *stop.borrow() {
            if let Some(places) = places {
                places.stop();
            }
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
