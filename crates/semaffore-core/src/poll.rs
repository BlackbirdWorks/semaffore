//! The poll loop: a pass of the loader, then a wait of the interval with jitter, or a backoff after a failed pass.
//! The wait is a [`Waiter`], so a test drives the loop tick by tick without a timer.

use std::time::Duration;

use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use semaffore_config::FlagSets;
use std::panic::AssertUnwindSafe;
use tokio::sync::watch;

use crate::loader::{Loader, PassReport};
use crate::refresh::{Places, Refresher};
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

    /// A generator of its own for another lane: the lanes of a relay do not share one phase.
    #[must_use]
    pub fn fork(&mut self) -> Self {
        self.next_unit();
        Self::new(self.0.rotate_left(23) ^ 0xA5A5_A5A5_5A5A_5A5A)
    }

    /// The next number in `[0, 1]`.
    pub fn next_unit(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        f64::from(u32::try_from(self.0 >> 32).unwrap_or(u32::MAX)) / f64::from(u32::MAX)
    }
}

/// The class of a failed start-up check (semaphore `connectcheck.Class`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Nothing listens at the address.
    Refused,
    /// No answer within the bound.
    Timeout,
    /// The name does not resolve.
    Dns,
    /// The TLS handshake failed.
    Tls,
    /// The credentials were refused.
    Auth,
    /// The identity may not run a command of the check.
    Permission,
    /// Any other failure.
    Other,
    /// No segment uses the connection (yet): the check waits for a use, and ends as passed when its bound ends
    /// (`ErrNotUsed`: the result is skipped).
    NotUsed,
}

impl Class {
    /// The text that tells what to check (`connectcheck.Cause`); it holds no value of the connection.
    #[must_use]
    pub const fn cause(self) -> &'static str {
        match self {
            Self::Refused => {
                "nothing listens at the address: check the host, the port and the firewall"
            }
            Self::Timeout => {
                "no answer within the bound: check the route to the address, the firewall and the connect timeout"
            }
            Self::Dns => "the name does not resolve: check the host name and the DNS of the relay",
            Self::Tls => {
                "the TLS handshake failed: check tls.enable, the CA bundle and the server name"
            }
            Self::Auth => "the credentials were refused: check the user, the password or the key",
            Self::Permission => "the identity may not run the check: check the ACL or the policy",
            Self::Other => "the check failed",
            Self::NotUsed => "nothing uses the connection",
        }
    }

    /// The word of the class in a log line (`error=`).
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Timeout => "timeout",
            Self::Dns => "dns",
            Self::Tls => "tls",
            Self::Auth => "auth",
            Self::Permission => "permission",
            Self::Other => "other",
            Self::NotUsed => "not_used",
        }
    }

    /// `connectcheck.WaitCures`: the classes of a store that is not routeable yet (the rule of `startup: skip`).
    #[must_use]
    pub const fn cured_by_waiting(self) -> bool {
        matches!(
            self,
            Self::Refused | Self::Dns | Self::Timeout | Self::NotUsed
        )
    }

    /// `connectcheck.WaitCuresGated`: every class but a refused login, a failed TLS verification and a refused
    /// command (the rule of `startup: wait`).
    #[must_use]
    pub const fn cured_by_waiting_gated(self) -> bool {
        !matches!(self, Self::Auth | Self::Tls | Self::Permission)
    }
}

/// The outcome of one try of the start-up check of a connection (semaphore `connectcheck`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    /// The store answers and the user may run what the lookups need.
    Passed,
    /// The try failed with a class; the second text names the command or the setting when there is one (never a value
    /// of the connection).
    Failed(Class, &'static str),
}

/// The pause before a new try of a check that failed with a class that waiting can cure (`DefaultRetryEvery`).
pub const CHECK_RETRY_EVERY: Duration = Duration::from_millis(250);

/// The longest a check of a connection that does not wait takes (`DefaultBound`).
pub const CHECK_BOUND: Duration = Duration::from_secs(5);

/// A connection with a start-up check (`startup: wait` holds the start for it, `startup: skip` only reports it).
pub trait Awaited: Send + Sync {
    /// One try of the check: the store is asked once, bounded by its own timeouts.
    fn check(&self) -> BoxFuture<'_, Check>;

    /// What the connection is, for the text of a failed start (`connectcheck.Target`).
    fn target(&self) -> Target;
}

/// What a connection is (semaphore `connectcheck.Target`).
///
/// The kind, the addresses as the bootstrap file gives them (never a credential), and how long a dial may take (the dial
/// bound that `Bound` adds the default to).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    /// The kind of the connection (`valkey`).
    pub kind: &'static str,
    /// The addresses, joined by a comma (`connectcheck.Join`).
    pub endpoint: String,
    /// The connect timeout of the connection (`dialBound`).
    pub dial_bound: Duration,
}

/// How a check ended (`connectcheck.retry` and `await`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Verdict {
    /// What ended it: `Passed`, or the failure (when the bound ended it, the last failure; a bound with no class
    /// reads as a timeout).
    pub check: Check,
    /// The tries that started.
    pub attempts: u32,
    /// The bound ended it and nothing uses the connection (`connectcheck`: the check is skipped, not passed).
    pub skipped: bool,
}

/// Tries the check until it passes, fails for good, or `bound` ends.
///
/// Fails for good: a class that waiting does not cure (`gated` picks the rule). The bound is on `waiter`'s timer, the
/// tries are `CHECK_RETRY_EVERY` apart. Port of `connectcheck.retry` with `await`: the last failure tells more than
/// the bound (a refused address stays refused).
pub async fn run_bounded(
    store: &dyn Awaited,
    bound: Duration,
    gated: bool,
    waiter: &dyn Waiter,
) -> Verdict {
    let last = std::sync::Mutex::new(None::<(Class, &'static str)>);
    let tries = std::sync::atomic::AtomicU32::new(0);
    let retry = async {
        loop {
            tries.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            match store.check().await {
                Check::Passed => return Check::Passed,
                Check::Failed(class, detail) => {
                    let cures = if gated {
                        class.cured_by_waiting_gated()
                    } else {
                        class.cured_by_waiting()
                    };
                    if !cures {
                        return Check::Failed(class, detail);
                    }
                    *last
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((class, detail));
                }
            }
            waiter.wait(CHECK_RETRY_EVERY).await;
        }
    };
    let mut skipped = false;
    let check = tokio::select! {
        done = retry => done,
        () = waiter.wait(bound) => match *last.lock().unwrap_or_else(std::sync::PoisonError::into_inner) {
            Some((Class::NotUsed, _)) => {
                skipped = true;
                Check::Passed
            }
            Some((class, detail)) => Check::Failed(class, detail),
            None => Check::Failed(Class::Timeout, ""),
        },
    };
    Verdict {
        check,
        attempts: tries.load(std::sync::atomic::Ordering::Relaxed).max(1),
        skipped,
    }
}

/// Why the start failed: a connection that the start waits for did not pass (`connectcheck.Gate.Record`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartFailed {
    /// The name of the connection.
    pub name: String,
    /// What the connection is.
    pub target: Target,
    /// How the last try failed (a bound with no failure is a timeout).
    pub class: Class,
}

impl StartFailed {
    /// The error of the start, as `Gate.Record` words it: `connection "x" (kind at endpoint) did not connect,
    /// error=<class>: the start-up check did not pass: <cause>`.
    #[must_use]
    pub fn text(&self) -> String {
        format!(
            "connection {:?} ({} at {}) did not connect, error={}: the start-up check did not pass: {}",
            self.name,
            self.target.kind,
            self.target.endpoint,
            self.class.word(),
            self.class.cause(),
        )
    }
}

/// What the start waits for: the connections, how long for each, and the status whose probes say so meanwhile.
pub struct StartGate {
    /// The connections that say `startup: wait`, by name.
    pub waits: Vec<(String, Arc<dyn Awaited>)>,
    /// The longest wait for one connection (`startTimeout`).
    pub limit: Duration,
    /// The status that tells `waiting-for-connections`.
    pub status: Arc<Status>,
    /// The count of every checked connection (the ones that wait and the ones that do not).
    pub tally: Arc<Tally>,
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
    run_after_connections_refreshable(gate, loader, settings, waiter, spread, stop, None).await
}

/// [`run_after_connections`] with the checks that clients ask for ([`run_refreshable`]).
///
/// # Errors
/// [`StartFailed`]: the first connection that did not pass within `limit`, or that refused.
pub async fn run_after_connections_refreshable(
    gate: StartGate,
    loader: Loader,
    settings: PollSettings,
    waiter: &dyn Waiter,
    spread: Spread,
    stop: watch::Receiver<bool>,
    places: Option<&Places>,
) -> Result<(), StartFailed> {
    let StartGate {
        waits,
        limit,
        status,
        tally,
    } = gate;
    let mut passes = std::pin::pin!(run_refreshable(
        loader,
        settings,
        waiter,
        spread,
        stop.clone(),
        places
    ));
    let mut connections = std::pin::pin!(wait_for_connections(&waits, limit, waiter, stop, &tally));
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

fn target_of(waits: &[(String, Arc<dyn Awaited>)], name: &str) -> Target {
    waits.iter().find(|(waited, _)| waited == name).map_or_else(
        || Target {
            kind: "",
            endpoint: String::new(),
            dial_bound: Duration::ZERO,
        },
        |(_, store)| store.target(),
    )
}

/// Wait for every connection at the same time, each at most `limit` (`connectcheck.Run`); the first one that fails ends
/// the start at once (`Gate.Record`), the ones still waiting are dropped. A stop ends the wait at once.
async fn wait_for_connections(
    waits: &[(String, Arc<dyn Awaited>)],
    limit: Duration,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
    tally: &Tally,
) -> Result<(), StartFailed> {
    let mut running = FuturesUnordered::new();
    for (name, store) in waits {
        running.push(async move {
            let began = tokio::time::Instant::now();
            let verdict = run_bounded(store.as_ref(), limit, true, waiter).await;
            (name, verdict, began.elapsed())
        });
    }
    while !running.is_empty() {
        if *stop.borrow() {
            return Ok(());
        }
        tokio::select! {
            ended = running.next() => {
                let Some((name, verdict, elapsed)) = ended else { break };
                let target = target_of(waits, name);
                tally.record(log_verdict(name, &target, &verdict, elapsed));
                if let Check::Failed(class, _) = verdict.check {
                    return Err(StartFailed {
                        name: name.clone(),
                        target,
                        class,
                    });
                }
            }
            _ = stop.changed() => return Ok(()),
        }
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

/// The shortest bound of one pass (semaphore `minPassTimeout`).
const MIN_PASS_TIMEOUT: Duration = Duration::from_mins(5);
/// How many intervals a pass may take at most (semaphore `passTimeoutPolls`).
const PASS_TIMEOUT_POLLS: u32 = 5;

impl PollSettings {
    /// The bound of the reading of one pass: the larger of five minutes and five intervals (semaphore
    /// `Config.PassTimeout`). A pass that runs longer is abandoned and counts as failed, so a place that hangs delays
    /// nobody and itself only until the bound.
    #[must_use]
    pub fn pass_timeout(&self) -> Duration {
        MIN_PASS_TIMEOUT.max(self.interval.saturating_mul(PASS_TIMEOUT_POLLS))
    }
}

/// How the pass of a lane ended.
enum Ended {
    Done(PassReport),
    /// The pass panicked or ran past its bound: a failed pass, the lane goes on at its next tick.
    Failed,
    /// The relay stops.
    Stopped,
}

/// What every lane shares.
struct LaneRun<'a> {
    settings: PollSettings,
    waiter: &'a dyn Waiter,
    bound: &'a dyn Waiter,
    stop: watch::Receiver<bool>,
    places: Option<&'a Places>,
}

/// [`run`] with the checks that clients ask for (`server.configSync`).
///
/// Every place is looked at by a lane of its own (semaphore `polling.lane`): its own pass, its own wait with its own
/// jitter and backoff, its own failures. A place that is slow, hangs or fails delays no other place; a hang ends at the
/// bound of one pass. The lanes are futures of this one, so every one of them is owned here and gone when this returns.
///
/// A pass of a place runs at once when a call of `places` asks for one: it wakes the lane of that place and no other.
/// The first pass and the passes of the schedule never wait for the interval of a place; an asked pass does not move
/// the next scheduled pass of its lane, which stays counted from the end of the last scheduled pass. What each lane
/// serves is merged in the order of the configuration, never in the order the lanes end.
pub async fn run_refreshable(
    loader: Loader,
    settings: PollSettings,
    waiter: &dyn Waiter,
    spread: Spread,
    stop: watch::Receiver<bool>,
    places: Option<&Places>,
) {
    run_lanes(
        loader,
        settings,
        (waiter, &TimerWaiter),
        spread,
        stop,
        places,
    )
    .await;
}

/// [`run_refreshable`] with a timer of its own for the bound of a pass.
///
/// `waits` is the waiter of the schedule and the waiter of the bound ([`PollSettings::pass_timeout`]), so a test ends a
/// hung pass without moving the schedule.
pub async fn run_lanes(
    loader: Loader,
    settings: PollSettings,
    waits: (&dyn Waiter, &dyn Waiter),
    mut spread: Spread,
    stop: watch::Receiver<bool>,
    places: Option<&Places>,
) {
    let (waiter, bound) = waits;
    if let Some(gate) = loader
        .idle_place()
        .and_then(|place| places.and_then(|places| places.get(place)))
    {
        gate.retire();
    }
    let mut lanes = FuturesUnordered::new();
    for lane in loader.into_lanes() {
        let run = LaneRun {
            settings,
            waiter,
            bound,
            stop: stop.clone(),
            places,
        };
        lanes.push(run_lane(lane, run, spread.fork()));
    }
    while lanes.next().await.is_some() {}
    if let Some(places) = places {
        places.stop();
    }
}

/// One pass of a lane, bounded and guarded: a panic or a pass past its bound is a failed pass, never the end of the
/// lane.
async fn bounded_pass(lane: &mut Loader, run: &mut LaneRun<'_>) -> Ended {
    let limit = run.settings.pass_timeout();
    tokio::select! {
        done = AssertUnwindSafe(Box::pin(lane.pass())).catch_unwind() => done.map_or_else(
            |_| {
                tracing::error!("a flag source pass panicked; the next tick reads again");
                Ended::Failed
            },
            Ended::Done,
        ),
        () = run.bound.wait(limit) => {
            tracing::warn!("a flag source pass was abandoned at its bound; the previous state stays");
            Ended::Failed
        }
        _ = run.stop.changed() => Ended::Stopped,
    }
}

/// A pass of the lane told to its place. `None` when the relay stopped, else whether the pass had failures.
async fn gated_pass(lane: &mut Loader, run: &mut LaneRun<'_>) -> Option<bool> {
    let gate = lane
        .lane_place()
        .and_then(|place| run.places.and_then(|places| places.get(place)));
    if let Some(gate) = gate {
        gate.begin();
    }
    let ended = bounded_pass(lane, run).await;
    let failed = match ended {
        Ended::Done(report) => report.failures > 0,
        Ended::Failed => true,
        Ended::Stopped => {
            if let Some(gate) = gate {
                gate.stop();
            }
            return None;
        }
    };
    if let Some(gate) = gate {
        gate.end(!failed);
    }
    Some(failed)
}

async fn run_lane(mut lane: Loader, mut run: LaneRun<'_>, mut spread: Spread) {
    let gate = lane
        .lane_place()
        .and_then(|place| run.places.and_then(|places| places.get(place)))
        .cloned();
    let mut failures: u32 = 0;
    loop {
        let Some(failed) = gated_pass(&mut lane, &mut run).await else {
            return;
        };
        failures = if failed {
            failures.saturating_add(1)
        } else {
            0
        };
        let delay = run.settings.delay(failures, spread.next_unit());
        // The interval is counted from the end of the scheduled pass: an asked pass never pushes the deadline later, so
        // steady asks for this place cannot starve its own scheduled reads.
        let due = tokio::time::Instant::now()
            .checked_add(delay)
            .unwrap_or_else(tokio::time::Instant::now);
        let mut wait = delay;
        loop {
            tokio::select! {
                () = run.waiter.wait(wait) => break,
                () = async {
                    match &gate {
                        Some(gate) => gate.asked().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if gate.as_ref().is_some_and(Refresher::is_asked)
                        && gated_pass(&mut lane, &mut run).await.is_none()
                    {
                        return;
                    }
                    wait = due.saturating_duration_since(tokio::time::Instant::now());
                }
                _ = run.stop.changed() => {}
            }
            if *run.stop.borrow() {
                return;
            }
        }
        if *run.stop.borrow() {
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

/// The resolution of the watcher of the versions: a binding is read when its due time has come (semaphore
/// `segmentVersionTick`).
pub const META_TICK: Duration = Duration::from_millis(100);

/// The deadline of one refresh of a snapshot set (semaphore `DefaultPullTimeout`): the bound of the hung rule.
pub const PULL_TIMEOUT: Duration = Duration::from_mins(1);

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

/// Read what the segments of one connection follow, off the flag pass, until `stop` turns true.
///
/// Port of semaphore `segmentruntime` `RunVersions`: the loop wakes at a constant tick ([`META_TICK`]); time is the sum
/// of the ticks it waited (so a test that drives the [`Waiter`] drives the reads, and the time goes on while a read
/// runs). Each tick it marks the sets that no refresh reached for three intervals (they answer STALE), and, when no
/// pass of the connection runs, starts ONE pass in a task of its own for the bindings that are due: the loop never
/// waits for a pass, and a connection whose pass still runs is skipped, so a store that hangs delays no other
/// connection and there is at most one pass for each connection. A pass that runs for more than twice
/// [`PULL_TIMEOUT`] is hung: it is logged once. Each binding is one [`Segments`] object (one flag set's segments); a
/// pass reads its bindings in order, with ONE call each. The due times are absolute and live with the segments
/// ([`Segments::watch_due`]), so a reload that keeps the segments moves nothing. `jitter(limit)` is the spread of the
/// first poll of a binding, in `[0, limit)`; `on_pass(true)` is called when a pass starts and `on_pass(false)` when it
/// ends (for a test or a metric).
pub async fn run_meta_watch(
    connection: &str,
    registry: Arc<Registry>,
    waiter: &dyn Waiter,
    mut jitter: impl FnMut(Duration) -> Duration,
    on_pass: Arc<dyn Fn(bool) + Send + Sync>,
    mut stop: watch::Receiver<bool>,
) {
    let mut now = Duration::ZERO;
    let mut running: Option<Running> = None;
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
        now = now.saturating_add(META_TICK);
        let snapshot = registry.load();
        for state in snapshot.sets() {
            if let Some(handle) = &state.segments {
                handle.0.watch_overdue(connection, now);
            }
        }
        if running.is_none() {
            let mut work = Vec::new();
            for state in snapshot.sets() {
                let Some(handle) = &state.segments else {
                    continue;
                };
                let due = handle.0.watch_due(connection, now, &mut jitter);
                if due.snapshots || due.lookups {
                    work.push((Arc::clone(&handle.0), due));
                }
            }
            if !work.is_empty() {
                on_pass(true);
                let (name, done) = (connection.to_owned(), Arc::clone(&on_pass));
                let progress = Arc::new(std::sync::atomic::AtomicU64::new(0));
                let alive = Arc::clone(&progress);
                running = Some(Running {
                    work: Box::pin(async move {
                        for (segments, due) in work {
                            let read = AssertUnwindSafe(segments.watch_pass(&name, due));
                            if read.catch_unwind().await.is_err() {
                                tracing::error!(connection = %name, "a segment pass panicked; the next due tick reads again");
                            }
                            alive.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        done(false);
                    }),
                    since: now,
                    progress,
                    seen: 0,
                    warned: false,
                });
            }
        }
        if let Some(pass) = &mut running {
            // a binding that ended tells the pass is alive: the hung time counts from there (`segpoll.go` `progress`)
            let done = pass.progress.load(std::sync::atomic::Ordering::Relaxed);
            if done != pass.seen {
                pass.seen = done;
                pass.since = now;
            }
        }
        if let Some(pass) = &mut running
            && !pass.warned
            && now.saturating_sub(pass.since) > PULL_TIMEOUT.saturating_mul(HUNG_FACTOR)
        {
            pass.warned = true;
            tracing::warn!(
                connection = %connection,
                "a segment pass is hung: a store call does not return, its sets go stale"
            );
            // a hung pass makes the connection down (semaphore `report`): its state line, once for the pass
            tracing::warn!(
                connection = %connection,
                "a segment store fails: its segments are STORE_ERROR or STALE"
            );
        }
    }
}

/// How a checked connection ended, for the count of `connections checked`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The check passed.
    Passed,
    /// The check failed.
    Failed,
    /// Nothing uses the connection.
    Skipped,
}

/// The count of the checked connections (`connectcheck.Run`): when the last one is recorded, ONE line tells how many
/// passed, failed and were skipped.
#[derive(Debug)]
pub struct Tally {
    total: u32,
    counts: std::sync::Mutex<(u32, u32, u32)>,
}

impl Tally {
    /// A count for `total` connections.
    #[must_use]
    pub const fn new(total: u32) -> Self {
        Self {
            total,
            counts: std::sync::Mutex::new((0, 0, 0)),
        }
    }

    /// Record one connection; the last one logs `connections checked`.
    pub fn record(&self, outcome: Outcome) {
        let (passed, failed, skipped) = {
            let mut counts = self
                .counts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match outcome {
                Outcome::Passed => counts.0 = counts.0.saturating_add(1),
                Outcome::Failed => counts.1 = counts.1.saturating_add(1),
                Outcome::Skipped => counts.2 = counts.2.saturating_add(1),
            }
            *counts
        };
        if passed.saturating_add(failed).saturating_add(skipped) == self.total {
            tracing::info!(passed, failed, skipped, "connections checked");
        }
    }
}

/// Tell how a check ended, as `connectcheck.conclude` does.
///
/// `connection check passed` (info) or `connection check failed` (warn) with the connection, kind, endpoint, attempts and duration, and for a failure the class and its cause
/// (for the class `other` the cause carries the detail); a connection nothing uses is told at debug.
pub fn log_verdict(name: &str, target: &Target, verdict: &Verdict, elapsed: Duration) -> Outcome {
    let (kind, endpoint, attempts) = (target.kind, target.endpoint.as_str(), verdict.attempts);
    let duration = format!("{}ms", elapsed.as_millis());
    match verdict.check {
        Check::Passed if verdict.skipped => {
            tracing::debug!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, "connection check skipped: nothing uses the connection");
            Outcome::Skipped
        }
        Check::Passed => {
            tracing::info!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, duration = %duration, "connection check passed");
            Outcome::Passed
        }
        Check::Failed(class, detail) => {
            let cause = if class == Class::Other && !detail.is_empty() {
                format!("{} ({detail})", class.cause())
            } else {
                class.cause().to_owned()
            };
            tracing::warn!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, duration = %duration, error = %class.word(), cause, "connection check failed");
            Outcome::Failed
        }
    }
}

/// The check of a `startup: skip` connection: it never holds the start, it only reports.
///
/// Port of `connectcheck.Run` for a target that is not gated: one bounded check (`bound`, tries `CHECK_RETRY_EVERY`
/// apart, retried only for the classes that waiting cures), then ONE line: `connection check passed`, or
/// `connection check failed` with the class and what to check. Nothing is told later, a recovery too. A stop ends
/// the check with no line.
pub async fn run_check(
    name: &str,
    store: &dyn Awaited,
    bound: Duration,
    waiter: &dyn Waiter,
    stop: watch::Receiver<bool>,
) {
    run_check_counted(name, store, bound, waiter, stop, &Tally::new(1)).await;
}

/// Like [`run_check`], recording the outcome in `tally` (the count of every connection of the start).
pub async fn run_check_counted(
    name: &str,
    store: &dyn Awaited,
    bound: Duration,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
    tally: &Tally,
) {
    let began = tokio::time::Instant::now();
    let verdict = tokio::select! {
        verdict = run_bounded(store, bound, false, waiter) => verdict,
        _ = stop.changed() => return,
    };
    tally.record(log_verdict(
        name,
        &store.target(),
        &verdict,
        began.elapsed(),
    ));
}
