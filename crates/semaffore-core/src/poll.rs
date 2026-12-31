//! The poll loop: a pass of the loader, then a wait of the interval with jitter, or a backoff after a failed pass.
//! The wait is a [`Waiter`], so a test drives the loop tick by tick without a timer.

use std::ops::ControlFlow;
use std::time::Duration;

use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use semaffore_config::FlagSets;
use std::collections::{BTreeMap, HashSet};
use std::panic::AssertUnwindSafe;
use tokio::sync::watch;

use crate::{
    loader::Loader,
    refresh::Places,
    segments::{PassLines, Segments, StoreCheck},
    source::BoxFuture,
    state::{Registry, Snapshot, Status},
    supervisor::{Schedule, run_lanes},
};
use std::sync::Arc;
use std::sync::Weak;

/// Default time between two looks (semaphore `polling.DefaultPollInterval`).
const DEFAULT_INTERVAL: Duration = Duration::from_secs(60);
/// Default spread of the interval (semaphore `polling.DefaultJitter`).
const DEFAULT_JITTER: f64 = 0.1;
/// Cap of the wait after failed passes (semaphore `polling.DefaultBackoffMax`).
const DEFAULT_BACKOFF_MAX: Duration = Duration::from_secs(300);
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

    /// The start phase: a part of up to 5 s, and of no more than the interval, that shortens the one wait after a
    /// first pass that worked, so that relays started together do not poll in step (semaphore `StartSpread`). `unit`
    /// is as for [`PollSettings::delay`]. Zero with the jitter turned off.
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_core::PollSettings;
    ///
    /// assert_eq!(PollSettings::default().start_phase(1.0), Duration::from_secs(5));
    /// ```
    #[must_use]
    pub fn start_phase(&self, unit: f64) -> Duration {
        if self.jitter <= 0.0 {
            return Duration::ZERO;
        }
        self.interval
            .min(MAX_START_PHASE)
            .mul_f64(unit.clamp(0.0, 1.0))
    }

    /// The wait before the next pass. `failures` is the number of failed passes in a row; `unit` is a number in
    /// `[0, 1]` that spreads the wait (the jitter source of the caller).
    ///
    /// A good pass waits the interval, spread by plus or minus the jitter. After failures the wait doubles from
    /// twice the interval up to `backoff_max`, and the jitter takes up to half of it. With a jitter of zero every
    /// wait is exact.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    /// use semaffore_core::PollSettings;
    ///
    /// let settings = PollSettings {
    ///     interval: Duration::from_secs(60),
    ///     jitter: 0.1,
    ///     backoff_max: Duration::from_secs(300),
    /// };
    /// assert_eq!(settings.delay(0, 0.5), Duration::from_secs(60));
    /// assert_eq!(settings.delay(1, 1.0), Duration::from_secs(120));
    /// ```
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
        // semaphore: with the jitter turned off every wait is exact
        if self.jitter <= 0.0 {
            return wait;
        }
        wait.mul_f64((1.0 - BACKOFF_FLOOR).mul_add(unit, BACKOFF_FLOOR))
    }
}

/// The longest start phase (semaphore `maxStartPhase`).
const MAX_START_PHASE: Duration = Duration::from_secs(5);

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
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Spread;
    ///
    /// let mut spread = Spread::new(1);
    /// assert!((0.0..=1.0).contains(&spread.next_unit()));
    /// ```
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

/// Why a TLS handshake failed, as far as the TLS library says. It holds nothing of the certificate.
///
/// ```
/// use semaffore_core::{Class, TlsFault};
///
/// let class = Class::Tls(TlsFault::CaAsServer);
/// assert_eq!(class.word(), "tls");
/// assert!(class.cause().ends_with("basicConstraints=critical,CA:FALSE"));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsFault {
    /// No trusted authority signed the server certificate.
    UnknownIssuer,
    /// The certificate does not name the host that was dialled.
    NameMismatch,
    /// The certificate is expired or not valid yet.
    Expired,
    /// The server certificate carries the CA mark (`basicConstraints` `CA:TRUE`). The TLS library of the relay
    /// refuses it, whether the certificate is self-signed or signed by a CA.
    CaAsServer,
    /// Any other failed handshake.
    Other,
}

impl TlsFault {
    const fn cause(self) -> &'static str {
        match self {
            Self::UnknownIssuer => {
                "the TLS handshake failed: unknown issuer: give the CA that signed the server certificate in tls.caBundleFile"
            }
            Self::NameMismatch => {
                "the TLS handshake failed: name mismatch: the server certificate does not name the host of the address"
            }
            Self::Expired => {
                "the TLS handshake failed: the server certificate is expired or not valid yet: renew it and check the clock of the relay"
            }
            Self::CaAsServer => {
                "the TLS handshake failed: the server certificate is marked as a CA, which is refused for a server certificate, whether self-signed or signed by a CA: make it with basicConstraints=critical,CA:FALSE"
            }
            Self::Other => {
                "the TLS handshake failed: check tls.enable, the CA bundle and the server name"
            }
        }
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
    /// The TLS handshake failed, for the reason inside.
    Tls(TlsFault),
    /// The credentials were refused.
    Auth,
    /// The identity may not run a command of the check.
    Permission,
    /// What the check asks for does not exist: a bucket, or one of another region.
    NotFound,
    /// The check was not sent: the store asked for a wait that ends at this time.
    Waiting(jiff::Timestamp),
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
            Self::Tls(fault) => fault.cause(),
            Self::Auth => "the credentials were refused: check the user, the password or the key",
            Self::Permission => "the identity may not run the check: check the ACL or the policy",
            Self::NotFound => {
                "the bucket, table or database does not exist: check its name and the region"
            }
            Self::Waiting(_) => {
                "the service asked for a wait: the check was not sent, nothing is asked before the time it names"
            }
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
            Self::Tls(_) => "tls",
            Self::Auth => "auth",
            Self::Permission => "permission",
            Self::NotFound => "not_found",
            Self::Waiting(_) => "waiting",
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
        !matches!(self, Self::Auth | Self::Tls(_) | Self::Permission)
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

    /// Dials and logs in, with no command of a segment: the check of a connection that only something else than
    /// segments uses (an exporter).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Awaited, BoxFuture, Check, Target};
    ///
    /// /// A store that only answers its check.
    /// struct Up;
    ///
    /// impl Awaited for Up {
    ///     fn check(&self) -> BoxFuture<'_, Check> {
    ///         Box::pin(async { Check::Passed })
    ///     }
    ///
    ///     fn target(&self) -> Target {
    ///         Target { kind: "valkey", endpoint: String::new(), dial_bound: std::time::Duration::ZERO }
    ///     }
    /// }
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// assert_eq!(Up.check_dial().await, Check::Passed);
    /// # });
    /// ```
    fn check_dial(&self) -> BoxFuture<'_, Check> {
        self.check()
    }

    /// Resolves once something uses the connection: a check beside the start asks it nothing before.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Awaited, BoxFuture, Check, Target};
    ///
    /// /// A store that only answers its check.
    /// struct Up;
    ///
    /// impl Awaited for Up {
    ///     fn check(&self) -> BoxFuture<'_, Check> {
    ///         Box::pin(async { Check::Passed })
    ///     }
    ///
    ///     fn target(&self) -> Target {
    ///         Target { kind: "valkey", endpoint: String::new(), dial_bound: std::time::Duration::ZERO }
    ///     }
    /// }
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// // by default a connection counts as used at once
    /// Up.used().await;
    /// # });
    /// ```
    fn used(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    /// Resolves once segments use the connection, where [`Awaited::used`] also resolves for another user of it (an
    /// exporter).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Awaited, BoxFuture, Check, Target};
    ///
    /// /// A store that only answers its check.
    /// struct Up;
    ///
    /// impl Awaited for Up {
    ///     fn check(&self) -> BoxFuture<'_, Check> {
    ///         Box::pin(async { Check::Passed })
    ///     }
    ///
    ///     fn target(&self) -> Target {
    ///         Target { kind: "valkey", endpoint: String::new(), dial_bound: std::time::Duration::ZERO }
    ///     }
    /// }
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// // by default as `used`
    /// Up.used_by_segments().await;
    /// # });
    /// ```
    fn used_by_segments(&self) -> BoxFuture<'_, ()> {
        self.used()
    }

    /// What the connection is, for the text of a failed start (`connectcheck.Target`).
    fn target(&self) -> Target;

    /// Ends the tasks the connection owns and waits for them; the shutdown calls it once, within its bound.
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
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
            // this runs in the poller task: a panic that left it would stop flag loading
            let Some(check) = crate::guard::guarded("connection check", store.check()).await else {
                waiter.wait(CHECK_RETRY_EVERY).await;
                continue;
            };
            match check {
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
    pub tally: Arc<CheckTally>,
}

/// What the passes of the flag sources run with.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
/// use std::sync::Arc;
///
/// use semaffore_core::{Loader, LoaderConfig};
/// use semaffore_core::{PollSettings, Polling, Spread, TimerWaiter, run_refreshable};
/// use semaffore_core::{Registry, Status};
/// use tokio::sync::watch;
///
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let config = LoaderConfig {
///     unusable: BTreeMap::new(),
///     set_sources: Vec::new(),
///     default_set: None,
/// };
/// let (stopper, stop) = watch::channel(false);
/// let polling = Polling {
///     loader: Loader::new(
///         config,
///         BTreeMap::new(),
///         Arc::new(Registry::default()),
///         Arc::new(Status::new()),
///     ),
///     settings: PollSettings::default(),
///     waiter: Arc::new(TimerWaiter),
///     spread: Spread::new(1),
///     stop,
/// };
/// stopper.send_replace(true);
/// run_refreshable(polling, None).await;
/// # });
/// ```
pub struct Polling {
    /// The loader whose passes run.
    pub loader: Loader,
    /// The interval and the backoff.
    pub settings: PollSettings,
    /// The wait between passes.
    pub waiter: Arc<dyn Waiter>,
    /// The jitter of the waits.
    pub spread: Spread,
    /// Ends the passes when it turns true.
    pub stop: watch::Receiver<bool>,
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
/// `places` are the checks that clients ask for ([`run_refreshable`]).
///
/// # Errors
/// [`StartFailed`]: the first connection that did not pass within `limit`, or that refused.
pub async fn run_after_connections_refreshable(
    gate: StartGate,
    polling: Polling,
    places: Option<Arc<Places>>,
) -> Result<(), StartFailed> {
    let StartGate {
        waits,
        limit,
        status,
        tally,
    } = gate;
    let waiter = Arc::clone(&polling.waiter);
    let stop = polling.stop.clone();
    let mut passes = Box::pin(run_refreshable(polling, places.clone()));
    let mut connections = std::pin::pin!(wait_for_connections(
        &waits,
        limit,
        waiter.as_ref(),
        stop,
        &tally
    ));
    let mut waiting = true;
    loop {
        tokio::select! {
            () = &mut passes => return Ok(()),
            outcome = &mut connections, if waiting => {
                if let Err(name) = outcome {
                    if let Some(places) = &places {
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
    tally: &CheckTally,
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
        Self::pass_timeout_of(self.interval)
    }
}

impl PollSettings {
    pub(crate) fn pass_timeout_of(interval: Duration) -> Duration {
        MIN_PASS_TIMEOUT.max(interval.saturating_mul(PASS_TIMEOUT_POLLS))
    }
}

/// Run passes until `stop` turns true: a pass, then a wait. Returns when stopped. `places` are the checks that
/// clients ask for (`server.configSync`).
///
/// Every place is looked at by a lane of its own, a task of its own ([`run_lanes`]).
pub async fn run_refreshable(polling: Polling, places: Option<Arc<Places>>) {
    let Polling {
        loader,
        settings,
        waiter,
        spread,
        stop,
    } = polling;
    run_lanes(
        loader,
        Schedule {
            settings,
            waits: (waiter, Arc::new(TimerWaiter)),
            spread,
        },
        stop,
        places,
        None,
    )
    .await;
}

/// How often the holder looks for a held set that is due (semaphore wakes its poll loop every 100 ms).
const HOLD_STEP: Duration = Duration::from_millis(100);

/// How many rounds a set that panicked is left alone: one that panics every time costs two log lines in 10 s, not
/// twenty in each second.
const REST_ROUNDS: u32 = 100;

/// The sets that panicked in a round, with the rounds each still rests.
#[derive(Default)]
struct Resting(Vec<(Arc<Segments>, u32)>);

impl Resting {
    fn round(&mut self) {
        self.0.retain_mut(|(_, left)| {
            *left = left.saturating_sub(1);
            *left > 0
        });
    }

    fn holds(&self, set: &Arc<Segments>) -> bool {
        self.0.iter().any(|(resting, _)| Arc::ptr_eq(resting, set))
    }

    fn add(&mut self, set: &Arc<Segments>) {
        self.0.push((Arc::clone(set), REST_ROUNDS));
    }
}

/// The segment bindings of the served flag sets, each once however many flag sets take it.
fn bindings(snapshot: &Snapshot) -> impl Iterator<Item = &Arc<Segments>> {
    let mut seen = HashSet::new();
    snapshot
        .sets()
        .filter_map(|state| state.segments.as_ref())
        .flat_map(|handle| handle.0.bindings())
        .filter(move |set| seen.insert(Arc::as_ptr(set).addr()))
}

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

/// The round of the holder on one connection, and the bindings whose read panicked in it.
struct HeldPass {
    connection: String,
    panicked: Vec<Arc<Segments>>,
}

/// The connections with due held sets and no round running, each with its bindings, the longest waiting one first.
/// Each binding is guarded on its own.
fn held_work(
    snapshot: &Snapshot,
    busy: &HashSet<String>,
    resting: &mut Resting,
) -> BTreeMap<String, Vec<(Duration, Arc<Segments>)>> {
    let mut work: BTreeMap<String, Vec<(Duration, Arc<Segments>)>> = BTreeMap::new();
    for set in bindings(snapshot) {
        if resting.holds(set) {
            continue;
        }
        let Some(due_sets) = crate::guard::guarded_call("segment holder", || set.held_due()) else {
            resting.add(set);
            continue;
        };
        for (connection, due) in due_sets {
            if busy.contains(connection) {
                continue;
            }
            let sets = work.entry(connection.to_owned()).or_default();
            match sets.iter_mut().find(|(_, held)| Arc::ptr_eq(held, set)) {
                Some((first, _)) => *first = (*first).min(due),
                None => sets.push((due, Arc::clone(set))),
            }
        }
    }
    for sets in work.values_mut() {
        sets.sort_by_key(|(due, _)| *due);
    }
    work
}

/// One round of the holder on one connection. Each binding is guarded on its own.
async fn hold_round(
    connection: String,
    sets: Vec<(Duration, Arc<Segments>)>,
    snapshot: Arc<Snapshot>,
    tracer: Option<crate::trace::SharedTracer>,
) -> HeldPass {
    let mut failed = 0_usize;
    let mut news = false;
    let mut panicked = Vec::new();
    for (_, set) in sets {
        let read = set.refresh_held_of(&connection, tracer.as_ref());
        let Some((unread, silent, new)) = crate::guard::guarded("segment holder", read).await
        else {
            panicked.push(set);
            continue;
        };
        failed = failed.saturating_add(unread);
        news |= new;
        if silent {
            break;
        }
    }
    // detail for the connections that are down, as every failure of a pass is (semaphore `reportErrors`)
    if news {
        if connection_down(&connection, bindings(&snapshot)) {
            tracing::debug!(
                failed,
                "held segment sets could not be read, the last set keeps answering until its ttl"
            );
        } else {
            tracing::warn!(
                failed,
                "held segment sets could not be read, the last set keeps answering until its ttl"
            );
        }
    }
    HeldPass {
        connection,
        panicked,
    }
}

/// Read again the held sets of lookup segments until `stop` turns true.
///
/// Each set is read when it is due, and each connection has its own round (semaphore polls each binding apart), so a
/// store that does not answer delays no other connection; its round ends at that call. Turning `stop` true drops the
/// rounds that run. A step that fails is retried at the next due time; the failure is logged once until a round reads all it
/// asks, with no names or ids. A `segments hold refresh` root span is started per connection with due held sets when `tracer` is set.
pub async fn run_holder_traced(
    registry: Arc<Registry>,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
    tracer: Option<crate::trace::SharedTracer>,
) {
    let mut resting = Resting::default();
    let mut busy: HashSet<String> = HashSet::new();
    let mut rounds: FuturesUnordered<BoxFuture<'static, HeldPass>> = FuturesUnordered::new();
    let mut due = true;
    let mut tick = waiter.wait(HOLD_STEP);
    loop {
        if due {
            due = false;
            resting.round();
            // a set whose read panicked is still due, and is read again after its rest
            crate::guard::guarded_call("segment holder", || {
                let snapshot = registry.load();
                for (connection, sets) in held_work(&snapshot, &busy, &mut resting) {
                    busy.insert(connection.clone());
                    let round = hold_round(connection, sets, Arc::clone(&snapshot), tracer.clone());
                    rounds.push(Box::pin(round));
                }
            });
        }
        tokio::select! {
            () = &mut tick => {
                tick = waiter.wait(HOLD_STEP);
                due = true;
            }
            _ = stop.changed() => {}
            Some(pass) = rounds.next(), if !rounds.is_empty() => {
                busy.remove(&pass.connection);
                for set in &pass.panicked {
                    resting.add(set);
                }
            }
        }
        if *stop.borrow() {
            return;
        }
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

/// Does the store of `connection` fail for the segments served (semaphore `connectionFailing`)?
fn connection_down<'a>(
    connection: &str,
    served: impl IntoIterator<Item = &'a Arc<Segments>>,
) -> bool {
    let (mut failing, mut total) = (0_usize, 0_usize);
    // each binding once: the flag sets that list one segments file share its segments
    for binding in served {
        let (lookups, sets_failing, sets) = binding.health(connection);
        if lookups {
            return true;
        }
        failing = failing.saturating_add(sets_failing);
        total = total.saturating_add(sets);
    }
    total > 0 && failing == total
}

/// How a checked connection ended, for the count of `connections checked`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckOutcome {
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
pub struct CheckTally {
    total: u32,
    /// Passed, failed and skipped.
    counts: std::sync::Mutex<(u32, u32, u32)>,
}

impl CheckTally {
    /// A count for `total` connections.
    #[must_use]
    pub const fn new(total: u32) -> Self {
        Self {
            total,
            counts: std::sync::Mutex::new((0, 0, 0)),
        }
    }

    /// Record one connection; the last one logs `connections checked`.
    pub fn record(&self, outcome: CheckOutcome) {
        let (passed, failed, skipped) = {
            let mut counts = self
                .counts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match outcome {
                CheckOutcome::Passed => counts.0 = counts.0.saturating_add(1),
                CheckOutcome::Failed => counts.1 = counts.1.saturating_add(1),
                CheckOutcome::Skipped => counts.2 = counts.2.saturating_add(1),
            }
            *counts
        };
        let done = passed.saturating_add(failed).saturating_add(skipped);
        if done == self.total {
            tracing::info!(passed, failed, skipped, "connections checked");
        }
    }
}

/// Tell how a check ended, as `connectcheck.conclude` does.
///
/// `connection check passed` (info) or `connection check failed` (warn) with the connection, kind, endpoint, attempts and duration, and for a failure the class and its cause
/// (for the class `other` the cause carries the detail); a connection nothing uses is told at debug.
fn log_verdict(name: &str, target: &Target, verdict: &Verdict, elapsed: Duration) -> CheckOutcome {
    let (kind, endpoint, attempts) = (target.kind, target.endpoint.as_str(), verdict.attempts);
    let duration = format!("{}ms", elapsed.as_millis());
    match verdict.check {
        Check::Passed if verdict.skipped => {
            tracing::debug!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, "connection check skipped: nothing uses the connection");
            CheckOutcome::Skipped
        }
        Check::Passed => {
            tracing::info!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, duration = %duration, "connection check passed");
            CheckOutcome::Passed
        }
        Check::Failed(class, detail) => {
            let cause = match class {
                Class::Other if !detail.is_empty() => format!("{} ({detail})", class.cause()),
                Class::Waiting(until) => format!("{} (no request before {until})", class.cause()),
                _ => class.cause().to_owned(),
            };
            tracing::warn!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, duration = %duration, error = %class.word(), cause, "connection check failed");
            CheckOutcome::Failed
        }
    }
}

/// The dial of a connection as a check of its own.
struct DialOnly<'a>(&'a dyn Awaited);

impl Awaited for DialOnly<'_> {
    fn check(&self) -> BoxFuture<'_, Check> {
        self.0.check_dial()
    }

    fn target(&self) -> Target {
        self.0.target()
    }
}

/// The connection one start check looks at.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use semaffore_core::{Awaited, Check, Checked, CheckTally, Target, TimerWaiter, run_check};
/// use semaffore_core::BoxFuture;
/// use tokio::sync::watch;
///
/// struct Up;
///
/// impl Awaited for Up {
///     fn check(&self) -> BoxFuture<'_, Check> {
///         Box::pin(async { Check::Passed })
///     }
///
///     fn target(&self) -> Target {
///         Target {
///             kind: "valkey",
///             endpoint: "127.0.0.1:6379".to_owned(),
///             dial_bound: Duration::from_secs(5),
///         }
///     }
/// }
///
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let checked = Checked {
///     used_elsewhere: false,
///     name: "segments",
///     store: &Up,
///     bound: Duration::from_secs(5),
/// };
/// let (_stopper, stop) = watch::channel(false);
/// run_check(checked, &TimerWaiter, stop, &CheckTally::new(1)).await;
/// # });
/// ```
pub struct Checked<'a> {
    /// The name of the connection.
    pub name: &'a str,
    /// Its store.
    pub store: &'a dyn Awaited,
    /// The bound of the check.
    pub bound: Duration,
    /// Something else than segments uses it (an exporter): with no segment on it by the bound it is only dialled.
    pub used_elsewhere: bool,
}

/// A connection nothing used within the bound of its check: count it for the start, then wait for its use. `Break`
/// when a stop came first.
async fn wait_for_late_use(
    checked: &Checked<'_>,
    waiter: &dyn Waiter,
    stop: &mut watch::Receiver<bool>,
    (tally, began): (&CheckTally, tokio::time::Instant),
) -> ControlFlow<()> {
    let Checked {
        name,
        store,
        bound,
        used_elsewhere,
    } = *checked;
    // the count of the start does not wait for a use that may never come
    let later = if used_elsewhere {
        let dial = DialOnly(store);
        let verdict = tokio::select! {
            verdict = run_bounded(&dial, bound, false, waiter) => verdict,
            _ = stop.changed() => return ControlFlow::Break(()),
        };
        tally.record(log_verdict(
            name,
            &store.target(),
            &verdict,
            began.elapsed(),
        ));
        store.used_by_segments()
    } else {
        let skipped = Verdict {
            check: Check::Passed,
            attempts: 1,
            skipped: true,
        };
        tally.record(log_verdict(
            name,
            &store.target(),
            &skipped,
            began.elapsed(),
        ));
        store.used()
    };
    // a use that comes after the bound is still checked and told
    tokio::select! {
        () = later => ControlFlow::Continue(()),
        _ = stop.changed() => ControlFlow::Break(()),
    }
}

/// The check of a `startup: skip` connection: it never holds the start, it only reports.
///
/// Port of `connectcheck.Run` for a target that is not gated: one bounded check (`bound`, tries `CHECK_RETRY_EVERY`
/// apart, retried only for the classes that waiting cures), then ONE line: `connection check passed`, or
/// `connection check failed` with the class and what to check. Nothing is told later, a recovery too. A stop ends
/// the check with no line. The outcome is recorded in `tally` (the count of every connection of the start).
///
/// A connection that nothing uses within `bound` is recorded as skipped at once; an exporter's is instead dialled
/// ([`Awaited::check_dial`]), told and recorded. This then waits for a use (by segments, for an exporter's), checks
/// and tells the line, and does not count the connection again.
pub async fn run_check(
    checked: Checked<'_>,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
    tally: &CheckTally,
) {
    let Checked {
        name, store, bound, ..
    } = checked;
    let began = tokio::time::Instant::now();
    // nothing is asked of a connection before something uses it
    let used = tokio::select! {
        biased;
        () = store.used() => true,
        () = waiter.wait(bound) => false,
        _ = stop.changed() => return,
    };
    if !used
        && wait_for_late_use(&checked, waiter, &mut stop, (tally, began))
            .await
            .is_break()
    {
        return;
    }
    // its whole bound and its duration from here: the time nothing used the connection is not the store's
    let began = tokio::time::Instant::now();
    let verdict = tokio::select! {
        verdict = run_bounded(store, bound, false, waiter) => verdict,
        _ = stop.changed() => return,
    };
    let outcome = log_verdict(name, &store.target(), &verdict, began.elapsed());
    // counted above already when the use came after the bound
    if used {
        tally.record(outcome);
    }
}
