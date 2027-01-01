//! The schedule of the passes, and the start that runs them beside the wait for the connections.

use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use semaffore_config::FlagSets;

use crate::{
    loader::Loader,
    refresh::Places,
    supervisor::{Schedule, run_lanes},
};
use semaffore_core::{Spread, StartFailed, StartGate, TimerWaiter, Waiter, wait_for_connections};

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
    /// use semaffore_loader::PollSettings;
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
    /// use semaffore_loader::PollSettings;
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

/// What the passes of the flag sources run with.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeMap;
/// use std::sync::Arc;
///
/// use semaffore_loader::{Loader, LoaderConfig};
/// use semaffore_core::{Spread, TimerWaiter};
/// use semaffore_loader::{PollSettings, Polling, run_refreshable};
/// use semaffore_core::{Registry, Status};
/// use tokio_util::sync::CancellationToken;
///
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let config = LoaderConfig {
///     unusable: BTreeMap::new(),
///     set_sources: Vec::new(),
///     default_set: None,
/// };
/// let stop = CancellationToken::new();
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
///     stop: stop.clone(),
/// };
/// stop.cancel();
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
    /// Ends the passes when it is cancelled.
    pub stop: CancellationToken,
}

/// Run the passes while the start waits for the connections of `startup: wait`.
///
/// As semaphore does, the passes and the wait run together: the first pass reads the flag sources while a connection
/// is down, and `/readyz` needs both (`Readiness.Ready`: the reason of the flag sources until the first pull is
/// complete, `waiting-for-connections` from then on, `firstPullWait`). A first pass that failed is not final: the poll
/// loop goes on and the next pass reads again. Each connection is waited for at most `limit` (`startTimeout`); the
/// wait of the probes is cleared when every one answered (`connectcheck.Gate.Waiting`). A connection that does not
/// answer fails the start (`connectcheck.Gate.Record`). Returns when `stop` is cancelled.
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

/// Run passes until `stop` is cancelled: a pass, then a wait. Returns when stopped. `places` are the checks that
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
