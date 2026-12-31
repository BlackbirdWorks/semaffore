//! Checks of the flag sources that clients ask for, and the shortest time between two of them
//! (`server.configSync.minInterval`).
//!
//! Port of the throttle of semaphore's `flagsource/polling` (`Source.RefreshFiles`, `askFree`, `askInTurn`, `askPlace`,
//! `waitSlot`): a call that finds the interval running waits for its end, and the calls that wait for the same end
//! share one pass. The pass that answers a call starts after the call arrived. The first call, and any call after a
//! full interval, asks at once; the passes of the poll loop and the first pull never wait for the interval and do not
//! count towards it. A pass through a rate-limited source fails when the limit refuses it, as any other pass does.
//!
//! semaphore keeps one slot for each place (a lane) and a call looks only at the places that hold the files of the flag
//! set that asks (`holding`). [`Places`] is that: a [`Refresher`] (slot, interval clock and result history) for each
//! place, and the map from a flag set to its place that the loader keeps up to date.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use arc_swap::ArcSwap;
use dashmap::DashMap;
use futures_util::FutureExt as _;
use tokio::sync::{Notify, watch};
use tokio::task::JoinSet;

use crate::{
    poll::Waiter,
    ratelimit::Elapsed,
    source::BoxFuture,
    trace::{BackgroundSpan, Component, SharedTracer, SpanLink, ids_span},
};
use tracing::Instrument;

/// Why a requested check gave no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RefreshError {
    /// The pass that answers the call failed.
    #[error("refresh: the pass failed")]
    Pass,
    /// The pass sent nothing, as a store asked for a wait that ends then.
    #[error("refresh: waiting, as the store asked, until {until}")]
    Waiting {
        /// When the wait ends, in whole seconds.
        until: jiff::Timestamp,
    },
    /// The poll loop stopped before the pass ended.
    #[error("refresh: stopped")]
    Stopped,
}

/// How many finished passes the gate remembers the result of (`resultsKept`).
const RESULTS_KEPT: u64 = 64;

#[derive(Debug, Default)]
struct State {
    /// When a call last asked for a pass.
    asked_at: Option<Duration>,
    /// The number of the pass that answers the call of `asked_at`.
    asked_need: u64,
    /// The checks that asked for the next pass, which links to them (`lane.causes`).
    causes: Vec<SpanLink>,
    /// Passes begun.
    started: u64,
    /// Passes ended.
    finished: u64,
    /// Whether the last pass ended without a failure.
    last_ok: bool,
    /// Whether each of the last [`RESULTS_KEPT`] passes ended without a failure, one bit each (semaphore
    /// `lane.results`): no map under the lock that requests take.
    results: u64,
    stopped: bool,
    /// The last pass failed only because a store asked for a wait that ends then.
    waiting: Option<jiff::Timestamp>,
    reader: Reader,
}

/// Who reads the place.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Reader {
    #[default]
    Lane,
    /// The lane of the place ended and the next one has not begun a pass: a call fails at once.
    Lost,
    /// No lane looks at the place: a call finds nothing to wait for.
    Retired,
}

impl State {
    /// How a call ends when no pass will answer it.
    const fn cut_short(&self) -> Option<Result<(), RefreshError>> {
        match self.reader {
            Reader::Retired => Some(Ok(())),
            _ if self.stopped => Some(Err(RefreshError::Stopped)),
            Reader::Lost => Some(Err(RefreshError::Pass)),
            Reader::Lane => None,
        }
    }

    /// A pass begins; true when a call asked for it.
    const fn start(&mut self) -> bool {
        if matches!(self.reader, Reader::Lost) {
            self.reader = Reader::Lane;
        }
        let asked = self.asked_need > self.started;
        self.started = self.started.saturating_add(1);
        asked
    }

    /// The bit of the pass `number` in `results`: the passes that are kept have one each.
    fn bit(number: u64) -> u64 {
        1_u64.rotate_left(u32::try_from(number % RESULTS_KEPT).unwrap_or_default())
    }

    /// The result of the finished pass `number`; one too old to be kept answers with the last one (`lane.resultOf`).
    fn result_of(&self, number: u64) -> bool {
        if number.saturating_add(RESULTS_KEPT) > self.finished {
            self.results & Self::bit(number) != 0
        } else {
            self.last_ok
        }
    }
}

struct Inner {
    interval: Duration,
    clock: Arc<dyn Elapsed>,
    waiter: Arc<dyn Waiter>,
    wake: Arc<Notify>,
    state: Mutex<State>,
    progress: watch::Sender<()>,
}

/// The gate of the checks that clients ask for. Cloning shares the gate.
#[derive(Clone)]
pub struct Refresher(Arc<Inner>);

impl std::fmt::Debug for Refresher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Refresher")
            .field("interval", &self.0.interval)
            .finish_non_exhaustive()
    }
}

impl Refresher {
    /// A gate with the shortest time between two asked passes; zero asks without a limit. `clock` measures the
    /// interval, `waiter` waits for the end of the one that runs.
    #[must_use]
    pub fn new(interval: Duration, clock: Arc<dyn Elapsed>, waiter: Arc<dyn Waiter>) -> Self {
        Self::sharing(interval, clock, waiter, Arc::new(Notify::new()))
    }

    /// [`Refresher::new`] that wakes `wake` when a call asks for a pass: the gates of all places share one.
    #[must_use]
    pub fn sharing(
        interval: Duration,
        clock: Arc<dyn Elapsed>,
        waiter: Arc<dyn Waiter>,
        wake: Arc<Notify>,
    ) -> Self {
        let (progress, _) = watch::channel(());
        Self(Arc::new(Inner {
            interval,
            clock,
            waiter,
            wake,
            state: Mutex::new(State::default()),
            progress,
        }))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ask for a pass and wait for its end: a pass that starts after this call. It is asked on behalf of the span
    /// `cause` (`wakeFor`): the pass that answers links to it.
    ///
    /// # Errors
    /// [`RefreshError::Pass`] when the pass had failures, [`RefreshError::Stopped`] when the poll loop stopped.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    /// use semaffore_core::{TimerWaiter, Waiter};
    /// use semaffore_core::{Elapsed, Monotonic};
    /// use semaffore_core::Refresher;
    ///
    /// let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    /// let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    /// let gate = Refresher::new(Duration::ZERO, clock, waiter);
    /// gate.stop();
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// assert!(gate.refresh_for(None).await.is_err());
    /// # });
    /// ```
    pub async fn refresh_for(&self, cause: Option<SpanLink>) -> Result<(), RefreshError> {
        if self.state().reader == Reader::Retired {
            return Ok(());
        }
        let Some(need) = self.ask_in_turn(cause).await? else {
            return Ok(());
        };
        let mut progress = self.0.progress.subscribe();
        loop {
            {
                let state = self.state();
                if state.finished >= need {
                    let ok = state.result_of(need);
                    let failure = state
                        .waiting
                        .map_or(RefreshError::Pass, |until| RefreshError::Waiting { until });
                    return if ok { Ok(()) } else { Err(failure) };
                }
                if let Some(end) = state.cut_short() {
                    return end;
                }
            }
            if progress.changed().await.is_err() {
                return Err(RefreshError::Stopped);
            }
        }
    }

    /// `askInTurn`: ask now when no interval runs, else wait for its end and ask, or share the ask of a call that
    /// waited for the same end.
    /// None when the place retired during the wait: there is nothing to ask.
    async fn ask_in_turn(&self, cause: Option<SpanLink>) -> Result<Option<u64>, RefreshError> {
        // one guard for the ask and the subscription: a `retire`, a `stop` or a lost lane is either seen here or wakes
        // the wait
        let (slot, mut progress) = {
            let mut state = self.state();
            match self.ask_if_free_in(&mut state, cause)? {
                Ok(need) => return Ok(Some(need)),
                Err(_) if state.reader == Reader::Retired => return Ok(None),
                Err(slot) => (slot, self.0.progress.subscribe()),
            }
        };
        let delay = slot.saturating_sub(self.0.clock.elapsed());
        let mut interval = std::pin::pin!(self.0.waiter.wait(delay));
        loop {
            tokio::select! {
                () = &mut interval => break,
                changed = progress.changed() => {
                    let (stopped, reader) = {
                        let state = self.state();
                        (state.stopped, state.reader)
                    };
                    // a retired place is stopped too: it is done, not failed
                    if reader == Reader::Retired {
                        return Ok(None);
                    }
                    if changed.is_err() || stopped {
                        return Err(RefreshError::Stopped);
                    }
                    if reader == Reader::Lost {
                        return Err(RefreshError::Pass);
                    }
                }
            }
        }
        let mut state = self.state();
        if state.reader == Reader::Retired {
            return Ok(None);
        }
        if state.stopped {
            return Err(RefreshError::Stopped);
        }
        if state.asked_at.is_none_or(|at| at < slot) {
            let now = self.0.clock.elapsed().max(slot);
            return Ok(Some(self.ask(&mut state, now, cause)));
        }
        Ok(Some(state.asked_need))
    }

    /// `askFree`: ask now when no interval runs (the number of the pass), else the end of the interval. The guard of
    /// the caller holds the check of the interval and the ask together, so two callers cannot both find it free.
    fn ask_if_free_in(
        &self,
        state: &mut State,
        cause: Option<SpanLink>,
    ) -> Result<Result<u64, Duration>, RefreshError> {
        if state.stopped {
            return Err(RefreshError::Stopped);
        }
        if state.reader == Reader::Lost {
            return Err(RefreshError::Pass);
        }
        let now = self.0.clock.elapsed();
        let next = state
            .asked_at
            .and_then(|at| at.checked_add(self.0.interval))
            .filter(|next| *next > now);
        Ok(next.map_or_else(|| Ok(self.ask(state, now, cause)), Err))
    }

    /// `askPlace`: the pass that answers is the next one to begin; the poll loop wakes for it. Only the call that asks
    /// leaves its cause (a call that shares the ask adds none), in the same step as the ask: a pass that begins before
    /// it does not take it.
    fn ask(&self, state: &mut State, now: Duration, cause: Option<SpanLink>) -> u64 {
        keep_cause(&mut state.causes, cause);
        state.asked_at = Some(now);
        state.asked_need = state.started.saturating_add(1);
        self.0.wake.notify_one();
        state.asked_need
    }

    /// Resolves when a call asked for a pass (for the poll loop: run one now).
    pub async fn asked(&self) {
        self.0.wake.notified().await;
    }

    /// Whether a call asked for a pass that the poll loop has not begun.
    #[must_use]
    pub fn is_asked(&self) -> bool {
        let state = self.state();
        state.asked_need > state.started
    }

    /// The poll loop begins a pass. True when a call asked for this pass, decided in the same step: a call that comes
    /// later asks for the one after. The causes of the pass come with it and are forgotten here (`takeCauses`): one
    /// step, so an ask for the pass after it keeps its cause.
    #[must_use]
    pub fn begin(&self) -> (bool, Vec<SpanLink>) {
        let mut state = self.state();
        (state.start(), std::mem::take(&mut state.causes))
    }

    /// The poll loop ended a pass; `ok` tells that it had no failure.
    pub fn end(&self, ok: bool) {
        self.finish(ok, None);
    }

    /// The poll loop ended a pass that failed only as a store made it wait until `until`: the calls are told so.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    /// use semaffore_core::{Elapsed, Monotonic, Refresher, TimerWaiter, Waiter};
    ///
    /// let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    /// let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    /// let gate = Refresher::new(Duration::ZERO, clock, waiter);
    /// let _ = gate.begin();
    /// gate.end_waiting(jiff::Timestamp::UNIX_EPOCH);
    /// ```
    pub fn end_waiting(&self, until: jiff::Timestamp) {
        self.finish(false, Some(until));
    }

    fn finish(&self, ok: bool, waiting: Option<jiff::Timestamp>) {
        {
            let mut state = self.state();
            state.waiting = waiting;
            state.finished = state.finished.saturating_add(1);
            state.last_ok = ok;
            let bit = State::bit(state.finished);
            state.results = if ok {
                state.results | bit
            } else {
                state.results & !bit
            };
        }
        self.0.progress.send_replace(());
    }

    /// A pass that began did not end (its lane panicked): it ends as a failed pass.
    pub fn abandon(&self) {
        let running = {
            let state = self.state();
            state.started > state.finished
        };
        if running {
            self.end(false);
        }
    }

    /// The lane of the place ended: the pass it ran and every call that waits fail now, not at their bound, until the
    /// next [`Refresher::begin`].
    pub(crate) fn lose_reader(&self) {
        self.abandon();
        {
            let mut state = self.state();
            if state.reader == Reader::Lane {
                state.reader = Reader::Lost;
            }
        }
        self.0.progress.send_replace(());
    }

    /// No lane looks at this place: a call for it ends without a pass, one that already waits too.
    pub fn retire(&self) {
        self.state().reader = Reader::Retired;
        self.0.progress.send_replace(());
    }

    /// The poll loop stopped: waiting calls end with [`RefreshError::Stopped`].
    pub fn stop(&self) {
        self.state().stopped = true;
        self.0.progress.send_replace(());
    }
}

/// The longest a request waits for a check it asked for (`configsync.Wait`).
pub const WAIT: Duration = Duration::from_secs(2);

/// Where each flag set lives: the index of the place that holds its flag set file. The loader writes it after every
/// pass.
#[derive(Debug, Default)]
pub struct PlaceMap(ArcSwap<BTreeMap<String, usize>>);

impl PlaceMap {
    /// Replace the map.
    pub fn replace(&self, map: BTreeMap<String, usize>) {
        self.0.store(Arc::new(map));
    }

    /// The places of the named flag sets, each once, in order. A name that no place holds is left out.
    #[must_use]
    pub fn of(&self, names: &[String]) -> Vec<usize> {
        let map = self.0.load();
        let mut places: Vec<usize> = names.iter().filter_map(|n| map.get(n).copied()).collect();
        places.sort_unstable();
        places.dedup();
        places
    }
}

/// The gates of all places: one [`Refresher`] for each (semaphore `polling.lane`).
pub struct Places {
    // by place number: a changed source list swaps the whole map, so a check reads it without a lock
    refreshers: ArcSwap<BTreeMap<usize, Refresher>>,
    interval: Duration,
    clock: Arc<dyn Elapsed>,
    waiter: Arc<dyn Waiter>,
    map: Arc<PlaceMap>,
}

impl std::fmt::Debug for Places {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Places")
            .field("places", &self.refreshers.load().len())
            .finish_non_exhaustive()
    }
}

impl Places {
    /// `count` places, each with its own slot and `interval` between two asked passes.
    #[must_use]
    pub fn new(
        count: usize,
        interval: Duration,
        clock: &Arc<dyn Elapsed>,
        waiter: &Arc<dyn Waiter>,
    ) -> Self {
        // each place has its own wake: an ask for one place wakes the task of that place and no other
        let refreshers = (0..count)
            .map(|place| {
                let gate = Refresher::new(interval, Arc::clone(clock), Arc::clone(waiter));
                (place, gate)
            })
            .collect();
        Self {
            refreshers: ArcSwap::from_pointee(refreshers),
            interval,
            clock: Arc::clone(clock),
            waiter: Arc::clone(waiter),
            map: Arc::new(PlaceMap::default()),
        }
    }

    /// The map the loader keeps.
    #[must_use]
    pub fn map(&self) -> Arc<PlaceMap> {
        Arc::clone(&self.map)
    }

    /// The gate of one place.
    #[must_use]
    pub fn get(&self, place: usize) -> Option<Refresher> {
        self.refreshers.load().get(&place).cloned()
    }

    fn all(&self) -> Vec<(usize, Refresher)> {
        self.refreshers
            .load()
            .iter()
            .map(|(place, gate)| (*place, gate.clone()))
            .collect()
    }

    /// A gate for a place that the sources gained.
    pub fn add(&self, place: usize) {
        let gate = Refresher::new(
            self.interval,
            Arc::clone(&self.clock),
            Arc::clone(&self.waiter),
        );
        self.refreshers.rcu(|known| {
            let mut next = BTreeMap::clone(known);
            next.insert(place, gate.clone());
            next
        });
    }

    /// Drop the gate of a place that is gone; a call that waits on it is answered as done (semaphore: a retired lane
    /// answers `Refresh` with no error).
    pub fn remove(&self, place: usize) {
        let before = self.refreshers.rcu(|known| {
            let mut next = BTreeMap::clone(known);
            next.remove(&place);
            next
        });
        if let Some(gate) = before.get(&place) {
            gate.retire();
        }
    }

    /// The poll loop stopped.
    pub fn stop(&self) {
        self.all().iter().for_each(|(_, gate)| gate.stop());
    }

    /// Ask the places that hold `flag_sets` for a pass each and wait for all of them (`RefreshFiles`); every place when
    /// none of the flag sets has a place. The places wait for their own intervals, none for another. The call is on
    /// behalf of the span `cause`: the passes it asks for link to it.
    ///
    /// # Errors
    /// The error of the first place whose pass failed or that stopped.
    pub async fn refresh_for(
        &self,
        flag_sets: &[String],
        cause: Option<SpanLink>,
    ) -> Result<(), RefreshError> {
        let mut places = self.map.of(flag_sets);
        if places.is_empty() {
            places = self.refreshers.load().keys().copied().collect();
        }
        let mut calls = JoinSet::new();
        for place in places {
            if let Some(refresher) = self.get(place) {
                calls.spawn(async move { refresher.refresh_for(cause).await });
            }
        }
        let mut result = Ok(());
        while let Some(done) = calls.join_next().await {
            match done {
                Ok(Ok(())) => {}
                Ok(Err(err)) => result = result.and(Err(err)),
                Err(ended) => {
                    // a panic's payload is dropped where its panicking `Drop` is caught
                    let _ = ended.try_into_panic().map(crate::guard::discard_panic);
                    result = result.and(Err(RefreshError::Pass));
                }
            }
        }
        result
    }
}

/// What a request that is behind asks of the relay: look at the flag sources now, and wait for it, but only so long
/// (`configsync.Gate.CheckNow`). The HTTP adapter owns no gate: it holds this port.
pub trait ConfigCheck: std::fmt::Debug + Send + Sync {
    /// Ask for a check of the places of the named flag sets that starts after this call and wait for it, at most the
    /// bound. `slot` is the stable identity of what is asked (the flag set name, and `""` for the merged public flag
    /// set, whose members change): the checks of one slot keep the minimum interval between them whatever the names. True when a check that started after the call ended without a failure; false when the wait ended first
    /// or the check failed. The caller answers with what the relay holds then, whatever this says (semaphore never
    /// answers an error for it).
    fn check_now(&self, slot: &str, flag_sets: &[String]) -> BoxFuture<'_, bool>;

    /// [`ConfigCheck::check_now`] for a request whose span is `cause`: the check links to it (`Gate.cause`).
    fn check_for(
        &self,
        slot: &str,
        flag_sets: &[String],
        cause: Option<SpanLink>,
    ) -> BoxFuture<'_, bool> {
        let _ = cause;
        self.check_now(slot, flag_sets)
    }
}

/// The most requests one check or one pass links to (`maxCauseLinks`).
const MAX_CAUSE_LINKS: usize = 8;

fn keep_cause(causes: &mut Vec<SpanLink>, cause: Option<SpanLink>) {
    if let Some(cause) = cause
        && causes.len() < MAX_CAUSE_LINKS
    {
        causes.push(cause);
    }
}

/// The slot of one flag set in the gate: the end of its last check's interval and the check that waits for it
/// (`configsync.slot`).
#[derive(Debug, Default)]
struct Slot {
    next: Option<Arc<Round>>,
    last: Option<Duration>,
}

/// One check that waits for its slot, or runs (`configsync.round`). Whoever claims it first starts the check; the
/// others wait for its result.
#[derive(Debug)]
struct Round {
    at: Duration,
    claimed: AtomicBool,
    result: watch::Sender<Option<bool>>,
    /// The requests that joined before the check started.
    causes: Mutex<Vec<SpanLink>>,
}

/// What the task of one check holds.
struct Job {
    places: Arc<Places>,
    timer: Arc<dyn Waiter>,
    bound: Duration,
    tracer: Option<SharedTracer>,
    round: Arc<Round>,
}

impl Job {
    /// One check, a root span that links the requests which waited for its slot (`Gate.check`). It is background work:
    /// it ends with its pass or at its own bound, whether or not a request still waits for it.
    async fn run(self, names: Vec<String>, mut stopping: watch::Receiver<bool>) {
        let checked = tokio::select! {
            biased;
            // told to stop, or the gate is gone
            _ = stopping.wait_for(|stop| *stop) => false,
            checked = AssertUnwindSafe(self.check(&names)).catch_unwind() => checked.unwrap_or_else(|payload| {
                crate::guard::discard_panic(payload);
                tracing::error!("a flag source check panicked");
                false
            }),
        };
        self.round.result.send_replace(Some(checked));
    }

    async fn check(&self, names: &[String]) -> bool {
        let span = self.tracer.as_ref().map(|tracer| {
            let causes = self
                .round
                .causes
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            BackgroundSpan::start_linked(
                Some(tracer),
                Component::ConfigSync,
                "check",
                &causes,
                "check failed",
            )
        });
        let cause = span.as_ref().and_then(|span| span.trace().link());
        // the lines of this check carry the IDs of its span
        let checking = self
            .places
            .refresh_for(names, cause)
            .instrument(ids_span(cause));
        let ok = tokio::select! {
            done = checking => done.is_ok(),
            () = self.timer.wait(self.bound) => false,
        };
        if let Some(span) = span {
            span.finish(!ok);
        }
        ok
    }
}

/// The [`Places`] behind the gate of the flag sets (`configsync.Gate`).
///
/// Each flag set has its own slot, at least `interval` between two checks of one flag set, and requests of a flag set
/// that arrive before its next check starts share it; the places keep their own interval below it (`RefreshFiles`).
/// The wait is bounded.
pub struct BoundedCheck {
    places: Arc<Places>,
    bound: Duration,
    timer: Arc<dyn Waiter>,
    slot_timer: Arc<dyn Waiter>,
    clock: Arc<dyn Elapsed>,
    interval: Duration,
    // requests write it: sharded, and no guard of it is held across a wait
    slots: DashMap<String, Slot>,
    tracer: Option<SharedTracer>,
    // each check that runs holds a receiver: `true`, or the drop of the gate, ends it, and no request takes a lock
    stopping: watch::Sender<bool>,
}

impl BoundedCheck {
    /// A check through `places` that stops waiting after `bound`, measured by `timer`; the checks of one flag set are
    /// `interval` apart, measured by `clock`, and a request waits for its slot on `slot_timer`.
    #[must_use]
    pub fn new(
        places: Arc<Places>,
        bound: Duration,
        (timer, slot_timer): (Arc<dyn Waiter>, Arc<dyn Waiter>),
        clock: Arc<dyn Elapsed>,
        interval: Duration,
    ) -> Self {
        Self {
            places,
            bound,
            timer,
            slot_timer,
            clock,
            interval,
            slots: DashMap::new(),
            tracer: None,
            stopping: watch::Sender::new(false),
        }
    }

    /// The checks that run.
    #[must_use]
    pub fn running(&self) -> usize {
        self.stopping.receiver_count()
    }

    /// End the checks that run and wait until they have ended; a check asked for later ends at once. A drop of the
    /// gate ends them too, without the wait.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    /// use semaffore_core::{TimerWaiter, Waiter};
    /// use semaffore_core::{Elapsed, Monotonic};
    /// use semaffore_core::{BoundedCheck, Places};
    ///
    /// let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    /// let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    /// let places = Arc::new(Places::new(1, Duration::ZERO, &clock, &waiter));
    /// let second = Duration::from_secs(1);
    /// let check = BoundedCheck::new(places, second, (waiter.clone(), waiter), clock, second);
    /// let _stopped = async move {
    ///     check.stop().await;
    ///     assert_eq!(check.running(), 0);
    /// };
    /// ```
    pub async fn stop(&self) {
        self.stopping.send_replace(true);
        self.stopping.closed().await;
    }

    /// Start a `configsync check` root span for each check that runs.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    /// use semaffore_core::{TimerWaiter, Waiter};
    /// use semaffore_core::{Elapsed, Monotonic};
    /// use semaffore_core::{BoundedCheck, Places};
    ///
    /// let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    /// let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    /// let places = Arc::new(Places::new(1, Duration::ZERO, &clock, &waiter));
    /// let second = Duration::from_secs(1);
    /// let check = BoundedCheck::new(places, second, (waiter.clone(), waiter), clock, second);
    /// let _untraced = check.with_tracer(None);
    /// ```
    #[must_use]
    pub fn with_tracer(mut self, tracer: Option<SharedTracer>) -> Self {
        self.tracer = tracer;
        self
    }

    /// `join`: the check the request waits for, and how long until its slot. A check that has not started is shared.
    fn join(&self, flag_set: &str) -> (Arc<Round>, Duration) {
        let now = self.clock.elapsed();
        // `forgetIdle`: a slot with no check waiting and its interval over holds nothing. Only a new name makes the map
        // grow, so only a new name pays for the walk over it.
        if !self.slots.contains_key(flag_set) {
            self.slots.retain(|_, slot| {
                slot.next.is_some()
                    || slot
                        .last
                        .is_some_and(|last| last.saturating_add(self.interval) > now)
            });
        }
        // the entry holds the lock of its shard: two callers cannot make two rounds of one slot
        let round = {
            let mut slot = self.slots.entry(flag_set.to_owned()).or_default();
            let at = slot
                .last
                .map(|last| last.saturating_add(self.interval))
                .filter(|end| *end > now)
                .unwrap_or(now);
            Arc::clone(slot.next.get_or_insert_with(|| {
                Arc::new(Round {
                    at,
                    claimed: AtomicBool::new(false),
                    result: watch::channel(None).0,
                    causes: Mutex::new(Vec::new()),
                })
            }))
        };
        let delay = round.at.saturating_sub(now);
        (round, delay)
    }

    /// `claim`: the first request to claim the round ends the wait of the slot and starts the interval of the next
    /// check, in one step. True for that request.
    fn claim(&self, flag_set: &str, round: &Arc<Round>) -> bool {
        if round.claimed.swap(true, Ordering::SeqCst) {
            return false;
        }
        let now = self.clock.elapsed();
        let mut slot = self.slots.entry(flag_set.to_owned()).or_default();
        if slot
            .next
            .as_ref()
            .is_some_and(|next| Arc::ptr_eq(next, round))
        {
            slot.next = None;
        }
        slot.last = Some(now);
        true
    }

    /// The check of a flag set (the merged public one names every keyless set, and has one slot, as Go's `""`): wait for
    /// the slot, claim the round, and wait for its check.
    async fn check_flag_set(
        &self,
        (slot, names): (&str, &[String]),
        (round, delay): (&Arc<Round>, Duration),
        cause: Option<SpanLink>,
    ) -> bool {
        // no lock for a request with no span; `claimed` is read under the lock, so that the check that takes the
        // links after its claim has every link that was kept
        if let Some(cause) = cause {
            let mut causes = round.causes.lock().unwrap_or_else(PoisonError::into_inner);
            if !round.claimed.load(Ordering::SeqCst) {
                keep_cause(&mut causes, Some(cause));
            }
        }
        if !delay.is_zero() {
            self.slot_timer.wait(delay).await;
        }
        if self.claim(slot, round) {
            self.start_check(round, names);
        }
        let mut result = round.result.subscribe();
        result
            .wait_for(Option::is_some)
            .await
            .is_ok_and(|done| *done == Some(true))
    }
}

impl BoundedCheck {
    fn start_check(&self, round: &Arc<Round>, names: &[String]) {
        let job = Job {
            places: Arc::clone(&self.places),
            timer: Arc::clone(&self.timer),
            bound: self.bound,
            tracer: self.tracer.clone(),
            round: Arc::clone(round),
        };
        // the receiver is taken here, so that a stop waits for a check that has not been polled yet
        tokio::spawn(job.run(names.to_vec(), self.stopping.subscribe()));
    }
}

impl std::fmt::Debug for BoundedCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoundedCheck")
            .field("bound", &self.bound)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

impl ConfigCheck for BoundedCheck {
    fn check_now(&self, slot: &str, flag_sets: &[String]) -> BoxFuture<'_, bool> {
        self.check_for(slot, flag_sets, None)
    }

    fn check_for(
        &self,
        slot: &str,
        flag_sets: &[String],
        cause: Option<SpanLink>,
    ) -> BoxFuture<'_, bool> {
        let slot = slot.to_owned();
        let flag_sets = flag_sets.to_vec();
        Box::pin(async move {
            let (round, delay) = self.join(&slot);
            let bound = self.timer.wait(self.bound);
            tokio::select! {
                ok = self.check_flag_set((&slot, &flag_sets), (&round, delay), cause) => ok,
                () = bound => false,
            }
        })
    }
}
