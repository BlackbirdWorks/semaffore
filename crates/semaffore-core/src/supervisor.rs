//! The lanes of the poll loop as tasks (semaphore `polling.laneSet`, `Source.Run`).
//!
//! Every place is looked at by a lane of its own, and a lane is its own spawned task: its pass, its wait with its own
//! jitter and backoff, its own failures. A lane that does CPU work (decoding a large flag file) or blocks its thread
//! holds no other lane, and the lanes run on all the worker threads of the runtime.
//!
//! The supervisor owns the [`JoinSet`] of the lanes. A lane delivers what its pass read over a bounded channel, the
//! supervisor merges the answers in the order of the configuration ([`Gather`]), and then lets the lane go on. A lane
//! that panics in a pass is caught inside its own task (Go `lane.guardedPass`): the pass is a failed pass of its place
//! and the lane goes on with the state it holds, so what it served stays served and its backoff grows. The stop reaches
//! every lane; they are joined within [`JOIN_BOUND`], what is left is aborted and given one more [`JOIN_BOUND`], and a
//! lane that still does not end (a blocked thread cannot be aborted) is left behind and counted: the stop is bounded.

use crate::{
    Elapsed, Monotonic,
    guard::{guarded, guarded_call, pause},
    source::BoxFuture,
};
use semaffore_config::MIN_POLL_INTERVAL;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::{AbortHandle, Id, JoinError, JoinSet};

use crate::{
    RebuiltSets, Restored, Watched,
    cache::SnapshotCache,
    lanes::{Coverage, Gather, LaneKey, LaneOut, Listing, source_name},
    loader::DefaultSet,
    loader::Loader,
    loader::PassReport,
    loader::ReloadedPlaces,
    loader::Unconfirmed,
    poll::{PollSettings, Spread, Waiter},
    refresh::{Places, Refresher},
    report::{IncompleteSource, PlaceReport},
};

/// The longest the stop waits for the lanes to end before it aborts what is left.
pub const JOIN_BOUND: Duration = Duration::from_secs(5);

/// The wait before a lane is started again, doubled for each end in a row (semaphore has no such state: its lanes are
/// goroutines that recover every panic).
const RESTART_WAIT: Duration = Duration::from_secs(1);

/// The wait before the restart that follows `ends` ends in a row, at most the poll interval.
fn restart_wait(ends: u32, settings: &PollSettings) -> Duration {
    RESTART_WAIT
        .saturating_mul(2_u32.saturating_pow(ends))
        .min(settings.interval.max(RESTART_WAIT))
}

/// What every lane shares.
struct Env {
    settings: PollSettings,
    waiter: Arc<dyn Waiter>,
    bound: Arc<dyn Waiter>,
    places: Option<Arc<Places>>,
    /// The time since the start of the relay: one origin for every lane, whenever it begins.
    since_start: Arc<dyn Elapsed>,
}

/// What a lane delivers at the end of a pass, with the way back to tell the lane it was merged.
struct Sent {
    key: LaneKey,
    out: LaneOut,
    /// Whether the pass panicked or was abandoned: it offered nothing.
    failed: bool,
    merged: oneshot::Sender<Option<LaneOut>>,
}

/// What one lane task owns.
struct Tools {
    gather: Arc<Gather>,
    env: Arc<Env>,
    out: mpsc::Sender<Sent>,
    stop: watch::Receiver<bool>,
    /// A change of the source list asks every place that stays for a pass.
    wake: Arc<Notify>,
    /// What a reload made of the flag set `default`: only the lane of that flag set is told.
    definition: watch::Receiver<Option<DefaultSet>>,
    /// The lane delivered an answer, so a failed pass can say the place is incomplete without losing what it serves.
    answered: bool,
    /// The failure of the place was delivered and no pass ended well since (Go `laneView.failed`): said once.
    failed_sent: bool,
}

/// How the pass of a lane ended.
enum Ended {
    Done(PassReport),
    /// The pass ran past its bound: a failed pass, the lane goes on at its next tick.
    Failed,
    /// The lane stops.
    Stopped,
}

/// Resolves when the stop is told (also when its sender is gone).
async fn halted(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopped| *stopped).await;
}

fn gate_of(lane: &Loader, env: &Env) -> Option<Refresher> {
    lane.lane_place()
        .and_then(|place| env.places.as_ref().and_then(|places| places.get(place)))
}

/// One pass of a lane, bounded. A panic of the pass is a failed pass (Go `lane.guardedPass`): the loader stays with the
/// lane, so the flag sets it served stay served.
async fn bounded_pass(lane: &mut Loader, tools: &mut Tools) -> Ended {
    let limit = tools.env.settings.pass_timeout();
    let abandoned = AtomicBool::new(false);
    let bound = tools.env.bound.wait(limit);
    // boxed as `dyn` so that the compiler proves `Send` here: proved from the spawn of the lane, the chain of nested
    // async bodies is deeper than the recursion limit
    let pass: BoxFuture<'_, PassReport> = Box::pin(lane.marked_pass(&abandoned));
    tokio::select! {
        done = AssertUnwindSafe(pass).catch_unwind() => done.map_or_else(
            |payload| {
                crate::guard::discard_panic(payload);
                tracing::error!("a flag source pass panicked; the previous state stays");
                Ended::Failed
            },
            Ended::Done,
        ),
        // the mark is set before the pass is dropped
        () = async {
            bound.await;
            abandoned.store(true, Ordering::SeqCst);
        } => {
            tracing::warn!("a flag source pass was abandoned at its bound; the previous state stays");
            Ended::Failed
        }
        () = halted(&mut tools.stop) => Ended::Stopped,
    }
}

/// What became of an answer that was handed to the supervisor.
enum Merge {
    /// Merged; holds the answer as merged when that is not the one that was sent.
    Done(Option<Box<LaneOut>>),
    /// The publication panicked: what is served did not change.
    Lost,
    /// The lane stops.
    Stopped,
}

/// Hand the answer of the pass to the supervisor and wait until it is merged.
async fn deliver(lane: &mut Loader, tools: &mut Tools) -> Merge {
    let (Some(key), Some(out)) = (lane.lane_key().cloned(), lane.take_out()) else {
        return Merge::Done(None);
    };
    tools.answered = true;
    tools.failed_sent = false;
    let merge = send_out(key, out, false, tools).await;
    if let Merge::Done(Some(merged)) = &merge {
        lane.answered(merged);
    }
    merge
}

/// A pass that panicked or ran past its bound is a failed pass of its place (Go `merged.failed`): the flag sets the
/// lane served stay served and the place shows as degraded; a lane that never answered reports its first look as ended
/// with a failure, so the start does not wait on it and the readiness says the place is unread.
async fn deliver_failure(lane: &Loader, tools: &mut Tools) -> bool {
    let Some(key) = lane.lane_key().cloned() else {
        return true;
    };
    if tools.failed_sent {
        return true;
    }
    tools.failed_sent = true;
    // what the merge holds, not what the lane sent last: it has the keys in force, also those of a reload that the lane
    // never looked at, and nothing of an answer that was dropped
    let held = tools.answered.then(|| tools.gather.answer_of(&key));
    let mut out = failed_answer(&key, held.flatten());
    // what was kept since it was delivered is what the place served, not a build that waits for a merge
    lane.forget_committed(&mut out);
    !matches!(send_out(key, out, true, tools).await, Merge::Stopped)
}

/// The code of a place whose lane task ended and was not started again yet.
const NO_READER: &str = "reader-ended";

/// What stands for a pass of the place `key` that gave no answer: what the merge `held` of it, told as incomplete.
fn failed_answer(key: &LaneKey, held: Option<LaneOut>) -> LaneOut {
    let mut out = held.map_or_else(
        || LaneOut {
            listed: crate::lanes::Listed::Nothing,
            entries: Vec::new(),
            modified: BTreeMap::new(),
            unread: true,
            degraded: true,
            incomplete: true,
            missed: crate::lanes::Missed::Place,
            coverage: Coverage::Part,
            listing: Listing::Failed,
            set_files: None,
            skipped: BTreeSet::new(),
            twice: Vec::new(),
            report: PlaceReport::default(),
        },
        |held| LaneOut {
            degraded: true,
            incomplete: true,
            missed: crate::lanes::Missed::Place,
            coverage: Coverage::Part,
            report: PlaceReport {
                start_cut: None,
                // a lane answers, so the place has a reader again
                incomplete: held
                    .report
                    .incomplete
                    .into_iter()
                    .filter(|source| source.code != NO_READER)
                    .collect(),
                ..held.report
            },
            ..held
        },
    );
    // a pass of this definition ended: what is held takes its added keys (the merge still keeps them from content that
    // was read from the files of an earlier one)
    if let LaneKey::Default(block) = key {
        out.rekey_served(&block.api_keys, None);
    }
    out
}

/// Send `out` and wait for the merge.
async fn send_out(key: LaneKey, out: LaneOut, failed: bool, tools: &mut Tools) -> Merge {
    let (merged, wait) = oneshot::channel();
    let sent = Sent {
        key,
        out,
        failed,
        merged,
    };
    tokio::select! {
        sent = tools.out.send(sent) => { if sent.is_err() { return Merge::Stopped; } }
        () = halted(&mut tools.stop) => return Merge::Stopped,
    }
    tokio::select! {
        answer = wait => answer.map_or(Merge::Lost, |merged| Merge::Done(merged.map(Box::new))),
        () = halted(&mut tools.stop) => Merge::Stopped,
    }
}

/// Take over what a reload made of the flag set `default` since the last pass. A pass that ends before this delivered
/// an answer for the old definition, which the gather drops.
fn follow_definition(lane: &mut Loader, tools: &mut Tools) {
    if !tools.definition.has_changed().unwrap_or(false) {
        return;
    }
    let Some(default) = tools.definition.borrow_and_update().clone() else {
        return;
    };
    tools.failed_sent = false;
    lane.redefine(default);
}

/// A round that was begun at its place. A panic that unwinds through it ends the round as failed, so the place does
/// not stay one pass behind.
struct Begun<'a>(Option<&'a Refresher>);

impl Drop for Begun<'_> {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(gate) = self.0
        {
            gate.abandon();
        }
    }
}

/// The pass about to run answers what was asked of this place.
fn begin_asked(lane: &mut Loader, gate: &Refresher) {
    let (asked, causes) = gate.begin();
    if asked {
        lane.forget_missing();
    }
    lane.link_next_pass(causes);
}

/// No further pass answers an ask of this place.
fn stop_gate(gate: Option<&Refresher>) {
    if let Some(gate) = gate {
        gate.stop();
    }
}

/// A pass of the lane told to its place. `None` when the lane stopped, else whether the pass had failures.
async fn gated_pass(
    lane: &mut Loader,
    tools: &mut Tools,
    gate: Option<&Refresher>,
) -> Option<bool> {
    follow_definition(lane, tools);
    lane.keep(&tools.gather);
    if let Some(gate) = gate {
        begin_asked(lane, gate);
    }
    let _begun = Begun(gate);
    let failed = match bounded_pass(lane, tools).await {
        Ended::Done(report) => {
            let merge = deliver(lane, tools).await;
            if matches!(merge, Merge::Stopped) {
                stop_gate(gate);
                return None;
            }
            lane.keep(&tools.gather);
            report.failures > 0 || matches!(merge, Merge::Lost)
        }
        Ended::Failed => {
            if !deliver_failure(lane, tools).await {
                stop_gate(gate);
                return None;
            }
            true
        }
        Ended::Stopped => {
            stop_gate(gate);
            return None;
        }
    };
    if let Some(gate) = gate {
        match lane.held_only().filter(|_| failed) {
            Some(until) => gate.end_waiting(until),
            None => gate.end(!failed),
        }
    }
    Some(failed)
}

/// The task of one lane: a pass, then a wait, until it is told to stop.
async fn run_lane(mut lane: Loader, mut tools: Tools, mut spread: Spread) {
    // the lane and what it holds are borrowed, so a panic outside a pass starts its loop again with them
    while guarded(
        "flag source lane",
        lane_rounds(&mut lane, &mut tools, &mut spread),
    )
    .await
    .is_none()
    {
        let interval = tools.env.settings.delay(1, spread.next_unit());
        let waiter = Arc::clone(&tools.env.waiter);
        tokio::select! {
            () = pause("flag source lane", waiter.as_ref(), interval) => {}
            () = halted(&mut tools.stop) => return,
        }
    }
}

/// What the wait after a pass depends on.
#[derive(Default)]
struct PassCounts {
    failures: u32,
    // also the passes that only the request limit cut, which are no failures: the start waits for them all the same
    passes: u32,
    // the pass that runs next was scheduled by a retry of the start
    retried: bool,
    // the end of the asked wait that was told last: one line for each wait
    told: Option<jiff::Timestamp>,
}

impl PassCounts {
    /// The wait before the next scheduled pass, after one that `failed` or not.
    fn delay_after(
        &mut self,
        failed: bool,
        lane: &Loader,
        env: &Env,
        spread: &mut Spread,
    ) -> Duration {
        self.failures = match (failed, self.retried) {
            (false, _) => 0,
            // the retries of the start do not count towards the backoff
            (true, true) => self.failures.max(1),
            (true, false) => self.failures.saturating_add(1),
        };
        self.passes = self.passes.saturating_add(1);
        let unit = spread.next_unit();
        let mut delay = env.settings.delay(self.failures, unit);
        if self.passes == 1 && !failed {
            let phase = env.settings.start_phase(spread.next_unit());
            delay = delay
                .saturating_sub(phase)
                .max(MIN_POLL_INTERVAL.min(delay));
        }
        // with the jitter turned off the retries of the start are exact too
        let exact = env.settings.jitter <= 0.0;
        let spent = env.since_start.elapsed();
        let retry = lane.start_retry(self.passes, if exact { 1.0 } else { unit }, spent);
        self.retried = retry.is_some();
        let delay = retry.map_or(delay, |retry| retry.min(delay));
        // a wait that the store asked for has no cap (semaphore `waitAsked`)
        self.asked(lane, spent)
            .map_or(delay, |asked| delay.max(asked))
    }

    /// What is left of a wait that a store of the lane asked for, told once for each wait (semaphore `logAsked`).
    fn asked(&mut self, lane: &Loader, spent: Duration) -> Option<Duration> {
        let asked = lane.asked_wait()?;
        if self.told.replace(asked.until) != Some(asked.until) {
            let (source, until) = (lane.places_told(), asked.until);
            if lane.outlasts_start(asked.left, spent) {
                tracing::warn!(source = %source, until = %until, "flag source: waiting, as its store asked, past the start deadline: the start fails at startTimeout if nothing of this source was read or restored");
            } else {
                tracing::warn!(source = %source, until = %until, "flag source: waiting, as its store asked");
            }
        }
        Some(asked.left)
    }
}

/// The passes and waits of one lane, until it is told to stop.
async fn lane_rounds(lane: &mut Loader, tools: &mut Tools, spread: &mut Spread) {
    let gate = gate_of(lane, &tools.env);
    let mut schedule = PassCounts::default();
    // another place may release what a build of this lane lost to: it is served at once, so it is kept at once
    let notice = lane.lane_place().map(|place| tools.gather.notice(place));
    let waiter = Arc::clone(&tools.env.waiter);
    let slow_read_ended = lane.slow_read_ended();
    loop {
        let Some(failed) = gated_pass(lane, tools, gate.as_ref()).await else {
            return;
        };
        let delay = schedule.delay_after(failed, lane, &tools.env, spread);
        // The interval is counted from the end of the scheduled pass: an asked pass never pushes the deadline later, so
        // steady asks for this place cannot starve its own scheduled reads.
        let due = tokio::time::Instant::now()
            .checked_add(delay)
            .unwrap_or_else(tokio::time::Instant::now);
        let mut sleep = waiter.wait(delay);
        loop {
            tokio::select! {
                // another lane of the connection may have been asked to wait since this wait began
                () = &mut sleep => match schedule.asked(lane, tools.env.since_start.elapsed()) {
                    Some(left) => sleep = waiter.wait(left),
                    None => break,
                },
                // its answer is applied at once, with no new request
                () = slow_read_ended.notified() => break,
                () = async {
                    match &notice {
                        Some(notice) => notice.notified().await,
                        None => std::future::pending().await,
                    }
                } => lane.keep(&tools.gather),
                () = async {
                    match &gate {
                        Some(gate) => gate.asked().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if gate.as_ref().is_some_and(Refresher::is_asked)
                        && gated_pass(lane, tools, gate.as_ref()).await.is_none()
                    {
                        return;
                    }
                    sleep = waiter.wait(due.saturating_duration_since(tokio::time::Instant::now()));
                }
                () = tools.wake.notified() => break,
                () = halted(&mut tools.stop) => return,
            }
        }
    }
}

/// A lane that runs, as the supervisor knows it.
struct Entry {
    stop: watch::Sender<bool>,
    /// None while the task of the lane ended and its restart waits.
    task: Option<(Id, AbortHandle)>,
    /// How often the task of this place ended without being told to.
    ends: u32,
    /// The same, since the last pass that read everything: what the wait before a restart grows with.
    ends_in_a_row: u32,
    gate: Option<Refresher>,
    key: Option<LaneKey>,
    place: Option<usize>,
    wake: Arc<Notify>,
    definition: watch::Sender<Option<DefaultSet>>,
}

/// The count of the lanes (`semaffore.flagsource.lanes` and `semaffore.flagsource.lanes.started`).
///
/// ```
/// let count = semaffore_core::LaneCount::default();
/// assert_eq!((count.live(), count.started()), (0, 0));
/// ```
#[derive(Debug, Clone, Default)]
pub struct LaneCount {
    live: Arc<watch::Sender<usize>>,
    started: Arc<AtomicU64>,
}

impl LaneCount {
    /// The lanes that run now.
    #[must_use]
    pub fn live(&self) -> usize {
        *self.live.borrow()
    }

    /// [`LaneCount::live`] as it changes.
    ///
    /// ```
    /// let mut live = semaffore_core::LaneCount::default().watch_live();
    /// assert_eq!(*live.borrow_and_update(), 0);
    /// ```
    #[must_use]
    pub fn watch_live(&self) -> watch::Receiver<usize> {
        self.live.subscribe()
    }

    /// The lane tasks that were spawned so far (a lane started again after a panic counts again).
    #[must_use]
    pub fn started(&self) -> u64 {
        self.started.load(Ordering::SeqCst)
    }
}

struct Supervisor {
    env: Arc<Env>,
    spread: Spread,
    gather: Arc<Gather>,
    out: mpsc::Sender<Sent>,
    set: JoinSet<()>,
    running: Vec<Entry>,
    count: LaneCount,
    /// The waits of the restarts, each gives its place number.
    restarts: FuturesUnordered<BoxFuture<'static, usize>>,
    /// What the restore gave each lane that no place has confirmed yet: a lane that is started again gets it.
    restored: Vec<(LaneKey, Unconfirmed)>,
}

impl Supervisor {
    fn spawn_lane(&mut self, lane: Loader) {
        let entry = self.spawned(lane, false);
        self.running.push(entry);
        self.note_live();
    }

    /// Spawn the task of `lane`; `answered` says that the merge holds an answer of its place already.
    fn spawned(&mut self, lane: Loader, answered: bool) -> Entry {
        let gate = gate_of(&lane, &self.env);
        let (stop, stopped) = watch::channel(false);
        let (key, place) = (lane.lane_key().cloned(), lane.lane_place());
        let wake = Arc::new(Notify::new());
        let (definition, defined) = watch::channel(None);
        let tools = Tools {
            env: Arc::clone(&self.env),
            out: self.out.clone(),
            stop: stopped,
            wake: Arc::clone(&wake),
            definition: defined,
            gather: Arc::clone(&self.gather),
            answered,
            failed_sent: false,
        };
        let spread = self.spread.fork();
        let abort = self.set.spawn(run_lane(lane, tools, spread));
        self.count.started.fetch_add(1, Ordering::SeqCst);
        Entry {
            stop,
            task: Some((abort.id(), abort)),
            ends: 0,
            ends_in_a_row: 0,
            gate,
            key,
            place,
            wake,
            definition,
        }
    }

    /// The lane tasks that have not ended, those left behind at a reload too: the set holds each until it is joined.
    fn note_live(&self) {
        self.count.live.send_replace(self.set.len());
    }

    /// A lane task ended. One that was not told to is started again after a wait: a place is never left unread.
    fn joined(&mut self, ended: Result<(Id, ()), JoinError>) {
        let (id, panicked) = match ended {
            Ok((id, ())) => (id, false),
            Err(error) => {
                let id = error.id();
                (
                    id,
                    error
                        .try_into_panic()
                        .map(crate::guard::discard_panic)
                        .is_ok(),
                )
            }
        };
        // before the lane is looked for: one that was left behind is no longer in `running`
        self.note_live();
        let ended = self
            .running
            .iter_mut()
            .find(|entry| entry.task.as_ref().is_some_and(|(of, _)| *of == id));
        let Some(entry) = ended else {
            return;
        };
        entry.task = None;
        entry.ends = entry.ends.saturating_add(1);
        let wait = restart_wait(entry.ends_in_a_row, &self.env.settings);
        entry.ends_in_a_row = entry.ends_in_a_row.saturating_add(1);
        let (Some(key), Some(place)) = (entry.key.clone(), entry.place) else {
            return;
        };
        let source = source_name(&key);
        let restarts = entry.ends;
        // before the lines and the publication, each of which may panic: the restart must not depend on them
        if let Some(gate) = &entry.gate {
            gate.lose_reader();
        }
        self.queue_restart(place, wait);
        if panicked {
            tracing::error!(source = %source, restarts, "a flag source lane task panicked outside a pass and ended; it is started again");
        } else {
            tracing::error!(source = %source, restarts, "a flag source lane task ended without being told to; it is started again");
        }
        tracing::warn!(source = %source, wait = ?wait, "a flag source has no reader until it is started again");
        self.tell_no_reader(&key, source);
    }

    /// Start the lane of `place` again after `wait`.
    fn queue_restart(&self, place: usize, wait: Duration) {
        let waiter = Arc::clone(&self.env.waiter);
        self.restarts.push(Box::pin(async move {
            pause("flag source supervisor", waiter.as_ref(), wait).await;
            place
        }));
    }

    /// Drop what was restored for the flag set files that a place has confirmed since.
    fn forget_confirmed(&mut self) {
        if self.restored.is_empty() {
            return;
        }
        let ghosts = self.gather.unconfirmed();
        self.restored.retain_mut(|(_, kept)| kept.retain(&ghosts));
    }

    /// The place `key` shows as incomplete: what it served stays served.
    fn tell_no_reader(&self, key: &LaneKey, source: String) {
        let mut out = failed_answer(key, self.gather.answer_of(key));
        out.report.listing_error = None;
        out.report.incomplete = vec![IncompleteSource {
            source,
            code: NO_READER,
            detail: "the task that reads the source ended; it is started again".to_owned(),
        }];
        let _ = self.gather.publish_failed(key, out);
    }

    /// The wait of a restart is over: a new lane takes the place, holding what the merge serves of it. A place that a
    /// reload removed meanwhile is left alone.
    fn restart(&mut self, template: &Loader, place: usize) {
        let waits = |entry: &Entry| entry.task.is_none() && entry.place == Some(place);
        let Some(position) = self.running.iter().position(waits) else {
            return;
        };
        let Some(key) = self
            .running
            .get(position)
            .and_then(|entry| entry.key.clone())
        else {
            return;
        };
        let held = self.gather.answer_of(&key);
        let mut lane = template.lane_of(key.clone(), place);
        lane.take_held(self.gather.served_by(&key));
        if let Some((_, kept)) = self.restored.iter().find(|(of, _)| *of == key) {
            lane.take_unconfirmed(kept, &self.gather.unconfirmed());
        }
        // a listing that fails keeps what was published after the last one; a place never read has nothing to keep
        if let Some(held) = held.as_ref().filter(|held| !held.unread) {
            lane.answered(held);
            lane.mark_place_read();
        }
        self.gather.lane_restarted(&key);
        let mut entry = self.spawned(lane, held.is_some());
        if let Some(old) = self.running.get_mut(position) {
            (entry.ends, entry.ends_in_a_row) = (old.ends, old.ends_in_a_row);
            *old = entry;
        }
        self.note_live();
    }

    /// A pass of the place `key` read everything.
    fn read_well(&mut self, key: &LaneKey) {
        let entry = self
            .running
            .iter_mut()
            .find(|entry| entry.key.as_ref() == Some(key));
        if let Some(entry) = entry {
            entry.ends_in_a_row = 0;
        }
    }

    /// Wait for the lanes with these ids to end, at most [`JOIN_BOUND`]; what is left is aborted and waited for one more
    /// [`JOIN_BOUND`]. A lane that is stuck on a blocked thread never reaches an await and is left behind: the number of
    /// lanes that did not stop is returned.
    async fn join(&mut self, mut pending: Vec<(Id, AbortHandle)>) -> usize {
        let bound = Arc::clone(&self.env.bound);
        let mut limit = bound.wait(JOIN_BOUND);
        let mut aborted = false;
        while !pending.is_empty() {
            tokio::select! {
                ended = self.set.join_next_with_id() => {
                    let Some(ended) = ended else { break };
                    let id = ended.as_ref().map_or_else(JoinError::id, |(id, ())| *id);
                    pending.retain(|(waited, _)| *waited != id);
                    self.joined(ended);
                }
                () = &mut limit => {
                    if aborted {
                        tracing::error!(left = pending.len(), "lanes did not stop after they were aborted; they are left behind");
                        return pending.len();
                    }
                    aborted = true;
                    tracing::warn!(left = pending.len(), "lanes did not end within the bound; they are aborted");
                    for (_, handle) in &pending {
                        handle.abort();
                    }
                    limit = bound.wait(JOIN_BOUND);
                }
            }
        }
        0
    }

    /// The flag set `default` as the reload defines it (semaphore `Source.SetDefault`): its keys apply now, and its lane
    /// keeps what it holds and looks again. One that is gone is stopped by [`Supervisor::follow`], a new one started.
    ///
    /// A block that removes every API key is not the running one changed: what its lane holds was read for key holders
    /// and none of it may be served without a key. It leaves the snapshot now, and `follow` stops the lane and starts
    /// one that holds nothing, so only what a pass reads under the new block is served. Stricter than semaphore, which
    /// serves the last good version publicly when the new block cannot be read.
    fn redefine(&mut self, default: Option<&DefaultSet>) {
        let running = self
            .running
            .iter_mut()
            .find(|entry| matches!(entry.key, Some(LaneKey::Default(_))));
        let Some(entry) = running else {
            return;
        };
        if default.is_none() {
            self.gather.remove_block();
            return;
        }
        let wanted = default.cloned().map(LaneKey::Default);
        if entry.key == wanted {
            return;
        }
        let keyed =
            matches!(&entry.key, Some(LaneKey::Default(running)) if !running.api_keys.is_empty());
        if keyed && default.is_some_and(|default| default.api_keys.is_empty()) {
            // the key of the entry stays, so `follow` takes the lane for one that is gone
            let _ = self.gather.redefine(None);
            return;
        }
        // before the lane is told: an answer it makes for the new definition finds its place
        if !self.gather.redefine(default) {
            // no key is left for what is held: as above, `follow` starts a lane that holds nothing
            return;
        }
        entry.key = wanted;
        entry.definition.send_replace(default.cloned());
        entry.wake.notify_one();
    }

    /// Say that a reload makes the flag set `default` public: its block has no API keys, and the running one had some or
    /// there was none.
    fn tell_public(&self, default: Option<&DefaultSet>) {
        let public = |default: &DefaultSet| default.api_keys.is_empty();
        let was_public = self
            .running
            .iter()
            .any(|entry| matches!(&entry.key, Some(LaneKey::Default(running)) if public(running)));
        if default.is_some_and(public) && !was_public {
            tracing::warn!(
                flagSet = "default",
                "reload: the flags block has no API keys: once its flags are read, it is served without an API key (public)"
            );
        }
    }

    /// Follow changed places, as semaphore `laneSet.follow`: the lanes of the places that are gone are stopped
    /// and joined, what they served is taken out of the snapshot, the lanes that stay keep their state and look again,
    /// and the new places get a lane of their own.
    async fn follow(&mut self, template: &Loader, places: ReloadedPlaces, next: &mut usize) {
        let ReloadedPlaces {
            set_sources,
            default_set,
        } = places;
        self.tell_public(default_set.as_ref());
        self.redefine(default_set.as_ref());
        // the flag set `default` is merged before every source
        let mut wanted: Vec<LaneKey> = default_set.map(LaneKey::Default).into_iter().collect();
        for spec in set_sources {
            let key = LaneKey::Source(spec);
            if !wanted.contains(&key) {
                wanted.push(key);
            }
        }
        let (kept, gone): (Vec<Entry>, Vec<Entry>) = std::mem::take(&mut self.running)
            .into_iter()
            .partition(|entry| entry.key.as_ref().is_some_and(|key| wanted.contains(key)));
        self.running = kept;
        // retired first: a check that waits for a removed place is done, not stopped with its lane
        if let Some(places) = &self.env.places {
            for place in gone.iter().filter_map(|entry| entry.place) {
                places.remove(place);
            }
        }
        let mut pending = Vec::new();
        for entry in &gone {
            entry.stop.send_replace(true);
            pending.extend(entry.task.clone());
        }
        self.join(pending).await;
        self.note_live();
        let mut order: Vec<(LaneKey, usize)> = Vec::with_capacity(wanted.len());
        let mut added = Vec::new();
        for key in wanted {
            let known = self
                .running
                .iter()
                .find(|entry| entry.key.as_ref() == Some(&key));
            let place = known.map_or_else(
                || {
                    *next = next.saturating_add(1);
                    added.push((key.clone(), *next));
                    Some(*next)
                },
                |entry| {
                    entry.wake.notify_one();
                    entry.place
                },
            );
            if let Some(place) = place {
                order.push((key, place));
            }
        }
        // a removed lane holds nothing from the moment its flag sets leave the snapshot
        let (_, status) = template.state_parts();
        status.keep_lanes(&order.iter().map(|(_, place)| *place).collect());
        self.gather.reshape(order);
        for (key, place) in added {
            let held = self.gather.held_for(&key);
            let mut lane = template.lane_of(key, place);
            lane.take_held(held);
            // the gate is made only now: a follow that panicked earlier leaves no gate without a lane
            if let Some(places) = &self.env.places {
                places.add(place);
            }
            self.spawn_lane(lane);
        }
    }

    /// The stop: tell every lane, join them within the bound.
    async fn finish(&mut self) {
        let mut pending = Vec::new();
        for entry in std::mem::take(&mut self.running) {
            entry.stop.send_replace(true);
            pending.extend(entry.task);
        }
        self.join(pending).await;
        self.note_live();
    }
}

fn retire_idle(loader: &Loader, env: &Env) {
    if let Some(gate) = loader
        .idle_place()
        .and_then(|place| env.places.as_ref().and_then(|places| places.get(place)))
    {
        gate.retire();
    }
}

/// The next changed places; `None` when nothing will change them again. Never resolves without a sender.
async fn changed_places(
    reload: Option<&mut watch::Receiver<ReloadedPlaces>>,
) -> Option<ReloadedPlaces> {
    let Some(places) = reload else {
        return std::future::pending().await;
    };
    places.changed().await.ok()?;
    Some(places.borrow_and_update().clone())
}

/// When the lanes of [`run_lanes`] run.
pub struct Schedule {
    /// The interval and the bounds of a pass.
    pub settings: PollSettings,
    /// The waiter of the schedule and the waiter of the bound ([`PollSettings::pass_timeout`] and [`JOIN_BOUND`]), so
    /// a test ends a hung pass without moving the schedule.
    pub waits: (Arc<dyn Waiter>, Arc<dyn Waiter>),
    /// The jitter of the intervals.
    pub spread: Spread,
}

/// Whether the cache directory is written to. A place that cannot say whether it is in use is not.
fn in_use(cache: &dyn SnapshotCache) -> bool {
    let refused = guarded_call("cache directory writer", || cache.refused());
    if refused.is_none() {
        tracing::error!(
            "the cache directory cannot say whether it is in use, nothing is saved until a restart"
        );
    }
    refused == Some(false)
}

/// Run a lane for each place of `loader` until `stop` turns true; returns when every lane is gone.
///
/// `count` is told how many lanes run; without it the count of the [`Status`](crate::Status) of the loader is.
///
/// A pass of a place runs at once when a call of `places` asks for one: it wakes the lane of that place and no other.
/// The first pass and the passes of the schedule never wait for the interval of a place; an asked pass does not move
/// the next scheduled pass of its lane, which stays counted from the end of the last scheduled pass. What each lane
/// serves is merged in the order of the configuration, never in the order the lanes end.
pub async fn run_lanes(
    mut loader: Loader,
    schedule: Schedule,
    mut stop: watch::Receiver<bool>,
    places: Option<Arc<Places>>,
    count: Option<LaneCount>,
) {
    let Schedule {
        settings,
        waits,
        spread,
    } = schedule;
    let mut cache = loader.take_cache();
    let (registry, status) = loader.state_parts();
    let (waiter, bound) = waits;
    let reload = loader.take_reload();
    // place numbers are never used twice: a lane that stays keeps the number its checks are asked under
    let next = loader.places();
    let since_start = loader
        .take_start_clock()
        .unwrap_or_else(|| Arc::new(Monotonic::start()));
    let env = Arc::new(Env {
        settings,
        waiter,
        bound,
        places,
        since_start,
    });
    retire_idle(&loader, &env);
    let (gather, mut lanes) = loader.into_lanes();
    let restored = match cache.as_mut() {
        Some(cache) => {
            let (give_up, waiting) = watch::channel(false);
            // a panic of the copy is told and the relay starts without it: the lanes must still run. What could not be
            // restored is not known, so nothing is written over the copy.
            let caught =
                AssertUnwindSafe(restore_places(cache.as_mut(), &gather, &mut lanes, waiting))
                    .catch_unwind()
                    .map(|restored| restored.map_err(restore_panicked).ok());
            let mut restore = std::pin::pin!(caught);
            status.set_restoring(true);
            tokio::select! {
                restored = &mut restore => restored,
                // nothing restored is dropped: what is left is built without waiting for its segment store
                () = async {
                    tokio::select! {
                        () = env.bound.wait(settings.pass_timeout()) => {}
                        () = halted(&mut stop) => {}
                    }
                } => {
                    give_up.send_replace(true);
                    restore.await
                }
            }
        }
        None => Some(Restored::default()),
    };
    status.set_restoring(false);
    // a refused directory is not in use: there is nothing to write and `/info` does not say there is
    let cache = cache.filter(|cache| in_use(cache.as_ref()) && restored.is_some());
    let restored = restored.unwrap_or_default();
    let (out, mut merged) = mpsc::channel(loader.places().max(1));
    let count = count.unwrap_or_else(|| status.lanes().clone());
    let mut supervisor = Supervisor {
        env,
        spread,
        gather,
        out,
        set: JoinSet::new(),
        running: Vec::new(),
        count,
        restarts: FuturesUnordered::new(),
        restored: unconfirmed_of(&lanes),
    };
    for lane in lanes {
        supervisor.spawn_lane(lane);
    }
    if supervisor.running.is_empty() {
        // no place at all: nothing is waited for, so the relay is ready with nothing to serve (semaphore
        // `flagdata.Consumer`: the first pull is complete when no expected place is left unread)
        supervisor.gather.settle_empty();
    }
    // the writer of the cache directory runs beside the lanes in this task, so the one who joins the lanes joins it
    let (ended, writer_stop) = watch::channel(false);
    let writer_reload = reload.clone();
    let writer = async {
        if let Some(cache) = cache {
            cache
                .keep_saved(
                    registry,
                    status,
                    restored,
                    Watched {
                        stop: writer_stop,
                        reload: writer_reload,
                    },
                )
                .await;
        }
    };
    let lanes = async {
        supervise(supervisor, &loader, reload, (next, &mut stop), &mut merged).await;
        // the last save comes after the last change of the lanes: a source list followed at the stop is saved too
        ended.send_replace(true);
    };
    tokio::join!(lanes, writer);
}

/// Hand the restored flag sets to the lanes and serve them at once.
async fn restore_places(
    cache: &mut dyn SnapshotCache,
    gather: &Gather,
    lanes: &mut [Loader],
    give_up: watch::Receiver<bool>,
) -> Restored {
    let records = cache.restore().await;
    let mut built = RebuiltSets::until(give_up);
    let mut refused = Vec::new();
    for lane in lanes {
        if let Some(LaneKey::Default(block)) = lane.lane_key() {
            refused = block.refused_copies(&records);
        }
        let restored = Box::pin(lane.restore(&records, &mut built)).await;
        if let Some(key) = lane.lane_key() {
            gather.seed(key, restored);
        }
    }
    Restored {
        saved: records,
        refused,
    }
}

/// Tells of a restore that panicked; the payload is not read.
fn restore_panicked(payload: Box<dyn std::any::Any + Send>) {
    crate::guard::discard_panic(payload);
    tracing::error!(
        "the restore from the cache directory panicked, nothing is saved until a restart"
    );
}

/// What the restore gave each lane that waits for a listing.
fn unconfirmed_of(lanes: &[Loader]) -> Vec<(LaneKey, Unconfirmed)> {
    lanes
        .iter()
        .filter_map(|lane| Some((lane.lane_key()?.clone(), lane.unconfirmed())))
        .collect()
}

/// How long after a panic of a change of the places it is applied again.
const FOLLOW_RETRY: Duration = Duration::from_secs(1);

/// Merge what the lanes deliver and follow the source list until the stop. Each message is guarded on its own.
async fn supervise(
    mut supervisor: Supervisor,
    loader: &Loader,
    mut reload: Option<watch::Receiver<ReloadedPlaces>>,
    (mut next, stop): (usize, &mut watch::Receiver<bool>),
    merged: &mut mpsc::Receiver<Sent>,
) {
    let mut again: Option<BoxFuture<'static, ()>> = None;
    loop {
        // what the loop holds is borrowed, so a panic outside the guarded parts starts its next turn with it
        let turn = async {
            tokio::select! {
                () = halted(stop) => return ControlFlow::Break(()),
                next_places = changed_places(reload.as_mut()) => match next_places {
                    Some(places) => {
                        let follow = supervisor.follow(loader, places, &mut next);
                        // a follow that panicked may be half done: it is applied again from what the supervisor knows,
                        // because an equal reload is not sent twice
                        if guarded("flag source supervisor", follow).await.is_none() {
                            let bound = Arc::clone(&supervisor.env.bound);
                            again = Some(Box::pin(async move {
                                pause("flag source supervisor", bound.as_ref(), FOLLOW_RETRY).await;
                            }));
                        }
                    }
                    None => reload = None,
                },
                () = async {
                    match again.as_mut() {
                        Some(wait) => wait.await,
                        None => std::future::pending().await,
                    }
                } => {
                    again = None;
                    if let Some(places) = reload.as_mut() {
                        places.mark_changed();
                    }
                }
                sent = merged.recv() => {
                    // a lane that was stopped waits for no answer. What it left in the channel is dropped: a lane started
                    // since then may have the same key
                    if let Some(Sent { key, out, failed, merged }) = sent.filter(|sent| !sent.merged.is_closed()) {
                        let whole = out.coverage == Coverage::All;
                    if whole && !(failed || out.incomplete || out.unread) {
                            supervisor.read_well(&key);
                        }
                        // a publication that panics drops `merged`: the lane goes on and publishes at its next pass
                        guarded_call("flag source supervisor", || {
                            let gather = &supervisor.gather;
                            let _ = merged.send(if failed {
                                gather.publish_failed(&key, out)
                            } else {
                                gather.publish(&key, out)
                            });
                            supervisor.forget_confirmed();
                        });
                    }
                }
                Some(place) = supervisor.restarts.next(), if !supervisor.restarts.is_empty() => {
                    // nothing else would start it: a start that panics is tried again
                    if guarded_call("flag source supervisor", || supervisor.restart(loader, place)).is_none() {
                        supervisor.queue_restart(place, RESTART_WAIT);
                    }
                }
                ended = supervisor.set.join_next_with_id(), if !supervisor.set.is_empty() => {
                    if let Some(ended) = ended {
                        guarded_call("flag source supervisor", || supervisor.joined(ended));
                    }
                }
            }
            ControlFlow::Continue(())
        };
        match guarded("flag source supervisor", turn).await {
            Some(ControlFlow::Break(())) => break,
            Some(ControlFlow::Continue(())) => {}
            None => {
                let bound = Arc::clone(&supervisor.env.bound);
                tokio::select! {
                    () = pause("flag source supervisor", bound.as_ref(), FOLLOW_RETRY) => {}
                    () = halted(stop) => break,
                }
            }
        }
    }
    // a panic of the join must not keep the places from being told of the stop; the lanes left are aborted with the set
    guarded("flag source supervisor", supervisor.finish()).await;
    if let Some(places) = &supervisor.env.places {
        places.stop();
    }
}
