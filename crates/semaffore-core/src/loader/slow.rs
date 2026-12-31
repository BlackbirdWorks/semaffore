//! The bound of the wait of a pass for one object (semaphore `polling/bound.go`): a read that takes longer is left
//! running, the pass goes on without the file and the next pass takes the answer, with no new request.

use super::ahead::Ahead;
use super::history::History;
use crate::{PassTrace, PollSettings};
use std::collections::{BTreeSet, HashMap};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::FutureExt as _;
use tokio::sync::{Notify, Semaphore};
use tokio::task::{JoinError, JoinHandle};
use tracing::Instrument as _;
use tracing::instrument::WithSubscriber as _;

use super::{fetch, label};
use crate::{
    loader::ObjectId,
    poll::Waiter,
    source::{Object, ObjectInfo, Source, SourceError},
    state::Status,
};

/// The bounds of the wait (semaphore `minReadBound`, `maxReadBound`): the interval, kept between them.
const MIN_BOUND: Duration = Duration::from_secs(5);
const MAX_BOUND: Duration = Duration::from_secs(30);
/// The reads of one loader that may run at once (semaphore `DefaultConcurrency`, per source as its lane): the reads
/// that a pass starts ahead and the ones that a pass left.
pub(super) const MAX_RUNNING: usize = 8;
/// The bytes of answers not yet taken above which no read is started ahead: the byte budget of a source for one pass
/// (semaphore `DefaultMaxTotalBytes`).
const MAX_AHEAD_BYTES: u64 = 1 << 30;
/// How many passes keep an answer that no pass asked for (semaphore `latePasses`).
const LATE_PASSES: u8 = 4;

// the states of a read, in one value, so that no two of them hold at once
const RUNNING: u8 = 0;
const ABANDONED: u8 = 1;
// the states from here on are ended ones
const ANSWERED: u8 = 2;
const FAILED: u8 = 3;
/// Refused by the request limit: no end of a read, since the store was not asked.
const REFUSED: u8 = 4;

type Outcome = Result<Object, SourceError>;
type Joined = Result<Outcome, JoinError>;

/// Held by the task of a read: it ends the count of a slow read also when the task is aborted or panics.
struct Ending {
    state: Arc<AtomicU8>,
    status: Arc<Status>,
    woken: Arc<Notify>,
    freed: Arc<Notify>,
    // how the read ended: a read that is dropped before it says failed
    end: u8,
    // of an answer with content
    bytes: Arc<AtomicU64>,
    starved: Arc<AtomicBool>,
}

impl Drop for Ending {
    fn drop(&mut self) {
        let before = self.state.swap(self.end, Ordering::AcqRel);
        self.freed.notify_one();
        if before == ABANDONED {
            self.status.slow_read_ended();
            // semaphore `settle`: a failure wakes no pass, unless the last one left a read unstarted
            if self.end == ANSWERED || self.starved.load(Ordering::Acquire) {
                self.woken.notify_one();
            }
        }
    }
}

struct Flight {
    set_file: bool,
    /// Started ahead of the pass asking for it, and not asked for yet: it is waited for as a read that starts then.
    ahead: bool,
    /// Closed once the read has run for its time bound, counted from its start: reads that hang together delay a pass
    /// by one bound and not by one each (semaphore `startRead`).
    expired: Arc<Semaphore>,
    task: JoinHandle<Outcome>,
    state: Arc<AtomicU8>,
    bytes: Arc<AtomicU64>,
    // no public flag set named the object when the read started: its bytes are not given to one
    keyed: bool,
    unasked: u8,
}

impl Flight {
    /// Whether the read has ended. Not `task.is_finished()`: the read wakes a pass as it ends, and that pass may run
    /// before the task has returned.
    fn ended(&self) -> bool {
        self.state.load(Ordering::Acquire) >= ANSWERED
    }

    /// Ended with content.
    fn answered(&self) -> bool {
        self.state.load(Ordering::Acquire) == ANSWERED
    }

    /// Ended without content, and not by a refusal of the request limit.
    fn failed(&self) -> bool {
        self.state.load(Ordering::Acquire) == FAILED
    }

    /// The pass does not wait for this read any more. False when it has ended.
    fn abandon(&self, status: &Status) -> bool {
        status.slow_read_started();
        match self
            .state
            .compare_exchange(RUNNING, ABANDONED, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => true,
            Err(now) => {
                status.slow_read_ended();
                now == ABANDONED
            }
        }
    }
}

/// The answer of a read that was waited for.
fn answer_of(joined: Option<Joined>) -> Outcome {
    joined
        .and_then(Result::ok)
        .unwrap_or_else(|| Err(SourceError::failed("the read panicked")))
}

/// Which kinds of files a pass of the start has read.
#[derive(Default)]
struct AnsweredAtStart {
    sets: bool,
    named: bool,
}

impl AnsweredAtStart {
    const fn of(&mut self, set_file: bool) -> &mut bool {
        if set_file {
            &mut self.sets
        } else {
            &mut self.named
        }
    }
}

/// The objects that were told to be slow. Each is counted in the status for as long as it is kept here, also when the
/// lane that told it goes.
#[derive(Default)]
struct Told {
    ids: BTreeSet<ObjectId>,
    // none until the first object is told
    status: Option<Arc<Status>>,
}

impl Told {
    /// True for an object that was not told yet.
    fn insert(&mut self, id: &ObjectId, status: &Arc<Status>) -> bool {
        let new = self.ids.insert(id.clone());
        if new {
            status.slow_object_told();
            self.status = Some(Arc::clone(status));
        }
        new
    }

    /// True for an object that was told.
    fn remove(&mut self, id: &ObjectId) -> bool {
        let told = self.ids.remove(id);
        self.forgotten(usize::from(told));
        told
    }

    fn retain(&mut self, keep: impl Fn(&ObjectId) -> bool) {
        let before = self.ids.len();
        self.ids.retain(|id| keep(id));
        self.forgotten(before.saturating_sub(self.ids.len()));
    }

    fn forgotten(&self, count: usize) {
        if let Some(status) = &self.status {
            status.slow_objects_forgotten(count);
        }
    }
}

impl Drop for Told {
    fn drop(&mut self) {
        self.forgotten(self.ids.len());
    }
}

/// The reads of one loader that run on tasks of their own.
#[derive(Default)]
pub(super) struct Reads {
    // none: every read is waited for
    bound: Option<(Arc<dyn Waiter>, Duration)>,
    // `startTimeout`, in a pass of the start: a read is then expired after a part of it at the latest
    start_timeout: Option<Duration>,
    // whether a flag set file (first) and a flag file or segments file (second) of this pass of the start answered
    answered_at_start: AnsweredAtStart,
    // how long one read may take from its start, waited for or not (semaphore `startRead`: the pass timeout)
    limit: Duration,
    flights: HashMap<ObjectId, Flight>,
    woken: Arc<Notify>,
    /// What the pass is going to ask for, read while a reader is free.
    pub(super) ahead: Ahead,
    // the pass has taken a refusal of the request limit: it starts nothing more ahead
    refused: bool,
    // none: [`MAX_AHEAD_BYTES`]
    ahead_bytes: Option<u64>,
    // told when a read ends, so that the next in turn starts while the pass waits for another
    freed: Arc<Notify>,
    // the pass left a read unstarted: every reader was busy
    starved: Arc<AtomicBool>,
    told: Told,
    /// Which of the objects' reads have not given content (see [`History`]).
    pub(super) history: History,
}

/// What one read is asked with.
pub(super) struct Ask<'a> {
    pub id: ObjectId,
    pub info: &'a ObjectInfo,
    pub limit: u64,
    /// The asker may take what was read under API keys.
    pub keyed: bool,
    /// The object is a flag set file.
    pub set_file: bool,
    /// A read that is started now is one under API keys: no public flag set names the object.
    pub under_keys: bool,
}

impl Reads {
    pub(super) fn set_bound(&mut self, waiter: Arc<dyn Waiter>, interval: Duration) {
        self.bound = Some((waiter, interval.clamp(MIN_BOUND, MAX_BOUND)));
        self.limit = PollSettings::pass_timeout_of(interval);
    }

    pub(super) const fn set_ahead_bytes(&mut self, max: u64) {
        self.ahead_bytes = Some(max);
    }

    /// Whether the answers that were read ahead and not taken yet fill the byte budget.
    fn ahead_is_full(&self) -> bool {
        let untaken = self.flights.values().filter(|f| f.ahead && f.ended());
        let held = untaken.fold(0_u64, |sum, f| {
            sum.saturating_add(f.bytes.load(Ordering::Acquire))
        });
        held >= self.ahead_bytes.unwrap_or(MAX_AHEAD_BYTES)
    }

    /// What a request that is not a read, and that the pass can do without, is given up at.
    pub(super) fn bound(&self) -> Option<(Arc<dyn Waiter>, Duration)> {
        self.bound.clone()
    }

    /// The read of `id` that an earlier pass left, running or ended.
    fn left_flight(&self, id: &ObjectId) -> Option<&Flight> {
        self.flights.get(id).filter(|flight| !flight.ahead)
    }

    /// Whether a pass left a read of `id` and none took its answer yet.
    pub(super) fn left(&self, id: &ObjectId) -> bool {
        self.left_flight(id).is_some()
    }

    /// Whether a read of `id` that an earlier pass left still runs.
    pub(super) fn running(&self, id: &ObjectId) -> bool {
        self.left_flight(id).is_some_and(|flight| !flight.ended())
    }

    /// The same bound for another loader.
    pub(super) fn sibling(&self) -> Self {
        let mut sibling = Self::default();
        sibling.bound.clone_from(&self.bound);
        sibling.limit = self.limit;
        sibling.ahead_bytes = self.ahead_bytes;
        sibling
    }

    /// Told when a slow read ended.
    pub(super) fn woken(&self) -> Arc<Notify> {
        Arc::clone(&self.woken)
    }

    /// Whether a slow read of `id` has answered with content and no pass took it yet.
    pub(super) fn answered(&self, id: &ObjectId) -> bool {
        self.flights
            .get(id)
            .is_some_and(|f| !f.ahead && f.answered())
    }

    /// Asked by a pass for an object that it would answer from what it holds: whether a slow read of it has answered,
    /// so that the pass takes that answer instead, whatever the listing says (semaphore `admit`). Nothing is left for a
    /// later pass: an answer that cannot be taken now is dropped, else it would stand for a later version.
    pub(super) fn take_late(&mut self, id: &ObjectId, keyed: bool) -> bool {
        let Some(flight) = self.flights.get(id) else {
            return false;
        };
        if flight.ahead || !flight.ended() {
            return false;
        }
        if flight.answered() && (keyed || !flight.keyed) {
            return true;
        }
        if flight.failed() {
            self.history.left_read_ended_empty(id);
        }
        self.flights.remove(id);
        false
    }

    fn tell_slow(&mut self, id: &ObjectId, bound: Duration, status: &Arc<Status>) {
        if self.told.insert(id, status) {
            tracing::warn!(
                object = %label(id),
                bound = ?bound,
                "flag source: the read of an object reached its time bound, the last good version stays"
            );
        }
    }

    /// A complete listing of `prefix` gave `listed`: nothing is remembered of the other files under it. What was told
    /// of a slow read stays while the read is kept.
    pub(super) fn forget_unlisted(
        &mut self,
        connection: &str,
        prefix: &str,
        listed: &[ObjectInfo],
    ) {
        let listed: BTreeSet<&str> = listed.iter().map(|object| object.key.as_str()).collect();
        self.history.forget_unlisted(connection, prefix, &listed);
        let flights = &self.flights;
        self.told.retain(|id| {
            let (of, key) = id;
            of != connection
                || !key.starts_with(prefix)
                || listed.contains(key.as_str())
                || flights.contains_key(id)
        });
    }

    /// Forget that an object was told to be slow, once no flag set names it (`named`) and no read of it is kept:
    /// else every removed file that was slow once would be remembered for ever.
    pub(super) fn forget_unnamed(&mut self, named: impl Fn(&ObjectId) -> bool) {
        let flights = &self.flights;
        self.told.retain(|id| flights.contains_key(id) || named(id));
    }

    /// The start of a pass.
    pub(super) fn pass_began(&mut self, start_timeout: Option<Duration>) {
        self.start_timeout = start_timeout;
        self.answered_at_start = AnsweredAtStart::default();
        self.drop_ahead();
        self.refused = false;
        // a left read that failed has ended its mark, also when no pass takes its answer (a key that cannot be listed)
        let failed = self.flights.iter().filter(|(_, flight)| flight.failed());
        let failed: Vec<ObjectId> = failed.map(|(id, _)| id.clone()).collect();
        for id in &failed {
            self.history.left_read_ended_empty(id);
        }
        // an answer that was read ahead and never asked for is of the pass that started it
        self.flights
            .retain(|_, flight| !(flight.ahead && flight.ended()));
        self.starved.store(false, Ordering::Release);
    }

    /// The end of a pass: answers that no pass asked for are dropped in time.
    pub(super) fn pass_ended(&mut self) {
        self.flights.retain(|_, flight| {
            if flight.ended() {
                flight.unasked = flight.unasked.saturating_add(1);
            }
            flight.unasked <= LATE_PASSES
        });
    }

    fn running_count(&self, ahead_too: bool) -> usize {
        let running = self
            .flights
            .values()
            .filter(|f| (ahead_too || !f.ahead) && !f.ended());
        running.count()
    }

    /// Wait while the reads started ahead take every reader, for the object that was not one of them. False when no
    /// reader came free within one time bound, at once when every running read is past its own.
    async fn room(&self) -> bool {
        let Some((waiter, bound)) = self.bound.clone() else {
            return true;
        };
        let mut running = self.flights.values().filter(|f| !f.ended());
        if self.running_count(true) >= MAX_RUNNING && running.all(|f| f.expired.is_closed()) {
            return false;
        }
        tokio::select! {
            biased;
            () = self.reader_free() => true,
            () = waiter.wait(bound) => false,
        }
    }

    /// Ends when less than [`MAX_RUNNING`] reads run.
    pub(super) async fn reader_free(&self) {
        while self.running_count(true) >= MAX_RUNNING {
            self.freed.notified().await;
        }
    }

    /// Run one read on a task of its own.
    fn start(&mut self, ask: &Ask<'_>, source: Arc<dyn Source>, status: &Arc<Status>) {
        let state = Arc::new(AtomicU8::new(RUNNING));
        let bytes = Arc::new(AtomicU64::new(0));
        let ending = Ending {
            end: FAILED,
            bytes: Arc::clone(&bytes),
            starved: Arc::clone(&self.starved),
            state: Arc::clone(&state),
            status: Arc::clone(status),
            woken: Arc::clone(&self.woken),
            freed: Arc::clone(&self.freed),
        };
        let (info, limit, time_limit) = (ask.info.clone(), ask.limit, self.limit);
        let expired = Arc::new(Semaphore::new(0));
        let closer = Arc::clone(&expired);
        let start_bound = self.start_bound(ask.set_file);
        let bound = self
            .bound
            .clone()
            .map(|(waiter, bound)| (waiter, start_bound.map_or(bound, |start| bound.min(start))));
        let name = label(&ask.id);
        let task = tokio::spawn(
            PassTrace::of_this_pass(async move {
                // bound here, so that how the read ended is told by the drop
                let mut ending = ending;
                // caught here: a read that no pass waits for would else end with nothing told
                let request = AssertUnwindSafe(fetch(source.as_ref(), &info, limit));
                // the request is dropped at the limit, so that the object is read again
                let answer = async {
                    tokio::time::timeout(time_limit, request.catch_unwind())
                        .await
                        .unwrap_or_else(|_| Ok(Err(SourceError::failed("timeout"))))
                        .unwrap_or_else(|payload| {
                            crate::guard::discard_panic(payload);
                            tracing::error!(
                                object = %name,
                                "flag source: the read of an object panicked"
                            );
                            Err(SourceError::failed("the read panicked"))
                        })
                };
                // polled after the request, so that a read that answers at once starts no wait
                let over_bound = async {
                    if let Some((waiter, bound)) = bound {
                        waiter.wait(bound).await;
                        closer.close();
                    }
                    std::future::pending().await
                };
                let answer = tokio::select! {
                    biased;
                    answer = answer => answer,
                    never = over_bound => never,
                };
                ending.end = match &answer {
                    Ok(object) => {
                        let length = u64::try_from(object.body.len()).unwrap_or(u64::MAX);
                        ending.bytes.store(length, Ordering::Release);
                        ANSWERED
                    }
                    Err(SourceError::Throttled) => REFUSED,
                    Err(
                        SourceError::NotFound
                        | SourceError::BadKey
                        | SourceError::TooLarge
                        | SourceError::Empty
                        | SourceError::RootUnavailable
                        | SourceError::Denied
                        | SourceError::ListingDenied { .. }
                        | SourceError::Unseen { .. }
                        | SourceError::Waiting { .. }
                        | SourceError::Failed { .. }
                        | SourceError::StillRunning(_)
                        | SourceError::StartCut
                        | SourceError::NotStarted,
                    ) => FAILED,
                };
                answer
            })
            .in_current_span()
            .with_current_subscriber(),
        );
        // kept before any wait, so that a pass that is dropped leaves it for the next one
        let flight = Flight {
            set_file: ask.set_file,
            ahead: false,
            expired,
            task,
            state,
            bytes,
            keyed: ask.under_keys,
            unasked: 0,
        };
        self.flights.insert(ask.id.clone(), flight);
    }

    /// The source refused a request: nothing more is started ahead of this pass.
    pub(super) fn refused(&mut self) {
        self.refused = true;
        self.drop_ahead();
    }

    /// How long a pass of the start waits for one read before it goes on without it. A flag set file may hang for
    /// half of the start and a file it names for a quarter after that, so that the pass still ends before the start.
    pub(super) fn start_bound(&self, set_file: bool) -> Option<Duration> {
        let part = if set_file { 2 } else { 4 };
        self.start_timeout
            .and_then(|timeout| timeout.checked_div(part))
    }

    /// Forget what waits to be read ahead.
    fn drop_ahead(&mut self) {
        self.ahead = Ahead::default();
    }

    /// The pass asks for `id` now.
    pub(super) fn asking(&mut self, id: &ObjectId, status: &Arc<Status>) {
        self.fill(status);
        self.ahead.asked(id);
    }

    /// Start the reads in turn while a reader is free. Without a time bound per read nothing is read ahead.
    fn fill(&mut self, status: &Arc<Status>) {
        if self.bound.is_none() || self.refused {
            return;
        }
        while let Some((id, want)) = self.ahead.next() {
            if self.flights.contains_key(&id) {
                continue;
            }
            if self.running_count(true) >= MAX_RUNNING || self.ahead_is_full() {
                self.ahead.put_back(id, want);
                return;
            }
            let ask = Ask {
                id: id.clone(),
                info: &want.info,
                limit: want.limit,
                keyed: want.keyed,
                under_keys: want.under_keys,
                set_file: want.set_file,
            };
            self.start(&ask, Arc::clone(&want.source), status);
            if let Some(flight) = self.flights.get_mut(&id) {
                flight.ahead = true;
            }
        }
    }

    /// Wait for the read of `id`, and start the next in turn each time a read ends. None when there is no such read.
    async fn wait_for(&mut self, id: &ObjectId, status: &Arc<Status>) -> Option<Joined> {
        let freed = Arc::clone(&self.freed);
        loop {
            let flight = self.flights.get_mut(id)?;
            tokio::select! {
                biased;
                answer = &mut flight.task => return Some(answer),
                () = freed.notified() => {}
            }
            self.fill(status);
        }
    }

    /// Wait for the read of `id` in a pass of the start. None when the pass goes on without it: it is past its bound
    /// while another read of its kind answered, so the other flag sets need not wait for it. With no other answer there
    /// is nothing to go on with, and it is waited for to the start deadline.
    async fn wait_at_start(&mut self, id: &ObjectId, status: &Arc<Status>) -> Option<Outcome> {
        let freed = Arc::clone(&self.freed);
        let flight = self.flights.get(id)?;
        let (expired, set_file) = (Arc::clone(&flight.expired), flight.set_file);
        loop {
            // looked at once: a bound that closes after this look still wakes the wait below, which would else not watch
            // it and see nothing of it
            let bound_over = expired.is_closed();
            let others = self.start_timeout.is_some()
                && bound_over
                && (*self.answered_at_start.of(set_file)
                    || self.flights.iter().any(|(other, flight)| {
                        other != id && flight.set_file == set_file && flight.answered()
                    }));
            let flight = self.flights.get_mut(id)?;
            if others && flight.abandon(status) {
                flight.ahead = false;
                return None;
            }
            tokio::select! {
                biased;
                answer = &mut flight.task => return Some(answer_of(Some(answer))),
                () = freed.notified() => {}
                // no permit is ever added: this ends when the read closes it
                _ = expired.acquire(), if !bound_over => {}
            }
            self.fill(status);
        }
    }

    /// The answer of a read that was started ahead, for a pass of the start: it waits to the start deadline at most,
    /// and not to the bound of one read. None when `ask` has no such read that it may take.
    pub(super) async fn take_ahead_at_start(
        &mut self,
        ask: &Ask<'_>,
        status: &Arc<Status>,
    ) -> Option<(Outcome, bool)> {
        let flight = self.flights.get(&ask.id).filter(|f| f.ahead)?;
        // under keys when either the start or the asker says so
        let under_keys = flight.keyed || ask.under_keys;
        let answer = if flight.keyed && !ask.keyed {
            None
        } else if flight.ended() {
            // only a request that has not answered by the start bound is given up
            let joined = self.wait_for(&ask.id, status).await;
            Some(answer_of(joined))
        } else {
            let waited = async { Ok(self.wait_at_start(&ask.id, status).await) };
            match super::cut::until_bound(status, waited).await {
                Ok(Some(answer)) => Some(answer),
                // left running: the pass that its end wakes takes the answer
                Ok(None) => {
                    let bound = self.bound.as_ref().map_or(MAX_BOUND, |(_, bound)| *bound);
                    let start = self.start_bound(ask.set_file);
                    let bound = start.map_or(bound, |start| bound.min(start));
                    self.tell_slow(&ask.id, bound, status);
                    return Some((Err(SourceError::StillRunning(bound)), under_keys));
                }
                Err(cut) => Some(Err(cut)),
            }
        };
        if matches!(answer, Some(Ok(_))) {
            *self.answered_at_start.of(ask.set_file) = true;
        }
        if let Some(flight) = self.flights.remove(&ask.id) {
            flight.task.abort();
        }
        answer.map(|answer| (answer, under_keys))
    }

    pub(super) async fn read(
        &mut self,
        ask: Ask<'_>,
        source: Arc<dyn Source>,
        status: &Arc<Status>,
    ) -> (Outcome, bool) {
        let under_keys = ask.under_keys;
        let Some((_, bound)) = self.bound.clone() else {
            return (
                fetch(source.as_ref(), ask.info, ask.limit).await,
                under_keys,
            );
        };
        self.drop_unkeyed_ahead(&ask);
        if let Some(answered) = self.take_left_read(&ask, bound, status).await {
            return answered;
        }
        if !self.flights.contains_key(&ask.id) {
            // the reads started ahead do not count here: the one that is asked for is the next of them in turn
            if self.running_count(false) >= MAX_RUNNING || !self.room().await {
                self.starved.store(true, Ordering::Release);
                return (Err(SourceError::NotStarted), under_keys);
            }
            self.start(&ask, source, status);
        }
        let Some(flight) = self.flights.get_mut(&ask.id) else {
            return (Err(SourceError::NotStarted), under_keys);
        };
        let read_under_keys = flight.keyed || (flight.ahead && under_keys);
        flight.ahead = false;
        let expired = Arc::clone(&flight.expired);
        let Some(answer) = self.wait_within(&ask.id, &expired, bound, status).await else {
            return (Err(SourceError::StillRunning(bound)), under_keys);
        };
        self.flights.remove(&ask.id);
        self.tell_back(&ask.id);
        (answer_of(answer), read_under_keys)
    }

    /// A read that was started ahead under keys is not for an asker without: it is made again.
    fn drop_unkeyed_ahead(&mut self, ask: &Ask<'_>) {
        if let Some(flight) = self.flights.get(&ask.id)
            && flight.ahead
            && flight.keyed
            && !ask.keyed
            && let Some(flight) = self.flights.remove(&ask.id)
        {
            flight.task.abort();
        }
    }

    /// What a read that an earlier pass left behind answers the asker; `None` when a new read is wanted.
    async fn take_left_read(
        &mut self,
        ask: &Ask<'_>,
        bound: Duration,
        status: &Arc<Status>,
    ) -> Option<(Outcome, bool)> {
        let flight = self.flights.get(&ask.id).filter(|f| !f.ahead)?;
        if !flight.ended() && flight.abandon(status) {
            return Some((Err(SourceError::StillRunning(bound)), ask.under_keys));
        }
        if flight.failed() {
            self.history.left_read_ended_empty(&ask.id);
        }
        let mut flight = self.flights.remove(&ask.id)?;
        let answer = (&mut flight.task).await;
        // a failure that came late is not kept: the object is read again
        let Ok(Ok(object)) = answer else {
            return None;
        };
        if !ask.keyed && flight.keyed {
            return None;
        }
        // the listing names another content than the late one: the next pass reads it at once
        let listed = &ask.info.version;
        if !listed.as_str().is_empty() && object.version != *listed {
            self.woken.notify_one();
        }
        self.tell_back(&ask.id);
        // marked by what it was read under, not by who names the object now
        Some((Ok(object), flight.keyed))
    }

    /// Wait for the read of `id` up to its time bound; `None` when it is left behind as still running.
    async fn wait_within(
        &mut self,
        id: &ObjectId,
        expired: &Semaphore,
        bound: Duration,
        status: &Arc<Status>,
    ) -> Option<Option<Joined>> {
        let answer = tokio::select! {
            biased;
            answer = self.wait_for(id, status) => answer,
            // no permit is ever added: this ends when the read closes it
            _ = expired.acquire() => None,
        };
        match answer {
            Some(answer) => Some(Some(answer)),
            None if self.flights.get(id).is_some_and(|f| f.abandon(status)) => {
                self.tell_slow(id, bound, status);
                None
            }
            None => Some(self.wait_for(id, status).await),
        }
    }

    fn tell_back(&mut self, id: &ObjectId) {
        if self.told.remove(id) {
            tracing::info!(
                object = %label(id),
                "flag source: an object whose read reached its time bound is read again"
            );
        }
    }
}

/// A lane that stops takes its reads with it: nothing asks a store after its owner is gone.
impl Drop for Reads {
    fn drop(&mut self) {
        for flight in self.flights.values() {
            flight.task.abort();
        }
    }
}
