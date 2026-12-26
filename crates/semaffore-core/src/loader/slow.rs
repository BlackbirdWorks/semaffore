//! The bound of the wait of a pass for one object (semaphore `polling/bound.go`): a read that takes longer is left
//! running, the pass goes on without the file and the next pass takes the answer, with no new request.

use crate::{PassTrace, PollSettings};
use std::collections::{BTreeSet, HashMap};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;

use futures_util::FutureExt as _;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::Instrument as _;
use tracing::instrument::WithSubscriber as _;

use super::{fetch, label};
use crate::{
    ObjectId,
    poll::Waiter,
    source::{Object, ObjectInfo, Source, SourceError},
    state::Status,
};

/// The bounds of the wait (semaphore `minReadBound`, `maxReadBound`): the interval, kept between them.
const MIN_BOUND: Duration = Duration::from_secs(5);
const MAX_BOUND: Duration = Duration::from_secs(30);
/// The reads of one loader that may run at once after their pass left them (semaphore `DefaultConcurrency`).
const MAX_RUNNING: usize = 8;
/// How many passes keep an answer that no pass asked for (semaphore `latePasses`).
const LATE_PASSES: u8 = 4;

const RUNNING: u8 = 0;
const ABANDONED: u8 = 1;
const DONE: u8 = 2;

type Outcome = Result<Object, SourceError>;

/// Held by the task of a read: it ends the count of a slow read also when the task is aborted or panics.
struct Ending {
    state: Arc<AtomicU8>,
    status: Arc<Status>,
    woken: Arc<Notify>,
    // the read answered with content
    good: Arc<AtomicBool>,
    starved: Arc<AtomicBool>,
}

impl Drop for Ending {
    fn drop(&mut self) {
        if self.state.swap(DONE, Ordering::AcqRel) == ABANDONED {
            self.status.slow_read_ended();
            // semaphore `settle`: a failure wakes no pass, unless the last one left a read unstarted
            if self.good.load(Ordering::Acquire) || self.starved.load(Ordering::Acquire) {
                self.woken.notify_one();
            }
        }
    }
}

struct Flight {
    task: JoinHandle<Outcome>,
    state: Arc<AtomicU8>,
    good: Arc<AtomicBool>,
    // no public flag set named the object when the read started: its bytes are not given to one
    keyed: bool,
    unasked: u8,
}

impl Flight {
    /// Whether the read has ended. Not `task.is_finished()`: the read wakes a pass as it ends, and that pass may run
    /// before the task has returned.
    fn ended(&self) -> bool {
        self.state.load(Ordering::Acquire) == DONE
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

/// The reads of one loader that run on tasks of their own.
#[derive(Default)]
pub(super) struct Reads {
    // none: every read is waited for
    bound: Option<(Arc<dyn Waiter>, Duration)>,
    // how long one read may take from its start, waited for or not (semaphore `startRead`: the pass timeout)
    limit: Duration,
    flights: HashMap<ObjectId, Flight>,
    woken: Arc<Notify>,
    // the pass left a read unstarted: every reader was busy
    starved: Arc<AtomicBool>,
    // the objects that were told to be slow
    told: BTreeSet<ObjectId>,
}

/// What one read is asked with.
pub(super) struct Ask<'a> {
    pub id: ObjectId,
    pub info: &'a ObjectInfo,
    pub limit: u64,
    /// The asker may take what was read under API keys.
    pub keyed: bool,
    /// A read that is started now is one under API keys: no public flag set names the object.
    pub under_keys: bool,
}

impl Reads {
    pub(super) fn set_bound(&mut self, waiter: Arc<dyn Waiter>, interval: Duration) {
        self.bound = Some((waiter, interval.clamp(MIN_BOUND, MAX_BOUND)));
        self.limit = PollSettings::pass_timeout_of(interval);
    }

    /// What a request that is not a read, and that the pass can do without, is given up at.
    pub(super) fn bound(&self) -> Option<(Arc<dyn Waiter>, Duration)> {
        self.bound.clone()
    }

    /// Whether a read of `id` that an earlier pass left still runs.
    pub(super) fn running(&self, id: &ObjectId) -> bool {
        self.flights.get(id).is_some_and(|flight| !flight.ended())
    }

    /// The same bound for another loader.
    pub(super) fn sibling(&self) -> Self {
        let mut sibling = Self::default();
        sibling.bound.clone_from(&self.bound);
        sibling.limit = self.limit;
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
            .is_some_and(|flight| flight.ended() && flight.good.load(Ordering::Acquire))
    }

    /// Asked by a pass for an object that it would answer from what it holds: whether a slow read of it has answered,
    /// so that the pass takes that answer instead, whatever the listing says (semaphore `admit`). Nothing is left for a
    /// later pass: an answer that cannot be taken now is dropped, else it would stand for a later version.
    pub(super) fn take_late(&mut self, id: &ObjectId, keyed: bool) -> bool {
        let Some(flight) = self.flights.get(id) else {
            return false;
        };
        if !flight.ended() {
            return false;
        }
        if flight.good.load(Ordering::Acquire) && (keyed || !flight.keyed) {
            return true;
        }
        self.flights.remove(id);
        false
    }

    /// The start of a pass.
    pub(super) fn pass_began(&self) {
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

    pub(super) async fn read(
        &mut self,
        ask: Ask<'_>,
        source: Arc<dyn Source>,
        status: &Arc<Status>,
    ) -> (Outcome, bool) {
        let under_keys = ask.under_keys;
        let Some((waiter, bound)) = self.bound.clone() else {
            return (
                fetch(source.as_ref(), ask.info, ask.limit).await,
                under_keys,
            );
        };
        if let Some(flight) = self.flights.get(&ask.id) {
            if !flight.ended() && flight.abandon(status) {
                return (Err(SourceError::StillRunning(bound)), under_keys);
            }
            if let Some(mut flight) = self.flights.remove(&ask.id) {
                let answer = (&mut flight.task).await;
                // a failure that came late is not kept: the object is read again
                if let Ok(Ok(object)) = answer
                    && (ask.keyed || !flight.keyed)
                {
                    // the listing names another content than the late one: the next pass reads it at once
                    let listed = &ask.info.version;
                    if !listed.as_str().is_empty() && object.version != *listed {
                        self.woken.notify_one();
                    }
                    self.tell_back(&ask.id);
                    // marked by what it was read under, not by who names the object now
                    return (Ok(object), flight.keyed);
                }
            }
        }
        let running = self.flights.values().filter(|f| !f.ended());
        if running.count() >= MAX_RUNNING {
            self.starved.store(true, Ordering::Release);
            return (Err(SourceError::NotStarted), under_keys);
        }
        let state = Arc::new(AtomicU8::new(RUNNING));
        let good = Arc::new(AtomicBool::new(false));
        let ending = Ending {
            good: Arc::clone(&good),
            starved: Arc::clone(&self.starved),
            state: Arc::clone(&state),
            status: Arc::clone(status),
            woken: Arc::clone(&self.woken),
        };
        let (info, limit, time_limit) = (ask.info.clone(), ask.limit, self.limit);
        let name = label(&ask.id);
        let task = tokio::spawn(
            PassTrace::of_this_pass(async move {
                // caught here: a read that no pass waits for would else end with nothing told
                let request = AssertUnwindSafe(fetch(source.as_ref(), &info, limit));
                // the request is dropped at the limit, so that the object is read again
                let answer = tokio::time::timeout(time_limit, request.catch_unwind())
                    .await
                    .unwrap_or_else(|_| Ok(Err(SourceError::failed("timeout"))))
                    .unwrap_or_else(|_| {
                        tracing::error!(
                            object = %name,
                            "flag source: the read of an object panicked"
                        );
                        Err(SourceError::failed("the read panicked"))
                    });
                ending.good.store(answer.is_ok(), Ordering::Release);
                answer
            })
            .in_current_span()
            .with_current_subscriber(),
        );
        // kept before the wait, so that a pass that is dropped here leaves it for the next one
        let flight = self.flights.entry(ask.id.clone()).or_insert(Flight {
            task,
            state,
            good,
            keyed: under_keys,
            unasked: 0,
        });
        let read_under_keys = flight.keyed;
        let answer = tokio::select! {
            biased;
            answer = &mut flight.task => Some(answer),
            () = waiter.wait(bound) => None,
        };
        let answer = match answer {
            Some(answer) => answer,
            None if flight.abandon(status) => {
                if self.told.insert(ask.id.clone()) {
                    tracing::warn!(
                        object = %label(&ask.id),
                        bound = ?bound,
                        "flag source: the read of an object reached its time bound, the last good version stays"
                    );
                }
                return (Err(SourceError::StillRunning(bound)), under_keys);
            }
            None => (&mut flight.task).await,
        };
        self.flights.remove(&ask.id);
        self.tell_back(&ask.id);
        let answer = answer.unwrap_or_else(|_| Err(SourceError::failed("the read panicked")));
        (answer, read_under_keys)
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
