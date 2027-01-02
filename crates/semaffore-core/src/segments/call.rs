//! The call of one connection for the lookups that missed. It runs in a task of its own, so it ends with its answer or
//! its bound whether or not the request that started it still waits (semaphore `resolver.go` `newCall`,
//! `context.WithoutCancel`, and `settle.go` `run`): the breaker is settled, the cache written and the waiters told.
//! One task for each store call, at most one for a `(segment, id)` of one generation, and none for a cache hit.
//!
//! [`ConnStates`](super::ConnStates) owns the tasks, so that a stop waits for them and ends what outlives its bound. Each ends at the call bound, so the
//! calls in flight are at most the distinct `(segment, id)` asked within one `lookupTimeout`. By default there is no count
//! limit, as in semaphore; `segments.resolver.default.concurrency` sets one for each connection (semaphore's `maxOverdue` counts calls that ran past the bound, and none does here: the bound drops them).

use crate::evaluation::SegmentTally;
use crate::store::{Command, Reply, Store, StoreError};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use semaffore_config::SegmentOnError;
use semaffore_rules::SegmentState;
use tokio::sync::OwnedSemaphorePermit;
use tracing::Instrument;

use super::meta::UnknownReason;
use super::request::{Decoded, Miss, Slot, after_call, decode, resolve};
use super::{
    CallBound, CallOutcome, LookupOutcome, LookupSegment, Permit, Prefetched, Segments, Ticker,
    ended, flight::Lead, flight::Told, lru::Held,
};
use crate::{guarded, poll, trace::Trace};

/// What the task owns of one miss: nothing of it is borrowed from the request.
struct Asked {
    segment: Arc<LookupSegment>,
    name: String,
    id: String,
    /// The generation of the segment when the miss was found.
    epoch: u64,
    lead: Option<Lead>,
}

/// What let one call through: the breakers of its segments, and its place under the cap of the connection.
pub(super) struct Admitted {
    pub(super) permits: Vec<Permit>,
    /// `None` with no cap.
    pub(super) place: Option<OwnedSemaphorePermit>,
}

/// The call of one connection.
struct Call {
    /// `None`: the connection has no store, or there is nothing to send.
    store: Option<Arc<dyn Store>>,
    commands: Vec<Command>,
    slots: Vec<Slot>,
    asked: Vec<Asked>,
    permits: Vec<Permit>,
    /// The place of this call under the cap of its connection; `None` with no cap.
    place: Option<OwnedSemaphorePermit>,
    bound: CallBound,
    /// The instant the request read ahead of this call: an answer expires counted from it, not from the reply.
    now: Duration,
    /// Times the store call.
    clock: Arc<dyn Ticker>,
    trace: Trace,
    /// Set once `ask` counts a store error, so a later panic does not count it twice.
    counted_error: Arc<AtomicBool>,
}

impl Segments {
    /// Start the call of the misses of one connection that the breakers let through. The task is spawned here, before
    /// the future is first polled: dropping the future ends only the wait.
    pub(super) fn start<'w>(
        &self,
        misses: Vec<Miss<'w>>,
        admitted: Admitted,
        now: Duration,
        trace: &Trace,
    ) -> impl Future<Output = Prefetched> + use<'w> {
        let (commands, slots) = self.plan(&misses);
        // the misses are of one connection: that of any of their segments
        let store = misses
            .first()
            .and_then(|miss| self.lookups.get(&miss.segment))
            .and_then(|seg| self.stores.get(&seg.spec.connection))
            .filter(|_| !commands.is_empty())
            .map(Arc::clone);
        let sent = u64::from(store.is_some());
        let mut waited: Vec<(Arc<str>, &'w str, SegmentOnError)> = Vec::with_capacity(misses.len());
        let mut asked = Vec::with_capacity(misses.len());
        for miss in misses {
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            waited.push((Arc::clone(&miss.segment), miss.raw, seg.spec.on_error));
            asked.push(Asked {
                segment: Arc::clone(seg),
                name: miss.segment.to_string(),
                id: miss.id,
                epoch: miss.epoch,
                lead: miss.lead,
            });
        }
        // the misses are of one connection: the state of any of their segments is its state
        let counted = store
            .as_ref()
            .and_then(|_| asked.first())
            .map(|asked| Arc::clone(&asked.segment));
        if let Some(segment) = &counted {
            segment.state.count_round_trip(&commands);
        }
        let counted_error = Arc::new(AtomicBool::new(false));
        let call = Call {
            store,
            commands,
            slots,
            asked,
            permits: admitted.permits,
            place: admitted.place,
            bound: self.call.clone(),
            now,
            clock: Arc::clone(&self.clock),
            trace: trace.clone(),
            counted_error: Arc::clone(&counted_error),
        };
        // a panic is logged and leaves the lookups without an answer, as a stop that ends the call does
        let end = self.states.end.clone();
        let run = async move {
            let ended = guarded("segment lookup", end.run_until_cancelled(call.run())).await;
            if ended.is_none()
                && !counted_error.swap(true, Ordering::Relaxed)
                && let Some(segment) = counted
            {
                segment.state.count_store_error();
            }
            ended.flatten()
        };
        let task = self.states.calls.spawn(run.in_current_span());
        async move {
            let ended = task.await.ok().flatten();
            let (tally, states) = ended.unwrap_or_else(|| {
                let tally = SegmentTally {
                    store_calls: sent,
                    failed: true,
                    error_class: Some(poll::Class::Other),
                    ..SegmentTally::default()
                };
                (tally, Vec::new())
            });
            let mut out = Prefetched {
                tally,
                answers: super::Answers::sized(waited.len()),
                ..Prefetched::default()
            };
            let lost = (SegmentState::Unknown, true);
            let states = states.into_iter().chain(std::iter::repeat(lost));
            for ((name, raw, on_error), (state, failed)) in waited.into_iter().zip(states) {
                out.answers
                    .insert(name, raw, after_call(resolve(on_error, state), failed));
            }
            out
        }
    }
}

impl Call {
    /// The one round trip, within the bound of a call; `None` when the store gave no reply.
    async fn ask(&self, tally: &mut SegmentTally) -> Option<Vec<Result<Reply, StoreError>>> {
        let store = self.store.as_ref()?;
        // the misses are of one connection: the state of any of their segments is its state
        let seg = &self.asked.first()?.segment;
        let connection = seg.spec.connection.as_str();
        tally.store_calls = tally.store_calls.saturating_add(1);
        let asked = self.clock.elapsed();
        // a call over the bound is a store that did not answer: the segments follow their `onError`
        let reply = self
            .bound
            .run(store.round_trip_traced(&self.commands, &self.trace))
            .await
            .unwrap_or_else(|| {
                tally.timed_out = true;
                Err(StoreError::Timeout)
            });
        let took = self.clock.elapsed().saturating_sub(asked);
        seg.state.observe_lookup(connection, ended(&reply));
        // a failed call, or a reply that is an error for any command (semaphore `LookupError` with `Failed > 0`)
        let failed = reply
            .as_ref()
            .map_or(true, |replies| replies.iter().any(Result::is_err));
        if failed {
            tally.failed = true;
            if !self.counted_error.swap(true, Ordering::Relaxed) {
                seg.state.count_store_error();
            }
        }
        // every failure is looked at: a timeout of any command is the timeout of the call, wherever it stands
        // (semaphore `LookupError`: the most severe class)
        let errors = reply
            .iter()
            .flatten()
            .filter_map(|reply| reply.as_ref().err())
            .chain(reply.as_ref().err());
        for error in errors {
            tally.note_class(error.class());
            // a lookup that waited its bound for the first dial ran over it, as a call does
            tally.timed_out |= error.class() == poll::Class::Timeout;
        }
        // the tally is the one of this call alone
        seg.state.time_lookup(
            took,
            if tally.timed_out {
                LookupOutcome::Timeout
            } else if failed {
                LookupOutcome::Error
            } else {
                LookupOutcome::Ok
            },
        );
        reply.ok()
    }

    /// Ask, settle the breakers, write the cache and tell the waiters. Returns the state of each miss, before
    /// `onError`, and whether it failed.
    async fn run(mut self) -> (SegmentTally, Vec<(SegmentState, bool)>) {
        let mut call = SegmentTally::default();
        let replies = self.ask(&mut call).await;
        // the store call is over: its place is free before any waiter is told. A call that is ended or panics before
        // this drops it with the call.
        drop(self.place.take());
        let Decoded {
            states,
            cacheable,
            absent,
        } = decode(replies.as_deref(), &self.slots, self.asked.len());
        let call_failed = !self.commands.is_empty()
            && replies
                .as_ref()
                .is_none_or(|replies| replies.iter().any(Result::is_err));
        let failure = if call.timed_out {
            CallOutcome::TimedOut
        } else {
            CallOutcome::Failure
        };
        let failure = call_failed.then_some(failure);
        record_call(&mut self.permits, &self.asked, &states, failure);
        let mut answers = Vec::with_capacity(self.asked.len());
        for (at, miss) in self.asked.iter().enumerate() {
            let seg = &miss.segment;
            let state = states.get(at).copied().unwrap_or(SegmentState::Unknown);
            if cacheable.get(at).copied().unwrap_or(false) {
                cache_answer(miss, state, self.now);
            }
            let missing = note_absent(&miss.name, seg, state, absent.get(at));
            // a missing set is a healthy answer only while its call succeeded (semaphore `deliver`)
            let failed = state == SegmentState::Unknown && (call_failed || !missing);
            let why = why_unknown(&call, call_failed);
            let reason = failed.then_some(why);
            if let Some(reason) = reason {
                seg.state.count_unknown(reason);
            }
            // after the cache has it, so a lookup that finds no flight finds the answer
            if let Some(lead) = &miss.lead {
                lead.publish(Told {
                    state,
                    failed,
                    timed_out: failed && call.timed_out,
                    class: call.error_class.filter(|_| failed),
                    reason,
                    refusal: None,
                });
            }
            answers.push((state, failed));
        }
        (call, answers)
    }
}

/// Keep the answer of a lookup, for the ttl of its state.
fn cache_answer(miss: &Asked, state: SegmentState, now: Duration) {
    let seg = &miss.segment;
    let ttl = if state == SegmentState::Member {
        seg.spec.ttl
    } else {
        seg.spec.negative_ttl
    };
    // a new generation since the lookup began: the answer is for those that waited only
    if seg.epoch.load(Ordering::Acquire) == miss.epoch {
        let epoch = miss.epoch;
        let expires = now.saturating_add(ttl);
        seg.cache.put(
            &miss.id,
            Held {
                state,
                epoch,
                expires,
            },
        );
    }
}

/// Why a lookup of this call that failed is unknown.
const fn why_unknown(call: &SegmentTally, call_failed: bool) -> UnknownReason {
    if call.timed_out {
        UnknownReason::Timeout
    } else if call_failed {
        UnknownReason::Store
    } else {
        UnknownReason::Unanswered
    }
}

/// The line when the store changes its answer for a segment: a warning when it is first found missing (with
/// `missingKey` `unknown`, so its lookups stay unknown), an info line when it is found again (semaphore
/// `noteAbsent`). One line for each change of a segment, however many flag sets hold it. It carries no id.
/// Returns whether the set of this lookup was missing.
fn note_absent(
    name: &str,
    seg: &LookupSegment,
    state: SegmentState,
    missing: Option<&bool>,
) -> bool {
    let missing = missing == Some(&true);
    // an answer that is unknown for another reason says nothing of the set
    let absent = match (state, missing) {
        (SegmentState::Unknown, true) => true,
        (SegmentState::Unknown, false) => return missing,
        (SegmentState::Member | SegmentState::NotMember, _) => false,
    };
    // the common case writes nothing: one load
    if seg.absent.load(Ordering::Relaxed) == absent
        || seg.absent.swap(absent, Ordering::Relaxed) == absent
    {
        return missing;
    }
    if absent {
        tracing::warn!(
            segment = name,
            "a segment does not exist in the store and says missingKey unknown: its lookups stay unknown and \
             the failure policy (onError) of the segment applies"
        );
    } else {
        Segments::tell_back(name);
    }
    missing
}

/// Tell each breaker how the call went for its segment (semaphore `Resolver.settle`).
fn record_call(
    permits: &mut [Permit],
    misses: &[Asked],
    states: &[SegmentState],
    failure: Option<CallOutcome>,
) {
    for permit in permits {
        let (mut total, mut unknown) = (0_usize, 0_usize);
        for (miss, state) in misses.iter().zip(states) {
            if miss.name == permit.name {
                total = total.saturating_add(1);
                if *state == SegmentState::Unknown {
                    unknown = unknown.saturating_add(1);
                }
            }
        }
        permit.record(if unknown == 0 {
            CallOutcome::Success
        } else if let Some(failure) = failure {
            failure
        } else if unknown == total {
            CallOutcome::Neutral
        } else {
            CallOutcome::Success
        });
    }
}
