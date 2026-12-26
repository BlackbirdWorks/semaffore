//! The call of one connection for the lookups that missed. It runs in a task of its own, so it ends with its answer or
//! its bound whether or not the request that started it still waits (semaphore `resolver.go` `newCall`,
//! `context.WithoutCancel`, and `settle.go` `run`): the breaker is settled, the cache written and the waiters told.
//! One task for each store call, at most one for a `(segment, id)` of one generation, and none for a cache hit.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use semaffore_config::SegmentOnError;
use semaffore_rules::SegmentState;
use tracing::Instrument;

use super::request::{Miss, Slot, after_call, resolve};
use super::{
    CallBound, CallOutcome, Command, LookupSegment, Permit, Prefetched, Reply, SegmentTally,
    Segments, Store, StoreError, bump, ended, flight::Lead, flight::Told, set,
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

/// The call of one connection.
struct Call {
    /// `None`: the connection has no store, or there is nothing to send.
    store: Option<Arc<dyn Store>>,
    commands: Vec<Command>,
    slots: Vec<Slot>,
    asked: Vec<Asked>,
    permits: Vec<Permit>,
    bound: CallBound,
    now: Duration,
    trace: Trace,
}

impl Segments {
    /// Start the call of the misses of one connection that the breakers let through. The task is spawned here, before
    /// the future is first polled: dropping the future ends only the wait.
    pub(super) fn start<'w>(
        &self,
        misses: Vec<Miss<'w>>,
        permits: Vec<Permit>,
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
        if sent == 1 {
            bump(&self.stats.round_trips, 1);
        }
        let mut waited: Vec<(String, &'w str, SegmentOnError)> = Vec::with_capacity(misses.len());
        let mut asked = Vec::with_capacity(misses.len());
        for miss in misses {
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            waited.push((miss.segment.clone(), miss.raw, seg.spec.on_error));
            asked.push(Asked {
                segment: Arc::clone(seg),
                name: miss.segment,
                id: miss.id,
                epoch: miss.epoch,
                lead: miss.lead,
            });
        }
        let call = Call {
            store,
            commands,
            slots,
            asked,
            permits,
            bound: self.call.clone(),
            now,
            trace: trace.clone(),
        };
        // a panic is logged and leaves the lookups without an answer
        let task = tokio::spawn(guarded("segment lookup", call.run()).in_current_span());
        async move {
            let (tally, states) = task.await.ok().flatten().unwrap_or_else(|| {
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
                ..Prefetched::default()
            };
            let lost = (SegmentState::Unknown, true);
            let states = states.into_iter().chain(std::iter::repeat(lost));
            for ((name, raw, on_error), (state, failed)) in waited.into_iter().zip(states) {
                out.answers
                    .insert(&name, raw, after_call(resolve(on_error, state), failed));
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
        // a call over the bound is a store that did not answer: the segments follow their `onError`
        let reply = self
            .bound
            .run(store.round_trip_traced(&self.commands, &self.trace))
            .await
            .unwrap_or_else(|| {
                tally.timed_out = true;
                Err(StoreError::Timeout)
            });
        seg.state.observe_lookup(connection, ended(&reply));
        // a failed call, or a reply that is an error for any command (semaphore `LookupError` with `Failed > 0`)
        if reply
            .as_ref()
            .map_or(true, |replies| replies.iter().any(Result::is_err))
        {
            tally.failed = true;
            seg.state.count_store_error();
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
        reply.ok()
    }

    /// Ask, settle the breakers, write the cache and tell the waiters. Returns the state of each miss, before
    /// `onError`, and whether it failed.
    async fn run(mut self) -> (SegmentTally, Vec<(SegmentState, bool)>) {
        let mut call = SegmentTally::default();
        let replies = self.ask(&mut call).await;
        let count = self.asked.len();
        let mut states = vec![SegmentState::Unknown; count];
        let mut cacheable = vec![false; count];
        let mut absent = vec![false; count];
        if let Some(replies) = &replies {
            let mut cursor = replies.iter();
            for slot in &self.slots {
                match *slot {
                    Slot::Key { at } => {
                        if let Some(Ok(Reply::Exists(found))) = cursor.next() {
                            set(
                                &mut states,
                                &mut cacheable,
                                at,
                                if *found {
                                    SegmentState::Member
                                } else {
                                    SegmentState::NotMember
                                },
                            );
                        }
                    }
                    Slot::Members { ref ats, exists } => {
                        let key_exists = if exists {
                            match cursor.next() {
                                Some(Ok(Reply::Exists(found))) => Some(*found),
                                Some(Ok(Reply::Flags(_)) | Err(_)) | None => None,
                            }
                        } else {
                            Some(true)
                        };
                        let Some(Ok(Reply::Flags(flags))) = cursor.next() else {
                            continue;
                        };
                        for (at, flag) in ats.iter().zip(flags) {
                            if *flag {
                                set(&mut states, &mut cacheable, *at, SegmentState::Member);
                            } else if key_exists == Some(true) {
                                set(&mut states, &mut cacheable, *at, SegmentState::NotMember);
                            }
                            // a non-member of a missing set (missingKey unknown) or a failed EXISTS stays unknown
                            else if key_exists == Some(false)
                                && let Some(slot) = absent.get_mut(*at)
                            {
                                *slot = true;
                            }
                        }
                    }
                }
            }
        }
        let call_failed = !self.commands.is_empty()
            && replies
                .as_ref()
                .is_none_or(|replies| replies.iter().any(Result::is_err));
        record_call(&mut self.permits, &self.asked, &states, call_failed);
        let mut answers = Vec::with_capacity(count);
        for (at, miss) in self.asked.iter().enumerate() {
            let seg = &miss.segment;
            let state = states.get(at).copied().unwrap_or(SegmentState::Unknown);
            if cacheable.get(at).copied().unwrap_or(false) {
                let ttl = if state == SegmentState::Member {
                    seg.spec.ttl
                } else {
                    seg.spec.negative_ttl
                };
                // a new generation since the lookup began: the answer is for those that waited only
                seg.cache.put_if(&miss.id, state, (self.now, ttl), || {
                    seg.epoch.load(Ordering::Acquire) == miss.epoch
                });
            }
            let missing = note_absent(&miss.name, seg, state, absent.get(at));
            // a missing set is a healthy answer only while its call succeeded (semaphore `deliver`)
            let failed = state == SegmentState::Unknown && (call_failed || !missing);
            // after the cache has it, so a lookup that finds no flight finds the answer
            if let Some(lead) = &miss.lead {
                lead.publish(Told {
                    state,
                    failed,
                    timed_out: failed && call.timed_out,
                    class: call.error_class.filter(|_| failed),
                });
            }
            answers.push((state, failed));
        }
        (call, answers)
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
    call_failed: bool,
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
        } else if call_failed {
            CallOutcome::Failure
        } else if unknown == total {
            CallOutcome::Neutral
        } else {
            CallOutcome::Success
        });
    }
}
