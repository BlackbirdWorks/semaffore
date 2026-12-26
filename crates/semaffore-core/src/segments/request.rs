//! The request path: what a request asks of the segments, one round trip per connection, and the answers.

use super::{
    Answers, BreakerState, CallOutcome, Command, LookupOutcome, LookupSegment, MAX_IDS_PER_COMMAND,
    Normalize, Permit, Prefetched, Reply, SegmentTally, Segments, SnapshotSegment, StoreError,
    bump, ended, flight::Lead, flight::Part, flight::Told, meta::UnknownReason, normalize_id, set,
    spans::count, spans::count_u64,
};
use crate::{poll, trace::Attr, trace::Child, trace::SpanKind, trace::Trace};
use futures_util::future::join_all;
use semaffore_config::Layout;
use semaffore_config::MissingKey;
use semaffore_config::SegmentOnError;
use semaffore_rules::EvalContext;
use semaffore_rules::SegmentAnswer;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState;
use semaffore_rules::SegmentStatus;
use semaffore_rules::SegmentTerm;
use semaffore_rules::Subject;
use semaffore_rules::subject_ref;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Up to this many answers are kept in a list and found by a scan, as semaphore's `smallBatch`: the few lookups of one
/// flag cost no hashed collection.
pub(super) const SMALL_BATCH: usize = 8;

impl Default for Answers {
    fn default() -> Self {
        Self::Few(Vec::new())
    }
}

impl Answers {
    pub(super) fn get(&self, segment: &str, id: &str) -> Option<&SegmentAnswer> {
        match self {
            Self::Few(list) => list
                .iter()
                .find(|(of, name, _)| of == id && name == segment)
                .map(|(_, _, answer)| answer),
            Self::Many(map) => map.get(id)?.get(segment),
        }
    }

    pub(super) fn insert(&mut self, segment: &str, id: &str, answer: SegmentAnswer) {
        match self {
            Self::Few(list) => {
                if let Some(held) = list
                    .iter_mut()
                    .find(|(of, name, _)| of == id && name == segment)
                {
                    held.2 = answer;
                } else if list.len() < SMALL_BATCH {
                    list.push((id.to_owned(), segment.to_owned(), answer));
                } else {
                    let mut map: HashMap<String, HashMap<String, SegmentAnswer>> = HashMap::new();
                    for (of, name, answer) in list.drain(..) {
                        map.entry(of).or_default().insert(name, answer);
                    }
                    *self = Self::Many(map);
                    self.insert(segment, id, answer);
                }
            }
            Self::Many(map) => {
                if let Some(segments) = map.get_mut(id) {
                    segments.insert(segment.to_owned(), answer);
                } else {
                    let segments = HashMap::from([(segment.to_owned(), answer)]);
                    map.insert(id.to_owned(), segments);
                }
            }
        }
    }

    pub(super) fn extend(&mut self, other: Self) {
        match other {
            Self::Few(list) => {
                for (id, segment, answer) in list {
                    self.insert(&segment, &id, answer);
                }
            }
            Self::Many(map) => {
                for (id, segments) in map {
                    for (segment, answer) in segments {
                        self.insert(&segment, &id, answer);
                    }
                }
            }
        }
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &SegmentAnswer> {
        let (few, many) = match self {
            Self::Few(list) => (Some(list), None),
            Self::Many(map) => (None, Some(map)),
        };
        few.into_iter()
            .flatten()
            .map(|(_, _, answer)| answer)
            .chain(
                many.into_iter()
                    .flat_map(HashMap::values)
                    .flat_map(HashMap::values),
            )
    }
}

impl SegmentTally {
    /// Add the tally of another prefetch.
    pub const fn add(&mut self, other: Self) {
        self.hits = self.hits.saturating_add(other.hits);
        self.misses = self.misses.saturating_add(other.misses);
        self.store_calls = self.store_calls.saturating_add(other.store_calls);
        self.coalesced = self.coalesced.saturating_add(other.coalesced);
        self.unanswered = self.unanswered.saturating_add(other.unanswered);
        self.failed |= other.failed;
        self.timed_out |= other.timed_out;
        if let Some(class) = other.error_class {
            self.note_class(class);
        }
    }

    // the first class stands, except that a cause that is told apart replaces `Other`, as semaphore classifies the
    // joined errors of a batch
    pub(super) const fn note_class(&mut self, class: poll::Class) {
        if matches!(self.error_class, None | Some(poll::Class::Other)) {
            self.error_class = Some(class);
        }
    }
}

impl Prefetched {
    /// What the prefetch did.
    #[must_use]
    pub const fn tally(&self) -> SegmentTally {
        self.tally
    }
}

pub(super) const fn healthy(state: SegmentState) -> SegmentAnswer {
    SegmentAnswer {
        state,
        status: SegmentStatus::Healthy,
    }
}

/// The answer after a call to the store: its state, or a store error when it could not answer.
pub(super) const fn after_call(state: SegmentState, failed: bool) -> SegmentAnswer {
    SegmentAnswer {
        state,
        status: if failed {
            SegmentStatus::StoreError
        } else {
            SegmentStatus::Healthy
        },
    }
}

impl Prefetched {
    /// The answer of a pair; a rule asks several times for each, so nothing is allocated.
    pub(super) fn held(&self, segment: &str, subject: Option<&Value>) -> Option<&SegmentAnswer> {
        let id = id_of(subject?)?;
        self.answers.get(segment, &id)
    }
}

impl SegmentLookup for Prefetched {
    /// An attribute that is no identifier, and a pair that was not asked (a segment nobody defines), is not a member.
    fn answer(&self, segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        self.held(segment, subject)
            .copied()
            .unwrap_or(SegmentAnswer {
                state: SegmentState::NotMember,
                status: SegmentStatus::None,
            })
    }
}

/// The id that the attribute at `path` gives, borrowed from the context: a subject is not copied to be asked about.
pub(super) fn borrowed_id<'a>(ctx: &EvalContext<'a>, path: &[String]) -> Option<Cow<'a, str>> {
    match subject_ref(ctx, path)? {
        Subject::Text(text) => (!text.is_empty()).then_some(Cow::Borrowed(text)),
        Subject::Json(value) => id_of(value),
        Subject::Flag(_) => None,
    }
}

pub(super) fn id_of(value: &Value) -> Option<Cow<'_, str>> {
    match value {
        Value::String(text) if !text.is_empty() => Some(Cow::Borrowed(text)),
        Value::Number(number) => {
            if let Some(int) = number.as_i64() {
                Some(Cow::Owned(int.to_string()))
            } else if let Some(int) = number.as_u64() {
                Some(Cow::Owned(int.to_string()))
            } else {
                let float = number.as_f64()?;
                (float.is_finite() && float.fract() == 0.0)
                    .then(|| Cow::Owned(format!("{float:.0}")))
            }
        }
        _ => None,
    }
}

pub(super) fn resolve(on_error: SegmentOnError, state: SegmentState) -> SegmentState {
    if state != SegmentState::Unknown {
        return state;
    }
    match on_error {
        SegmentOnError::NotMember => SegmentState::NotMember,
        SegmentOnError::Member => SegmentState::Member,
        SegmentOnError::Unknown => SegmentState::Unknown,
    }
}

/// The misses of one connection that its breakers let through, to be asked in one round trip.
pub(super) struct Fetch<'a, 'w> {
    pub(super) misses: Vec<Miss<'w>>,
    pub(super) permits: Vec<Permit<'a>>,
    pub(super) now: Duration,
    pub(super) trace: &'a Trace,
}

/// What a lookup of one id found without asking the connection.
pub(super) enum Settled {
    /// The held set or the cache knew the answer: a hit.
    Cached(SegmentState),
    /// The id is over the limit, or has nothing left once normalised: it can never be stored, so it is not a member
    /// and nothing is asked or cached.
    Unsent,
    /// The segment is in a format that is not read: unknown, with no call to the store.
    Unsupported,
}

/// A miss that goes to the store.
pub(super) struct Miss<'w> {
    pub(super) segment: String,
    /// The id as the caller sent it, borrowed: padding that normalisation trims is not copied for each segment.
    pub(super) raw: &'w str,
    pub(super) id: String,
    /// The generation of the segment when the miss was found.
    pub(super) epoch: u64,
    /// Set on the miss that this evaluation asks the store about.
    pub(super) lead: Option<Lead>,
}

/// What the replies of one call say of each miss.
struct Decoded {
    states: Vec<SegmentState>,
    cacheable: Vec<bool>,
    /// The misses of a set that is missing (`missingKey` `unknown`).
    absent: Vec<bool>,
}

fn decode(replies: Option<&[Result<Reply, StoreError>]>, slots: &[Slot], misses: usize) -> Decoded {
    let mut states = vec![SegmentState::Unknown; misses];
    let mut cacheable = vec![false; misses];
    let mut absent = vec![false; misses];
    if let Some(replies) = replies {
        let mut cursor = replies.iter();
        for slot in slots {
            match slot {
                Slot::Key { at } => {
                    if let Some(Ok(Reply::Exists(found))) = cursor.next() {
                        set(
                            &mut states,
                            &mut cacheable,
                            *at,
                            if *found {
                                SegmentState::Member
                            } else {
                                SegmentState::NotMember
                            },
                        );
                    }
                }
                Slot::Members { ats, exists } => {
                    let key_exists = if *exists {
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
    Decoded {
        states,
        cacheable,
        absent,
    }
}

/// Where the replies of the commands go.
pub(super) enum Slot {
    /// `SMISMEMBER` of the misses at `ats`, preceded (when `exists` is set) by the EXISTS of the set key.
    Members { ats: Vec<usize>, exists: bool },
    /// EXISTS of one member key of `misses[at]`.
    Key { at: usize },
}

impl Segments {
    /// Answer the memberships a flag's rules can need for one evaluation.
    ///
    /// The attribute of each term is the id, the terms of segments that nobody defines are left out (they match nobody). Call it once for a flag, or once for
    /// all the flags of a bulk request. The spans of the lookups are children of `trace`.
    pub async fn prefetch_terms_traced<'a>(
        &self,
        terms: impl IntoIterator<Item = &'a SegmentTerm>,
        ctx: &EvalContext<'_>,
        trace: &Trace,
    ) -> Prefetched {
        let terms: Vec<&SegmentTerm> = terms.into_iter().collect();
        // a few terms are compared with each other: no hashed collection for the usual single flag
        if terms.len() <= SMALL_BATCH {
            let mut ids: Vec<(&str, Cow<'_, str>)> = Vec::with_capacity(terms.len());
            for term in terms {
                if !self.defines(&term.name) {
                    continue;
                }
                if let Some(id) = borrowed_id(ctx, &term.path)
                    && !ids.iter().any(|(name, of)| *name == term.name && *of == id)
                {
                    ids.push((&term.name, id));
                }
            }
            let wanted: Vec<(&str, &str)> =
                ids.iter().map(|(name, id)| (*name, id.as_ref())).collect();
            return self.prefetch_traced(&wanted, trace).await;
        }
        // many flags name the same term, and many segments the same attribute: each attribute is read once
        let mut seen: HashSet<&SegmentTerm> = HashSet::new();
        let mut subjects = HashMap::new();
        let mut named = Vec::new();
        for term in terms {
            if seen.insert(term) && self.defines(&term.name) {
                subjects
                    .entry(&term.path)
                    .or_insert_with(|| borrowed_id(ctx, &term.path));
                named.push(term);
            }
        }
        // two attributes may name one id: the store is asked about the pair once, and the id is not copied for it
        let mut asked = HashSet::new();
        let mut wanted: Vec<(&str, &str)> = Vec::new();
        for term in named {
            if let Some(Some(id)) = subjects.get(&term.path) {
                let pair = (term.name.as_str(), id.as_ref());
                if asked.insert(pair) {
                    wanted.push(pair);
                }
            }
        }
        self.prefetch_traced(&wanted, trace).await
    }

    /// Answer the memberships of `(segment, id)` pairs. All cache misses of all lookup segments of one connection go out
    /// as ONE round trip; an evaluation whose pairs are all answered from memory makes no call.
    ///
    /// Inside a `segmentLookups` span, a child of `trace` (Go `View.Fetch`), with one client span for each call to a store below it. No span when nothing is asked.
    pub async fn prefetch_traced(&self, wanted: &[(&str, &str)], trace: &Trace) -> Prefetched {
        if wanted.is_empty() || !trace.is_on() {
            return self.prefetch_in(wanted, &Trace::off()).await;
        }
        let mut span = trace.child("segmentLookups", SpanKind::Internal);
        let out = self.prefetch_in(wanted, &span.trace()).await;
        self.describe(&mut span, &out.tally, wanted.len());
        out
    }

    // Go `describeSpan`: the connections (names of the bootstrap file) and counts, never a segment, an identifier or
    // the text of an error.
    pub(super) fn describe(&self, span: &mut Child, tally: &SegmentTally, lookups: usize) {
        let result = if tally.timed_out {
            span.fail("timeout");
            "timeout"
        } else if tally.failed {
            span.fail("segment lookups failed");
            "failed"
        } else if tally.unanswered > 0 {
            "unanswered"
        } else {
            "answered"
        };
        let mut connections: Vec<String> = self.stores.keys().cloned().collect();
        connections.sort();
        span.set("semaphore.segment.connections", Attr::Strs(connections));
        span.set("semaphore.segment.lookups", Attr::Int(count(lookups)));
        span.set(
            "semaphore.segment.unanswered",
            Attr::Int(count(tally.unanswered)),
        );
        span.set("semaphore.segment.result", Attr::Str(result.to_owned()));
    }

    pub(super) async fn prefetch_in(&self, wanted: &[(&str, &str)], trace: &Trace) -> Prefetched {
        let mut out = Prefetched::default();
        let mut misses = Vec::new();
        let now = self.clock.elapsed();
        for &(name, raw) in wanted {
            if out.answers.get(name, raw).is_some() {
                continue;
            }
            if let Some(set) = self.statics.get(name) {
                let state = if set.contains(raw) {
                    SegmentState::Member
                } else {
                    SegmentState::NotMember
                };
                out.answers.insert(name, raw, healthy(state));
            } else if self.rejected.contains_key(name) {
                let answer = SegmentAnswer {
                    state: SegmentState::NotMember,
                    status: SegmentStatus::NotConfigured,
                };
                out.answers.insert(name, raw, answer);
            } else if let Some(snap) = self.snapshots.get(name) {
                out.answers
                    .insert(name, raw, self.snapshot_state(name, snap, raw));
            } else if let Some(seg) = self.lookups.get(name) {
                match self.cached_or_miss(name, seg, raw, now) {
                    Ok(Settled::Cached(state)) => {
                        out.tally.hits = out.tally.hits.saturating_add(1);
                        out.answers.insert(name, raw, healthy(state));
                    }
                    // answered, not looked up and not cached: neither a hit nor a miss
                    Ok(Settled::Unsent) => {
                        out.answers
                            .insert(name, raw, healthy(SegmentState::NotMember));
                    }
                    Ok(Settled::Unsupported) => {
                        seg.state.count_unknown(UnknownReason::UnsupportedFormat);
                        let state = resolve(seg.spec.on_error, SegmentState::Unknown);
                        out.answers.insert(name, raw, after_call(state, true));
                    }
                    Err(miss) => misses.push(miss),
                }
            }
        }
        // a second round only for the lookups whose caller went away with their call
        while !misses.is_empty() {
            misses = self.round(misses, now, &mut out, trace).await;
        }
        out.tally.unanswered = count_u64(
            out.answers
                .values()
                .filter(|answer| answer.state == SegmentState::Unknown)
                .count(),
        );
        out
    }

    /// Ask the store about the misses that no call is out for, one call for each connection and all at once, so a
    /// store that hangs delays no other (semaphore `Begin`, then `Wait`); then wait for the calls of others. All own calls end before the first wait, so two evaluations never wait for each other. Returns the
    /// lookups that nobody answered.
    pub(super) async fn round<'w>(
        &self,
        misses: Vec<Miss<'w>>,
        now: Duration,
        out: &mut Prefetched,
        trace: &Trace,
    ) -> Vec<Miss<'w>> {
        let mut by_connection: HashMap<&str, Vec<Miss<'w>>> = HashMap::new();
        let mut joined = Vec::new();
        for mut miss in misses {
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            match seg.flights.enlist(&miss.id, miss.epoch) {
                Part::Wait(waiting) => joined.push((miss, waiting)),
                Part::Lead(lead) => {
                    // a call that ended between the first look and this one has filled the cache
                    let cached = seg.cache.get(&miss.id, now);
                    if let Some(state) = cached {
                        out.tally.hits = out.tally.hits.saturating_add(1);
                        seg.state.count_late_hit();
                        lead.publish(Told::answered(state));
                        out.answers.insert(&miss.segment, miss.raw, healthy(state));
                        continue;
                    }
                    out.tally.misses = out.tally.misses.saturating_add(1);
                    miss.lead = Some(lead);
                    by_connection
                        .entry(seg.spec.connection.as_str())
                        .or_default()
                        .push(miss);
                }
            }
        }
        let mut calls = Vec::new();
        for misses in by_connection.into_values() {
            let (misses, permits) = self.admit(misses, now, out);
            calls.push(self.fetch(Fetch {
                misses,
                permits,
                now,
                trace,
            }));
        }
        for got in join_all(calls).await {
            out.tally.add(got.tally);
            out.answers.extend(got.answers);
        }
        let mut left = Vec::new();
        for (mut miss, mut waiting) in joined {
            let told = waiting
                .wait_for(Option::is_some)
                .await
                .ok()
                .and_then(|told| *told);
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            let Some(told) = told else {
                // asked again as of now: a version that changed meanwhile has its own call, which this one joins
                miss.epoch = seg.epoch.load(Ordering::Acquire);
                left.push(miss);
                continue;
            };
            out.tally.coalesced = out.tally.coalesced.saturating_add(1);
            out.tally.failed |= told.failed;
            out.tally.timed_out |= told.timed_out;
            if let Some(class) = told.class {
                out.tally.note_class(class);
            }
            if let Some(reason) = told.reason {
                seg.state.count_unknown(reason);
            }
            out.answers.insert(
                &miss.segment,
                miss.raw,
                after_call(resolve(seg.spec.on_error, told.state), told.failed),
            );
        }
        left
    }

    pub(super) fn snapshot_state(
        &self,
        name: &str,
        snap: &SnapshotSegment,
        raw: &str,
    ) -> SegmentAnswer {
        let Ok(id) = normalize_id(snap.spec.normalize, raw, self.max_id) else {
            snap.oversize
                .note(name, raw.len(), self.max_id, self.clock.as_ref());
            return healthy(SegmentState::NotMember);
        };
        // Go `normalized.Answer`: under trim-lower an id with no key, the empty id too, is not asked of the set
        if snap.spec.normalize == Normalize::TrimLower && id.is_empty() {
            return healthy(SegmentState::NotMember);
        }
        let held = snap.members.load();
        let state = match &**held {
            // the writer's form, or the form a set loaded by hand holds
            Some(set) if set.contains(&id) || set.contains(raw) => SegmentState::Member,
            Some(_) => SegmentState::NotMember,
            None => SegmentState::Unknown,
        };
        // an unknown answer of a set that is missing (missingKey unknown) is healthy while the last answer of the
        // store was "missing" (semaphore `answerNoSet`); one of a set that was never loaded, or whose refresh then
        // failed, holds no set to serve as stale data: a store error
        let failed = state == SegmentState::Unknown
            && (!snap.loaded.load(Ordering::Acquire) || snap.failing.load(Ordering::Acquire));
        let old = !failed
            && (snap.failing.load(Ordering::Acquire) || snap.overdue.load(Ordering::Acquire));
        SegmentAnswer {
            state: resolve(snap.spec.on_error, state),
            status: if failed {
                SegmentStatus::StoreError
            } else if old {
                SegmentStatus::Stale
            } else {
                SegmentStatus::Healthy
            },
        }
    }

    pub(super) fn cached_or_miss<'w>(
        &self,
        name: &str,
        seg: &LookupSegment,
        raw: &'w str,
        now: Duration,
    ) -> Result<Settled, Miss<'w>> {
        let Ok(id) = normalize_id(seg.spec.normalize, raw, self.max_id) else {
            seg.oversize
                .note(name, raw.len(), self.max_id, self.clock.as_ref());
            return Ok(Settled::Unsent); // over the limit
        };
        // Go `segState.normalize`: an id that trims to nothing names no member, so the store is not asked for ""
        if id.is_empty() && !raw.is_empty() {
            return Ok(Settled::Unsent);
        }
        if seg.unsupported.load(Ordering::Acquire) {
            return Ok(Settled::Unsupported);
        }
        if let Some(state) = Self::held_answer(seg, &id, now) {
            bump(&self.stats.hits, 1);
            seg.state.count_lookup(true);
            return Ok(Settled::Cached(state));
        }
        let hit = seg.cache.get(&id, now);
        if let Some(state) = hit {
            bump(&self.stats.hits, 1);
            seg.state.count_lookup(true);
            return Ok(Settled::Cached(state));
        }
        bump(&self.stats.misses, 1);
        seg.state.count_lookup(false);
        Err(Miss {
            segment: name.to_owned(),
            raw,
            id,
            epoch: seg.epoch.load(Ordering::Acquire),
            lead: None,
        })
    }

    /// The answer of the held set while it is younger than the ttl; an older set is dropped.
    pub(super) fn held_answer(
        seg: &LookupSegment,
        id: &str,
        now: Duration,
    ) -> Option<SegmentState> {
        let guard = seg.held.load();
        let held = (**guard).as_ref()?;
        if now.saturating_sub(held.read_at) < seg.spec.ttl {
            return Some(if held.members.contains(id) {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            });
        }
        // only the set that was seen: a refresh may have held a fresh one since
        seg.held.compare_and_swap(&*guard, Arc::new(None));
        None
    }

    /// The one round trip of a connection, within the bound of a call; `None` when the store gave no reply.
    pub(super) async fn ask(
        &self,
        seg: &LookupSegment,
        commands: &[Command],
        tally: &mut SegmentTally,
        trace: &Trace,
    ) -> Option<Vec<Result<Reply, StoreError>>> {
        let connection = seg.spec.connection.as_str();
        let store = self.stores.get(connection)?;
        if commands.is_empty() {
            return None;
        }
        bump(&self.stats.round_trips, 1);
        tally.store_calls = tally.store_calls.saturating_add(1);
        let asked = self.clock.elapsed();
        // a call over the bound is a store that did not answer: the segments follow their `onError`
        let reply = self
            .call
            .run(store.round_trip_traced(commands, trace))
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

    pub(super) async fn fetch(
        &self,
        Fetch {
            misses,
            mut permits,
            now,
            trace,
        }: Fetch<'_, '_>,
    ) -> Prefetched {
        let mut out = Prefetched::default();
        let misses = misses.as_slice();
        let (commands, slots) = self.plan(misses);
        let mut call = SegmentTally::default();
        // the misses are of one connection: the state of any of their segments is its state
        let asked = misses
            .first()
            .and_then(|miss| self.lookups.get(&miss.segment));
        let replies = match asked {
            Some(seg) => self.ask(seg, &commands, &mut call, trace).await,
            None => None,
        };
        out.tally.add(call);
        let Decoded {
            states,
            cacheable,
            absent,
        } = decode(replies.as_deref(), &slots, misses.len());
        let call_failed = !commands.is_empty()
            && replies
                .as_ref()
                .is_none_or(|replies| replies.iter().any(Result::is_err));
        Self::record_call(&mut permits, misses, &states, call_failed);
        for (at, miss) in misses.iter().enumerate() {
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            let state = states.get(at).copied().unwrap_or(SegmentState::Unknown);
            if cacheable.get(at).copied().unwrap_or(false) {
                let ttl = if state == SegmentState::Member {
                    seg.spec.ttl
                } else {
                    seg.spec.negative_ttl
                };
                // a new generation since the lookup began: the answer is for this evaluation only
                seg.cache.put_if(&miss.id, state, (now, ttl), || {
                    seg.epoch.load(Ordering::Acquire) == miss.epoch
                });
            }
            let missing = Self::note_absent(&miss.segment, seg, state, absent.get(at));
            // a missing set is a healthy answer only while its call succeeded (semaphore `deliver`)
            let failed = state == SegmentState::Unknown && (call_failed || !missing);
            let why = if call.timed_out {
                UnknownReason::Timeout
            } else if call_failed {
                UnknownReason::Store
            } else {
                UnknownReason::Unanswered
            };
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
                });
            }
            out.answers.insert(
                &miss.segment,
                miss.raw,
                after_call(resolve(seg.spec.on_error, state), failed),
            );
        }
        out
    }

    /// The line when the store changes its answer for a segment: a warning when it is first found missing (with
    /// `missingKey` `unknown`, so its lookups stay unknown), an info line when it is found again (semaphore
    /// `noteAbsent`). One line for each change of a segment, however many flag sets hold it. It carries no id.
    /// Returns whether the set of this lookup was missing.
    pub(super) fn note_absent(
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
            Self::tell_back(name);
        }
        missing
    }

    pub(super) fn tell_back(name: &str) {
        tracing::info!(
            segment = name,
            "a segment that was missing exists in the store again"
        );
    }

    /// Lets an open breaker probe at once when the store has opened its lost connection again since the breaker last
    /// looked while open (semaphore `reviveBreaker`).
    pub(super) fn revive(&self, seg: &LookupSegment) {
        let Some(breaker) = &seg.breaker else {
            return;
        };
        if breaker.state() != BreakerState::Open {
            return;
        }
        let Some(store) = self.stores.get(&seg.spec.connection) else {
            return;
        };
        let done = store.reconnects();
        if seg.recovered.swap(done, Ordering::Relaxed) != done {
            breaker.revive();
        }
    }

    /// Ask the breaker of each segment once for this call. The misses of a refused segment are answered here by its
    /// `onError` and are not sent.
    pub(super) fn admit<'a, 'w>(
        &'a self,
        misses: Vec<Miss<'w>>,
        now: Duration,
        out: &mut Prefetched,
    ) -> (Vec<Miss<'w>>, Vec<Permit<'a>>) {
        let mut permits: Vec<Permit<'a>> = Vec::new();
        let mut admitted = Vec::with_capacity(misses.len());
        for miss in misses {
            let Some((name, seg)) = self.lookups.get_key_value(&miss.segment) else {
                continue;
            };
            if !permits.iter().any(|permit| permit.name == name) {
                let breaker = seg.breaker.as_ref();
                self.revive(seg);
                let (generation, entered) = breaker.map_or((None, None), |b| b.admit(now));
                if let Some(entered) = entered {
                    seg.state.count_transition(entered);
                }
                permits.push(Permit {
                    name,
                    state: &seg.state,
                    breaker,
                    generation,
                    clock: self.clock.as_ref(),
                });
            }
            let allowed = permits.iter().any(|permit| {
                permit.name == name && (permit.breaker.is_none() || permit.generation.is_some())
            });
            if allowed {
                admitted.push(miss);
                continue;
            }
            // not a miss that goes to the store (semaphore counts it as short circuited)
            out.tally.misses = out.tally.misses.saturating_sub(1);
            out.tally.failed = true;
            out.tally.note_class(poll::Class::Other);
            seg.state.count_unknown(UnknownReason::CircuitOpen);
            if let Some(lead) = &miss.lead {
                lead.publish(Told {
                    failed: true,
                    class: Some(poll::Class::Other),
                    reason: Some(UnknownReason::CircuitOpen),
                    ..Told::answered(SegmentState::Unknown)
                });
            }
            out.answers.insert(
                &miss.segment,
                miss.raw,
                after_call(resolve(seg.spec.on_error, SegmentState::Unknown), true),
            );
        }
        (admitted, permits)
    }

    /// Tell each breaker how the call went for its segment (semaphore `Resolver.settle`).
    pub(super) fn record_call(
        permits: &mut [Permit<'_>],
        misses: &[Miss],
        states: &[SegmentState],
        call_failed: bool,
    ) {
        for permit in permits {
            let (mut total, mut unknown) = (0_usize, 0_usize);
            for (miss, state) in misses.iter().zip(states) {
                if miss.segment == permit.name {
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

    /// The commands of a call: a set segment is one `SMISMEMBER` per 1000 ids (and an `EXISTS` of its key first when a
    /// missing set means unknown); a keys segment is one `EXISTS` per id.
    pub(super) fn plan(&self, misses: &[Miss]) -> (Vec<Command>, Vec<Slot>) {
        let mut commands = Vec::new();
        let mut slots = Vec::new();
        let mut by_set: Vec<(&str, Vec<usize>)> = Vec::new();
        for (at, miss) in misses.iter().enumerate() {
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            if seg.spec.layout == Layout::Keys {
                if !miss.id.is_empty() {
                    commands.push(Command::Exists {
                        key: format!("{}{}", seg.spec.key, miss.id),
                    });
                    slots.push(Slot::Key { at });
                }
                continue;
            }
            match by_set.iter_mut().find(|(name, _)| *name == miss.segment) {
                Some((_, list)) => list.push(at),
                None => by_set.push((miss.segment.as_str(), vec![at])),
            }
        }
        for (name, list) in by_set {
            let Some(seg) = self.lookups.get(name) else {
                continue;
            };
            for chunk in list.chunks(MAX_IDS_PER_COMMAND) {
                let exists = seg.spec.missing == MissingKey::Unknown;
                if exists {
                    commands.push(Command::Exists {
                        key: seg.spec.key.clone(),
                    });
                }
                let ids = chunk
                    .iter()
                    .filter_map(|at| misses.get(*at))
                    .map(|miss| miss.id.clone())
                    .collect();
                commands.push(Command::Members {
                    key: seg.spec.key.clone(),
                    ids,
                });
                slots.push(Slot::Members {
                    ats: chunk.to_vec(),
                    exists,
                });
            }
        }
        for command in &commands {
            match command {
                Command::Members { .. } => bump(&self.stats.members_commands, 1),
                Command::Exists { .. } => bump(&self.stats.exists_commands, 1),
            }
        }
        (commands, slots)
    }
}
