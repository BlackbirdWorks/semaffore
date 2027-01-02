//! The request path: what a request asks of the segments, one round trip per connection, and the answers.

mod answers;
pub(super) use answers::Asking;
pub(super) use answers::Decoded;
use answers::Enlisted;
use answers::Joined;
pub(super) use answers::Miss;
pub(super) use answers::SMALL_BATCH;
pub(super) use answers::Settled;
pub(super) use answers::Slot;
pub(super) use answers::after_call;
pub(super) use answers::borrowed_id;
pub(super) use answers::decode;
use answers::describe_capped;
use answers::describe_refused;
use answers::distinct_pairs;
pub(super) use answers::healthy;
use answers::place;
use answers::refuse;
pub(super) use answers::resolve;

use super::call::Admitted;
use super::gate::Gate;
use super::{
    Answers, LookupSegment, MAX_IDS_PER_COMMAND, Normalize, Permit, Prefetched, Segments,
    SnapshotSegment, Why, flight::Part, flight::Told, meta::UnknownReason, normalize_id_cow,
};
use crate::evaluation::SegmentTally;
use crate::store::{Command, count, count_u64};
use crate::{poll, trace::Attr, trace::Child, trace::SpanKind, trace::Trace};
use futures_util::future::join_all;
use semaffore_config::Layout;
use semaffore_config::MissingKey;
use semaffore_rules::EvalContext;
use semaffore_rules::SegmentAnswer;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState;
use semaffore_rules::SegmentStatus;
use semaffore_rules::SegmentTerm;
use semaffore_rules::Subject;
use serde_json::Value;
use smallvec::SmallVec;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// The id of each attribute that the terms of a batch name.
type Subjects<'a, 'c> = HashMap<&'a Vec<String>, Option<Cow<'c, str>>, foldhash::fast::RandomState>;

/// Zero-allocation result for a single-term non-traced lookup hit.
pub(crate) enum OneLookup<'a, 'c> {
    Empty,
    Hit {
        segment: &'a str,
        id: Cow<'c, str>,
        answer: SegmentAnswer,
        tally: SegmentTally,
    },
    Full(Prefetched),
}

impl OneLookup<'_, '_> {
    pub(crate) const fn tally(&self) -> SegmentTally {
        match self {
            Self::Empty => SegmentTally {
                hits: 0,
                misses: 0,
                coalesced: 0,
                store_calls: 0,
                unanswered: 0,
                failed: false,
                timed_out: false,
                error_class: None,
            },
            Self::Hit { tally, .. } => *tally,
            Self::Full(prefetched) => prefetched.tally(),
        }
    }

    pub(crate) fn answer_to(
        &self,
        term: &SegmentTerm,
        ctx: &EvalContext<'_>,
    ) -> Option<SegmentAnswer> {
        match self {
            Self::Empty => None,
            Self::Full(prefetched) => prefetched.answer_to(term, ctx),
            Self::Hit {
                segment: held_seg,
                id: held_id,
                answer,
                ..
            } => {
                if term.name != *held_seg {
                    return None;
                }
                let id = borrowed_id(ctx, &term.path)?;
                (id.as_ref() == held_id.as_ref()).then_some(*answer)
            }
        }
    }
}

impl SegmentLookup for OneLookup<'_, '_> {
    fn answer(&self, segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        const UNASKED: SegmentAnswer = SegmentAnswer {
            state: SegmentState::NotMember,
            status: SegmentStatus::None,
        };
        match self {
            Self::Empty => UNASKED,
            Self::Full(prefetched) => prefetched.answer(segment, subject),
            Self::Hit {
                segment: held_seg,
                id: held_id,
                answer,
                ..
            } => {
                if segment != *held_seg {
                    return UNASKED;
                }
                let Some(id) = subject.and_then(crate::evaluation::id_of) else {
                    return UNASKED;
                };
                if id.as_ref() == held_id.as_ref() {
                    *answer
                } else {
                    UNASKED
                }
            }
        }
    }

    fn answer_subject(&self, segment: &str, subject: Option<Subject<'_>>) -> SegmentAnswer {
        const UNASKED: SegmentAnswer = SegmentAnswer {
            state: SegmentState::NotMember,
            status: SegmentStatus::None,
        };
        match self {
            Self::Empty => UNASKED,
            Self::Full(prefetched) => prefetched.answer_subject(segment, subject),
            Self::Hit {
                segment: held_seg,
                id: held_id,
                answer,
                ..
            } => {
                if segment != *held_seg {
                    return UNASKED;
                }
                let id = match subject {
                    Some(Subject::Text(text)) if !text.is_empty() => Cow::Borrowed(text),
                    Some(Subject::Json(value)) => match crate::evaluation::id_of(value) {
                        Some(id) => id,
                        None => return UNASKED,
                    },
                    Some(Subject::Text(_) | Subject::Flag(_)) | None => return UNASKED,
                };
                if id.as_ref() == held_id.as_ref() {
                    *answer
                } else {
                    UNASKED
                }
            }
        }
    }
}

fn count_unanswered(answers: &Answers) -> u64 {
    match answers {
        Answers::Empty => 0,
        Answers::One { answer, .. } => u64::from(answer.state == SegmentState::Unknown),
        Answers::Few(_) | Answers::OneId { .. } | Answers::Many { .. } => count_u64(
            answers
                .values()
                .filter(|answer| answer.state == SegmentState::Unknown)
                .count(),
        ),
    }
}

enum OneOutcome<'s, 'w> {
    Undefined,
    Hit(SegmentAnswer, SegmentTally),
    Miss(&'s LookupSegment, Miss<'w>, Duration),
}

impl Segments {
    /// Fast path for a flag with exactly one `segment()` term: avoids `Box<str>` and `Prefetched` allocation on
    /// non-traced static, snapshot, rejected, and cache hits, and avoids double-checking on a miss.
    pub(crate) async fn prefetch_one_traced<'a, 'c>(
        &self,
        term: &'a SegmentTerm,
        ctx: &EvalContext<'c>,
        trace: &Trace,
    ) -> OneLookup<'a, 'c> {
        let Some(id) = borrowed_id(ctx, &term.path) else {
            return OneLookup::Empty;
        };
        let name = term.name.as_str();
        if trace.is_on() {
            if !self.defines(name) {
                return OneLookup::Empty;
            }
            return OneLookup::Full(
                Box::pin(self.prefetch_traced(&[(name, id.as_ref())], trace)).await,
            );
        }
        match self.try_one_hit(name, id.as_ref()) {
            OneOutcome::Undefined => OneLookup::Empty,
            OneOutcome::Hit(answer, tally) => OneLookup::Hit {
                segment: name,
                id,
                answer,
                tally,
            },
            OneOutcome::Miss(seg, miss, now) => {
                seg.state.count_lookup(false);
                let mut out = Prefetched {
                    answers: Answers::sized(1),
                    ..Prefetched::default()
                };
                Box::pin(self.round(vec![miss], now, &mut out, trace)).await;
                out.tally.unanswered = count_unanswered(&out.answers);
                OneLookup::Full(out)
            }
        }
    }

    fn try_one_hit<'s, 'w>(&'s self, name: &str, raw: &'w str) -> OneOutcome<'s, 'w> {
        if !self.statics.is_empty()
            && let Some(set) = self.statics.get(name)
        {
            let state = if set.contains(raw) {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            };
            return OneOutcome::Hit(healthy(state), SegmentTally::default());
        }
        if !self.rejected.is_empty() && self.rejected.contains_key(name) {
            let answer = SegmentAnswer {
                state: SegmentState::NotMember,
                status: SegmentStatus::NotConfigured,
            };
            return OneOutcome::Hit(answer, SegmentTally::default());
        }
        if !self.snapshots.is_empty()
            && let Some(snap) = self.snapshots.get(name)
        {
            let answer = self.snapshot_state(name, snap, raw);
            let tally = SegmentTally {
                unanswered: u64::from(answer.state == SegmentState::Unknown),
                ..SegmentTally::default()
            };
            return OneOutcome::Hit(answer, tally);
        }
        if !self.lookups.is_empty()
            && let Some((key, seg)) = self.lookups.get_key_value(name)
        {
            return self.try_one_lookup_hit(key, seg, raw);
        }
        OneOutcome::Undefined
    }

    fn try_one_lookup_hit<'s, 'w>(
        &'s self,
        name: &Arc<str>,
        seg: &'s LookupSegment,
        raw: &'w str,
    ) -> OneOutcome<'s, 'w> {
        let now = self.clock.elapsed();
        let (answer, hits) = match self.cached_or_miss(name, seg, raw, now) {
            Ok(Settled::Cached(state)) => (healthy(state), 1),
            Ok(Settled::Unsent) => (healthy(SegmentState::NotMember), 0),
            Ok(Settled::Unsupported) => {
                seg.state.count_unknown(UnknownReason::UnsupportedFormat);
                let state = resolve(seg.spec.on_error, SegmentState::Unknown);
                (after_call(state, true), 0)
            }
            Err(miss) => return OneOutcome::Miss(seg, miss, now),
        };
        let tally = SegmentTally {
            hits,
            unanswered: u64::from(answer.state == SegmentState::Unknown),
            ..SegmentTally::default()
        };
        OneOutcome::Hit(answer, tally)
    }

    /// Prefetch already-deduplicated `terms` (from `FlagSetState::whole_terms`) without allocating a `Vec` or `HashSet`
    /// to collect/deduplicate them again.
    pub(crate) async fn prefetch_unique_terms_traced(
        &self,
        terms: &[SegmentTerm],
        ctx: &EvalContext<'_>,
        trace: &Trace,
    ) -> Prefetched {
        if terms.is_empty() {
            return Prefetched::default();
        }
        if let [only] = terms {
            if !self.defines(&only.name) {
                return Prefetched::default();
            }
            let Some(id) = borrowed_id(ctx, &only.path) else {
                return Prefetched::default();
            };
            let pair = [(only.name.as_str(), id.as_ref())];
            return self.prefetch_traced(&pair, trace).await;
        }
        if terms.len() <= SMALL_BATCH {
            let ids = self.few_unique_ids(terms, ctx);
            let wanted: SmallVec<[(&str, &str); SMALL_BATCH]> =
                ids.iter().map(|(name, id)| (*name, id.as_ref())).collect();
            return self.prefetch_traced(&wanted, trace).await;
        }
        let (subjects, named) = self.unique_subjects(terms, ctx);
        let wanted = distinct_pairs(&subjects, named);
        self.prefetch_traced(&wanted, trace).await
    }

    fn few_unique_ids<'a, 'c>(
        &self,
        terms: &'a [SegmentTerm],
        ctx: &EvalContext<'c>,
    ) -> SmallVec<[(&'a str, Cow<'c, str>); SMALL_BATCH]> {
        let mut ids: SmallVec<[(&'a str, Cow<'c, str>); SMALL_BATCH]> =
            SmallVec::with_capacity(terms.len());
        for term in terms {
            if !self.defines(&term.name) {
                continue;
            }
            if let Some(id) = borrowed_id(ctx, &term.path)
                && !ids.iter().any(|(name, of)| *name == term.name && *of == id)
            {
                ids.push((term.name.as_str(), id));
            }
        }
        ids
    }

    fn unique_subjects<'a, 'c>(
        &self,
        terms: &'a [SegmentTerm],
        ctx: &EvalContext<'c>,
    ) -> (Subjects<'a, 'c>, Vec<&'a SegmentTerm>) {
        let mut subjects: Subjects<'a, 'c> = Subjects::default();
        let mut named = Vec::with_capacity(terms.len());
        for term in terms {
            if self.defines(&term.name) {
                subjects
                    .entry(&term.path)
                    .or_insert_with(|| borrowed_id(ctx, &term.path));
                named.push(term);
            }
        }
        (subjects, named)
    }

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
        let mut iter = terms.into_iter();
        let Some(first) = iter.next() else {
            return Prefetched::default();
        };
        let Some(second) = iter.next() else {
            if !self.defines(&first.name) {
                return Prefetched::default();
            }
            let Some(id) = borrowed_id(ctx, &first.path) else {
                return Prefetched::default();
            };
            let pair = [(first.name.as_str(), id.as_ref())];
            return self.prefetch_traced(&pair, trace).await;
        };
        let mut collected = vec![first, second];
        collected.extend(iter);
        // a few terms are compared with each other: no hashed collection for the usual single flag
        if collected.len() <= SMALL_BATCH {
            let ids = self.few_ids(collected, ctx);
            let wanted: Vec<(&str, &str)> =
                ids.iter().map(|(name, id)| (*name, id.as_ref())).collect();
            return self.prefetch_traced(&wanted, trace).await;
        }
        let (subjects, named) = self.named_subjects(collected, ctx);
        let wanted = distinct_pairs(&subjects, named);
        self.prefetch_traced(&wanted, trace).await
    }

    /// The pairs of a few terms that name a defined segment, each once, found by comparing them.
    fn few_ids<'a, 'c>(
        &self,
        terms: Vec<&'a SegmentTerm>,
        ctx: &EvalContext<'c>,
    ) -> Vec<(&'a str, Cow<'c, str>)> {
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
        ids
    }

    /// The distinct terms of many that name a defined segment, and the id of each attribute they name.
    fn named_subjects<'a, 'c>(
        &self,
        terms: Vec<&'a SegmentTerm>,
        ctx: &EvalContext<'c>,
    ) -> (Subjects<'a, 'c>, Vec<&'a SegmentTerm>) {
        // many flags name the same term, and many segments the same attribute: each attribute is read once
        // the terms and their paths are from the flags, not from the request: the faster hasher
        let mut seen: HashSet<&SegmentTerm, foldhash::fast::RandomState> =
            HashSet::with_capacity_and_hasher(terms.len(), foldhash::fast::RandomState::default());
        let mut subjects = Subjects::default();
        let mut named = Vec::with_capacity(terms.len());
        for term in terms {
            if seen.insert(term) && self.defines(&term.name) {
                subjects
                    .entry(&term.path)
                    .or_insert_with(|| borrowed_id(ctx, &term.path));
                named.push(term);
            }
        }
        (subjects, named)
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
        self.describe(&mut span, &out, wanted.len());
        out
    }

    // Go `describeSpan`: the connections (names of the bootstrap file) and counts, never an identifier or the text of
    // an error. A refusal of a breaker is told with the segment it is of, which Go does not.
    fn describe(&self, span: &mut Child, out: &Prefetched, lookups: usize) {
        let tally = &out.tally;
        // one description: a breaker that refused is told before what a call of another segment met
        let breaker = out.refused.iter().any(|r| matches!(r.why, Why::Open(_)));
        if breaker {
            span.fail("segment breaker open");
            describe_refused(span, &out.refused);
        }
        let capped = out.refused.iter().find_map(|r| match r.why {
            Why::Capped(limit) => Some((r.connection.as_str(), limit)),
            Why::Open(_) => None,
        });
        if let Some((connection, limit)) = capped {
            if !breaker {
                span.fail("segment lookup concurrency limit");
            }
            describe_capped(span, connection, limit);
        }
        // the status is told by now: what follows only names the result
        let told = !out.refused.is_empty();
        let result = if tally.timed_out {
            if !told {
                span.fail("timeout");
            }
            "timeout"
        } else if tally.failed {
            if !told {
                span.fail("segment lookups failed");
            }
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
        let mut out = Prefetched {
            answers: Answers::sized(wanted.len()),
            ..Prefetched::default()
        };
        let mut misses = Vec::new();
        let mut now: Option<Duration> = None;
        let single = wanted.len() == 1;
        for &(name, raw) in wanted {
            if !single && out.answers.get(name, raw).is_some() {
                continue;
            }
            if let Some(miss) = self.prefetch_one_pair(name, raw, &mut now, &mut out) {
                misses.push(miss);
            }
        }
        if !misses.is_empty() {
            let at = *now.get_or_insert_with(|| self.clock.elapsed());
            // box the cold miss state machine so hit/static/snapshot futures stay small
            Box::pin(self.round(misses, at, &mut out, trace)).await;
        }
        out.tally.unanswered = count_unanswered(&out.answers);
        out
    }

    fn prefetch_one_pair<'w>(
        &self,
        name: &str,
        raw: &'w str,
        now: &mut Option<Duration>,
        out: &mut Prefetched,
    ) -> Option<Miss<'w>> {
        if !self.statics.is_empty()
            && let Some((key, set)) = self.statics.get_key_value(name)
        {
            let state = if set.contains(raw) {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            };
            out.answers.insert(Arc::clone(key), raw, healthy(state));
            return None;
        }
        if !self.rejected.is_empty() && self.rejected.contains_key(name) {
            let answer = SegmentAnswer {
                state: SegmentState::NotMember,
                status: SegmentStatus::NotConfigured,
            };
            out.answers.insert(Arc::from(name), raw, answer);
            return None;
        }
        if !self.snapshots.is_empty()
            && let Some((key, snap)) = self.snapshots.get_key_value(name)
        {
            out.answers
                .insert(Arc::clone(key), raw, self.snapshot_state(name, snap, raw));
            return None;
        }
        if !self.lookups.is_empty()
            && let Some((key, seg)) = self.lookups.get_key_value(name)
        {
            let at = *now.get_or_insert_with(|| self.clock.elapsed());
            return self.look_up((key, seg), raw, at, out);
        }
        None
    }

    /// Answer one pair of a lookup segment from what is held here; the miss when the store has to be asked.
    fn look_up<'w>(
        &self,
        (name, seg): (&Arc<str>, &LookupSegment),
        raw: &'w str,
        now: Duration,
        out: &mut Prefetched,
    ) -> Option<Miss<'w>> {
        match self.cached_or_miss(name, seg, raw, now) {
            Ok(Settled::Cached(state)) => {
                out.tally.hits = out.tally.hits.saturating_add(1);
                out.answers.insert(Arc::clone(name), raw, healthy(state));
            }
            // answered, not looked up and not cached: neither a hit nor a miss
            Ok(Settled::Unsent) => {
                out.answers
                    .insert(Arc::clone(name), raw, healthy(SegmentState::NotMember));
            }
            Ok(Settled::Unsupported) => {
                seg.state.count_unknown(UnknownReason::UnsupportedFormat);
                let state = resolve(seg.spec.on_error, SegmentState::Unknown);
                out.answers
                    .insert(Arc::clone(name), raw, after_call(state, true));
            }
            // counted here and not in `cached_or_miss`: the fast path of one term asks it first, and comes here on a miss
            Err(miss) => {
                seg.state.count_lookup(false);
                return Some(miss);
            }
        }
        None
    }

    /// Ask the store about the misses that no call is out for, one call for each connection and all at once, so a
    /// store that hangs delays no other (semaphore `Begin`, then `Wait`); then wait for the calls of others. Every
    /// call runs in a task of its own ([`Segments::start`]), so no evaluation waits for another that waits for it.
    pub(super) async fn round(
        &self,
        misses: Vec<Miss<'_>>,
        now: Duration,
        out: &mut Prefetched,
        trace: &Trace,
    ) {
        let Enlisted {
            by_connection,
            joined,
        } = self.enlist(misses, now, out);
        let mut calls = Vec::new();
        for (connection, misses) in by_connection {
            let gate = self.gate(&misses);
            // looked at first: a breaker asked under a full cap would turn half open for a probe that is never sent
            let full = gate.is_some_and(Gate::full);
            let asking = Asking {
                now,
                traced: trace.is_on(),
                full,
            };
            let (misses, permits) = self.admit(misses, out, asking);
            if misses.is_empty() {
                continue;
            }
            // after the breakers: what an open one refuses takes no place under the cap
            match place(gate, full, connection, now) {
                Ok(place) => {
                    let admitted = Admitted { permits, place };
                    calls.push(self.start(misses, admitted, now, trace));
                }
                // the permits of the breakers drop with nothing recorded: a refusal here is no failure of the store
                Err(limit) => self.refuse_capped(misses, limit, out, trace.is_on()),
            }
        }
        match calls.len() {
            0 => {}
            1 => {
                if let Some(call) = calls.pop() {
                    let got = call.await;
                    out.tally.add(got.tally);
                    out.answers.extend(got.answers);
                }
            }
            _ => {
                for got in join_all(calls).await {
                    out.tally.add(got.tally);
                    out.answers.extend(got.answers);
                }
            }
        }
        self.hear_joined(joined, out, trace).await;
    }

    /// Sort the misses into those this evaluation asks the store about, by connection, and those another call is out
    /// for.
    fn enlist<'s, 'w>(
        &'s self,
        misses: Vec<Miss<'w>>,
        now: Duration,
        out: &mut Prefetched,
    ) -> Enlisted<'s, 'w> {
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
                    let cached = seg.cache.get(&miss.id, miss.epoch, now);
                    if let Some(state) = cached {
                        out.tally.hits = out.tally.hits.saturating_add(1);
                        seg.state.count_late_hit();
                        lead.publish(Told::answered(state));
                        out.answers
                            .insert(Arc::clone(&miss.segment), miss.raw, healthy(state));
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
        Enlisted {
            by_connection,
            joined,
        }
    }

    /// Wait for what the calls of others tell of the misses that joined them.
    async fn hear_joined(&self, joined: Vec<Joined<'_>>, out: &mut Prefetched, trace: &Trace) {
        for (miss, mut waiting) in joined {
            let told = waiting
                .wait_for(Option::is_some)
                .await
                .ok()
                .and_then(|told| *told);
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            // closed with nothing told: the task of the call panicked (or the runtime ends)
            let told = told.unwrap_or(Told {
                failed: true,
                class: Some(poll::Class::Other),
                ..Told::answered(SegmentState::Unknown)
            });
            out.tally.coalesced = out.tally.coalesced.saturating_add(1);
            out.tally.failed |= told.failed;
            out.tally.timed_out |= told.timed_out;
            if let Some(class) = told.class {
                out.tally.note_class(class);
            }
            if let Some(reason) = told.reason {
                seg.state.count_unknown(reason);
            }
            if matches!(told.refusal, Some(Why::Capped(_))) {
                seg.state.count_refused();
            }
            if let Some(why) = told.refusal.filter(|_| trace.is_on()) {
                out.note_refused(&miss.segment, seg, why);
            }
            out.answers.insert(
                Arc::clone(&miss.segment),
                miss.raw,
                after_call(resolve(seg.spec.on_error, told.state), told.failed),
            );
        }
    }

    pub(super) fn snapshot_state(
        &self,
        name: &str,
        snap: &SnapshotSegment,
        raw: &str,
    ) -> SegmentAnswer {
        let Ok(id) = normalize_id_cow(snap.spec.normalize, raw, self.max_id) else {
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
            Some(set)
                if set.contains(&id)
                    || (snap.spec.normalize != Normalize::None
                        && id.as_ref() != raw
                        && set.contains(raw)) =>
            {
                SegmentState::Member
            }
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
        name: &Arc<str>,
        seg: &LookupSegment,
        raw: &'w str,
        now: Duration,
    ) -> Result<Settled, Miss<'w>> {
        let Ok(id) = normalize_id_cow(seg.spec.normalize, raw, self.max_id) else {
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
            seg.state.count_lookup(true);
            return Ok(Settled::Cached(state));
        }
        let hit = seg.cache.get(&id, seg.epoch.load(Ordering::Acquire), now);
        if let Some(state) = hit {
            seg.state.count_lookup(true);
            return Ok(Settled::Cached(state));
        }
        Err(Miss {
            segment: Arc::clone(name),
            raw,
            id: id.into_owned(),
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
        breaker.revive_after(|| {
            let store = self.stores.get(&seg.spec.connection)?;
            Some(store.reconnects())
        });
    }

    /// Ask the breaker of each segment once for this call. The misses of a refused segment are answered here by its
    /// `onError` and are not sent. Under a full cap nothing is sent: a breaker only says whether it refuses.
    pub(super) fn admit<'w>(
        &self,
        misses: Vec<Miss<'w>>,
        out: &mut Prefetched,
        asking: Asking,
    ) -> (Vec<Miss<'w>>, Vec<Permit>) {
        let mut permits: Vec<Permit> = Vec::new();
        let mut admitted = Vec::with_capacity(misses.len());
        for miss in misses {
            let Some((name, seg)) = self.lookups.get_key_value(&miss.segment) else {
                continue;
            };
            if !permits.iter().any(|permit| permit.name == name.as_ref()) {
                permits.push(self.permit(name, seg, asking));
            }
            let refusal = permits
                .iter()
                .find(|permit| permit.name == name.as_ref())
                .and_then(|permit| permit.refusal);
            if refusal.is_none() {
                admitted.push(miss);
                continue;
            }
            seg.state.count_unknown(UnknownReason::CircuitOpen);
            if let Some(why) = refusal {
                refuse(&miss, seg, Why::Open(why), out, asking.traced);
            }
        }
        (admitted, permits)
    }

    /// What the breaker of one segment says of this call.
    fn permit(&self, name: &str, seg: &Arc<LookupSegment>, asking: Asking) -> Permit {
        self.revive(seg);
        let (generation, refusal, entered) = seg.breaker.as_ref().map_or((None, None, None), |b| {
            if asking.full {
                return (None, b.would_refuse(asking.now), None);
            }
            let (admitted, entered) = b.admit(asking.now);
            (admitted.ok(), admitted.err(), entered)
        });
        if let Some(entered) = entered {
            seg.state.count_transition(entered);
        }
        Permit {
            name: name.to_owned(),
            generation,
            refusal,
            segment: Arc::clone(seg),
            clock: Arc::clone(&self.clock),
        }
    }

    /// The cap of the connection of these misses; `None` with no cap, or with no miss.
    fn gate(&self, misses: &[Miss]) -> Option<&Gate> {
        let limit = self.call.concurrency()?;
        let seg = misses.first().and_then(|m| self.lookups.get(&m.segment))?;
        Some(seg.state.cap(limit))
    }

    /// Answer the misses of a connection that has `limit` calls out by their `onError`: the store is not asked.
    fn refuse_capped(&self, misses: Vec<Miss>, limit: usize, out: &mut Prefetched, traced: bool) {
        for miss in misses {
            if let Some(seg) = self.lookups.get(&miss.segment) {
                seg.state.count_refused();
                refuse(&miss, seg, Why::Capped(limit), out, traced);
            }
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
            match by_set
                .iter_mut()
                .find(|(name, _)| *name == miss.segment.as_ref())
            {
                Some((_, list)) => list.push(at),
                None => by_set.push((miss.segment.as_ref(), vec![at])),
            }
        }
        for (name, list) in by_set {
            let Some(seg) = self.lookups.get(name) else {
                continue;
            };
            plan_set(seg, &list, misses, (&mut commands, &mut slots));
        }
        (commands, slots)
    }
}

/// The commands of the misses at `list` of one set segment: one for each 1000 ids.
fn plan_set(
    seg: &LookupSegment,
    list: &[usize],
    misses: &[Miss],
    (commands, slots): (&mut Vec<Command>, &mut Vec<Slot>),
) {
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

#[cfg(test)]
mod tests {
    //! The flights of a segment are private: a lookup that waits for the call of another is reached only from here.

    use std::collections::BTreeMap;
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Arc;
    use std::time::Duration;

    use semaffore_breaker::BreakerState;

    use super::{Miss, Normalize, Part, Prefetched, Told, UnknownReason, Why};
    use crate::store::{Command, Members, Reply, StoreError};
    use crate::trace::{Attr, SpanKind, Trace};
    use crate::{
        BoxFuture, CallBound, ConnStates, SegmentSetup, Span, SpanEnd, Store, SystemTicker,
    };
    use rstest::rstest;
    use semaffore_breaker::Refusal;
    use semaffore_rules::SegmentState;

    struct Silent;

    impl Store for Silent {
        fn round_trip<'a>(
            &'a self,
            _: &'a [Command],
        ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
            Box::pin(std::future::pending())
        }

        fn members<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
            Box::pin(async { Ok(None) })
        }

        fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
            Box::pin(async { Ok(None) })
        }
    }

    struct Traced;

    impl crate::Parent for Traced {
        fn child(&self, _: &str, _: SpanKind) -> Box<dyn Span> {
            Box::new(Self)
        }
    }

    impl Span for Traced {
        fn finish(&mut self, _: SpanEnd) {}

        fn trace(&self) -> Trace {
            Trace::on(Arc::new(Self))
        }

        fn set(&mut self, _: &'static str, _: Attr) {}

        fn fail(&mut self, _: &str) {}

        fn ok(&mut self) {}
    }

    /// The refusal of the call that was waited for is told as it was, whatever the breaker says by then.
    #[rstest]
    #[tokio::test]
    async fn a_waiter_tells_the_refusal_of_the_call_it_waited_for() {
        let store: Arc<dyn Store> = Arc::new(Silent);
        let setup = SegmentSetup {
            stores: BTreeMap::from([("c".to_owned(), store)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(SystemTicker::start()),
            lru: None,
            max_id: 0,
            normalize: Normalize::None,
            states: ConnStates::default(),
            call: CallBound::default(),
        };
        let (document, _) = semaffore_config::SegmentsDocument::from_yaml_noting(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: c, mode: lookup}\n",
        )
        .unwrap();
        let definitions = document.segments;
        let segments = setup.build(&definitions);
        let seg = Arc::clone(&segments.lookups["s"]);
        let Part::Lead(lead) = seg.flights.enlist("alice", 0) else {
            panic!("no flight is open yet");
        };
        let why = Refusal {
            state: BreakerState::Open,
            timed_out: true,
            failures: 5,
            open_for: Duration::from_secs(3),
            probe_in: Duration::from_secs(7),
        };
        let miss = Miss {
            segment: Arc::from("s"),
            raw: "alice",
            id: "alice".to_owned(),
            epoch: 0,
            lead: None,
        };
        let mut out = Prefetched::default();
        let trace = Trace::on(Arc::new(Traced));
        {
            let mut round = pin!(segments.round(vec![miss], Duration::ZERO, &mut out, &trace));
            let waits = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(round.as_mut().poll(cx).is_pending())
            });
            assert!(waits.await, "it waits for the flight");
            // the breaker of the segment is closed: nothing of the refusal is left to read in it
            lead.publish(Told {
                failed: true,
                reason: Some(UnknownReason::CircuitOpen),
                refusal: Some(Why::Open(why)),
                ..Told::answered(SegmentState::Unknown)
            });
            round.await;
        }
        let told: Vec<_> = out
            .refused
            .iter()
            .map(|r| (r.segment.as_str(), r.why))
            .collect();
        assert_eq!(told, [("s", Why::Open(why))]);
    }
}
