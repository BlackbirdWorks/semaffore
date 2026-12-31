//! The request path: what a request asks of the segments, one round trip per connection, and the answers.

use super::call::Admitted;
use super::gate::Gate;
use super::{
    Answers, BreakerState, Command, LookupSegment, MAX_IDS_PER_COMMAND, NameMap, Normalize, Permit,
    Prefetched, Refused, Reply, SegmentTally, Segments, SnapshotSegment, StoreError, Why,
    flight::Lead, flight::Part, flight::Told, flight::Waiting, meta::UnknownReason, normalize_id,
    set, spans::count, spans::count_u64,
};
use crate::{poll, trace::Attr, trace::Child, trace::SpanKind, trace::Trace};
use futures_util::future::join_all;
use semaffore_breaker::Refusal;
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
use tokio::sync::OwnedSemaphorePermit;

/// The id of each attribute that the terms of a batch name.
type Subjects<'a, 'c> = HashMap<&'a Vec<String>, Option<Cow<'c, str>>, foldhash::fast::RandomState>;

/// The `(segment, id)` pairs to ask for, each once.
fn distinct_pairs<'a>(
    subjects: &'a Subjects<'a, '_>,
    named: Vec<&'a SegmentTerm>,
) -> Vec<(&'a str, &'a str)> {
    // two attributes may name one id: the store is asked about the pair once, and the id is not copied for it
    // with one attribute the pairs are as distinct as the terms. The ids are from the request: the standard hasher
    let several = subjects.len() > 1;
    let mut asked = HashSet::with_capacity(if several { named.len() } else { 0 });
    let mut wanted: Vec<(&str, &str)> = Vec::with_capacity(named.len());
    for term in named {
        if let Some(Some(id)) = subjects.get(&term.path) {
            let pair = (term.name.as_str(), id.as_ref());
            if !several || asked.insert(pair) {
                wanted.push(pair);
            }
        }
    }
    wanted
}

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
            Self::Many { ids, .. } => ids.get(id)?.get(segment),
        }
    }

    /// Room for `pairs` answers: a hashed table is sized once instead of growing while it is filled.
    pub(super) fn sized(pairs: usize) -> Self {
        if pairs > SMALL_BATCH {
            Self::Many {
                ids: HashMap::new(),
                expected: pairs,
            }
        } else {
            Self::Few(Vec::with_capacity(pairs))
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
                } else {
                    // [`Self::sized`] chose the list: at most [`SMALL_BATCH`] pairs are asked
                    list.push((id.to_owned(), segment.to_owned(), answer));
                }
            }
            Self::Many { ids, expected } => {
                if let Some(segments) = ids.get_mut(id) {
                    segments.insert(segment.to_owned(), answer);
                } else {
                    // a request with one targeting key, the usual one, asks every pair of its first id
                    let room = if ids.is_empty() { *expected } else { 0 };
                    let mut segments = NameMap::with_capacity_and_hasher(
                        room,
                        foldhash::fast::RandomState::default(),
                    );
                    segments.insert(segment.to_owned(), answer);
                    ids.insert(id.to_owned(), segments);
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
            Self::Many { ids, .. } => {
                for (id, segments) in ids {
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
            Self::Many { ids, .. } => (None, Some(ids)),
        };
        few.into_iter()
            .flatten()
            .map(|(_, _, answer)| answer)
            .chain(
                many.into_iter()
                    .flat_map(HashMap::values)
                    .flat_map(|names| names.values()),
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

    /// The answer that a rule with `term` reads; `None` when the pair was not asked.
    pub(crate) fn answer_to(
        &self,
        term: &SegmentTerm,
        ctx: &EvalContext<'_>,
    ) -> Option<SegmentAnswer> {
        let id = borrowed_id(ctx, &term.path)?;
        self.answers.get(&term.name, &id).copied()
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

/// A miss that waits for the call of another, and where its answer comes.
type Joined<'w> = (Miss<'w>, Waiting);

/// The misses of one evaluation, sorted by who asks about them.
struct Enlisted<'s, 'w> {
    by_connection: HashMap<&'s str, Vec<Miss<'w>>>,
    joined: Vec<Joined<'w>>,
}

/// What the replies of one call say of each miss.
pub(super) struct Decoded {
    pub(super) states: Vec<SegmentState>,
    pub(super) cacheable: Vec<bool>,
    /// The misses of a set that is missing (`missingKey` `unknown`).
    pub(super) absent: Vec<bool>,
}

pub(super) fn decode(
    replies: Option<&[Result<Reply, StoreError>]>,
    slots: &[Slot],
    misses: usize,
) -> Decoded {
    let mut decoded = Decoded {
        states: vec![SegmentState::Unknown; misses],
        cacheable: vec![false; misses],
        absent: vec![false; misses],
    };
    if let Some(replies) = replies {
        let mut cursor = replies.iter();
        for slot in slots {
            match slot {
                Slot::Key { at } => decoded.key_reply(cursor.next(), *at),
                Slot::Members { ats, exists } => decoded.member_replies(&mut cursor, ats, *exists),
            }
        }
    }
    decoded
}

impl Decoded {
    /// The reply of the `EXISTS` of one member key.
    fn key_reply(&mut self, reply: Option<&Result<Reply, StoreError>>, at: usize) {
        if let Some(Ok(Reply::Exists(found))) = reply {
            let state = if *found {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            };
            set(&mut self.states, &mut self.cacheable, at, state);
        }
    }

    /// The replies of one `SMISMEMBER` of the misses at `ats`, and of the `EXISTS` before it when `exists` is set.
    fn member_replies(
        &mut self,
        cursor: &mut std::slice::Iter<'_, Result<Reply, StoreError>>,
        ats: &[usize],
        exists: bool,
    ) {
        let key_exists = if exists {
            match cursor.next() {
                Some(Ok(Reply::Exists(found))) => Some(*found),
                Some(Ok(Reply::Flags(_)) | Err(_)) | None => None,
            }
        } else {
            Some(true)
        };
        let Some(Ok(Reply::Flags(flags))) = cursor.next() else {
            return;
        };
        for (at, flag) in ats.iter().zip(flags) {
            if *flag {
                set(
                    &mut self.states,
                    &mut self.cacheable,
                    *at,
                    SegmentState::Member,
                );
            } else if key_exists == Some(true) {
                set(
                    &mut self.states,
                    &mut self.cacheable,
                    *at,
                    SegmentState::NotMember,
                );
            }
            // a non-member of a missing set (missingKey unknown) or a failed EXISTS stays unknown
            else if key_exists == Some(false)
                && let Some(slot) = self.absent.get_mut(*at)
            {
                *slot = true;
            }
        }
    }
}

/// Where the replies of the commands go.
pub(super) enum Slot {
    /// `SMISMEMBER` of the misses at `ats`, preceded (when `exists` is set) by the EXISTS of the set key.
    Members { ats: Vec<usize>, exists: bool },
    /// EXISTS of one member key of `misses[at]`.
    Key { at: usize },
}

impl Prefetched {
    // once for each segment, however many of its ids were refused
    fn note_refused(&mut self, name: &str, seg: &LookupSegment, why: Why) {
        if self.refused.iter().any(|refused| refused.segment == name) {
            return;
        }
        self.refused.push(Refused {
            segment: name.to_owned(),
            connection: seg.spec.connection.clone(),
            why,
        });
    }
}

/// Why the store was not asked: the first refused segment with its breaker, and the names of all of them.
fn describe_refused(span: &mut Child, refused: &[Refused]) {
    let opened: Vec<(&Refused, Refusal)> = refused
        .iter()
        .filter_map(|refused| match refused.why {
            Why::Open(why) => Some((refused, why)),
            Why::Capped(_) => None,
        })
        .collect();
    let Some(&(first, why)) = opened.first() else {
        return;
    };
    let millis = |d: Duration| Attr::Int(i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    let text = |word: &str| Attr::Str(word.to_owned());
    span.set("semaphore.segment.name", text(&first.segment));
    span.set("semaphore.segment.connection", text(&first.connection));
    let open = why.state == BreakerState::Open;
    span.set(
        "semaphore.segment.breaker.state",
        text(if open { "open" } else { "half_open" }),
    );
    span.set(
        "semaphore.segment.breaker.cause",
        text(if why.timed_out { "timeout" } else { "store" }),
    );
    span.set(
        "semaphore.segment.breaker.consecutive_failures",
        Attr::Int(i64::from(why.failures)),
    );
    span.set("semaphore.segment.breaker.open_ms", millis(why.open_for));
    if open {
        span.set(
            "semaphore.segment.breaker.probe_in_ms",
            millis(why.probe_in),
        );
    }
    span.set(
        "semaphore.segment.breaker.segments",
        Attr::Strs(opened.iter().map(|(r, _)| r.segment.clone()).collect()),
    );
}

/// The cap that refused, and the connection it is of: the first one. No segment, id or key.
fn describe_capped(span: &mut Child, connection: &str, limit: usize) {
    span.set(
        "semaphore.segment.concurrency.limit",
        Attr::Int(i64::try_from(limit).unwrap_or(i64::MAX)),
    );
    span.set(
        "semaphore.segment.concurrency.connection",
        Attr::Str(connection.to_owned()),
    );
}

/// What [`Segments::admit`] is asked under.
#[derive(Debug, Clone, Copy)]
pub(super) struct Asking {
    now: Duration,
    traced: bool,
    /// Every place under the cap of the connection is taken.
    full: bool,
}

/// The place of a call under `gate`: none with no cap; the limit when `full` was seen or every place is now taken.
fn place(
    gate: Option<&Gate>,
    full: bool,
    connection: &str,
    now: Duration,
) -> Result<Option<OwnedSemaphorePermit>, usize> {
    let Some(gate) = gate else {
        return Ok(None);
    };
    let place = if full {
        gate.refuse(connection, now);
        None
    } else {
        gate.enter(connection, now)
    };
    place.map(Some).ok_or_else(|| gate.limit())
}

/// One miss that is not sent: answered by the `onError` of its segment, as are those that wait for it.
fn refuse(miss: &Miss, seg: &LookupSegment, why: Why, out: &mut Prefetched, traced: bool) {
    // not a miss that goes to the store (semaphore counts it as short circuited)
    out.tally.misses = out.tally.misses.saturating_sub(1);
    out.tally.failed = true;
    out.tally.note_class(poll::Class::Other);
    if traced {
        out.note_refused(&miss.segment, seg, why);
    }
    if let Some(lead) = &miss.lead {
        lead.publish(Told {
            failed: true,
            class: Some(poll::Class::Other),
            // the reasons of semaphore know no cap: its refusals have a counter of their own
            reason: matches!(why, Why::Open(_)).then_some(UnknownReason::CircuitOpen),
            refusal: Some(why),
            ..Told::answered(SegmentState::Unknown)
        });
    }
    out.answers.insert(
        &miss.segment,
        miss.raw,
        after_call(resolve(seg.spec.on_error, SegmentState::Unknown), true),
    );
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
            let ids = self.few_ids(terms, ctx);
            let wanted: Vec<(&str, &str)> =
                ids.iter().map(|(name, id)| (*name, id.as_ref())).collect();
            return self.prefetch_traced(&wanted, trace).await;
        }
        let (subjects, named) = self.named_subjects(terms, ctx);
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
                misses.extend(self.look_up((name, seg), raw, now, &mut out));
            }
        }
        if !misses.is_empty() {
            self.round(misses, now, &mut out, trace).await;
        }
        out.tally.unanswered = count_u64(
            out.answers
                .values()
                .filter(|answer| answer.state == SegmentState::Unknown)
                .count(),
        );
        out
    }

    /// Answer one pair of a lookup segment from what is held here; the miss when the store has to be asked.
    fn look_up<'w>(
        &self,
        (name, seg): (&str, &LookupSegment),
        raw: &'w str,
        now: Duration,
        out: &mut Prefetched,
    ) -> Option<Miss<'w>> {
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
            Err(miss) => return Some(miss),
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
        for got in join_all(calls).await {
            out.tally.add(got.tally);
            out.answers.extend(got.answers);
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
                &miss.segment,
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
            seg.state.count_lookup(true);
            return Ok(Settled::Cached(state));
        }
        let hit = seg.cache.get(&id, now);
        if let Some(state) = hit {
            seg.state.count_lookup(true);
            return Ok(Settled::Cached(state));
        }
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
            if !permits.iter().any(|permit| permit.name == *name) {
                permits.push(self.permit(name, seg, asking));
            }
            let refusal = permits
                .iter()
                .find(|permit| permit.name == *name)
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
            match by_set.iter_mut().find(|(name, _)| *name == miss.segment) {
                Some((_, list)) => list.push(at),
                None => by_set.push((miss.segment.as_str(), vec![at])),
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

    use super::super::Members;
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::pin::pin;
    use std::sync::Arc;
    use std::time::Duration;

    use super::{
        BreakerState, Command, Miss, Normalize, Part, Prefetched, Reply, StoreError, Told,
        UnknownReason, Why,
    };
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
            segment: "s".to_owned(),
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
