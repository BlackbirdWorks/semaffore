//! What a request has asked of its segments, and what was answered.

use super::super::Answers;
use super::super::BreakerState;
use super::super::LookupSegment;
use super::super::NameMap;
use super::super::Prefetched;
use super::super::Refused;
use super::super::Why;
use super::super::flight::Lead;
use super::super::flight::Told;
use super::super::flight::Waiting;
use super::super::gate::Gate;
use super::super::meta::UnknownReason;
use super::super::set;
use super::Subjects;
use crate::evaluation::SegmentTally;
use crate::evaluation::id_of;
use crate::poll;
use crate::store::Reply;
use crate::store::StoreError;
use crate::trace::Attr;
use crate::trace::Child;
use semaffore_breaker::Refusal;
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
use std::time::Duration;
use tokio::sync::OwnedSemaphorePermit;

/// The `(segment, id)` pairs to ask for, each once.
pub(super) fn distinct_pairs<'a>(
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
pub(in crate::segments) const SMALL_BATCH: usize = 8;

impl Answers {
    pub(in crate::segments) fn get(&self, segment: &str, id: &str) -> Option<&SegmentAnswer> {
        match self {
            Self::Empty => None,
            Self::One {
                id: held_id,
                segment: held_seg,
                answer,
            } => (held_id.as_ref() == id && held_seg.as_ref() == segment).then_some(answer),
            Self::Few(list) => list
                .iter()
                .find(|(of, name, _)| of.as_ref() == id && name.as_ref() == segment)
                .map(|(_, _, answer)| answer),
            Self::OneId {
                id: held_id,
                segments,
            } => (held_id.as_ref() == id)
                .then(|| segments.get(segment))
                .flatten(),
            Self::Many { ids, .. } => ids.get(id)?.get(segment),
        }
    }

    /// Room for `pairs` answers: zero or one inline without a `Vec`, a hashed table above [`SMALL_BATCH`].
    pub(in crate::segments) fn sized(pairs: usize) -> Self {
        if pairs <= 1 {
            Self::Empty
        } else if pairs > SMALL_BATCH {
            Self::Many {
                ids: HashMap::new(),
                expected: pairs,
            }
        } else {
            Self::Few(Vec::with_capacity(pairs))
        }
    }

    pub(in crate::segments) fn insert(
        &mut self,
        segment: Arc<str>,
        id: &str,
        answer: SegmentAnswer,
    ) {
        match self {
            Self::Empty => {
                *self = Self::One {
                    id: id.into(),
                    segment,
                    answer,
                };
            }
            Self::One {
                id: held_id,
                segment: held_seg,
                answer: held_answer,
            } => {
                if held_id.as_ref() == id && held_seg.as_ref() == segment.as_ref() {
                    *held_answer = answer;
                    return;
                }
                let prev = std::mem::replace(self, Self::Empty);
                if let Self::One {
                    id: prev_id,
                    segment: prev_seg,
                    answer: prev_answer,
                } = prev
                {
                    *self = Self::Few(vec![
                        (prev_id, prev_seg, prev_answer),
                        (id.into(), segment, answer),
                    ]);
                }
            }
            Self::Few(list) => Self::insert_few(list, segment, id, answer),
            Self::OneId {
                id: held_id,
                segments,
            } => {
                if held_id.as_ref() == id {
                    segments.insert(segment, answer);
                    return;
                }
                self.promote_one_id(segment, id, answer);
            }
            Self::Many { ids, expected } => {
                if ids.is_empty() {
                    let mut segments = NameMap::with_capacity_and_hasher(
                        *expected,
                        foldhash::fast::RandomState::default(),
                    );
                    segments.insert(segment, answer);
                    *self = Self::OneId {
                        id: id.into(),
                        segments,
                    };
                } else {
                    Self::insert_many(ids, *expected, segment, id, answer);
                }
            }
        }
    }

    fn promote_one_id(&mut self, segment: Arc<str>, id: &str, answer: SegmentAnswer) {
        let prev = std::mem::replace(self, Self::Empty);
        if let Self::OneId {
            id: held_id,
            segments,
        } = prev
        {
            let expected = segments.len();
            let mut ids = HashMap::with_capacity(2);
            ids.insert(held_id.into_string(), segments);
            Self::insert_many(&mut ids, expected, segment, id, answer);
            *self = Self::Many { ids, expected };
        }
    }

    fn insert_few(
        list: &mut Vec<(Box<str>, Arc<str>, SegmentAnswer)>,
        segment: Arc<str>,
        id: &str,
        answer: SegmentAnswer,
    ) {
        if let Some(held) = list
            .iter_mut()
            .find(|(of, name, _)| of.as_ref() == id && name.as_ref() == segment.as_ref())
        {
            held.2 = answer;
        } else {
            list.push((id.into(), segment, answer));
        }
    }

    fn insert_many(
        ids: &mut HashMap<String, NameMap<SegmentAnswer>>,
        expected: usize,
        segment: Arc<str>,
        id: &str,
        answer: SegmentAnswer,
    ) {
        if let Some(segments) = ids.get_mut(id) {
            segments.insert(segment, answer);
        } else {
            // a request with one targeting key, the usual one, asks every pair of its first id
            let room = if ids.is_empty() { expected } else { 0 };
            let mut segments =
                NameMap::with_capacity_and_hasher(room, foldhash::fast::RandomState::default());
            segments.insert(segment, answer);
            ids.insert(id.to_owned(), segments);
        }
    }

    pub(in crate::segments) fn extend(&mut self, other: Self) {
        match other {
            Self::Empty => {}
            Self::One {
                id,
                segment,
                answer,
            } => self.insert(segment, &id, answer),
            Self::Few(list) => {
                for (id, segment, answer) in list {
                    self.insert(segment, &id, answer);
                }
            }
            Self::OneId { id, segments } => {
                for (segment, answer) in segments {
                    self.insert(segment, &id, answer);
                }
            }
            Self::Many { ids, .. } => {
                for (id, segments) in ids {
                    for (segment, answer) in segments {
                        self.insert(segment, &id, answer);
                    }
                }
            }
        }
    }

    pub(in crate::segments) fn values(&self) -> impl Iterator<Item = &SegmentAnswer> {
        let (one, few, one_id, many) = match self {
            Self::Empty => (None, None, None, None),
            Self::One { answer, .. } => (Some(answer), None, None, None),
            Self::Few(list) => (None, Some(list), None, None),
            Self::OneId { segments, .. } => (None, None, Some(segments), None),
            Self::Many { ids, .. } => (None, None, None, Some(ids)),
        };
        one.into_iter()
            .chain(few.into_iter().flatten().map(|(_, _, answer)| answer))
            .chain(one_id.into_iter().flat_map(NameMap::values))
            .chain(
                many.into_iter()
                    .flat_map(HashMap::values)
                    .flat_map(|names| names.values()),
            )
    }
}

impl Prefetched {
    /// What the prefetch did.
    #[must_use]
    pub const fn tally(&self) -> SegmentTally {
        self.tally
    }
}

pub(in crate::segments) const fn healthy(state: SegmentState) -> SegmentAnswer {
    SegmentAnswer {
        state,
        status: SegmentStatus::Healthy,
    }
}

/// The answer after a call to the store: its state, or a store error when it could not answer.
pub(in crate::segments) const fn after_call(state: SegmentState, failed: bool) -> SegmentAnswer {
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
    pub(in crate::segments) fn held(
        &self,
        segment: &str,
        subject: Option<&Value>,
    ) -> Option<&SegmentAnswer> {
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

const UNASKED: SegmentAnswer = SegmentAnswer {
    state: SegmentState::NotMember,
    status: SegmentStatus::None,
};

impl SegmentLookup for Prefetched {
    /// An attribute that is no identifier, and a pair that was not asked (a segment nobody defines), is not a member.
    fn answer(&self, segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        self.held(segment, subject).copied().unwrap_or(UNASKED)
    }

    fn answer_subject(&self, segment: &str, subject: Option<Subject<'_>>) -> SegmentAnswer {
        let id = match subject {
            Some(Subject::Text(text)) if !text.is_empty() => Cow::Borrowed(text),
            Some(Subject::Json(value)) => match id_of(value) {
                Some(id) => id,
                None => return UNASKED,
            },
            Some(Subject::Text(_) | Subject::Flag(_)) | None => return UNASKED,
        };
        self.answers.get(segment, &id).copied().unwrap_or(UNASKED)
    }
}

/// The id that the attribute at `path` gives, borrowed from the context: a subject is not copied to be asked about.
pub(in crate::segments) fn borrowed_id<'a>(
    ctx: &EvalContext<'a>,
    path: &[String],
) -> Option<Cow<'a, str>> {
    match subject_ref(ctx, path)? {
        Subject::Text(text) => (!text.is_empty()).then_some(Cow::Borrowed(text)),
        Subject::Json(value) => id_of(value),
        Subject::Flag(_) => None,
    }
}

pub(in crate::segments) fn resolve(on_error: SegmentOnError, state: SegmentState) -> SegmentState {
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
pub(in crate::segments) enum Settled {
    /// The held set or the cache knew the answer: a hit.
    Cached(SegmentState),
    /// The id is over the limit, or has nothing left once normalised: it can never be stored, so it is not a member
    /// and nothing is asked or cached.
    Unsent,
    /// The segment is in a format that is not read: unknown, with no call to the store.
    Unsupported,
}

/// A miss that goes to the store.
pub(in crate::segments) struct Miss<'w> {
    pub(in crate::segments) segment: Arc<str>,
    /// The id as the caller sent it, borrowed: padding that normalisation trims is not copied for each segment.
    pub(in crate::segments) raw: &'w str,
    pub(in crate::segments) id: String,
    /// The generation of the segment when the miss was found.
    pub(in crate::segments) epoch: u64,
    /// Set on the miss that this evaluation asks the store about.
    pub(in crate::segments) lead: Option<Lead>,
}

/// A miss that waits for the call of another, and where its answer comes.
pub(super) type Joined<'w> = (Miss<'w>, Waiting);

/// The misses of one evaluation, sorted by who asks about them.
pub(super) struct Enlisted<'s, 'w> {
    pub(super) by_connection: HashMap<&'s str, Vec<Miss<'w>>>,
    pub(super) joined: Vec<Joined<'w>>,
}

/// What the replies of one call say of each miss.
pub(in crate::segments) struct Decoded {
    pub(in crate::segments) states: Vec<SegmentState>,
    pub(in crate::segments) cacheable: Vec<bool>,
    /// The misses of a set that is missing (`missingKey` `unknown`).
    pub(in crate::segments) absent: Vec<bool>,
}

pub(in crate::segments) fn decode(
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
    pub(super) fn key_reply(&mut self, reply: Option<&Result<Reply, StoreError>>, at: usize) {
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
    pub(super) fn member_replies(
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
pub(in crate::segments) enum Slot {
    /// `SMISMEMBER` of the misses at `ats`, preceded (when `exists` is set) by the EXISTS of the set key.
    Members { ats: Vec<usize>, exists: bool },
    /// EXISTS of one member key of `misses[at]`.
    Key { at: usize },
}

impl Prefetched {
    // once for each segment, however many of its ids were refused
    pub(super) fn note_refused(&mut self, name: &str, seg: &LookupSegment, why: Why) {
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
pub(super) fn describe_refused(span: &mut Child, refused: &[Refused]) {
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
pub(super) fn describe_capped(span: &mut Child, connection: &str, limit: usize) {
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
pub(in crate::segments) struct Asking {
    pub(super) now: Duration,
    pub(super) traced: bool,
    /// Every place under the cap of the connection is taken.
    pub(super) full: bool,
}

/// The place of a call under `gate`: none with no cap; the limit when `full` was seen or every place is now taken.
pub(super) fn place(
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
pub(super) fn refuse(
    miss: &Miss,
    seg: &LookupSegment,
    why: Why,
    out: &mut Prefetched,
    traced: bool,
) {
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
        Arc::clone(&miss.segment),
        miss.raw,
        after_call(resolve(seg.spec.on_error, SegmentState::Unknown), true),
    );
}
