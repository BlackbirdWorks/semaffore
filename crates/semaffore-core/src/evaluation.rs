//! The evaluation application service.
//!
//! It fetches the segment memberships a request needs (one prefetch per evaluation, one for all flags of a bulk
//! request, as semaphore's `segprefetch.go`) and runs the engine. Driving adapters only decode a request, call this
//! and encode the answer.

use crate::poll;
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use futures_util::future::join_all;
use semaffore_eval::{Clock, Context, EvalInputs, Folds, Outcome, evaluate, evaluate_folding};
use semaffore_rules::{
    EvalContext, SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus, SegmentTerm, Subject,
};
use smallvec::SmallVec;

use crate::{
    segments::{OneLookup, Prefetched, Segments},
    state::{FlagEntry, FlagSetState, SegmentsHandle},
    trace::{Attr, Child, Trace},
};
use serde_json::Value;

/// What one prefetch did, for the span of the evaluation (Go `resolver.Tally`): no id, key or segment name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentTally {
    /// Lookups answered from the cache.
    pub hits: u64,
    /// Lookups the cache could not answer: asked of the store.
    pub misses: u64,
    /// Calls made to the store.
    pub store_calls: u64,
    /// Lookups that waited for the call of another evaluation.
    pub coalesced: u64,
    /// Lookups left without an answer.
    pub unanswered: u64,
    /// Whether a call to the store failed as a whole.
    pub failed: bool,
    /// Whether a call to the store ran over its bound.
    pub timed_out: bool,
    /// The class of the failure of the lookups; `None` when none failed.
    pub error_class: Option<poll::Class>,
}

/// The identifier a segment lookup uses for the value of an attribute (semaphore `flagdef.SegmentID`): a non empty
/// string, an integer, a float that holds a whole number. Anything else is no identifier.
#[must_use]
pub fn segment_id(value: &Value) -> Option<String> {
    id_of(value).map(Cow::into_owned)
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
    pub(crate) const fn note_class(&mut self, class: poll::Class) {
        if matches!(self.error_class, None | Some(poll::Class::Other)) {
            self.error_class = Some(class);
        }
    }
}

pub(crate) fn id_of(value: &Value) -> Option<Cow<'_, str>> {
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

/// One value for each segments object, in the order they were first named.
pub(crate) struct Groups<T> {
    list: Vec<(Arc<Segments>, T)>,
    /// The place in `list` by the address of the object; filled from the second object on, as one needs no search.
    at: HashMap<usize, usize>,
}

/// A flag set with no segments document has no provider (semaphore `queryContext.lookup`, `q.segments == nil`): nobody
/// is a member, and the answer of a rule that asks reads `NOT_CONFIGURED`.
struct Unprovided;

impl SegmentLookup for Unprovided {
    fn answer(&self, _segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        SegmentAnswer {
            state: SegmentState::NotMember,
            status: if subject.and_then(segment_id).is_some() {
                SegmentStatus::NotConfigured
            } else {
                SegmentStatus::None
            },
        }
    }

    fn answer_subject(&self, _segment: &str, subject: Option<Subject<'_>>) -> SegmentAnswer {
        let has_id = match subject {
            Some(Subject::Text(text)) => !text.is_empty(),
            Some(Subject::Json(value)) => id_of(value).is_some(),
            Some(Subject::Flag(_)) | None => false,
        };
        SegmentAnswer {
            state: SegmentState::NotMember,
            status: if has_id {
                SegmentStatus::NotConfigured
            } else {
                SegmentStatus::None
            },
        }
    }
}

impl<T> Default for Groups<T> {
    fn default() -> Self {
        Self {
            list: Vec::new(),
            at: HashMap::new(),
        }
    }
}

fn address(segments: &Arc<Segments>) -> usize {
    Arc::as_ptr(segments).addr()
}

impl<T> Groups<T> {
    fn place(&self, segments: &Arc<Segments>) -> Option<usize> {
        match self.list.as_slice() {
            [] => None,
            [(only, _)] => Arc::ptr_eq(only, segments).then_some(0),
            _ => self.at.get(&address(segments)).copied(),
        }
    }

    pub(crate) fn get(&self, segments: &Arc<Segments>) -> Option<&T> {
        let (_, value) = self.list.get(self.place(segments)?)?;
        Some(value)
    }

    /// Add the value of an object that has none yet.
    pub(crate) fn push(&mut self, segments: Arc<Segments>, value: T) {
        if let [(first, _)] = self.list.as_slice() {
            self.at.insert(address(first), 0);
        }
        if !self.list.is_empty() {
            self.at.insert(address(&segments), self.list.len());
        }
        self.list.push((segments, value));
    }

    pub(crate) fn list(&self) -> &[(Arc<Segments>, T)] {
        &self.list
    }

    pub(crate) fn into_list(self) -> Vec<(Arc<Segments>, T)> {
        self.list
    }
}

impl<T: Default> Groups<T> {
    /// The value of `segments`, made empty when it has none; it is always there after that.
    pub(crate) fn entry(&mut self, segments: &Arc<Segments>) -> Option<&mut T> {
        let at = self.place(segments).unwrap_or_else(|| {
            self.push(Arc::clone(segments), T::default());
            self.list.len().saturating_sub(1)
        });
        self.list.get_mut(at).map(|(_, value)| value)
    }
}

/// The memberships of one evaluation (one flag) or of one request (many flags), fetched before the rules run.
enum Batches<'a, 'c> {
    Empty,
    One(&'a Segments, OneLookup<'a, 'c>),
    OnePrefetched(&'a Segments, Prefetched),
    Many(Groups<Prefetched>),
}

/// Tell on the span of the evaluation whether the store was asked (Go `describeStore`): the lookups answered from the
/// cache and asked of the store, and the calls to the store. No call means no client span below it.
fn describe_store(span: &mut Child, tally: SegmentTally) {
    if tally.hits == 0 && tally.misses == 0 && tally.coalesced == 0 && tally.error_class.is_none() {
        return;
    }
    let int = |n: u64| Attr::Int(i64::try_from(n).unwrap_or(i64::MAX));
    span.set("semaphore.segment.cache_hits", int(tally.hits));
    span.set("semaphore.segment.store_lookups", int(tally.misses));
    span.set("semaphore.segment.coalesced", int(tally.coalesced));
    span.set("semaphore.segment.store_calls", int(tally.store_calls));
    if let Some(class) = tally.error_class {
        span.set(
            "semaphore.segment.error_class",
            Attr::Str(class.word().to_owned()),
        );
    }
}

/// The terms of the flags `entries`, by the segments that serve them.
fn terms_of<'s>(
    set: &'s FlagSetState,
    entries: impl IntoIterator<Item = &'s FlagEntry>,
) -> Groups<Vec<&'s SegmentTerm>> {
    let mut by_segments: Groups<Vec<&SegmentTerm>> = Groups::default();
    for entry in entries.into_iter().filter(|entry| !entry.never_asks()) {
        let Some(segments) = set.segments_for(entry) else {
            continue;
        };
        if let Some(list) = by_segments.entry(segments) {
            list.extend(entry.segment_terms());
        }
    }
    by_segments
}

/// The groups that are fetched one after another.
type Chain<T> = Vec<(Arc<Segments>, T)>;

/// The groups that ask one lookup segment (flag sets that list one segments file share it, with its breaker and its
/// cache) in one chain, in their order; every other group alone.
fn chains<'t, T>(groups: Vec<(Arc<Segments>, T)>) -> Vec<Chain<T>>
where
    T: IntoIterator<Item = &'t SegmentTerm> + Clone,
{
    if groups.len() < 2 {
        return groups.into_iter().map(|group| vec![group]).collect();
    }
    let mut chains: Vec<(HashSet<usize>, Chain<T>)> = Vec::new();
    for (segments, terms) in groups {
        let mut asked = segments.lookup_ids(terms.clone());
        let (shared, mut rest): (Vec<_>, Vec<_>) = chains
            .into_iter()
            .partition(|(held, _)| !held.is_disjoint(&asked));
        let mut chain = Vec::new();
        for (held, earlier) in shared {
            asked.extend(held);
            chain.extend(earlier);
        }
        chain.push((segments, terms));
        rest.push((asked, chain));
        chains = rest;
    }
    chains.into_iter().map(|(_, chain)| chain).collect()
}

/// Fetch the memberships of each group, all at once: with several segments objects (the keyless flag sets of the public
/// set) a bulk waits for the slowest, not for their sum. Groups that share a lookup segment are asked one after another,
/// as semaphore asks all of them: the probe of a half-open breaker ends before the next group asks.
async fn fetch<'t, T>(
    mut groups: Vec<(Arc<Segments>, T)>,
    eval_ctx: &EvalContext<'_>,
    trace: Trace,
) -> Groups<Prefetched>
where
    T: IntoIterator<Item = &'t SegmentTerm> + Clone + Send,
{
    if groups.is_empty() {
        return Groups::default();
    }
    if groups.len() == 1 {
        let mut out = Groups::default();
        if let Some((segments, terms)) = groups.pop() {
            let got = segments
                .prefetch_terms_traced(terms, eval_ctx, &trace)
                .await;
            out.push(segments, got);
        }
        return out;
    }
    let calls = chains(groups).into_iter().map(|chain| {
        let trace = &trace;
        async move {
            let mut fetched = Vec::with_capacity(chain.len());
            for (segments, terms) in chain {
                let got = segments.prefetch_terms_traced(terms, eval_ctx, trace).await;
                fetched.push((segments, got));
            }
            fetched
        }
    });
    let mut out = Groups::default();
    for (segments, fetched) in join_all(calls).await.into_iter().flatten() {
        out.push(segments, fetched);
    }
    out
}

impl<'a, 'c> Batches<'a, 'c> {
    /// Fetch what the rules of `keys` can ask; `None` is every flag of the set, whose terms were collected at load.
    async fn gather(
        set: &'a FlagSetState,
        entries: Option<impl IntoIterator<Item = &'a FlagEntry>>,
        ctx: &'c Context,
        span: &mut Child,
    ) -> Self {
        let eval_ctx = ctx.eval_context();
        let trace = span.trace();
        let batches = match entries {
            Some(entries) => {
                let listed = terms_of(set, entries).into_list();
                if listed.is_empty() {
                    Self::Empty
                } else {
                    Self::Many(fetch(listed, &eval_ctx, trace).await)
                }
            }
            None => match set.whole_terms() {
                [] => Self::Empty,
                [(SegmentsHandle(segments), terms)] => {
                    if let [term] = terms.as_ref() {
                        let got = segments.prefetch_one_traced(term, &eval_ctx, &trace).await;
                        Self::One(segments, got)
                    } else {
                        let got = segments
                            .prefetch_unique_terms_traced(terms, &eval_ctx, &trace)
                            .await;
                        Self::OnePrefetched(segments, got)
                    }
                }
                many => {
                    let whole = many
                        .iter()
                        .map(|(SegmentsHandle(segments), terms)| (Arc::clone(segments), terms))
                        .collect();
                    Self::Many(fetch(whole, &eval_ctx, trace).await)
                }
            },
        };
        if span.is_on() {
            describe_store(span, batches.tally());
        }
        batches
    }

    fn tally(&self) -> SegmentTally {
        let mut total = SegmentTally::default();
        match self {
            Self::Empty => {}
            Self::One(_, one) => total.add(one.tally()),
            Self::OnePrefetched(_, got) => total.add(got.tally()),
            Self::Many(groups) => {
                for (_, fetched) in groups.list() {
                    total.add(fetched.tally());
                }
            }
        }
        total
    }

    fn lookup(&self, set: &FlagSetState, entry: &FlagEntry) -> &dyn SegmentLookup {
        let none: &dyn SegmentLookup = &Unprovided;
        // a flag with no `segment()` term never asks its lookup
        let Some(segments) = set.segments_for(entry) else {
            return none;
        };
        match self {
            Self::Empty => none,
            Self::One(only_seg, one) => {
                if std::ptr::eq(Arc::as_ptr(segments), *only_seg) {
                    one
                } else {
                    none
                }
            }
            Self::OnePrefetched(only_seg, got) => {
                if std::ptr::eq(Arc::as_ptr(segments), *only_seg) {
                    got
                } else {
                    none
                }
            }
            Self::Many(groups) => groups.get(segments).map_or(none, |fetched| fetched),
        }
    }

    fn answer_to(
        &self,
        segments: Option<&SegmentsHandle>,
        term: &SegmentTerm,
        eval_ctx: &EvalContext<'_>,
    ) -> Option<SegmentAnswer> {
        let handle = segments?;
        match self {
            Self::Empty => None,
            Self::One(only_seg, one) => std::ptr::eq(Arc::as_ptr(&handle.0), *only_seg)
                .then(|| one.answer_to(term, eval_ctx))?,
            Self::OnePrefetched(only_seg, got) => std::ptr::eq(Arc::as_ptr(&handle.0), *only_seg)
                .then(|| got.answer_to(term, eval_ctx))?,
            Self::Many(groups) => groups.get(&handle.0)?.answer_to(term, eval_ctx),
        }
    }
}

/// The members of a dynamic segment change without a new flag: a client must not hold the answer, whether or not this
/// evaluation reached the segment.
fn hold_nothing_dynamic(
    set: &FlagSetState,
    (key, entry): (&str, &FlagEntry),
    outcome: &mut Outcome<'_>,
) {
    if !entry.segment_terms().is_empty() && set.uses_dynamic_segment_for_term_flag(key) {
        outcome.cacheable = false;
        outcome.dynamic_segment = true;
    }
}

/// Evaluates a flag that the caller has found: `entry` is the entry of `key` in `set`.
///
/// One segment prefetch for the flag. Under the span of the evaluation the segment lookups are its children and it gets
/// the counts of the cache and the store.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use std::sync::atomic::AtomicU64;
/// use semaffore_core::evaluate_entry_in;
/// use semaffore_core::{SpanKind, Trace};
/// use semaffore_eval::{Context, Queries};
/// use semaffore_testhelpers::FixedClock;
///
/// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
/// let queries = Queries::for_flags(flags.values());
/// let set = semaffore_testhelpers::flag_set(
///     "set".to_owned(),
///     Vec::new(),
///     (flags, queries),
///     "v1".to_owned(),
///     Arc::new(AtomicU64::new(0)),
/// );
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let entry = &set.flags["f"];
/// let mut span = Trace::off().child("flagEvaluation", SpanKind::Internal);
/// let clock = FixedClock::epoch();
/// let outcome =
///     evaluate_entry_in(&set, ("f", entry), &Context::default(), &clock, &mut span).await;
/// assert_eq!(outcome.variation, "a");
/// # });
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
pub async fn evaluate_entry_in<'a>(
    set: &'a FlagSetState,
    (key, entry): (&str, &'a FlagEntry),
    ctx: &Context,
    clock: &(dyn Clock + Send + Sync),
    span: &mut Child,
) -> Outcome<'a> {
    let mut outcome = match (entry.never_asks(), set.segments_for(entry)) {
        (true, _) | (false, None) => evaluate(entry, key, ctx, EvalInputs::new(clock, &Unprovided)),
        (false, Some(segments)) => {
            let eval_ctx = ctx.eval_context();
            let trace = span.trace();
            if let [term] = entry.segment_terms() {
                let one = segments.prefetch_one_traced(term, &eval_ctx, &trace).await;
                if span.is_on() {
                    describe_store(span, one.tally());
                }
                evaluate(entry, key, ctx, EvalInputs::new(clock, &one))
            } else {
                let prefetched = segments
                    .prefetch_terms_traced(entry.segment_terms(), &eval_ctx, &trace)
                    .await;
                if span.is_on() {
                    describe_store(span, prefetched.tally());
                }
                evaluate(entry, key, ctx, EvalInputs::new(clock, &prefetched))
            }
        }
    };
    hold_nothing_dynamic(set, (key, entry), &mut outcome);
    set.failures.note(&set.name, key, &outcome.rule_failures);
    set.failures.note_cost(&set.name, key, outcome.costly_rule);
    outcome
}

/// The steps after which a bulk evaluation lets the other tasks of its worker run, at the next flag. A tenth of what one
/// JSON Logic rule may take, and more than the flags of an ordinary set take together.
const YIELD_STEPS: usize = 10_000;

/// What a flag counts beside the steps of its rules: a set of many flags without a rule is work too.
const FLAG_STEPS: usize = 10;

/// A bulk evaluation whose segment memberships are known and whose flags are not evaluated yet.
///
/// Every flag when the list of wanted flags is empty, else the wanted ones that exist, in key order.
///
/// # Examples
///
/// ```
/// use std::collections::BTreeSet;
/// use std::sync::Arc;
///
/// use semaffore_core::{BulkEvaluation, Child};
/// use semaffore_eval::{Context, Queries};
/// use semaffore_testhelpers::FixedClock;
///
/// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
/// let queries = Queries::for_flags(flags.values());
/// let set = semaffore_testhelpers::flag_set(
///     "set".to_owned(),
///     Vec::new(),
///     (flags, queries),
///     "v1".to_owned(),
///     Arc::default(),
/// );
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let (wanted, context) = (BTreeSet::new(), Context::default());
/// let bulk = BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default()).await;
/// assert!(bulk.tag_inputs().is_some());
/// let answers = bulk.evaluate(&FixedClock::epoch()).await;
/// assert_eq!(answers[0].1.variation, "a");
/// # });
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
pub struct BulkEvaluation<'a, 'c> {
    set: &'a FlagSetState,
    wanted: &'c BTreeSet<String>,
    // a list is searched once, not the whole flag set walked; both are ordered by key
    listed: Vec<(&'a String, &'a FlagEntry)>,
    ctx: &'c Context,
    batches: Batches<'a, 'c>,
}

impl<'a, 'c> BulkEvaluation<'a, 'c> {
    /// Fetches the memberships that the flags can ask for: ONE segment prefetch serves all of them, under the span of the
    /// bulk evaluation.
    pub async fn prepare(
        set: &'a FlagSetState,
        wanted: &'c BTreeSet<String>,
        ctx: &'c Context,
        span: &mut Child,
    ) -> Self {
        let mut listed = Vec::with_capacity(wanted.len().min(set.flags.len()));
        listed.extend(wanted.iter().filter_map(|key| set.flags.get_key_value(key)));
        let entries = (!wanted.is_empty()).then(|| listed.iter().map(|(_, entry)| *entry));
        let batches = Batches::gather(set, entries, ctx, span).await;
        Self {
            set,
            wanted,
            listed,
            ctx,
            batches,
        }
    }

    fn chosen(&self) -> impl Iterator<Item = (&'a String, &'a FlagEntry)> {
        let all = self.wanted.is_empty().then(|| self.set.flags.iter());
        all.into_iter().flatten().chain(self.listed.iter().copied())
    }

    /// The number of flags that [`BulkEvaluation::evaluate`] evaluates.
    #[must_use]
    pub fn flag_count(&self) -> usize {
        if self.wanted.is_empty() {
            self.set.flags.len()
        } else {
            self.listed.len()
        }
    }

    /// What decides the answer beside the context and the list of flags: the digest of the flags, and what each
    /// segment term that is not static was answered, in the order of the flags. `None` when the date decides too
    /// ([`FlagSetState::pre_tag`]).
    #[must_use]
    pub fn tag_inputs(&self) -> Option<TagInputs> {
        let content = self.set.pre_tag(self.wanted)?;
        if !self.set.has_looked_up(self.wanted) {
            return Some(TagInputs {
                content,
                dynamic: false,
                answers: String::new(),
            });
        }
        let eval_ctx = self.ctx.eval_context();
        let answers = match self.set.whole_looked_up() {
            Some(whole) if self.wanted.is_empty() => self.whole_tag_answers(whole, &eval_ctx),
            _ => self.chosen_tag_answers(&eval_ctx),
        };
        Some(TagInputs {
            content,
            dynamic: true,
            answers,
        })
    }

    fn resolve_one_tag_answer(
        &self,
        segments: Option<&SegmentsHandle>,
        term: &SegmentTerm,
        eval_ctx: &EvalContext<'_>,
    ) -> &'static str {
        self.batches
            .answer_to(segments, term, eval_ctx)
            .map_or("--", letters)
    }

    fn whole_tag_answers(
        &self,
        whole: &crate::pretag::WholeLookedUp,
        eval_ctx: &EvalContext<'_>,
    ) -> String {
        let mut answers = String::with_capacity(whole.order.len().saturating_mul(2));
        // each distinct term is asked once, whatever the number of flags that name it
        let resolved: SmallVec<[&'static str; SHARED_TERMS]> = whole
            .unique
            .iter()
            .map(|(segments, term)| self.resolve_one_tag_answer(segments.as_ref(), term, eval_ctx))
            .collect();
        for &idx in &whole.order {
            let pair = usize::try_from(idx)
                .ok()
                .and_then(|at| resolved.get(at))
                .copied()
                .unwrap_or("--");
            answers.push_str(pair);
        }
        answers
    }

    fn chosen_tag_answers(&self, eval_ctx: &EvalContext<'_>) -> String {
        let mut answers = String::new();
        for (_, entry) in self.chosen().filter(|(_, entry)| !entry.never_asks()) {
            let segments = self.set.segments_for(entry);
            let looked_up = entry.segment_terms().iter().filter(|term| {
                segments.is_none_or(|segments| segments.static_digest(&term.name).is_none())
            });
            for term in looked_up {
                let answer = segments.and_then(|segments| match &self.batches {
                    Batches::Empty => None,
                    Batches::One(only_seg, one) => std::ptr::eq(Arc::as_ptr(segments), *only_seg)
                        .then(|| one.answer_to(term, eval_ctx))?,
                    Batches::OnePrefetched(only_seg, got) => {
                        std::ptr::eq(Arc::as_ptr(segments), *only_seg)
                            .then(|| got.answer_to(term, eval_ctx))?
                    }
                    Batches::Many(groups) => groups.get(segments)?.answer_to(term, eval_ctx),
                });
                answers.push_str(answer.map_or("--", letters));
            }
        }
        answers
    }

    /// Evaluates the flags. Between two flags it yields to the runtime once enough steps are spent, so other requests and
    /// the probes are answered meanwhile; the steps limit nothing.
    pub async fn evaluate(self, clock: &(dyn Clock + Send + Sync)) -> Vec<(&'a str, Outcome<'a>)> {
        let set = self.set;
        let has_single_segments = set.segments.is_some() || set.shared_segments.is_some();
        let only_lookup: Option<&(dyn SegmentLookup + Sync)> = match &self.batches {
            Batches::Empty => Some(&Unprovided),
            Batches::One(_, one) if has_single_segments => Some(one),
            Batches::OnePrefetched(_, got) if has_single_segments => Some(got),
            Batches::Many(groups) => match groups.list() {
                [] => Some(&Unprovided),
                [(_, only)] if has_single_segments => Some(only),
                _ => None,
            },
            _ => None,
        };
        let mut out = Vec::with_capacity(self.flag_count());
        let mut spent = 0_usize;
        // shared across the flags of this bulk request so attributes and dates are resolved at most once
        let mut folds = Folds::default();
        let date_cache = Cell::new(None);
        for (key, entry) in self.chosen() {
            if spent >= YIELD_STEPS {
                spent = 0;
                tokio::task::yield_now().await;
            }
            let steps = Cell::new(FLAG_STEPS);
            let lookup: &dyn SegmentLookup =
                only_lookup.map_or_else(|| self.batches.lookup(set, entry), |only| only);
            let inputs = EvalInputs::new(clock, lookup)
                .counting(&steps)
                .with_date_cache(&date_cache);
            let mut outcome = evaluate_folding(entry, key, self.ctx, inputs, &mut folds);
            hold_nothing_dynamic(set, (key, entry), &mut outcome);
            spent = spent.saturating_add(steps.get());
            set.failures.note(&set.name, key, &outcome.rule_failures);
            set.failures.note_cost(&set.name, key, outcome.costly_rule);
            out.push((key.as_str(), outcome));
        }
        out
    }
}

/// The part of the tag of a bulk answer that the flag set and its segments give.
///
/// # Examples
///
/// ```
/// let inputs = semaffore_core::TagInputs {
///     content: [0; 32],
///     dynamic: false,
///     answers: String::new(),
/// };
/// assert!(!inputs.dynamic);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagInputs {
    /// The digest of the chosen flags and their static segments.
    pub content: [u8; 32],
    /// Whether a chosen flag asks a segment that the files do not answer.
    pub dynamic: bool,
    /// Two letters for each such term: the membership, and how it was had.
    pub answers: String,
}

/// The answers to distinct terms that a bulk tag holds on the stack; a set with more holds them in one list.
const SHARED_TERMS: usize = 64;

/// One letter for the membership and one for how it was had: an answer shows both.
const fn letters(answer: SegmentAnswer) -> &'static str {
    match (answer.state, answer.status) {
        (SegmentState::Unknown, SegmentStatus::None) => "u-",
        (SegmentState::Unknown, SegmentStatus::Healthy) => "uh",
        (SegmentState::Unknown, SegmentStatus::Stale) => "us",
        (SegmentState::Unknown, SegmentStatus::StoreError) => "ue",
        (SegmentState::Unknown, SegmentStatus::NotConfigured) => "uc",
        (SegmentState::NotMember, SegmentStatus::None) => "n-",
        (SegmentState::NotMember, SegmentStatus::Healthy) => "nh",
        (SegmentState::NotMember, SegmentStatus::Stale) => "ns",
        (SegmentState::NotMember, SegmentStatus::StoreError) => "ne",
        (SegmentState::NotMember, SegmentStatus::NotConfigured) => "nc",
        (SegmentState::Member, SegmentStatus::None) => "m-",
        (SegmentState::Member, SegmentStatus::Healthy) => "mh",
        (SegmentState::Member, SegmentStatus::Stale) => "ms",
        (SegmentState::Member, SegmentStatus::StoreError) => "me",
        (SegmentState::Member, SegmentStatus::NotConfigured) => "mc",
    }
}
