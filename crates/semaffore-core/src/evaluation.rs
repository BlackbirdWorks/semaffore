//! The evaluation application service.
//!
//! It fetches the segment memberships a request needs (one prefetch per evaluation, one for all flags of a bulk
//! request, as semaphore's `segprefetch.go`) and runs the engine. Driving adapters only decode a request, call this
//! and encode the answer.

use std::cell::Cell;
use std::sync::Arc;

use semaffore_eval::{Clock, Context, EvalInputs, Outcome, evaluate};
use semaffore_rules::{
    EvalContext, SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus, SegmentTerm,
};

use crate::segments::{Prefetched, Segments, Tally, segment_id};
use crate::state::{FlagSetState, SegmentsHandle};
use crate::trace::{Attr, Child};
use serde_json::Value;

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
}

/// The memberships of one evaluation (one flag) or of one request (many flags), fetched before the rules run.
struct Batches {
    groups: Vec<(Arc<Segments>, Prefetched)>,
}

/// Tell on the span of the evaluation whether the store was asked (Go `describeStore`): the lookups answered from the
/// cache and asked of the store, and the calls to the store. No call means no client span below it.
fn describe_store(span: &mut Child, tally: Tally) {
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

/// The terms of the flags `keys`, by the segments that serve them.
fn terms_of<'s, 'k>(
    set: &'s FlagSetState,
    keys: impl IntoIterator<Item = &'k str>,
) -> Vec<(Arc<Segments>, Vec<&'s SegmentTerm>)> {
    let mut by_segments: Vec<(Arc<Segments>, Vec<&SegmentTerm>)> = Vec::new();
    // a set with no term (the usual bulk case) must not cost a search per flag
    let keys = keys.into_iter().take_while(|_| !set.terms.is_empty());
    for key in keys {
        let Some(terms) = set.terms.get(key) else {
            continue;
        };
        let Some(segments) = set.segments_of(key) else {
            continue;
        };
        match by_segments
            .iter_mut()
            .find(|(known, _)| Arc::ptr_eq(known, segments))
        {
            Some((_, list)) => list.extend(terms),
            None => by_segments.push((Arc::clone(segments), terms.iter().collect())),
        }
    }
    by_segments
}

impl Batches {
    /// Fetch what the rules of `keys` can ask; `None` is every flag of the set, whose terms were collected at load.
    async fn gather<'a>(
        set: &FlagSetState,
        keys: Option<impl IntoIterator<Item = &'a str>>,
        ctx: &Context,
        span: &mut Child,
    ) -> Self {
        let trace = span.trace();
        let eval_ctx = EvalContext::new(&ctx.attributes, &ctx.key, ctx.anonymous);
        let mut groups = Vec::new();
        if let Some(keys) = keys {
            for (segments, terms) in terms_of(set, keys) {
                let fetched = segments
                    .prefetch_terms_traced(terms, &eval_ctx, &trace)
                    .await;
                groups.push((segments, fetched));
            }
        } else {
            for (SegmentsHandle(segments), terms) in set.whole_terms() {
                let fetched = segments
                    .prefetch_terms_traced(terms, &eval_ctx, &trace)
                    .await;
                groups.push((Arc::clone(segments), fetched));
            }
        }
        if span.is_on() {
            let mut total = Tally::default();
            for (_, fetched) in &groups {
                total.add(fetched.tally());
            }
            describe_store(span, total);
        }
        Self { groups }
    }

    fn lookup(&self, set: &FlagSetState, key: &str) -> &dyn SegmentLookup {
        let none: &dyn SegmentLookup = &Unprovided;
        // one segments object for every flag: no search. A flag with no `segment()` term never asks its lookup
        if set.flag_segments.is_empty() {
            return self.groups.first().map_or(none, |(_, fetched)| fetched);
        }
        set.segments_of(key)
            .and_then(|segments| {
                self.groups
                    .iter()
                    .find(|(known, _)| Arc::ptr_eq(known, segments))
            })
            .map_or(none, |(_, fetched)| fetched)
    }
}

/// Evaluates one flag of a set; `None` when the set has no such flag.
///
/// One segment prefetch for the flag. Under the span of the evaluation the segment lookups are its children and it gets
/// the counts of the cache and the store.
pub async fn evaluate_one_in<'a>(
    set: &'a FlagSetState,
    key: &str,
    ctx: &Context,
    clock: &(dyn Clock + Send + Sync),
    span: &mut Child,
) -> Option<Outcome<'a>> {
    let flag = set.flags.get(key)?;
    let batches = Batches::gather(set, Some([key]), ctx, span).await;
    let outcome = evaluate(
        flag,
        key,
        ctx,
        EvalInputs::new(clock, batches.lookup(set, key)),
    );
    set.failures.note(&set.name, key, &outcome.rule_failures);
    set.failures.note_cost(&set.name, key, outcome.costly_rule);
    Some(outcome)
}

/// The steps after which a bulk evaluation lets the other tasks of its worker run, at the next flag. A tenth of what one
/// JSON Logic rule may take, and more than the flags of an ordinary set take together.
const YIELD_STEPS: usize = 10_000;

/// What a flag counts beside the steps of its rules: a set of many flags without a rule is work too.
const FLAG_STEPS: usize = 10;

/// Evaluates the flags of a set (every flag when `wanted` is empty, else the wanted ones that exist), in key order.
///
/// ONE segment prefetch serves all of them, under the span of the bulk evaluation. Between two flags it yields to the
/// runtime once enough steps are spent, so other requests and the probes are answered meanwhile; the steps limit nothing.
pub async fn evaluate_many_in<'a>(
    set: &'a FlagSetState,
    wanted: &std::collections::BTreeSet<String>,
    ctx: &Context,
    clock: &(dyn Clock + Send + Sync),
    span: &mut Child,
) -> Vec<(&'a str, Outcome<'a>)> {
    // a list is walked itself, not the whole flag set; both are ordered by key
    let chosen = || {
        let all = wanted.is_empty().then(|| set.flags.iter());
        let listed = wanted.iter().filter_map(|key| set.flags.get_key_value(key));
        all.into_iter().flatten().chain(listed)
    };
    let keys = chosen().map(|(key, _)| key.as_str());
    let batches = Batches::gather(set, (!wanted.is_empty()).then_some(keys), ctx, span).await;
    let mut out = Vec::with_capacity(if wanted.is_empty() {
        set.flags.len()
    } else {
        wanted.len().min(set.flags.len())
    });
    let mut spent = 0_usize;
    for (key, flag) in chosen() {
        if spent >= YIELD_STEPS {
            spent = 0;
            tokio::task::yield_now().await;
        }
        let steps = Cell::new(FLAG_STEPS);
        let inputs = EvalInputs::new(clock, batches.lookup(set, key)).counting(&steps);
        let outcome = evaluate(flag, key, ctx, inputs);
        spent = spent.saturating_add(steps.get());
        set.failures.note(&set.name, key, &outcome.rule_failures);
        set.failures.note_cost(&set.name, key, outcome.costly_rule);
        out.push((key.as_str(), outcome));
    }
    out
}
