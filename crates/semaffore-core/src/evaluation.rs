//! The evaluation application service.
//!
//! It fetches the segment memberships a request needs (one prefetch per evaluation, one for all flags of a bulk
//! request, as semaphore's `segprefetch.go`) and runs the engine. Driving adapters only decode a request, call this
//! and encode the answer.

use std::sync::Arc;

use semaffore_eval::{Clock, Context, Outcome, evaluate};
use semaffore_rules::{EvalContext, NoSegments, SegmentLookup, SegmentTerm};

use crate::segments::{Prefetched, Segments};
use crate::state::FlagSetState;

/// The memberships of one evaluation (one flag) or of one request (many flags), fetched before the rules run.
struct Batches {
    groups: Vec<(Arc<Segments>, Prefetched)>,
}

impl Batches {
    async fn gather<'a>(
        set: &FlagSetState,
        keys: impl IntoIterator<Item = &'a str>,
        ctx: &Context,
    ) -> Self {
        let eval_ctx = EvalContext::new(&ctx.attributes, &ctx.key, ctx.anonymous);
        let mut by_segments: Vec<(Arc<Segments>, Vec<&SegmentTerm>)> = Vec::new();
        for key in keys {
            let (Some(segments), Some(terms)) = (set.segments_of(key), set.terms.get(key)) else {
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
        let mut groups = Vec::with_capacity(by_segments.len());
        for (segments, terms) in by_segments {
            let fetched = segments.prefetch_terms(terms, &eval_ctx).await;
            groups.push((segments, fetched));
        }
        Self { groups }
    }

    fn lookup(&self, set: &FlagSetState, key: &str) -> &dyn SegmentLookup {
        let none: &dyn SegmentLookup = &NoSegments;
        set.segments_of(key)
            .and_then(|segments| {
                self.groups
                    .iter()
                    .find(|(known, _)| Arc::ptr_eq(known, segments))
            })
            .map_or(none, |(_, fetched)| fetched)
    }
}

/// Evaluates one flag of a set; `None` when the set has no such flag. One segment prefetch for the flag.
pub async fn evaluate_one(
    set: &FlagSetState,
    key: &str,
    ctx: &Context,
    clock: &(dyn Clock + Send + Sync),
) -> Option<Outcome> {
    let flag = set.flags.get(key)?;
    let batches = Batches::gather(set, [key], ctx).await;
    let outcome = evaluate(
        flag,
        key,
        ctx,
        clock,
        &set.queries,
        batches.lookup(set, key),
    );
    set.failures.note(&set.name, key, &outcome.rule_failures);
    Some(outcome)
}

/// Evaluates the flags of a set (every flag when `wanted` is empty, else the wanted ones that exist), in key order.
/// ONE segment prefetch serves all of them.
pub async fn evaluate_many<'a>(
    set: &'a FlagSetState,
    wanted: &std::collections::BTreeSet<String>,
    ctx: &Context,
    clock: &(dyn Clock + Send + Sync),
) -> Vec<(&'a str, Outcome)> {
    let chosen = || {
        set.flags
            .keys()
            .filter(|key| wanted.is_empty() || wanted.contains(*key))
    };
    let batches = Batches::gather(set, chosen().map(String::as_str), ctx).await;
    chosen()
        .filter_map(|key| {
            let flag = set.flags.get(key)?;
            let outcome = evaluate(
                flag,
                key,
                ctx,
                clock,
                &set.queries,
                batches.lookup(set, key),
            );
            set.failures.note(&set.name, key, &outcome.rule_failures);
            Some((key.as_str(), outcome))
        })
        .collect()
}
