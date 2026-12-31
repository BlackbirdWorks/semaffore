//! Short forms over `semaffore-core` that only tests call.

use std::collections::BTreeSet;

use jiff::Timestamp;
use semaffore_core::{BulkEvaluation, Child, FlagSetState, Snapshot, evaluate_entry_in, stamp_of};
use semaffore_eval::{Clock, Context, Outcome};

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
    let entry = set.flags.get(key)?;
    Some(evaluate_entry_in(set, (key, entry), ctx, clock, span).await)
}

/// Evaluates the flags of a set (every flag when `wanted` is empty, else the wanted ones that exist), in key order:
/// [`BulkEvaluation::prepare`] and [`BulkEvaluation::evaluate`].
pub async fn evaluate_many_in<'a>(
    set: &'a FlagSetState,
    wanted: &BTreeSet<String>,
    ctx: &Context,
    clock: &(dyn Clock + Send + Sync),
    span: &mut Child,
) -> Vec<(&'a str, Outcome<'a>)> {
    let bulk = BulkEvaluation::prepare(set, wanted, ctx, span).await;
    bulk.evaluate(clock).await
}

/// A snapshot of flag sets with no snapshot before it, as [`Snapshot::after`] an empty one.
///
/// ```
/// assert!(semaffore_testhelpers::snapshot_of(Vec::new()).public().is_none());
/// ```
#[must_use]
pub fn snapshot_of(sets: Vec<FlagSetState>) -> Snapshot {
    Snapshot::after(&Snapshot::default(), sets)
}

/// The text of the latest date of the flag set that is not after `at`; none when no date has passed (semaphore
/// `FlagSet.Stamp`).
///
/// ```
/// use semaffore_core::FlagSetState;
///
/// let set = FlagSetState::shared(
///     "a".to_owned(),
///     Vec::new(),
///     Default::default(),
///     "1".to_owned(),
///     Default::default(),
/// );
/// assert_eq!(semaffore_testhelpers::stamp_at(&set, jiff::Timestamp::MAX), None);
/// ```
#[must_use]
pub fn stamp_at(set: &FlagSetState, at: Timestamp) -> Option<String> {
    set.last_date(at).map(stamp_of)
}
