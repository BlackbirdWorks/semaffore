//! Short forms over `semaffore-core` that only tests call.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use jiff::Timestamp;
use semaffore_core::{BulkEvaluation, Child, FlagSetState, Snapshot, evaluate_entry_in, stamp_of};
use semaffore_eval::Queries;
use semaffore_eval::{Clock, Context, Outcome};

/// Evaluates one flag of a set; `None` when the set has no such flag.
///
/// One segment prefetch for the flag. Under the span of the evaluation the segment lookups are its children and it gets
/// the counts of the cache and the store.
///
/// ```
/// use jiff::Timestamp;
/// use semaffore_core::{Child, FlagSetState};
/// use semaffore_eval::Context;
///
/// let set = FlagSetState::shared(
///     "a".to_owned(),
///     Vec::new(),
///     Default::default(),
///     "1".to_owned(),
///     Default::default(),
/// );
/// let clock = semaffore_testhelpers::FixedClock(Timestamp::UNIX_EPOCH);
/// let (ctx, mut span) = (Context::default(), Child::default());
/// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// let got = runtime.block_on(semaffore_testhelpers::evaluate_one_in(
///     &set, "absent", &ctx, &clock, &mut span,
/// ));
/// assert!(got.is_none());
/// # Ok::<(), std::io::Error>(())
/// ```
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
///
/// ```
/// use jiff::Timestamp;
/// use semaffore_core::{Child, FlagSetState};
/// use semaffore_eval::Context;
///
/// let set = FlagSetState::shared(
///     "a".to_owned(),
///     Vec::new(),
///     Default::default(),
///     "1".to_owned(),
///     Default::default(),
/// );
/// let clock = semaffore_testhelpers::FixedClock(Timestamp::UNIX_EPOCH);
/// let (ctx, mut span) = (Context::default(), Child::default());
/// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// let got = runtime.block_on(semaffore_testhelpers::evaluate_many_in(
///     &set, &Default::default(), &ctx, &clock, &mut span,
/// ));
/// assert!(got.is_empty());
/// # Ok::<(), std::io::Error>(())
/// ```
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

/// The flag set `one` of the flags of `yaml`, with the segment terms of each flag that asks a segment; no flags when the
/// text cannot be read.
///
/// ```
/// let set = semaffore_testhelpers::segment_flag_set("f: {variations: {a: 1}, defaultRule: {variation: a}}");
/// assert_eq!(set.name, "one");
/// ```
#[must_use]
pub fn segment_flag_set(yaml: &str) -> FlagSetState {
    let flags = crate::flags(yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), Arc::<[_]>::from(found)))
        })
        .collect();
    crate::flag_set(
        "one".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, None)
}
