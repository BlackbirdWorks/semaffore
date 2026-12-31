//! One flag set as the requests see it, counted by the ledger.

use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{FlagSetState, Registry, Snapshot};
use semaffore_eval::Queries;
use semaffore_testhelpers::flag_set;
use semaffore_usage::UsageLedger;

const FLAGS: &str = include_str!("../../semaffore-core/tests/fixtures/pretag_flags.yaml");

fn set() -> FlagSetState {
    let flags = semaffore_testhelpers::flags(FLAGS).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), found))
        })
        .collect();
    flag_set(
        "one".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, None)
}

#[rstest]
#[case::not_counted(false)]
#[case::published_by_a_registry_that_counts(true)]
fn counters(#[case] counting: bool) {
    let registry = Registry::default();
    if counting {
        registry.count_into(Arc::new(UsageLedger::new()));
    }
    registry.store(Snapshot::after(&Snapshot::default(), vec![set()]));
    let snapshot = registry.load();
    let counted = snapshot.told_set("one").and_then(|set| set.counters());
    assert_eq!(counted.is_some(), counting);
}
