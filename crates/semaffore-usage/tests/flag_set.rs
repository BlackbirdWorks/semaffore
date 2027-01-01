//! One flag set as the requests see it, counted by the ledger.

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{FlagSetState, Registry, Snapshot};
use semaffore_usage::UsageLedger;

const FLAGS: &str = include_str!("../../semaffore-core/tests/fixtures/pretag_flags.yaml");

fn set() -> FlagSetState {
    semaffore_testhelpers::segment_flag_set(FLAGS)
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
