//! One flag set as the requests see it.

use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{FlagSetState, Registry, Segments, SegmentsHandle, Snapshot, UsageLedger};
use semaffore_eval::Queries;
use semaffore_testhelpers::{ManualTicker, flag_set};

const FLAGS: &str = include_str!("fixtures/pretag_flags.yaml");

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

fn segments() -> SegmentsHandle {
    SegmentsHandle(Arc::new(Segments::new(
        Arc::new(ManualTicker::default()),
        0,
    )))
}

#[rstest]
#[case::no_segment_setup("static-flag", false, false)]
#[case::a_flag_that_asks_one("static-flag", true, true)]
#[case::a_flag_that_asks_none("plain-flag", true, false)]
#[case::a_flag_that_is_not_held("no-such-flag", true, false)]
fn segments_of(#[case] flag: &str, #[case] with: bool, #[case] want: bool) {
    let mut set = set();
    set.segments = with.then(segments);
    assert_eq!(set.segments_of(flag).is_some(), want);
}

#[rstest]
#[case::the_segments_it_was_given(true)]
#[case::none(false)]
fn with_segments(#[case] given: bool) {
    let segments = given.then(segments);
    let set = set().with_segments(BTreeMap::new(), segments.clone());
    assert!(set.terms.is_empty(), "the terms are replaced");
    assert_eq!(set.segments, segments);
}

#[rstest]
#[case::a_public_one("open")]
#[case::whatever_its_name("")]
fn shared(#[case] name: &str) {
    let base = set();
    let parts = (Arc::clone(&base.flags), Arc::clone(&base.queries));
    let got = FlagSetState::shared(
        name.to_owned(),
        Vec::new(),
        parts,
        "2".to_owned(),
        Arc::clone(&base.failures),
    );
    assert!(Arc::ptr_eq(&got.flags, &base.flags), "the flags are shared");
    assert_eq!(
        (got.name.as_str(), got.version.as_str(), got.rejected),
        (name, "2", 0)
    );
    assert_eq!((got.segments, got.terms.len()), (None, 0));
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
