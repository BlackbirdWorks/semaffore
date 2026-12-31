//! `Segments::prefetch_traced`, `prefetch_terms_traced`, `Prefetched::tally` and `SegmentTally::add`.

use std::collections::BTreeMap;
use std::future::pending;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, Class, Command, Members, MetaRead, Reply, SegmentSetup, SegmentTally, Segments,
    Store, StoreError, Trace,
};
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_rules::{EvalContext, Query, SegmentLookup, SegmentTerm};
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use serde_json::Map;

/// A store that answers each command with the next of its failures.
struct Failing([StoreError; 2]);

impl Store for Failing {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        let replies = self
            .0
            .iter()
            .take(commands.len())
            .cloned()
            .map(Err)
            .collect();
        Box::pin(async { Ok(replies) })
    }

    fn members<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
        Box::pin(pending())
    }

    fn size<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(pending())
    }

    fn metadata<'a>(
        &'a self,
        _keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(pending())
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(pending())
    }
}

/// Go (`LookupError.Class` is the most severe class): a timeout of any command is the timeout of the call, whatever
/// failed before it.
#[rstest]
#[case::timeout_first([StoreError::Timeout, StoreError::Unavailable])]
#[case::timeout_last([StoreError::Unavailable, StoreError::Timeout])]
#[tokio::test]
async fn prefetch_traced_timeout_class(#[case] failures: [StoreError; 2]) {
    let store: Arc<dyn Store> = Arc::new(Failing(failures));
    let setup = SegmentSetup {
        stores: BTreeMap::from([("a".to_owned(), store)]),
        ..semaffore_testhelpers::segment_setup()
    };
    let yaml = "segments:\n  - {name: s, connection: a, mode: lookup, lru: {hold: false}}\n  - {name: t, connection: a, mode: lookup, lru: {hold: false}}\n";
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .unwrap()
            .segments,
    );
    let tally = segments
        .prefetch_traced(&[("s", "u"), ("t", "u")], &Trace::off())
        .await
        .tally();
    assert_eq!(
        (tally.timed_out, tally.error_class),
        (true, Some(Class::Timeout))
    );
}

/// Static segment `s` and lookup segment `l` over `store`; both hold `alice`.
fn served(store: &Arc<MemoryStore>) -> Segments {
    store.put_set("set", &["alice"]);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_static("s", ["alice".to_owned()]);
    segments.add_store("v", Arc::<MemoryStore>::clone(store));
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    segments
}

// `want`: whether `alice` is a member for the first pair, and the calls to the store.
#[rstest]
#[case::nothing_asked(&[], NotMember, 0)]
#[case::from_memory(&[("s", "alice")], Member, 0)]
#[case::from_the_store(&[("l", "alice")], Member, 1)]
#[case::a_pair_twice(&[("l", "alice"), ("l", "alice")], Member, 1)]
#[case::two_ids_in_one_call(&[("l", "alice"), ("l", "bob")], Member, 1)]
#[case::a_segment_nobody_defines(&[("z", "alice")], NotMember, 0)]
#[tokio::test]
async fn prefetch_traced(
    #[case] wanted: &[(&str, &str)],
    #[case] state: SegmentState,
    #[case] calls: u64,
) {
    let store = Arc::new(MemoryStore::new());
    let got = served(&store).prefetch_traced(wanted, &Trace::off()).await;
    let name = wanted.first().map_or("l", |(name, _)| *name);
    let id = serde_json::json!("alice");
    assert_eq!((got.state(name, Some(&id)), store.calls()), (state, calls));
}

// `rules`: the segment terms of these rules are asked for the targeting key `alice`.
#[rstest]
#[case::no_term(&[], 0, 0)]
#[case::one_term(&["key in segment(\"l\")"], 1, 1)]
#[case::the_same_term_twice(&["key in segment(\"l\")", "key in segment(\"l\")"], 1, 1)]
#[case::a_term_of_nobody(&["key in segment(\"z\")"], 0, 0)]
#[case::an_attribute_that_is_not_there(&["team in segment(\"l\")"], 0, 0)]
#[case::more_terms_than_are_compared_one_by_one(&["key in segment(\"l\")"; 20], 1, 1)]
#[tokio::test]
async fn prefetch_terms_traced(#[case] rules: &[&str], #[case] misses: u64, #[case] calls: u64) {
    let store = Arc::new(MemoryStore::new());
    let terms: Vec<SegmentTerm> = rules
        .iter()
        .flat_map(|rule| Query::parse(rule).unwrap().terms)
        .collect();
    let attributes = Map::new();
    let context = EvalContext::new(&attributes, "alice", false);
    let got = served(&store)
        .prefetch_terms_traced(&terms, &context, &Trace::off())
        .await;
    assert_eq!((got.tally().misses, store.calls()), (misses, calls));
}

// The second of two prefetches of one pair is answered from the cache.
#[rstest]
#[case::the_first(1, (0, 1, 1))]
#[case::the_second(2, (1, 0, 0))]
#[tokio::test]
async fn tally(#[case] times: usize, #[case] want: (u64, u64, u64)) {
    let segments = served(&Arc::new(MemoryStore::new()));
    let mut tally = SegmentTally::default();
    for _ in 0..times {
        tally = segments
            .prefetch_traced(&[("l", "alice")], &Trace::off())
            .await
            .tally();
    }
    assert_eq!((tally.hits, tally.misses, tally.store_calls), want);
}

// `add`: the sums, the flags that stay once set, and the class: the first stands, but `Other` gives way to a cause.
// Each of `held`, `added` and `want` is the class, then both flags.
#[rstest]
#[case::nothing_to_a_class((Some(Class::Timeout), true), (None, false), (Some(Class::Timeout), true))]
#[case::a_class_to_nothing((None, true), (Some(Class::Other), false), (Some(Class::Other), true))]
#[case::a_cause_replaces_other((Some(Class::Other), true), (Some(Class::Timeout), false), (Some(Class::Timeout), true))]
#[case::the_first_cause_stands((Some(Class::Timeout), true), (Some(Class::Other), false), (Some(Class::Timeout), true))]
#[case::a_second_cause_changes_nothing((Some(Class::Timeout), true), (Some(Class::Refused), false), (Some(Class::Timeout), true))]
#[case::the_added_flags_are_set((None, false), (None, true), (None, true))]
fn add(
    #[case] held: (Option<Class>, bool),
    #[case] added: (Option<Class>, bool),
    #[case] want: (Option<Class>, bool),
) {
    let tally = |(error_class, failed): (Option<Class>, bool)| SegmentTally {
        hits: 1,
        misses: 2,
        store_calls: 3,
        coalesced: 4,
        unanswered: 5,
        failed,
        timed_out: failed,
        error_class,
    };
    let mut sum = tally(held);
    sum.add(tally(added));
    let want = SegmentTally {
        hits: 2,
        misses: 4,
        store_calls: 6,
        coalesced: 8,
        unanswered: 10,
        failed: want.1,
        timed_out: want.1,
        error_class: want.0,
    };
    assert_eq!(sum, want);
}
