//! One flag (`evaluate_entry_in`) and a bulk answer (`BulkEvaluation::prepare`, `flag_count`, `tag_inputs`,
//! `evaluate`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rstest::rstest;
use semaffore_config::SegmentOnError;
use semaffore_core::{BulkEvaluation, Child, FlagSetState, LookupSpec, Segments, SegmentsHandle};
use semaffore_eval::{Context, Queries};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore};

/// The segment that the one flag of a set asks. `ann` is its member.
#[derive(Debug, Clone, Copy)]
enum Segment {
    /// Members written in the file.
    Static,
    /// Looked up in a store that answers.
    Lookup,
    /// Looked up in a store that is down, with this `onError`.
    Down(SegmentOnError),
    /// Of a connection that serves no segments.
    Rejected,
}

/// The flags `asks`, which is on for the members of `s`, and `plain`, which asks nothing.
fn set(segment: Segment) -> FlagSetState {
    counted(segment).0
}

/// [`set`], with the store that its lookups are sent to.
fn counted(segment: Segment) -> (FlagSetState, Arc<MemoryStore>) {
    const FLAG_FILE: &str = "asks:\n  variations: {on: true, off: false}\n  targeting:\n    - {query: 'targetingKey in segment(\"s\")', variation: on}\n  defaultRule: {variation: off}\nplain:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";
    let flags = semaffore_testhelpers::flags(FLAG_FILE).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), Arc::<[_]>::from(found)))
        })
        .collect();
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["ann"]);
    store.set_down(matches!(segment, Segment::Down(_)));
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    let spec = semaffore_testhelpers::lookup_spec("set".to_owned());
    match segment {
        Segment::Static => segments.add_static("s", ["ann".to_owned()]),
        Segment::Lookup => segments.add_lookup("s", spec),
        Segment::Down(on_error) => segments.add_lookup("s", LookupSpec { on_error, ..spec }),
        Segment::Rejected => segments.add_rejected("s", "x"),
    }
    let set = semaffore_testhelpers::flag_set(
        "a".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::new(segments))));
    (set, store)
}

fn user(key: &str) -> Context {
    Context {
        key: key.to_owned(),
        ..Context::default()
    }
}

fn keys(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|&name| name.to_owned()).collect()
}

// `want`: for the flag `flag`, the variation, whether the answer may be cached, and whether it asked a dynamic segment.
#[rstest]
#[case::a_static_member(Segment::Static, "ann", "asks", ("on", false, false))]
#[case::a_member_in_the_store(Segment::Lookup, "ann", "asks", ("on", false, true))]
#[case::no_member_in_the_store(Segment::Lookup, "bob", "asks", ("off", false, true))]
#[case::the_store_is_down_member(Segment::Down(SegmentOnError::Member), "bob", "asks", ("on", false, true))]
#[case::a_flag_that_asks_nothing(Segment::Lookup, "ann", "plain", ("on", true, false))]
#[tokio::test]
async fn evaluate_entry_in(
    #[case] segment: Segment,
    #[case] key: &str,
    #[case] flag: &str,
    #[case] want: (&str, bool, bool),
) {
    let set = set(segment);
    let entry = set.flags.get_key_value(flag).unwrap();
    let got = semaffore_core::evaluate_entry_in(
        &set,
        (entry.0, entry.1),
        &user(key),
        &FixedClock::epoch(),
        &mut Child::default(),
    )
    .await;
    assert_eq!(
        (got.variation.as_ref(), got.cacheable, got.dynamic_segment),
        want
    );
}

// The counts of the connection after the same flag was evaluated twice: an id that is looked up is counted once, also
// when it was not in the memory of the relay.
#[rstest]
#[tokio::test]
async fn a_lookup_of_one_flag_is_counted_once() {
    let set = set(Segment::Lookup);
    let entry = set.flags.get_key_value("asks").unwrap();
    for _ in 0..2 {
        let _ = semaffore_core::evaluate_entry_in(
            &set,
            (entry.0, entry.1),
            &user("ann"),
            &FixedClock::epoch(),
            &mut Child::default(),
        )
        .await;
    }
    let held = set.segments.iter().map(|handle| handle.0.as_ref());
    let counts = semaffore_core::connection_counts(held);
    let got = counts.get("v").map(|v| (v.lookups, v.cache_hits));
    assert_eq!(got, Some((2, 1)));
}

// `names`: the keys asked, all for none.
#[rstest]
#[case::all(&[], 2)]
#[case::one(&["plain"], 1)]
#[case::a_name_that_the_set_does_not_hold(&["plain", "none"], 1)]
#[tokio::test]
async fn flag_count(#[case] names: &[&str], #[case] want: usize) {
    let set = set(Segment::Lookup);
    let wanted = keys(names);
    let context = user("ann");
    let bulk = BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default()).await;
    assert_eq!(bulk.flag_count(), want);
}

// `want`: whether the tag has a dynamic part, and the two letters of each looked up term: the state (`m`, `n`) and the
// status (`h` healthy, `e` store error, `c` not configured).
#[rstest]
#[case::a_static_segment(Segment::Static, "ann", &[], (false, ""))]
#[case::a_member(Segment::Lookup, "ann", &[], (true, "mh"))]
#[case::no_member(Segment::Lookup, "bob", &[], (true, "nh"))]
#[case::a_failed_lookup_as_no_member(Segment::Down(SegmentOnError::NotMember), "ann", &[], (true, "ne"))]
#[case::a_failed_lookup_as_a_member(Segment::Down(SegmentOnError::Member), "ann", &[], (true, "me"))]
#[case::a_segment_that_is_not_served(Segment::Rejected, "ann", &[], (true, "nc"))]
#[case::no_flag_of_the_list_asks(Segment::Lookup, "ann", &["plain"], (false, ""))]
#[tokio::test]
async fn tag_inputs(
    #[case] segment: Segment,
    #[case] key: &str,
    #[case] names: &[&str],
    #[case] want: (bool, &str),
) {
    let set = set(segment);
    let wanted = keys(names);
    let context = user(key);
    let bulk = BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default()).await;
    let got = bulk.tag_inputs().unwrap();
    assert_eq!((got.dynamic, got.answers.as_str()), want);
}

// Flags that share a segment term: the term is looked up once for the whole set, and the tag still has the letters of
// each term of each flag, in the order of the flags, as a list of every flag gives them. `ann` is a member of `s` only.
#[rstest]
#[case::the_whole_set(&[])]
#[case::every_flag_listed(&["a", "b", "c", "d"])]
#[tokio::test]
async fn tag_inputs_of_flags_that_share_terms(#[case] names: &[&str]) {
    const FLAG_FILE: &str = "a:\n  variations: {on: true}\n  targeting:\n    - {query: 'targetingKey in segment(\"s\")', variation: on}\n  defaultRule: {variation: on}\nb:\n  variations: {on: true}\n  targeting:\n    - {query: 'targetingKey in segment(\"t\")', variation: on}\n  defaultRule: {variation: on}\nc:\n  variations: {on: true}\n  targeting:\n    - {query: 'targetingKey in segment(\"s\")', variation: on}\n  defaultRule: {variation: on}\nd:\n  variations: {on: true}\n  targeting:\n    - {query: 'targetingKey in segment(\"t\") or targetingKey in segment(\"s\")', variation: on}\n  defaultRule: {variation: on}\n";
    let flags = semaffore_testhelpers::flags(FLAG_FILE).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), Arc::<[_]>::from(queries.segment_terms(flag))))
        .collect();
    let store = Arc::new(MemoryStore::new());
    store.put_set("s", &["ann"]);
    store.put_set("t", &["bob"]);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    for name in ["s", "t"] {
        segments.add_lookup(name, semaffore_testhelpers::lookup_spec(name.to_owned()));
    }
    let set = semaffore_testhelpers::flag_set(
        "a".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::new(segments))));
    // the table of the whole set is made when a set goes into a snapshot
    let set = semaffore_testhelpers::snapshot_of(vec![set])
        .public()
        .unwrap();
    let wanted = keys(names);
    let context = user("ann");
    let bulk = BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default()).await;
    assert_eq!(bulk.tag_inputs().unwrap().answers, "mhnhmhnhmh");
}

// `want`: the flags answered with their variations.
#[rstest]
#[case::all_for_a_member("ann", &[], &[("asks", "on"), ("plain", "on")])]
#[case::all_for_another("bob", &[], &[("asks", "off"), ("plain", "on")])]
#[case::the_list("ann", &["asks", "none"], &[("asks", "on")])]
#[tokio::test]
async fn evaluate(#[case] key: &str, #[case] names: &[&str], #[case] want: &[(&str, &str)]) {
    let set = set(Segment::Lookup);
    let wanted = keys(names);
    let context = user(key);
    let bulk = BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default()).await;
    let answers = bulk.evaluate(&FixedClock::epoch()).await;
    let mut got: Vec<(&str, &str)> = answers
        .iter()
        .map(|(key, outcome)| (*key, outcome.variation.as_ref()))
        .collect();
    got.sort_unstable();
    assert_eq!(got, want);
}

// `want`: the round trips to the store once the answer is prepared, before anything is evaluated.
#[rstest]
#[case::all_flags(&[], 1)]
#[case::the_flag_that_asks(&["asks"], 1)]
#[case::only_a_flag_that_asks_nothing(&["plain"], 0)]
#[tokio::test]
async fn bulk_evaluation_prepare(#[case] names: &[&str], #[case] want: u64) {
    let (set, store) = counted(Segment::Lookup);
    let wanted = keys(names);
    let context = user("ann");
    let _bulk = BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default()).await;
    assert_eq!(store.calls(), want);
}
