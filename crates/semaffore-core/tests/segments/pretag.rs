//! Which bulk answers can be tagged before the evaluation (semaphore `flagruntime/pretag_test.go`; there a flag that asks
//! a dynamic segment is not one, here the answers of its segments are part of the tag inputs).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{FlagSetState, Segments, SegmentsHandle};
use semaffore_eval::Queries;
use semaffore_testhelpers::{ManualTicker, MemoryStore};

const FLAGS: &str = include_str!("../fixtures/pretag_flags.yaml");

const CLEAN: &str = "clean-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";

/// A flag set over `yaml`; with segments, `beta` is static and `audience` is not.
fn set(yaml: &str, with_segments: bool) -> FlagSetState {
    set_of(yaml, with_segments.then(|| vec!["ann".to_owned()]))
}

/// A flag set over `yaml`; `beta` holds the members, if there are segments.
fn set_of(yaml: &str, beta: Option<Vec<String>>) -> FlagSetState {
    let flags = semaffore_testhelpers::flags(yaml).map_or_default(|flags| flags.0);
    assert!(!flags.is_empty(), "the flag file of the test is read");
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), Arc::<[_]>::from(found)))
        })
        .collect();
    let segments = beta.map(|beta| {
        let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
        segments.add_store("v", Arc::new(MemoryStore::new()));
        segments.add_static("beta", beta);
        SegmentsHandle(Arc::new(segments))
    });
    semaffore_testhelpers::flag_set(
        "a".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, segments)
}

#[rstest]
#[case::plain_flag(FLAGS, true, &["plain-flag"], true)]
#[case::rule_flag(FLAGS, true, &["rule-flag"], true)]
#[case::percentage_flag(FLAGS, true, &["percentage-flag"], true)]
#[case::disabled_flag(FLAGS, true, &["disabled-flag"], true)]
#[case::static_segment(FLAGS, true, &["static-flag"], true)]
#[case::scheduled_rollout(FLAGS, true, &["scheduled-flag"], false)]
#[case::experimentation(FLAGS, true, &["experiment-flag"], false)]
#[case::progressive_rollout_of_the_default_rule(FLAGS, true, &["ramp-default-flag"], false)]
#[case::progressive_rollout_of_a_rule(FLAGS, true, &["ramp-rule-flag"], false)]
#[case::dynamic_segment(FLAGS, true, &["dynamic-flag"], true)]
#[case::static_and_dynamic_segment(FLAGS, true, &["mixed-flag"], true)]
#[case::segment_that_the_flag_set_cannot_resolve(FLAGS, false, &["static-flag"], true)]
#[case::one_flag_of_the_list_is_not(FLAGS, true, &["plain-flag", "scheduled-flag"], false)]
#[case::every_flag_of_the_list_is(FLAGS, true, &["plain-flag", "static-flag"], true)]
#[case::name_that_the_flag_set_does_not_hold(FLAGS, true, &["plain-flag", "no-such-flag"], true)]
#[case::only_unknown_names(FLAGS, true, &["no-such-flag"], true)]
#[case::every_flag_of_a_flag_set_that_has_a_time_flag(FLAGS, true, &[], false)]
#[case::every_flag_of_a_flag_set_that_has_none(CLEAN, true, &[], true)]
#[case::list_of_a_flag_set_that_has_none(CLEAN, true, &["clean-flag"], true)]
fn pre_tag(#[case] yaml: &str, #[case] segments: bool, #[case] keys: &[&str], #[case] want: bool) {
    let wanted: BTreeSet<String> = keys.iter().map(|&key| key.to_owned()).collect();
    let got = set(yaml, segments).pre_tag(&wanted);
    assert_eq!(got.is_some(), want);
}

#[rstest]
#[case::plain_flag(FLAGS, true, &["plain-flag"], true)]
#[case::static_segment(FLAGS, true, &["static-flag"], true)]
#[case::dynamic_segment(FLAGS, true, &["dynamic-flag"], false)]
#[case::static_and_dynamic_segment(FLAGS, true, &["mixed-flag"], false)]
#[case::segment_that_the_flag_set_cannot_resolve(FLAGS, false, &["static-flag"], false)]
#[case::list_without_the_flag_that_asks_a_store(FLAGS, true, &["plain-flag", "static-flag"], true)]
#[case::list_with_a_time_flag(FLAGS, true, &["plain-flag", "scheduled-flag"], false)]
#[case::every_flag_of_a_flag_set_that_has_no_segment(CLEAN, true, &[], true)]
fn tag_inputs_without_lookups(
    #[case] yaml: &str,
    #[case] segments: bool,
    #[case] keys: &[&str],
    #[case] want: bool,
) {
    let wanted: BTreeSet<String> = keys.iter().map(|&key| key.to_owned()).collect();
    let set = set(yaml, segments);
    let got = set.tag_inputs_without_lookups(&wanted);
    let want = want.then(|| (set.pre_tag(&wanted), false, String::new()));
    assert_eq!(
        got.map(|inputs| (Some(inputs.content), inputs.dynamic, inputs.answers)),
        want
    );
}

/// An answer for one list of flags is never confirmed by the tag of another.
#[rstest]
#[case::the_same_list(&["plain-flag"], &["plain-flag"], true)]
#[case::the_order_of_the_names(&["plain-flag", "rule-flag"], &["rule-flag", "plain-flag"], true)]
#[case::another_flag(&["plain-flag"], &["rule-flag"], false)]
#[case::one_name_more(&["plain-flag"], &["plain-flag", "rule-flag"], false)]
#[case::a_name_that_is_not_held(&["plain-flag"], &["plain-flag", "no-such-flag"], false)]
#[case::two_names_that_are_not_held(&["no-such-flag"], &["no-other-flag"], false)]
fn pre_tag_binds_the_list(#[case] first: &[&str], #[case] second: &[&str], #[case] same: bool) {
    let tag = |keys: &[&str]| {
        let wanted = keys.iter().map(|&key| key.to_owned()).collect();
        set(FLAGS, true).pre_tag(&wanted)
    };
    let (first, second) = (tag(first), tag(second));
    assert!(first.is_some() && second.is_some(), "both can be tagged");
    assert_eq!(first == second, same);
}

/// The digest is of the content: the same on every build of it, whatever the order of the static members.
#[rstest]
#[case::built_again(CLEAN, false, CLEAN, false, true)]
#[case::another_flag_file(CLEAN, false, FLAGS, false, false)]
#[case::segments_that_resolve(FLAGS, false, FLAGS, true, false)]
fn content_digest(
    #[case] first: &str,
    #[case] first_segments: bool,
    #[case] second: &str,
    #[case] second_segments: bool,
    #[case] same: bool,
) {
    let first = set(first, first_segments).content_digest();
    let second = set(second, second_segments).content_digest();
    assert_eq!((first == second, first.len()), (same, 64));
}

/// Each build holds its members in a set of its own, with its own hash seed, so the order in which a set lists them is
/// not that of another: the digest must not follow it.
#[rstest]
#[case::given_in_the_same_order((0..64).collect(), true)]
#[case::given_in_the_reverse_order((0..64).rev().collect(), true)]
#[case::given_from_the_middle((32..64).chain(0..32).collect(), true)]
#[case::each_given_twice((0..64).chain((0..64).rev()).collect(), true)]
#[case::one_other_member((0..63).chain([64]).collect(), false)]
#[case::one_member_more((0..65).collect(), false)]
#[case::one_member_fewer((0..63).collect(), false)]
fn content_digest_of_static_members(#[case] second: Vec<u32>, #[case] same: bool) {
    let digest = |ids: Vec<u32>| {
        let ids = ids.into_iter().map(|id| format!("u-{id}")).collect();
        set_of(FLAGS, Some(ids)).content_digest()
    };
    assert_eq!(digest((0..64).collect()) == digest(second), same);
}

#[rstest]
#[case::a_clone_computes_its_digest_anew(FLAGS)]
fn pre_tag_of_a_clone(#[case] changed_to: &str) {
    let none = BTreeSet::new();
    let first = set(CLEAN, false);
    assert!(first.pre_tag(&none).is_some());
    let mut changed = first.clone();
    changed.flags = set(changed_to, false).flags;
    assert_eq!(changed.pre_tag(&none), None);
    assert!(first.pre_tag(&none).is_some(), "the original keeps its own");
}
