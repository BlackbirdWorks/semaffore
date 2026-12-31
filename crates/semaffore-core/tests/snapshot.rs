//! What the requests read as of one load. Keys are made at run time and never told.

use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{FlagSetState, PUBLIC_NAME, Registry, Snapshot};
use semaffore_eval::Queries;
use semaffore_testhelpers::{flag_set, snapshot_of};

fn key(word: &str) -> ApiKey {
    ApiKey::from(word_of(word))
}

fn word_of(word: &str) -> String {
    ["plain", word].join(" ")
}

/// A flag set with one flag of the name `flag`.
fn set(name: &str, words: &[&str], flag: &str) -> FlagSetState {
    let yaml = format!("{flag}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n");
    let flags = semaffore_testhelpers::flags(&yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    flag_set(
        name.to_owned(),
        words.iter().map(|word| key(word)).collect(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
}

/// Two keyed flag sets that share one key, and two without a key.
fn snapshot() -> Snapshot {
    snapshot_of(vec![
        set("one", &["first", "shared"], "f"),
        set("two", &["second", "shared"], "g"),
        set("open-a", &[], "h"),
        set("open-b", &[], "i"),
    ])
}

fn time(second: i64) -> jiff::Timestamp {
    jiff::Timestamp::from_second(second).unwrap_or_default()
}

fn dated() -> Snapshot {
    let modified = [("one", 1), ("open-a", 3), ("open-b", 2)]
        .into_iter()
        .map(|(name, second)| (name.to_owned(), time(second)))
        .collect::<BTreeMap<_, _>>();
    snapshot().with_modified(modified)
}

#[rstest]
#[case::its_own_key("first", Some("one"))]
#[case::the_key_of_another("second", Some("two"))]
#[case::a_shared_key_belongs_to_the_first("shared", Some("one"))]
#[case::an_unknown_key("third", None)]
#[case::a_part_of_a_key("firs", None)]
#[case::a_key_and_more("firsts", None)]
#[case::longer_than_every_key("first first first first", None)]
fn resolve(#[case] word: &str, #[case] want: Option<&str>) {
    let got = snapshot().resolve(&word_of(word));
    assert_eq!(got.as_deref().map(|set| set.name.as_str()), want);
}

#[rstest]
fn resolve_without_a_word() {
    assert!(snapshot().resolve("").is_none());
}

#[rstest]
#[case::a_key_of_the_set("first", "one", true)]
#[case::a_key_of_another_set("first", "two", false)]
#[case::a_shared_key_of_the_first("shared", "one", true)]
#[case::an_unknown_key("third", "one", false)]
#[case::no_key_leads_to_the_public_set("first", PUBLIC_NAME, false)]
fn routes_to(#[case] word: &str, #[case] name: &str, #[case] want: bool) {
    let snapshot = snapshot();
    let id = snapshot.key_id(&word_of(word));
    assert_eq!(snapshot.routes_to(id, name), want);
}

/// An identifier is asked of later publications of the same registry.
#[rstest]
#[case::the_key_still_leads_there("first", "first", true)]
#[case::the_key_was_replaced("first", "third", false)]
fn key_id(#[case] asked: &str, #[case] later: &str, #[case] want: bool) {
    let registry = Registry::default();
    registry.store(snapshot());
    let id = registry.load().key_id(&word_of(asked));
    registry.store(snapshot_of(vec![set("one", &[later], "f")]));
    assert_eq!(registry.load().routes_to(id, "one"), want);
}

#[rstest]
#[case::by_name("one", Some(("one", 1)))]
#[case::the_public_one_merges_the_flags(PUBLIC_NAME, Some((PUBLIC_NAME, 2)))]
#[case::a_name_that_is_not_held("three", None)]
fn told_set(#[case] name: &str, #[case] want: Option<(&str, usize)>) {
    let snapshot = snapshot();
    let got = snapshot
        .told_set(name)
        .map(|set| (set.name.as_str(), set.flags.len()));
    assert_eq!(got, want);
}

#[rstest]
#[case::the_keyless_flags(snapshot(), Some(vec!["h", "i"]))]
#[case::none_without_a_keyless_set(snapshot_of(vec![set("one", &["first"], "f")]), None)]
#[case::none_of_an_empty_one(Snapshot::default(), None)]
fn public(#[case] snapshot: Snapshot, #[case] want: Option<Vec<&str>>) {
    let got = snapshot.public();
    let flags = got
        .as_ref()
        .map(|set| set.flags.keys().map(String::as_str).collect::<Vec<_>>());
    assert_eq!(flags, want);
}

#[rstest]
#[case::by_name_without_the_public_one(snapshot(), &["one", "open-a", "open-b", "two"])]
#[case::none(Snapshot::default(), &[])]
fn sets(#[case] snapshot: Snapshot, #[case] want: &[&str]) {
    let got: Vec<&str> = snapshot.sets().map(|set| set.name.as_str()).collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::a_set_that_is_the_same("one", true)]
#[case::a_set_that_is_gone("two", false)]
fn after(#[case] name: &str, #[case] held: bool) {
    let first = snapshot();
    let next = Snapshot::after(&first, vec![set("one", &["first"], "f")]);
    assert_eq!(next.told_set(name).is_some(), held);
    assert_eq!(next.public().map(|set| set.flags.len()), None);
}

#[rstest]
#[case::a_dated_set("one", Some(1))]
#[case::a_set_without_a_date("two", None)]
#[case::the_public_one_has_the_newest_of_its_sets(PUBLIC_NAME, Some(3))]
fn modified_of(#[case] name: &str, #[case] want: Option<i64>) {
    let snapshot = dated();
    let got = snapshot
        .told_set(name)
        .and_then(|set| snapshot.modified_of(set));
    assert_eq!(got, want.map(time));
}

#[rstest]
#[case::as_given(dated(), &["one", "open-a", "open-b"])]
#[case::none_at_first(snapshot(), &[])]
fn modified(#[case] snapshot: Snapshot, #[case] want: &[&str]) {
    let got: Vec<&str> = snapshot.modified().keys().map(String::as_str).collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::the_dates_replace_those_before(&[("two", 5)], &[("two", 5)])]
#[case::or_take_them_away(&[], &[])]
fn with_modified(#[case] given: &[(&str, i64)], #[case] want: &[(&str, i64)]) {
    let map = |dates: &[(&str, i64)]| {
        dates
            .iter()
            .map(|&(name, second)| (name.to_owned(), time(second)))
            .collect::<BTreeMap<_, _>>()
    };
    assert_eq!(*dated().with_modified(map(given)).modified(), map(want));
}

#[rstest]
#[case::not_published(0)]
#[case::published_twice(2)]
fn number(#[case] publications: u64) {
    let registry = Registry::default();
    for _ in 0..publications {
        registry.store(snapshot());
    }
    assert_eq!(registry.load().number(), publications);
}

#[rstest]
#[case::the_same_content("f", true)]
#[case::another_flag("g", false)]
fn identity(#[case] flag: &str, #[case] same: bool) {
    let tag = |flag: &str| {
        let snapshot = snapshot_of(vec![set("one", &[], flag)]);
        let public = snapshot.public()?;
        let one = snapshot.told_set("one")?;
        Some((snapshot.identity(one).tag, snapshot.identity(&public).tag))
    };
    let (first, second) = (tag("f"), tag(flag));
    assert!(first.is_some(), "the set and the public one have tags");
    assert_eq!(first == second, same);
}
