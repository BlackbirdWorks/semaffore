//! What the passes of one round keep of each other while the request limit stretches them.

use rstest::rstest;
use semaffore_core::{ObjectInfo, SourceError, Version};
use semaffore_loader::{Long, Round};

const C: &str = "s";

fn info(key: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new("v1"),
        size: None,
        modified: None,
    }
}

fn found(keys: &[&str]) -> Vec<ObjectInfo> {
    keys.iter().map(|key| info(key)).collect()
}

const fn limited() -> Result<(), SourceError> {
    Err(SourceError::Throttled)
}

/// One pass that noted `outcomes`, ended.
fn pass(round: &mut Round, outcomes: &[Result<(), SourceError>]) -> Option<Long> {
    round.begin();
    for (index, outcome) in outcomes.iter().enumerate() {
        round.note(C, &index.to_string(), outcome);
    }
    round.end()
}

#[rstest]
#[case::a_pass_that_ended_with_refusals_keeps_what_it_found(&[limited()], true)]
#[case::a_pass_that_ended_whole_keeps_nothing(&[Ok(())], false)]
fn begin(#[case] outcomes: &[Result<(), SourceError>], #[case] kept: bool) {
    let mut round = Round::default();
    round.keep(C, "a/", false, &found(&["a/1"]));
    pass(&mut round, outcomes);
    round.begin();
    assert_eq!(round.listing(C, "a/", false).is_some(), kept);
    assert_eq!(round.refused(), 0);
}

#[rstest]
#[case::the_listing_of_the_prefix("a/", false, Some(vec!["a/1"]))]
#[case::not_that_of_one_object("a/", true, None)]
#[case::another_prefix("b/", false, None)]
fn listing(#[case] prefix: &str, #[case] exact: bool, #[case] want: Option<Vec<&str>>) {
    let mut round = Round::default();
    round.keep(C, "a/", false, &found(&["a/1"]));
    let want = want.map(|keys| found(&keys));
    assert_eq!(round.listing(C, prefix, exact), want);
}

#[rstest]
#[case::a_key_under_a_listed_prefix("a/1", Some(vec!["a/1"]))]
#[case::a_key_that_the_listing_lacks("a/2", Some(vec![]))]
#[case::a_key_under_no_prefix("b/1", None)]
fn covering(#[case] key: &str, #[case] want: Option<Vec<&str>>) {
    let mut round = Round::default();
    round.keep(C, "a/", false, &found(&["a/1"]));
    let want = want.map(|keys| found(&keys));
    assert_eq!(round.covering(C, key), want);
}

#[rstest]
#[case::the_one_that_failed("a/", false, Some(SourceError::NotFound))]
#[case::not_of_one_object("a/", true, None)]
fn failure(#[case] prefix: &str, #[case] exact: bool, #[case] want: Option<SourceError>) {
    let mut round = Round::default();
    round.fail(C, "a/", false, &SourceError::NotFound);
    assert_eq!(round.failure(C, prefix, exact), want);
}

#[rstest]
#[case::a_refusal_of_the_store_stays(SourceError::Denied, true)]
#[case::another_failure_is_tried_again(SourceError::NotStarted, false)]
fn fail(#[case] error: SourceError, #[case] stays: bool) {
    let mut round = Round::default();
    round.fail(C, "a/", false, &error);
    assert_eq!(round.failure(C, "a/", false), Some(error));
    round.begin();
    assert_eq!(round.failure(C, "a/", false).is_some(), stays);
}

#[rstest]
#[case::the_refused_folder("a/", true)]
#[case::another("b/", false)]
fn folder_refused(#[case] folder: &str, #[case] want: bool) {
    let mut round = Round::default();
    round.refuse_folder(C, "a/");
    assert_eq!(round.folder_refused(C, folder), want);
}

#[rstest]
#[case::of_this_connection(C, true)]
#[case::not_of_another("t", false)]
fn refuse_folder(#[case] asked: &str, #[case] want: bool) {
    let mut round = Round::default();
    round.refuse_folder(C, "a/");
    assert_eq!(round.folder_refused(asked, "a/"), want);
}

#[rstest]
#[case::a_key_with_an_answer("k", Some(SourceError::Empty))]
#[case::a_key_without("z", None)]
fn answer(#[case] key: &str, #[case] want: Option<SourceError>) {
    let mut round = Round::default();
    round.keep_answer(C, "k", &SourceError::Empty);
    assert_eq!(round.answer(C, key), want);
}

#[rstest]
#[case::missing(SourceError::NotFound, true)]
#[case::empty(SourceError::Empty, true)]
#[case::too_large(SourceError::TooLarge, true)]
#[case::denied(SourceError::Denied, true)]
#[case::a_listing_denied(SourceError::ListingDenied { answer: "no".to_owned() }, true)]
#[case::a_failure_is_no_answer(SourceError::failed("down"), false)]
#[case::nor_is_the_limit(SourceError::Throttled, false)]
fn keep_answer(#[case] error: SourceError, #[case] kept: bool) {
    let mut round = Round::default();
    round.keep_answer(C, "k", &error);
    assert_eq!(round.answer(C, "k"), kept.then_some(error));
}

/// How many passes go by before the round is told as long.
fn passes_until_told(round: &mut Round, paid: bool) -> Option<u32> {
    (0..10)
        .find_map(|_| {
            round.begin();
            if paid {
                round.paid_part();
            }
            round.note(C, "k", &limited());
            round.end()
        })
        .map(|long| long.passes)
}

#[rstest]
#[case::passes_that_paid_are_counted(true, Some(4))]
#[case::passes_that_paid_nothing_are_not(false, None)]
fn paid_part(#[case] paid: bool, #[case] want: Option<u32>) {
    assert_eq!(passes_until_told(&mut Round::default(), paid), want);
}

#[rstest]
#[case::under_a_prefix("a/", false)]
#[case::of_one_object("a/1", true)]
fn keep(#[case] prefix: &str, #[case] exact: bool) {
    let mut round = Round::default();
    assert_eq!(round.listing(C, prefix, exact), None);
    round.keep(C, prefix, exact, &found(&["a/1"]));
    assert_eq!(round.listing(C, prefix, exact), Some(found(&["a/1"])));
}

#[rstest]
#[case::of_that_bound(1, Some(vec!["a/1", "a/2"]))]
#[case::of_another_bound(2, None)]
fn over(#[case] bound: usize, #[case] want: Option<Vec<&str>>) {
    let mut round = Round::default();
    round.keep_over(C, "a/", 1, &found(&["a/1", "a/2", "a/3"]));
    let want = want.map(|keys| found(&keys));
    assert_eq!(round.over(C, "a/", bound), want);
}

#[rstest]
#[case::one_more_than_the_bound(1, 2)]
#[case::all_when_under_it(9, 3)]
fn keep_over(#[case] bound: usize, #[case] kept: usize) {
    let mut round = Round::default();
    round.keep_over(C, "a/", bound, &found(&["a/1", "a/2", "a/3"]));
    assert_eq!(
        round.over(C, "a/", bound).map(|found| found.len()),
        Some(kept)
    );
    assert_eq!(round.listing(C, "a/", false), None);
}

#[rstest]
#[case::read(Ok(()), 0, false)]
#[case::missing(Err(SourceError::NotFound), 0, false)]
#[case::refused_by_the_limit(limited(), 1, false)]
#[case::not_started(Err(SourceError::NotStarted), 0, false)]
#[case::failed(Err(SourceError::failed("down")), 0, true)]
#[case::no_root(Err(SourceError::RootUnavailable), 0, true)]
fn note(#[case] outcome: Result<(), SourceError>, #[case] unmade: usize, #[case] hard: bool) {
    let mut round = Round::default();
    round.note(C, "k", &outcome);
    assert_eq!((round.refused(), round.hard()), (unmade, hard));
}

#[rstest]
#[case::of_one_object("a/1", true)]
#[case::of_its_prefix("a/", false)]
fn read_at(#[case] prefix: &str, #[case] exact: bool) {
    let mut round = Round::default();
    round.keep(C, prefix, exact, &found(&["a/1"]));
    round.read_at(C, "a/1", &Version::new("v2"));
    let versions = round
        .listing(C, prefix, exact)
        .map(|found| found.into_iter().map(|info| info.version).collect());
    assert_eq!(versions, Some(vec![Version::new("v2")]));
}

#[rstest]
#[case::none(0)]
#[case::each_one(3)]
fn refused(#[case] asked: usize) {
    let mut round = Round::default();
    for key in 0..asked {
        round.note(C, &key.to_string(), &limited());
    }
    assert_eq!(round.refused(), asked);
}

#[rstest]
#[case::a_failure(Err(SourceError::failed("down")), true)]
#[case::the_limit_alone(limited(), false)]
fn hard(#[case] outcome: Result<(), SourceError>, #[case] want: bool) {
    let mut round = Round::default();
    round.note(C, "k", &outcome);
    assert_eq!(round.hard(), want);
}

#[rstest]
#[case::a_listing_that_failed(SourceError::failed("down"), true)]
#[case::one_that_was_not_made(SourceError::Throttled, false)]
fn listing_failed(#[case] error: SourceError, #[case] want: bool) {
    let mut round = Round::default();
    round.fail(C, "a/", false, &error);
    assert_eq!(round.listing_failed(), want);
}

// the round is told once, after more than three paid passes, with what is left to ask
#[rstest]
#[case::within_three_passes(3, None)]
#[case::the_fourth(4, Some(Long { passes: 4, to_make: 1 }))]
#[case::not_told_twice(5, None)]
fn end(#[case] passes: usize, #[case] want: Option<Long>) {
    let mut round = Round::default();
    let told: Vec<Option<Long>> = (0..passes)
        .map(|_| {
            round.begin();
            round.paid_part();
            round.note(C, "k", &limited());
            round.end()
        })
        .collect();
    assert_eq!(told.last(), Some(&want));
}
