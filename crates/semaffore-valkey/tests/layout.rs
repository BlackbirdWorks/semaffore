//! The keys of the usage store, as semaphore lays them out. No server.

#![cfg(test)]

use jiff::Timestamp;
use rstest::rstest;
use semaffore_valkey::{InvalidPrefix, Layout};

/// The last second of an hour, a day and a year.
const LAST_SECOND: i64 = 1_798_761_599;

fn layout() -> Layout {
    Layout::new("p").unwrap()
}

fn instant() -> Timestamp {
    Timestamp::from_second(LAST_SECOND).unwrap()
}

#[rstest]
#[case::default("", Ok("semaphore:usage:v1:retention"))]
#[case::given("p", Ok("p:v1:retention"))]
#[case::an_opening_brace("a{", Err(InvalidPrefix))]
#[case::a_closing_brace("a}", Err(InvalidPrefix))]
fn new(#[case] prefix: &str, #[case] want: Result<&str, InvalidPrefix>) {
    let got = Layout::new(prefix).map(|layout| layout.retention_key());
    assert_eq!(got, want.map(str::to_owned));
}

#[rstest]
#[case::plain("web", "p:v1:{web}:h:2026-12-31T23")]
#[case::no_name("", "p:v1:{%}:h:2026-12-31T23")]
#[case::braces_and_percent("a{%}", "p:v1:{a%7B%25%7D}:h:2026-12-31T23")]
fn hour_key(#[case] flag_set: &str, #[case] want: &str) {
    assert_eq!(layout().hour_key(flag_set, instant()), want);
}

#[rstest]
#[case::the_last_second_of_the_day(0, "p:v1:{web}:d:2026-12-31")]
#[case::the_next_second(1, "p:v1:{web}:d:2027-01-01")]
fn day_key(#[case] later: i64, #[case] want: &str) {
    let at = Timestamp::from_second(LAST_SECOND.saturating_add(later)).unwrap();
    assert_eq!(layout().day_key("web", at), want);
}

#[rstest]
#[case::plain("web", "p:v1:{web}:last")]
#[case::no_name("", "p:v1:{%}:last")]
fn last_key(#[case] flag_set: &str, #[case] want: &str) {
    assert_eq!(layout().last_key(flag_set), want);
}

#[rstest]
#[case::plain("web", "one", "p:v1:{web}:m:one")]
#[case::no_instance("web", "", "p:v1:{web}:m:")]
fn marker_key(#[case] flag_set: &str, #[case] instance: &str, #[case] want: &str) {
    assert_eq!(layout().marker_key(flag_set, instance), want);
}

#[rstest]
#[case::default("", "semaphore:usage:v1:retention")]
#[case::with_a_colon("a:b", "a:b:v1:retention")]
fn retention_key(#[case] prefix: &str, #[case] want: &str) {
    assert_eq!(Layout::new(prefix).unwrap().retention_key(), want);
}
