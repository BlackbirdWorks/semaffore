//! `LookupOutcome::word`.

use rstest::rstest;
use semaffore_core::LookupOutcome;

#[rstest]
#[case::ok(LookupOutcome::Ok, "ok")]
#[case::error(LookupOutcome::Error, "error")]
#[case::timeout(LookupOutcome::Timeout, "timeout")]
fn word(#[case] outcome: LookupOutcome, #[case] want: &str) {
    assert_eq!(outcome.word(), want);
}
