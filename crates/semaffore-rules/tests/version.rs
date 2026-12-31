//! `Version`: one table for each public method.

#![cfg(test)]

use std::cmp::Ordering;

use rstest::rstest;
use semaffore_rules::version::Version;

#[rstest]
#[case::plain("1.2.3", true)]
#[case::pre_release_and_build("1.2.3-rc.1+b5", true)]
#[case::two_parts("1.2", false)]
#[case::a_leading_v("v1.2.3", false)]
#[case::empty("", false)]
fn parse(#[case] text: &str, #[case] want: bool) {
    assert_eq!(Version::parse(text).is_some(), want);
}

#[rstest]
#[case::equal("1.2.3", "1.2.3", Ordering::Equal)]
#[case::build_is_not_compared("1.2.3+a", "1.2.3+b", Ordering::Equal)]
#[case::numbers_not_texts("1.10.0", "1.9.0", Ordering::Greater)]
#[case::a_pre_release_is_first("1.0.0-rc.1", "1.0.0", Ordering::Less)]
fn compare(#[case] left: &str, #[case] right: &str, #[case] want: Ordering) {
    let parsed = |text| Version::parse(text).unwrap();
    assert_eq!(parsed(left).compare(&parsed(right)), want);
}
