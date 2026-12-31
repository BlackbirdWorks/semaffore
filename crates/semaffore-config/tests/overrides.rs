//! A value given from outside the bootstrap file keeps where it came from.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::Given;

// used by the library of this package
use jiff as _;
use proptest as _;
use semaffore_testhelpers as _;
use serde as _;
use serde_json as _;
use thiserror as _;
use url as _;
use yaml_serde as _;

#[rstest]
#[case::a_value_and_its_source("debug", "SEMAPHORE_LOG_LEVEL")]
#[case::an_empty_value("", "--log-level")]
#[case::spaces_are_kept(" info ", "--log-level")]
#[case::no_source("info", "")]
#[case::letters_past_ascii("d\u{e9}bug", "SEMAPHORE_LOG_LEVEL")]
fn new(#[case] value: &str, #[case] source: &str) {
    let given = Given::new(value, source.to_owned());
    assert_eq!(
        (given.value.as_str(), given.source.as_str()),
        (value, source)
    );
}
