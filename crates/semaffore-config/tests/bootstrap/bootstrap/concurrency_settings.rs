//! `segments.resolver.default.concurrency`, a sub-object that semaphore does not have.

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};

fn document(default: &str) -> String {
    include_str!("../../fixtures/concurrency_settings_01.txt").replace("@default@", default)
}

const BELOW: &str =
    "segments.resolver.default.concurrency.limit: invalid value: expected at least 0";

#[rstest]
#[case::no_keys("{}", Ok(None))]
#[case::an_empty_object("{concurrency: {}}", Ok(None))]
#[case::a_limit_of_zero("{concurrency: {limit: 0}}", Ok(Some(0)))]
#[case::a_limit("{concurrency: {limit: 64}}", Ok(Some(64)))]
#[case::a_negative_limit("{concurrency: {limit: -1}}", Err(BELOW))]
#[case::an_unknown_key(
    "{concurrency: {max: 1}}",
    Err("segments.resolver.default.concurrency: unknown key 1 of 1")
)]
fn from_yaml_with_the_concurrency_sub_object_is_read(
    #[case] default: &str,
    #[case] want: Result<Option<i64>, &str>,
) {
    let loaded = Bootstrap::from_yaml_with(&document(default), &Overrides::default());
    match want {
        Ok(want) => {
            let limit = loaded
                .unwrap()
                .segments
                .and_then(|s| s.resolver)
                .and_then(|r| r.default)
                .and_then(|d| d.concurrency)
                .and_then(|c| c.limit);
            assert_eq!(limit, want);
        }
        Err(want) => {
            let told = loaded.err().map_or_else(String::new, |err| err.to_string());
            assert!(told.contains(want), "{told}");
        }
    }
}
