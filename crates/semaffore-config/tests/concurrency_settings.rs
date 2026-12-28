//! `segments.resolver.default.concurrency`, a sub-object that semaphore does not have.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};

fn document(default: &str) -> String {
    format!(
        "version: 2\nconnections:\n  control: {{type: file, path: flags}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: a/}}\nsegments:\n  resolver:\n    default: {default}\n"
    )
}

const BELOW: &str =
    "segments.resolver.default.concurrency.limit: invalid value: expected at least 0";

#[rstest]
#[case::no_keys("{}", Ok(None))]
#[case::an_empty_object("{concurrency: {}}", Ok(None))]
#[case::a_limit_of_zero("{concurrency: {limit: 0}}", Ok(Some(0)))]
#[case::a_limit("{concurrency: {limit: 64}}", Ok(Some(64)))]
#[case::a_negative_limit("{concurrency: {limit: -1}}", Err(BELOW))]
#[case::an_unknown_key("{concurrency: {max: 1}}", Err("unknown field `<name on line "))]
fn the_concurrency_sub_object_is_read(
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
