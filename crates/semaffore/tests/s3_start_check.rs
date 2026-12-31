//! Which S3 connections have a start-up check, and how its line names them (semaphore `oneCheckForEachUse`).
#![cfg(test)]

use rstest::rstest;
use semaffore::wire::from_bootstrap;
use semaffore_config::{Bootstrap, Overrides};

#[rstest]
#[case::a_connection_that_flags_are_read_from(
    "",
    &[("one", "s3", "s3://bucket-one (eu-west-1)")]
)]
#[case::a_connection_nothing_reads(
    "  two: {type: s3, region: eu-west-1, bucket: bucket-two}\n",
    &[("one", "s3", "s3://bucket-one (eu-west-1)")]
)]
#[tokio::test]
async fn checks(#[case] more: &str, #[case] want: &[(&str, &str, &str)]) {
    let yaml = format!(
        "version: 2\nconnections:\n  one: {{type: s3, region: eu-west-1, bucket: bucket-one, startup: skip}}\n{more}\
         flagSets:\n  sources:\n    - {{connection: one, prefix: sets/}}\n"
    );
    let bootstrap = Bootstrap::from_yaml_with(&yaml, &Overrides::default()).unwrap();
    let parts = from_bootstrap(&bootstrap, &|_| None, None).await.unwrap();
    let checked: Vec<(String, &str, String)> = parts
        .checks
        .iter()
        .map(|(name, store)| {
            let target = store.target();
            (name.clone(), target.kind, target.endpoint)
        })
        .collect();
    let want: Vec<(String, &str, String)> = want
        .iter()
        .map(|(name, kind, endpoint)| ((*name).to_owned(), *kind, (*endpoint).to_owned()))
        .collect();
    assert_eq!(checked, want);
}
