//! The metadata of a flag and of a step is told in the order of its names, however it is written.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{Metadata, gojson};

/// The metadata of a flag, and that of its scheduled step, both written as `block`.
fn read(block: &str) -> (Metadata, Metadata) {
    let text = format!(
        "f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  metadata: {block}\n  scheduledRollout:\n    - {{date: 2030-01-01T00:00:00Z, metadata: {block}}}\n"
    );
    let flag = semaffore_testhelpers::flags(&text)
        .unwrap()
        .0
        .remove("f")
        .unwrap();
    let step = flag.scheduled_rollout.into_iter().flatten().next().unwrap();
    (flag.metadata.unwrap(), step.metadata.unwrap())
}

#[rstest]
#[case::empty("{}", "{}", &[])]
#[case::one("{team: core}", r#"{"team":"core"}"#, &["team"])]
#[case::out_of_order(
    "{team: core, owner: growth, since: 2}",
    r#"{"owner":"growth","since":2,"team":"core"}"#,
    &["owner", "since", "team"]
)]
#[case::mixed_case_by_bytes(
    "{b: 1, A: 2, a: 3, B: 4}",
    r#"{"A":2,"B":4,"a":3,"b":1}"#,
    &["A", "B", "a", "b"]
)]
#[case::values_that_hold_values(
    "{z: [2, 1], a: {d: 1, c: true}}",
    r#"{"a":{"c":true,"d":1},"z":[2,1]}"#,
    &["a", "z"]
)]
fn metadata_in_the_order_of_the_names(
    #[case] block: &str,
    #[case] written: &str,
    #[case] names: &[&str],
) {
    let (flag, step) = read(block);

    for held in [flag, step] {
        assert_eq!(gojson::to_vec(&held).unwrap(), written.as_bytes());
        let told: Vec<&str> = held.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(told, names);
        assert!(held.values().eq(held.iter().map(|(_, value)| value)));
        assert_eq!(held.iter().next().is_none(), names.is_empty());
    }
}
