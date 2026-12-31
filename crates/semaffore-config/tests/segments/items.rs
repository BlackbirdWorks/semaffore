//! The reader of a segments document and the members of a definition.

use rstest::rstest;
use semaffore_config::{ConfigError, SegmentsDocument};

const HEADER: &str = "apiVersion: semaphore/v1\nkind: Segments\n";

/// The names of the segments and how many keys are unknown.
fn read(text: &str) -> Option<(Vec<String>, usize)> {
    let (document, unknown) = SegmentsDocument::from_yaml_noting(text).ok()?;
    let names = document
        .segments
        .iter()
        .map(|one| one.name.clone())
        .collect();
    Some((names, unknown.count()))
}

#[rstest]
#[case::no_segment("segments: []", Some((&[][..], 0)))]
#[case::two_segments(
    "segments: [{name: beta, members: [u]}, {name: alpha, members: []}]",
    Some((&["beta", "alpha"][..], 0))
)]
#[case::unknown_keys_are_counted(
    "segments: [{name: beta, members: [u], extra: 1, other: 2}]",
    Some((&["beta"][..], 2))
)]
#[case::no_mapping("[1]", None)]
#[case::segments_that_are_no_list("segments: 1", None)]
fn from_yaml_noting(#[case] body: &str, #[case] want: Option<(&[&str], usize)>) {
    let want = want.map(|(names, unknown)| {
        let names: Vec<String> = names.iter().map(|&name| name.to_owned()).collect();
        (names, unknown)
    });
    assert_eq!(read(&format!("{HEADER}{body}\n")), want);
}

#[rstest]
#[case::without_the_header("segments: []\n")]
#[case::not_yaml("segments: [\n")]
fn from_yaml_noting_refuses(#[case] text: &str) {
    let got = SegmentsDocument::from_yaml_noting(text).map(|_| ());
    assert!(
        matches!(
            got,
            Err(ConfigError::Yaml(_) | ConfigError::Invalid { .. } | ConfigError::Many(_))
        ),
        "{got:?}"
    );
}

#[rstest]
#[case::as_written("members: [v, u]", &["v", "u"])]
#[case::an_empty_list("members: []", &[])]
#[case::none_written("connection: c", &[])]
fn static_members(#[case] setting: &str, #[case] want: &[&str]) {
    let text = format!("{HEADER}segments: [{{name: beta, {setting}}}]\n");
    let members = SegmentsDocument::from_yaml_noting(&text).map(|(document, _)| {
        let members = document.segments[0].static_members();
        members.cloned().collect::<Vec<_>>()
    });
    assert_eq!(
        members.map_err(|error| error.to_string()),
        Ok(want.iter().map(|&m| m.to_owned()).collect())
    );
}
