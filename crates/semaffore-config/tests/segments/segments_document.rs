//! The reader of a segments document and the members of a definition.

use rstest::rstest;
use semaffore_config::{ConfigError, SegmentsDocument, gojson};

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

#[rstest]
#[case::a_file_that_loads("apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n", 0)]
#[case::each_definition_on_its_own(
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: B, members: [u]}\n  - {name: b}\n",
    2
)]
#[case::the_first_value_of_another_kind_alone(
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: B, members: 2}\n  - {name: b}\n",
    1
)]
#[case::a_text_that_does_not_read("segments: [\n", 1)]
fn read_faults(#[case] text: &str, #[case] want: usize) {
    let faults = SegmentsDocument::read_faults(text);
    assert_eq!(faults.len(), want, "{faults:?}");
}

/// The place in the list and the line of each definition of a file that reads.
#[rstest]
#[case::a_broken_rule_is_read("segments:\n  - {name: B, connection: main}\n  - ~\n", &[(0, Some(2))])]
#[case::a_definition_of_a_block("segments:\n  - {name: b}\n", &[(0, Some(2))])]
#[case::no_list("segments: 1\n", &[])]
#[case::a_text_that_does_not_read("segments: [\n", &[])]
fn sound_definitions(#[case] text: &str, #[case] want: &[(usize, Option<usize>)]) {
    let got: Vec<(usize, Option<usize>)> = SegmentsDocument::sound_definitions(text)
        .into_iter()
        .map(|(at, line, _)| (at, line))
        .collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::beside_a_broken_rule("segments:\n  - {name: B, members: [u], extra: 1}\n", 1)]
#[case::beside_a_value_of_another_kind("segments:\n  - {name: b, members: 2, extra: 1}\n", 0)]
#[case::none("segments: []\n", 0)]
#[case::a_text_that_does_not_read("segments: [\n", 0)]
fn unknown_of(#[case] text: &str, #[case] want: usize) {
    assert_eq!(SegmentsDocument::unknown_of(text).count(), want);
}

#[rstest]
#[case::segments_files_list_unknown_keys(
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: one, members: [a], onEror: member}\n  - {name: two, members: [b]}\nextra: 1\n",
    2,
    &["segments[0].<name not shown>", "<name not shown>"]
)]
#[case::a_merge_key_of_a_segments_file_brings_its_unknown_keys(
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - <<: {qq: 1}\n    name: beta\n    members: [u]\n",
    1,
    &["segments[0].<name not shown>"]
)]
#[case::a_json_text(
    r#"{"apiVersion":"semaphore/v1","kind":"Segments","segments":[],"a":1,"b":2}"#,
    2,
    &["<name not shown>", "<name not shown>"]
)]
fn from_yaml_noting_segments_file_unknown_keys(
    #[case] yaml: &str,
    #[case] count: usize,
    #[case] paths: &[&str],
) {
    let (_, got) = SegmentsDocument::from_yaml_noting(yaml).unwrap();
    assert_eq!(got.count(), count);
    assert_eq!(got.paths(), paths);
}

fn read_breaker(segment: &str) -> Option<ConfigError> {
    let text = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, {segment}}}\n"
    );
    SegmentsDocument::from_yaml_noting(&text).err()
}

/// The variant of a refusal and where it says the fault is: the field path, or the line of a value that does not
/// read, whose text is never told.
fn refusal(error: ConfigError) -> (&'static str, String) {
    match error {
        ConfigError::Invalid { path, .. } => ("invalid", path),
        ConfigError::Yaml(error) => (
            "yaml",
            error
                .location()
                .map_or_else(String::new, |at| at.line().to_string()),
        ),
        other => ("other", other.to_string()),
    }
}

const LOOKUP: &str = "connection: c, mode: lookup";
const UNREAD: Option<(&str, &str)> = Some(("yaml", "4"));
const FAILURES: Option<(&str, &str)> = Some(("invalid", "segments[0].breaker.failures"));
const BREAKER: Option<(&str, &str)> = Some(("invalid", "segments[0].breaker"));

#[rstest]
#[case::every_key(LOOKUP, "{enabled: false, failures: 3, cooldown: 2s}", None)]
#[case::an_empty_block(LOOKUP, "{}", None)]
#[case::null(LOOKUP, "null", None)]
#[case::an_unknown_key(LOOKUP, "{failure: 3}", UNREAD)]
#[case::no_failures(LOOKUP, "{failures: 0}", FAILURES)]
// zero is refused, as in `segments.resolver.default.breaker`: it does not stand for the default
#[case::a_cooldown_of_zero(LOOKUP, "{cooldown: 0s}", UNREAD)]
#[case::a_cooldown_that_is_no_duration(LOOKUP, "{cooldown: soon}", UNREAD)]
#[case::not_a_block(LOOKUP, "false", UNREAD)]
#[case::a_segment_with_no_mode("connection: c", "{failures: 3}", BREAKER)]
#[case::a_segment_of_members("members: [u]", "{failures: 3}", BREAKER)]
fn from_yaml_noting_a_segment_breaker_block_is_read_strictly(
    #[case] head: &str,
    #[case] block: &str,
    #[case] want: Option<(&str, &str)>,
) {
    let got = read_breaker(&format!("{head}, breaker: {block}")).map(refusal);
    let got = got.as_ref().map(|(variant, at)| (*variant, at.as_str()));
    assert_eq!(got, want);
}

// semaphore has no such key: the JSON of a definition, whose hash is its identity on both relays, leaves it out
#[rstest]
fn from_yaml_noting_a_breaker_block_is_no_part_of_the_identity_of_a_definition() {
    let json = |block: &str| {
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, connection: c, mode: lookup{block}}}\n"
        );
        let (document, _) = SegmentsDocument::from_yaml_noting(&text).unwrap();
        gojson::to_vec(&document.segments[0]).unwrap()
    };
    assert_eq!(json(", breaker: {enabled: false}"), json(""));
}

/// A definition that lists one member thirty times.
fn duplicates() -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: a, members: [{}]}}\n",
        vec!["u"; 30].join(", ")
    )
}

/// Twenty lines and the count of the rest, for one entry and for a file.
#[rstest]
#[case::broken_rules_of_a_definition(SegmentsDocument::read_faults(&duplicates()), "segments[0]: 9 more broken rules are not told")]
#[case::a_segments_file(
    SegmentsDocument::read_faults(&format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{}",
        "  - {name: B, members: [u]}\n".repeat(22),
    )),
    "2 more faults are not told"
)]
fn read_faults_are_bounded_and_say_so(#[case] told: Vec<String>, #[case] last: &str) {
    assert_eq!(told.len(), 21, "{told:?}");
    assert_eq!(told.last().map(String::as_str), Some(last));
}
