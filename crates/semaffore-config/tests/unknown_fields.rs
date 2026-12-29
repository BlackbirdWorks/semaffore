//! The keys no document knows are listed with their path, never their value. The rows are what the Go relay logged for
//! the same files (`unknown fields in flag files and segments files`).

use rstest::rstest;
use semaffore_config::{Flags, SegmentsDocument};

fn flag(extra: &str) -> String {
    format!("f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n{extra}")
}

fn owned(paths: &[&str]) -> Vec<String> {
    paths.iter().map(|path| (*path).to_owned()).collect()
}

#[rstest]
#[case::a_flag_a_default_rule_and_two_rules(
    "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, bogusDefault: 1}\n  bogusFlag: 1\n  targeting:\n    - {name: r, query: 'a eq 1', variation: a, bogusRule: 2}\n    - {name: r2, query: 'a eq 2', variation: a, zz: 1, aa: 2}\n  metadata: {free: 1}\n".to_owned(),
    (
        5,
        owned(&[
            "f.<name on line 4 column 3>",
            "f.defaultRule.<name on line 3 column 31>",
            "f.targeting[0].<name on line 6 column 48>",
            "f.targeting[1].<name on line 7 column 56>",
            "f.targeting[1].<name on line 7 column 49>",
        ]),
    )
)]
#[case::no_unknown_key(flag(""), (0, Vec::new()))]
#[case::the_first_ten_in_the_order_of_the_names_not_of_the_file(
    flag(&(0..14).rev().fold(String::new(), |text, n| format!("{text}  x{n:02}: 1\n"))),
    (14, (0..10).map(|n| format!("f.<name on line {} column 3>", 17_usize.saturating_sub(n))).collect())
)]
#[case::a_long_path_is_cut_at_128_bytes(
    format!("{}: {{variations: {{a: 1}}, defaultRule: {{variation: a}}, z: 1}}\n", "n".repeat(200)),
    (1, vec!["n".repeat(128)])
)]
// semaphore tells both names; here an unknown key is told by its line
#[case::a_long_key_is_told_by_its_place(
    flag(&format!("  {}: 1\n", "n".repeat(200))),
    (1, vec!["f.<name on line 4 column 3>".to_owned()])
)]
#[case::a_long_path_is_cut_at_a_character_boundary_and_nothing_follows_it(
    format!("? {}\n: {{variations: {{a: 1}}, defaultRule: {{variation: a}}, z: 1}}\n", "\u{e9}".repeat(100)),
    (1, vec!["\u{e9}".repeat(64)])
)]
#[case::a_control_character_is_told_by_its_place(
    flag("  \"a\\tb\": 1\n"),
    (1, vec!["f.<name on line 4 column 3>".to_owned()])
)]
fn flag_files_list_unknown_keys_in_the_order_of_semaphore(
    #[case] input: String,
    #[case] want: (usize, Vec<String>),
) {
    let (_, got) = Flags::from_yaml_noting(&input).unwrap();
    assert_eq!((got.count(), got.paths()), (want.0, want.1.as_slice()));
}

#[rstest]
#[case::segments_files_list_unknown_keys(
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: one, members: [a], onEror: member}\n  - {name: two, members: [b]}\nextra: 1\n",
    2,
    &["<name on line 6 column 1>", "segments[0].<name on line 4 column 31>"]
)]
#[case::a_merge_key_of_a_segments_file_brings_its_unknown_keys(
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - <<: {qq: 1}\n    name: beta\n    members: [u]\n",
    1,
    &["segments[0].<name on line 4 column 10>"]
)]
#[case::a_json_text_has_no_lines(
    r#"{"apiVersion":"semaphore/v1","kind":"Segments","segments":[],"a":1,"b":2}"#,
    2,
    &["<name not shown>", "<name not shown>"]
)]
fn segments_file_unknown_keys(#[case] yaml: &str, #[case] count: usize, #[case] paths: &[&str]) {
    let (_, got) = SegmentsDocument::from_yaml_noting(yaml).unwrap();
    assert_eq!(got.count(), count);
    assert_eq!(got.paths(), paths);
}

/// The mark in front of a later line is read as `yaml.v3` reads it, and one inside a value stays the mark it was.
#[test]
fn a_byte_order_mark_inside_a_value_of_a_segments_file_is_kept() {
    let yaml = concat!(
        "apiVersion: semaphore/v1\nkind: Segments\n",
        "\u{feff}unused: ignored\n",
        "segments: [{name: a, members: [\"x\n\u{feff}y\"]}]\n",
    );
    let (got, unknown) = SegmentsDocument::from_yaml_noting(yaml).unwrap();
    let members: Vec<_> = got.segments.iter().map(|s| s.members.clone()).collect();
    assert_eq!(members, [Some(vec!["x \u{feff}y".to_owned()])]);
    assert_eq!(unknown.paths(), ["<name on line 3 column 1>"]);
}
