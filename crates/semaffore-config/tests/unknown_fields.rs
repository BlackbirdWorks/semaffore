//! The keys no document knows are listed with their path, never their value, and the key itself only when it is a typo
//! of a field. Order, count and caps are what the Go relay logged for the same files (`unknown fields in flag files and segments files`).

use semaffore_config::{Flags, SegmentsDocument};

#[test]
fn flag_files_list_unknown_keys_in_the_order_of_semaphore() {
    struct Case {
        name: &'static str,
        input: String,
        want: (usize, Vec<String>),
    }
    let flag = |extra: &str| {
        format!("f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n{extra}")
    };
    let owned = |paths: &[&str]| paths.iter().map(|path| (*path).to_owned()).collect();
    let long = "n".repeat(200);
    let wide = "\u{e9}".repeat(100);
    let cases = [
        Case {
            name: "a flag, a default rule and two rules",
            input: "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, bogusDefault: 1}\n  bogusFlag: 1\n  targeting:\n    - {name: r, query: 'a eq 1', variation: a, bogusRule: 2}\n    - {name: r2, query: 'a eq 2', variation: a, zz: 1, aa: 2}\n  metadata: {free: 1}\n".to_owned(),
            want: (
                5,
                owned(&[
                    "f.(name not shown)",
                    "f.defaultRule.(name not shown)",
                    "f.targeting[0].(name not shown)",
                    "f.targeting[1].(name not shown)",
                    "f.targeting[1].(name not shown)",
                ]),
            ),
        },
        Case {
            name: "no unknown key",
            input: flag(""),
            want: (0, Vec::new()),
        },
        Case {
            name: "the first ten in the order of the names, not of the file",
            input: flag(&(0..14).rev().fold(String::new(), |text, n| format!("{text}  x{n:02}: 1\n"))),
            want: (14, vec!["f.(name not shown)".to_owned(); 10]),
        },
        Case {
            name: "a long path is cut at 128 bytes",
            input: format!("{long}: {{variations: {{a: 1}}, defaultRule: {{variation: a}}, z: 1}}\n"),
            want: (1, vec!["n".repeat(128)]),
        },
        Case {
            name: "a long path is cut at a character boundary and nothing follows it",
            input: format!("? {wide}\n: {{variations: {{a: 1}}, defaultRule: {{variation: a}}, z: 1}}\n"),
            want: (1, vec!["\u{e9}".repeat(64)]),
        },
        Case {
            name: "a control character is a space",
            input: "\"a\\tb\": {variations: {a: 1}, defaultRule: {variation: a}, z: 1}\n".to_owned(),
            want: (1, vec!["a b.(name not shown)".to_owned()]),
        },
    ];
    for case in cases {
        let (_, got) = Flags::from_yaml_noting(&case.input).unwrap();
        assert_eq!(
            (got.count(), got.paths()),
            (case.want.0, case.want.1.as_slice()),
            "{}",
            case.name
        );
    }
}

#[test]
fn segments_files_list_unknown_keys() {
    let yaml = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: one, members: [a], onEror: member}\n  - {name: two, members: [b]}\nextra: 1\n";
    let (_, got) = SegmentsDocument::from_yaml_noting(yaml).unwrap();
    assert_eq!(got.count(), 2);
    assert_eq!(
        got.paths(),
        [
            "(name not shown)",
            "segments[0].onEror (did you mean `onError`?)"
        ]
    );
}

#[test]
fn a_merge_key_of_a_segments_file_brings_its_unknown_keys() {
    let yaml = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - <<: {qq: 1}\n    name: beta\n    members: [u]\n";
    let (_, got) = SegmentsDocument::from_yaml_noting(yaml).unwrap();
    assert_eq!(got.count(), 1);
    assert_eq!(got.paths(), ["segments[0].(name not shown)"]);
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
    assert_eq!(unknown.paths(), ["(name not shown)"]);
}
