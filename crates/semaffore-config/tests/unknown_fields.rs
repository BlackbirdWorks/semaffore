//! The keys no document knows are listed with their path, never their value. The rows are what the Go relay logged for
//! the same files (`unknown fields in flag files and segments files`).

use semaffore_config::{Flags, SegmentsDocument};

#[test]
fn flag_files_list_unknown_keys_in_the_order_of_semaphore() {
    struct Case {
        name: &'static str,
        yaml: &'static str,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "a flag, a default rule and two rules",
            yaml: "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, bogusDefault: 1}\n  bogusFlag: 1\n  targeting:\n    - {name: r, query: 'a eq 1', variation: a, bogusRule: 2}\n    - {name: r2, query: 'a eq 2', variation: a, zz: 1, aa: 2}\n  metadata: {free: 1}\n",
            want: &[
                "f.bogusFlag",
                "f.defaultRule.bogusDefault",
                "f.targeting[0].bogusRule",
                "f.targeting[1].aa",
                "f.targeting[1].zz",
            ],
        },
        Case {
            name: "no unknown key",
            yaml: "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            want: &[],
        },
    ];
    for case in cases {
        let (_, got) = Flags::from_yaml_noting(case.yaml).unwrap();
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[test]
fn segments_files_list_unknown_keys() {
    let yaml = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: one, members: [a], onEror: member}\n  - {name: two, members: [b]}\nextra: 1\n";
    let (_, got) = SegmentsDocument::from_yaml_noting(yaml).unwrap();
    assert_eq!(got, ["extra", "segments[0].onEror"]);
}

#[test]
fn a_merge_key_of_a_segments_file_brings_its_unknown_keys() {
    let yaml = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - <<: {qq: 1}\n    name: beta\n    members: [u]\n";
    let (_, got) = SegmentsDocument::from_yaml_noting(yaml).unwrap();
    assert_eq!(got, ["segments[0].qq"]);
}
