//! How much `read_faults` tells of one definition and of one flag.

use semaffore_config::{Bootstrap, Flags, SegmentsDocument};

struct Case {
    name: &'static str,
    told: Vec<String>,
    last: &'static str,
}

#[test]
fn read_faults_of_one_entry_are_bounded_and_say_so() {
    let duplicates = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: a, members: [{}]}}\n",
        vec!["u"; 30].join(", ")
    );
    let bad_steps = format!(
        "f:\n  targeting: [{}]\n",
        vec!["{disable: 7}"; 30].join(", ")
    );
    let cases = [
        Case {
            name: "broken rules of a definition",
            told: SegmentsDocument::read_faults(&duplicates),
            last: "segments[0]: 9 more broken rules are not told",
        },
        Case {
            name: "faults of a flag",
            told: Flags::read_faults(&bad_steps),
            last: "f: 10 more faults are not told",
        },
    ];
    for case in cases {
        assert_eq!(case.told.len(), 21, "{}", case.name);
        assert_eq!(
            case.told.last().map(String::as_str),
            Some(case.last),
            "{}",
            case.name
        );
    }
}

#[test]
fn the_repeated_keys_of_a_file_are_cut_at_twenty() {
    let text = "version: 2\n".repeat(31);
    let faults = Bootstrap::read_faults(&text);
    let mut want: Vec<String> = (2..22)
        .map(|line| format!("version: the key is written twice at line {line}"))
        .collect();
    want.push("more faults are not told".to_owned());
    assert_eq!(faults, want);
}

/// A value that does not decode hides only the rules that depend on it, not every rule of the mapping it is in.
#[test]
fn a_refused_value_hides_only_the_rules_that_depend_on_it() {
    struct Case {
        definition: &'static str,
        told: &'static str,
        hidden: &'static str,
    }
    let cases = [
        Case {
            definition: "{name: a, connection: m, mode: lookup, lru: {maxEntries: 0, shards: []}}",
            told: "segments[0].lru.maxEntries: must be at least 1",
            hidden: "segments[0].lru:",
        },
        Case {
            definition: "{name: a, connection: m, mode: [bad], lru: {maxEntries: 0}}",
            told: "segments[0].lru.maxEntries: must be at least 1",
            hidden: "applies to lookup mode only",
        },
        Case {
            definition: "{name: a, connection: m, version: {interval: 5s, key: [bad]}}",
            told: "segments[0].version.key:",
            hidden: "needs a key",
        },
        Case {
            definition: "{name: a, connection: m, version: {value: v, key: k, interval: []}}",
            told: "value and key are mutually exclusive",
            hidden: "not a duration",
        },
    ];
    for case in cases {
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {}\n",
            case.definition
        );
        let faults = SegmentsDocument::read_faults(&text).join("\n");
        assert!(faults.contains(case.told), "{}: {faults}", case.definition);
        assert!(
            !faults.contains(case.hidden),
            "{}: {faults}",
            case.definition
        );
    }
}

/// A key written twice inside a value that no reader decodes refuses nothing, so it is no fault of the file.
#[test]
fn a_repeated_key_inside_an_ignored_value_is_not_told() {
    let ignored = "extra: {x: 1, x: 2}";
    let cases = [
        (
            "segments",
            SegmentsDocument::read_faults(&format!(
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: BAD, members: [a], {ignored}}}\n"
            )),
        ),
        (
            "flags",
            Flags::read_faults(&format!("f:\n  disable: 7\n  {ignored}\n")),
        ),
    ];
    for (name, faults) in cases {
        assert!(!faults.is_empty(), "{name}");
        assert!(
            faults.iter().all(|fault| !fault.contains("written twice")),
            "{name}: {faults:?}"
        );
    }
}
