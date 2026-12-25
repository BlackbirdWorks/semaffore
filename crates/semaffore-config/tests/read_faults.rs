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
            last: "segments[0]: more broken rules are not told",
        },
        Case {
            name: "faults of a flag",
            told: Flags::read_faults(&bad_steps),
            last: "f: more faults are not told",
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
