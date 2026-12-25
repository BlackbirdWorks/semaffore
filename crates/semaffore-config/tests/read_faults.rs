//! How much `read_faults` tells of one definition and of one flag.

use semaffore_config::{Flags, SegmentsDocument};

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
    struct Case {
        name: &'static str,
        told: Vec<String>,
        last: &'static str,
    }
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
