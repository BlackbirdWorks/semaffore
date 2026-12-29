//! What a pass tells of the files it cannot use, and when it tells it again.

use std::sync::Arc;

use super::NOT_FAILING;
use crate::capture;
use rstest::rstest;

use super::steps::Obs::{Lines, Logged, Told};
use super::steps::Step::{Delete, Pass, Refuse, See};
use super::steps::{Obs, Start, Step, put, recovered, run};
use super::{BROKEN, BROKEN_OTHER, RULED, SEGMENTS_SET, SET, VALID_AGAIN, flag_file};
use super::{Mem, STATIC_SEGMENTS, members, rig_over};

/// The lines of the three kinds at the end of a row of `a_pass_tells_of_a_bad_file`.
fn lines(told: usize, not_failing: usize, valid_again: usize) -> Step {
    See(vec![
        Told(told),
        recovered(not_failing),
        Lines(VALID_AGAIN, valid_again),
    ])
}

/// Each edit is followed by one pass, after a good start that tells nothing.
fn polls(edits: Vec<Step>, want: Step) -> Vec<Step> {
    let mut steps = vec![Pass, See(vec![Told(0)])];
    for edit in edits {
        steps.extend([edit, Pass]);
    }
    steps.push(want);
    steps
}

/// `TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete`, `TestLogs_ABadFlagSetFileIsToldOnceAfterItSettles` (invalid
/// content and a missing file wait for a second complete pass), `problemKey` (a changed reason is told again) and
/// `noteSetsValidAgain` / `noteRecoveredFiles` (one line when a problem ends).
#[rstest]
#[case::broken_stays_broken_over_three_polls(polls(
    vec![put("f.yaml", BROKEN), put("f.yaml", BROKEN), put("f.yaml", BROKEN)],
    lines(1, 0, 0),
))]
#[case::broken_for_one_pass_only_is_never_told(polls(
    vec![put("f.yaml", BROKEN), put("f.yaml", flag_file(1))],
    lines(0, 0, 0),
))]
#[case::broken_fixed_broken_again_is_told_again(polls(
    vec![
        put("f.yaml", BROKEN),
        put("f.yaml", BROKEN),
        put("f.yaml", flag_file(1)),
        put("f.yaml", BROKEN),
        put("f.yaml", BROKEN),
    ],
    lines(2, 1, 0),
))]
// the recovery line is semaphore's noteRecoveredFiles: the old key ends while the new one settles
#[case::another_reason_of_the_same_kind_is_told_again(polls(
    vec![
        put("f.yaml", BROKEN),
        put("f.yaml", BROKEN),
        put("f.yaml", BROKEN_OTHER),
        put("f.yaml", BROKEN_OTHER),
    ],
    lines(2, 1, 0),
))]
#[case::a_listing_the_limit_stopped_judges_nobody(vec![
    Pass,
    See(vec![Told(0)]),
    Refuse(true), Pass,
    put("f.yaml", BROKEN), Pass,
    Refuse(true), Pass,
    // no line before the read is complete
    See(vec![Told(0)]),
    Refuse(false), Pass,
    Refuse(false), Pass,
    lines(1, 0, 0),
])]
#[case::a_problem_that_stays_is_not_told_again_after_a_partial_pass(polls(
    vec![put("f.yaml", BROKEN), put("f.yaml", BROKEN), Refuse(true), Refuse(false)],
    lines(1, 0, 0),
))]
// the recovery line is the same quirk
#[case::missing_then_invalid_is_a_new_problem(polls(
    vec![Delete("f.yaml"), Delete("f.yaml"), put("f.yaml", BROKEN), put("f.yaml", BROKEN)],
    lines(2, 1, 0),
))]
#[case::a_missing_file_that_comes_back_is_one_recovery(polls(
    vec![Delete("f.yaml"), Delete("f.yaml"), put("f.yaml", flag_file(1))],
    lines(1, 1, 0),
))]
#[case::an_invalid_flag_set_file_is_told_once_and_reported_valid_again(polls(
    vec![put("sets/s.yaml", "not: [a set"), put("sets/s.yaml", "not: [a set"), put("sets/s.yaml", SET)],
    lines(1, 0, 1),
))]
#[tokio::test]
async fn a_pass_tells_of_a_bad_file(#[case] steps: Vec<Step>) {
    let files = vec![("sets/s.yaml", SET.to_owned()), ("f.yaml", flag_file(1))];
    run(Start::Plain, files, steps).await;
}

const NOT_SERVED: &str = "the flag set is not served until the file is fixed";

fn set(keys: &str, files: &[&str]) -> String {
    let flags = files
        .iter()
        .fold(String::new(), |all, f| all + "  - key: " + f + "\n");
    format!("name: s\napiKeys: [{keys}]\nflags:\n{flags}")
}

fn bad_set(bad: &str) -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", set("k1", &["bad.yaml"])),
        ("bad.yaml", bad.to_owned()),
    ]
}

fn keys_set(keys: &str) -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", set(keys, &["f.yaml"])),
        ("f.yaml", flag_file(1)),
    ]
}

const BAD: &str = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n";

fn four_bad() -> String {
    ["b1", "b2", "b3", "b4"]
        .map(|flag| {
            format!("{flag}:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n")
        })
        .concat()
}

fn good_and_bad() -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", set("k1", &["bad.yaml", "good.yaml"])),
        ("bad.yaml", BAD.to_owned()),
        ("good.yaml", flag_file(1).replace("f:", "g:")),
    ]
}

/// The reasons and the wording of the warning for a refused file, as the Go relay logs them (run on Go: the reason with
/// the kind and the `flags <place>:` prefix, the key errors, a set whose only flag file is refused is not served).
#[rstest]
#[case::the_only_flag_file_is_refused_and_the_reason_names_kind_and_place(
    bad_set(BAD),
    &[
        "flags mem/bad.yaml: the object is not valid: 1 problems, first problem: undeclared-variation, in flags \"f\"",
        NOT_SERVED,
    ],
)]
#[case::four_flags_are_named_three_and_one_more(
    bad_set(&four_bad()),
    &["the object is not valid: 4 problems, first problem: undeclared-variation, in flags \"b1\", \"b2\", \"b3\" and 1 more"],
)]
#[case::a_query_that_does_not_parse_is_a_flag_check_failure(
    bad_set("f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n  targeting:\n    - query: \"(((\"\n      variation: a\n"),
    &["the object is not valid: 1 flags do not pass the flag check: \"f\""],
)]
#[case::one_of_two_flag_files_is_refused_and_the_other_is_served(
    good_and_bad(),
    &["the file is not served until it is fixed, the other files of the flag set are served"],
)]
#[case::a_bad_date_is_told_with_its_path_the_expected_form_and_the_line(
    bad_set("f:\n  variations:\n    a: 1\n    b: 2\n  defaultRule:\n    variation: a\n  scheduledRollout:\n    - date: notadate\n"),
    &["the object is not a valid document: f.scheduledRollout[0].date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 8"],
)]
#[case::a_date_as_a_variation_value_names_the_flag(
    bad_set("f:\n  variations:\n    a: 2001-01-01\n  defaultRule:\n    variation: a\n"),
    &["the object is not valid: 1 problems, first problem: invalid-value, in flags \"f\""],
)]
#[case::a_repeated_key(
    keys_set("k1, k1"),
    &["flag set: flagspec: invalid document: documents[0].flagSets[0].apiKeys[1]: duplicate of documents[0].flagSets[0].apiKeys[0]"],
)]
#[case::an_empty_key(keys_set("k1, \"\""), &["apiKeys must not contain an empty key"])]
#[tokio::test]
async fn a_pass_tells_the_words_of_the_go_relay(
    #[case] files: Vec<(&'static str, String)>,
    #[case] want: &[&'static str],
) {
    let logged = want.iter().map(|text| Logged(text, true)).collect();
    run(Start::Plain, files, vec![Pass, Pass, See(logged)]).await;
}

const UNDEFINED: &str = "the rule uses a segment that is not defined";
const REJECTED: &str = "dynamic segment definitions rejected";

fn nowhere(name: &str) -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: {name}\n    connection: nowhere\n"
    )
}

fn ruled_files(segments: String) -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", SEGMENTS_SET.to_owned()),
        ("f.yaml", RULED.to_owned()),
        ("segs.yaml", segments),
    ]
}

fn without_beta() -> String {
    members("alice").replace("name: beta", "name: gamma")
}

fn other_connection() -> String {
    "name: s\napiKeys: [reload-key]\nflags:\n  - {connection: other, key: f.yaml}\n".to_owned()
}

const CANNOT_USE: &str = "a flag set needs a connection of a type this relay cannot use";

/// What was told of a flag set is kept for its last build alone: a problem that was fixed, or left with its set, is
/// told again when it comes back. The Go relay builds only what it serves: a refused build says nothing of its rules
/// and definitions.
#[rstest]
#[case::rejected_definitions_of_a_flag_set_that_came_back(
    Start::Segments,
    ruled_files(nowhere("beta")),
    vec![
        Pass, Pass,
        See(vec![Lines(REJECTED, 1)]),
        Delete("sets/s.yaml"), Pass,
        put("sets/s.yaml", SEGMENTS_SET), Pass,
        See(vec![Lines(REJECTED, 2)]),
    ],
)]
#[case::a_refused_build_warns_of_no_rule_and_no_definition(
    Start::Segments,
    vec![
        ("sets/s.yaml", format!("{SEGMENTS_SET}  - key: gone.yaml\n")),
        ("f.yaml", RULED.to_owned()),
        ("segs.yaml", nowhere("gamma")),
    ],
    vec![
        Pass,
        See(vec![Lines(UNDEFINED, 0), Lines(REJECTED, 0)]),
        put("sets/s.yaml", SEGMENTS_SET), Pass,
        See(vec![Lines(UNDEFINED, 1), Lines(REJECTED, 1)]),
        put("f.yaml", RULED), Pass,
        See(vec![Lines(UNDEFINED, 1), Lines(REJECTED, 1)]),
    ],
)]
#[case::an_undefined_segment_that_comes_back(
    Start::Segments,
    ruled_files(without_beta()),
    vec![
        put("segs.yaml", without_beta()), Pass,
        See(vec![Lines(UNDEFINED, 1)]),
        put("segs.yaml", without_beta()), Pass,
        See(vec![Lines(UNDEFINED, 1)]),
        put("segs.yaml", members("alice")), Pass,
        See(vec![Lines(UNDEFINED, 1)]),
        put("segs.yaml", without_beta()), Pass,
        See(vec![Lines(UNDEFINED, 2)]),
        Delete("sets/s.yaml"), Pass,
        put("sets/s.yaml", SEGMENTS_SET), Pass,
        See(vec![Lines(UNDEFINED, 3)]),
    ],
)]
#[case::an_unusable_connection_of_a_flag_set_that_came_back(
    Start::Unusable,
    vec![("sets/s.yaml", other_connection())],
    vec![
        Pass, Pass,
        See(vec![Lines(CANNOT_USE, 1)]),
        Delete("sets/s.yaml"), Pass,
        put("sets/s.yaml", other_connection()), Pass,
        See(vec![Lines(CANNOT_USE, 2)]),
    ],
)]
#[tokio::test]
async fn a_pass_warns_again_for_what_came_back(
    #[case] start: Start,
    #[case] files: Vec<(&'static str, String)>,
    #[case] steps: Vec<Step>,
) {
    run(start, files, steps).await;
}

const DENIED_WARNING: &str = "may not read the metadata";
const DYNAMIC_SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: sa, connection: c, mode: snapshot}\n";

fn denied_once() -> Step {
    See(vec![Lines(DENIED_WARNING, 1), Obs::MetaCalls(1)])
}

/// The state of a denied metadata read belongs to the connection, not to the segments that follow it (semaphore keeps
/// it on the provider, which outlives a reload, `valkeysegment.disableMeta`): a pass neither warns again nor reads
/// again before the one minute is up.
#[rstest]
#[case::a_reload_that_rebuilds_the_segments(vec![
    Pass,
    denied_once(),
    put("segs.yaml", format!("{DYNAMIC_SEGMENTS}  - {{name: other, members: [alice]}}\n")),
    Pass,
    See(vec![Obs::Defines("other", true)]),
    denied_once(),
])]
#[case::no_segment_follows_the_connection_for_a_while(vec![
    Pass,
    See(vec![Lines(DENIED_WARNING, 1)]),
    put("segs.yaml", STATIC_SEGMENTS), Pass,
    put("segs.yaml", DYNAMIC_SEGMENTS), Pass,
    denied_once(),
])]
#[tokio::test]
async fn a_pass_keeps_the_denial_of_the_metadata_of_a_connection(#[case] steps: Vec<Step>) {
    let files = vec![
        ("sets/s.yaml", SEGMENTS_SET.to_owned()),
        ("f.yaml", flag_file(1)),
        ("segs.yaml", DYNAMIC_SEGMENTS.to_owned()),
    ];
    run(Start::Denied, files, steps).await;
}

const CAP_SUMMARY: &str = "more flag set files are not usable than this log names";

/// `TestLogs_ManyBadFilesAreSummarised`, `TestLogs_FilesPastTheCapAreNamedWhenSlotsFree`,
/// `TestLogs_AnUnchangedPassNamesNothingNew`: at most twenty files are named, one summary line says how many are not,
/// an unchanged pass names nothing new, and a file past the cap is named when a slot is free.
#[tokio::test]
async fn many_bad_files_are_summarised_and_named_when_slots_free() {
    const SETS: usize = 25;
    let sink = capture();
    let mem = Arc::new(Mem::default());
    for i in 0..SETS {
        mem.put(
            &format!("sets/s{i:02}.yaml"),
            &format!("name: s{i:02}\napiKeys: [key-{i:02}]\nflags:\n  - key: f{i:02}.yaml\n"),
        );
        mem.put(&format!("f{i:02}.yaml"), &flag_file(1));
    }
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    for i in 0..SETS {
        mem.put(&format!("f{i:02}.yaml"), BROKEN);
    }
    rig.loader.pass().await;
    assert_eq!(
        sink.told(),
        0,
        "the first pass that sees a problem tells nothing"
    );
    rig.loader.pass().await;
    assert_eq!(sink.told(), 20, "twenty are named");
    assert_eq!(sink.count(CAP_SUMMARY), 1, "one summary line");
    rig.loader.pass().await;
    rig.loader.pass().await;
    assert_eq!(sink.told(), 20, "an unchanged pass names nothing new");
    assert_eq!(sink.count(CAP_SUMMARY), 1, "the summary is not repeated");
    for i in 0..3 {
        mem.put(&format!("f{i:02}.yaml"), &flag_file(2));
    }
    rig.loader.pass().await;
    assert_eq!(sink.count(NOT_FAILING), 3, "three recoveries");
    assert_eq!(
        sink.told(),
        23,
        "the three that were past the cap take the free slots at once"
    );
    assert_eq!(sink.count(CAP_SUMMARY), 2, "the summary says the new count");
    rig.loader.pass().await;
    assert_eq!(
        sink.told(),
        23,
        "the last two stay unnamed while no slot is free"
    );
    assert_eq!(sink.count(CAP_SUMMARY), 2);
}
