//! What a pass serves when a file of a flag set is bad, gone, empty or cannot be read.

use rstest::rstest;

use super::steps::Obs::{Beta, Flag, Flags, Ready, Told, Under};
use super::steps::Step::{Delete, Deny, Down, Pass, Refuse, Restore, Save, See, Up, Vanish};
use super::steps::{Obs, Start, Step, put, ready, recovered, run};
use super::{BROKEN, KEY, SEGMENTS_SET, SET, SET_AB, STATIC_SEGMENTS, flag_file, named, two_files};
use super::{one_flag_file, segments_files};
use semaffore_core::Readiness;

/// The end of a row over two flag files: both values, the readiness and the recovery lines.
fn ab(a: Option<i64>, b: Option<i64>, word: &'static str, not_failing: usize) -> Step {
    See(vec![
        Flag("fa", a),
        Flag("fb", b),
        Ready(Readiness::Ready(word)),
        recovered(not_failing),
    ])
}

/// The files of `two_files` with the given flag files; `None` is a file that is not there.
fn files_ab(a: Option<&str>, b: Option<&str>) -> Vec<(&'static str, String)> {
    let mut files = vec![("sets/s.yaml", SET_AB.to_owned())];
    files.extend(a.map(|a| ("a.yaml", a.to_owned())));
    files.extend(b.map(|b| ("b.yaml", b.to_owned())));
    files
}

/// A bad flag file holds only itself: the other files serve what they read now, a file that never loaded is left out,
/// and the flag set fails as a whole only when none of its files is readable and valid now (it serves its last good
/// version then, or nothing). `Consumer.variantOf` / `Consumer.serve`; `TestConsumer_Handle_FailedFileOfASet`,
/// `TestFileStore_HalfWrittenFlagFileKeepsTheLastGoodVersion`, `TestFileStore_RemovedFlagFileKeepsTheLastGoodVersion`,
/// `TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers`.
#[rstest]
#[case::a_changes_to_good_while_b_breaks_new_a_old_b(
    two_files(),
    vec![Pass, put("a.yaml", named("fa", 2)), put("b.yaml", BROKEN), Pass, ab(Some(2), Some(1), "degraded", 0)],
)]
#[case::first_read_with_one_of_two_files_broken_serves_the_other(
    files_ab(Some(&named("fa", 1)), Some(BROKEN)),
    vec![Pass, ab(Some(1), None, "degraded", 0)],
)]
#[case::first_read_with_every_file_broken_serves_nothing_and_is_ready(
    files_ab(Some(BROKEN), Some(BROKEN)),
    vec![Pass, ab(None, None, "degraded", 0)],
)]
#[case::a_broken_file_recovers_with_its_new_content_and_one_line(
    two_files(),
    vec![
        Pass,
        put("b.yaml", BROKEN), Pass,
        put("b.yaml", BROKEN), Pass,
        put("b.yaml", named("fb", 3)), Pass,
        ab(Some(1), Some(3), "serving", 1),
    ],
)]
#[case::a_file_is_deleted_while_another_changes(
    two_files(),
    vec![Pass, Delete("b.yaml"), put("a.yaml", named("fa", 2)), Pass, ab(Some(2), Some(1), "degraded", 0)],
)]
#[case::every_file_breaks_after_a_good_read_and_the_last_good_version_serves(
    two_files(),
    vec![Pass, put("a.yaml", BROKEN), Delete("b.yaml"), Pass, ab(Some(1), Some(1), "degraded", 0)],
)]
#[case::the_only_file_is_missing_on_a_first_read(
    files_ab(None, None),
    vec![Pass, ab(None, None, "degraded", 0)],
)]
// a flag file whose LISTING failed is not a missing object (the store was down)
#[case::a_failed_listing_of_a_flag_file_is_not_a_missing_object(
    two_files(),
    vec![
        Step::FailList(Some("a.yaml")),
        Pass,
        See(vec![Flag("fa", None), Flag("fb", Some(1)), Ready(Readiness::Ready("degraded"))]),
        Pass, Pass,
        See(vec![Obs::Lines("does not exist", 0)]),
        Step::FailList(None),
        Pass,
        See(vec![Flag("fa", Some(1)), Ready(Readiness::Ready("serving"))]),
    ],
)]
// (ix): the new a and the old b are served, the failure counts, and an unreadable file is told at once
// (`Consumer.serve` falls back for any problem of a file; no Go test pins the told-at-once of an unreadable file,
// `stillSettling` reads only invalid and missing)
#[case::a_transport_error_on_one_flag_file_while_another_changes(
    two_files(),
    vec![
        Pass,
        put("a.yaml", named("fa", 2)),
        put("b.yaml", named("fb", 5)),
        Down("b.yaml"),
        Pass,
        See(vec![
            Obs::Failures(1),
            Flag("fa", Some(2)),
            Flag("fb", Some(1)),
            Ready(Readiness::Ready("degraded")),
            Told(1),
        ]),
        Up,
        Pass,
        See(vec![Flag("fb", Some(5)), Ready(Readiness::Ready("serving"))]),
    ],
)]
// (x): the request limit stops the listing
#[case::a_partial_pass_keeps_what_was_served_and_a_full_one_applies(
    two_files(),
    vec![
        Pass,
        put("a.yaml", named("fa", 2)),
        put("b.yaml", BROKEN),
        Refuse(true),
        Pass,
        See(vec![Flag("fa", Some(1)), Flag("fb", Some(1))]),
        Refuse(false),
        Pass,
        See(vec![Flag("fa", Some(2)), Flag("fb", Some(1)), Ready(Readiness::Ready("degraded"))]),
    ],
)]
// Low 4: `noteRecoveredFiles`, the `unt.cur == nil` branch: held whole, b stays failing
#[case::a_failing_file_of_a_held_flag_set_stays_failing_until_the_set_file_is_usable(
    two_files(),
    vec![
        Pass,
        put("b.yaml", BROKEN), Pass, Pass,
        See(vec![Told(1)]),
        put("sets/s.yaml", "not: [a set"),
        put("b.yaml", named("fb", 2)),
        Pass, Pass,
        See(vec![recovered(0)]),
        put("sets/s.yaml", SET_AB),
        Pass,
        See(vec![recovered(1), Flag("fb", Some(2))]),
    ],
)]
// `TestConsumer_LastGoodContentGoesUnderTheNewKeys`, sequence (viii); the dropped key is free
#[case::last_good_flags_go_under_the_new_keys_when_every_flag_file_breaks(
    two_files(),
    vec![
        Pass,
        See(vec![Flags(KEY, Some(2))]),
        put("sets/s.yaml", "name: s\napiKeys: [other-key]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n"),
        put("a.yaml", BROKEN),
        put("b.yaml", BROKEN),
        Pass,
        See(vec![Flags("other-key", Some(2)), Flags(KEY, None)]),
    ],
)]
// `TestConsumer_Run_UnreadSources`: the listing works and every flag set file is refused by the store
#[case::every_flag_set_file_unreadable_is_not_ready_until_the_store_answers(
    vec![("sets/a.yaml", SET.to_owned())],
    vec![
        Down("sets/a.yaml"),
        Pass,
        See(vec![Ready(Readiness::NotReady("flag-source-unread"))]),
        Up,
        put("f.yaml", flag_file(1)),
        Pass,
        ready("serving"),
    ],
)]
#[case::one_of_two_flag_set_files_unreadable_on_a_first_read_is_read(
    vec![
        ("sets/a.yaml", SET.to_owned()),
        ("sets/b.yaml", "name: b\napiKeys: [other-key]\nflags:\n  - key: f.yaml\n".to_owned()),
        ("f.yaml", flag_file(1)),
    ],
    vec![Down("sets/b.yaml"), Pass, ready("degraded")],
)]
// semaphore, `Readiness.state`: an invalid flag set file is `degraded`, before `empty`
#[case::a_flag_set_file_that_does_not_parse_was_read(
    vec![("sets/a.yaml", "not: [a set".to_owned())],
    vec![Pass, ready("degraded")],
)]
#[tokio::test]
async fn a_pass_serves_the_good_files(
    #[case] files: Vec<(&'static str, String)>,
    #[case] steps: Vec<Step>,
) {
    run(Start::Plain, files, steps).await;
}

const OTHER_SET: &str = "name: o\napiKeys: [other-key]\nflags:\n  - key: o.yaml\n";

fn with_another_set() -> Vec<(&'static str, String)> {
    let mut files = two_files();
    files.push(("sets/o.yaml", OTHER_SET.to_owned()));
    files.push(("o.yaml", named("fo", 1)));
    files
}

/// The set `s` is made unusable by `edit` while a flag file of it and one of the other set change.
fn held_whole(edit: Vec<Step>) -> Vec<Step> {
    let mut steps = vec![Pass, See(vec![Flag("fa", Some(1))])];
    steps.extend(edit);
    steps.extend([
        put("a.yaml", named("fa", 2)),
        put("o.yaml", named("fo", 2)),
        Pass,
        // held whole, and the other flag set serves its update
        See(vec![
            Flag("fa", Some(1)),
            Flag("fb", Some(1)),
            Under("other-key".to_owned(), "fo", Some(2)),
        ]),
        Up,
        put("sets/s.yaml", SET_AB),
        Pass,
        See(vec![Flag("fa", Some(2))]),
    ]);
    steps
}

/// A flag set file that is not usable now holds its flag set whole, even when a flag file of the set changes in the
/// same pass: `Consumer.onSet` (a document that does not decode leaves no current version) and `Consumer.onUnreadable`
/// (refused or unreadable) leave the unit without one, and `Consumer.choose` serves its last good version. A healthy
/// flag set next to it keeps updating.
#[rstest]
#[case::invalid_document(held_whole(vec![put(
    "sets/s.yaml",
    "name: s\napiKeys: [reload-key]\nflags: [not a list",
)]))]
#[case::unreadable_document(held_whole(vec![
    put("sets/s.yaml", format!("{SET_AB}# touched\n")),
    Down("sets/s.yaml"),
]))]
#[tokio::test]
async fn a_pass_holds_an_unusable_flag_set_whole(#[case] steps: Vec<Step>) {
    run(Start::Plain, with_another_set(), steps).await;
}

fn gone(key: &'static str, body: &str, empty: bool, told: &'static str) -> Vec<Step> {
    vec![
        Pass,
        See(vec![Beta(true)]),
        // a new version, so that the object is read again
        put(key, body),
        Vanish(Some((key, empty))),
        Pass,
        Pass,
        Pass,
        See(vec![
            Flag("f", Some(1)),
            Beta(true),
            Obs::Logged(told, true),
        ]),
    ]
}

/// An object that the listing shows and that the read does not find, or finds empty: semaphore keeps the last good
/// content of a segments file (`Consumer.serve`) and the last good version of a flag set file (`assignClaims`, phase
/// two).
#[rstest]
#[case::a_segments_file_is_gone(gone(
    "segs.yaml",
    STATIC_SEGMENTS,
    false,
    "the object does not exist"
))]
#[case::a_segments_file_is_empty(gone("segs.yaml", STATIC_SEGMENTS, true, "the object is empty"))]
#[case::a_flag_set_file_is_gone(gone(
    "sets/s.yaml",
    SEGMENTS_SET,
    false,
    "the object does not exist"
))]
#[case::a_flag_set_file_is_empty(gone("sets/s.yaml", SEGMENTS_SET, true, "the object is empty"))]
#[tokio::test]
async fn a_pass_keeps_an_object_gone_or_empty_between_listing_and_read(#[case] steps: Vec<Step>) {
    run(Start::Segments, segments_files(), steps).await;
}

/// A good read, then a version refused for its API keys alone, then `after`.
fn refused_keys(after: Vec<Step>) -> Vec<Step> {
    let repeated = SET.replace("[reload-key]", "[reload-key, reload-key]");
    let mut steps = vec![
        Pass,
        See(vec![Flag("f", Some(1))]),
        put("sets/s.yaml", repeated),
        Save("sets/s.yaml"),
        Pass,
        // bad keys
        See(vec![Flag("f", None)]),
        put("sets/s.yaml", SET),
    ];
    steps.extend(after);
    steps
}

/// The read between: empty, not found or denied gives the claims up, and the last good version goes on serving through
/// a store error; the refused version listed again is refused again.
fn given_up(between: Step) -> Vec<Step> {
    refused_keys(vec![
        between,
        Pass,
        See(vec![Flag("f", Some(1))]),
        Vanish(None),
        Deny(None),
        Down("sets/s.yaml"),
        Pass,
        See(vec![Flag("f", Some(1))]),
        Pass,
        See(vec![Flag("f", Some(1))]),
        Up,
        Restore,
        Pass,
        See(vec![Flag("f", None)]),
    ])
}

fn unread(fault: Step, served: Option<i64>) -> Vec<Step> {
    refused_keys(vec![
        fault,
        Pass,
        See(vec![Flag("f", served)]),
        Pass,
        See(vec![Flag("f", served)]),
        Deny(None),
        Up,
        Pass,
        See(vec![Flag("f", Some(1))]),
    ])
}

/// A flag set file after a version refused for its API keys alone. Not found: semaphore gives a listed file its last
/// good version back (`assignClaims`, phase two). A read with no answer keeps the claims of the refused version, so the
/// old keys do not serve again (`Reason.Transient`); claims that were given up do not come back (`onUnreadable`).
#[rstest]
#[case::gone(refused_keys(vec![
    Vanish(Some(("sets/s.yaml", false))),
    Pass,
    Pass,
    See(vec![Flag("f", Some(1))]),
]))]
#[case::no_answer(unread(Down("sets/s.yaml"), None))]
// a refused listed file loses its claims, so the last good version serves
#[case::denied(unread(Deny(Some("sets/s.yaml")), Some(1)))]
#[case::given_up_by_an_empty_read(given_up(Vanish(Some(("sets/s.yaml", true)))))]
#[case::given_up_by_a_read_that_finds_nothing(given_up(Vanish(Some(("sets/s.yaml", false)))))]
#[case::given_up_by_a_denied_read(given_up(Deny(Some("sets/s.yaml"))))]
#[tokio::test]
async fn a_pass_reads_a_set_file_again_after_it_was_refused_for_its_keys(#[case] steps: Vec<Step>) {
    run(Start::Plain, one_flag_file(SET), steps).await;
}

/// A problem of a flag set file says that the previous version is kept only when one is served (semaphore
/// `servingOf`), not because an earlier version of the file parsed.
#[rstest]
#[tokio::test]
async fn a_flag_set_that_was_never_served_keeps_no_previous_version() {
    let files = vec![("sets/s.yaml", format!("{}gone/\n", super::ENTRY_SET))];
    let steps = vec![
        Pass,
        put(
            "sets/s.yaml",
            "name: s\napiKeys: [reload-key]\nflags: [not a list",
        ),
        Pass,
        See(vec![Obs::KeptPrevious(vec![false])]),
    ];
    run(Start::Plain, files, steps).await;
}
