//! What a pass keeps of segments, prefixes and builds that are not served.

use rstest::rstest;
use semaffore_core::Readiness;

use super::steps::Obs::{Beta, Flag, Held, Ready, Served, Under};
use super::steps::Step::{Delete, Down, FailList, Pass, See, Throttle};
use super::steps::{Obs, Start, Step, put, run};
use super::{BOTH, BROKEN, ENTRY_SET, KEY, REFUSED_WITH_OTHER_SEGMENTS, RULED, SEGMENTS_SET, SET};
use super::{STATIC_SEGMENTS, flag_file, members, named, one_flag_file, segments_files};

fn flag(value: Option<i64>) -> Step {
    See(vec![Flag("f", value)])
}

/// A segments file that the flag set names by its key and that is deleted keeps its last good document, as a flag
/// file does (`Consumer.serve` falls back for any problem of a file, flag or segments). One that no longer decodes
/// keeps it too, and the readiness says `degraded` on every pass (semaphore `Readiness.state`). A listing that fails
/// does not drop the documents it showed. A removed or renamed flag set, and one that names no segments file any more,
/// leaves nothing behind (semaphore keeps only what the last listing named).
#[rstest]
#[case::a_deleted_segments_file_keeps_its_last_good_document(Start::Segments, segments_files(), vec![
    Pass,
    See(vec![Beta(true)]),
    Delete("segs.yaml"),
    put("f.yaml", flag_file(2)),
    Pass,
    See(vec![Beta(true), Flag("f", Some(2)), Ready(Readiness::Ready("degraded"))]),
])]
#[case::a_refused_segments_file_leaves_the_readiness_degraded_on_every_pass(Start::Segments, segments_files(), vec![
    Pass,
    put("segs.yaml", "segments: [not, a, document]"),
    Pass,
    See(vec![Beta(true), Ready(Readiness::Ready("degraded"))]),
    Pass,
    See(vec![Beta(true), Ready(Readiness::Ready("degraded"))]),
    Pass,
    See(vec![Beta(true), Ready(Readiness::Ready("degraded"))]),
])]
#[case::a_failed_segments_listing_keeps_the_known_documents(Start::Segments, segments_files(), vec![
    Pass,
    FailList(Some("segs.yaml")),
    Pass,
    FailList(None),
    Down("segs.yaml"),
    put("f.yaml", flag_file(2)),
    Pass,
    See(vec![Flag("f", Some(2)), Beta(true)]),
])]
#[case::a_flag_set_that_left_is_not_held(Start::Segments, vec![
        ("f.yaml", flag_file(1)),
        ("segs.yaml", STATIC_SEGMENTS.to_owned()),
        ("sets/a.yaml", unnamed()),
    ],
    vec![
        // first load
        Pass,
        See(vec![Held(1, 1, 1)]),
        // renamed, twice
        Delete("sets/a.yaml"), put("sets/b.yaml", unnamed()), Pass,
        See(vec![Held(1, 1, 1)]),
        Delete("sets/b.yaml"), put("sets/c.yaml", unnamed()), Pass,
        See(vec![Held(1, 1, 1)]),
        // the listing fails
        FailList(Some("sets/")), Delete("sets/c.yaml"), Pass,
        See(vec![Held(1, 1, 1), Beta(true)]),
        // another set, without segments
        FailList(None), put("sets/d.yaml", PLAIN), Pass,
        See(vec![Held(1, 0, 1)]),
        put("sets/d.yaml", unnamed()), Pass,
        See(vec![Held(1, 1, 1)]),
        // it names segments no more
        put("sets/d.yaml", PLAIN), Pass,
        See(vec![Held(1, 0, 1)]),
        Delete("sets/d.yaml"), Pass,
        See(vec![Held(0, 0, 0)]),
    ],
)]
#[case::the_listing_of_a_removed_entry_is_not_held(Start::Plain, vec![
        ("a/f.yaml", named("a", 1)),
        ("b/f.yaml", named("b", 1)),
        ("c/f.yaml", named("c", 1)),
        ("sets/s.yaml", format!("{ENTRY_SET}a/\n  - prefix: b/\n  - prefix: c/\n")),
    ],
    vec![
        Pass,
        See(vec![Held(1, 0, 3)]),
        put("sets/s.yaml", format!("{ENTRY_SET}a/\n")),
        Pass,
        See(vec![Held(1, 0, 1)]),
    ],
)]
#[tokio::test]
async fn a_pass_holds_what_the_last_listing_named(
    #[case] start: Start,
    #[case] files: Vec<(&'static str, String)>,
    #[case] steps: Vec<Step>,
) {
    run(start, files, steps).await;
}

const PLAIN: &str = "apiKeys: [reload-key]\nflags:\n  - key: f.yaml\n";

fn unnamed() -> String {
    SEGMENTS_SET.replace("name: s\n", "")
}

fn prefixes() -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", format!("{ENTRY_SET}a/\n")),
        ("a/f.yaml", named("fa", 1)),
        ("b/f.yaml", named("fb", 5)),
    ]
}

/// The set file newly names `b/`, which cannot be listed; `a_after` is served of `a/` once it lists.
fn new_prefix(entries: &str, a_after: Option<i64>) -> Vec<Step> {
    let held = || See(vec![Flag("fa", Some(1)), Flag("fb", None)]);
    vec![
        Pass,
        See(vec![Flag("fa", Some(1))]),
        put("sets/s.yaml", format!("{ENTRY_SET}{entries}")),
        put("a/f.yaml", named("fa", 2)),
        FailList(Some("b/")),
        Pass,
        held(),
        Pass,
        held(),
        FailList(None),
        Pass,
        See(vec![Flag("fb", Some(5)), Flag("fa", a_after)]),
    ]
}

const EXTRA: &str = "name: s\napiKeys: [reload-key]\nflags:\n  - key: f.yaml\n  - prefix: extra/\n";

/// A prefix that cannot be listed is a problem of the whole flag set file (semaphore `resolvePrefix`, `failf`): the set
/// keeps the last good version, and the listing of another entry does not stand in for the prefix. semaphore keeps no
/// listing of a prefix, so this holds also when the prefix held nothing, or when its last listing named files. New
/// flags are not published over the old segments either.
#[rstest]
#[case::the_prefix_moves(Start::Plain, prefixes(), new_prefix("b/\n", None))]
#[case::a_prefix_is_added(Start::Plain, prefixes(), new_prefix("a/\n  - prefix: b/\n", Some(2)))]
#[case::an_empty_prefix(Start::Plain, vec![("sets/s.yaml", EXTRA.to_owned()), ("f.yaml", flag_file(1))],
    vec![
        Pass,
        flag(Some(1)),
        put("f.yaml", flag_file(2)),
        FailList(Some("extra/")),
        Pass,
        flag(Some(1)),
        FailList(None),
        Pass,
        flag(Some(2)),
    ],
)]
#[case::a_listed_prefix(Start::Plain, vec![
        ("sets/s.yaml", EXTRA.to_owned()),
        ("f.yaml", flag_file(1)),
        ("extra/g.yaml", named("g", 1)),
    ],
    vec![
        Pass,
        flag(Some(1)),
        put("f.yaml", flag_file(2)),
        FailList(Some("extra/")),
        Pass,
        See(vec![Flag("f", Some(1)), Flag("g", Some(1))]),
        Pass,
        See(vec![Flag("f", Some(1)), Flag("g", Some(1))]),
        FailList(None),
        Pass,
        flag(Some(2)),
    ],
)]
#[case::a_new_segments_prefix(Start::Segments, segments_files(), vec![
    Pass,
    flag(Some(1)),
    put("sets/s.yaml", format!("{SEGMENTS_SET}  - prefix: more/\n")),
    put("f.yaml", flag_file(2)),
    FailList(Some("more/")),
    Pass,
    flag(Some(1)),
    Pass,
    flag(Some(1)),
    FailList(None),
    Pass,
    flag(Some(2)),
])]
#[case::a_served_set_with_an_empty_segments_prefix(Start::Segments, {
        let mut files = segments_files();
        files.push(("sets/s.yaml", format!("{SET}segments:\n  - prefix: seg/\n")));
        files
    },
    vec![
        Pass,
        flag(Some(1)),
        FailList(Some("seg/")),
        put("f.yaml", flag_file(2)),
        Pass,
        flag(Some(1)),
        FailList(None),
        Pass,
        flag(Some(2)),
    ],
)]
#[tokio::test]
async fn a_pass_keeps_what_was_served_while_a_place_cannot_be_listed(
    #[case] start: Start,
    #[case] files: Vec<(&'static str, String)>,
    #[case] steps: Vec<Step>,
) {
    run(start, files, steps).await;
}

/// Refuse one build of the flag set `s` with the edit, then take the edit back and let the listing of `failing` fail in
/// the pass that sees it.
fn refuse_then_revert(edit: String, set: String, failing: &'static str) -> Vec<Step> {
    vec![
        put("sets/s.yaml", edit),
        Pass,
        put("sets/s.yaml", set),
        FailList(Some(failing)),
        Pass,
    ]
}

/// A build that removes `segments` and is not served keeps the segment provider: the served state still uses it, and a
/// later listing that fails must find it.
fn keeps_the_provider(flags: &str, cut: Option<&'static str>) -> Vec<Step> {
    let mut steps = vec![
        Pass,
        See(vec![Beta(true)]),
        put(
            "sets/s.yaml",
            format!("name: s\napiKeys: [reload-key]\nflags:\n  - key: {flags}\n"),
        ),
        put("f.yaml", flag_file(2)),
        // valid, so a pass that reads it serves another value
        put("cut.yaml", flag_file(2)),
        Throttle(cut),
        Pass,
        flag(Some(1)),
    ];
    if cut.is_some() {
        // the round of a cut pass keeps its listings: a pass that reads the rest ends it, so the next one lists anew
        steps.extend([Throttle(None), put("cut.yaml", BROKEN), Pass, flag(Some(1))]);
    }
    steps.extend([
        put("sets/s.yaml", SEGMENTS_SET),
        FailList(Some("segs.yaml")),
        Pass,
        See(vec![Flag("f", Some(2)), Beta(true)]),
    ]);
    steps
}

fn ruled() -> Vec<(&'static str, String)> {
    let mut files = segments_files();
    files.extend([("f.yaml", RULED.to_owned()), ("segs.yaml", members("user"))]);
    files
}

fn kept_provider_answer() -> Vec<Step> {
    let mut steps = vec![Pass, flag(Some(2))];
    steps.extend(refuse_then_revert(
        REFUSED_WITH_OTHER_SEGMENTS.to_owned(),
        SEGMENTS_SET.to_owned(),
        "segs.yaml",
    ));
    steps.push(flag(Some(2)));
    steps
}

fn kept_listing() -> Vec<Step> {
    let mut steps = vec![Pass, flag(Some(1))];
    steps.extend(refuse_then_revert(
        format!("{ENTRY_SET}b/\n"),
        format!("{ENTRY_SET}a/\n"),
        "a/",
    ));
    steps.push(flag(Some(1)));
    steps
}

/// The content that only a refused build read, then `fault` on the reverted file.
fn never_stands_in(fault: Step) -> Vec<Step> {
    vec![
        Pass,
        flag(Some(1)),
        put(
            "sets/s.yaml",
            format!("{BOTH}segments:\n  - key: gone.yaml\n"),
        ),
        put("f.yaml", flag_file(2)),
        Pass,
        flag(Some(1)),
        put("sets/s.yaml", BOTH),
        put("f.yaml", flag_file(1)),
        fault,
        Pass,
        flag(Some(1)),
    ]
}

fn both_files() -> Vec<(&'static str, String)> {
    vec![
        ("sets/s.yaml", BOTH.to_owned()),
        ("f.yaml", flag_file(1)),
        ("g.yaml", named("g", 1)),
    ]
}

fn never_served_keys() -> Vec<Step> {
    let mut steps = refuse_then_revert(
        REFUSED_WITH_OTHER_SEGMENTS.to_owned(),
        SEGMENTS_SET.to_owned(),
        "segs.yaml",
    );
    steps.extend([
        // never served without its segments, nor one pass later
        flag(None),
        Pass,
        flag(None),
        FailList(None),
        Pass,
        See(vec![Flag("f", Some(1)), Beta(true)]),
    ]);
    steps
}

fn never_served_listing() -> Vec<Step> {
    let set = format!("{ENTRY_SET}a/\n");
    let edit = format!("{set}segments:\n  - key: gone.yaml\n");
    let mut steps = refuse_then_revert(edit, set, "a/");
    steps.push(flag(None));
    steps
}

fn cut_build() -> Vec<Step> {
    vec![
        Pass,
        put("sets/s.yaml", SET.replace("f.yaml", "cut.yaml")),
        put("f.yaml", flag_file(2)),
        // valid, so a pass that reads it serves another value
        put("cut.yaml", flag_file(2)),
        Throttle(Some("cut.yaml")),
        Pass,
        flag(Some(1)),
        Throttle(None),
        // the round of the cut pass keeps its listings: a pass that reads the rest ends it, so the next one lists anew
        put("cut.yaml", BROKEN),
        Pass,
        // the rest is refused
        flag(Some(1)),
        put("sets/s.yaml", SEGMENTS_SET),
        Down("segs.yaml"),
        Pass,
        See(vec![Flag("f", Some(2)), Beta(true)]),
    ]
}

fn shared_file() -> Vec<Step> {
    let other = |segments: &str| {
        format!("name: t\napiKeys: [other-{KEY}]\nflags:\n  - key: f.yaml\n{segments}")
    };
    let both = |one, two| {
        See(vec![
            Flag("f", one),
            Under(format!("other-{KEY}"), "f", two),
        ])
    };
    vec![
        put("sets/t.yaml", other("")),
        Pass,
        put("sets/t.yaml", other("segments:\n  - key: gone.yaml\n")),
        put("f.yaml", flag_file(2)),
        Pass,
        // one reads it, one is refused
        both(Some(2), Some(1)),
        put("sets/t.yaml", other("")),
        put("f.yaml", flag_file(3)),
        Down("f.yaml"),
        Pass,
        both(Some(2), Some(1)),
    ]
}

/// Semaphore keeps the last good content of a file only when what holds it is served (`Consumer.variantOf` sets
/// `pending`, `assignClaims` promotes it): a build that is not served replaces no provider, no listing and no content,
/// and nothing of it stands in for a flag set that was never served.
#[rstest]
#[case::the_provider_is_kept_when_the_flags_are_not_usable(
    Start::Segments,
    segments_files(),
    keeps_the_provider("gone.yaml", None)
)]
#[case::the_provider_is_kept_when_the_request_limit_cuts_the_build(
    Start::Segments,
    segments_files(),
    keeps_the_provider("cut.yaml", Some("cut.yaml"))
)]
#[case::the_segment_provider_is_not_replaced(
    Start::Segments,
    {
        let mut files = ruled();
        files.push(("other.yaml", members("someone-else")));
        files
    },
    kept_provider_answer(),
)]
#[case::the_listing_of_an_entry_is_not_replaced(Start::Plain, vec![
        ("sets/s.yaml", format!("{ENTRY_SET}a/\n")),
        ("a/f.yaml", flag_file(1)),
        ("b/f.yaml", BROKEN.to_owned()),
    ],
    kept_listing(),
)]
#[case::its_content_never_stands_in_when_the_read_fails(
    Start::Segments,
    both_files(),
    never_stands_in(Down("f.yaml"))
)]
#[case::its_content_never_stands_in_when_the_file_is_invalid(
    Start::Segments,
    both_files(),
    never_stands_in(put("f.yaml", BROKEN))
)]
#[case::its_content_never_stands_in_when_the_file_is_deleted(
    Start::Segments,
    both_files(),
    never_stands_in(Delete("f.yaml"))
)]
#[case::its_segments_never_stand_in(Start::Segments, ruled(),
    vec![
        Pass,
        flag(Some(2)),
        put("sets/s.yaml", SEGMENTS_SET.replace("f.yaml", "gone.yaml")),
        put("segs.yaml", members("someone-else")),
        Pass,
        flag(Some(2)),
        put("sets/s.yaml", SEGMENTS_SET),
        put("segs.yaml", members("user")),
        Down("segs.yaml"),
        Pass,
        flag(Some(2)),
    ],
)]
#[case::a_set_never_served_takes_no_flag_file_of_it(Start::Segments, segments_files(), vec![
    put("sets/s.yaml", format!("{SET}segments:\n  - key: gone.yaml\n")),
    Pass,
    flag(None),
    put("sets/s.yaml", SET),
    put("f.yaml", flag_file(1)),
    Down("f.yaml"),
    Pass,
    // the flag file cannot be read
    flag(None),
])]
#[case::a_set_never_served_takes_no_segments_of_it(Start::Segments, {
        let mut files = segments_files();
        files.extend([("f.yaml", RULED.to_owned()), ("other.yaml", members("user"))]);
        files
    },
    never_served_keys(),
)]
#[case::a_set_never_served_takes_no_listing_of_it(Start::Segments, vec![("a/f.yaml", flag_file(1))], never_served_listing())]
#[case::a_cut_build_keeps_the_served_segments_file(Start::Segments, segments_files(), cut_build())]
#[case::a_shared_flag_file_stands_in_for_each_set_with_what_it_served(
    Start::Segments,
    one_flag_file(),
    shared_file()
)]
#[tokio::test]
async fn a_pass_takes_nothing_of_a_build_that_is_not_served(
    #[case] start: Start,
    #[case] files: Vec<(&'static str, String)>,
    #[case] steps: Vec<Step>,
) {
    run(start, files, steps).await;
}

/// A flag set that holds nothing is not served from a part of its files (semaphore `resolveLoc`: an entry that cannot
/// be listed is a problem of the flag set file).
#[rstest]
#[case::one_of_two_flag_prefixes(format!("{ENTRY_SET}a/\n  - prefix: b/\n"), "b/")]
#[case::a_segments_file(format!("{ENTRY_SET}a/\nsegments:\n  - key: segs.yaml\n"), "segs.yaml")]
#[tokio::test]
async fn a_pass_serves_no_new_set_while_an_entry_cannot_be_listed(
    #[case] set: String,
    #[case] failing: &'static str,
) {
    let mut files = segments_files();
    files.extend([
        ("a/f.yaml", flag_file(1)),
        ("b/g.yaml", named("g", 1)),
        ("sets/s.yaml", set),
    ]);
    let steps = vec![
        FailList(Some(failing)),
        Pass,
        flag(None),
        FailList(None),
        Pass,
        flag(Some(1)),
    ];
    run(Start::Segments, files, steps).await;
}

const HEADER: &str = "apiVersion: semaphore/v1\nkind: Segments\n";
const STATIC_BODY: &str = "segments:\n  - name: beta\n    members: [alice]\n";
const MERGED: &str = "<<: {apiVersion: semaphore/v1, kind: Segments}\n";

fn body(extra: &str) -> String {
    format!("{HEADER}{STATIC_BODY}{extra}")
}

fn definition(text: &str) -> String {
    format!("{HEADER}segments:\n  - name: beta\n    {text}\n")
}

fn aliases() -> String {
    (1..5_u32).fold("x0: &a0 [1,1,1,1,1,1,1,1,1]\n".to_owned(), |text, n| {
        let of = vec![format!("*a{}", n.saturating_sub(1)); 9].join(",");
        format!("{text}x{n}: &a{n} [{of}]\n")
    })
}

/// Segments files as the Go relay read them (run on each). `flagspec.UnmarshalSegments`: a segments file names its
/// `apiVersion` and its `kind`, which may come through a merge key; without either the file is refused and, as nothing
/// was ever read from it, the flag set is not served (Go answers 401 and `degraded`). What no field asks for does not
/// refuse the file, and a member or a name is a string and nothing else.
#[rstest]
#[case::both_keys(body(""), true)]
#[case::neither_key(STATIC_BODY.to_owned(), false)]
#[case::api_version_only(format!("apiVersion: semaphore/v1\n{STATIC_BODY}"), false)]
#[case::kind_only(format!("kind: Segments\n{STATIC_BODY}"), false)]
#[case::header_by_a_merge_key(format!("{MERGED}{STATIC_BODY}"), true)]
#[case::header_by_a_merged_alias(
    format!("x: &h {{apiVersion: semaphore/v1, kind: Segments}}\n<<: *h\n{STATIC_BODY}"),
    true,
)]
#[case::unknown_a_repeated_key(body("extra: {a: 1, a: 2}\n"), true)]
#[case::unknown_a_huge_integer(body("extra: 123456789012345678901234567890\n"), true)]
#[case::unknown_two_nan_keys(body("extra: {.nan: 1, .NaN: 2}\n"), true)]
#[case::unknown_deep_nesting(
    body(&format!("extra: {}{}\n", "[".repeat(200), "]".repeat(200))),
    true,
)]
#[case::unknown_a_bad_int(body("extra: !!int abc\n"), true)]
#[case::unknown_a_bad_bool(body("extra: !!bool maybe\n"), true)]
#[case::unknown_many_aliases(body(&aliases()), true)]
#[case::a_byte_order_mark(format!("\u{feff}{}", body("")), true)]
#[case::no_segments_key(HEADER.to_owned(), true)]
#[case::members_by_a_merge_key(
    format!("{HEADER}x: &m {{members: [u]}}\nsegments:\n  - name: beta\n    <<: *m\n"),
    true,
)]
#[case::a_yaml_1_2_directive(format!("%YAML 1.2\n---\n{}", body("")), false)]
#[case::a_null_member(definition("members: [u, ~]"), false)]
#[case::a_number_as_member(definition("members: [u, 12]"), false)]
#[case::a_null_name(body("  - name: null\n    members: [u]\n"), false)]
#[case::a_number_as_key(body("1: x\n"), false)]
#[case::only_a_comment("# nothing\n".to_owned(), false)]
#[tokio::test]
async fn a_pass_reads_a_segments_file_as_the_go_relay_reads_it(
    #[case] text: String,
    #[case] served: bool,
) {
    let mut files = segments_files();
    files.push(("segs.yaml", text));
    let word = if served { "serving" } else { "degraded" };
    let want = vec![Served(served), Ready(Readiness::Ready(word))];
    run(Start::Segments, files, vec![Pass, See(want)]).await;
}

const NOT_SERVED: &str = "the flag set is not served until the file is fixed";

/// The files of a row whose segments file is not there.
fn no_segments_file() -> Vec<(&'static str, String)> {
    one_flag_file_named(SEGMENTS_SET)
}

fn one_flag_file_named(set: &str) -> Vec<(&'static str, String)> {
    vec![("sets/s.yaml", set.to_owned()), ("f.yaml", flag_file(1))]
}

fn bad_flag_file(text: &str) -> Vec<(&'static str, String)> {
    let mut files = segments_files();
    files.push(("f.yaml", text.to_owned()));
    files
}

fn not_served() -> Vec<Obs> {
    vec![
        Served(false),
        Ready(Readiness::Ready("degraded")),
        Obs::Logged(NOT_SERVED, true),
    ]
}

/// `Consumer.finish`: a flag set with no flag file to serve is not served, however good its segments file is (Go answers
/// 401 and `empty` for each). A segments file that never loaded refuses the whole flag set, and the log says so: not
/// "the other files are served" (`Consumer.variantOf` returns the first problem as the problem of the flag set file).
#[rstest]
#[case::an_empty_flag_file(bad_flag_file(""), not_served())]
#[case::a_flag_file_that_does_not_parse(bad_flag_file("f: ["), not_served())]
#[case::a_flag_file_that_does_not_pass_the_flag_check(
    bad_flag_file("f: {variations: {a: 1}}\n"),
    not_served()
)]
#[case::a_segments_file_that_never_loaded(
    no_segments_file(),
    vec![
        Obs::Told(1),
        Obs::Logged(NOT_SERVED, true),
        Obs::Logged("the other files of the flag set", false),
        Served(false),
    ],
)]
#[tokio::test]
async fn a_pass_tells_that_a_set_is_not_served(
    #[case] files: Vec<(&'static str, String)>,
    #[case] want: Vec<Obs>,
) {
    run(Start::Segments, files, vec![Pass, Pass, See(want)]).await;
}
