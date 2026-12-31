//! The loader and the poll loop.

use rstest::rstest;
use semaffore_testhelpers::FailingSource;
use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use semaffore_core::{
    BoxFuture, Loader, LoaderConfig, PollSettings, Polling, Readiness, Registry, SetSource, Source,
    Spread, Status, Waiter, run_refreshable,
};
use tokio::sync::{Mutex, mpsc, watch};

use crate::{FLAGS_A, Rig, TENANT, from_bootstrap::from_bootstrap, standard_files, tenant_set};

fn flags_of(rig: &Rig, key: &str) -> Vec<String> {
    rig.registry
        .load()
        .resolve(&word_of(key))
        .map_or_else(Vec::new, |s| s.flags.keys().cloned().collect())
}

/// The files of a first-pass row: one flag set file and the flag file it names.
fn tenant_with(flags: String) -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/tenant.yaml", tenant_set()),
        ("flags-a.yaml", flags),
    ]
}

/// One broken flag beside the good ones of the flag file.
fn with_flag(bad: &str) -> Vec<(&'static str, String)> {
    tenant_with(format!("{FLAGS_A}broken-flag: {bad}\n"))
}

/// The tenant with a flag prefix in place of the named flag file, and `FLAGS_A` at `path`.
fn under_prefix(path: &'static str) -> Vec<(&'static str, String)> {
    let set = tenant_set().replace("key: flags-a.yaml", "prefix: fl/");
    vec![("flagsets/tenant.yaml", set), (path, FLAGS_A.to_owned())]
}

/// The standard files with a comment of so many bytes after the set file and after the flag file.
fn padded(set_bytes: usize, flag_bytes: usize) -> Vec<(&'static str, String)> {
    let set = format!("{}# {}\n", tenant_set(), "x".repeat(set_bytes));
    let flags = format!("{FLAGS_A}# {}\n", "x".repeat(flag_bytes));
    vec![("flagsets/tenant.yaml", set), ("flags-a.yaml", flags)]
}

/// A flag set file at `path` with these lines before its one flag file; its key is `k1`.
fn keyed(path: &'static str, lines: &str) -> Vec<(&'static str, String)> {
    let set = format!("{lines}flags:\n  - key: flags-a.yaml\n");
    vec![(path, set), ("flags-a.yaml", FLAGS_A.to_owned())]
}

const MIB: usize = 1 << 20;

/// What the first pass serves under a key (`None`: the key of the tenant), as a number of flags; a set that is not
/// served answers 401 and counts 0.
///
/// - One invalid flag refuses the whole flag file (`flagcheck.Error`), and the only file of the set is gone with it.
///   `onError: bogus` is not a finding.
/// - `polling/load.go`: an object of zero bytes is refused; a flag set whose only object is empty is not served.
/// - `pass.go`: a prefix listing skips a key whose name starts with a dot; a key that is named is read (`contains`).
/// - `pass_test.go`: a flag set file has a limit of 1 MiB and a flag file one of 16 MiB.
/// - `consumer_test.go` and `flagspec.validateAPIKeys`: an invalid or reserved name and an empty or repeated API key
///   make the flag set file a problem of that file.
#[rstest]
#[case::default_rule_names_an_unknown_variation(
    with_flag("{variations: {a: 1, b: 2}, defaultRule: {variation: zzz}}"),
    None,
    0
)]
#[case::variations_of_mixed_types(
    with_flag("{variations: {a: 1, b: \"x\"}, defaultRule: {variation: a}}"),
    None,
    0
)]
#[case::a_query_that_does_not_parse(
    with_flag(
        "{variations: {a: 1, b: 2}, targeting: [{query: 'size gt 10 and', variation: b}], defaultRule: {variation: a}}"
    ),
    None,
    0
)]
#[case::a_null_variation(
    with_flag("{variations: {a: 1, b: ~}, defaultRule: {variation: a}}"),
    None,
    0
)]
#[case::track_events_that_is_not_a_boolean(
    with_flag("{trackEvents: maybe, variations: {a: 1, b: 2}, defaultRule: {variation: a}}"),
    None,
    0
)]
#[case::a_flag_level_on_error_is_not_rejected(
    with_flag("{onError: bogus, variations: {a: 1, b: 2}, defaultRule: {variation: a}}"),
    None,
    10
)]
#[case::an_empty_flag_file(tenant_with(String::new()), None, 0)]
#[case::an_empty_flag_set_file(
    vec![("flagsets/tenant.yaml", String::new()), ("flags-a.yaml", FLAGS_A.to_owned())],
    None,
    0
)]
#[case::a_dot_set_file_under_the_set_prefix(
    vec![("flagsets/.tenant.yaml", tenant_set()), ("flags-a.yaml", FLAGS_A.to_owned())],
    None,
    0
)]
#[case::a_dot_flag_file_under_a_flag_prefix(under_prefix("fl/.hidden.yaml"), None, 0)]
#[case::a_visible_flag_file_under_a_flag_prefix(under_prefix("fl/shown.yaml"), None, 9)]
#[case::a_flag_set_file_over_its_limit(padded(2 * MIB, 0), None, 0)]
#[case::a_flag_set_file_under_its_limit(padded(MIB / 2, 0), None, 9)]
#[case::a_flag_file_of_10_mib_is_under_its_limit(padded(0, 10 * MIB), None, 9)]
#[case::a_flag_file_over_its_limit(padded(0, 17 * MIB), None, 0)]
#[case::a_bad_flag_set_name(
    keyed("flagsets/tenant.yaml", "name: Bad_Name!\napiKeys: [k1]\n"),
    Some("k1"),
    0
)]
#[case::the_name_default_is_reserved(
    keyed("flagsets/tenant.yaml", "name: default\napiKeys: [k1]\n"),
    Some("k1"),
    0
)]
#[case::a_bad_file_stem_without_a_name(
    keyed("flagsets/Tenant_X.yaml", "apiKeys: [k1]\n"),
    Some("k1"),
    0
)]
#[case::a_duplicate_api_key(keyed("flagsets/tenant.yaml", "apiKeys: [k1, k1]\n"), Some("k1"), 0)]
#[case::an_empty_api_key(keyed("flagsets/tenant.yaml", "apiKeys: [\"\", k1]\n"), Some("k1"), 0)]
#[case::a_valid_file(keyed("flagsets/tenant.yaml", "apiKeys: [k1]\n"), Some("k1"), 9)]
#[tokio::test]
async fn loader_pass_serves_after_the_first_read(
    #[case] files: Vec<(&'static str, String)>,
    #[case] key: Option<&str>,
    #[case] want: usize,
) {
    let rig = Rig::start(&files, "").await;
    let key = key.map_or_else(|| word_of(TENANT), str::to_owned);
    let served = rig
        .registry
        .load()
        .resolve(&key)
        .map_or(0, |s| s.flags.len());
    assert_eq!(served, want);
    rig.stop().await;
}

const ONLY: &str = "only:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";

/// What is served after a pass over a changed file.
#[derive(Debug, PartialEq)]
enum Flags {
    Count(usize),
    Keys(Vec<String>),
}

/// A file written before a pass (none: nothing changes), the store failures of the pass and what is served.
type Write = (Option<(&'static str, &'static str)>, usize, Flags);

/// A pass after a good one. A file that does not parse keeps the last good state and delays no pass. An object of
/// zero bytes keeps the last good content and is no store failure (`polling/load.go`), for a flag set file too; a file
/// of blank lines is a file with no flags.
#[rstest]
#[case::an_unparsable_file_keeps_the_last_good_state(vec![
    (Some(("flags-a.yaml", "this: [is not a flag file")), 0, Flags::Count(9)),
    (None, 0, Flags::Count(9)),
    (Some(("flags-a.yaml", ONLY)), 0, Flags::Keys(vec!["only".to_owned()])),
])]
#[case::an_empty_flag_file_after_a_good_one(vec![(Some(("flags-a.yaml", "")), 0, Flags::Count(9))])]
#[case::an_empty_flag_set_file_after_a_good_one(
    vec![(Some(("flagsets/tenant.yaml", "")), 0, Flags::Count(9))]
)]
#[case::blank_lines_are_a_file_with_no_flags(vec![(Some(("flags-a.yaml", "\n\n")), 0, Flags::Count(0))])]
#[tokio::test]
async fn loader_pass_after_a_write(#[case] passes: Vec<Write>) {
    let mut rig = Rig::start(&standard_files(), "").await;
    assert_eq!(flags_of(&rig, TENANT).len(), 9);
    for (write, failures, want) in passes {
        if let Some((path, text)) = write {
            std::fs::write(rig.dir.path().join(path), text).unwrap();
        }
        let report = rig.loader.pass().await;
        let flags = flags_of(&rig, TENANT);
        let got = match want {
            Flags::Count(_) => Flags::Count(flags.len()),
            Flags::Keys(_) => Flags::Keys(flags),
        };
        assert_eq!((report.failures, got), (failures, want), "{write:?}");
    }
    rig.stop().await;
}

const UNKNOWN_SET: &str =
    "name: s\napiKeys: [KEY]\nflags:\n  - key: flags.yaml\n  - key: a/flags2.yaml\n";
const UNKNOWN_F1: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, bogusDefault: 1}\n  bogusFlag: 1\n  targeting:\n    - {name: r, query: 'a eq 1', variation: a, bogusRule: 2}\n    - {name: r2, query: 'a eq 2', variation: a, zz: 1, aa: 2}\n  metadata: {free: 1}\n";
const UNKNOWN_CLEAN: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const UNKNOWN_F2: &str = "g:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  zzz: 1\n";
const UNKNOWN_F1_FILE: &str = "control/flags.yaml";
const UNKNOWN_F2_FILE: &str = "control/a/flags2.yaml";

/// The paths the Go relay logged for `UNKNOWN_F1`, each with its file here.
fn f1_paths() -> Vec<String> {
    [
        "f.<name on line 4 column 3>",
        "f.defaultRule.<name on line 3 column 31>",
        "f.targeting[0].<name on line 6 column 48>",
        "f.targeting[1].<name on line 7 column 56>",
        "f.targeting[1].<name on line 7 column 49>",
    ]
    .map(|path| format!("{UNKNOWN_F1_FILE}: {path}"))
    .to_vec()
}

/// What a WARN line of the unknown fields holds: the kind, the count and the paths.
fn warned(count: usize, files: &str, paths: &[String]) -> Vec<String> {
    vec![
        format!("files={files}"),
        "unknown fields in flag files and segments files".to_owned(),
        "kind=\"flags\"".to_owned(),
        format!("count={count}"),
        format!("fields={}", serde_json::to_string(paths).unwrap()),
    ]
}

fn unknown_lines(sink: &crate::Sink) -> Vec<String> {
    sink.text()
        .lines()
        .filter(|line| line.contains("unknown fields"))
        .map(str::to_owned)
        .collect()
}

/// A public flag set file named `name` over the flag file `file`.
fn set(name: &str, file: &str) -> String {
    format!("name: {name}\npublic: true\nflags:\n  - key: {file}\n")
}

/// The files written before a pass, and the pieces of the one line the pass tells (none: it tells nothing).
type Told = (Vec<(&'static str, String)>, Vec<String>);

/// The flag set prefixes, the files of the start and the passes; the first pass reads the files of the start.
struct Telling {
    prefixes: &'static [&'static str],
    files: Vec<(&'static str, String)>,
    passes: Vec<Told>,
}

const CLEARED: &str = "unknown fields cleared in flag files and segments files";

/// One source: the flag set file names two flag files.
fn one_source() -> Telling {
    let both_files = format!("{UNKNOWN_F1_FILE}, {UNKNOWN_F2_FILE}");
    let with_f2 = |lines: &[usize]| -> Vec<String> {
        let f2 = lines
            .iter()
            .map(|line| format!("{UNKNOWN_F2_FILE}: g.<name on line {line} column 3>"));
        f1_paths().into_iter().chain(f2).collect()
    };
    let many_file = format!(
        "g:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n{}",
        (0..14).fold(String::new(), |text, n| format!("{text}  x{n:02}: 1\n"))
    );
    Telling {
        prefixes: &["flagsets/"],
        files: vec![
            (
                "flagsets/s.yaml",
                UNKNOWN_SET.replace("KEY", &word_of("k1")),
            ),
            ("flags.yaml", UNKNOWN_F1.to_owned()),
            ("a/flags2.yaml", UNKNOWN_F2.to_owned()),
        ],
        passes: vec![
            (vec![], warned(6, &both_files, &with_f2(&[4]))),
            // the same content again
            (vec![("flags.yaml", UNKNOWN_F1.to_owned())], vec![]),
            // a path changes and the count stays
            (
                vec![("a/flags2.yaml", UNKNOWN_F2.replace("zzz", "yyy"))],
                warned(6, &both_files, &with_f2(&[4])),
            ),
            // the flag files are clean
            (
                vec![
                    ("flags.yaml", UNKNOWN_CLEAN.to_owned()),
                    ("a/flags2.yaml", UNKNOWN_F2.replace("  zzz: 1\n", "")),
                ],
                vec![CLEARED.to_owned()],
            ),
            // nineteen keys, ten paths
            (
                vec![
                    ("a/flags2.yaml", many_file),
                    ("flags.yaml", UNKNOWN_F1.to_owned()),
                ],
                warned(19, &both_files, &with_f2(&[4, 5, 6, 7, 8])),
            ),
        ],
    }
}

/// Two sources: the counts are summed, ten paths over all of them in the order of the object names, cleared only when
/// no source has any, and nothing of a flag set file whose name an earlier source holds.
fn two_sources() -> Telling {
    let flag = |key: &str, unknown: usize| {
        (0..unknown).fold(
            format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"),
            |text, n| format!("{text}  x{n:02}: 1\n"),
        )
    };
    let logged = |file: &str, key: &str, count: usize| -> Vec<String> {
        (0..count)
            .map(|n| {
                format!(
                    "control/{file}: {key}.<name on line {} column 3>",
                    n.saturating_add(4)
                )
            })
            .collect()
    };
    let both = [logged("flags2.yaml", "g", 8), logged("flags1.yaml", "f", 2)].concat();
    Telling {
        prefixes: &["one/", "two/"],
        files: vec![
            ("one/s.yaml", set("s", "flags1.yaml")),
            ("two/t.yaml", set("t", "flags2.yaml")),
            ("flags1.yaml", flag("f", 7)),
            ("flags2.yaml", flag("g", 8)),
        ],
        passes: vec![
            (
                vec![],
                warned(15, "control/flags2.yaml, control/flags1.yaml", &both),
            ),
            // one source is fixed
            (
                vec![("flags1.yaml", flag("f", 0))],
                warned(8, "control/flags2.yaml", &logged("flags2.yaml", "g", 8)),
            ),
            // both are fixed
            (
                vec![("flags2.yaml", flag("g", 0))],
                vec![CLEARED.to_owned()],
            ),
            // the second takes the name of the first
            (
                vec![
                    ("two/t.yaml", set("s", "flags2.yaml")),
                    ("flags2.yaml", flag("g", 3)),
                ],
                vec![],
            ),
        ],
    }
}

/// `relaycore.unknownFields` (`TestCore_UnknownFields`, `logspam_test.go`): the unknown keys of the flag files are told
/// once for a kind when the count or the paths change, in the order of the object names, ten paths at most, never a
/// value; a kind that has none again tells that it is cleared; a pass that changes nothing tells nothing. The lines are
/// what the Go relay logged for these files (the object names are hashes of the place and the content, so they are
/// the same in both).
#[rstest]
#[case::of_one_source_once_per_change_and_once_when_cleared(one_source())]
#[case::of_two_sources_together(two_sources())]
#[tokio::test]
async fn loader_pass_tells_unknown_keys(#[case] telling: Telling) {
    let dir = tempfile::tempdir().unwrap();
    let write = |path: &str, text: &str| {
        let target = dir.path().join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    };
    for (path, text) in &telling.files {
        write(path, text);
    }
    let mut sources = String::new();
    for prefix in telling.prefixes {
        writeln!(sources, "    - {{connection: control, prefix: {prefix}}}").unwrap();
    }
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  sources:\n{sources}",
        dir.path().display()
    );
    let parts = Box::pin(from_bootstrap(
        &semaffore_testhelpers::bootstrap(&yaml).unwrap(),
        &|_| None,
    ))
    .await
    .unwrap();
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        parts.loader,
        parts.sources,
        Arc::new(Registry::default()),
        Arc::new(Status::new()),
    ));
    let sink = crate::capture();
    let mut seen = 0_usize;
    for (number, (writes, want)) in telling.passes.into_iter().enumerate() {
        for (path, text) in writes {
            write(path, &text);
        }
        loader.pass().await;
        let lines = unknown_lines(&sink);
        seen = seen.saturating_add(usize::from(!want.is_empty()));
        assert_eq!(lines.len(), seen, "pass {number}: {lines:?}");
        for piece in &want {
            assert!(
                lines[seen.saturating_sub(1)].contains(piece.as_str()),
                "pass {number}: {piece}: {lines:?}"
            );
        }
    }
    assert!(!sink.text().contains("bogusRule: 2"), "no value is logged");
}

#[tokio::test]
async fn flag_sets_load_independently_and_the_first_wins() {
    let files = vec![
        ("flagsets/a-tenant.yaml", tenant_set()),
        ("flagsets/b-broken.yaml", "not: [a set file".to_owned()),
        (
            "flagsets/c-missing-flags.yaml",
            format!(
                "name: c\napiKeys: [{}]\nflags:\n  - key: nowhere.yaml\n",
                word_of("other")
            ),
        ),
        // the same name and the same key as the first: it wins both
        (
            "flagsets/d-twin.yaml",
            format!(
                "name: tenant\napiKeys: [{}]\nflags:\n  - key: flags-b.yaml\n",
                word_of(TENANT)
            ),
        ),
        // the same name again, naming a flag file that is not there: it takes nothing from the first
        (
            "flagsets/e-twin-missing.yaml",
            format!(
                "name: tenant\napiKeys: [{}]\nflags:\n  - key: nowhere-either.yaml\n",
                word_of(TENANT)
            ),
        ),
        ("flags-a.yaml", FLAGS_A.to_owned()),
        (
            "flags-b.yaml",
            "twin:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n".to_owned(),
        ),
    ];
    let mut prepared = Rig::prepare(&files, "").await;
    let report = prepared.loader.pass().await;
    assert_eq!(
        report.sets, 1,
        "tenant; the broken file, the twin and c (its only flag file is missing, nothing to serve: \
         `TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers`) are not sets"
    );
    let snapshot = prepared.registry.load();
    assert_eq!(
        snapshot.resolve(&word_of(TENANT)).map(|s| s.flags.len()),
        Some(9)
    );
    assert!(snapshot.resolve(&word_of("other")).is_none());
    assert_eq!(prepared.status.readiness(), Readiness::Ready("degraded"));
}

#[tokio::test]
async fn a_source_that_was_never_read_keeps_the_relay_unready() {
    let down: Arc<dyn Source> = Arc::new(FailingSource::default());
    let sources: BTreeMap<String, Arc<dyn Source>> = BTreeMap::from([("down".to_owned(), down)]);
    let cfg = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "down".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        default_set: None,
    };
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let mut loader =
        semaffore_testhelpers::Steps::new(Loader::new(cfg, sources, registry, Arc::clone(&status)));
    assert_eq!(status.readiness(), Readiness::NotReady("starting"));
    let report = loader.pass().await;
    assert_eq!(report.failures, 1);
    assert_eq!(
        status.readiness(),
        Readiness::NotReady("flag-source-unread")
    );
}

/// semaphore: the interval with its jitter, doubled for each failed pass up to the cap; with `jitter: 0` every wait is
/// exact, the backoff too.
#[rstest]
#[case::middle(0.1, 0, 0.5, 60_000)]
#[case::low_jitter(0.1, 0, 0.0, 54_000)]
#[case::high_jitter(0.1, 0, 1.0, 66_000)]
#[case::first_failure_full(0.1, 1, 1.0, 120_000)]
#[case::first_failure_floor(0.1, 1, 0.0, 60_000)]
#[case::second_failure(0.1, 2, 1.0, 240_000)]
#[case::capped(0.1, 3, 1.0, 300_000)]
#[case::capped_floor(0.1, 9, 0.0, 150_000)]
#[case::no_jitter_no_failure(0.0, 0, 0.0, 60_000)]
#[case::no_jitter_first_failure(0.0, 1, 0.0, 120_000)]
#[case::no_jitter_second_failure(0.0, 2, 0.0, 240_000)]
#[case::no_jitter_capped(0.0, 3, 0.0, 300_000)]
fn poll_settings_delay(
    #[case] jitter: f64,
    #[case] failures: u32,
    #[case] unit: f64,
    #[case] want: u128,
) {
    let settings = PollSettings {
        interval: Duration::from_secs(60),
        jitter,
        backoff_max: Duration::from_secs(300),
    };
    assert_eq!(settings.delay(failures, unit).as_millis(), want);
}

#[test]
fn poll_settings_from_no_bootstrap_block() {
    let defaults = PollSettings::from_bootstrap(None);
    assert_eq!(
        (defaults.interval, defaults.jitter),
        (Duration::from_secs(60), 0.1)
    );
}

/// A waiter that the test drives: each tick releases one wait.
struct Ticks(Mutex<mpsc::Receiver<()>>);

impl Waiter for Ticks {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.0.lock().await.recv().await;
        })
    }
}

#[tokio::test]
async fn the_poll_loop_applies_changes_one_tick_at_a_time() {
    let prepared = Rig::prepare(&standard_files(), "").await;
    let (registry, status, dir) = (
        Arc::clone(&prepared.registry),
        Arc::clone(&prepared.status),
        prepared.dir,
    );
    let (tick, ticks) = mpsc::channel(1);
    let (stop, stopped) = watch::channel(false);
    let mut passes = status.subscribe();
    let task = tokio::spawn(async move {
        let waiter: Arc<dyn Waiter> = Arc::new(Ticks(Mutex::new(ticks)));
        let polling = Polling {
            loader: prepared.loader.into_loader(),
            settings: PollSettings::default(),
            waiter,
            spread: Spread::new(7),
            stop: stopped,
        };
        Box::pin(run_refreshable(polling, None)).await;
    });
    passes.wait_for(|n| *n >= 1).await.unwrap();
    assert_eq!(
        registry
            .load()
            .resolve(&word_of(TENANT))
            .map(|s| s.flags.len()),
        Some(9)
    );
    std::fs::write(
        dir.path().join("flags-a.yaml"),
        "only:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n",
    )
    .unwrap();
    // nothing changes until the tick
    assert_eq!(
        registry
            .load()
            .resolve(&word_of(TENANT))
            .map(|s| s.flags.len()),
        Some(9)
    );
    tick.send(()).await.unwrap();
    passes.wait_for(|n| *n >= 2).await.unwrap();
    assert_eq!(
        registry
            .load()
            .resolve(&word_of(TENANT))
            .map(|s| s.flags.len()),
        Some(1)
    );
    stop.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn queries_are_parsed_at_load_and_not_by_requests_or_unchanged_passes() {
    let mut rig = Rig::start(&standard_files(), "").await;
    let loaded = rig.loader.stats().queries_parsed;
    assert!(
        loaded > 0,
        "the flag file has rules, they were parsed at load"
    );
    let key = word_of(TENANT);
    for _ in 0..50 {
        let response = rig
            .client
            .post(rig.url("/ofrep/v1/evaluate/flags"))
            .header("X-API-Key", &key)
            .header("Content-Type", "application/json")
            .body(r#"{"context":{"targetingKey":"someone"}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
    }
    assert_eq!(
        rig.loader.stats().queries_parsed,
        loaded,
        "requests parse nothing"
    );
    rig.loader.pass().await;
    assert_eq!(
        rig.loader.stats().queries_parsed,
        loaded,
        "an unchanged pass parses nothing"
    );
    std::fs::write(
        rig.dir.path().join("flags-a.yaml"),
        "only:\n  variations: {a: 1, b: 2}\n  defaultRule: {name: d, variation: a}\n  targeting:\n    - {name: r, query: 'k eq 1', variation: b}\n",
    )
    .unwrap();
    rig.loader.pass().await;
    assert_eq!(
        rig.loader.stats().queries_parsed,
        loaded + 1,
        "a changed file parses its own queries"
    );
    rig.stop().await;
}
