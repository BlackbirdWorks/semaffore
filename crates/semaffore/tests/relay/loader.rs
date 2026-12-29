//! The loader and the poll loop.

use rstest::rstest;
use semaffore_testhelpers::FailingSource;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore_core::{
    BoxFuture, Loader, LoaderConfig, PollSettings, Polling, Readiness, Registry, SetSource, Source,
    Spread, Status, Waiter, run_refreshable,
};
use tokio::sync::{Mutex, mpsc, watch};

use crate::{
    FLAGS_A, Rig, TENANT, decode, from_bootstrap::from_bootstrap, standard_files, tenant_set,
};

fn flags_of(rig: &Rig, key: &str) -> Vec<String> {
    rig.registry
        .load()
        .resolve(&decode(key))
        .map_or_else(Vec::new, |s| s.flags.keys().cloned().collect())
}

/// One invalid flag refuses the whole flag file (`flagcheck.Error`); the only file of the flag set is gone with it, so
/// the set is absent (its key answers 401). `onError: bogus` is not a finding and serves everything.
#[tokio::test]
async fn one_invalid_flag_refuses_the_whole_file() {
    struct Case {
        name: &'static str,
        bad: &'static str,
        want_flags: usize,
    }
    let cases = [
        Case {
            name: "default rule names an unknown variation",
            bad: "{variations: {a: 1, b: 2}, defaultRule: {variation: zzz}}",
            want_flags: 0,
        },
        Case {
            name: "variations of mixed types",
            bad: "{variations: {a: 1, b: \"x\"}, defaultRule: {variation: a}}",
            want_flags: 0,
        },
        Case {
            name: "a query that does not parse",
            bad: "{variations: {a: 1, b: 2}, targeting: [{query: 'size gt 10 and', variation: b}], defaultRule: {variation: a}}",
            want_flags: 0,
        },
        Case {
            name: "a null variation",
            bad: "{variations: {a: 1, b: ~}, defaultRule: {variation: a}}",
            want_flags: 0,
        },
        Case {
            name: "trackEvents that is not a boolean",
            bad: "{trackEvents: maybe, variations: {a: 1, b: 2}, defaultRule: {variation: a}}",
            want_flags: 0,
        },
        Case {
            name: "a flag-level onError is not a key of the flag and is not rejected",
            bad: "{onError: bogus, variations: {a: 1, b: 2}, defaultRule: {variation: a}}",
            want_flags: 10,
        },
    ];
    for case in cases {
        let broken = format!("{FLAGS_A}broken-flag: {}\n", case.bad);
        let files = vec![
            ("flagsets/tenant.yaml", tenant_set()),
            ("flags-a.yaml", broken),
        ];
        let rig = Rig::start(&files, "").await;
        assert_eq!(
            flags_of(&rig, TENANT).len(),
            case.want_flags,
            "{}",
            case.name
        );
        rig.stop().await;
    }
}

#[tokio::test]
async fn an_unparsable_file_keeps_the_last_good_state() {
    let mut rig = Rig::start(&standard_files(), "").await;
    assert_eq!(flags_of(&rig, TENANT).len(), 9);
    std::fs::write(
        rig.dir.path().join("flags-a.yaml"),
        "this: [is not a flag file",
    )
    .unwrap();
    let report = rig.loader.pass().await;
    assert_eq!(
        flags_of(&rig, TENANT).len(),
        9,
        "last good flags are served"
    );
    assert_eq!(report.failures, 1);
    // the same bad content is not counted again
    assert_eq!(rig.loader.pass().await.failures, 0);
    // a good file replaces them
    std::fs::write(
        rig.dir.path().join("flags-a.yaml"),
        "only:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n",
    )
    .unwrap();
    rig.loader.pass().await;
    assert_eq!(flags_of(&rig, TENANT), vec!["only".to_owned()]);
    rig.stop().await;
}

/// `polling/load.go`: an object of zero bytes is the transient problem "the object is empty": the last good content
/// stays, nothing counts as a store failure, and a set whose only object is empty is not served. The same holds for a
/// flag set file. A file of blank lines is a file with no flags and is served.
#[tokio::test]
async fn a_zero_byte_object_is_refused_and_the_last_good_state_kept() {
    struct First {
        name: &'static str,
        input: Vec<(&'static str, String)>,
    }
    struct Case {
        name: &'static str,
        path: &'static str,
        first: &'static str,
        want_first: usize,
        want_after_empty: usize,
    }
    let cases = [
        Case {
            name: "empty flag file after a good one",
            path: "flags-a.yaml",
            first: "",
            want_first: 9,
            want_after_empty: 9,
        },
        Case {
            name: "empty flag set file after a good one",
            path: "flagsets/tenant.yaml",
            first: "",
            want_first: 9,
            want_after_empty: 9,
        },
        Case {
            name: "blank lines are a file with no flags",
            path: "flags-a.yaml",
            first: "\n\n",
            want_first: 9,
            want_after_empty: 0,
        },
    ];
    for case in cases {
        let mut rig = Rig::start(&standard_files(), "").await;
        assert_eq!(
            flags_of(&rig, TENANT).len(),
            case.want_first,
            "{}",
            case.name
        );
        std::fs::write(rig.dir.path().join(case.path), case.first).unwrap();
        let report = rig.loader.pass().await;
        assert_eq!(report.failures, 0, "{}: not a store failure", case.name);
        assert_eq!(
            flags_of(&rig, TENANT).len(),
            case.want_after_empty,
            "{}",
            case.name
        );
        rig.stop().await;
    }
    for First { name, input } in [
        First {
            name: "empty flag file at the first pass",
            input: vec![
                ("flagsets/tenant.yaml", tenant_set()),
                ("flags-a.yaml", String::new()),
            ],
        },
        First {
            name: "empty flag set file at the first pass",
            input: vec![
                ("flagsets/tenant.yaml", String::new()),
                ("flags-a.yaml", FLAGS_A.to_owned()),
            ],
        },
    ] {
        let rig = Rig::start(&input, "").await;
        assert!(flags_of(&rig, TENANT).is_empty(), "{name}");
        rig.stop().await;
    }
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

/// `relaycore.unknownFields` (`TestCore_UnknownFields`, `logspam_test.go`): the unknown keys of the flag files are told
/// once for a kind when the count or the paths change, in the order of the object names, ten paths at most, never a
/// value; a kind that has none again tells that it is cleared; a pass that changes nothing tells nothing. The rows are
/// what the Go relay logged for these files (the object names are hashes of the place and the content, so they are
/// the same in both).
#[tokio::test]
async fn unknown_keys_are_told_once_per_change_and_once_when_cleared() {
    struct Case {
        name: &'static str,
        input: Vec<(&'static str, String)>,
        want: Vec<String>,
    }
    let key = decode("azE=");
    let files = vec![
        ("flagsets/s.yaml", UNKNOWN_SET.replace("KEY", &key)),
        ("flags.yaml", UNKNOWN_F1.to_owned()),
        ("a/flags2.yaml", UNKNOWN_F2.to_owned()),
    ];
    let sink = crate::capture();
    let mut rig = Rig::start(&files, "").await;
    let first = [
        f1_paths(),
        vec![format!("{UNKNOWN_F2_FILE}: g.<name on line 4 column 3>")],
    ]
    .concat();
    let lines = unknown_lines(&sink);
    assert_eq!(lines.len(), 1, "the first read: {lines:?}");
    let both_files = format!("{UNKNOWN_F1_FILE}, {UNKNOWN_F2_FILE}");
    for piece in warned(6, &both_files, &first) {
        assert!(lines[0].contains(&piece), "the first read: {piece}");
    }
    let many_file = format!(
        "g:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n{}",
        (0..14).fold(String::new(), |text, n| format!("{text}  x{n:02}: 1\n"))
    );
    let capped = [
        f1_paths(),
        (0..5)
            .map(|n| format!("{UNKNOWN_F2_FILE}: g.<name on line {} column 3>", n + 4))
            .collect(),
    ]
    .concat();
    let moved = [
        f1_paths(),
        vec![format!("{UNKNOWN_F2_FILE}: g.<name on line 4 column 3>")],
    ]
    .concat();
    // each step: what is written, and the pieces of the one line it tells (none: nothing is told)
    let steps = [
        Case {
            name: "the same content again",
            input: vec![("flags.yaml", UNKNOWN_F1.to_owned())],
            want: vec![],
        },
        Case {
            name: "a path changes and the count stays",
            input: vec![("a/flags2.yaml", UNKNOWN_F2.replace("zzz", "yyy"))],
            want: warned(6, &both_files, &moved),
        },
        Case {
            name: "the flag files are clean",
            input: vec![
                ("flags.yaml", UNKNOWN_CLEAN.to_owned()),
                ("a/flags2.yaml", UNKNOWN_F2.replace("  zzz: 1\n", "")),
            ],
            want: vec!["unknown fields cleared in flag files and segments files".to_owned()],
        },
        Case {
            name: "nineteen keys, ten paths",
            input: vec![
                ("a/flags2.yaml", many_file),
                ("flags.yaml", UNKNOWN_F1.to_owned()),
            ],
            want: warned(19, &both_files, &capped),
        },
    ];
    let mut seen = 1;
    for Case { name, input, want } in steps {
        for (path, text) in input {
            std::fs::write(rig.dir.path().join(path), text).unwrap();
        }
        rig.loader.pass().await;
        let lines = unknown_lines(&sink);
        let now = lines.get(seen..).unwrap_or_default();
        assert_eq!(
            now.len(),
            usize::from(!want.is_empty()),
            "{name}: {lines:?}"
        );
        for piece in &want {
            assert!(
                now[0].contains(piece.as_str()),
                "{name}: {piece} in {}",
                now[0]
            );
        }
        seen = lines.len();
    }
    assert!(!sink.text().contains("bogusRule: 2"), "no value is logged");
    rig.stop().await;
}

/// A public flag set file named `name` over the flag file `file`.
fn set(name: &str, file: &str) -> String {
    format!("name: {name}\npublic: true\nflags:\n  - key: {file}\n")
}

/// Two flag set sources tell one report for both, as the Go relay with these files: the counts summed, ten paths over
/// all of them in the order of the object names, cleared only when no source has any, and nothing of a flag set file
/// whose name an earlier source holds.
#[tokio::test]
async fn unknown_keys_of_two_sources_are_told_together() {
    struct Case {
        name: &'static str,
        input: Vec<(&'static str, String)>,
        want: Vec<String>,
    }
    let flag = |key: &str, unknown: usize| {
        (0..unknown).fold(
            format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"),
            |text, n| format!("{text}  x{n:02}: 1\n"),
        )
    };
    let logged = |file: &str, key: &str, count: usize| -> Vec<String> {
        (0..count)
            .map(|n| format!("control/{file}: {key}.<name on line {} column 3>", n + 4))
            .collect()
    };
    let dir = tempfile::tempdir().unwrap();
    let write = |path: &str, text: &str| {
        let target = dir.path().join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    };
    write("one/s.yaml", &set("s", "flags1.yaml"));
    write("two/t.yaml", &set("t", "flags2.yaml"));
    write("flags1.yaml", &flag("f", 7));
    write("flags2.yaml", &flag("g", 8));
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: one/}}\n    - {{connection: control, prefix: two/}}\n",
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
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    ));
    let sink = crate::capture();

    let both = [logged("flags2.yaml", "g", 8), logged("flags1.yaml", "f", 2)].concat();
    let steps = [
        Case {
            name: "both sources have unknown keys",
            input: vec![],
            want: warned(15, "control/flags2.yaml, control/flags1.yaml", &both),
        },
        Case {
            name: "one source is fixed",
            input: vec![("flags1.yaml", flag("f", 0))],
            want: warned(8, "control/flags2.yaml", &logged("flags2.yaml", "g", 8)),
        },
        Case {
            name: "both are fixed",
            input: vec![("flags2.yaml", flag("g", 0))],
            want: vec!["unknown fields cleared in flag files and segments files".to_owned()],
        },
        Case {
            name: "the second takes the name of the first",
            input: vec![
                ("two/t.yaml", set("s", "flags2.yaml")),
                ("flags2.yaml", flag("g", 3)),
            ],
            want: vec![],
        },
    ];
    let mut seen = 0;
    for Case { name, input, want } in steps {
        for (path, text) in input {
            write(path, &text);
        }
        loader.pass().await;
        let lines = unknown_lines(&sink);
        if want.is_empty() {
            assert_eq!(lines.len(), seen, "{name}: {lines:?}");
            continue;
        }
        seen += 1;
        assert_eq!(lines.len(), seen, "{name}: {lines:?}");
        for piece in want {
            assert!(
                lines[seen - 1].contains(&piece),
                "{name}: {piece}: {lines:?}"
            );
        }
    }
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
                decode("b3RoZXI=")
            ),
        ),
        // the same name and the same key as the first: it wins both
        (
            "flagsets/d-twin.yaml",
            format!(
                "name: tenant\napiKeys: [{}]\nflags:\n  - key: flags-b.yaml\n",
                decode(TENANT)
            ),
        ),
        // the same name again, naming a flag file that is not there: it takes nothing from the first
        (
            "flagsets/e-twin-missing.yaml",
            format!(
                "name: tenant\napiKeys: [{}]\nflags:\n  - key: nowhere-either.yaml\n",
                decode(TENANT)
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
        snapshot.resolve(&decode(TENANT)).map(|s| s.flags.len()),
        Some(9)
    );
    assert!(snapshot.resolve(&decode("b3RoZXI=")).is_none());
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
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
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

#[test]
fn the_delay_has_interval_jitter_and_backoff() {
    let settings = PollSettings {
        interval: Duration::from_secs(60),
        jitter: 0.1,
        backoff_max: Duration::from_secs(300),
    };
    let rows = [
        ("middle", 0, 0.5, 60_000),
        ("low jitter", 0, 0.0, 54_000),
        ("high jitter", 0, 1.0, 66_000),
        ("first failure, full", 1, 1.0, 120_000),
        ("first failure, floor", 1, 0.0, 60_000),
        ("second failure", 2, 1.0, 240_000),
        ("capped", 3, 1.0, 300_000),
        ("capped, floor", 9, 0.0, 150_000),
    ];
    for (name, failures, unit, millis) in rows {
        let got = settings.delay(failures, unit).as_millis();
        assert_eq!(got, millis, "{name}");
    }
    let defaults = PollSettings::from_bootstrap(None);
    assert_eq!(
        (defaults.interval, defaults.jitter),
        (Duration::from_secs(60), 0.1)
    );
}

/// semaphore: with `jitter: 0` every wait is exact, the backoff after a failed pass too.
#[rstest]
#[case::no_failure(0, 60_000)]
#[case::first_failure(1, 120_000)]
#[case::second_failure(2, 240_000)]
#[case::capped(3, 300_000)]
fn with_no_jitter_the_delay_is_exact(#[case] failures: u32, #[case] millis: u128) {
    let exact = PollSettings {
        interval: Duration::from_secs(60),
        jitter: 0.0,
        backoff_max: Duration::from_secs(300),
    };
    assert_eq!(exact.delay(failures, 0.0).as_millis(), millis);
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
            .resolve(&decode(TENANT))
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
            .resolve(&decode(TENANT))
            .map(|s| s.flags.len()),
        Some(9)
    );
    tick.send(()).await.unwrap();
    passes.wait_for(|n| *n >= 2).await.unwrap();
    assert_eq!(
        registry
            .load()
            .resolve(&decode(TENANT))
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
    let key = decode(TENANT);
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

/// `pass.go`: a prefix listing skips a key that ends in `/` and a key whose name starts with a dot, for flag set files
/// and for flag files; a key that is named is read (`contains`).
#[tokio::test]
async fn a_hidden_key_of_a_prefix_listing_is_not_read() {
    struct Case {
        name: &'static str,
        files: Vec<(&'static str, String)>,
        want_tenant: usize,
    }
    let by_prefix = |flags_entry: &str| format!("apiKeys: [{}]\nflags:\n  - {flags_entry}\n", "k1");
    let _ = by_prefix;
    let cases = [
        Case {
            name: "a dot set file under the set prefix",
            files: vec![
                ("flagsets/.tenant.yaml", tenant_set()),
                ("flags-a.yaml", FLAGS_A.to_owned()),
            ],
            want_tenant: 0,
        },
        Case {
            name: "a dot flag file under a flag prefix",
            files: vec![
                (
                    "flagsets/tenant.yaml",
                    tenant_set().replace("key: flags-a.yaml", "prefix: fl/"),
                ),
                ("fl/.hidden.yaml", FLAGS_A.to_owned()),
            ],
            want_tenant: 0,
        },
        Case {
            name: "a visible flag file under a flag prefix",
            files: vec![
                (
                    "flagsets/tenant.yaml",
                    tenant_set().replace("key: flags-a.yaml", "prefix: fl/"),
                ),
                ("fl/shown.yaml", FLAGS_A.to_owned()),
            ],
            want_tenant: 9,
        },
    ];
    for case in cases {
        let rig = Rig::start(&case.files, "").await;
        assert_eq!(
            flags_of(&rig, TENANT).len(),
            case.want_tenant,
            "{}",
            case.name
        );
        rig.stop().await;
    }
}

/// `pass_test.go`: "a flag set file over its limit" (1 MiB, the set is not served) and "a flag file over its limit"
/// (16 MiB, a 10 MiB file is served).
#[tokio::test]
async fn set_files_and_flag_files_have_their_own_limits() {
    struct Case {
        name: &'static str,
        set_padding: usize,
        flag_padding: usize,
        want_flags: usize,
    }
    const MIB: usize = 1 << 20;
    let cases = [
        Case {
            name: "a flag set file over its limit",
            set_padding: 2 * MIB,
            flag_padding: 0,
            want_flags: 0,
        },
        Case {
            name: "a flag set file under its limit",
            set_padding: MIB / 2,
            flag_padding: 0,
            want_flags: 9,
        },
        Case {
            name: "a flag file of 10 MiB is under its limit",
            set_padding: 0,
            flag_padding: 10 * MIB,
            want_flags: 9,
        },
        Case {
            name: "a flag file over its limit",
            set_padding: 0,
            flag_padding: 17 * MIB,
            want_flags: 0,
        },
    ];
    for case in cases {
        let set = format!("{}# {}\n", tenant_set(), "x".repeat(case.set_padding));
        let flags = format!("{FLAGS_A}# {}\n", "x".repeat(case.flag_padding));
        let files = vec![("flagsets/tenant.yaml", set), ("flags-a.yaml", flags)];
        let rig = Rig::start(&files, "").await;
        assert_eq!(
            flags_of(&rig, TENANT).len(),
            case.want_flags,
            "{}",
            case.name
        );
        rig.stop().await;
    }
}

/// `consumer_test.go` "a bad flag set name is invalid", and `flagspec.validateAPIKeys`: an invalid or reserved name and
/// an empty or repeated API key make the flag set file a problem of that file.
#[tokio::test]
async fn invalid_names_and_api_keys_refuse_the_flag_set_file() {
    struct Case {
        name: &'static str,
        file: &'static str,
        set: String,
        want_flags: usize,
    }
    let flags = "flags:\n  - key: flags-a.yaml\n";
    let cases = [
        Case {
            name: "a bad flag set name is invalid",
            file: "flagsets/tenant.yaml",
            set: format!("name: Bad_Name!\napiKeys: [k1]\n{flags}"),
            want_flags: 0,
        },
        Case {
            name: "the name default is reserved",
            file: "flagsets/tenant.yaml",
            set: format!("name: default\napiKeys: [k1]\n{flags}"),
            want_flags: 0,
        },
        Case {
            name: "a bad file stem without a name",
            file: "flagsets/Tenant_X.yaml",
            set: format!("apiKeys: [k1]\n{flags}"),
            want_flags: 0,
        },
        Case {
            name: "a duplicate API key",
            file: "flagsets/tenant.yaml",
            set: format!("apiKeys: [k1, k1]\n{flags}"),
            want_flags: 0,
        },
        Case {
            name: "an empty API key",
            file: "flagsets/tenant.yaml",
            set: format!("apiKeys: [\"\", k1]\n{flags}"),
            want_flags: 0,
        },
        Case {
            name: "a valid file",
            file: "flagsets/tenant.yaml",
            set: format!("apiKeys: [k1]\n{flags}"),
            want_flags: 9,
        },
    ];
    for case in cases {
        let files = vec![(case.file, case.set), ("flags-a.yaml", FLAGS_A.to_owned())];
        let rig = Rig::start(&files, "").await;
        let served = rig
            .registry
            .load()
            .resolve("k1")
            .map_or(0, |s| s.flags.len());
        assert_eq!(served, case.want_flags, "{}", case.name);
        rig.stop().await;
    }
}
