//! `semaffore check` through the built binary: one row for each class of problem, and the same files given to the
//! loader of the relay, which must accept what the command accepts and refuse what it refuses.

#![cfg(test)]

#[path = "common/refused_exporters.rs"]
pub mod refused_exporters;
#[path = "common/refused_s3.rs"]
pub mod refused_s3;

use semaffore_testhelpers::write_file;
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use semaffore::app;
use semaffore::wire::{from_bootstrap, offline_rules};
use semaffore_config::{Bootstrap, Flags, Overrides, SegmentsDocument, SetFile};
use semaffore_core::{Loader, Registry, Schedule, Spread, Status, TimerWaiter, Waiter, run_lanes};
use semaffore_otel::Variables;
use semaffore_testhelpers::{clear_environment, install_logs, scaled};
use tokio::sync::watch;

const BOOTSTRAP: &str = "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";
const PUBLIC: &str = "public: true\n";
const FLAG: &str = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";
/// `marker-key-zq81`
const MARKER_B64: &str = "bWFya2VyLWtleS16cTgx";
/// `key-of-a`
const KEY_A_B64: &str = "a2V5LW9mLWE=";
/// `key-of-b`
const KEY_B_B64: &str = "a2V5LW9mLWI=";
/// The words the start logs, which a check must say too.
const DEFINED_TWICE: &str = "a segment name is defined twice";
const UNDEFINED_SEGMENT: &str = "the rule uses a segment that is not defined: it matches nobody";
const REJECTED_DEFINITIONS: &str = "dynamic segment definitions rejected: the connections cannot serve them, the others are applied";
/// A flag whose rule names the segment `beta`.
const RULED: &str = "f:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {query: 'targetingKey in segment(\"beta\")', variation: b}\n  defaultRule: {variation: a}\n";
const GUARD: Duration = Duration::from_secs(20);

fn decoded(key: &str) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(key)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn marker() -> String {
    decoded(MARKER_B64)
}

struct Ran {
    code: Option<i32>,
    out: String,
    err: String,
}

fn run(args: &[&str]) -> Ran {
    run_with_variables(args, &[])
}

fn run_with_variables(args: &[&str], variables: &[(&str, &str)]) -> Ran {
    let output = clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
        .envs(variables.iter().copied())
        .arg("check")
        .args(args)
        .output()
        .unwrap();
    Ran {
        code: output.status.code(),
        out: String::from_utf8(output.stdout).unwrap(),
        err: String::from_utf8(output.stderr).unwrap(),
    }
}

/// Whether the relay, its parts wired from the bootstrap file and its lanes run as the start runs them, serves every
/// flag set file with no problem; then each problem as `/info` lists it, and what it logged.
async fn relay_accepts(bootstrap: &str, set_files: usize) -> (bool, Vec<String>, String) {
    let logs = semaffore_testhelpers::capture_logs();
    let bootstrap = Bootstrap::from_yaml_with(bootstrap, &Overrides::default()).unwrap();
    let parts = from_bootstrap(&bootstrap, &|_| None, None).await.unwrap();
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::guarded(Vec::new(), Arc::clone(&status)));
    let loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(parts.segment_setup)
    .with_max_objects(parts.max_objects)
    .with_refused_span_headers(&parts.refused_span_headers);
    let (stop, stopped) = watch::channel(false);
    let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    let schedule = Schedule {
        settings: parts.poll,
        waits: (Arc::clone(&waiter), waiter),
        spread: Spread::new(1),
    };
    let running = tokio::spawn(run_lanes(loader, schedule, stopped, None, None));
    let mut passes = status.subscribe();
    tokio::time::timeout(scaled(GUARD), passes.wait_for(|passes| *passes >= 1))
        .await
        .unwrap()
        .unwrap();
    let invalid = status.report().place.invalid.clone();
    let accepts = invalid.is_empty() && registry.load().sets().count() == set_files;
    stop.send_replace(true);
    running.await.unwrap();
    // each as `/info` lists it
    let lines = invalid
        .iter()
        .map(|file| format!("error: {}: {}", file.file, file.reason))
        .collect();
    (accepts, lines, logs.text())
}

/// The flags or segments object that a line of `/info` blames for a refused flag set.
fn object_of(line: &str) -> Option<&str> {
    let (_, rest) = line
        .split_once(": flags control/")
        .or_else(|| line.split_once(": segments control/"))?;
    rest.split_once(": ").map(|(key, _)| key)
}

struct Case {
    name: &'static str,
    files: Vec<(&'static str, String)>,
    code: i32,
    // each is a part of one line of standard error
    err: &'static [&'static str],
}

fn set(keys: &str, flags: &str) -> String {
    format!("{keys}flags:\n  - key: {flags}\n")
}

fn one(flags: &str) -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/a.yaml", set(PUBLIC, "flags/a.yaml")),
        ("flags/a.yaml", flags.to_owned()),
    ]
}

fn two(first: (&str, &str), second: (&str, &str)) -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/a.yaml", set(first.0, "flags/a.yaml")),
        ("flagsets/b.yaml", set(second.0, "flags/b.yaml")),
        ("flags/a.yaml", first.1.to_owned()),
        ("flags/b.yaml", second.1.to_owned()),
    ]
}

fn file_cases() -> Vec<Case> {
    let marker = marker();
    vec![
        Case {
            name: "valid",
            files: one(FLAG),
            code: 0,
            err: &[],
        },
        Case {
            name: "unknown key of a flag is a warning",
            files: one(&format!("{FLAG}  colour: red\n")),
            code: 0,
            err: &["warning: flags/a.yaml: unknown key f.colour is ignored"],
        },
        Case {
            name: "every finding of every flag, with line and path",
            files: one("f:\n  variations: {a: 1}\ng:\n  defaultRule: {variation: a}\n"),
            code: 1,
            err: &[
                "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: flags/a.yaml: line 3: g.variations: no variation available (named by flagsets/a.yaml)",
            ],
        },
        Case {
            name: "a flag file that does not fit the model",
            files: one("f:\n  variations: 7\n"),
            code: 1,
            err: &["error: flags/a.yaml: f.variations: decode error at line 2"],
        },
        Case {
            name: "a flag set file with an unknown key",
            files: vec![("flagsets/a.yaml", "colour: red\n".to_owned())],
            code: 1,
            err: &[
                "error: control/flagsets/a.yaml: ",
                "unknown field `colour`, expected one of",
            ],
        },
        Case {
            name: "a value where a list of keys belongs is not shown",
            files: vec![(
                "flagsets/a.yaml",
                format!("apiKeys: \"q, expected {marker}\"\n"),
            )],
            code: 1,
            err: &["error: control/flagsets/a.yaml: yaml: apiKeys: wrong type at line 1"],
        },
        Case {
            name: "a segments file with an unknown apiVersion",
            files: vec![
                (
                    "flagsets/a.yaml",
                    format!(
                        "{}segments:\n  - key: segments/a.yaml\n",
                        set(PUBLIC, "flags/a.yaml")
                    ),
                ),
                ("flags/a.yaml", FLAG.to_owned()),
                ("segments/a.yaml", "apiVersion: other/v9\n".to_owned()),
            ],
            code: 1,
            err: &["error: segments/a.yaml: "],
        },
        Case {
            name: "a flag file that is not there",
            files: vec![("flagsets/a.yaml", set(PUBLIC, "flags/none.yaml"))],
            code: 1,
            err: &["error: flags/none.yaml: the object does not exist"],
        },
        Case {
            name: "an empty API key",
            files: vec![
                (
                    "flagsets/a.yaml",
                    set(&format!("apiKeys: [{marker}, '']\n"), "flags/a.yaml"),
                ),
                ("flags/a.yaml", FLAG.to_owned()),
            ],
            code: 1,
            err: &[
                "error: control/flagsets/a.yaml: yaml: apiKeys[1]: apiKeys must not contain an empty key",
            ],
        },
        Case {
            name: "a repeated API key",
            files: vec![
                (
                    "flagsets/a.yaml",
                    set(&format!("apiKeys: [{marker}, {marker}]\n"), "flags/a.yaml"),
                ),
                ("flags/a.yaml", FLAG.to_owned()),
            ],
            code: 1,
            err: &["duplicate of"],
        },
    ]
}

/// Flag set files that do not say who may read them, each told as `/info` lists it.
fn key_setting_cases() -> Vec<Case> {
    let refused = |name, keys: &str, err: &'static [&'static str]| Case {
        name,
        files: vec![
            ("flagsets/a.yaml", set(keys, "flags/a.yaml")),
            ("flags/a.yaml", FLAG.to_owned()),
        ],
        code: 1,
        err,
    };
    vec![
        refused(
            "neither API keys nor public",
            "",
            &[
                "error: control/flagsets/a.yaml: flag set has no API keys (add apiKeys or set public: true)",
            ],
        ),
        refused(
            "both API keys and public",
            &format!("public: true\napiKeys: [{}]\n", marker()),
            &["error: control/flagsets/a.yaml: public: true cannot be combined with apiKeys"],
        ),
        refused(
            "the reserved flag set name",
            "name: default\npublic: true\n",
            &[
                "error: control/flagsets/a.yaml: the flag set name \"default\" is the one of the flags section",
            ],
        ),
        refused(
            "an API key that is no string",
            "apiKeys: [123]\n",
            &[
                "error: control/flagsets/a.yaml: ",
                "apiKeys entries must be strings",
            ],
        ),
    ]
}

/// Text from a file is shown with its control characters escaped, so it cannot forge or hide a line.
fn terminal_cases() -> Vec<Case> {
    vec![Case {
        name: "a flag key with a line break and a terminal escape",
        files: vec![
            (
                "flagsets/a.yaml",
                set(&format!("apiKeys: [{}]\n", marker()), "flags/a.yaml"),
            ),
            (
                "flags/a.yaml",
                "\"a\\nwarning: forged\\e[2J\":\n  variations: {a: 1}\n".to_owned(),
            ),
        ],
        code: 1,
        err: &["a\\nwarning: forged\\u{1b}[2J.defaultRule: missing default rule"],
    }]
}

/// Every broken rule of a segment definition is told, as `flagspec.checkSegments` collects them.
fn definition_cases() -> Vec<Case> {
    let marker = marker();
    vec![
        Case {
            name: "every broken rule of one segment definition",
            files: vec![
                (
                    "flagsets/a.yaml",
                    format!("apiKeys: [{marker}]\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n"),
                ),
                ("flags/a.yaml", FLAG.to_owned()),
                (
                    "segs.yaml",
                    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: Beta, members: [u, u, ''], key: k, mode: lookup}\n  - {name: Gamma, connection: Main, layout: keys, version: {value: v, key: k}, lru: {maxEntries: 0, shards: 0}}\n"
                        .to_owned(),
                ),
            ],
            code: 1,
            err: &[
                "segments[0].name: not 1 to 64",
                "segments[0].mode: is for a dynamic segment",
                "segments[0].key: is for a dynamic segment",
                "segments[0].members[1]: is a duplicate",
                "segments[0].members[2]: is empty",
                "segments[1].name: not 1 to 64",
                "segments[1].connection: does not match",
                "segments[1].layout: the keys layout is lookup-only",
                "segments[1].version: value and key are mutually exclusive",
                "segments[1].lru: applies to lookup mode only",
                "segments[1].lru.maxEntries: must be at least 1",
                "segments[1].lru.shards: must be at least 1",
            ],
        },
        Case {
            name: "an unknown word of a segment hides no broken rule",
            files: vec![
                (
                    "flagsets/a.yaml",
                    format!("apiKeys: [{marker}]\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n"),
                ),
                ("flags/a.yaml", FLAG.to_owned()),
                (
                    "segs.yaml",
                    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: Beta, connection: main, mode: sometimes, layout: keys, onError: maybe}\n"
                        .to_owned(),
                ),
            ],
            code: 1,
            err: &[
                "segments[0].mode: decode error at line 4",
                "segments[0].onError: decode error at line 4",
                "segments[0].name: not 1 to 64",
            ],
        },
    ]
}

/// A file refused for what it is, and a key where a field name belongs.
fn refusal_cases() -> Vec<Case> {
    let marker = marker();
    vec![
        Case {
            name: "a refused variation value is told with its flag",
            files: one("f:\n  variations: {a: 2030-01-01, b: x}\n  defaultRule: {variation: a}\n"),
            code: 1,
            err: &[
                "error: flags/a.yaml: f.variations.a: invalid-value at line 2",
            ],
        },
        Case {
            name: "every fault of a flag file that does not decode",
            files: one(&format!(
                "f:\n  variations: {{a: 1}}\n  targeting: {marker}\ng:\n  variations: {{a: 1}}\n  targeting:\n    - disable: [{marker}]\n    - trackEvents: true\n      percentage: {marker}\n  defaultRule: {{variation: a}}\nh:\n  disable: {{x: {marker}}}\n"
            )),
            code: 1,
            err: &[
                "f.targeting: decode error at line 3",
                "g.targeting[0].disable: decode error at line 7",
                "g.targeting[1].percentage: decode error at line 9",
                "h.disable: decode error at line 12",
            ],
        },
        Case {
            name: "every fault of a flag set file that does not decode",
            files: vec![(
                "flagsets/a.yaml",
                format!("colour: red\nshape: {marker}\nflags: 1\n"),
            )],
            code: 1,
            err: &[
                "unknown field `colour`, expected one of",
                "unknown field `shape`, expected one of",
                "flags: invalid value",
            ],
        },
        Case {
            name: "every broken segment definition",
            files: vec![
                (
                    "flagsets/a.yaml",
                    format!("apiKeys: [{marker}]\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n"),
                ),
                ("flags/a.yaml", FLAG.to_owned()),
                (
                    "segs.yaml",
                    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: Beta, members: [u]}\n  - {name: gamma}\n"
                        .to_owned(),
                ),
            ],
            code: 1,
            err: &["segments[0].name: not 1 to 64", "segments[1]: needs a connection"],
        },
        Case {
            name: "a finding carries the line of its rule",
            files: one(
                "f:\n  variations: {a: 1}\n  targeting:\n    - query: a eq 1\n      variation: a\n    -\n    - query: a eq 2\n      variation: b\n  defaultRule:\n    variation: c\n",
            ),
            code: 1,
            err: &[
                "line 7: f.targeting[2]: invalid variation: it does not exist",
                "line 9: f.defaultRule: invalid variation: it does not exist",
            ],
        },
        Case {
            name: "a name written as a value is not shown",
            files: one(&format!(
                "f:\n  variations: {{a: 1}}\n  targeting:\n    - {{name: {marker}, query: 'a eq 1', variation: {marker}}}\n    - {{name: {marker}, query: 'a eq 1', variation: a}}\n  defaultRule:\n    progressiveRollout:\n      initial: {{variation: {marker}, date: 2026-01-01T00:00:00Z}}\n      end: {{variation: {marker}, date: 2026-02-01T00:00:00Z}}\ng:\n  variations: {{a: 1}}\n  defaultRule: {{percentage: {{{marker}: 100}}}}\nh:\n  variations: {{a: 1}}\n  defaultRule: {{percentage: {{{marker}: -1}}}}\n"
            )),
            code: 1,
            err: &[
                "f.targeting[0]: invalid variation: it does not exist",
                "f.targeting[1]: duplicated rule name",
                "f.defaultRule: invalid progressive rollout, end variation does not exist",
                "g.defaultRule: invalid percentage: a variation does not exist",
                "h.defaultRule: invalid percentage: negative, not finite or above 100",
            ],
        },
        Case {
            name: "an empty flag file",
            files: one(""),
            code: 1,
            err: &["error: flags/a.yaml: the object is empty"],
        },
        Case {
            name: "a flag file that is not named as YAML",
            files: vec![
                ("flagsets/a.yaml", set(PUBLIC, "flags/a.json")),
                ("flags/a.json", "f:\n  variations: {a: 1}\n".to_owned()),
            ],
            code: 1,
            err: &[
                "error: flags/a.json: flags/a.json (only YAML is read): not supported by semaffore",
            ],
        },
    ]
}

/// Segments that the relay would not serve, each said in the words of the start.
fn segment_cases() -> Vec<Case> {
    let segmented = |segments: &str| {
        vec![
            (
                "flagsets/a.yaml",
                format!(
                    "{}segments:\n  - key: segments/a.yaml\n",
                    set(PUBLIC, "flags/a.yaml")
                ),
            ),
            ("flags/a.yaml", RULED.to_owned()),
            (
                "segments/a.yaml",
                format!("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{segments}"),
            ),
        ]
    };
    vec![
        Case {
            name: "a rule that uses a segment nobody defines",
            files: one(RULED),
            code: 0,
            err: &[
                "warning: a: flag f, segment beta: the rule uses a segment that is not defined: it matches nobody",
            ],
        },
        Case {
            name: "a definition of a connection that is not there",
            files: segmented("  - {name: beta, connection: typo, mode: lookup}\n"),
            code: 1,
            err: &[
                "error: a: dynamic segment definitions rejected: the connections cannot serve them, the others are applied (rejected: 1)",
                "error: segments/a.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            ],
        },
        Case {
            name: "a segment name defined twice",
            files: segmented("  - {name: beta, members: [u]}\n  - {name: beta, members: [v]}\n"),
            code: 0,
            err: &[
                "warning: a: segment beta, kept control/segments/a.yaml, skipped control/segments/a.yaml: a segment name is defined twice: the first definition stands, the later one is not loaded",
            ],
        },
    ]
}

/// The names of the flag set files, and two of them that claim one name, API key or public flag key.
fn name_cases() -> Vec<Case> {
    let keyed = format!("apiKeys: [{}]\n", marker());
    let other = FLAG.replacen('f', "g", 1);
    vec![
        Case {
            name: "a file name that is no flag set name",
            files: vec![
                ("flagsets/A_b.yaml", set(PUBLIC, "flags/a.yaml")),
                ("flags/a.yaml", FLAG.to_owned()),
            ],
            code: 1,
            err: &["error: control/flagsets/A_b.yaml: the flag set name"],
        },
        Case {
            name: "no flag set file under the prefix",
            files: vec![("other/a.yaml", set("", "flags/a.yaml"))],
            code: 0,
            err: &["warning: bootstrap: no flag set file was found"],
        },
        Case {
            name: "two files of one name",
            files: two(
                ("name: same\npublic: true\n", FLAG),
                ("name: same\npublic: true\n", &other),
            ),
            code: 1,
            err: &[
                "error: control/flagsets/b.yaml: the flag set name \"same\" is claimed by control/flagsets/a.yaml, which comes first by its object key",
            ],
        },
        Case {
            name: "two files of one API key",
            files: two((&keyed, FLAG), (&keyed, &other)),
            code: 1,
            err: &[
                "error: control/flagsets/b.yaml: an API key is claimed by control/flagsets/a.yaml, which comes first by its object key",
            ],
        },
        Case {
            name: "two keyless files of one flag key",
            files: two((PUBLIC, FLAG), (PUBLIC, FLAG)),
            code: 1,
            err: &[
                "error: control/flagsets/b.yaml: a flag key of the public flag sets is claimed by control/flagsets/a.yaml, which comes first by its object key",
            ],
        },
    ]
}

/// Whether a line of the output tells `want`, `error: file: reason`: a rule of a set file has its line and key path
/// between the two.
fn tells(err: &str, want: &str) -> bool {
    let (file, reason) = want
        .rsplit_once(".yaml: ")
        .map_or((want, ""), |(file, reason)| (file, reason));
    err.lines().any(|line| {
        line.contains(want)
            || (!reason.is_empty() && line.starts_with(file) && line.contains(reason))
    })
}

#[tokio::test]
async fn check_tells_each_class_of_problem_as_the_relay_reads_it() {
    for case in file_cases()
        .into_iter()
        .chain(key_setting_cases())
        .chain(name_cases())
        .chain(terminal_cases())
        .chain(segment_cases())
        .chain(refusal_cases())
        .chain(definition_cases())
    {
        let dir = tempfile::tempdir().unwrap();
        for (name, text) in &case.files {
            write_file(dir.path(), name, text);
        }
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        assert_eq!(ran.code, Some(case.code), "{}: {}", case.name, ran.err);
        for want in case.err {
            assert!(tells(&ran.err, want), "{}: {}", case.name, ran.err);
        }
        assert!(!ran.err.contains(&marker()), "{}: the marker", case.name);
        assert!(!ran.out.contains(&marker()), "{}: the marker", case.name);
        assert!(!ran.err.contains('\u{1b}'), "{}: {}", case.name, ran.err);
        assert!(
            ran.err
                .lines()
                .all(|line| !line.starts_with("warning: forged")),
            "{}: {}",
            case.name,
            ran.err
        );
        let ok = if case.code == 0 {
            "Valid semaffore configuration\n"
        } else {
            ""
        };
        assert_eq!(ran.out, ok, "{}", case.name);
        let sets = case
            .files
            .iter()
            .filter(|(name, _)| name.starts_with("flagsets/"))
            .count();
        let at_root = BOOTSTRAP.replace("path: .", &format!("path: {root}"));
        let (accepts, invalid, logged) = Box::pin(relay_accepts(&at_root, sets)).await;
        // a rejected definition is the one problem the relay serves without: it starts, and a segment is missing
        let served_without = logged.contains(REJECTED_DEFINITIONS);
        assert_eq!(
            accepts,
            case.code == 0 || served_without,
            "{}: the relay",
            case.name
        );
        for line in invalid.iter().filter(|line| line.contains("/flagsets/")) {
            // a set refused for one of its objects is listed under its own name; a check names the object, with
            // every fault of it
            // and a set file that does not decode by each of its values, in place of the one line of the pass
            let whole = [
                ": the object is not a valid document",
                ": not a flag set file",
            ]
            .iter()
            .find_map(|words| line.split_once(words))
            .filter(|(file, _)| ran.err.contains(&format!("{file}: yaml: ")))
            .map(|(file, _)| format!("{file}: "));
            let told = whole.unwrap_or_else(|| {
                object_of(line).map_or_else(|| line.clone(), |key| format!("error: {key}: "))
            });
            assert!(tells(&ran.err, &told), "{}: {line}: {}", case.name, ran.err);
        }
        for words in [UNDEFINED_SEGMENT, REJECTED_DEFINITIONS, DEFINED_TWICE] {
            assert_eq!(
                ran.err.contains(words),
                logged.contains(words),
                "{}: {words}: {logged}",
                case.name
            );
        }
    }
}

struct EveryFault {
    name: &'static str,
    files: Vec<(&'static str, String)>,
    code: i32,
    want: Vec<&'static str>,
}

fn every_fault_rows() -> Vec<EveryFault> {
    let marker = marker();
    let segments =
        |body: &str| format!("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{body}");
    let with_segments = |body: &str| {
        vec![
            (
                "flagsets/a.yaml",
                format!(
                    "{}segments:\n  - key: segs.yaml\n",
                    set(PUBLIC, "flags/a.yaml")
                ),
            ),
            ("flags/a.yaml", FLAG.to_owned()),
            ("segs.yaml", segments(body)),
        ]
    };
    vec![
        EveryFault {
            name: "a wrong type in one flag hides no fault of another",
            files: one(
                "dec:\n  variations: {a: 1}\n  disable: [1]\nunknownvar:\n  variations: {a: 1}\n  defaultRule: {variation: zz}\nbadquery:\n  variations: {a: 1}\n  targeting:\n    - query: a eq\n      variation: a\n  defaultRule: {variation: a}\n",
            ),
            code: 1,
            want: vec![
                "error: flags/a.yaml: dec.disable: decode error at line 3 (named by flagsets/a.yaml)",
                "error: flags/a.yaml: line 10: badquery.targeting[0]: invalid query (named by flagsets/a.yaml)",
                "error: flags/a.yaml: line 1: dec.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: flags/a.yaml: line 6: unknownvar.defaultRule: invalid variation: it does not exist (named by flagsets/a.yaml)",
            ],
        },
        EveryFault {
            name: "a refused variation value hides no fault of another flag",
            files: one(
                "stamp:\n  variations: {a: 2030-01-01, b: x}\n  defaultRule: {variation: a}\nnodefault:\n  variations: {a: 1}\n",
            ),
            code: 1,
            want: vec![
                "error: flags/a.yaml: line 4: nodefault.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: flags/a.yaml: stamp.variations.a: invalid-value at line 2 (named by flagsets/a.yaml)",
            ],
        },
        EveryFault {
            name: "a decode fault hides no broken rule of a segments file",
            files: with_segments(
                "  - {name: a, members: text}\n  - {name: BadName, members: [u]}\n  - {name: c, connection: main, mode: sometimes}\n  - name: D\n    members:\n      - u\n      - u\n    lru: 7\n",
            ),
            code: 1,
            want: vec![
                "error: segs.yaml: line 10: segments[3].members[1]: is a duplicate of an earlier member (named by flagsets/a.yaml)",
                "error: segs.yaml: line 11: segments[3].lru: is for a dynamic segment: a static segment has members (named by flagsets/a.yaml)",
                "error: segs.yaml: line 5: segments[1].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: line 6: segments[2].connection: the connection cannot serve this definition",
                "error: segs.yaml: line 7: segments[3].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[0].members: decode error at line 4 (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[2].mode: decode error at line 6 (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[3].lru: decode error at line 11 (named by flagsets/a.yaml)",
            ],
        },
        EveryFault {
            name: "a flag set file with several wrong fields, and the files it names",
            files: vec![
                (
                    "flagsets/a.yaml",
                    format!(
                        "apiKeys: {marker}\npublic: [{marker}]\ncolour: red\nflags:\n  - key: flags/a.yaml\n  - key: [1]\n  - prefix: more\nsegments:\n  - key: segs.yaml\n"
                    ),
                ),
                ("flags/a.yaml", "f:\n  variations: {a: 1}\n".to_owned()),
                ("more/notes.txt", "not a flag file".to_owned()),
                ("segs.yaml", segments("  - {name: Beta, members: [u]}\n")),
            ],
            code: 1,
            want: vec![
                "error: control/flagsets/a.yaml: yaml: apiKeys: wrong type at line 1 column 10",
                "error: control/flagsets/a.yaml: yaml: flags[1].key: invalid value, expected a string at line 6 column 10",
                "error: control/flagsets/a.yaml: yaml: public: wrong type at line 2 column 9",
                "error: control/flagsets/a.yaml: yaml: unknown field `colour`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 3 column 1",
                "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: segs.yaml: line 4: segments[0].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
            ],
        },
        EveryFault {
            name: "a definition of a connection that is not there",
            files: with_segments("  - {name: beta, connection: typo, mode: lookup}\n"),
            code: 1,
            want: vec![
                "error: a: dynamic segment definitions rejected: the connections cannot serve them, the others are applied (rejected: 1)",
                "error: segs.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            ],
        },
    ]
}

/// The files that a refused flag set file names, each told as a load would tell it.
fn refused_set_rows() -> Vec<EveryFault> {
    vec![
        EveryFault {
            name: "a refused flag set file hides no refused value of a file it names",
            files: vec![
                (
                    "flagsets/a.yaml",
                    "public: true\ncolour: red\nflags:\n  - key: flags/a.yaml\n  - key: gone.yaml\n"
                        .to_owned(),
                ),
                (
                    "flags/a.yaml",
                    "one:\n  variations: {a: 2030-01-01, b: x}\n  defaultRule: {variation: a}\ntwo:\n  variations: {a: 2030-01-01}\n  defaultRule: {variation: a}\nsound:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
                        .to_owned(),
                ),
            ],
            code: 1,
            want: vec![
                "error: control/flagsets/a.yaml: yaml: unknown field `colour`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 2 column 1",
                "error: flags/a.yaml: one.variations.a: invalid-value at line 2 (named by flagsets/a.yaml)",
                "error: flags/a.yaml: two.variations.a: invalid-value at line 5 (named by flagsets/a.yaml)",
                "error: gone.yaml: cannot be read: the object does not exist (named by flagsets/a.yaml)",
            ],
        },
    ]
}

/// Each row: the files, and every line the check writes for them, sorted.
#[test]
fn check_tells_every_fault_of_every_file_by_line_and_key() {
    let marker = marker();
    for row in every_fault_rows().into_iter().chain(refused_set_rows()) {
        let dir = tempfile::tempdir().unwrap();
        for (name, text) in &row.files {
            write_file(dir.path(), name, text);
        }
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        let mut told: Vec<&str> = ran
            .err
            .lines()
            .filter(|line| !line.contains("not checked:"))
            .collect();
        told.sort_unstable();
        assert_eq!(told, row.want, "{}", row.name);
        assert_eq!(ran.code, Some(row.code), "{}", row.name);
        assert!(!ran.err.contains(&marker), "{}: the marker", row.name);
    }
}

/// Broken rules of one flag are cut as its decode faults are, and a line says so; the next flag is told still.
#[test]
fn check_cuts_the_broken_rules_of_one_flag_at_twenty() {
    let rules = "    - {query: a eq 1, variation: zz}\n".repeat(25);
    let flags = format!(
        "f:\n  variations: {{a: 1}}\n  targeting:\n{rules}  defaultRule: {{variation: a}}\ng:\n  variations: {{a: 1}}\n"
    );
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in one(&flags) {
        write_file(dir.path(), name, &text);
    }
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let count = |part: &str| ran.err.lines().filter(|line| line.contains(part)).count();
    let got = [
        count("f.targeting["),
        count("f: 5 more broken rules are not told (named by flagsets/a.yaml)"),
        count("g.defaultRule: missing default rule"),
    ];
    assert_eq!(got, [20, 1, 1], "{}", ran.err);
}

/// Each step adds a rule, and every step judges all of them: two million findings, of which twenty are kept and the
/// rest only counted.
#[test]
fn check_counts_the_broken_rules_it_does_not_keep() {
    let mut flags = String::from(
        "f:\n  variations: {a: true}\n  defaultRule: {variation: a}\n  scheduledRollout:\n",
    );
    for step in 0..2000 {
        let (day, hour) = (step / 24 + 1, step % 24);
        let (month, day) = ((day - 1) / 28 + 1, (day - 1) % 28 + 1);
        writeln!(
            flags,
            "    - date: 2020-{month:02}-{day:02}T{hour:02}:00:00Z\n      \
             targeting: [{{query: 'k eq \"v\"', progressiveRollout: {{}}}}]"
        )
        .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in one(&flags) {
        write_file(dir.path(), name, &text);
    }
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let told: Vec<&str> = ran
        .err
        .lines()
        .filter_map(|line| line.split_once("f.scheduledRollout[").map(|(_, rest)| rest))
        .filter_map(|rest| rest.split_once(']').map(|(step, _)| step))
        .collect();
    // the first twenty are those of the first six steps, and a line is told once
    let mut told = told;
    told.sort_unstable();
    assert_eq!(told, ["0", "1", "2", "3", "4", "5"], "{}", ran.err);
    assert!(
        tells(&ran.err, "f: 2000980 more broken rules are not told"),
        "{}",
        ran.err
    );
}

#[test]
fn check_of_the_bootstrap_file_and_the_arguments() {
    struct Row {
        name: &'static str,
        bootstrap: String,
        code: i32,
        err: &'static str,
    }
    let marker = marker();
    let rows = [
        Row {
            name: "valid, with secret references that are not set",
            bootstrap: "version: 2\nconnections:\n  one: {type: s3, bucket: b, region: eu-west-1, credentials: {type: static, accessKeyId: {fromEnv: NOT_SET}, secretAccessKey: {fromEnv: NOT_SET_EITHER}}}\nflagSets:\n  sources:\n    - {connection: one, prefix: flagsets/}\n".to_owned(),
            code: 0,
            err: "",
        },
        Row {
            name: "a value that does not fit is not shown",
            bootstrap: format!("version: {marker}\n"),
            code: 1,
            err: "bootstrap file: yaml: version: expected an integer at line 1",
        },
        Row {
            name: "an endpoint with user information is not shown",
            bootstrap: format!("version: 2\nconnections:\n  one: {{type: s3, bucket: b, region: r, endpoint: \"http://u:{marker}@localhost:1\"}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: flagsets/}}\n"),
            code: 1,
            err: "connections.one",
        },
        Row {
            name: "an S3 bucket is not read",
            bootstrap: "version: 2\nconnections:\n  one: {type: s3, bucket: b, region: r}\nflagSets:\n  sources:\n    - {connection: one, prefix: flagsets/}\n".to_owned(),
            code: 0,
            err: "not checked: connections.one: the bucket is not read and no credentials are looked up",
        },
        Row {
            name: "a size that is not one, of a key that is not applied",
            bootstrap: "version: 2\nconnections:\n  one: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: one, prefix: flagsets/}\nserver:\n  collector: {maxInFlightSize: banana}\n".to_owned(),
            code: 1,
            err: "server.collector.maxInFlightSize: invalid size",
        },
        Row {
            name: "a file connection with no path",
            bootstrap: "version: 2\nconnections:\n  one: {type: file}\nflagSets:\n  sources:\n    - {connection: one, prefix: flagsets/}\n".to_owned(),
            code: 1,
            err: "one",
        },
    ];
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", &row.bootstrap);
        let ran = run(&[dir.path().join("bootstrap.yaml").to_str().unwrap()]);
        assert_eq!(ran.code, Some(row.code), "{}: {}", row.name, ran.err);
        assert!(ran.err.contains(row.err), "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: {}", row.name, ran.err);
    }
    assert_eq!(run(&[]).code, Some(2), "no bootstrap file named");
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let file = dir.path().join("bootstrap.yaml");
    let missing = dir.path().join("none");
    let ran = run(&[file.to_str().unwrap(), missing.to_str().unwrap()]);
    assert_eq!(ran.code, Some(1), "a folder that is not there: {}", ran.err);
}

const PLACES: &str = "flagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";

/// A bootstrap file with a flag set source on a `file` connection, and `connection` next to it.
fn with_connection(connection: &str) -> String {
    format!(
        "version: 2\nconnections:\n  control: {{type: file, path: .}}\n{connection}flagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n"
    )
}

/// Bootstrap files the start refuses before it asks for a secret, a socket or a store. A rule added to the start
/// gets its row here, or in the lists the tests of the start read too.
fn refused() -> Vec<(String, String)> {
    let mut rows: Vec<(String, String)> = [
        (
            "a Valkey server name",
            "  v: {type: valkey, addresses: [\"127.0.0.1:1\"], tls: {enable: true, serverName: x}}\n",
        ),
        (
            "a Valkey sentinel",
            "  v: {type: valkey, addresses: [\"127.0.0.1:1\"], sentinel: {masterName: m}}\n",
        ),
        ("a Valkey connection with no address", "  v: {type: valkey}\n"),
        (
            "a Valkey address with no port",
            "  v: {type: valkey, addresses: [\"localhost\"]}\n",
        ),
        (
            "an S3 CA bundle",
            "  s: {type: s3, region: r, bucket: b, caBundleFile: /ca.pem}\n",
        ),
        (
            "an S3 retry mode",
            "  s: {type: s3, region: r, bucket: b, client: {retryMode: legacy}}\n",
        ),
        (
            "an S3 connection with no bucket that nothing reads",
            "  s: {type: s3, region: r}\n",
        ),
        (
            "S3 attempts out of range",
            "  s: {type: s3, region: r, bucket: b, retry: {maxAttempts: 4294967296}}\n",
        ),
        (
            "S3 static credentials with no key",
            "  s: {type: s3, region: r, bucket: b, credentials: {type: static}}\n",
        ),
        (
            "S3 web identity with no role",
            "  s: {type: s3, region: r, bucket: b, credentials: {type: webIdentity}}\n",
        ),
    ]
    .into_iter()
    .map(|(name, connection)| (name.to_owned(), with_connection(connection)))
    .collect();
    rows.extend(refused_s3::BAD_RETRY_MODES.map(|mode| {
        (
            format!("retry mode {mode}"),
            refused_s3::s3_source(&format!("client: {{retryMode: {mode}}}")),
        )
    }));
    rows.extend(refused_exporters::EXPORTERS.map(|(name, exporter, _)| {
        (
            name.to_owned(),
            format!("{}{exporter}", refused_exporters::EXPORTER_BASE),
        )
    }));
    rows.push((
        "a key that is not served".to_owned(),
        "version: 2\nserver:\n  unixSocketPath: /run/s\n".to_owned(),
    ));
    rows.push((
        "a value of the wrong kind".to_owned(),
        "version: 2\nserver:\n  listeners: nothing\n".to_owned(),
    ));
    rows
}

/// What the start of the relay says when it refuses the file.
async fn start_refusal(file: &Path) -> String {
    // `run_with` sets the logger of the process when there is none, and the rows that capture need theirs to be it
    install_logs();
    // a bound, so that a file the start takes fails the row and does not serve for ever
    let (overrides, variables) = (Overrides::default(), Variables::default());
    let start = app::run_with(file, &overrides, &variables, Arc::new(|_: &str| None));
    tokio::time::timeout(Duration::from_secs(60), start)
        .await
        .unwrap()
        .unwrap_err()
        .report()
}

#[tokio::test(flavor = "multi_thread")]
async fn check_refuses_the_bootstrap_file_with_the_message_of_the_start() {
    let base = |more: &str| {
        format!("version: 2\nconnections:\n  control: {{type: file, path: .}}\n{PLACES}{more}")
    };
    let exporter =
        |name: &str, more: &str| base(&format!("exporters:\n  {name}: {{kind: valkey, {more}}}\n"));
    let marker = marker();
    let rows = [
        (
            "a mistyped key is named, its value is not",
            base(&format!("colour: {marker}\n")),
        ),
        (
            "an unknown key with a line break",
            base("\"co\\nwarning: forged\": 1\n"),
        ),
        (
            "a connection name",
            format!("version: 2\nconnections:\n  Con_1: {{type: file, path: .}}\n{PLACES}")
                .replace("connection: control", "connection: Con_1"),
        ),
        (
            "an exporter name",
            exporter("Usage_1", "eventType: usage, connection: control"),
        ),
        (
            "an exporter of no usage",
            exporter("usage", "eventType: other, connection: control"),
        ),
        (
            "an exporter on a file connection",
            exporter("usage", "eventType: usage, connection: control"),
        ),
        (
            "the body limit of the collector",
            base("server:\n  collector: {maxBodySize: 0}\n"),
        ),
        (
            "two api listeners",
            base("server:\n  listeners:\n    - {address: \":1\"}\n    - {address: \":2\"}\n"),
        ),
        (
            "a connection cap",
            base("server:\n  listeners:\n    - {address: \":1\", maxConnections: -1}\n"),
        ),
    ];
    let rows = rows
        .map(|(name, bootstrap)| (name.to_owned(), bootstrap))
        .into_iter()
        .chain(refused());
    for (name, bootstrap) in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", &bootstrap);
        let file = dir.path().join("bootstrap.yaml");
        let ran = run(&[file.to_str().unwrap()]);
        let want = Box::pin(start_refusal(&file)).await;
        assert_eq!(ran.code, Some(1), "{name}: {}", ran.err);
        for line in want.lines() {
            assert!(ran.err.contains(line), "{name}: {line}: {}", ran.err);
        }
        assert!(!ran.err.contains(&marker), "{name}: {}", ran.err);
        assert!(
            ran.err
                .lines()
                .all(|line| !line.starts_with("warning: forged")),
            "{name}: {}",
            ran.err
        );
        if name.starts_with("a mistyped key") {
            assert!(ran.err.contains("unknown field `colour`"), "{}", ran.err);
        }
    }
}

#[test]
fn check_warns_of_the_opentelemetry_settings_the_start_only_warns_of() {
    let marker = marker();
    let dir = tempfile::tempdir().unwrap();
    write_file(
        dir.path(),
        "bootstrap.yaml",
        &format!("{BOOTSTRAP}observability:\n  tracing: {{otlpEndpoint: \"{marker}:4317\"}}\n"),
    );
    let file = dir.path().join("bootstrap.yaml");
    let ran = run_with_variables(
        &[file.to_str().unwrap()],
        &[
            ("OTEL_EXPORTER_OTLP_PROTOCOL", &marker),
            ("OTEL_EXPORTER_OTLP_COMPRESSION", &marker),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:1"),
        ],
    );
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    for want in [
        "warning: ",
        "unsupported OpenTelemetry setting: OTEL_EXPORTER_OTLP_PROTOCOL",
        "unsupported OpenTelemetry setting: OTEL_EXPORTER_OTLP_COMPRESSION",
        "otlpEndpoint is not a URL",
    ] {
        assert!(ran.err.contains(want), "{want}: {}", ran.err);
    }
    assert!(!ran.err.contains(&marker), "{}", ran.err);
}

/// What needs a secret, a store or a file of the relay's host is not run, and each is told.
#[tokio::test(flavor = "multi_thread")]
async fn check_tells_what_it_cannot_check() {
    let marker = marker();
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("none").display().to_string();
    let bootstrap = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: \"{missing}\"}}\n  s: {{type: s3, region: r, bucket: b, credentials: {{type: static, accessKeyId: {{fromEnv: KEY_ID}}, secretAccessKey: {{fromEnv: KEY_SECRET}}}}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:1\"], password: {{fromEnv: PASSWORD}}, startup: wait, tls: {{enable: true, caBundleFile: /ca.pem}}}}\n{PLACES}server:\n  listeners:\n    - {{name: api, address: \":1\", tls: {{certFile: /c.pem, keyFile: /k.pem}}}}\nauth:\n  adminKeys: [{{fromEnv: ADMIN}}]\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &bootstrap);
    let file = dir.path().join("bootstrap.yaml");
    let ran = run_with_variables(
        &[file.to_str().unwrap()],
        &[
            ("KEY_ID", &marker),
            ("KEY_SECRET", &marker),
            ("PASSWORD", &marker),
            ("ADMIN", &marker),
        ],
    );
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    let root = Box::pin(start_refusal(&file)).await;
    for want in [
        root.trim_start_matches("bootstrap file: "),
        "connections.s.credentials",
        "connections.v.password",
        "connections.v.tls.caBundleFile",
        "connections.v.startup",
        "server.listeners[0].tls",
        "auth.adminKeys[0]",
    ] {
        assert!(ran.err.contains(want), "{want}: {}", ran.err);
    }
    assert!(!ran.err.contains(&marker), "{}", ran.err);
}

#[test]
fn check_takes_a_path_that_is_not_utf8() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt as _;

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(OsStr::from_bytes(b"boot\xff.yaml"));
    std::fs::write(&file, BOOTSTRAP).unwrap();
    let relay = |first: &[&OsStr]| {
        clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
            .args(first)
            .output()
            .unwrap()
            .status
            .code()
    };
    assert_eq!(relay(&[OsStr::new("check"), file.as_os_str()]), Some(0));
    assert_eq!(relay(&[file.as_os_str()]), Some(2));
}

/// The start log names an allocator only when the program says which one it runs on: a caller of `run_with` chose its
/// own, which the relay cannot see.
#[tokio::test]
async fn the_start_names_an_allocator_only_when_it_is_told_one() {
    // taken, so each start ends at its listener
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("bootstrap.yaml");
    let server = format!("server:\n  listeners:\n    - {{name: api, address: \"{address}\"}}\n");
    std::fs::write(&file, format!("{BOOTSTRAP}{server}")).unwrap();
    let (overrides, variables) = (Overrides::default(), Variables::default());
    for (name, allocator, want) in [
        ("a caller of the library", None, 0),
        ("the binary", Some("system"), 1),
    ] {
        let logs = semaffore_testhelpers::capture_logs();
        let var = Arc::new(|_: &str| None);
        let result = match allocator {
            None => Box::pin(app::run_with(&file, &overrides, &variables, var)).await,
            Some(allocator) => {
                Box::pin(app::run_announcing(
                    &mut app::Program {
                        allocator: Some(allocator),
                        log: None,
                    },
                    &file,
                    &overrides,
                    &variables,
                    var,
                ))
                .await
            }
        };
        assert!(
            matches!(result, Err(app::RunError::Listen { role: "main", .. })),
            "{name}: {result:?}"
        );
        assert_eq!(logs.lines_with("memory allocator"), want, "{name}");
    }
}

/// The certificate that is served is the only one generated, so its fingerprint is the only one in the log.
#[tokio::test]
async fn the_start_logs_the_fingerprint_of_the_served_certificate_once() {
    let logs = semaffore_testhelpers::capture_logs();
    let text = format!(
        "{BOOTSTRAP}server:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:1\", tls: {{}}}}\n"
    );
    let bootstrap = Bootstrap::from_yaml_with(&text, &Overrides::default()).unwrap();
    // the two calls of the start
    offline_rules(&bootstrap).await.unwrap();
    from_bootstrap(&bootstrap, &|_| None, None).await.unwrap();
    assert_eq!(logs.lines_with("fingerprint_sha256"), 1, "{}", logs.text());

    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[dir.path().join("bootstrap.yaml").to_str().unwrap()]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(!format!("{}{}", ran.out, ran.err).contains("fingerprint"));
}

/// A definition on a connection that semaphore serves and this relay has no adapter for.
#[tokio::test]
async fn check_and_the_relay_refuse_a_definition_of_a_connection_with_no_adapter() {
    let dir = tempfile::tempdir().unwrap();
    let files = [
        (
            "flagsets/a.yaml",
            format!(
                "{}segments:\n  - key: segments/a.yaml\n",
                set(PUBLIC, "flags/a.yaml")
            ),
        ),
        ("flags/a.yaml", RULED.to_owned()),
        (
            "segments/a.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: dyn, mode: lookup}\n"
                .to_owned(),
        ),
    ];
    for (name, text) in &files {
        write_file(dir.path(), name, text);
    }
    let root = dir.path().display().to_string();
    let bootstrap = BOOTSTRAP.replace(
        "flagSets:",
        "  dyn: {type: dynamodb, table: t, region: r}\nflagSets:",
    );
    write_file(dir.path(), "bootstrap.yaml", &bootstrap);
    let ran = run(&[dir.path().join("bootstrap.yaml").to_str().unwrap(), &root]);
    let at_root = bootstrap.replace("path: .", &format!("path: {root}"));
    let (accepts, invalid, _) = Box::pin(relay_accepts(&at_root, 1)).await;
    assert_eq!((ran.code, accepts), (Some(1), false), "{}", ran.err);
    assert_eq!(invalid.len(), 1, "{invalid:?}");
    for line in invalid {
        assert!(ran.err.contains(&line), "{line}: {}", ran.err);
    }
}

/// Two buckets with one prefix are two places: one folder cannot stand for both, so it is not read and no name of it
/// claims itself; a folder for each is read as the relay reads the buckets.
#[test]
fn two_connections_with_one_prefix_are_not_read_from_one_folder() {
    let dir = tempfile::tempdir().unwrap();
    let boot = "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a}\n  b: {type: s3, region: r, bucket: b}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n    - {connection: b, prefix: flagsets/}\n";
    write_file(dir.path(), "boot.yaml", boot);
    for folder in ["a", "b"] {
        for (name, text) in one(FLAG) {
            let flag = text.replace("key: f", &format!("key: {folder}"));
            write_file(&dir.path().join(folder), name, &flag);
        }
    }
    let boot = dir.path().join("boot.yaml").display().to_string();
    let a = dir.path().join("a").display().to_string();
    let ran = run(&[&boot, &a]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(
        ran.err.contains(
            "not checked: the files of the folder: the file declares several flag connections (a, b)"
        ),
        "{}",
        ran.err
    );
    let both = [
        format!("a={a}"),
        format!("b={}", dir.path().join("b").display()),
    ];
    let ran = run(&[&boot, "--connection-folder", &both[0]]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(
        ran.err.contains("no --connection-folder for b"),
        "{}",
        ran.err
    );
    let twice = run(&[
        &boot,
        "--connection-folder",
        &both[0],
        "--connection-folder",
        &both[0],
        "--connection-folder",
        &both[1],
    ]);
    assert_eq!(twice.code, Some(2), "a folder given twice: {}", twice.err);
    let unknown = run(&[&boot, "--connection-folder", &format!("c={a}")]);
    assert_eq!(unknown.code, Some(2), "no such connection: {}", unknown.err);
    assert!(
        unknown
            .err
            .contains("--connection-folder names no flag connection"),
        "{}",
        unknown.err
    );
    // the two sets have one name, and the relay would see that too
    let ran = run(&[
        &boot,
        "--connection-folder",
        &both[0],
        "--connection-folder",
        &both[1],
    ]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    assert!(ran.err.contains("claimed by"), "{}", ran.err);
}

/// A file of a folder may name any declared connection, whether the bootstrap file reads it or not: the folder of one
/// is never read as another.
#[test]
fn a_folder_is_not_read_as_a_second_declared_connection() {
    let dir = tempfile::tempdir().unwrap();
    let boot = "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a}\n  b: {type: s3, region: r, bucket: b}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n";
    write_file(dir.path(), "boot.yaml", boot);
    let set = format!("{PUBLIC}flags:\n  - {{connection: b, key: flags/x.yaml}}\n");
    write_file(&dir.path().join("a"), "flagsets/a.yaml", &set);
    let boot = dir.path().join("boot.yaml").display().to_string();
    let a = dir.path().join("a").display().to_string();
    for present in [false, true] {
        if present {
            write_file(&dir.path().join("a"), "flags/x.yaml", FLAG);
        }
        let ran = run(&[&boot, &a]);
        assert_eq!(ran.code, Some(0), "{}", ran.err);
        assert!(
            ran.err.contains(
                "not checked: the files of the folder: the file declares several flag connections (a, b)"
            ),
            "{}",
            ran.err
        );
        assert!(!ran.err.contains("flags/x.yaml"), "{}", ran.err);
    }
}

/// With several folders, each finding of a flag or segments file says which connection the file is of.
#[test]
fn a_finding_of_a_file_names_its_connection() {
    let dir = tempfile::tempdir().unwrap();
    let boot = "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a}\n  b: {type: s3, region: r, bucket: b}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n    - {connection: b, prefix: flagsets/}\n";
    write_file(dir.path(), "boot.yaml", boot);
    let folder = |name: &str| dir.path().join(name);
    let set = |key: &str| {
        format!(
            "apiKeys: [{key}]\nflags:\n  - key: flags/x.yaml\nsegments:\n  - key: segments/s.yaml\n"
        )
    };
    // the same files in both: a refused flag file in the one, a readable one with ignored keys in the other
    write_file(&folder("a"), "flagsets/a.yaml", &set(&decoded(KEY_A_B64)));
    write_file(&folder("a"), "flags/x.yaml", "f:\n  variations: {a: 1}\n");
    write_file(&folder("b"), "flagsets/b.yaml", &set(&decoded(KEY_B_B64)));
    write_file(&folder("b"), "flags/x.yaml", &format!("{FLAG}  zzz: 1\n"));
    for name in ["a", "b"] {
        write_file(
            &folder(name),
            "segments/s.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nzzz: 1\nsegments:\n  - {name: beta, members: [u]}\n",
        );
    }
    let ran = run(&[
        &dir.path().join("boot.yaml").display().to_string(),
        "--connection-folder",
        &format!("a={}", folder("a").display()),
        "--connection-folder",
        &format!("b={}", folder("b").display()),
    ]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    for want in [
        "error: a/flags/x.yaml: ",
        "warning: b/flags/x.yaml: unknown key",
        "warning: a/segments/s.yaml: unknown key",
        "warning: b/segments/s.yaml: unknown key",
    ] {
        assert!(ran.err.contains(want), "{want}: {}", ran.err);
    }
}

#[test]
fn a_token_file_of_web_identity_is_named_as_not_checked() {
    let dir = tempfile::tempdir().unwrap();
    let boot = "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a, credentials: {type: webIdentity, roleArn: 'arn:aws:iam::1:role/r', tokenFile: /none}}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n";
    write_file(dir.path(), "boot.yaml", boot);
    let ran = run(&[&dir.path().join("boot.yaml").display().to_string()]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(
        ran.err.contains(
            "not checked: connections.a.credentials.tokenFile: the file is read on the relay's host"
        ),
        "{}",
        ran.err
    );
}

/// An S3 bucket takes a key literally, a folder does not: a key with an empty or `.` segment names no object there.
#[test]
fn a_key_that_only_a_folder_resolves_is_not_found_for_a_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("a");
    write_file(&root, "flags/a.yaml", FLAG);
    let boot = dir.path().join("boot.yaml").display().to_string();
    for key in ["flags//a.yaml", "flags/./a.yaml", "./flags/a.yaml"] {
        write_file(
            dir.path(),
            "boot.yaml",
            &format!(
                "version: 2\nconnections:\n  a: {{type: s3, region: r, bucket: a}}\nflags:\n  sources:\n    - {{connection: a, key: {key}}}\n"
            ),
        );
        let ran = run(&[&boot, &root.display().to_string()]);
        assert_eq!(ran.code, Some(1), "{key}: {}", ran.err);
        assert!(
            ran.err.contains("the object does not exist"),
            "{key}: {}",
            ran.err
        );
    }
    write_file(
        dir.path(),
        "boot.yaml",
        "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a}\nflagSets:\n  sources:\n    - {connection: a, prefix: ./flagsets/}\n",
    );
    let ran = run(&[&boot, &root.display().to_string()]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(
        ran.err.contains("no flag set file was found"),
        "{}",
        ran.err
    );
}

/// An admin key wins over the same key of a flag set, which the relay then does not route: a check says so, by the
/// name of the flag set only. An admin key that is a secret reference is not read, and that is told.
#[test]
fn a_flag_set_key_that_is_also_an_admin_key_is_a_problem() {
    struct Row {
        name: &'static str,
        admin: String,
        code: i32,
        err: &'static str,
    }
    let marker = marker();
    let rows = [
        Row {
            name: "a plain admin key",
            admin: marker.clone(),
            code: 1,
            err: "boot.yaml: flag set a: an API key of it is also in auth.adminKeys",
        },
        Row {
            name: "a secret reference",
            admin: "{fromEnv: ADMIN}".to_owned(),
            code: 0,
            err: "not checked: auth.adminKeys[0]",
        },
    ];
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(
            dir.path(),
            "boot.yaml",
            &format!("{BOOTSTRAP}auth:\n  adminKeys: [{}]\n", row.admin),
        );
        write_file(
            dir.path(),
            "flagsets/a.yaml",
            &set(&format!("apiKeys: [{marker}]\n"), "flags/a.yaml"),
        );
        write_file(dir.path(), "flags/a.yaml", FLAG);
        let ran = run_with_variables(
            &[
                &dir.path().join("boot.yaml").display().to_string(),
                &dir.path().display().to_string(),
            ],
            &[("ADMIN", &marker)],
        );
        assert_eq!(ran.code, Some(row.code), "{}: {}", row.name, ran.err);
        assert!(ran.err.contains(row.err), "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: the marker", row.name);
        assert!(!ran.out.contains(&marker), "{}: the marker", row.name);
    }
}

/// A key of the `flags` block that is also a plain admin key is in the bootstrap file, so it is told with no folder, and
/// told once with one.
#[test]
fn a_key_of_the_flags_block_that_is_also_an_admin_key_is_told_once() {
    struct Row {
        name: &'static str,
        folder: bool,
    }
    let rows = [
        Row {
            name: "no folder",
            folder: false,
        },
        Row {
            name: "a folder",
            folder: true,
        },
    ];
    let marker = marker();
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(
            dir.path(),
            "boot.yaml",
            &format!(
                "version: 2\nconnections:\n  control: {{type: file, path: .}}\nflags:\n  sources:\n    - {{connection: control, key: flags/a.yaml}}\n  apiKeys: [{marker}]\nauth:\n  adminKeys: [{marker}]\n"
            ),
        );
        write_file(dir.path(), "flags/a.yaml", FLAG);
        let boot = dir.path().join("boot.yaml").display().to_string();
        let folder = dir.path().display().to_string();
        let mut args = vec![boot.as_str()];
        if row.folder {
            args.push(&folder);
        }
        let ran = run(&args);
        assert_eq!(ran.code, Some(1), "{}: {}", row.name, ran.err);
        let told = ran
            .err
            .matches("boot.yaml: flag set default: an API key of it is also in auth.adminKeys")
            .count();
        assert_eq!(told, 1, "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: the marker", row.name);
        assert!(!ran.out.contains(&marker), "{}: the marker", row.name);
    }
}

/// An argument is repeated in a refusal of the arguments, so what does not print in it is escaped.
#[test]
fn a_refused_argument_cannot_forge_a_line() {
    let ran = run(&[
        "boot.yaml",
        "--connection-folder",
        "a\nerror: forged\u{1b}[2J",
    ]);
    assert_eq!(ran.code, Some(2), "{}", ran.err);
    assert!(
        ran.err.contains("a\\nerror: forged\\u{1b}[2J"),
        "{}",
        ran.err
    );
    assert!(!ran.err.contains('\u{1b}'), "{}", ran.err);
}

/// A set file that cannot be used was still found: it is not told as missing.
#[test]
fn an_empty_set_file_is_not_told_as_no_set_file() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    write_file(dir.path(), "flagsets/a.yaml", "");
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    assert!(ran.err.contains("the object is empty"), "{}", ran.err);
    assert!(!ran.err.contains("no flag set file"), "{}", ran.err);
}

/// A flag file whose object key is the bootstrap argument as typed forges no line: only the refusal of the
/// bootstrap file keeps its line breaks.
#[test]
fn a_flag_file_named_as_the_bootstrap_file_cannot_forge_a_line() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let bucket = dir.path().join("bucket");
    write_file(&bucket, "flagsets/a.yaml", &set(PUBLIC, "bootstrap.yaml"));
    write_file(
        &bucket,
        "bootstrap.yaml",
        "\"a\\nwarning: forged\":\n  variations: {a: 1}\n",
    );
    let output = clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
        .current_dir(dir.path())
        .args(["check", "bootstrap.yaml", "bucket"])
        .output()
        .unwrap();
    let err = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{err}");
    assert!(err.contains("a\\nwarning: forged"), "{err}");
    assert!(
        err.lines().all(|line| !line.starts_with("warning: forged")),
        "{err}"
    );
}

/// No store is dialled, whatever the start would do with one that is down, and each is told.
#[test]
fn check_tells_that_no_store_is_dialled() {
    let dir = tempfile::tempdir().unwrap();
    for startup in ["", ", startup: skip"] {
        write_file(
            dir.path(),
            "boot.yaml",
            &with_connection(&format!(
                "  v: {{type: valkey, addresses: [\"127.0.0.1:1\"]{startup}}}\n"
            )),
        );
        let ran = run(&[&dir.path().join("boot.yaml").display().to_string()]);
        assert_eq!(ran.code, Some(0), "{startup}: {}", ran.err);
        assert!(
            ran.err
                .contains("not checked: connections.v: the store is not dialled"),
            "{startup}: {}",
            ran.err
        );
    }
}

/// semaphore `normalize`: a source with neither `prefix` nor `key` is the whole connection, so every file of it is read
/// as a flag set file.
#[tokio::test]
async fn a_source_with_only_a_connection_is_the_whole_connection() {
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in one(FLAG) {
        write_file(dir.path(), name, &text);
    }
    let whole = BOOTSTRAP.replace(", prefix: flagsets/", "");
    assert_ne!(whole, BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let at_root = whole.replace("path: .", &format!("path: {root}"));
    // outside the connection, or it would be a set file too
    let beside = tempfile::tempdir().unwrap();
    write_file(beside.path(), "bootstrap.yaml", &at_root);
    let file = beside.path().join("bootstrap.yaml");
    let ran = run(&[file.to_str().unwrap(), root]);
    assert!(
        ran.err.contains("flags/a.yaml: "),
        "the flag file is a set file of the whole connection: {}",
        ran.err
    );
    let (_, invalid, _) = Box::pin(relay_accepts(&at_root, 2)).await;
    assert!(
        invalid.iter().any(|line| line.contains("flags/a.yaml"))
            && !invalid.iter().any(|line| line.contains("flagsets/a.yaml")),
        "{invalid:?}"
    );
}

/// A prefix that a refused flag set file names is read under the bound of a load: over it none of its files is read.
#[test]
fn check_reads_no_file_of_a_prefix_of_a_refused_set_file_that_is_over_the_bound() {
    let dir = tempfile::tempdir().unwrap();
    write_file(
        dir.path(),
        "flagsets/a.yaml",
        "apiKeys: []\ncolour: red\nflags:\n  - prefix: more\n",
    );
    for at in 0..=1000 {
        write_file(dir.path(), &format!("more/{at}.yaml"), "f: 7\n");
    }
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let of_prefix: Vec<&str> = ran
        .err
        .lines()
        .filter(|line| line.contains("more"))
        .collect();
    assert_eq!(
        of_prefix,
        ["error: control/flagsets/a.yaml: line 4: flags[0]: a prefix holds more than 1000 keys"]
    );
    assert_eq!(ran.code, Some(1));
}

/// One row of the matrix: a kind of file with faults of several classes, and everything a check tells of it.
struct Matrix {
    name: &'static str,
    files: Vec<(&'static str, String)>,
    want: &'static [&'static str],
}

fn bootstrap_matrix(marker: &str) -> Vec<Matrix> {
    let file = |text: String| vec![("bootstrap.yaml", text)];
    vec![
        Matrix {
            name: "bootstrap file: values that do not decode",
            files: file(format!(
                "version: 2\ncolour: {marker}\nconnections:\n  control: {{type: file, path: .}}\nflagSets:\n  jitter: {marker}\n  maxObjects: [{marker}]\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nversion: 3\n"
            )),
            want: &[
                "error: bootstrap.yaml: bootstrap file: version: the key is written twice at line 10",
                "error: bootstrap.yaml: bootstrap file: yaml: flagSets.jitter: invalid value, expected f64 at line 6 column 11",
                "error: bootstrap.yaml: bootstrap file: yaml: flagSets.maxObjects: expected an integer at line 7 column 15",
                "error: bootstrap.yaml: bootstrap file: yaml: unknown field `colour`, expected one of `connections`, `exporters`, `cacheDir`, `startTimeout`, `flags`, `flagSets`, `segments`, `server`, `observability`, `evaluation`, `auth`, `notifiers`, `version` at line 2 column 1",
                "warning: bootstrap: no flag set file was found under flagSets.sources",
            ],
        },
        Matrix {
            name: "bootstrap file: broken rules",
            files: file(format!(
                "version: 1\nconnections:\n  control: {{type: file, path: .}}\nflagSets:\n  jitter: 7\n  sources:\n    - {{connection: nowhere, prefix: flagsets/}}\n    - {{connection: control, prefix: /x}}\nauth:\n  adminKeys: ['', {marker}]\n"
            )),
            want: &[
                "error: bootstrap.yaml: auth.adminKeys[0]: an admin key is not empty (line 10)",
                "error: bootstrap.yaml: bootstrap file: version: version 2 required (line 1)",
                "error: bootstrap.yaml: connection: \"nowhere\" is not a connection of the file (flagSets.sources[0].connection, line 7)",
                "error: bootstrap.yaml: flagSets.jitter: expected a number from 0 up to, not including, 1 (line 5)",
                "error: bootstrap.yaml: flagSets.sources[1].prefix: expected a key prefix without a leading slash and without .. (line 8)",
            ],
        },
        Matrix {
            name: "bootstrap file: a missing field beside a refused value",
            files: file(format!(
                "version: 2\nconnections:\n  control: {{type: file, path: .}}\nflagSets:\n  jitter: {marker}\nflags:\n  sources:\n    - {{key: a.yaml}}\n    - {{connection: control, key: b.yaml, colour: {marker}}}\n    - {{key: c.yaml}}\n"
            )),
            want: &[
                "error: bootstrap.yaml: bootstrap file: yaml: flagSets.jitter: invalid value, expected f64 at line 5 column 11",
                "error: bootstrap.yaml: bootstrap file: yaml: flags.sources[0]: missing field `connection` at line 8 column 7",
                "error: bootstrap.yaml: bootstrap file: yaml: flags.sources[1]: unknown field `colour`, expected one of `connection`, `key`, `prefix` at line 9 column 42",
                "error: bootstrap.yaml: bootstrap file: yaml: flags.sources[2]: missing field `connection` at line 10 column 7",
                "error: b.yaml: the object does not exist",
            ],
        },
    ]
}

fn set_file_matrix(marker: &str) -> Vec<Matrix> {
    let flags = |body: &str| body.to_owned();
    vec![
        Matrix {
            name: "flag set file: broken rules and the files it names",
            files: vec![
                (
                    "flagsets/b.yaml",
                    format!(
                        "name: Bad Name\napiKeys: [{marker}, {marker}]\npublic: true\nflags:\n  - key: bad.yaml\n  - key: none.yaml\n  - {{key: a.yaml, prefix: b}}\n  - {{connection: nowhere, key: c.yaml}}\n  - key: /abs.yaml\nsegments:\n  - {{}}\n"
                    ),
                ),
                ("bad.yaml", flags("f:\n  variations: {a: 1}\n")),
            ],
            want: &[
                "error: bad.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/b.yaml)",
                "error: control/flagsets/b.yaml: line 11: segments[0]: each entry sets exactly one of key and prefix",
                "error: control/flagsets/b.yaml: line 1: name: the flag set name \"Bad Name\" does not match ^[a-z][a-z0-9-]{0,62}$",
                "error: control/flagsets/b.yaml: line 2: apiKeys[1]: documents[0].flagSets[0].apiKeys[1]: duplicate of documents[0].flagSets[0].apiKeys[0]",
                "error: control/flagsets/b.yaml: line 3: public: public: true cannot be combined with apiKeys",
                "error: control/flagsets/b.yaml: line 7: flags[2]: each entry sets exactly one of key and prefix",
                "error: control/flagsets/b.yaml: line 8: flags[3].connection: connection \"nowhere\" is not one that holds files",
                "error: control/flagsets/b.yaml: line 9: flags[4]: a key or prefix must not start with a slash",
                "error: none.yaml: cannot be read: the object does not exist (named by flagsets/b.yaml)",
            ],
        },
        Matrix {
            name: "flag set file: a value that does not decode, broken rules and unrelated files",
            files: vec![
                (
                    "flagsets/b.yaml",
                    format!(
                        "name: Bad\npublic: maybe\ncolour: {marker}\nflags:\n  - {{connection: control}}\n  - {{}}\n  - {{connection: nowhere, key: c.yaml}}\n"
                    ),
                ),
                ("deploy/values.yaml", format!("image: {marker}\n")),
            ],
            want: &[
                "error: control/flagsets/b.yaml: line 1: name: the flag set name \"Bad\" does not match ^[a-z][a-z0-9-]{0,62}$",
                "error: control/flagsets/b.yaml: line 5: flags[0]: each entry sets exactly one of key and prefix",
                "error: control/flagsets/b.yaml: line 6: flags[1]: each entry sets exactly one of key and prefix",
                "error: control/flagsets/b.yaml: line 7: flags[2].connection: connection \"nowhere\" is not one that holds files",
                "error: control/flagsets/b.yaml: yaml: public: wrong type at line 2 column 9",
                "error: control/flagsets/b.yaml: yaml: unknown field `colour`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 3 column 1",
            ],
        },
        Matrix {
            name: "flag set file: unknown keys hide no rule",
            files: vec![(
                "flagsets/b.yaml",
                format!("colour: {marker}\nshape: 1\nflags: []\n"),
            )],
            want: &[
                "error: control/flagsets/b.yaml: apiKeys: flag set has no API keys (add apiKeys or set public: true)",
                "error: control/flagsets/b.yaml: line 3: flags: needs at least one source",
                "error: control/flagsets/b.yaml: yaml: unknown field `colour`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 1 column 1",
                "error: control/flagsets/b.yaml: yaml: unknown field `shape`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 2 column 1",
            ],
        },
        Matrix {
            name: "flag set file: a name that another file has, and its own files",
            files: vec![
                ("flagsets/a.yaml", "name: same\npublic: true\n".to_owned()),
                (
                    "flagsets/b.yaml",
                    "name: same\npublic: true\nflags:\n  - key: bad.yaml\n  - key: none.yaml\n"
                        .to_owned(),
                ),
                ("bad.yaml", flags("f:\n  variations: {a: 1}\n")),
            ],
            want: &[
                "error: bad.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/b.yaml)",
                "error: control/flagsets/a.yaml: flag set: flagspec: invalid document: documents[0].flagSets[0].sources: needs at least one source",
                "error: control/flagsets/a.yaml: flags: needs at least one source",
                "error: control/flagsets/b.yaml: line 1: name: the flag set name \"same\" is claimed by control/flagsets/a.yaml, which comes first by its object key",
                "error: none.yaml: cannot be read: the object does not exist (named by flagsets/b.yaml)",
            ],
        },
    ]
}

fn document_matrix(marker: &str) -> Vec<Matrix> {
    let header = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n";
    let with = |flags: String, segments: String| {
        vec![
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n"
                    .to_owned(),
            ),
            ("flags/a.yaml", flags),
            ("segs.yaml", segments),
        ]
    };
    vec![
        Matrix {
            name: "flag file: a repeated flag, broken rules, a refused value and unknown keys",
            files: with(
                format!(
                    "one:\n  variations: {{a: {marker}}}\ntwo:\n  variations: {{a: 1}}\n  disable: {marker}\n  extra: {marker}\n  defaultRule: {{variation: a}}\nthree:\n  variations: {{a: 2030-01-01}}\n  defaultRule: {{variation: a}}\none:\n  variations: {{a: 1}}\n"
                ),
                format!("{header}  - {{name: s, members: [u]}}\n"),
            ),
            want: &[
                "error: flags/a.yaml: line 1: one.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: flags/a.yaml: one: the key is written twice at line 11 (named by flagsets/a.yaml)",
                "error: flags/a.yaml: three.variations.a: invalid-value at line 9 (named by flagsets/a.yaml)",
                "error: flags/a.yaml: two.disable: decode error at line 5 (named by flagsets/a.yaml)",
                "warning: flags/a.yaml: unknown key two.extra is ignored",
            ],
        },
        Matrix {
            name: "flag file: an alias that names no anchor, beside faults of the segments file",
            files: with(
                format!("f:\n  variations: {{a: {marker}}}\n  defaultRule: *none\n"),
                format!(
                    "{header}  - {{name: B, members: [{marker}]}}\n  - {{name: c, connection: nowhere}}\n"
                ),
            ),
            want: &[
                "error: flags/a.yaml: line 3: variations: an alias names no anchor (named by flagsets/a.yaml)",
                "error: segs.yaml: line 4: segments[0].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: line 5: segments[1].connection: the connection cannot serve this definition",
            ],
        },
        Matrix {
            name: "segments file: header, decode, rule, repeated key, unknown key and connection",
            files: with(
                FLAG.to_owned(),
                format!(
                    "apiVersion: semaphore/v9\nkind: Segments\nsegments:\n  - {{name: B, memberz: {marker}, members: [{marker}]}}\n  - {{name: c, members: {marker}}}\n  - name: ghost\n    connection: nowhere\n    connection: {marker}\n  - {{members: [{marker}]}}\n"
                ),
            ),
            want: &[
                "error: segs.yaml: line 1: apiVersion: unsupported apiVersion (named by flagsets/a.yaml)",
                "error: segs.yaml: line 4: segments[0].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: line 7: segments[2].connection: the connection cannot serve this definition",
                "error: segs.yaml: segments[1].members: decode error at line 5 (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[2].connection: the key is written twice at line 8 (named by flagsets/a.yaml)",
                "error: segs.yaml: line 9: segments[3].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "warning: segs.yaml: unknown key segments[0].memberz is ignored",
            ],
        },
        Matrix {
            name: "definitions of an unknown connection beside a broken rule and a broken flag file",
            files: with(
                format!("f:\n  variations: {{a: {marker}}}\n"),
                format!(
                    "{header}  - {{name: ghost, connection: nowhere}}\n  - {{name: BadName, members: [{marker}]}}\n  - {{name: gone, connection: elsewhere}}\n"
                ),
            ),
            want: &[
                "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: segs.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
                "error: segs.yaml: line 5: segments[1].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: line 6: segments[2].connection: the connection cannot serve this definition",
            ],
        },
        Matrix {
            name: "flags block of the bootstrap file: rejected definitions beside a broken flag file",
            files: vec![
                (
                    "bootstrap.yaml",
                    "version: 2\nconnections:\n  control: {type: file, path: .}\nflags:\n  sources:\n    - {connection: control, key: flags/a.yaml}\n  segments:\n    - {connection: control, key: segs.yaml}\n"
                        .to_owned(),
                ),
                ("flags/a.yaml", format!("f:\n  variations: {{a: {marker}}}\n")),
                (
                    "segs.yaml",
                    format!(
                        "{header}  - {{name: ghost, connection: nowhere}}\n  - {{name: ok, members: [{marker}], extra: 1}}\n"
                    ),
                ),
            ],
            want: &[
                "error: flags/a.yaml: line 1: f.defaultRule: missing default rule",
                "error: segs.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
                "warning: segs.yaml: unknown key segments[1].extra is ignored",
            ],
        },
    ]
}

#[test]
fn check_cuts_the_broken_rules_of_a_flag_set_file_at_twenty() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let entries = "  - {}\n".repeat(25);
    let set = format!("public: true\nflags:\n{entries}");
    write_file(dir.path(), "flagsets/a.yaml", &set);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    let told = ran.err.replace(&format!("{root}/"), "");
    let mut told: Vec<&str> = told
        .lines()
        .filter(|line| line.contains("flags[") || line.contains("are not told"))
        .collect();
    told.sort_unstable();
    let mut want: Vec<String> = (0..20)
        .map(|at| {
            let line = at + 3;
            format!("error: control/flagsets/a.yaml: line {line}: flags[{at}]: each entry sets exactly one of key and prefix")
        })
        .collect();
    want.push("error: control/flagsets/a.yaml: 5 more broken rules are not told".to_owned());
    want.sort_unstable();
    assert_eq!(told, want);
}

/// The proof of "every problem of every file, with line and key path": each row holds faults of several classes, and
/// its whole output is compared.
#[test]
fn check_tells_every_fault_class_of_every_file_kind() {
    let marker = marker();
    let rows = bootstrap_matrix(&marker)
        .into_iter()
        .chain(set_file_matrix(&marker))
        .chain(document_matrix(&marker));
    let mut wrong = Vec::new();
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        for (name, text) in &row.files {
            write_file(dir.path(), name, text);
        }
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        assert_eq!(ran.code, Some(1), "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: {}", row.name, ran.err);
        let told = ran.err.replace(&format!("{root}/"), "");
        let mut told: Vec<&str> = told.lines().collect();
        told.sort_unstable();
        let mut want = row.want.to_vec();
        want.sort_unstable();
        if told != want {
            wrong.push(format!("== {}\n{}", row.name, told.join("\n")));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

struct Together {
    name: &'static str,
    files: Vec<(&'static str, String)>,
    // each is a part of one line of standard error
    told: &'static [&'static str],
    untold: &'static [&'static str],
}

fn together_cases(marker: &str) -> Vec<Together> {
    let boot = |text: String| vec![("bootstrap.yaml", text)];
    vec![
        Together {
            name: "bootstrap: names, connection types, declared checks, rules and wiring",
            files: boot(
                "version: 2\nconnections:\n  control: {type: file, path: .}\n  Bad_Name: {type: file, path: .}\n  dyn: {type: dynamodb, table: t, region: r}\n  kin: {type: kinesis}\n  vk: {type: valkey, sentinel: {masterName: m}, addresses: [nohost]}\n  bucket: {type: s3, region: r, bucket: b, caBundleFile: /x, client: {retryMode: legacy}}\n  other: {type: valkey, addresses: ['h:1'], tls: {enable: true, serverName: s}}\nflagSets:\n  jitter: 7\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: dyn, prefix: d/}\n    - {connection: kin, prefix: k/}\n"
                    .to_owned(),
            ),
            told: &[
                "connections.Bad_Name: name does not match",
                "connections.dyn.type: dynamodb",
                "connections.kin.type: kinesis",
                "connections.vk.sentinel",
                "connections.vk.addresses[0]",
                "flagSets.jitter: expected",
                "caBundleFile",
                "retryMode",
                "tls.serverName",
            ],
            untold: &[],
        },
        Together {
            name: "bootstrap: missing fields and broken rules beside values that do not decode",
            files: boot(format!(
                "connections:\n  control: {{type: file, path: .}}\n  b: {{type: s3, bucket: x, endpoint: 'ftp://x'}}\nflags:\n  sources:\n    - {{key: a.yaml}}\n    - {{connection: nowhere, key: a.yaml}}\nflagSets:\n  jitter: 7\n  pollInterval: {marker}\n"
            )),
            told: &[
                "missing field `version`",
                "missing field `region`",
                "flags.sources[0]: missing field `connection`",
                "pollInterval",
                "flagSets.jitter: expected",
                "connections.b.endpoint",
                "\"nowhere\" is not a connection",
            ],
            untold: &["unwritten", "version 2 required", "connections.b.region"],
        },
    ]
}

fn together_file_cases(marker: &str) -> Vec<Together> {
    let ignored: Vec<String> = (10..32)
        .map(|at| format!("  zz{at}: {{x: 1, x: 2}}\n"))
        .collect();
    let ignored = ignored.concat();
    vec![
        Together {
            name: "flag file: a fault of one variation or share hides no other",
            files: one(
                "h:\n  variations: {a: 1, b: x, c: ~}\n  defaultRule: {name: d, percentage: {zz: -1}}\n",
            ),
            told: &[
                "h.variations",
                "nil value for variation c",
                "negative, not finite or above 100",
                "a variation does not exist",
            ],
            untold: &["Valid"],
        },
        Together {
            name: "flag file: a flag with a value that does not decode is judged by the other rules",
            files: one(&format!(
                "f:\n  variations: {{a: 1, b: 2}}\n  disable: {marker}\n  targeting:\n    - 7\n    - {{query: 'a eq 1', variation: zz}}\ng:\n  variations: 7\n  targeting:\n    - {{variation: a}}\nh:\n  variations: {{a: 1, b: 2030-01-01}}\n  defaultRule: {{variation: b}}\ni:\n  variations: {{a: 1}}\n  defaultRule: {{variation: {{}}}}\n"
            )),
            told: &[
                "f.disable: decode error",
                "f.defaultRule: missing default rule",
                "line 6: f.targeting[1]: invalid variation: it does not exist",
                "g.variations: decode error",
                "g.targeting[0]: each targeting should have a query",
                "g.defaultRule: missing default rule",
                "h.variations.b: invalid-value",
            ],
            untold: &[
                "no variation available",
                "h.defaultRule",
                "i.defaultRule: impossible",
            ],
        },
        Together {
            name: "the flag files are checked beside a broken rule of the bootstrap file",
            files: vec![
                (
                    "bootstrap.yaml",
                    BOOTSTRAP.replace("flagSets:\n", "flagSets:\n  jitter: 7\n"),
                ),
                ("flagsets/a.yaml", set(PUBLIC, "flags/a.yaml")),
                ("flags/a.yaml", "f:\n  variations: {a: 1}\n".to_owned()),
            ],
            told: &[
                "flagSets.jitter: expected",
                "f.defaultRule: missing default rule",
            ],
            untold: &["Valid"],
        },
        Together {
            name: "set file: refused key entries hide no key setting",
            files: vec![(
                "flagsets/a.yaml",
                format!("apiKeys: [{marker}, 5, ' ', {marker}, [1]]\npublic: true\n"),
            )],
            told: &[
                "apiKeys entries must be strings",
                "apiKeys[4]: apiKeys entries must be strings",
                "apiKeys[2]: apiKeys must not contain an empty key",
                "apiKeys[3]: documents[0]",
                "public: true cannot be combined with apiKeys",
            ],
            untold: &["flag set has no API keys"],
        },
        Together {
            name: "set file: a refused public hides no key setting",
            files: vec![(
                "flagsets/a.yaml",
                "public: maybe\napiKeys: [' ']\n".to_owned(),
            )],
            told: &[
                "public: wrong type",
                "apiKeys[0]: apiKeys must not contain an empty key",
            ],
            untold: &["cannot be combined", "flag set has no API keys"],
        },
        Together {
            name: "flag file: nothing below any unknown key is judged",
            files: one(&format!("{FLAG}{ignored}g:\n  disable: [1]\n")),
            told: &[
                "unknown key f.zz29 is ignored",
                "2 more unknown keys are not told",
            ],
            untold: &["written twice", "unknown key f.zz30"],
        },
    ]
}

#[test]
fn check_tells_every_fault_at_once() {
    let marker = marker();
    let mut wrong = Vec::new();
    let rows = together_cases(&marker)
        .into_iter()
        .chain(together_file_cases(&marker));
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        for (name, text) in &row.files {
            write_file(dir.path(), name, text);
        }
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        assert!(!ran.err.contains(&marker), "{}: {}", row.name, ran.err);
        let missed: Vec<&str> = row
            .told
            .iter()
            .filter(|part| !ran.err.contains(**part))
            .copied()
            .collect();
        let extra: Vec<&str> = row
            .untold
            .iter()
            .filter(|part| ran.err.contains(**part))
            .copied()
            .collect();
        if !missed.is_empty() || !extra.is_empty() || ran.code == Some(2) {
            wrong.push(format!(
                "== {}\nmissed {missed:?}\nextra {extra:?}\n{}",
                row.name, ran.err
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

struct Whole {
    name: &'static str,
    // `MARKER` in a text stands for the value that no line may hold
    files: &'static [(&'static str, &'static str)],
    want: &'static [&'static str],
}

/// Each file has several faults that once hid each other: all of the output is compared, so a fault that is not told,
/// and a line that no fault gives, both fail the row.
#[test]
fn check_tells_every_fault_beside_every_other() {
    let marker = marker();
    let wrong: Vec<String> = std::thread::scope(|scope| {
        let mut rows = Vec::new();
        for row in WHOLE_CASES {
            let marker = &marker;
            rows.push(scope.spawn(move || wrong_of(row, marker)));
        }
        rows.into_iter()
            .filter_map(|row| row.join().unwrap())
            .collect()
    });
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The output of a row that is not the one it wants.
fn wrong_of(row: &Whole, marker: &str) -> Option<String> {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    for (name, text) in row.files {
        write_file(dir.path(), name, &text.replace("MARKER", marker));
    }
    let root = dir.path().to_string_lossy();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), &root]);
    assert_eq!(ran.code, Some(1), "{}: {}", row.name, ran.err);
    assert!(
        !ran.err.contains(marker),
        "{}: a marker is printed",
        row.name
    );
    let told = ran.err.replace(&format!("{root}/"), "");
    let mut told: Vec<&str> = told.lines().collect();
    told.sort_unstable();
    let mut want = row.want.to_vec();
    want.sort_unstable();
    (told != want).then(|| format!("== {}\n{}", row.name, told.join("\n")))
}

/// What the load of one file stops at, in its own words; `None` for a file it reads.
fn load_fault(name: &str, text: &str) -> Option<String> {
    if name == "bootstrap.yaml" {
        let refused = Bootstrap::from_yaml_with(text, &Overrides::default()).err();
        return refused.map(|refused| refused.to_string());
    }
    if name.starts_with("flagsets/") {
        return SetFile::from_yaml(text)
            .err()
            .map(|error| error.to_string());
    }
    if text.contains("Segments") {
        let refused = SegmentsDocument::from_yaml_noting(text).err();
        return refused.map(|refused| refused.to_string());
    }
    let refused = Flags::from_yaml_noting(text).err();
    refused.map(|refused| refused.to_string())
}

/// The whole first fault that the load of each file of a row stops at is among those of a check.
#[test]
fn check_tells_the_fault_the_start_stops_at() {
    let marker = marker();
    let mut wrong = Vec::new();
    let whole = WHOLE_CASES.iter().map(|row| {
        let files = row.files.iter();
        let files = files.map(|(name, text)| (*name, text.replace("MARKER", &marker)));
        (row.name, files.collect::<Vec<_>>())
    });
    let matrix = bootstrap_matrix(&marker)
        .into_iter()
        .map(|row| (row.name, row.files));
    let together = together_cases(&marker)
        .into_iter()
        .map(|row| (row.name, row.files));
    for (name, files) in whole.chain(matrix).chain(together) {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        for (file, text) in &files {
            write_file(dir.path(), file, text);
        }
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        for (file, text) in &files {
            let Some(first) = load_fault(file, text) else {
                continue;
            };
            // a file that nothing names is not read by either
            let read = *file == "bootstrap.yaml" || ran.err.contains(file);
            // of a repeated key the check names the path, and reads on
            let told = |line: &str| {
                if line.contains("a key is repeated") {
                    return ran.err.contains("the key is written twice");
                }
                // of a repeated key in a flag or segments file the load says only where
                let twice = line
                    .strip_prefix("decode error at line ")
                    .is_some_and(|at| {
                        ran.err
                            .contains(&format!("it is written twice at line {at} "))
                    });
                twice || ran.err.contains(line)
            };
            if read && !first.lines().all(told) {
                wrong.push(format!(
                    "== {name}: {file}: the load says {first}\n{}",
                    ran.err
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const WHOLE_CASES: &[Whole] = &[
    Whole {
        name: "the positional folder is no connection's when an entry of connections is not read",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  a: {type: [1], path: .}\n  b: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n    - {connection: b, prefix: other/}\n",
            ),
            (
                "other/b.yaml",
                "public: true\nflags:\n  - key: missing.yaml\n",
            ),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.a.type: invalid value, expected variant identifier at line 3 column 13",
            "warning: bootstrap.yaml: not checked: connections.a: it is not read, so nothing that goes through it is checked",
            "warning: bootstrap.yaml: not checked: flagSets.sources[0]: the files it names are not read, for its connection is not read",
            "warning: bootstrap.yaml: not checked: the files of the folder: not every entry of connections is read; give each flag connection its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a refused mode below a merge key of a segment definition",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - &b {name: a, connection: control, mode: sometimes, layout: keys}\n  - {<<: *b, name: c}\n  - {<<: [*b], name: d}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 4: segments[1].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 4: segments[2].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: segments[0].mode: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[1].mode: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[2].mode: decode error at line 4 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a refused connection below a merge key of a set file entry",
        files: &[(
            "flagsets/a.yaml",
            "public: true\nflags:\n  - &d {connection: [x], key: a.yaml}\n  - {<<: *d, key: b.yaml}\n  - {<<: [*d], key: c.yaml}\n",
        )],
        want: &[
            "error: control/flagsets/a.yaml: yaml: flags[0].connection: invalid value, expected a string at line 3 column 21",
            "warning: control/flagsets/a.yaml: not checked: flags[0]: the files it names are not read, for its connection is not read",
            "warning: control/flagsets/a.yaml: not checked: flags[1]: the files it names are not read, for its connection is not read",
            "warning: control/flagsets/a.yaml: not checked: flags[2]: the files it names are not read, for its connection is not read",
        ],
    },
    Whole {
        name: "a member id written twice in a segments file is not named",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "segs.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, members: {MARKER: 1, MARKER: 2}}\n  - {name: r, members: [{MARKER: 1, MARKER: 2}]}\n",
            ),
        ],
        want: &[
            "error: segs.yaml: segments[0].members: a key there is not allowed: it is written twice at line 4 (named by flagsets/a.yaml)",
            "error: segs.yaml: segments[0].members: decode error at line 4 (named by flagsets/a.yaml)",
            "error: segs.yaml: segments[1].members[0]: a key there is not allowed: it is written twice at line 5 (named by flagsets/a.yaml)",
            "error: segs.yaml: segments[1].members[0]: decode error at line 5 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a key written twice below a value of a flag is not named, a setting and a name are",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: {MARKER: 1, MARKER: 2}, b: 1, b: 2}\n  defaultRule: {variation: a}\n  metadata: {owner: {MARKER: 1, MARKER: 2}}\n  targeting:\n    - {name: n, query: q, query: r, variation: a}\n  scheduledRollout:\n    - {date: 2030-01-01T00:00:00Z, variations: {c: [{MARKER: 1, MARKER: 2}]}}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.metadata.owner: a key there is not allowed: it is written twice at line 4 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.scheduledRollout[0].variations.c[0]: a key there is not allowed: it is written twice at line 8 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[0].query: the key is written twice at line 6 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.variations.a: a key there is not allowed: it is written twice at line 2 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.variations.b: the key is written twice at line 2 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 2: f.variations: all variations should have the same type (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.targeting[0]: invalid query (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a sentinel block without masterName is told as lacking it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {addresses: [a:1]}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `masterName` at line 4 column 6",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a sentinel block without addresses is told as lacking them",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {masterName: m}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `addresses` at line 4 column 6",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "an empty sentinel block is told as lacking both",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `addresses` at line 4 column 6",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `masterName` at line 4 column 6",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a flag file entry without key is told as lacking it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [a:1], flagFiles: [{prefix: p}]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `key` at line 4 column 6 (connections.v.flagFiles[0], line 4)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a later flag file entry without key is told as lacking it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [a:1], flagFiles: [{key: k.json}, {prefix: p}]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `key` at line 4 column 6 (connections.v.flagFiles[1], line 4)",
            "warning: bootstrap.yaml: ignored: connections.v.flagFiles",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a refused masterName is not told as missing",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {addresses: [a:1], masterName: [x]}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: invalid value, expected a string at line 4 column 6 (connections.v.sentinel.masterName, line 4)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "refused sentinel addresses are not told as missing",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {addresses: 7, masterName: m}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: invalid value, expected a sequence at line 4 column 6 (connections.v.sentinel.addresses, line 4)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a refused flag file key is not told as missing",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [a:1], flagFiles: [{key: [x]}]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: invalid value, expected a string at line 4 column 6 (connections.v.flagFiles[0], line 4)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a refused flushInterval does not hide the brace of the key prefix",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [a:1]}\nexporters: {u: {kind: valkey, connection: v, keyPrefix: \"a{b}\", flushInterval: soon, eventType: usage}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: exporter \"u\": keyPrefix must not hold a brace",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.u: expected a positive duration such as \"30s\" at line 5 column 12 (exporters.u.flushInterval, line 5)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a refused step date makes no incomplete rollout",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n  scheduledRollout:\n    - {date: soon, targeting: [{name: r, query: 'a eq \"1\"', progressiveRollout: {initial: {variation: on, percentage: 0, date: 2020-01-01T00:00:00Z}}}]}\n    - {date: 2020-02-01T00:00:00Z, targeting: [{name: r, progressiveRollout: {end: {variation: off, percentage: 100, date: 2020-03-01T00:00:00Z}}}]}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.scheduledRollout[0].date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 5 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a connection named like the stand-in is still told as undeclared",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  jitter: 7\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: unwritten-field, prefix: sets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connection: \"unwritten-field\" is not a connection of the file (flagSets.sources[1].connection, line 8)",
            "error: bootstrap.yaml: flagSets.jitter: expected a number from 0 up to, not including, 1 (line 5)",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "refused flag files of one connection leave the rules of another",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  a: {type: valkey, addresses: ['h:1'], flagFiles: 7}\n  b: {type: valkey, addresses: ['h:1'], flagFiles: [{key: k.json}, {key: k.json}]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.b.flagFiles[1]: duplicate name: same key as flagFiles[0] (line 5)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.a: invalid value, expected a sequence at line 4 column 6 (connections.a.flagFiles, line 4)",
            "warning: bootstrap.yaml: ignored: connections.b.flagFiles",
            "warning: bootstrap.yaml: not checked: connections.a: the store is not dialled",
            "warning: bootstrap.yaml: not checked: connections.b: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "an exporter on a connection that is not read is not told again",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  vk: {type: [1]}\nexporters:\n  x: {kind: valkey, connection: vk, eventType: usage}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: the files of the folder: not every entry of connections is read; give each flag connection its folder with --connection-folder NAME=FOLDER",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.vk.type: invalid value, expected variant identifier at line 4 column 14",
            "warning: bootstrap.yaml: not checked: connections.vk: it is not read, so nothing that goes through it is checked",
        ],
    },
    Whole {
        name: "a refused date of a scheduled rollout is told alone",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "m:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      defaultRule:\n        progressiveRollout:\n          initial: {variation: a, date: nope}\n          end: {variation: a, date: 2031-01-01T00:00:00Z}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: m.scheduledRollout[0].defaultRule.progressiveRollout.initial.date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 8 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a variation of a scheduled step with a refused value is still declared",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "v:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      variations: {b: 2030-01-01, c: 1}\n      defaultRule: {variation: b}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: v.scheduledRollout[0].variations.b: invalid-value at line 6 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a null scheduled step keeps its place",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "n:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - ~\n    - {date: 2030-01-01T00:00:00Z, defaultRule: {variation: zz}}\n    - 7\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: line 6: n.scheduledRollout[1]: invalid variation: it does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: n.scheduledRollout[2]: decode error at line 7 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a flag named below another hides none of its faults",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "a:\n  variations: {x: 1}\na.defaultRule:\n  variations: {x: 1}\n  defaultRule: {variation: [1]}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: a.defaultRule.defaultRule.variation: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 1: a.defaultRule: missing default rule (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "an unknown startup value and a negative maxOverdue are told once, as what they are",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: ., startup: zz}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nsegments: {resolver: {maxOverdue: -1}}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: segments.resolver.maxOverdue: invalid value: expected at least 1 (line 7)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.control: invalid value, expected `skip` at line 3 column 12 (connections.control.startup, line 3)",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a rule after a null one keeps its place in the list",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "h:\n  variations: {a: 1}\n  targeting:\n    - null\n    - {query: 'a eq 1', variation: nope}\n  defaultRule: {variation: a}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: line 5: h.targeting[1]: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a refused name or credentials type hides only the rules that read it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  s: {type: s3, bucket: b, region: r, credentials: {type: [1], roleArn: [1], sessionName: [1], externalId: {}}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nserver:\n  listeners:\n    - {name: [1], address: nope, maxConnections: -1}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: server.listeners[0].address: the address is not bound",
            "error: bootstrap.yaml: bootstrap file: server.listeners[0].address: invalid value: expected host:port such as :1031 (line 10)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.s: invalid value, expected a string at line 4 column 6 (connections.s.credentials.roleArn, line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.s: invalid value, expected a string at line 4 column 6 (connections.s.credentials.sessionName, line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.s: invalid value, expected string or map at line 4 column 6 (connections.s.credentials.type, line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: server.listeners[0].name: invalid value, expected a string at line 10 column 14",
            "error: bootstrap.yaml: server.listeners[0].maxConnections: expected zero (no cap) or more (line 10)",
            "warning: bootstrap.yaml: not checked: connections.s.credentials: the secret is not resolved",
            "warning: bootstrap.yaml: not checked: connections.s: the bucket is not read and no credentials are looked up",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (control, s); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a refused rule name or variation called name hides no other fault of its flag",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  targeting:\n    - {name: [1], query: 'a eq 1', variation: nope}\n  defaultRule: {name: {a: 1}, percentage: {}}\ng:\n  variations: {name: 2030-01-01, a: 1}\n  defaultRule: {variation: nope}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.defaultRule.name: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[0].name: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: g.variations.name: invalid-value at line 7 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 4: f.targeting[0]: invalid variation: it does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 5: f.defaultRule: invalid percentages: should not be empty (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 8: g.defaultRule: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a connection name that holds a value after a colon is told without it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  \"password:MARKER\": {type: valkey, addresses: ['h:1']}\n  \"token:MARKER\": {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: \"token:MARKER\", prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.password: name does not match ^[a-z][a-z0-9-]{0,62}$ (line 2)",
            "error: bootstrap.yaml: connections.token: name does not match ^[a-z][a-z0-9-]{0,62}$ (line 2)",
            "warning: bootstrap.yaml: not checked: connections.password: the store is not dialled",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (control, token); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a refused value of the bootstrap file still counts as written for the rules of what goes together",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  s: {type: s3, bucket: b, region: r, credentials: {type: chain, roleArn: [MARKER]}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nauth: {adminKeys: [{fromEnv: [MARKER], fromFile: x}]}\nserver:\n  listeners:\n    - {name: a, address: ':1', protocols: [http1], tls: {keyFile: [MARKER]}}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: server.listeners[0].address: the address is not bound",
            "error: bootstrap.yaml: auth.adminKeys[0]: a secret takes exactly one of fromEnv, fromEnvB64, fromFile (line 8)",
            "error: bootstrap.yaml: bootstrap file: connections.s.credentials.roleArn: key not allowed here: not valid for Type \"chain\" (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: auth.adminKeys[0]: data did not match any variant of untagged enum AdminKey at line 8 column 20 (auth.adminKeys[0].fromEnv, line 8)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.s: invalid value, expected a string at line 4 column 6 (connections.s.credentials.roleArn, line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: server.listeners[0].tls.keyFile: invalid value, expected a string at line 11 column 67",
            "error: bootstrap.yaml: server.listeners[0].tls.certFile: certFile and keyFile go together (line 11)",
            "warning: bootstrap.yaml: not checked: auth.adminKeys[0]: the secret is not resolved",
            "warning: bootstrap.yaml: not checked: connections.s: the bucket is not read and no credentials are looked up",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (control, s); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a definition whose name does not read is still judged against its connection",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: [1], connection: control}\n  - {name: [2], connection: control}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 5: segments[1].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: segments[0].name: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[1].name: decode error at line 5 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "each refused value of an exporter has its own line with its field",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [\"h:6379\"]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nexporters:\n  e:\n    kind: valkey\n    connection: v\n    eventType: usage\n    flushInterval: MARKER\n    drainTimeout: MARKER\n    blockTimeout: MARKER\n    retry: {initialBackoff: MARKER, maxBackoff: MARKER}\n    meta: {a: [MARKER], b: [MARKER]}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.blockTimeout, line 15)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.drainTimeout, line 14)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.flushInterval, line 13)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.retry.initialBackoff, line 16)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.retry.maxBackoff, line 16)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: invalid value, expected a string at line 9 column 3 (exporters.e.meta.a, line 17)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: invalid value, expected a string at line 9 column 3 (exporters.e.meta.b, line 17)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "an unknown key of an lru block hides no rule of the block",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: q\n    connection: control\n    mode: lookup\n    lru: {maxEntries: 0, shards: 0, other: 1}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 5: segments[0].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 7: segments[0].lru.maxEntries: must be at least 1 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 7: segments[0].lru.shards: must be at least 1 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[0].lru: decode error at line 7 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a refused value of a set file entry hides no rule of the entry",
        files: &[(
            "flagsets/a.yaml",
            "public: true\nflags:\n  - {connection: [MARKER], key: /a.yaml}\n  - {connection: [MARKER], key: ../a.yaml, prefix: /b}\n  - {prefix: [MARKER], connection: nowhere}\n",
        )],
        want: &[
            "error: control/flagsets/a.yaml: line 3: flags[0]: a key or prefix must not start with a slash",
            "error: control/flagsets/a.yaml: line 4: flags[1]: a key or prefix must not hold a . or .. element",
            "error: control/flagsets/a.yaml: line 4: flags[1]: a key or prefix must not start with a slash",
            "error: control/flagsets/a.yaml: line 4: flags[1]: each entry sets exactly one of key and prefix",
            "error: control/flagsets/a.yaml: line 5: flags[2].connection: connection \"nowhere\" is not one that holds files",
            "error: control/flagsets/a.yaml: yaml: flags[0].connection: invalid value, expected a string at line 3 column 18",
            "error: control/flagsets/a.yaml: yaml: flags[1].connection: invalid value, expected a string at line 4 column 18",
            "error: control/flagsets/a.yaml: yaml: flags[2].prefix: invalid value, expected a string at line 5 column 14",
            "warning: control/flagsets/a.yaml: not checked: flags[0]: the files it names are not read, for its connection is not read",
            "warning: control/flagsets/a.yaml: not checked: flags[1]: the files it names are not read, for its connection is not read",
            "warning: control/flagsets/a.yaml: not checked: flags[2]: the files it names are not read, for its key or prefix is not read",
        ],
    },
    Whole {
        name: "a refused value of a segment definition hides no rule of the values beside it",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, connection: control, mode: lookup, version: {key: [MARKER], interval: zz}}\n  - {name: r, connection: [MARKER], layout: keys, version: {interval: 5s}}\n  - {name: s, members: MARKER, mode: lookup}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 4: segments[0].version.interval: is not a duration such as 5s (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 5: segments[1].layout: the keys layout is lookup-only (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 5: segments[1].version.interval: needs a key (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 6: segments[2].mode: is for a dynamic segment: a static segment has members (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[0].version.key: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[1].connection: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[2].members: decode error at line 6 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "more refused values than are told leave the broken rules of the flag told",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  targeting:\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n  defaultRule: {variation: zz}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.targeting[0].disable: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[10].disable: decode error at line 14 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[11].disable: decode error at line 15 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[12].disable: decode error at line 16 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[13].disable: decode error at line 17 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[14].disable: decode error at line 18 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[15].disable: decode error at line 19 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[16].disable: decode error at line 20 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[17].disable: decode error at line 21 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[18].disable: decode error at line 22 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[19].disable: decode error at line 23 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[1].disable: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[2].disable: decode error at line 6 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[3].disable: decode error at line 7 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[4].disable: decode error at line 8 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[5].disable: decode error at line 9 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[6].disable: decode error at line 10 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[7].disable: decode error at line 11 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[8].disable: decode error at line 12 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[9].disable: decode error at line 13 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f: 2 more faults are not told (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 26: f.defaultRule: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a set file entry and a segment definition with two kinds at once hide no other fault",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - {key: /x.yaml, prefix: ../y}\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, connection: main, members: [a, a], version: {interval: '5s'}}\n",
            ),
        ],
        want: &[
            "error: control/flagsets/a.yaml: line 3: flags[0]: a key or prefix must not hold a . or .. element",
            "error: control/flagsets/a.yaml: line 3: flags[0]: a key or prefix must not start with a slash",
            "error: control/flagsets/a.yaml: line 3: flags[0]: each entry sets exactly one of key and prefix",
            "error: flags/s.yaml: line 4: segments[0].members[1]: is a duplicate of an earlier member (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 4: segments[0].version.interval: needs a key (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 4: segments[0]: has both a connection (dynamic) and members (static): give one (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a null and a refused rule move no later place",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "k:\n  variations: {a: 1}\n  targeting:\n    - ~\n    - 9\n    - {query: 'x eq 1', variation: zz}\n  defaultRule: {variation: a}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: k.targeting[1]: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: k.targeting[2]: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "one valkey connection with five faults",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  seg:\n    type: valkey\n    addresses: [nope]\n    db: MARKER\n    atomic: MARKER\n    timeouts: {io: MARKER}\n    password: {fromEnv: A, fromFile: b}\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.seg.password: a secret takes exactly one of fromEnv, fromEnvB64, fromFile (line 9)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.seg: expected a positive duration such as \"30s\" at line 4 column 5 (connections.seg.timeouts.io, line 8)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.seg: invalid value, expected a boolean at line 4 column 5 (connections.seg.atomic, line 7)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.seg: invalid value, expected i64 at line 4 column 5 (connections.seg.db, line 6)",
            "error: bootstrap.yaml: connections.seg.addresses[0]: invalid value: expected host:port (line 5)",
            "warning: bootstrap.yaml: not checked: connections.seg.password: the secret is not resolved",
            "warning: bootstrap.yaml: not checked: connections.seg: the store is not dialled",
            "warning: bootstrap.yaml: connections.seg: valkey password is sent without TLS",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "one s3 connection with five faults",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  bk:\n    type: s3\n    credentials: {type: MARKER}\n    endpoint: MARKER\n    caBundleFile: ca.pem\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: bk, prefix: b/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: S3 connection `bk`: caBundleFile is not supported",
            "error: bootstrap.yaml: bootstrap file: connections.bk.endpoint: expected an http or https URL (line 7)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.bk: invalid value, expected one of ``, `chain`, `static`, `assumeRole`, `webIdentity` at line 5 column 5 (connections.bk.credentials.type, line 6)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.bk: missing field `region` at line 5 column 5",
            "error: bootstrap.yaml: flagSets.sources[1].connection: connection \"bk\" sets no bucket (line 12)",
            "warning: bootstrap.yaml: not checked: connections.bk: the bucket is not read and no credentials are looked up",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (bk, control); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "an unknown key of server beside the other faults of it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nnotifiers: [x]\nserver:\n  frob: MARKER\n  unixSocketPath: /x\n  configSync: {minInterval: 1ms}\n  listeners:\n    - {name: api, address: nope, protocols: [h2c, h2], extra: 1}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: server.listeners[0].address: the address is not bound",
            "error: bootstrap.yaml: bootstrap file: server.listeners[0].address: invalid value: expected host:port such as :1031 (line 13)",
            "error: bootstrap.yaml: bootstrap file: yaml: server.listeners[0]: unknown field `extra`, expected one of `tls`, `name`, `address`, `role`, `protocols`, `maxConnections` at line 13 column 56",
            "error: bootstrap.yaml: bootstrap file: yaml: server: unknown field `frob`, expected one of `inProcessEvaluation`, `streams`, `ofrepEventStream`, `validateFlags`, `collector`, `unixSocketPath`, `unixSocketMode`, `listeners`, `shutdown`, `ops`, `evaluation`, `configSync`, `allowContextDateTime`, `versionHeader`, `hideBanner` at line 9 column 3",
            "error: bootstrap.yaml: server.configSync.minInterval: expected at least 1s (line 11)",
            "error: bootstrap.yaml: server.listeners[0].protocols[0]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2) (line 13)",
            "error: bootstrap.yaml: server.unixSocketPath: not supported by semaffore (line 10)",
            "warning: bootstrap.yaml: ignored: notifiers",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "unknown keys of flagSets, tracing and a listener beside their rules",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  jitter: 7\n  nope: 1\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: nowhere, prefix: a/}\nobservability:\n  tracing: {bogus: 1, otlpEndpoint: 'ftp://x', skipPaths: [x]}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connection: \"nowhere\" is not a connection of the file (flagSets.sources[1].connection, line 9)",
            "error: bootstrap.yaml: bootstrap file: yaml: flagSets: unknown field `nope`, expected one of `pollInterval`, `jitter`, `maxObjects`, `eventAccelerator`, `sources` at line 6 column 3",
            "error: bootstrap.yaml: bootstrap file: yaml: observability.tracing: unknown field `bogus`, expected one of `otlpEndpoint`, `serviceName`, `sampler`, `skipPaths`, `spanAttributes`, `trustedCaller` at line 11 column 13",
            "error: bootstrap.yaml: flagSets.jitter: expected a number from 0 up to, not including, 1 (line 5)",
            "error: bootstrap.yaml: observability.tracing.otlpEndpoint: expected an http or https URL with a host and no user name or password (line 11)",
            "error: bootstrap.yaml: observability.tracing.skipPaths[0]: expected a path that starts with /, an entry ending in * is a prefix (line 11)",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "an unknown key and no path of the flag connection",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: file, colour: MARKER}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
            ),
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            ("flags/a.yaml", "f:\n  variations: {a: 1}\n"),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.control.path: required value missing (line 3)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.control: unknown field `colour`, expected one of `maxRequestsPerSecond`, `path`, `startup` at line 3 column 12",
            "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "an unknown key of the flag connection checks its files",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: file, path: ., colour: MARKER}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
            ),
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            ("flags/a.yaml", "f:\n  variations: {a: 1}\n"),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.control: unknown field `colour`, expected one of `maxRequestsPerSecond`, `path`, `startup` at line 3 column 12",
            "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a flag connection whose type does not read",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: MARKER, path: .}\nflagSets:\n  jitter: 7\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
            ),
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            ("flags/a.yaml", "f:\n  variations: {a: 1}\n"),
        ],
        want: &[
            "warning: bootstrap.yaml: not checked: the files of the folder: not every entry of connections is read; give each flag connection its folder with --connection-folder NAME=FOLDER",
            "error: bootstrap.yaml: bootstrap file: flagSets.jitter: expected a number from 0 up to, not including, 1 (line 5)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.control.type: invalid value, expected one of `file`, `s3`, `valkey`, `azureBlobStorage`, `bitbucket`, `dynamodb`, `github`, `gitlab`, `googleStorage`, `http`, `kinesis`, `kubernetesConfigMap`, `mongodb`, `postgresql`, `redis`, `redshift`, `sqs` at line 3 column 19",
            "warning: bootstrap.yaml: not checked: connections.control: it is not read, so nothing that goes through it is checked",
            "warning: bootstrap.yaml: not checked: flagSets.sources[0]: the files it names are not read, for its connection is not read",
        ],
    },
    Whole {
        name: "a refused value of one connection beside a source of no connection",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  seg: {type: valkey, addresses: ['a:1'], db: MARKER}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: nowhere, prefix: a/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connection: \"nowhere\" is not a connection of the file (flagSets.sources[1].connection, line 8)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.seg: invalid value, expected i64 at line 4 column 8 (connections.seg.db, line 4)",
            "warning: bootstrap.yaml: not checked: connections.seg: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a repeated key beside a bad name and an unusable type",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  Bad_Name: {type: file, path: .}\n  control: {type: file, path: ., path: MARKER}\n  red: {type: redis}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: red, prefix: a/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.Bad_Name: name does not match ^[a-z][a-z0-9-]{0,62}$ (line 3)",
            "error: bootstrap.yaml: bootstrap file: connections.control.path: the key is written twice at line 4",
            "error: bootstrap.yaml: connections.red.type: redis: not supported by semaffore (line 5)",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (Bad_Name, control); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a date and a .nan variation beside unknown variations",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1, b: 2030-01-01, c: .nan}\n  targeting:\n    - {query: 'x eq 1', variation: zz}\n    - {query: 'x eq 1', percentage: {yy: 10, b: 90}}\n  scheduledRollout:\n    - {date: 2030-01-01T00:00:00Z, defaultRule: {variation: ww}}\n  defaultRule: {progressiveRollout: {initial: {variation: vv, date: 2030-01-01T00:00:00Z}, end: {variation: c, percentage: 100, date: 2030-02-01T00:00:00Z}}}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.variations.b: invalid-value at line 2 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.variations.c: decode error at line 2 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 4: f.targeting[0]: invalid variation: it does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 5: f.targeting[1]: invalid percentage: a variation does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 7: f.scheduledRollout[0]: invalid variation: it does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 8: f.defaultRule: invalid progressive rollout, initial variation does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "an unreadable end date beside a missing initial date",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule:\n    progressiveRollout:\n      initial: {variation: a}\n      end: {variation: a, date: MARKER}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.defaultRule.progressiveRollout.end.date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 6 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 3: f.defaultRule: invalid progressive rollout, a step needs a date (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "an unreadable segment member beside the faults of other members",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: one, members: [u, {x: MARKER}, u, '']}\n  - {name: two, members: [[1], b, b], extra: 1}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 4: segments[0].members[2]: is a duplicate of an earlier member (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 4: segments[0].members[3]: is empty or longer than 4096 bytes (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 5: segments[1].members[2]: is a duplicate of an earlier member (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[0].members[1]: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[1].members[0]: decode error at line 5 (named by flagsets/a.yaml)",
            "warning: flags/s.yaml: unknown key segments[1].extra is ignored",
        ],
    },
    Whole {
        name: "a refused list element moves no later place",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - MARKER\n    - {connection: nowhere, prefix: a/}\n    - {connection: control, prefix: /x}\n    - {connection: control, prefix: flagsets/}\n    - {connection: control, prefix: flagsets/}\nflags:\n  sources:\n    - {connection: control, key: a.yaml}\n  apiKeys: [[1], k, k]\n",
        )],
        want: &[
            "error: a.yaml: the object does not exist",
            "error: bootstrap.yaml: bootstrap file: connection: \"nowhere\" is not a connection of the file (flagSets.sources[1].connection, line 7)",
            "error: bootstrap.yaml: bootstrap file: yaml: flagSets.sources[0]: invalid value, expected struct FlagSetSource at line 6 column 7",
            "error: bootstrap.yaml: bootstrap file: yaml: flags.apiKeys[0]: invalid value, expected a string at line 14 column 13",
            "error: bootstrap.yaml: flagSets.sources[2].prefix: expected a key prefix without a leading slash and without .. (line 8)",
            "error: bootstrap.yaml: flagSets.sources[4]: same connection and prefix as flagSets.sources[3] (line 10)",
            "error: bootstrap.yaml: flags.apiKeys[2]: duplicate key: the same API key as flags.apiKeys[1] (line 14)",
        ],
    },
    Whole {
        name: "warnings stand beside faults",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nnotifiers: [x]\nauth:\n  adminKeys: ['']\n",
            ),
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: a, members: [u]}\n  - {name: a, members: [v]}\n",
            ),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: auth.adminKeys[0]: an admin key is not empty (line 9)",
            "warning: a: segment a, kept control/flags/s.yaml, skipped control/flags/s.yaml: a segment name is defined twice: the first definition stands, the later one is not loaded",
            "warning: bootstrap.yaml: ignored: notifiers",
        ],
    },
    Whole {
        name: "a name defined twice in a flag set that is not built",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\napiKeys: [MARKER]\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: a, members: [u]}\n  - {name: a, members: [v]}\n",
            ),
        ],
        want: &[
            "error: control/flagsets/a.yaml: line 1: public: public: true cannot be combined with apiKeys",
            "warning: a: segment a, kept control/flags/s.yaml, skipped control/flags/s.yaml: a segment name is defined twice: the first definition stands, the later one is not loaded",
        ],
    },
    Whole {
        name: "an unknown key of a set file entry still has its file read",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n  - {key: flags/b.yaml, colour: MARKER}\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            ("flags/b.yaml", "g:\n  variations: {a: 1}\n"),
        ],
        want: &[
            "error: control/flagsets/a.yaml: yaml: flags[1]: unknown field `colour`, expected one of `connection`, `key`, `prefix` at line 4 column 25",
            "error: flags/b.yaml: line 1: g.defaultRule: missing default rule (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "every share, variation and step of one rule",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1, b: ~, c: ~}\n  targeting:\n    - {query: 'x eq 1', percentage: {yy: 0, zz: 0}}\n    - {query: 'x eq 1', progressiveRollout: {initial: {}, end: {}}}\n  defaultRule: {progressiveRollout: {end: {variation: zz}}}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: line 2: f.variations: nil value for variation b (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 2: f.variations: nil value for variation c (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 4: f.targeting[0]: invalid percentage: a variation does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 4: f.targeting[0]: invalid percentages: should not be equal to 0 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 5: f.targeting[1]: invalid progressive rollout, a step needs a date (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 5: f.targeting[1]: invalid progressive rollout, a step needs a variation (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.defaultRule: invalid progressive rollout, a step needs a date (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.defaultRule: invalid progressive rollout, end variation does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.defaultRule: invalid progressive rollout, initial and end steps are required (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "every fault of the blocks a load stops at",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nobservability:\n  tracing:\n    otlpEndpoint: 'ftp://x'\n    skipPaths: [x, y]\nserver:\n  unixSocketPath: /x\n  unixSocketMode: '0660'\n  listeners:\n    - {name: api, address: ':1', tls: {certFile: a, minVersion: '1.1'}}\n    - {name: ops, role: ops, address: ':2', protocols: [h2c, h2c, h2]}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: server.listeners[0].address: the address is not bound",
            "warning: bootstrap.yaml: not checked: server.listeners[1].address: the address is not bound",
            "error: bootstrap.yaml: bootstrap file: observability.tracing.skipPaths[0]: expected a path that starts with /, an entry ending in * is a prefix (line 10)",
            "error: bootstrap.yaml: observability.tracing.otlpEndpoint: expected an http or https URL with a host and no user name or password (line 9)",
            "error: bootstrap.yaml: observability.tracing.skipPaths[1]: expected a path that starts with /, an entry ending in * is a prefix (line 10)",
            "error: bootstrap.yaml: server.listeners[0].tls.keyFile: certFile and keyFile go together (line 15)",
            "error: bootstrap.yaml: server.listeners[0].tls.minVersion: expected one of: 1.2, 1.3 (line 15)",
            "error: bootstrap.yaml: server.listeners[1].protocols[0]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2) (line 16)",
            "error: bootstrap.yaml: server.listeners[1].protocols[1]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2) (line 16)",
            "error: bootstrap.yaml: server.listeners[1].protocols[1]: same protocol as protocols[0] (line 16)",
            "error: bootstrap.yaml: server.unixSocketMode: not supported by semaffore (line 13)",
            "error: bootstrap.yaml: server.unixSocketPath: not supported by semaffore (line 12)",
            "warning: bootstrap.yaml: not checked: server.listeners[0].tls: the certificate and the key are loaded by the start",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "every wiring and topology fault of a valkey connection",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  seg:\n    type: valkey\n    addresses: ['a:1']\n    sentinel: {masterName: m, addresses: ['b:1']}\n    tls: {enable: true, serverName: n}\n    client: {ReplicaOnly: true, SelectDB: 1}\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connection \"seg\": tls.serverName (the GLIDE client checks the certificate against the address host) is not supported yet",
            "error: bootstrap.yaml: bootstrap file: connections.seg.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 3)",
            "error: bootstrap.yaml: connections.seg.client.ReplicaOnly (the GLIDE client finds and follows the topology itself): not supported by semaffore (line 8)",
            "error: bootstrap.yaml: connections.seg.client.SelectDB (the GLIDE client finds and follows the topology itself): not supported by semaffore (line 8)",
            "warning: bootstrap.yaml: not checked: connections.seg: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "unknown keys below a block and a lacking field",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {prefix: b/, colour: 1}\nflags:\n  apiKeys: ['']\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: flags.apiKeys[0]: invalid value: an API key is not empty (line 9)",
            "error: bootstrap.yaml: bootstrap file: yaml: flagSets.sources[1]: missing field `connection` at line 7 column 7",
            "error: bootstrap.yaml: bootstrap file: yaml: flagSets.sources[1]: unknown field `colour`, expected one of `connection`, `prefix`, `key` at line 7 column 20",
            "error: bootstrap.yaml: bootstrap file: yaml: flags: missing field `sources` at line 9 column 3",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a set source with a key on a refused bootstrap file does not name the whole connection",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, key: flagsets/a.yaml}\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: a, members: [x]}\n",
            ),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: flagSets.sources[0].key: connection \"control\" is not of type http, github, gitlab, bitbucket, kubernetesConfigMap, mongodb, postgresql or dynamodb: use prefix (line 6)",
            "warning: bootstrap.yaml: not checked: flagSets.sources[0]: it has a key, so no files are read for it",
        ],
    },
    Whole {
        name: "a key written twice below a variation of a step hides no unknown variation of a later step",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - {date: 2030-01-01T00:00:00Z, variations: {c: {MARKER: 1, MARKER: 2}}}\n    - {date: 2031-01-01T00:00:00Z, defaultRule: {variation: c}}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.scheduledRollout[0].variations.c: a key there is not allowed: it is written twice at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.scheduledRollout[1]: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
];

/// Faults by the thousand: the cut is counted, the rules beside them are told and no line says what is false.
#[test]
fn check_of_a_thousand_faulty_entries_tells_every_rule_and_no_false_line() {
    let sources = "    - {connection: control, prefix: flagsets/, colour: red}\n".repeat(1000);
    let connections: String = (0..1000)
        .map(|at| {
            [
                "  c",
                &at.to_string(),
                ": {type: file, path: ., colour: red}\n",
            ]
            .concat()
        })
        .collect();
    let many = [
        (
            "sources with an unknown key",
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: .}}\nflagSets:\n  jitter: 7\n  sources:\n{sources}    - {{connection: nowhere, prefix: flagsets/}}\n"
            ),
            vec!["980 more faults are not told", "flagSets.jitter", "nowhere"],
        ),
        (
            "connections with an unknown key",
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: .}}\n{connections}flagSets:\n  jitter: 7\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n"
            ),
            vec!["980 more faults are not told", "flagSets.jitter"],
        ),
    ];
    for (name, text, want) in many {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", &text);
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml")]);
        let missing: Vec<&str> = want
            .into_iter()
            .filter(|part| !ran.err.contains(part))
            .collect();
        assert_eq!(missing, Vec::<&str>::new(), "{name}: {}", ran.err);
        assert!(!ran.err.contains("neither"), "{name}: {}", ran.err);
    }
}

/// Below a secret setting a key name is data of the caller too: a line names the setting and says that a key there is
/// not allowed.
#[test]
fn check_tells_no_key_below_a_secret_setting() {
    let marker = marker();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let text = format!(
        "{BOOTSTRAP}auth:\n  adminKeys:\n    - {{{marker}: null}}\n    - {{{marker}: 1, {marker}: 2}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    assert!(!ran.err.contains(&marker), "{}", ran.err);
    assert!(!ran.out.contains(&marker), "{}", ran.out);
    for want in [
        "auth.adminKeys[1]: a key there is not allowed: it is written twice at line",
        "(auth.adminKeys[0], line 9: a key there is not allowed)",
    ] {
        assert!(ran.err.contains(want), "{want}: {}", ran.err);
    }
}

/// An empty percentage of a rule of a scheduled step that only a refused share makes is not told; that of another rule
/// of the same step is.
#[test]
fn check_tells_a_scheduled_percentage_rule_only_where_no_refused_share_makes_it() {
    let step = "  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n";
    let flags = format!(
        "f:\n{step}      defaultRule:\n        percentage: {{a: nope}}\ng:\n{step}      targeting:\n        - {{query: a eq 1, percentage: {{a: nope}}}}\nh:\n{step}      defaultRule:\n        percentage: {{a: nope}}\n      targeting:\n        - {{query: a eq 1, percentage: {{}}}}\ni:\n{step}      targeting:\n        - 7\n        - {{query: a eq 1, percentage: {{a: 0, b: nope}}}}\n        - {{query: a eq 1, percentage: {{a: 0}}}}\n"
    );
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in one(&flags) {
        write_file(dir.path(), name, &text);
    }
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let count = |part: &str| ran.err.lines().filter(|line| line.contains(part)).count();
    let got = ["f", "g", "h", "i"]
        .map(|flag| count(&format!("{flag}.scheduledRollout[0]: invalid percentages")));
    assert_eq!(got, [0, 0, 1, 1], "{}", ran.err);
}

/// A refused value is told once; no rule judges the value that stands in for it while the file is read on.
#[test]
fn check_tells_nothing_of_the_value_that_stands_for_a_refused_one() {
    struct Case {
        name: &'static str,
        added: &'static str,
        refused: &'static str,
        absent: &'static str,
    }
    let cases = [
        Case {
            name: "a database number that does not read, on a cluster",
            added: "  cache: {type: valkey, addresses: [\"a:1\", \"b:2\"], db: x}\n",
            refused: "connections.cache.db",
            absent: "a cluster has no database number",
        },
        Case {
            name: "a tls.enable that does not read, beside a bundle",
            added: "  cache: {type: valkey, addresses: [\"a:1\"], tls: {enable: x, caBundleFile: ca.pem}}\n",
            refused: "connections.cache.tls.enable",
            absent: "tls.enable is false",
        },
        Case {
            name: "a role that does not read, before the api listener",
            added: "server:\n  listeners:\n    - {name: one, role: x, address: \":1031\"}\n    - {name: two, role: api, address: \":1032\"}\n",
            refused: "server.listeners[0].role",
            absent: "api listener",
        },
        Case {
            name: "a role that does not read, before the listener without one",
            added: "server:\n  listeners:\n    - {name: one, role: x, address: \":1031\"}\n    - {name: two, address: \":1032\"}\n",
            refused: "server.listeners[0].role",
            absent: "api listener",
        },
    ];
    for case in cases {
        let dir = tempfile::tempdir().unwrap();
        let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
        let text = if case.added.starts_with("server:") {
            format!("{BOOTSTRAP}{}", case.added)
        } else {
            format!("{connections}{}flagSets:{sets}", case.added)
        };
        write_file(dir.path(), "bootstrap.yaml", &text);
        let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
        assert_eq!(
            (
                ran.err.contains(case.refused),
                ran.err.contains(case.absent)
            ),
            (true, false),
            "{}: {}",
            case.name,
            ran.err
        );
    }
}

/// A set file with neither `apiKeys` nor `public` has one fault, told once.
#[test]
fn check_tells_a_set_file_without_keys_once() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    write_file(
        dir.path(),
        "flagsets/a.yaml",
        "flags:\n  - key: flags/a.yaml\n",
    );
    write_file(dir.path(), "flags/a.yaml", FLAG);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let told = ran
        .err
        .lines()
        .filter(|line| line.contains("flag set has no API keys"))
        .count();
    assert_eq!((ran.code, told), (Some(1), 1), "{}", ran.err);
}

/// One folder of several that cannot be read leaves the others unread, and the check says so for each.
#[test]
fn check_names_the_folders_it_does_not_read_beside_a_missing_one() {
    let dir = tempfile::tempdir().unwrap();
    let text = "version: 2\nconnections:\n  one: {type: file, path: .}\n  two: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: one, prefix: src/}\n    - {connection: two, prefix: src/}\n";
    write_file(dir.path(), "bootstrap.yaml", text);
    write_file(dir.path(), "there/src/a.yaml", PUBLIC);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[
        &format!("{root}/bootstrap.yaml"),
        "--connection-folder",
        &format!("one={root}/missing"),
        "--connection-folder",
        &format!("two={root}/there"),
    ]);
    let want = "not checked: the files of the folder of two: another folder cannot be read";
    assert_eq!(
        (ran.code, ran.err.contains(want)),
        (Some(1), true),
        "{}",
        ran.err
    );
}

/// The warnings the start gives from the file alone are warnings of a check too.
#[test]
fn check_warns_of_what_the_start_warns_of() {
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    let text = format!(
        "{connections}  cache: {{type: valkey, addresses: [\"a:1\"], password: {{fromEnv: PW}}}}\nflagSets:{sets}server:\n  listeners:\n    - {{name: api, address: \":1031\", maxConnections: 5}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
    let told = [
        "connections.cache: valkey password is sent without TLS",
        "maxConnections is set on the only listener",
    ]
    .map(|words| ran.err.contains(words));
    assert_eq!((ran.code, told), (Some(0), [true, true]), "{}", ran.err);
}

/// A check tells each of these once, and tells all of them.
#[test]
fn check_tells_each_rule_of_an_exporter_and_of_a_slash_once() {
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    let text = format!(
        "{connections}  c: {{type: valkey, addresses: [\"a:1\"]}}\nflagSets:{sets}exporters:\n  u: {{kind: valkey, eventType: usage, connection: c, hourlyBuckets: false, dailyBuckets: false, keyPrefix: \"a{{\"}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    let file = "public: true\nflags:\n  - key: /flags/a.yaml\n";
    write_file(dir.path(), "flagsets/a.yaml", file);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let count = |words: &str| ran.err.lines().filter(|line| line.contains(words)).count();
    let got = [
        "hourlyBuckets and dailyBuckets cannot both be false",
        "keyPrefix must not hold a brace",
        "must not start with a slash",
    ]
    .map(count);
    assert_eq!(got, [1, 1, 1], "{}", ran.err);
}

/// A file that loads has its findings told as they come, so each fault of an exporter is noted once at its source.
#[test]
fn check_tells_each_fault_of_an_exporter_of_a_loaded_file_once() {
    let cases = [
        ("a bad prefix alone", "keyPrefix: \"a{\"", [0, 1]),
        (
            "both buckets off",
            "hourlyBuckets: false, dailyBuckets: false",
            [1, 0],
        ),
        (
            "both faults",
            "hourlyBuckets: false, dailyBuckets: false, keyPrefix: \"a{\"",
            [1, 1],
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    for (name, settings, want) in cases {
        let text = format!(
            "{connections}  c: {{type: valkey, addresses: [\"a:1\"]}}\nflagSets:{sets}exporters:\n  u: {{kind: valkey, eventType: usage, connection: c, {settings}}}\n"
        );
        write_file(dir.path(), "bootstrap.yaml", &text);
        let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
        let count = |words: &str| ran.err.lines().filter(|line| line.contains(words)).count();
        let got = [
            "hourlyBuckets and dailyBuckets cannot both be false",
            "keyPrefix must not hold a brace",
        ]
        .map(count);
        assert_eq!((ran.code, got), (Some(1), want), "{name}: {}", ran.err);
    }
}

/// A warning of the start is not told from the value that stands in for a refused one.
#[test]
fn check_warns_of_nothing_that_a_refused_value_decides() {
    const VALKEY: &str = "cache: {type: valkey, addresses: [\"a:1\"], password: {fromEnv: PW}";
    let cases = [
        (
            "a refused tls.enable",
            format!("{VALKEY}, tls: {{enable: x}}}}"),
            "{name: api, address: \":1031\"}",
            [false, false],
        ),
        (
            "a refused tls block",
            format!("{VALKEY}, tls: 5}}"),
            "{name: api, address: \":1031\"}",
            [false, false],
        ),
        (
            "a refused role of the other listener",
            format!("{VALKEY}}}"),
            "{name: api, address: \":1031\", maxConnections: 5}\n    - {name: ops, role: opps, address: \":1032\"}",
            [true, false],
        ),
        (
            "a listener that is not read",
            format!("{VALKEY}, tls: {{enable: true}}}}"),
            "{name: api, address: \":1031\", maxConnections: 5}\n    - ops",
            [false, false],
        ),
        (
            "a limit on a second api listener, which the start never serves",
            format!("{VALKEY}, tls: {{enable: true}}}}"),
            "{name: api, address: \":1031\"}\n    - {name: two, address: \":1032\", maxConnections: 5}",
            [false, false],
        ),
        (
            "a refused value elsewhere",
            format!("{VALKEY}, database: x}}"),
            "{name: api, address: \":1031\", maxConnections: 5}",
            [true, true],
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    for (name, connection, listeners, want) in cases {
        let text = format!(
            "{connections}  {connection}\nflagSets:{sets}server:\n  listeners:\n    - {listeners}\n"
        );
        write_file(dir.path(), "bootstrap.yaml", &text);
        let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
        let told = [
            "valkey password is sent without TLS",
            "maxConnections is set on the only listener",
        ]
        .map(|words| ran.err.contains(words));
        assert_eq!((ran.code, told), (Some(1), want), "{name}: {}", ran.err);
    }
}

/// What a check says of a refused file, or of two entries named alike, names the right place and says it once.
#[test]
fn check_names_the_place_the_file_has() {
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    let text = format!(
        "{connections}  v: {{type: valkey, addresses: [\"a:1\"], client: {{Dialer: {{Timeout: 5s}}}}}}\nflagSets:{sets}server:\n  listeners:\n    - ops\n    - {{name: api, address: \":1031\"}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
    let got = [
        "server.listeners[1].address: the address is not bound",
        "ignored: connections.v.client.Dialer",
        "connections.v.client.Dialer.Timeout",
    ]
    .map(|words| ran.err.contains(words));
    assert_eq!(got, [true, false, true], "{}", ran.err);
}

/// Every key of one refusal is told as refused, and none of them as ignored too.
#[test]
fn check_tells_no_refused_key_as_ignored() {
    let cases: [(&str, &str, &[&str]); 3] = [
        (
            "two refused keys",
            "{Password: x, Username: y}",
            &["Password", "Username"],
        ),
        (
            "three refused keys",
            "{ReplicaOnly: true, Password: x, Dialer: {Timeout: 5s}}",
            &["ReplicaOnly", "Password", "Dialer"],
        ),
        (
            "a wrong item of a list",
            "{clientSetInfo: [1], clientTrackingOptions: [2]}",
            &["clientSetInfo", "clientTrackingOptions"],
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    for (name, client, keys) in cases {
        let text = format!(
            "{connections}  v: {{type: valkey, addresses: [\"a:1\"], client: {client}}}\nflagSets:{sets}"
        );
        write_file(dir.path(), "bootstrap.yaml", &text);
        let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
        for key in keys {
            let key = format!("connections.v.client.{key}");
            let got = [
                ran.err.contains(&key),
                ran.err.contains(&format!("ignored: {key}")),
            ];
            assert_eq!(got, [true, false], "{name}: {key}: {}", ran.err);
        }
    }
}

/// A flag whose name reads like a place of another finding keeps its own fault.
#[test]
fn check_keeps_the_fault_of_a_flag_named_like_a_place() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let flags = "'line 2[0]: foo': {variations: {a: 1}}\nfoo: {variations: {a: 1}}\n";
    write_file(dir.path(), "flags/a.yaml", flags);
    write_file(
        dir.path(),
        "flagsets/a.yaml",
        "public: true\nflags:\n  - key: flags/a.yaml\n",
    );
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let told = ran
        .err
        .lines()
        .filter(|line| line.contains("foo.defaultRule: missing default rule"))
        .count();
    assert_eq!(told, 2, "{}", ran.err);
}

/// A check binds no address and, without a folder, reads no flag file: it says both.
#[test]
fn check_says_what_it_neither_binds_nor_reads() {
    struct Case<'a> {
        name: &'static str,
        args: Vec<&'a str>,
        want: [bool; 2],
    }
    let dir = tempfile::tempdir().unwrap();
    let listener = "server:\n  listeners:\n    - {name: api, address: \":1031\"}\n";
    write_file(
        dir.path(),
        "bootstrap.yaml",
        &format!("{BOOTSTRAP}{listener}"),
    );
    write_file(dir.path(), "flagsets/a.yaml", &set(PUBLIC, "flags/a.yaml"));
    let bootstrap = format!("{}/bootstrap.yaml", dir.path().display());
    let folder = dir.path().display().to_string();
    let lines = [
        "not checked: server.listeners[0].address: the address is not bound",
        "not checked: the flag files: no folder is given",
    ];
    let cases = [
        Case {
            name: "the file alone",
            args: vec![&bootstrap],
            want: [true, true],
        },
        Case {
            name: "with the folder",
            args: vec![&bootstrap, &folder],
            want: [true, false],
        },
    ];
    for case in cases {
        let ran = run(&case.args);
        let told = lines.map(|line| ran.err.contains(line));
        assert_eq!(told, case.want, "{}: {}", case.name, ran.err);
    }
}

/// JSON text is read through the same tree as YAML: of a key written twice below a value, the key is not named.
#[test]
fn check_names_no_key_below_a_value_of_a_json_flag_file() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    write_file(dir.path(), "flagsets/a.yaml", &set(PUBLIC, "flags/a.yaml"));
    let file = r#"{"a":{"variations":{"on1":{"member-zz":1,"member-zz":2}},"defaultRule":{"variation":"on1"}}}"#;
    write_file(dir.path(), "flags/a.yaml", file);
    let folder = dir.path().display().to_string();
    let ran = run(&[&format!("{folder}/bootstrap.yaml"), &folder]);
    let told =
        "flags/a.yaml: a.variations.on1: a key there is not allowed: it is written twice at line 1";
    assert_eq!(
        (
            ran.code,
            ran.err.contains(told),
            ran.err.contains("member-zz")
        ),
        (Some(1), true, false),
        "{}",
        ran.err
    );
}

#[test]
fn check_reports_a_broken_segment_query_of_a_scheduled_step() {
    let dir = tempfile::tempdir().unwrap();
    let flag = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      targeting:\n        - {name: vip, query: 'plan eqq \"pro\" and targetingKey in segment(\"beta\")', variation: b}\n";
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    write_file(dir.path(), "flagsets/a.yaml", &set(PUBLIC, "flags/a.yaml"));
    write_file(dir.path(), "flags/a.yaml", flag);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    assert!(
        ran.err.contains("f.scheduledRollout[0]: invalid query"),
        "{}",
        ran.err
    );
}
