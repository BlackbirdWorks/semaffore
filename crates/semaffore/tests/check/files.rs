//! One row for each class of problem, and the same files given to the loader of the relay.

use super::BOOTSTRAP;
use super::Case;
use super::DEFINED_TWICE;
use super::FLAG;
use super::PUBLIC;
use super::REJECTED_DEFINITIONS;
use super::RULED;
use super::UNDEFINED_SEGMENT;
use super::marker;
use super::object_of;
use super::one;
use super::relay_accepts;
use super::run;
use super::set;
use super::two;
use semaffore_testhelpers::write_file;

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
            err: &["warning: flags/a.yaml: unknown key f.<name on line 4 column 3> is ignored"],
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
                "unknown field `<name on line 1 column 1>`, expected one of",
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
                "unknown field `<name on line 1 column 1>`, expected one of",
                "unknown field `<name on line 2 column 1>`, expected one of",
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
#[must_use]
pub fn tells(err: &str, want: &str) -> bool {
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
