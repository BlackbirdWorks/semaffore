//! `semaffore check` through the built binary: one row for each class of problem, and the same files given to the
//! loader of the relay, which must accept what the command accepts and refuse what it refuses.

#![cfg(test)]

use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use base64::Engine as _;
use semaffore::wire::from_bootstrap;
use semaffore_config::{Bootstrap, Overrides};
use semaffore_core::loader::Loader;
use semaffore_core::state::{Registry, Status};

const BOOTSTRAP: &str = "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";
const FLAG: &str = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";
/// `marker-key-zq81`
const MARKER_B64: &str = "bWFya2VyLWtleS16cTgx";

fn marker() -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(MARKER_B64)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn write(dir: &Path, name: &str, text: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

struct Ran {
    code: Option<i32>,
    out: String,
    err: String,
}

fn run(args: &[&str]) -> Ran {
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .arg("check")
        .args(args)
        .env_remove("SEMAPHORE_CONFIG")
        .env_remove("SEMAPHORE_LISTEN")
        .env_remove("SEMAPHORE_OPS_LISTEN")
        .output()
        .unwrap();
    Ran {
        code: output.status.code(),
        out: String::from_utf8(output.stdout).unwrap(),
        err: String::from_utf8(output.stderr).unwrap(),
    }
}

/// Whether the loader of the relay, wired from the bootstrap file, serves every flag set file with no problem.
async fn relay_accepts(bootstrap: &str, set_files: usize) -> bool {
    let bootstrap = Bootstrap::from_yaml_with(bootstrap, &Overrides::default()).unwrap();
    let parts = from_bootstrap(&bootstrap, &|_| None, None).await.unwrap();
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::guarded(Vec::new(), Arc::clone(&status)));
    let mut loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(parts.segment_setup);
    let report = loader.pass().await;
    status.report().place.invalid.is_empty() && report.sets == set_files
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
        ("flagsets/a.yaml", set("", "flags/a.yaml")),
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
            err: &["error: flags/a.yaml: decode error at line 2"],
        },
        Case {
            name: "a flag set file with an unknown key",
            files: vec![("flagsets/a.yaml", "colour: red\n".to_owned())],
            code: 1,
            err: &["error: flagsets/a.yaml: ", "unknown field `colour`"],
        },
        Case {
            name: "a value where a list of keys belongs is not shown",
            files: vec![(
                "flagsets/a.yaml",
                format!("apiKeys: \"q, expected {marker}\"\n"),
            )],
            code: 1,
            err: &["error: flagsets/a.yaml: yaml: apiKeys: invalid value at line 1"],
        },
        Case {
            name: "a segments file with an unknown apiVersion",
            files: vec![
                (
                    "flagsets/a.yaml",
                    format!(
                        "{}segments:\n  - key: segments/a.yaml\n",
                        set("", "flags/a.yaml")
                    ),
                ),
                ("flags/a.yaml", FLAG.to_owned()),
                ("segments/a.yaml", "apiVersion: other/v9\n".to_owned()),
            ],
            code: 1,
            err: &["error: segments/a.yaml: "],
        },
        Case {
            name: "an empty flag file",
            files: one(""),
            code: 1,
            err: &["error: flags/a.yaml: the object is empty"],
        },
        Case {
            name: "a flag file that is not there",
            files: vec![("flagsets/a.yaml", set("", "flags/none.yaml"))],
            code: 1,
            err: &["error: flags/none.yaml: the object does not exist"],
        },
        Case {
            name: "an empty and a repeated API key",
            files: vec![
                (
                    "flagsets/a.yaml",
                    set(
                        &format!("apiKeys: [{marker}, '', {marker}]\n"),
                        "flags/a.yaml",
                    ),
                ),
                ("flags/a.yaml", FLAG.to_owned()),
            ],
            code: 1,
            err: &["apiKeys holds an empty entry", "duplicate of"],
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
                ("flagsets/A_b.yaml", set("", "flags/a.yaml")),
                ("flags/a.yaml", FLAG.to_owned()),
            ],
            code: 1,
            err: &["error: flagsets/A_b.yaml: the flag set name"],
        },
        Case {
            name: "no flag set file under the prefix",
            files: vec![("other/a.yaml", set("", "flags/a.yaml"))],
            code: 0,
            err: &["warning: bootstrap: no flag set file was found"],
        },
        Case {
            name: "two files of one name",
            files: two(("name: same\n", FLAG), ("name: same\n", &other)),
            code: 1,
            err: &[
                "error: flagsets/b.yaml: the flag set name \"same\" is already defined by flagsets/a.yaml",
            ],
        },
        Case {
            name: "two files of one API key",
            files: two((&keyed, FLAG), (&keyed, &other)),
            code: 1,
            err: &[
                "error: flagsets/b.yaml: the flag set \"b\" is not served: an API key of it belongs to the flag set \"a\"",
            ],
        },
        Case {
            name: "two keyless files of one flag key",
            files: two(("", FLAG), ("", FLAG)),
            code: 1,
            err: &[
                "error: flagsets/b.yaml: the flag set \"b\" is not served: the public flag \"f\" belongs to the flag set \"a\"",
            ],
        },
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn check_tells_each_class_of_problem_as_the_relay_reads_it() {
    for case in file_cases().into_iter().chain(name_cases()) {
        let dir = tempfile::tempdir().unwrap();
        for (name, text) in &case.files {
            write(dir.path(), name, text);
        }
        write(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        assert_eq!(ran.code, Some(case.code), "{}: {}", case.name, ran.err);
        for want in case.err {
            assert!(ran.err.contains(want), "{}: {}", case.name, ran.err);
        }
        assert!(!ran.err.contains(&marker()), "{}: the marker", case.name);
        assert!(!ran.out.contains(&marker()), "{}: the marker", case.name);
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
        assert_eq!(
            Box::pin(relay_accepts(&at_root, sets)).await,
            case.code == 0,
            "{}: the relay",
            case.name
        );
    }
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
            err: "bootstrap file: yaml: not valid at line 1",
        },
        Row {
            name: "an endpoint with user information is not shown",
            bootstrap: format!("version: 2\nconnections:\n  one: {{type: s3, bucket: b, region: r, endpoint: \"http://u:{marker}@localhost:1\"}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: flagsets/}}\n"),
            code: 1,
            err: "connections.one",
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
        write(dir.path(), "bootstrap.yaml", &row.bootstrap);
        let ran = run(&[dir.path().join("bootstrap.yaml").to_str().unwrap()]);
        assert_eq!(ran.code, Some(row.code), "{}: {}", row.name, ran.err);
        assert!(ran.err.contains(row.err), "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: {}", row.name, ran.err);
    }
    assert_eq!(run(&[]).code, Some(2), "no bootstrap file named");
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let file = dir.path().join("bootstrap.yaml");
    let missing = dir.path().join("none");
    let ran = run(&[file.to_str().unwrap(), missing.to_str().unwrap()]);
    assert_eq!(ran.code, Some(1), "a folder that is not there: {}", ran.err);
}
