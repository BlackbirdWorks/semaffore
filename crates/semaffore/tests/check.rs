//! `semaffore check` through the built binary: one row for each class of problem, and the same files given to the
//! loader of the relay, which must accept what the command accepts and refuse what it refuses.

#![cfg(test)]

#[path = "common/refused_exporters.rs"]
pub mod refused_exporters;
#[path = "common/refused_s3.rs"]
pub mod refused_s3;

use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use semaffore::app;
use semaffore::wire::from_bootstrap;
use semaffore_config::{Bootstrap, Overrides};
use semaffore_core::loader::Loader;
use semaffore_core::state::{Registry, Status};
use semaffore_otel::Variables;

const BOOTSTRAP: &str = "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";
const PUBLIC: &str = "public: true\n";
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
    run_with_variables(args, &[])
}

fn run_with_variables(args: &[&str], variables: &[(&str, &str)]) -> Ran {
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env_clear()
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

/// Whether the loader of the relay, wired from the bootstrap file, serves every flag set file with no problem.
async fn relay_accepts(bootstrap: &str, set_files: usize) -> (bool, Vec<String>) {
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
    let invalid = status.report().place.invalid.clone();
    let accepts = invalid.is_empty() && report.sets == set_files;
    // each as `/info` lists it
    let lines = invalid
        .iter()
        .map(|file| format!("error: {}: {}", file.file, file.reason))
        .collect();
    (accepts, lines)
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
            err: &["error: flags/a.yaml: decode error at line 2"],
        },
        Case {
            name: "a flag set file with an unknown key",
            files: vec![("flagsets/a.yaml", "colour: red\n".to_owned())],
            code: 1,
            err: &["error: control/flagsets/a.yaml: ", "unknown field `colour`"],
        },
        Case {
            name: "a value where a list of keys belongs is not shown",
            files: vec![(
                "flagsets/a.yaml",
                format!("apiKeys: \"q, expected {marker}\"\n"),
            )],
            code: 1,
            err: &["error: control/flagsets/a.yaml: not a flag set file: line 1: wrong type"],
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
            name: "an empty flag file",
            files: one(""),
            code: 1,
            err: &["error: flags/a.yaml: the object is empty"],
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
                "error: control/flagsets/a.yaml: not a flag set file: line 1: apiKeys must not contain an empty key",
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
                "error: control/flagsets/b.yaml: the API key [REDACTED] is claimed by control/flagsets/a.yaml, which comes first by its object key",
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

#[tokio::test(flavor = "multi_thread")]
async fn check_tells_each_class_of_problem_as_the_relay_reads_it() {
    for case in file_cases()
        .into_iter()
        .chain(key_setting_cases())
        .chain(name_cases())
        .chain(terminal_cases())
    {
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
        let (accepts, invalid) = Box::pin(relay_accepts(&at_root, sets)).await;
        assert_eq!(accepts, case.code == 0, "{}: the relay", case.name);
        for line in invalid.iter().filter(|line| line.contains("/flagsets/")) {
            assert!(ran.err.contains(line), "{}: {line}: {}", case.name, ran.err);
        }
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
            err: "bootstrap file: yaml: version: expected an integer at line 1",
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
        write(dir.path(), "bootstrap.yaml", &bootstrap);
        let file = dir.path().join("bootstrap.yaml");
        let ran = run(&[file.to_str().unwrap()]);
        let want = Box::pin(start_refusal(&file)).await;
        assert_eq!(ran.code, Some(1), "{name}: {}", ran.err);
        assert!(ran.err.contains(&want), "{name}: {want}: {}", ran.err);
        assert!(!ran.err.contains(&marker), "{name}: {}", ran.err);
        assert!(
            ran.err
                .lines()
                .all(|line| !line.starts_with("warning: forged")),
            "{name}: {}",
            ran.err
        );
        if name.starts_with("a mistyped key") {
            assert!(
                ran.err.contains("unknown field `colour`, expected"),
                "{}",
                ran.err
            );
        }
    }
}

#[test]
fn check_warns_of_the_opentelemetry_settings_the_start_only_warns_of() {
    let marker = marker();
    let dir = tempfile::tempdir().unwrap();
    write(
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
    write(dir.path(), "bootstrap.yaml", &bootstrap);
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
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env_clear()
            .args(first)
            .output()
            .unwrap()
            .status
            .code()
    };
    assert_eq!(relay(&[OsStr::new("check"), file.as_os_str()]), Some(0));
    assert_eq!(relay(&[file.as_os_str()]), Some(2));
}
