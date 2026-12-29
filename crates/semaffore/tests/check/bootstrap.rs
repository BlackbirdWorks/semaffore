//! The bootstrap file and the arguments, and what a check cannot check.

use super::BOOTSTRAP;
use super::marker;
use super::refused_exporters;
use super::refused_s3;
use super::run;
use super::run_with_variables;
use semaffore::app;
use semaffore_config::Overrides;
use semaffore_otel::Variables;
use semaffore_testhelpers::clear_environment;
use semaffore_testhelpers::install_logs;
use semaffore_testhelpers::write_file;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

const PLACES: &str = "flagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";

/// A bootstrap file with a flag set source on a `file` connection, and `connection` next to it.
#[must_use]
pub fn with_connection(connection: &str) -> String {
    format!(
        "version: 2\nconnections:\n  control: {{type: file, path: .}}\n{connection}flagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n"
    )
}

/// Bootstrap files the start refuses before it asks for a secret, a socket or a store. A rule added to the start
/// gets its row here, or in the lists the tests of the start read too.
#[must_use]
pub fn refused() -> Vec<(String, String)> {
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
            assert!(
                ran.err.contains("unknown field `<name on line "),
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
