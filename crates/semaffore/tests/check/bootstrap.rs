//! The bootstrap file and the arguments, and what a check cannot check.

use super::BOOTSTRAP;
use super::marker;
use super::refused_exporters;
use super::refused_s3;
use super::run;
use super::run_with_variables;
use rstest::rstest;
use semaffore::app;
use semaffore_config::Overrides;
use semaffore_otel::Variables;
use semaffore_testhelpers::clear_environment;
use semaffore_testhelpers::install_logs;
use semaffore_testhelpers::test_timeout;
use semaffore_testhelpers::write_file;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

const WORD_FIELD: &str = "password";
const SIGNING_FIELD: &str = "secretAccessKey";

const PLACES: &str = "flagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";

/// A bootstrap file with a flag set source on a `file` connection, and `connection` next to it.
#[must_use]
pub fn with_connection(connection: &str) -> String {
    format!(
        "version: 2\nconnections:\n  control: {{type: file, path: .}}\n{connection}flagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n"
    )
}

/// A bootstrap file the start refuses, with `more` after the places.
fn base(more: &str) -> String {
    format!("version: 2\nconnections:\n  control: {{type: file, path: .}}\n{PLACES}{more}")
}

/// A Valkey exporter `name` with the settings `more`.
fn exporter(name: &str, more: &str) -> String {
    base(&format!("exporters:\n  {name}: {{kind: valkey, {more}}}\n"))
}

/// One S3 source for each retry mode that the lists of the tests of the start hold.
fn retry_mode(at: usize) -> String {
    const {
        assert!(
            refused_s3::BAD_RETRY_MODES.len() == 4,
            "a new mode needs its case"
        );
    };
    let mode = refused_s3::BAD_RETRY_MODES.get(at).unwrap();
    refused_s3::s3_source(&format!("client: {{retryMode: {mode}}}"))
}

/// One exporter entry that the tests of the start read too.
fn exporter_row(at: usize) -> String {
    const {
        assert!(
            refused_exporters::EXPORTERS.len() == 2,
            "a new entry needs its case"
        );
    };
    let (_, exporter, _) = refused_exporters::EXPORTERS.get(at).unwrap();
    format!("{}{exporter}", refused_exporters::EXPORTER_BASE)
}

/// What the start of the relay says when it refuses the file.
async fn start_refusal(file: &Path) -> String {
    // `run_with` sets the logger of the process when there is none, and the rows that capture need theirs to be it
    install_logs();
    // a bound, so that a file the start takes fails the row and does not serve for ever
    let (overrides, variables) = (Overrides::default(), Variables::default());
    let start = app::run_with(file, &overrides, &variables, Arc::new(|_: &str| None));
    tokio::time::timeout(test_timeout(), start)
        .await
        .unwrap()
        .unwrap_err()
        .report()
}

/// A rule added to the start gets its row here, or in the lists the tests of the start read too.
#[rstest]
#[case::a_mistyped_key_is_named_its_value_is_not(base(&format!("colour: {}\n", marker())), true)]
#[case::an_unknown_key_with_a_line_break(base("\"co\\nwarning: forged\": 1\n"), false)]
#[case::a_connection_name(format!("version: 2\nconnections:\n  Con_1: {{type: file, path: .}}\n{PLACES}")
                .replace("connection: control", "connection: Con_1"), false)]
#[case::an_exporter_name(exporter("Usage_1", "eventType: usage, connection: control"), false)]
#[case::an_exporter_of_no_usage(exporter("usage", "eventType: other, connection: control"), false)]
#[case::an_exporter_on_a_file_connection(
    exporter("usage", "eventType: usage, connection: control"),
    false
)]
#[case::the_body_limit_of_the_collector(base("server:\n  collector: {maxBodySize: 0}\n"), false)]
#[case::two_api_listeners(
    base("server:\n  listeners:\n    - {address: \":1\"}\n    - {address: \":2\"}\n"),
    false
)]
#[case::a_connection_cap(
    base("server:\n  listeners:\n    - {address: \":1\", maxConnections: -1}\n"),
    false
)]
#[case::an_enrichment_number_that_json_cannot_hold(
    base("evaluation: {contextEnrichment: {limit: .inf}}\n"),
    false
)]
#[case::a_valkey_server_name(
    with_connection(
        "  v: {type: valkey, addresses: [\"127.0.0.1:1\"], tls: {enable: true, serverName: x}}\n"
    ),
    false
)]
#[case::a_valkey_sentinel(
    with_connection(
        "  v: {type: valkey, addresses: [\"127.0.0.1:1\"], sentinel: {masterName: m}}\n"
    ),
    false
)]
#[case::a_valkey_connection_with_no_address(with_connection("  v: {type: valkey}\n"), false)]
#[case::a_valkey_address_with_no_port(
    with_connection("  v: {type: valkey, addresses: [\"localhost\"]}\n"),
    false
)]
#[case::an_s3_ca_bundle(
    with_connection("  s: {type: s3, region: r, bucket: b, caBundleFile: /ca.pem}\n"),
    false
)]
#[case::an_s3_retry_mode(
    with_connection("  s: {type: s3, region: r, bucket: b, client: {retryMode: legacy}}\n"),
    false
)]
#[case::an_s3_connection_with_no_bucket_that_nothing_reads(
    with_connection("  s: {type: s3, region: r}\n"),
    false
)]
#[case::s3_attempts_out_of_range(
    with_connection("  s: {type: s3, region: r, bucket: b, retry: {maxAttempts: 4294967296}}\n"),
    false
)]
#[case::s3_static_credentials_with_no_key(
    with_connection("  s: {type: s3, region: r, bucket: b, credentials: {type: static}}\n"),
    false
)]
#[case::s3_web_identity_with_no_role(
    with_connection("  s: {type: s3, region: r, bucket: b, credentials: {type: webIdentity}}\n"),
    false
)]
#[case::retry_mode_bogus(retry_mode(0), false)]
#[case::retry_mode_capital_standard(retry_mode(1), false)]
#[case::retry_mode_three(retry_mode(2), false)]
#[case::retry_mode_legacy(retry_mode(3), false)]
#[case::both_usage_buckets_off(exporter_row(0), false)]
#[case::a_brace_in_the_key_prefix(exporter_row(1), false)]
#[case::a_key_that_is_not_served("version: 2\nserver:\n  unixSocketPath: /run/s\n".to_owned(), false)]
#[case::a_value_of_the_wrong_kind("version: 2\nserver:\n  listeners: nothing\n".to_owned(), false)]
#[tokio::test(flavor = "multi_thread")]
async fn check_refuses_the_bootstrap_file_with_the_message_of_the_start(
    #[case] bootstrap: String,
    #[case] names_the_unknown_field: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", &bootstrap);
    let file = dir.path().join("bootstrap.yaml");
    let ran = run(&[file.to_str().unwrap()]);
    let want = Box::pin(start_refusal(&file)).await;
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    for line in want.lines() {
        assert!(ran.err.contains(line), "{line}: {}", ran.err);
    }
    assert!(!ran.err.contains(&marker()), "{}", ran.err);
    assert!(
        ran.err
            .lines()
            .all(|line| !line.starts_with("warning: forged")),
        "{}",
        ran.err
    );
    if names_the_unknown_field {
        assert!(
            ran.err.contains("unknown field `<name on line "),
            "{}",
            ran.err
        );
    }
}

/// What needs a secret, a store or a file of the relay's host is not run, and each is told.
#[tokio::test(flavor = "multi_thread")]
async fn check_tells_what_it_cannot_check() {
    let marker = marker();
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("none").display().to_string();
    let bootstrap = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: \"{missing}\"}}\n  s: {{type: s3, region: r, bucket: b, credentials: {{type: static, accessKeyId: {{fromEnv: KEY_ID}}, {SIGNING_FIELD}: {{fromEnv: KEY_SECRET}}}}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:1\"], {WORD_FIELD}: {{fromEnv: PASSWORD}}, startup: wait, tls: {{enable: true, caBundleFile: /ca.pem}}}}\n{PLACES}server:\n  listeners:\n    - {{name: api, address: \":1\", tls: {{certFile: /c.pem, keyFile: /k.pem}}}}\nauth:\n  adminKeys: [{{fromEnv: ADMIN}}]\n"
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
