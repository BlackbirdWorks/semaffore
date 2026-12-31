//! A relay that refuses its start says why on stderr, with the key path and no value, and exits non-zero.

#![cfg(test)]

#[path = "common/refused_s3.rs"]
pub mod refused_s3;

use std::io::Write;
use std::process::Command;

use rstest::rstest;
use semaffore_testhelpers::{FLAG_CONNECTION, FLAG_SECTION};

fn run(yaml: &str) -> (bool, String) {
    run_with_env(yaml, &[])
}

fn run_with_env(yaml: &str, env: &[(&str, &str)]) -> (bool, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bootstrap.yaml");
    std::fs::File::create(&path)
        .unwrap()
        .write_all(yaml.as_bytes())
        .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env("SEMAPHORE_CONFIG", &path)
        .envs(env.iter().copied())
        .output()
        .unwrap();
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// `semaffore check` of the file: whether it passed, and what it wrote.
fn check(yaml: &str) -> (bool, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bootstrap.yaml");
    std::fs::write(&path, yaml).unwrap();
    let checked = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .arg("check")
        .arg(&path)
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&checked.stdout),
        String::from_utf8_lossy(&checked.stderr)
    );
    (checked.status.success(), text)
}

/// `yaml` with `@flags_connection` and `@flags` filled in is refused: stderr holds `want` and not `hidden`.
#[rstest]
#[case::a_refused_key_names_its_path(
    "version: 2\nserver:\n  unixSocketPath: /run/s\n",
    "server.unixSocketPath",
    None
)]
#[case::a_yaml_error_shows_the_position_and_not_the_value(
    "version: 2\nserver:\n  listeners: marker-not-echoed\n",
    "line",
    Some("marker-not-echoed")
)]
// a name that breaks the rule is told before any part of the relay is built for the entry, so no start error holds it
#[case::a_glued_exporter_name_is_told_by_its_place(
    "version: 2\nconnections:\n@flags_connection@flagsexporters: {password:zqmarkerqz: {kind: valkey, eventType: usage, connection: fs}}\n",
    "exporters.<name on line 5 column 13>:",
    Some("zqmarkerqz")
)]
fn a_refused_start_says_why_on_stderr(
    #[case] yaml: &str,
    #[case] want: &str,
    #[case] hidden: Option<&str>,
) {
    let yaml = yaml
        .replace("@flags_connection", FLAG_CONNECTION)
        .replace("@flags", FLAG_SECTION);
    let (ok, stderr) = run(&yaml);
    assert!(!ok);
    assert!(stderr.contains(want), "{stderr}");
    if let Some(hidden) = hidden {
        assert!(!stderr.contains(hidden), "{stderr}");
    }
}

/// `before`: the listeners in front of the one that asks for the taken address, `@free` a free port.
#[rstest]
#[case::main("main", "name: api")]
#[case::ops(
    "ops",
    "name: api, address: \"127.0.0.1:@free\"}\n    - {name: o, role: ops"
)]
fn a_taken_address_names_the_listener_and_the_address(#[case] role: &str, #[case] before: &str) {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let free = semaffore_testhelpers::free_port();
    let before = before.replace("@free", &free.to_string());
    let yaml = format!(
        "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}server:\n  listeners:\n    - {{{before}, address: \"{address}\"}}\n"
    );
    let (ok, stderr) = run(&yaml);
    assert!(!ok);
    assert!(
        stderr.contains(&format!("{role} listener {address}")),
        "{stderr}"
    );
}

/// The credentials blocks, `@extra` the key of the row.
const STATIC: &str = "{type: static, accessKeyId: {fromEnv: SEMAFFORE_T_ID}, secretAccessKey: {fromEnv: SEMAFFORE_T_KEY}, @extra}";
const ROLE: &str = "{type: assumeRole, roleArn: \"arn:aws:iam::123456789012:role/r\", @extra}";
const FINE: &[(&str, &str)] = &[("SEMAFFORE_T_ID", "id"), ("SEMAFFORE_T_KEY", "key")];
const BAD_B64: &[(&str, &str)] = &[
    ("SEMAFFORE_T_ID", "id"),
    ("SEMAFFORE_T_KEY", "key"),
    ("SEMAFFORE_T_BAD", "a!b-not-base64-marker"),
];

/// `specCredentials` of semaphore: a secret that is in the file and cannot be resolved fails the start, whichever key
/// holds it, and the error names the key path and nothing of the variable. `@missing` in `extra` is a path with no
/// file, `@directory` one that is a directory.
#[rstest]
#[case::token_file_missing(
    STATIC,
    "sessionToken: {fromFile: \"@missing\"}",
    FINE,
    "credentials.sessionToken"
)]
#[case::token_file_unreadable(
    STATIC,
    "sessionToken: {fromFile: \"@directory\"}",
    FINE,
    "credentials.sessionToken"
)]
#[case::token_variable_unset(
    STATIC,
    "sessionToken: {fromEnv: SEMAFFORE_T_UNSET}",
    FINE,
    "credentials.sessionToken"
)]
#[case::token_base64_bad(
    STATIC,
    "sessionToken: {fromEnvB64: SEMAFFORE_T_BAD}",
    BAD_B64,
    "credentials.sessionToken"
)]
#[case::external_id_file_missing(
    ROLE,
    "externalId: {fromFile: \"@missing\"}",
    FINE,
    "credentials.externalId"
)]
#[case::external_id_file_unreadable(
    ROLE,
    "externalId: {fromFile: \"@directory\"}",
    FINE,
    "credentials.externalId"
)]
#[case::external_id_variable_unset(
    ROLE,
    "externalId: {fromEnv: SEMAFFORE_T_UNSET}",
    FINE,
    "credentials.externalId"
)]
#[case::external_id_base64_bad(
    ROLE,
    "externalId: {fromEnvB64: SEMAFFORE_T_BAD}",
    BAD_B64,
    "credentials.externalId"
)]
fn an_unreadable_credentials_secret_fails_the_start_with_its_key_path(
    #[case] block: &str,
    #[case] extra: &str,
    #[case] env: &[(&str, &str)],
    #[case] key: &str,
) {
    let dir = tempfile::tempdir().unwrap();
    let extra = extra
        .replace(
            "@missing",
            &dir.path().join("missing").display().to_string(),
        )
        .replace("@directory", &dir.path().display().to_string());
    let yaml = format!(
        "version: 2\nconnections:\n  s: {{type: s3, region: us-east-1, bucket: b, credentials: {}}}\nflags: {{sources: [{{connection: s, key: a.json}}]}}\n",
        block.replace("@extra", &extra)
    );
    let (ok, stderr) = run_with_env(&yaml, env);
    assert!(!ok, "started");
    assert!(stderr.contains(key), "{stderr}");
    assert!(!stderr.contains("not-base64-marker"), "{stderr}");
}

/// Writes the retry mode test and `RETRY_MODE_CASES` from one list, so the two hold the same modes.
macro_rules! retry_mode_cases {
    ($($name:ident => $mode:literal),+ $(,)?) => {
        const RETRY_MODE_CASES: &[&str] = &[$($mode),+];

        /// `clientsection.go`: a retry mode other than standard or adaptive fails the start, where the client is
        /// built.
        #[rstest]
        $(#[case::$name($mode)])+
        fn a_bad_retry_mode_fails_the_start_with_its_key_path(#[case] mode: &str) {
            let yaml = refused_s3::s3_source(&format!("client: {{retryMode: {mode}}}"));
            let (ok, stderr) = run(&yaml);
            assert!(!ok, "{mode}: started");
            assert!(stderr.contains("client.retryMode"), "{mode}: {stderr}");
        }
    };
}

retry_mode_cases!(
    bogus => "bogus",
    standard_with_a_capital => "Standard",
    a_number => "3",
    legacy => "legacy",
);

/// The modes of the cases above are `BAD_RETRY_MODES` exactly, in its order: a mode added, removed or renamed
/// there fails here until the cases match.
#[rstest]
fn the_retry_mode_cases_are_the_shared_list() {
    assert_eq!(
        RETRY_MODE_CASES,
        refused_s3::BAD_RETRY_MODES,
        "the retry_mode_cases! list differs from BAD_RETRY_MODES in common/refused_s3.rs"
    );
}

/// Semaphore `excludes=@`: an address that carries credentials is refused by the start and by `check`, and neither
/// writes the address. Both forms of the userinfo part.
#[rstest]
fn an_address_with_credentials_is_refused_and_never_written(
    #[values("", "redis://")] scheme: &str,
    #[values("start", "check")] by: &str,
) {
    use base64::Engine as _;
    // decoded in the test, so no credential-shaped text sits in the source
    const ENCODED_WORD: &str = "enFwYXNzcHJvYmU=";
    let password = String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode(ENCODED_WORD)
            .unwrap(),
    )
    .unwrap();
    let yaml = format!(
        "version: 2\nconnections:\n{FLAG_CONNECTION}  v: {{type: valkey, addresses: [\"{scheme}someone:{password}@127.0.0.1:1\"]}}\n{FLAG_SECTION}"
    );
    let (ok, text) = if by == "start" {
        run(&yaml)
    } else {
        check(&yaml)
    };
    assert!(!ok, "{text}");
    assert!(text.contains("connections.v.addresses[0]"), "{text}");
    for hidden in [password.as_str(), "someone"] {
        assert!(!text.contains(hidden), "wrote it");
    }
}
