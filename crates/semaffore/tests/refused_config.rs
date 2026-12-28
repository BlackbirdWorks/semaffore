//! A relay that refuses its start says why on stderr, with the key path and no value, and exits non-zero.

#![cfg(test)]

#[path = "common/refused_s3.rs"]
pub mod refused_s3;

use std::io::Write;
use std::process::Command;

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

#[test]
fn a_refused_key_names_its_path_on_stderr() {
    let (ok, stderr) = run("version: 2\nserver:\n  unixSocketPath: /run/s\n");
    assert!(!ok);
    assert!(stderr.contains("server.unixSocketPath"), "{stderr}");
}

#[test]
fn a_yaml_error_shows_the_position_and_not_the_value() {
    let marker = "marker-not-echoed";
    let yaml = format!("version: 2\nserver:\n  listeners: {marker}\n");
    let (ok, stderr) = run(&yaml);
    assert!(!ok);
    assert!(stderr.contains("line"), "{stderr}");
    assert!(!stderr.contains(marker), "{stderr}");
}

#[test]
fn a_taken_address_names_the_listener_and_the_address() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let free = semaffore_testhelpers::free_port();
    let rows = [
        (
            "main",
            format!(
                "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}server:\n  listeners:\n    - {{name: api, address: \"{address}\"}}\n"
            ),
        ),
        (
            "ops",
            format!(
                "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}server:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{free}\"}}\n    - {{name: o, role: ops, address: \"{address}\"}}\n"
            ),
        ),
    ];
    for (role, yaml) in rows {
        let (ok, stderr) = run(&yaml);
        assert!(!ok, "{role}");
        assert!(
            stderr.contains(&format!("{role} listener {address}")),
            "{role}: {stderr}"
        );
    }
}

/// `specCredentials` of semaphore: a secret that is in the file and cannot be resolved fails the start, whichever key
/// holds it, and the error names the key path and nothing of the variable.
#[test]
fn an_unreadable_credentials_secret_fails_the_start_with_its_key_path() {
    struct Case {
        name: &'static str,
        block: String,
        env: Vec<(&'static str, &'static str)>,
        key: &'static str,
    }
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing").display().to_string();
    let directory = dir.path().display().to_string();
    let fine = [("SEMAFFORE_T_ID", "id"), ("SEMAFFORE_T_KEY", "key")];
    let bad_b64 = [
        ("SEMAFFORE_T_ID", "id"),
        ("SEMAFFORE_T_KEY", "key"),
        ("SEMAFFORE_T_BAD", "a!b-not-base64-marker"),
    ];
    let static_block = |extra: &str| {
        format!(
            "{{type: static, accessKeyId: {{fromEnv: SEMAFFORE_T_ID}}, secretAccessKey: {{fromEnv: SEMAFFORE_T_KEY}}, {extra}}}"
        )
    };
    let role_block = |extra: &str| {
        format!("{{type: assumeRole, roleArn: \"arn:aws:iam::123456789012:role/r\", {extra}}}")
    };
    let cases = vec![
        Case {
            name: "token file missing",
            block: static_block(&format!("sessionToken: {{fromFile: \"{missing}\"}}")),
            env: fine.to_vec(),
            key: "credentials.sessionToken",
        },
        Case {
            name: "token file unreadable",
            block: static_block(&format!("sessionToken: {{fromFile: \"{directory}\"}}")),
            env: fine.to_vec(),
            key: "credentials.sessionToken",
        },
        Case {
            name: "token variable unset",
            block: static_block("sessionToken: {fromEnv: SEMAFFORE_T_UNSET}"),
            env: fine.to_vec(),
            key: "credentials.sessionToken",
        },
        Case {
            name: "token base64 bad",
            block: static_block("sessionToken: {fromEnvB64: SEMAFFORE_T_BAD}"),
            env: bad_b64.to_vec(),
            key: "credentials.sessionToken",
        },
        Case {
            name: "external id file missing",
            block: role_block(&format!("externalId: {{fromFile: \"{missing}\"}}")),
            env: fine.to_vec(),
            key: "credentials.externalId",
        },
        Case {
            name: "external id file unreadable",
            block: role_block(&format!("externalId: {{fromFile: \"{directory}\"}}")),
            env: fine.to_vec(),
            key: "credentials.externalId",
        },
        Case {
            name: "external id variable unset",
            block: role_block("externalId: {fromEnv: SEMAFFORE_T_UNSET}"),
            env: fine.to_vec(),
            key: "credentials.externalId",
        },
        Case {
            name: "external id base64 bad",
            block: role_block("externalId: {fromEnvB64: SEMAFFORE_T_BAD}"),
            env: bad_b64.to_vec(),
            key: "credentials.externalId",
        },
    ];
    for case in cases {
        let yaml = format!(
            "version: 2\nconnections:\n  s: {{type: s3, region: us-east-1, bucket: b, credentials: {}}}\nflags: {{sources: [{{connection: s, key: a.json}}]}}\n",
            case.block
        );
        let (ok, stderr) = run_with_env(&yaml, &case.env);
        assert!(!ok, "{}: started", case.name);
        assert!(stderr.contains(case.key), "{}: {stderr}", case.name);
        assert!(
            !stderr.contains("not-base64-marker"),
            "{}: {stderr}",
            case.name
        );
    }
}

/// `clientsection.go`: a retry mode other than standard or adaptive fails the start, where the client is built.
#[test]
fn a_bad_retry_mode_fails_the_start_with_its_key_path() {
    for mode in refused_s3::BAD_RETRY_MODES {
        let yaml = refused_s3::s3_source(&format!("client: {{retryMode: {mode}}}"));
        let (ok, stderr) = run(&yaml);
        assert!(!ok, "{mode}: started");
        assert!(stderr.contains("client.retryMode"), "{mode}: {stderr}");
    }
}

/// A name that breaks the rule is told before any part of the relay is built for the entry, so no start error holds it.
#[test]
fn a_glued_exporter_name_is_told_by_its_place_on_stderr() {
    let marker = "zqmarkerqz";
    let yaml = format!(
        "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}exporters: {{password:{marker}: {{kind: valkey, eventType: usage, connection: fs}}}}\n"
    );
    let (ok, stderr) = run(&yaml);
    assert!(!ok);
    assert!(
        stderr.contains("exporters.key 1 of the block (19 characters):"),
        "{stderr}"
    );
    assert!(!stderr.contains(marker), "{stderr}");
}

/// Semaphore `excludes=@`: an address that carries credentials is refused by the start and by `check`, and neither
/// writes the address. Both forms of the userinfo part.
#[test]
fn an_address_with_credentials_is_refused_and_never_written() {
    use base64::Engine as _;
    // decoded in the test, so no credential-shaped text sits in the source
    const PASSWORD: &str = "enFwYXNzcHJvYmU=";
    let password = String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode(PASSWORD)
            .unwrap(),
    )
    .unwrap();
    for scheme in ["", "redis://"] {
        let yaml = format!(
            "version: 2\nconnections:\n{FLAG_CONNECTION}  v: {{type: valkey, addresses: [\"{scheme}someone:{password}@127.0.0.1:1\"]}}\n{FLAG_SECTION}"
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bootstrap.yaml");
        std::fs::write(&path, &yaml).unwrap();
        let checked = Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .arg("check")
            .arg(&path)
            .output()
            .unwrap();
        let checked_text = format!(
            "{}{}",
            String::from_utf8_lossy(&checked.stdout),
            String::from_utf8_lossy(&checked.stderr)
        );
        let (started, stderr) = run(&yaml);
        for (by, ok, text) in [
            ("start", started, stderr),
            ("check", checked.status.success(), checked_text),
        ] {
            assert!(!ok, "{scheme} {by}: {text}");
            assert!(
                text.contains("connections.v.addresses[0]"),
                "{scheme} {by}: {text}"
            );
            for hidden in [password.as_str(), "someone"] {
                assert!(!text.contains(hidden), "{scheme} {by}: wrote it");
            }
        }
    }
}
