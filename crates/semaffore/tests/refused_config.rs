//! A relay that refuses its start says why on stderr, with the key path and no value, and exits non-zero.

#![cfg(test)]

use std::io::Write;
use std::process::Command;

use semaffore_testhelpers::{FLAG_CONNECTION, FLAG_SECTION};

fn run(yaml: &str) -> (bool, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bootstrap.yaml");
    std::fs::File::create(&path)
        .unwrap()
        .write_all(yaml.as_bytes())
        .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    (
        output.status.success(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn a_refused_key_names_its_path_on_stderr() {
    let (ok, stderr) = run("version: 2\nserver:\n  ops:\n    pprof: {enabled: true}\n");
    assert!(!ok);
    assert!(stderr.contains("server.ops.pprof.enabled"), "{stderr}");
}

#[test]
fn a_yaml_error_shows_the_position_and_not_the_value() {
    let secret = "marker-not-echoed";
    let yaml = format!("version: 2\nserver:\n  listeners: {secret}\n");
    let (ok, stderr) = run(&yaml);
    assert!(!ok);
    assert!(stderr.contains("line"), "{stderr}");
    assert!(!stderr.contains(secret), "{stderr}");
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
