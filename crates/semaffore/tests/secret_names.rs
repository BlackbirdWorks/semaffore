//! A key name that looks like a secret is told by its place and length, by the start and by `semaffore check`; a typo
//! is still named.

#![cfg(test)]

use std::process::Command;

use base64::{Engine, engine::general_purpose::STANDARD};
use rstest::rstest;

// Secret-looking names are kept encoded.
const UUID: &str = "M2Y5YTFjN2UtNWI0ZC00ZThhLTljMmYtN2QxZTZiOGE0YzNm";
const USER_AT_HOST: &str = "c3ZjdXNlcjpodW50ZXIyem9uZUBjYWNoZS5pbnRlcm5hbA==";
const BASE64: &str = "a1E3Ky96UHgyTGQ5VncvUm00WWM9PQ==";

const FILES: &str = "connections:\n  files: {type: file, path: .}\n";
const SOURCES: &str = "flagSets:\n  sources:\n    - {connection: files, prefix: sets/}\n";

fn decoded(encoded: &str) -> String {
    String::from_utf8(STANDARD.decode(encoded).expect("base64")).expect("text")
}

/// The bootstrap file with `name` as the unknown key of a place, and the key's place in its mapping.
fn in_flags_block(name: &str) -> String {
    format!(
        "version: 2\n{FILES}flags:\n  sources:\n    - {{connection: files, key: a.yaml}}\n  \"{name}\": x\n"
    )
}

fn in_client_block(name: &str) -> String {
    format!(
        "version: 2\nconnections:\n  files: {{type: file, path: .}}\n  v:\n    type: valkey\n    addresses: [\"127.0.0.1:1\"]\n    client:\n      clientName: a\n      \"{name}\": x\n{SOURCES}"
    )
}

fn as_connection_name(name: &str) -> String {
    format!("version: 2\n{FILES}  \"{name}\": {{type: file, path: .}}\n{SOURCES}")
}

/// Everything the start and `check` say of the bootstrap file `yaml`, and of the flag set file when there is one.
fn told(yaml: &str, set_file: Option<&str>) -> [String; 2] {
    let dir = tempfile::tempdir().expect("a folder");
    let bootstrap = dir.path().join("bootstrap.yaml");
    std::fs::write(&bootstrap, yaml).expect("written");
    std::fs::create_dir(dir.path().join("sets")).expect("created");
    if let Some(text) = set_file {
        std::fs::write(dir.path().join("sets/one.yaml"), text).expect("written");
    }
    let run = |arguments: &[&std::ffi::OsStr]| {
        let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .args(arguments)
            .env_clear()
            .env("SEMAPHORE_CONFIG", &bootstrap)
            .current_dir(dir.path())
            .output()
            .expect("run");
        let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
        text.push_str(&String::from_utf8_lossy(&output.stderr));
        text
    };
    let check = run(&[
        "check".as_ref(),
        bootstrap.as_os_str(),
        dir.path().as_os_str(),
    ]);
    // a start with a bootstrap file that loads would serve on and not end
    let start = set_file.map_or_else(|| run(&[]), |_| String::new());
    [check, start]
}

fn assert_hidden(output: &str, name: &str, place: &str) {
    let characters: Vec<char> = name.chars().collect();
    for fragment in characters.windows(8) {
        let fragment: String = fragment.iter().collect();
        assert!(!output.contains(&fragment), "{fragment} in {output}");
    }
    let want = format!("{place} of the block ({} characters)", characters.len());
    assert!(output.contains(&want), "{want} in {output}");
}

#[rstest]
#[case::a_uuid_in_the_flags_block(in_flags_block, UUID, "key 2")]
#[case::a_user_and_host_in_the_flags_block(in_flags_block, USER_AT_HOST, "key 2")]
#[case::a_uuid_in_the_client_block(in_client_block, UUID, "key 2")]
#[case::a_user_and_host_in_the_client_block(in_client_block, USER_AT_HOST, "key 2")]
#[case::base64_in_the_client_block(in_client_block, BASE64, "key 2")]
#[case::a_user_and_host_as_a_connection_name(as_connection_name, USER_AT_HOST, "key 2")]
fn a_secret_looking_name_of_the_bootstrap_file_is_told_by_its_place(
    #[case] file: fn(&str) -> String,
    #[case] encoded: &str,
    #[case] place: &str,
) {
    let name = decoded(encoded);
    for output in told(&file(&name), None) {
        assert_hidden(&output, &name, place);
    }
}

#[rstest]
#[case::a_uuid(UUID)]
#[case::base64(BASE64)]
fn a_secret_looking_key_of_a_flag_set_file_is_told_by_its_place(#[case] encoded: &str) {
    let name = decoded(encoded);
    let yaml = format!("version: 2\n{FILES}{SOURCES}");
    let set_file = format!("name: one\npublic: true\n\"{name}\": x\n");
    let [check, _] = told(&yaml, Some(&set_file));
    assert_hidden(&check, &name, "key 3");
}

#[rstest]
#[case::in_the_flags_block(in_flags_block, "timeoutt")]
#[case::in_the_client_block(in_client_block, "readFrom")]
fn a_typo_is_still_named(#[case] file: fn(&str) -> String, #[case] name: &str) {
    for output in told(&file(name), None) {
        assert!(output.contains(name), "{name} in {output}");
    }
}
