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
const PASSWORD_AND_VALUE: &str = "cGFzc3dvcmQ6cVo4dkxtM1J0OUt3MlhiNw==";
const PASSWORD_AT_HOST: &str = "YXBwOmh1bnRlcjJ6b25lQHF6a3Z4LWNhY2hl";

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
    told_with(yaml, set_file, &[])
}

/// As [`told`], with more `files` in the folder.
fn told_with(yaml: &str, set_file: Option<&str>, files: &[(&str, &str)]) -> [String; 2] {
    let dir = tempfile::tempdir().expect("a folder");
    let bootstrap = dir.path().join("bootstrap.yaml");
    std::fs::write(&bootstrap, yaml).expect("written");
    std::fs::create_dir(dir.path().join("sets")).expect("created");
    if let Some(text) = set_file {
        std::fs::write(dir.path().join("sets/one.yaml"), text).expect("written");
    }
    for (path, text) in files {
        let path = dir.path().join(path);
        std::fs::create_dir_all(path.parent().expect("a folder")).expect("created");
        std::fs::write(path, text).expect("written");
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

/// A connection of a kind that is not dialled by a check, under `name`: the lines of a check name it.
fn as_valkey_name(name: &str) -> String {
    format!(
        "version: 2\n{FILES}  \"{name}\": {{type: valkey, addresses: [\"127.0.0.1:1\"]}}\n{SOURCES}"
    )
}

#[rstest]
#[case::a_user_and_a_host(USER_AT_HOST)]
#[case::base64(BASE64)]
fn a_refused_connection_name_is_not_told_by_a_line_that_names_the_connection(
    #[case] encoded: &str,
) {
    let name = decoded(encoded);
    for output in told(&as_valkey_name(&name), None) {
        assert_hidden(&output, &name, "key 2");
    }
}

/// A name the schema accepts is one the owner chose: `check` reads its folder and tells it whole.
#[rstest]
#[case::of_41_characters("flags-production-eu-west-1-primary-bucket".to_owned())]
#[case::of_63_characters(format!("c{}", "-x".repeat(31)))]
#[case::with_a_run_of_hex_digits(format!("cache-{}", "ab".repeat(8)))]
fn the_files_of_an_accepted_connection_name_are_checked(#[case] name: String) {
    let dir = tempfile::tempdir().expect("a folder");
    let bootstrap = dir.path().join("bootstrap.yaml");
    // the unknown key is a fault of the file that has nothing to do with the connection
    let yaml = format!(
        "version: 2\nconnections:\n  {name}: {{type: file, path: .}}\nflags:\n  sources:\n    - {{connection: {name}, key: a.yaml}}\n  timeoutt: 1\n"
    );
    std::fs::write(&bootstrap, yaml).expect("written");
    std::fs::write(dir.path().join("a.yaml"), "brokenflag: {variations: 7}\n").expect("written");
    let folder = format!("{name}={}", dir.path().display());
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .args([
            "check".as_ref(),
            bootstrap.as_os_str(),
            "--connection-folder".as_ref(),
            std::ffi::OsStr::new(&folder),
        ])
        .env_clear()
        .output()
        .expect("run");
    let mut told = String::from_utf8_lossy(&output.stdout).into_owned();
    told.push_str(&String::from_utf8_lossy(&output.stderr));
    assert!(!told.contains("names no flag connection"), "{told}");
    assert!(told.contains("brokenflag"), "{told}");
}

/// An entry under `connections` that does not read and that nothing uses.
fn as_unread_connection(name: &str) -> String {
    format!("version: 2\n{FILES}  \"{name}\": x\n{SOURCES}")
}

/// An exporter of a kind with no adapter.
fn as_unserved_exporter(name: &str) -> String {
    format!("version: 2\n{FILES}exporters:\n  \"{name}\": {{kind: file}}\n{SOURCES}")
}

/// The lines of a check that list what is left out or refused name these too.
#[rstest]
#[case::a_connection_that_does_not_read(as_unread_connection, "not checked: connections.", "key 2")]
#[case::an_exporter_with_no_adapter(as_unserved_exporter, "bootstrap file: exporters.", "key 1")]
fn a_name_no_other_part_of_the_file_uses_is_told_by_its_place(
    #[case] file: fn(&str) -> String,
    #[case] line: &str,
    #[case] place: &str,
) {
    let name = decoded(PASSWORD_AT_HOST);
    let [check, _] = told(&file(&name), None);
    assert_hidden(&check, &name, place);
    assert!(
        check.contains(&format!("{line}{place} of the block")),
        "{check}"
    );
}

const SET: &str = "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n";
const FLAG: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q}\n";

#[rstest]
#[case::in_a_rule_of_a_flag(
    "flags/a.yaml",
    "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, \"NAME\": 1, \"NAME\": 2}\n",
    "key 3"
)]
#[case::in_a_segment(
    "segs.yaml",
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, \"NAME\": 1, \"NAME\": 2}\n",
    "key 3"
)]
fn a_repeated_secret_looking_key_is_told_by_its_place(
    #[case] file: &str,
    #[case] text: &str,
    #[case] place: &str,
) {
    let name = decoded(BASE64);
    let text = text.replace("NAME", &name);
    let other = if file == "segs.yaml" {
        ("flags/a.yaml", FLAG)
    } else {
        ("segs.yaml", SEGMENTS)
    };
    let yaml = format!("version: 2\n{FILES}{SOURCES}");
    let [check, _] = told_with(&yaml, Some(SET), &[(file, &text), other]);
    assert_hidden(&check, &name, place);
}

/// Two flag set files of a refused connection claim one name, so it is the winner and the loser; its name is in the
/// labels of both, and the line of the loser is still found.
#[rstest]
#[case::a_password_and_value(PASSWORD_AND_VALUE)]
#[case::base64_with_equal_signs(BASE64)]
fn a_refused_connection_that_wins_and_loses_a_claim_is_told_by_its_place(#[case] encoded: &str) {
    let name = decoded(encoded);
    let dir = tempfile::tempdir().expect("a folder");
    let yaml = format!(
        "version: 2\nconnections:\n  \"{name}\": {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: \"{name}\", prefix: sets/}}\n"
    );
    std::fs::write(dir.path().join("bootstrap.yaml"), yaml).expect("written");
    std::fs::create_dir(dir.path().join("sets")).expect("created");
    let set = "name: same\npublic: true\nflags:\n  - key: flags/a.yaml\n";
    for file in ["sets/a.yaml", "sets/b.yaml"] {
        std::fs::write(dir.path().join(file), set).expect("written");
    }
    let folder = dir.path().display();
    for option in [
        vec![folder.to_string()],
        vec!["--connection-folder".to_owned(), format!("{name}={folder}")],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .args(["check", "bootstrap.yaml"])
            .args(option)
            .env_clear()
            .current_dir(dir.path())
            .output()
            .expect("run");
        let mut told = String::from_utf8_lossy(&output.stdout).into_owned();
        told.push_str(&String::from_utf8_lossy(&output.stderr));
        assert_hidden(&told, &name, "key 1");
        let held = format!("key 1 of the block ({} characters)", name.chars().count());
        let lost = format!("{held}/sets/b.yaml: line 1: name: ");
        assert!(told.contains(&lost), "{lost} in {told}");
        let winner = format!("claimed by {held}/sets/a.yaml");
        assert!(told.contains(&winner), "{winner} in {told}");
    }
}

/// The key numbers count the keys as written, a repeated one too, and the connection that is not read is still said.
#[test]
fn places_after_a_repeated_key_count_the_keys_as_written() {
    let name = decoded(BASE64);
    let dir = tempfile::tempdir().expect("a folder");
    let file = "{type: file, path: .}";
    let yaml = format!(
        "version: 2\nconnections:\n  files: {file}\n  files: {file}\n  \"{name}\": {{type: nope}}\n{SOURCES}"
    );
    std::fs::write(dir.path().join("bootstrap.yaml"), yaml).expect("written");
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .args(["check", "bootstrap.yaml"])
        .env_clear()
        .current_dir(dir.path())
        .output()
        .expect("run");
    let told = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_hidden(&told, &name, "key 3");
    assert!(!told.contains("key 2 of the block"), "{told}");
    let unread = format!(
        "not checked: connections.key 3 of the block ({} characters): it is not read",
        name.chars().count()
    );
    assert!(told.contains(&unread), "{unread} in {told}");
}

#[test]
fn a_place_in_a_client_block_counts_a_repeated_key() {
    let name = decoded(BASE64);
    let yaml = format!(
        "version: 2\nconnections:\n  files: {{type: file, path: .}}\n  v:\n    type: valkey\n    addresses: [\"127.0.0.1:1\"]\n    client:\n      clientName: a\n      clientName: a\n      \"{name}\": x\n{SOURCES}"
    );
    let [check, _] = told(&yaml, Some("public: true\n"));
    assert_hidden(&check, &name, "key 3");
    assert!(!check.contains("key 2 of the block"), "{check}");
}
