//! A key or a name that is unknown or refused is told by its file and line, never by what it is, by the start and by
//! `semaffore check`.

use semaffore_testhelpers::joined;
use std::process::Command;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_testhelpers::within_test_timeout;

// Sample names are built at run time from plain words.
const PLAIN_AT_HOST: &str = "app: hunter2 zone @qzkvx-cache";
/// A plain typo is no more told than a secret.
const TYPO: &str = "Timeuotqx";

const FILES: &str = "connections:\n  files: {type: file, path: .}\n";
const SOURCES: &str = "flagSets:\n  sources:\n    - {connection: files, prefix: sets/}\n";

/// A name with the marks of base64: `+`, `/` and padding.
fn marked() -> String {
    STANDARD.encode(">>>???~")
}

/// The bootstrap file with `name` as the unknown key of a place, and the key's place in its mapping.
fn in_flags_block(name: &str) -> String {
    format!(
        "version: 2\n{FILES}flags:\n  sources:\n    - {{connection: files, key: a.yaml}}\n  \"{name}\": x\n"
    )
}

fn in_client_block(name: &str) -> String {
    include_str!("../fixtures/secret_names_01.txt")
        .replace("@name@", name)
        .replace("@SOURCES@", SOURCES)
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

/// No 6 characters of `name` are in `output`, and a line of it has both `file` and the line `line` of the name.
fn assert_told(output: &str, name: &str, file: &str, line: usize) {
    let characters: Vec<char> = name.chars().collect();
    for fragment in characters.windows(6) {
        let fragment: String = fragment.iter().collect();
        assert!(!output.contains(&fragment), "{fragment} in {output}");
    }
    let mark = format!("<name on line {line} column ");
    assert!(
        output
            .lines()
            .any(|one| one.contains(file) && one.contains(&mark)),
        "{file} and {mark} in {output}"
    );
}

#[rstest]
#[case::a_secret_in_the_flags_block(in_flags_block, marked(), 7)]
#[case::a_typo_in_the_flags_block(in_flags_block, joined(TYPO), 7)]
#[case::a_secret_in_the_client_block(in_client_block, marked(), 9)]
#[case::a_typo_in_the_client_block(in_client_block, joined(TYPO), 9)]
#[case::a_secret_as_a_connection_name(as_connection_name, joined(PLAIN_AT_HOST), 4)]
#[case::an_exporter_with_no_adapter(as_unserved_exporter, joined(PLAIN_AT_HOST), 5)]
#[case::a_connection_that_does_not_read(as_unread_connection, joined(PLAIN_AT_HOST), 4)]
fn a_name_of_the_bootstrap_file_is_told_by_its_line(
    #[case] file: fn(&str) -> String,
    #[case] name: String,
    #[case] line: usize,
) {
    let [check, start] = told(&file(&name), None);
    for output in [check, start] {
        assert_told(&output, &name, "bootstrap.yaml", line);
    }
}

/// An entry under `connections` that does not read and that nothing uses.
fn as_unread_connection(name: &str) -> String {
    format!("version: 2\n{FILES}  \"{name}\": x\n{SOURCES}")
}

/// An exporter of a kind with no adapter.
fn as_unserved_exporter(name: &str) -> String {
    format!("version: 2\n{FILES}exporters:\n  \"{name}\": {{kind: file}}\n{SOURCES}")
}

const SET: &str = "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n";
const FLAG: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q}\n";

#[rstest]
#[case::an_unknown_key_of_a_set_file(
    "sets/one.yaml",
    "public: true\nflags:\n  - key: flags/a.yaml\nNAME: x\n",
    4
)]
#[case::an_unknown_key_of_a_flag_file(
    "flags/a.yaml",
    "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  NAME: x\n",
    4
)]
#[case::a_repeated_key_of_a_flag_file(
    "flags/a.yaml",
    "f:\n  variations: {a: 1}\n  defaultRule:\n    variation: a\n    \"NAME\": 1\n    \"NAME\": 2\n",
    6
)]
fn a_key_of_a_read_file_is_told_by_its_line(
    #[case] file: &str,
    #[case] text: &str,
    #[case] line: usize,
    #[values(marked(), joined(TYPO))] name: String,
) {
    let text = text.replace("NAME", &name);
    let yaml = format!("version: 2\n{FILES}{SOURCES}");
    let mut files = vec![
        ("flags/a.yaml", FLAG),
        ("segs.yaml", SEGMENTS),
        ("sets/one.yaml", SET),
    ];
    files.retain(|(path, _)| *path != file);
    files.push((file, &text));
    let [check, _] = told_with(&yaml, Some(SET), &files);
    let name_of_file = file.rsplit('/').next().unwrap_or(file);
    assert_told(&check, &name, name_of_file, line);
}

/// The typed reader gives no place for a key, so a segments file tells the file and never the key.
#[rstest]
#[case::an_unknown_key("segments:\n  - {name: q}\nNAME: x\n", "unknown key <name not shown>")]
#[case::a_repeated_key(
    "segments:\n  - name: q\n    \"NAME\": 1\n    \"NAME\": 2\n",
    "a key is written twice at line 6"
)]
fn a_key_of_a_segments_file_is_not_told(
    #[case] body: &str,
    #[case] want: &str,
    #[values(marked(), joined(TYPO))] name: String,
) {
    let text = format!("apiVersion: semaphore/v1\nkind: Segments\n{body}").replace("NAME", &name);
    let yaml = format!("version: 2\n{FILES}{SOURCES}");
    let files = [
        ("flags/a.yaml", FLAG),
        ("sets/one.yaml", SET),
        ("segs.yaml", text.as_str()),
    ];
    let [check, _] = told_with(&yaml, Some(SET), &files);
    let characters: Vec<char> = name.chars().collect();
    let leaked = characters
        .windows(6)
        .any(|fragment| check.contains(&fragment.iter().collect::<String>()));
    let told = check
        .lines()
        .any(|line| line.contains("segs.yaml") && line.contains(want));
    assert_eq!((leaked, told), (false, true), "{check}");
}

/// What `check` says of a folder of two flag set files of the refused connection `name` that claim one flag set.
fn claimed(name: &str, option: &[String]) -> String {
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
    let folder = dir.path().display().to_string();
    let option: Vec<String> = option
        .iter()
        .map(|argument| argument.replace("FOLDER", &folder))
        .collect();
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .args(["check", "bootstrap.yaml"])
        .args(option)
        .env_clear()
        .current_dir(dir.path())
        .output()
        .expect("run");
    let mut told = String::from_utf8_lossy(&output.stdout).into_owned();
    told.push_str(&String::from_utf8_lossy(&output.stderr));
    told
}

/// The refused name is the winner and the loser of a claim; `--connection-folder` with it still checks the folder.
#[rstest]
#[case::of_one_folder(&["FOLDER"])]
#[case::of_the_folder_of_the_connection(&["--connection-folder", "NAME=FOLDER"])]
fn a_refused_connection_that_wins_and_loses_a_claim_is_told_by_its_line(
    #[case] option: &[&str],
    #[values(marked(), joined(PLAIN_AT_HOST))] name: String,
) {
    let option: Vec<String> = option
        .iter()
        .map(|one| one.replace("NAME", &name))
        .collect();
    let told = claimed(&name, &option);
    assert_told(&told, &name, "bootstrap.yaml", 3);
    let held = "<name on line 3 column 3>";
    let lost = format!("{held}/sets/b.yaml: line 1: name: ");
    assert!(told.contains(&lost), "{lost} in {told}");
    let winner = format!("claimed by {held}/sets/a.yaml");
    assert!(told.contains(&winner), "{winner} in {told}");
}

/// A set file entry that writes a refused connection is that connection: its file is read.
#[rstest]
#[case::an_underscore("flag_store")]
#[case::a_password_at_a_host(PLAIN_AT_HOST)]
fn a_set_file_entry_of_a_refused_connection_is_followed(#[case] encoded: &str) {
    let name = joined(encoded);
    let dir = tempfile::tempdir().expect("a folder");
    let yaml = format!("version: 2\n{FILES}  \"{name}\": {{type: file, path: .}}\n{SOURCES}");
    let set = format!(
        "name: one\npublic: true\nflags:\n  - {{connection: \"{name}\", key: flags/a.yaml}}\n"
    );
    let flag = "f:\n  variations: {a: true}\n  defaultRule: {variation: zzz}\n";
    for (path, text) in [
        ("bootstrap.yaml", yaml.as_str()),
        ("sets/one.yaml", set.as_str()),
        ("flags/a.yaml", flag),
    ] {
        let path = dir.path().join(path);
        std::fs::create_dir_all(path.parent().expect("a folder")).expect("created");
        std::fs::write(path, text).expect("written");
    }
    let folder = dir.path().display().to_string();
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .args(["check", "bootstrap.yaml"])
        .args(["--connection-folder", &format!("files={folder}")])
        .args(["--connection-folder", &format!("{name}={folder}")])
        .env_clear()
        .current_dir(dir.path())
        .output()
        .expect("run");
    let mut told = String::from_utf8_lossy(&output.stdout).into_owned();
    told.push_str(&String::from_utf8_lossy(&output.stderr));
    assert_told(&told, &name, "bootstrap.yaml", 4);
    let file = "<name on line 4 column 3>/flags/a.yaml";
    assert!(told.contains(file), "{file} in {told}");
    assert!(!told.contains("is not one that holds files"), "{told}");
}

#[rstest]
#[case::without_an_equal_sign(&["--connection-folder", "NAME"], "the 1st --connection-folder argument: expected NAME=FOLDER")]
#[case::of_no_connection(
    &["--connection-folder", "files=FOLDER", "--connection-folder", "NAME=FOLDER"],
    "the 2nd --connection-folder argument names no flag connection of the file"
)]
fn a_folder_argument_that_does_not_fit_is_named_by_its_ordinal(
    #[case] option: &[&str],
    #[case] want: &str,
) {
    let name = joined(PLAIN_AT_HOST);
    let option: Vec<String> = option
        .iter()
        .map(|one| one.replace("NAME", &name))
        .collect();
    let told = claimed("files", &option);
    assert!(
        told.contains(want) && told.contains("--connection-folder argument"),
        "{told}"
    );
    assert!(!told.contains(&name), "{told}");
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

/// A valid flag set name longer than a key is still a name: the pass and the check of the
/// folder say the same line of it, which is told once.
#[rstest]
#[case::a_valid_flag_set_name_of_35_characters("checkout-service-production-eu-west")]
fn a_segment_defined_twice_is_told_once_under_the_name_of_its_flag_set(#[case] set: &str) {
    let yaml = format!("version: 2\n{FILES}{SOURCES}");
    let set_file = format!(
        "name: {set}\npublic: true\nflags:\n  - key: a.yaml\nsegments:\n  - key: segs.yaml\n  - key: more.yaml\n"
    );
    let segments =
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, members: [u]}\n";
    let files = [
        (
            "a.yaml",
            "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
        ),
        ("segs.yaml", segments),
        ("more.yaml", segments),
    ];
    let [check, _] = told_with(&yaml, Some(&set_file), &files);
    let twice: Vec<&str> = check
        .lines()
        .filter(|line| line.contains("is defined twice"))
        .collect();
    let want = format!(
        "warning: {set}: segment q, kept files/segs.yaml, skipped files/more.yaml: a segment name is defined twice: the first definition stands, the later one is not loaded"
    );
    assert_eq!(twice, [want.as_str()], "{check}");
}

/// What `check` says of the folder `dir`, which it has to end within the test timeout.
async fn checked(dir: &std::path::Path) -> String {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_semaffore"));
    command
        .args(["check", "bootstrap.yaml", "."])
        .env_clear()
        .current_dir(dir)
        .kill_on_drop(true);
    let output = within_test_timeout("check ends", command.output())
        .await
        .unwrap()
        .expect("run");
    let mut told = String::from_utf8_lossy(&output.stdout).into_owned();
    told.push_str(&String::from_utf8_lossy(&output.stderr));
    told
}

/// A few kilobytes of aliases that name a `client` block of 100 million keys.
fn client_of_aliases() -> String {
    let keys = |letter: char, value: &str| {
        let all: Vec<String> = (1..=100)
            .map(|at| format!("{letter}{at}: {value}"))
            .collect();
        format!("{{{}}}", all.join(", "))
    };
    format!(
        "x-d: &d {}\nx-c: &c {}\nx-b: &b {}\nconnections:\n  v: {{type: valkey, addresses: ['h:1'], client: {}}}\n",
        keys('d', "1"),
        keys('c', "*d"),
        keys('b', "*c"),
        keys('a', "*b"),
    )
}

/// The keys of a `client` block are kept up to a bound, so a file of aliases costs `check` no more than its size.
#[rstest]
#[case::in_the_bootstrap_file("version: 2\nBLOCK", SET)]
#[case::in_a_flag_set_file(
    "version: 2\nconnections:\n  files: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: files, prefix: sets/}\n",
    "public: true\nBLOCK"
)]
#[tokio::test]
async fn check_ends_on_a_client_block_of_aliases(#[case] yaml: &str, #[case] set: &str) {
    let block = client_of_aliases();
    let dir = tempfile::tempdir().expect("a folder");
    let yaml = yaml.replace("BLOCK", &block);
    std::fs::write(dir.path().join("bootstrap.yaml"), yaml).expect("written");
    std::fs::create_dir(dir.path().join("sets")).expect("created");
    let set = set.replace("BLOCK", &block);
    std::fs::write(dir.path().join("sets/one.yaml"), set).expect("written");
    let told = checked(dir.path()).await;
    assert!(told.contains("error: "), "{told}");
}

/// The line is that of the refused value, not of the first text of the file that is the same.
#[rstest]
#[case::a_set_name_that_is_also_a_key(
    FILES_AND_SOURCES,
    "apiKeys: [NAME]\nname: NAME\nflags:\n  - key: a.yaml\n",
    &["sets/one.yaml", "<name on line 2 column 7>"]
)]
#[case::the_connection_of_an_entry_after_a_key(
    FILES_AND_SOURCES,
    "apiKeys: [NAME]\nflags:\n  - key: a.yaml\n    connection: NAME\n",
    &["<name on line 4 column 17>"]
)]
#[case::the_first_of_two_sources(
    "version: 2\nconnections:\n  files: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: \"NAME\", prefix: a/}\n    - {connection: \"NAME\", prefix: b/}\n",
    "public: true\n",
    &["<name on line 6 column 20>", "flagSets.sources[0].connection, line 6"]
)]
#[case::the_second_of_two_sources(
    "version: 2\nconnections:\n  files: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: \"NAME\", prefix: a/}\n    - {connection: \"NAME\", prefix: b/}\n",
    "public: true\n",
    &["<name on line 7 column 20>", "flagSets.sources[1].connection, line 7"]
)]
#[tokio::test]
async fn a_refused_value_is_told_by_its_own_line(
    #[case] yaml: &str,
    #[case] set: &str,
    #[case] want: &[&str],
) {
    let name = marked();
    let dir = tempfile::tempdir().expect("a folder");
    let yaml = yaml.replace("NAME", &name);
    std::fs::write(dir.path().join("bootstrap.yaml"), yaml).expect("written");
    std::fs::create_dir(dir.path().join("sets")).expect("created");
    let set = set.replace("NAME", &name);
    std::fs::write(dir.path().join("sets/one.yaml"), set).expect("written");
    let told = checked(dir.path()).await;
    let found = told
        .lines()
        .any(|line| want.iter().all(|part| line.contains(part)));
    assert!(found, "{want:?} on one line of {told}");
    assert!(!told.contains(&name), "{told}");
}

const FILES_AND_SOURCES: &str = "version: 2\nconnections:\n  files: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: files, prefix: sets/}\n";

/// Two flag set files with a refused name at one place each keep their own findings.
#[rstest]
#[case::the_first_file("sets/a.yaml")]
#[case::the_second_file("sets/b.yaml")]
#[tokio::test]
async fn a_finding_of_a_refused_set_name_names_its_own_file(#[case] file: &str) {
    let name = marked();
    let dir = tempfile::tempdir().expect("a folder");
    std::fs::write(dir.path().join("bootstrap.yaml"), FILES_AND_SOURCES).expect("written");
    std::fs::create_dir(dir.path().join("sets")).expect("created");
    for (set, own) in [("sets/a.yaml", "a"), ("sets/b.yaml", "b")] {
        let text = format!(
            "name: {name}\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: {own}.yaml\n  - key: {own}2.yaml\n"
        );
        std::fs::write(dir.path().join(set), text).expect("written");
        for segments in [format!("{own}.yaml"), format!("{own}2.yaml")] {
            std::fs::write(dir.path().join(segments), SEGMENTS).expect("written");
        }
    }
    std::fs::write(dir.path().join("f.yaml"), FLAG).expect("written");
    let told = checked(dir.path()).await;
    let own = if file == "sets/a.yaml" { "a" } else { "b" };
    let want = format!(
        "warning: <name on line 1 column 7> of files/{file}: segment q, kept files/{own}.yaml, skipped files/{own}2.yaml: "
    );
    assert!(told.contains(&want), "{want} in {told}");
}
