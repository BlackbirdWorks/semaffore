//! Connections, prefixes, folders and keys: what is read and from where.

use super::BOOTSTRAP;
use super::FLAG;
use super::PUBLIC;
use super::RULED;
use super::one;
use super::relay_accepts;
use super::run;
use super::set;
use rstest::rstest;
use semaffore_testhelpers::clear_environment;
use semaffore_testhelpers::write_file;
use std::process::Command;

/// A definition on a connection that semaphore serves and this relay has no adapter for.
#[rstest]
#[tokio::test]
async fn check_and_the_relay_refuse_a_definition_of_a_connection_with_no_adapter() {
    let dir = tempfile::tempdir().unwrap();
    let files = [
        (
            "flagsets/a.yaml",
            format!(
                "{}segments:\n  - key: segments/a.yaml\n",
                set(PUBLIC, "flags/a.yaml")
            ),
        ),
        ("flags/a.yaml", RULED.to_owned()),
        (
            "segments/a.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: dyn, mode: lookup}\n"
                .to_owned(),
        ),
    ];
    for (name, text) in &files {
        write_file(dir.path(), name, text);
    }
    let root = dir.path().display().to_string();
    let bootstrap = BOOTSTRAP.replace(
        "flagSets:",
        "  dyn: {type: dynamodb, table: t, region: r}\nflagSets:",
    );
    write_file(dir.path(), "bootstrap.yaml", &bootstrap);
    let ran = run(&[dir.path().join("bootstrap.yaml").to_str().unwrap(), &root]);
    let at_root = bootstrap.replace("path: .", &format!("path: {root}"));
    let (accepts, invalid, _) = Box::pin(relay_accepts(&at_root, 1)).await;
    assert_eq!((ran.code, accepts), (Some(1), false), "{}", ran.err);
    assert_eq!(invalid.len(), 1, "{invalid:?}");
    for line in invalid {
        assert!(ran.err.contains(&line), "{line}: {}", ran.err);
    }
}

/// Two buckets with one prefix are two places: one folder cannot stand for both, so it is not read and no name of it
/// claims itself; a folder for each is read as the relay reads the buckets.
#[rstest]
fn two_connections_with_one_prefix_are_not_read_from_one_folder() {
    let dir = tempfile::tempdir().unwrap();
    let boot = include_str!("fixtures/folders_bootstrap.yaml");
    write_file(dir.path(), "boot.yaml", boot);
    for folder in ["a", "b"] {
        for (name, text) in one(FLAG) {
            let flag = text.replace("key: f", &format!("key: {folder}"));
            write_file(&dir.path().join(folder), name, &flag);
        }
    }
    let boot = dir.path().join("boot.yaml").display().to_string();
    let a = dir.path().join("a").display().to_string();
    let ran = run(&[&boot, &a]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(
        ran.err.contains(
            "not checked: the files of the folder: the file declares several flag connections (a, b)"
        ),
        "{}",
        ran.err
    );
    let both = [
        format!("a={a}"),
        format!("b={}", dir.path().join("b").display()),
    ];
    let ran = run(&[&boot, "--connection-folder", &both[0]]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(
        ran.err.contains("no --connection-folder for b"),
        "{}",
        ran.err
    );
    let twice = run(&[
        &boot,
        "--connection-folder",
        &both[0],
        "--connection-folder",
        &both[0],
        "--connection-folder",
        &both[1],
    ]);
    assert_eq!(twice.code, Some(2), "a folder given twice: {}", twice.err);
    let unknown = run(&[&boot, "--connection-folder", &format!("c={a}")]);
    assert_eq!(unknown.code, Some(2), "no such connection: {}", unknown.err);
    assert!(
        unknown
            .err
            .contains("the 1st --connection-folder argument names no flag connection"),
        "{}",
        unknown.err
    );
    // the two sets have one name, and the relay would see that too
    let ran = run(&[
        &boot,
        "--connection-folder",
        &both[0],
        "--connection-folder",
        &both[1],
    ]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    assert!(ran.err.contains("claimed by"), "{}", ran.err);
}

/// semaphore `normalize`: a source with neither `prefix` nor `key` is the whole connection, so every file of it is read
/// as a flag set file.
#[rstest]
#[tokio::test]
async fn a_source_with_only_a_connection_is_the_whole_connection() {
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in one(FLAG) {
        write_file(dir.path(), name, &text);
    }
    let whole = BOOTSTRAP.replace(", prefix: flagsets/", "");
    assert_ne!(whole, BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let at_root = whole.replace("path: .", &format!("path: {root}"));
    // outside the connection, or it would be a set file too
    let beside = tempfile::tempdir().unwrap();
    write_file(beside.path(), "bootstrap.yaml", &at_root);
    let file = beside.path().join("bootstrap.yaml");
    let ran = run(&[file.to_str().unwrap(), root]);
    assert!(
        ran.err.contains("flags/a.yaml: "),
        "the flag file is a set file of the whole connection: {}",
        ran.err
    );
    let (_, invalid, _) = Box::pin(relay_accepts(&at_root, 2)).await;
    assert!(
        invalid.iter().any(|line| line.contains("flags/a.yaml"))
            && !invalid.iter().any(|line| line.contains("flagsets/a.yaml")),
        "{invalid:?}"
    );
}

/// A prefix that a refused flag set file names is read under the bound of a load: over it none of its files is read.
#[rstest]
fn check_reads_no_file_of_a_prefix_of_a_refused_set_file_that_is_over_the_bound() {
    let dir = tempfile::tempdir().unwrap();
    write_file(
        dir.path(),
        "flagsets/a.yaml",
        "apiKeys: []\ncolour: red\nflags:\n  - prefix: more\n",
    );
    for at in 0..=1000 {
        write_file(dir.path(), &format!("more/{at}.yaml"), "f: 7\n");
    }
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let of_prefix: Vec<&str> = ran
        .err
        .lines()
        .filter(|line| line.contains("more"))
        .collect();
    assert_eq!(
        of_prefix,
        ["error: control/flagsets/a.yaml: line 4: flags[0]: a prefix holds more than 1000 keys"]
    );
    assert_eq!(ran.code, Some(1));
}

/// The bootstrap file is named where a line of another file tells a name by it, a file of the same base name too.
#[rstest]
fn a_file_named_as_the_bootstrap_file_still_names_it() {
    let dir = tempfile::tempdir().unwrap();
    let one = "version: 2\nconnections:\n  \"a=b\": {type: s3, region: r, bucket: a}\nflagSets:\n  sources:\n    - {connection: \"a=b\", prefix: flagsets/}\n";
    write_file(dir.path(), "boot.yaml", one);
    write_file(&dir.path().join("a"), "flagsets/boot.yaml", "");
    let output = clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
        .current_dir(dir.path())
        .args(["check", "boot.yaml", "--connection-folder", "a=b=a"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    let line = err.lines().find(|line| line.contains("flagsets/boot.yaml"));
    assert!(
        line.is_some_and(|line| line.ends_with("(the name is in boot.yaml)")),
        "{err}"
    );
}

/// A place with no prefix is its connection, by name: a warning never names an empty folder.
#[rstest]
fn a_file_left_out_at_the_root_names_the_connection() {
    let dir = tempfile::tempdir().unwrap();
    write_file(
        dir.path(),
        "boot.yaml",
        &BOOTSTRAP.replace(", prefix: flagsets/", ""),
    );
    let folder = dir.path().join("files");
    let set = "public: true\nflags:\n  - prefix: f/\n";
    for (name, text) in [("a.yaml", set), ("b.toml", "x = 1\n"), ("f/g.yaml", FLAG)] {
        write_file(&folder, name, text);
    }
    let boot = dir.path().join("boot.yaml").display().to_string();
    let ran = run(&[&boot, &folder.display().to_string()]);
    let warning = ran.err.lines().find(|line| line.contains("b.toml"));
    assert_eq!(
        warning,
        Some(
            "warning: control: JSON and TOML files are not read (only YAML is read), rewrite them as YAML: \"b.toml\""
        ),
        "{}",
        ran.err
    );
}
