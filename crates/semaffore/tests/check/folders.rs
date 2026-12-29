//! Connections, prefixes, folders and keys: what is read and from where.

use super::BOOTSTRAP;
use super::FLAG;
use super::KEY_A_B64;
use super::KEY_B_B64;
use super::PUBLIC;
use super::RULED;
use super::bootstrap::with_connection;
use super::decoded;
use super::marker;
use super::one;
use super::relay_accepts;
use super::run;
use super::run_with_variables;
use super::set;
use rstest::rstest;
use semaffore_testhelpers::clear_environment;
use semaffore_testhelpers::write_file;
use std::process::Command;

/// A definition on a connection that semaphore serves and this relay has no adapter for.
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
#[test]
fn two_connections_with_one_prefix_are_not_read_from_one_folder() {
    let dir = tempfile::tempdir().unwrap();
    let boot = "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a}\n  b: {type: s3, region: r, bucket: b}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n    - {connection: b, prefix: flagsets/}\n";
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

/// A file of a folder may name any declared connection, whether the bootstrap file reads it or not: the folder of one
/// is never read as another.
#[test]
fn a_folder_is_not_read_as_a_second_declared_connection() {
    let dir = tempfile::tempdir().unwrap();
    let boot = "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a}\n  b: {type: s3, region: r, bucket: b}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n";
    write_file(dir.path(), "boot.yaml", boot);
    let set = format!("{PUBLIC}flags:\n  - {{connection: b, key: flags/x.yaml}}\n");
    write_file(&dir.path().join("a"), "flagsets/a.yaml", &set);
    let boot = dir.path().join("boot.yaml").display().to_string();
    let a = dir.path().join("a").display().to_string();
    for present in [false, true] {
        if present {
            write_file(&dir.path().join("a"), "flags/x.yaml", FLAG);
        }
        let ran = run(&[&boot, &a]);
        assert_eq!(ran.code, Some(0), "{}", ran.err);
        assert!(
            ran.err.contains(
                "not checked: the files of the folder: the file declares several flag connections (a, b)"
            ),
            "{}",
            ran.err
        );
        assert!(!ran.err.contains("flags/x.yaml"), "{}", ran.err);
    }
}

/// With several folders, each finding of a flag or segments file says which connection the file is of.
#[test]
fn a_finding_of_a_file_names_its_connection() {
    let dir = tempfile::tempdir().unwrap();
    let boot = "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a}\n  b: {type: s3, region: r, bucket: b}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n    - {connection: b, prefix: flagsets/}\n";
    write_file(dir.path(), "boot.yaml", boot);
    let folder = |name: &str| dir.path().join(name);
    let set = |key: &str| {
        format!(
            "apiKeys: [{key}]\nflags:\n  - key: flags/x.yaml\nsegments:\n  - key: segments/s.yaml\n"
        )
    };
    // the same files in both: a refused flag file in the one, a readable one with ignored keys in the other
    write_file(&folder("a"), "flagsets/a.yaml", &set(&decoded(KEY_A_B64)));
    write_file(&folder("a"), "flags/x.yaml", "f:\n  variations: {a: 1}\n");
    write_file(&folder("b"), "flagsets/b.yaml", &set(&decoded(KEY_B_B64)));
    write_file(&folder("b"), "flags/x.yaml", &format!("{FLAG}  zzz: 1\n"));
    for name in ["a", "b"] {
        write_file(
            &folder(name),
            "segments/s.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nzzz: 1\nsegments:\n  - {name: beta, members: [u]}\n",
        );
    }
    let ran = run(&[
        &dir.path().join("boot.yaml").display().to_string(),
        "--connection-folder",
        &format!("a={}", folder("a").display()),
        "--connection-folder",
        &format!("b={}", folder("b").display()),
    ]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    for want in [
        "error: a/flags/x.yaml: ",
        "warning: b/flags/x.yaml: unknown key",
        "warning: a/segments/s.yaml: unknown key",
        "warning: b/segments/s.yaml: unknown key",
    ] {
        assert!(ran.err.contains(want), "{want}: {}", ran.err);
    }
}

#[test]
fn a_token_file_of_web_identity_is_named_as_not_checked() {
    let dir = tempfile::tempdir().unwrap();
    let boot = "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a, credentials: {type: webIdentity, roleArn: 'arn:aws:iam::1:role/r', tokenFile: /none}}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n";
    write_file(dir.path(), "boot.yaml", boot);
    let ran = run(&[&dir.path().join("boot.yaml").display().to_string()]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(
        ran.err.contains(
            "not checked: connections.a.credentials.tokenFile: the file is read on the relay's host"
        ),
        "{}",
        ran.err
    );
}

/// An S3 bucket takes a key literally, a folder does not: a key with an empty or `.` segment names no object there.
#[test]
fn a_key_that_only_a_folder_resolves_is_not_found_for_a_bucket() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("a");
    write_file(&root, "flags/a.yaml", FLAG);
    let boot = dir.path().join("boot.yaml").display().to_string();
    for key in ["flags//a.yaml", "flags/./a.yaml", "./flags/a.yaml"] {
        write_file(
            dir.path(),
            "boot.yaml",
            &format!(
                "version: 2\nconnections:\n  a: {{type: s3, region: r, bucket: a}}\nflags:\n  sources:\n    - {{connection: a, key: {key}}}\n"
            ),
        );
        let ran = run(&[&boot, &root.display().to_string()]);
        assert_eq!(ran.code, Some(1), "{key}: {}", ran.err);
        assert!(
            ran.err.contains("the object does not exist"),
            "{key}: {}",
            ran.err
        );
    }
    write_file(
        dir.path(),
        "boot.yaml",
        "version: 2\nconnections:\n  a: {type: s3, region: r, bucket: a}\nflagSets:\n  sources:\n    - {connection: a, prefix: ./flagsets/}\n",
    );
    let ran = run(&[&boot, &root.display().to_string()]);
    assert_eq!(ran.code, Some(0), "{}", ran.err);
    assert!(
        ran.err.contains("no flag set file was found"),
        "{}",
        ran.err
    );
}

/// An admin key wins over the same key of a flag set, which the relay then does not route: a check says so, by the
/// name of the flag set only. An admin key that is a secret reference is not read, and that is told.
#[test]
fn a_flag_set_key_that_is_also_an_admin_key_is_a_problem() {
    struct Row {
        name: &'static str,
        admin: String,
        code: i32,
        err: &'static str,
    }
    let marker = marker();
    let rows = [
        Row {
            name: "a plain admin key",
            admin: marker.clone(),
            code: 1,
            err: "boot.yaml: flag set a: an API key of it is also in auth.adminKeys",
        },
        Row {
            name: "a secret reference",
            admin: "{fromEnv: ADMIN}".to_owned(),
            code: 0,
            err: "not checked: auth.adminKeys[0]",
        },
    ];
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(
            dir.path(),
            "boot.yaml",
            &format!("{BOOTSTRAP}auth:\n  adminKeys: [{}]\n", row.admin),
        );
        write_file(
            dir.path(),
            "flagsets/a.yaml",
            &set(&format!("apiKeys: [{marker}]\n"), "flags/a.yaml"),
        );
        write_file(dir.path(), "flags/a.yaml", FLAG);
        let ran = run_with_variables(
            &[
                &dir.path().join("boot.yaml").display().to_string(),
                &dir.path().display().to_string(),
            ],
            &[("ADMIN", &marker)],
        );
        assert_eq!(ran.code, Some(row.code), "{}: {}", row.name, ran.err);
        assert!(ran.err.contains(row.err), "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: the marker", row.name);
        assert!(!ran.out.contains(&marker), "{}: the marker", row.name);
    }
}

/// A key of the `flags` block that is also a plain admin key is in the bootstrap file, so it is told with no folder, and
/// told once with one.
#[test]
fn a_key_of_the_flags_block_that_is_also_an_admin_key_is_told_once() {
    struct Row {
        name: &'static str,
        folder: bool,
    }
    let rows = [
        Row {
            name: "no folder",
            folder: false,
        },
        Row {
            name: "a folder",
            folder: true,
        },
    ];
    let marker = marker();
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(
            dir.path(),
            "boot.yaml",
            &format!(
                "version: 2\nconnections:\n  control: {{type: file, path: .}}\nflags:\n  sources:\n    - {{connection: control, key: flags/a.yaml}}\n  apiKeys: [{marker}]\nauth:\n  adminKeys: [{marker}]\n"
            ),
        );
        write_file(dir.path(), "flags/a.yaml", FLAG);
        let boot = dir.path().join("boot.yaml").display().to_string();
        let folder = dir.path().display().to_string();
        let mut args = vec![boot.as_str()];
        if row.folder {
            args.push(&folder);
        }
        let ran = run(&args);
        assert_eq!(ran.code, Some(1), "{}: {}", row.name, ran.err);
        let told = ran
            .err
            .matches("boot.yaml: flag set default: an API key of it is also in auth.adminKeys")
            .count();
        assert_eq!(told, 1, "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: the marker", row.name);
        assert!(!ran.out.contains(&marker), "{}: the marker", row.name);
    }
}

/// An argument without its folder is not repeated: it is named by its ordinal.
#[test]
fn a_refused_argument_cannot_forge_a_line() {
    let argument = "a\nerror: forged\u{1b}[2J";
    let ran = run(&["boot.yaml", "--connection-folder", argument]);
    assert_eq!(ran.code, Some(2), "{}", ran.err);
    let told = ran.err;
    assert!(
        told.contains("the 1st --connection-folder argument"),
        "{told}"
    );
    assert!(
        !told.contains("forged") && !told.contains('\u{1b}'),
        "{told}"
    );
}

/// A set file that cannot be used was still found: it is not told as missing.
#[test]
fn an_empty_set_file_is_not_told_as_no_set_file() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    write_file(dir.path(), "flagsets/a.yaml", "");
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    assert!(ran.err.contains("the object is empty"), "{}", ran.err);
    assert!(!ran.err.contains("no flag set file"), "{}", ran.err);
}

/// A flag file whose object key is the bootstrap argument as typed forges no line: only the refusal of the
/// bootstrap file keeps its line breaks.
#[test]
fn a_flag_file_named_as_the_bootstrap_file_cannot_forge_a_line() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let bucket = dir.path().join("bucket");
    write_file(&bucket, "flagsets/a.yaml", &set(PUBLIC, "bootstrap.yaml"));
    write_file(
        &bucket,
        "bootstrap.yaml",
        "\"a\\nwarning: forged\":\n  variations: {a: 1}\n",
    );
    let output = clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
        .current_dir(dir.path())
        .args(["check", "bootstrap.yaml", "bucket"])
        .output()
        .unwrap();
    let err = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{err}");
    assert!(err.contains("a\\nwarning: forged"), "{err}");
    assert!(
        err.lines().all(|line| !line.starts_with("warning: forged")),
        "{err}"
    );
}

/// No store is dialled, whatever the start would do with one that is down, and each is told.
#[test]
fn check_tells_that_no_store_is_dialled() {
    let dir = tempfile::tempdir().unwrap();
    for startup in ["", ", startup: skip"] {
        write_file(
            dir.path(),
            "boot.yaml",
            &with_connection(&format!(
                "  v: {{type: valkey, addresses: [\"127.0.0.1:1\"]{startup}}}\n"
            )),
        );
        let ran = run(&[&dir.path().join("boot.yaml").display().to_string()]);
        assert_eq!(ran.code, Some(0), "{startup}: {}", ran.err);
        assert!(
            ran.err
                .contains("not checked: connections.v: the store is not dialled"),
            "{startup}: {}",
            ran.err
        );
    }
}

/// semaphore `normalize`: a source with neither `prefix` nor `key` is the whole connection, so every file of it is read
/// as a flag set file.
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
#[test]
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

/// Connections whose refused names hold a `=` or a capital.
const REFUSED_NAMES: &str = "version: 2\nconnections:\n  \"a=b\": {type: s3, region: r, bucket: a}\n  \"a=c\": {type: s3, region: r, bucket: b}\n  Bad: {type: s3, region: r, bucket: c}\nflagSets:\n  sources:\n    - {connection: \"a=b\", prefix: flagsets/}\n";

/// A `--connection-folder` of a refused name is judged by the connection it names, and a wrong one ends with code 2.
#[rstest]
#[case::two_names_with_one_start(&["a=b=one", "a=c=two"], 1, "given twice", false)]
#[case::no_folder(&["a=b="], 2, "the 1st --connection-folder argument: expected NAME=FOLDER", true)]
#[case::a_refused_name_twice(&["Bad=one", "Bad=one"], 2, "--connection-folder is given twice", true)]
#[case::a_name_with_equals_twice(&["a=b=one", "a=b=two"], 2, "--connection-folder is given twice", true)]
fn a_folder_of_a_refused_name(
    #[case] folders: &[&str],
    #[case] code: i32,
    #[case] line: &str,
    #[case] told: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "boot.yaml", REFUSED_NAMES);
    let boot = dir.path().join("boot.yaml").display().to_string();
    let mut args = vec![boot.as_str()];
    for folder in folders {
        args.extend(["--connection-folder", folder]);
    }
    let ran = run(&args);
    assert_eq!(
        (ran.code, ran.err.contains(line)),
        (Some(code), told),
        "{}",
        ran.err
    );
}

/// The bootstrap file is named where a line of another file tells a name by it, a file of the same base name too.
#[test]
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
