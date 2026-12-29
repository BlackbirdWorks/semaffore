//! Small files whose aliases name one long text many times: a check ends, with a refusal, and copies the text no more
//! than its bounds allow.

use std::io::Read;
use std::process::{Command, Stdio};
use std::sync::mpsc;

use rstest::rstest;
use semaffore_testhelpers::{clear_environment, test_timeout, write_file};

use super::BOOTSTRAP;

/// A flag set file whose `flags` names one entry, with a long `connection`, again and again.
fn aliased_entries() -> (String, Option<String>) {
    let entry = format!("&e {{connection: \"{}\"}}", "c".repeat(100_000));
    let set = format!("public: true\nflags: [{entry}{}]\n", ", *e".repeat(3_000));
    (BOOTSTRAP.to_owned(), Some(set))
}

/// A flag set file that names one entry with a long `key` again and again, a faulty entry before each.
fn aliased_between_faulty_entries() -> (String, Option<String>) {
    let entry = format!("&e {{key: \"{}\"}}", "k".repeat(900_000));
    let pairs = ", {key: [1]}, *e".repeat(80);
    let set = format!("public: true\nflags: [{entry}{pairs}]\n");
    (BOOTSTRAP.to_owned(), Some(set))
}

/// A `connections` block whose keys are one long name, again and again.
fn aliased_connection_names() -> (String, Option<String>) {
    let head = format!(
        "version: 2\nconnections:\n  ? &k \"{}\"\n",
        "c".repeat(500_000)
    );
    let entry = "{type: file, path: .}\n";
    let again = format!("  *k : {entry}").repeat(60_000);
    let sources = "flagSets:\n  sources:\n    - {connection: files, prefix: sets/}\n";
    (format!("{head}  : {entry}{again}{sources}"), None)
}

#[rstest]
#[case::entries(aliased_entries(), "the document is too deep or too large")]
#[case::between_faulty_entries(
    aliased_between_faulty_entries(),
    "the document is too deep or too large"
)]
#[case::connection_names(aliased_connection_names(), "the key is written twice")]
fn check_ends_with_a_refusal_of_aliased_names(
    #[case] files: (String, Option<String>),
    #[case] refusal: &str,
) {
    let (bootstrap, set) = files;
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", &bootstrap);
    if let Some(set) = set {
        write_file(dir.path(), "flagsets/a.yaml", &set);
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
    clear_environment(&mut command)
        .arg("check")
        .arg(dir.path().join("bootstrap.yaml"))
        .arg(dir.path());
    let mut child = command
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut piped = child.stderr.take().unwrap();
    let (ended, end) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut err = Vec::new();
        ended.send(piped.read_to_end(&mut err).map(|_| err))
    });
    let read = end.recv_timeout(test_timeout());
    if read.is_err() {
        let _ = child.kill();
    }
    let status = child.wait().unwrap();
    let _ = reader.join().unwrap();
    let err = read.unwrap().unwrap();
    let err = String::from_utf8_lossy(&err);
    assert_eq!(
        (status.code(), err.contains(refusal)),
        (Some(1), true),
        "{}",
        err.chars().take(2_000).collect::<String>()
    );
}
