//! The decoder of the saved state: whatever the directory holds, a restore returns and never panics, and what was
//! saved reads back as it was.

#![cfg(test)]

use std::path::Path;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use proptest::prelude::{Just, Strategy, any, prop, prop_oneof};
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use semaffore_core::{Clock, ObjectRecord, SetRecord, SnapshotCache, hex, set_id};
use semaffore_file::StateDir;
use sha2::{Digest as _, Sha256};

/// A clock that stands still.
struct At(jiff::Timestamp);

impl Clock for At {
    fn now(&self) -> jiff::Timestamp {
        self.0
    }
}

fn state_dir(dir: &Path) -> StateDir {
    StateDir::new(dir, Arc::new(At(jiff::Timestamp::UNIX_EPOCH)))
}

/// A `snapshot.json` whose digest holds for `document`, so the document decoder is reached.
fn sealed(document: &[u8]) -> Vec<u8> {
    let mut hash = Sha256::new();
    for part in [&b"\"e\""[..], document, b"stale"] {
        hash.update(format!("{}:", part.len()));
        hash.update(part);
    }
    let digest = hex(&hash.finalize());
    serde_json::json!({
        "etag": "\"e\"",
        "digest": digest,
        "objects": [],
        "snapshot": STANDARD.encode(document),
        "version": 2,
    })
    .to_string()
    .into_bytes()
}

/// Bytes of a `snapshot.json`: anything, or a sealed envelope around anything or around a document with a header.
fn saved_file() -> impl Strategy<Value = Vec<u8>> {
    let bytes = || prop::collection::vec(any::<u8>(), 0..512);
    let header = "apiVersion: semaphore/v1\nchannel: computed\nkind: Manifest\ngeneration: ";
    prop_oneof![
        bytes(),
        bytes().prop_map(|document| sealed(&document)),
        (Just(header), any::<u64>(), "\\PC{0,200}").prop_map(|(header, generation, rest)| {
            sealed(format!("{header}{generation}\n{rest}").as_bytes())
        }),
    ]
}

#[test]
fn a_restore_of_any_bytes_returns() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    assert!(runtime.block_on(state_dir(&cache).save(&[])));
    TestRunner::new(Config::with_cases(256))
        .run(&saved_file(), |bytes| {
            std::fs::write(cache.join("snapshot.json"), bytes)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let restored = runtime.block_on(state_dir(&cache).restore());
            proptest::prop_assert!(restored.is_empty());
            Ok(())
        })
        .unwrap();
}

/// A flag set with the flag files `flags` and the segments files `segments`.
fn record(name: &str, flags: &[Vec<u8>], segments: &[Vec<u8>]) -> Arc<SetRecord> {
    let object = |segments: bool, (at, body): (usize, &Vec<u8>)| ObjectRecord {
        segments,
        connection: "c".to_owned(),
        key: format!("{name}/{segments}-{at}.yaml"),
        body: Arc::from(body.as_slice()),
        modified: None,
    };
    // any record may hold one; it is to read back
    let definition = (!segments.is_empty()).then(|| format!("{name}-definition"));
    let flags = flags.iter().enumerate().map(|o| object(false, o));
    let segments = segments.iter().enumerate().map(|o| object(true, o));
    let file = format!("sets/{name}.yaml");
    Arc::new(SetRecord {
        name: name.to_owned(),
        connection: "c".to_owned(),
        id: set_id(Some(("c", &file))),
        api_keys: Vec::new(),
        objects: flags.chain(segments).collect(),
        modified: None,
        definition,
        source: Some("sets/".to_owned()),
    })
}

#[test]
fn what_was_saved_reads_back_equal() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let files = |least| prop::collection::vec(prop::collection::vec(any::<u8>(), 1..64), least..4);
    let sets = prop::collection::btree_map("[a-z]{1,8}", (files(1), files(0)), 0..4);
    TestRunner::new(Config::with_cases(32))
        .run(&sets, |sets| {
            let dir = tempfile::tempdir().map_err(|e| TestCaseError::fail(e.to_string()))?;
            let mut saved: Vec<Arc<SetRecord>> = sets
                .iter()
                .map(|(name, (flags, segments))| record(name, flags, segments))
                .collect();
            let cache = dir.path().join("cache");
            proptest::prop_assert!(runtime.block_on(state_dir(&cache).save(&saved)));
            let mut restored = runtime.block_on(state_dir(&cache).restore());
            saved.sort_by(|a, b| a.id.cmp(&b.id));
            restored.sort_by(|a, b| a.id.cmp(&b.id));
            proptest::prop_assert_eq!(restored, saved);
            Ok(())
        })
        .unwrap();
}

/// A save that keeps failing for one reason is logged when it starts, and the recovery once (semaphore `statedir`).
#[tokio::test]
async fn a_failing_save_is_logged_when_it_changes() {
    let log = semaffore_testhelpers::capture_logs();
    let dir = tempfile::tempdir().unwrap();
    let mut copy = state_dir(dir.path());
    let sets = [record("s", &[b"f".to_vec()], &[])];
    assert!(copy.save(&sets).await);
    let lines = |what: &str| log.text().lines().filter(|l| l.contains(what)).count();
    let changed = [record("s", &[b"g".to_vec()], &[])];
    // a file where the objects belong: no save can work
    std::fs::remove_dir_all(dir.path().join("objects")).unwrap();
    std::fs::write(dir.path().join("objects"), b"").unwrap();
    for _ in 0..3 {
        assert!(!copy.save(&changed).await);
    }
    assert_eq!(lines("cache directory: save failed"), 1, "{}", log.text());
    assert_eq!(lines("cache directory: saved again"), 0);
    std::fs::remove_file(dir.path().join("objects")).unwrap();
    std::fs::create_dir(dir.path().join("objects")).unwrap();
    for _ in 0..2 {
        assert!(copy.save(&changed).await);
    }
    assert_eq!(lines("cache directory: saved again"), 1, "{}", log.text());
}

/// While saves keep failing the directory does not grow: what a failed save wrote goes with it.
#[tokio::test]
async fn a_failed_save_leaves_no_object_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut copy = state_dir(dir.path());
    assert!(copy.save(&[record("s", &[b"f".to_vec()], &[])]).await);
    let objects = || {
        let entries = std::fs::read_dir(dir.path().join("objects")).unwrap();
        let mut names: Vec<_> = entries.map(|entry| entry.unwrap().file_name()).collect();
        names.sort();
        names
    };
    let saved = objects();
    // a directory that is not empty where the snapshot belongs: the objects are written, the snapshot is not
    let snapshot = dir.path().join("snapshot.json");
    std::fs::remove_file(&snapshot).unwrap();
    std::fs::create_dir_all(snapshot.join("kept")).unwrap();
    for body in [b"g", b"h", b"i"] {
        assert!(!copy.save(&[record("s", &[body.to_vec()], &[])]).await);
        assert_eq!(objects(), saved);
    }
}

/// A file size limit of the process is a failure of the file system, which may end: it is not taken for content over
/// a bound, which is not tried again. The limit is set on a child, this same test run through a shell.
#[test]
fn a_write_the_file_system_refuses_as_too_large_is_tried_again() {
    const CHILD: &str = "SEMAFFORE_TEST_FILE_LIMIT_DIR";
    if let Some(dir) = std::env::var_os(CHILD) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut cache = state_dir(Path::new(&dir));
        let sets = [record("a", &[vec![b'x'; 8192]], &[])];
        assert!(!runtime.block_on(cache.save(&sets)), "the limit refuses");
        assert!(!cache.over_limit());
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    // its output goes to pipes: the limit would cut a log file; a coverage profile it cannot write goes nowhere
    let child = std::process::Command::new("sh")
        .args(["-c", "trap '' XFSZ; ulimit -f 1; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_write_the_file_system_refuses_as_too_large_is_tried_again",
        ])
        .env(CHILD, dir.path())
        .env("LLVM_PROFILE_FILE", "/dev/null")
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "{}",
        String::from_utf8_lossy(&child.stdout)
    );
}
