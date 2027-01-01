//! `StateDir`: one table for each public method, then the scenarios. Whatever the directory holds, a restore returns
//! and never panics, and what was saved reads back as it was.

#![cfg(test)]

use std::os::unix::fs::{PermissionsExt as _, symlink};

use rstest::rstest;
use semaffore_testhelpers::{Bomb, FixedClock, make_fifo, make_socket};
use std::path::Path;
use std::sync::Arc;

use aws_lc_rs::digest;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use proptest::prelude::{Just, Strategy, any, prop, prop_oneof};
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use semaffore_core::{Clock, ObjectRecord, SetRecord, SnapshotCache, hex, set_id};
use semaffore_file::StateDir;

fn state_dir(dir: impl Into<std::path::PathBuf>) -> StateDir {
    StateDir::new(dir, Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)))
}

/// A `snapshot.json` whose digest holds for `document`, so the document decoder is reached.
fn sealed(document: &[u8]) -> Vec<u8> {
    let mut hash = digest::Context::new(&digest::SHA256);
    for part in [&b"\"e\""[..], document, b"stale"] {
        hash.update(format!("{}:", part.len()).as_bytes());
        hash.update(part);
    }
    let digest = hex(hash.finish().as_ref());
    serde_json::json!({
        "etag": "\"e\"",
        "digest": digest,
        "objects": [],
        "snapshot": STANDARD.encode(document),
        "version": 3,
    })
    .to_string()
    .into_bytes()
}

/// Bytes of a `snapshot.json`: anything, or a sealed envelope around anything or around a document with a header.
fn saved_file() -> impl Strategy<Value = Vec<u8>> {
    let bytes = || prop::collection::vec(any::<u8>(), 0..512);
    let header =
        r#"{"apiVersion":"semaphore/v1","channel":"computed","kind":"Manifest","generation":"#;
    prop_oneof![
        bytes(),
        bytes().prop_map(|document| sealed(&document)),
        (Just(header), any::<u64>(), "\\PC{0,200}").prop_map(|(header, generation, rest)| {
            sealed(format!("{header}{generation},{rest}").as_bytes())
        }),
    ]
}

/// Makes something at the path; false when the machine can not.
struct Make(fn(&Path) -> bool);

/// `work` on a runtime of its own, bounded. A call that hangs in a blocking thread is left behind, not waited for.
fn bounded<T>(name: &str, work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let done = runtime.block_on(async {
        tokio::time::timeout(semaffore_testhelpers::test_timeout(), work).await
    });
    runtime.shutdown_background();
    assert!(done.is_ok(), "{name}: it waited past the bound");
    done.unwrap()
}

fn sized_record(key: String, body: usize) -> Arc<SetRecord> {
    Arc::new(SetRecord {
        name: "a".to_owned(),
        connection: "c".to_owned(),
        id: "s-000000000000".to_owned(),
        api_keys: Vec::new(),
        objects: vec![ObjectRecord {
            segments: false,
            connection: "c".to_owned(),
            key,
            body: vec![b'a'; body].into(),
            modified: None,
        }],
        modified: None,
        definition: None,
        source: None,
    })
}

/// One byte over the bound of 16 MiB.
const OVER: usize = (16 << 20) + 1;

/// The part of `snapshot.json` that the row reads.
#[derive(serde::Deserialize)]
struct Envelope {
    snapshot: String,
}

/// A saved generation is dated by the clock `new` was given.
#[rstest]
#[case::a_saved_generation_is_dated_by_the_clock_it_was_given("2001-02-03T04:05:06Z")]
#[case::the_epoch("1970-01-01T00:00:00Z")]
#[tokio::test]
async fn new(#[case] at: &str) {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(FixedClock(at.parse().unwrap()));
    let mut state = StateDir::new(dir.path().join("cache"), clock);
    let set = record("s", &[], &[]);
    assert!(state.save(&[set]).await);
    let saved = std::fs::read(dir.path().join("cache/snapshot.json")).unwrap();
    let envelope: Envelope = serde_json::from_slice(&saved).unwrap();
    let document = String::from_utf8(STANDARD.decode(envelope.snapshot).unwrap()).unwrap();
    let told = format!("\"createdAt\":\"{at}\"");
    assert!(document.contains(&told), "{document}");
}

/// A clock that throws a [`Bomb`].
struct Throws;

impl Clock for Throws {
    fn now(&self) -> jiff::Timestamp {
        std::panic::resume_unwind(Box::new(Bomb))
    }
}

/// The payload of a seal that panicked is dropped where its panicking `Drop` is caught.
#[rstest]
#[tokio::test]
async fn a_save_whose_clock_throws_a_bomb_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = StateDir::new(dir.path().join("cache"), Arc::new(Throws));
    assert!(!state.save(&[record("s", &[], &[])]).await);
}

/// Makes something at the cache path itself; `want` is what `refused` says after a save.
#[rstest]
#[case::nothing_there(Make(|_| true), false)]
#[case::a_directory(Make(|path| std::fs::create_dir(path).is_ok()), false)]
#[case::a_file(Make(|path| std::fs::write(path, "x").is_ok()), true)]
#[case::a_link(Make(|path| symlink(".", path).is_ok()), true)]
#[case::a_directory_that_all_may_write(Make(|path| {
        let all = std::fs::Permissions::from_mode(0o777);
        std::fs::create_dir(path).is_ok() && std::fs::set_permissions(path, all).is_ok()
    }),
    true
)]
#[tokio::test]
async fn refused(#[case] Make(make): Make, #[case] want: bool) {
    let base = tempfile::tempdir().unwrap();
    let cache = base.path().join("cache");
    assert!(make(&cache), "made");
    let mut state = state_dir(&cache);
    assert!(!state.refused(), "before the first use");
    let saved = state.save(&[]).await;
    assert_eq!((saved, state.refused()), (!want, want));
}

/// A copy that could not be restored does not replace the saved one.
#[rstest]
#[case::within_the_bounds(1, 1, false)]
#[case::the_snapshot_is_over_its_bound(OVER, 1, true)]
#[case::an_object_is_over_its_bound(1, OVER, true)]
#[tokio::test]
async fn over_limit(#[case] key: usize, #[case] body: usize, #[case] want: bool) {
    let base = tempfile::tempdir().unwrap();
    let cache = base.path().join("cache");
    let mut state = state_dir(&cache);
    assert!(state.save(&[]).await, "the first save");
    let before = std::fs::read(cache.join("snapshot.json")).unwrap();
    let large = sized_record("k".repeat(key), body);
    let saved = state.save(&[large]).await;
    let after = std::fs::read(cache.join("snapshot.json")).unwrap();
    let got = (saved, state.over_limit(), after == before);
    assert_eq!(got, (!want, want, want));
}

/// A temporary file that a crash left is removed by the next save, and a file of another name stays.
#[rstest]
#[case::letters_and_digits(".tmp-AbCdEfGh01234567", false)]
#[case::of_an_earlier_build(".tmp-aaaaaaaaaaaaaaaa", false)]
#[case::too_short(".tmp-AbCdEf", true)]
#[case::not_ours(".tmp-AbCdEfGh0123456_", true)]
#[tokio::test]
async fn a_left_temporary_file(#[case] name: &str, #[case] want: bool) {
    let base = tempfile::tempdir().unwrap();
    let cache = base.path().join("cache");
    let mut state = state_dir(&cache);
    assert!(state.save(&[]).await, "the first save");
    let left = [cache.join(name), cache.join("objects").join(name)];
    for path in &left {
        std::fs::write(path, "x").unwrap();
    }
    assert!(state.save(&[]).await, "the second save");
    assert_eq!(left.map(|path| path.exists()), [want, want]);
}

/// A file that is named again is restored where it stands: a later flag file wins on a flag key and the first segments file keeps a segment name
#[rstest]
#[case::a_flag_file(false, &["a.yaml", "b.yaml", "a.yaml"], &["b.yaml", "a.yaml"])]
#[case::a_segments_file(
    true,
    &["f.yaml", "a.yaml", "b.yaml", "a.yaml"],
    &["f.yaml", "a.yaml", "b.yaml"]
)]
#[tokio::test]
async fn restore(#[case] segments: bool, #[case] saved: &[&str], #[case] want: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let set = Arc::new(SetRecord {
        name: "s".to_owned(),
        connection: "c".to_owned(),
        id: set_id(Some(("c", "sets/s.yaml"))),
        api_keys: Vec::new(),
        objects: saved
            .iter()
            .map(|key| ObjectRecord {
                // a flag set is saved only with a flag file
                segments: segments && *key != "f.yaml",
                connection: "c".to_owned(),
                key: (*key).to_owned(),
                body: Arc::from(key.as_bytes()),
                modified: None,
            })
            .collect(),
        modified: None,
        definition: None,
        source: None,
    });
    let mut writer = state_dir(dir.path().join("cache"));
    assert!(writer.save(&[set]).await);
    drop(writer);
    let restored = state_dir(dir.path().join("cache")).restore().await;
    let keys: Vec<&str> = restored
        .iter()
        .flat_map(|set| &set.objects)
        .map(|object| object.key.as_str())
        .collect();
    assert_eq!(keys, want);
}

fn directory(path: &Path) -> bool {
    std::fs::create_dir(path).is_ok()
}

fn full_directory(path: &Path) -> bool {
    std::fs::create_dir(path).is_ok() && std::fs::write(path.join("x"), "").is_ok()
}

/// A cache path that is not what it should be never holds a save. Each row replaces the path `at` of a saved cache directory.
#[rstest]
#[case::a_fifo_at_lock_holds_the_lock("LOCK", Make(make_fifo), true)]
#[case::a_directory_at_lock("LOCK", Make(directory), false)]
#[case::a_socket_at_lock("LOCK", Make(make_socket), false)]
#[case::a_fifo_at_version("VERSION", Make(make_fifo), false)]
#[case::a_directory_at_version("VERSION", Make(directory), false)]
#[case::a_fifo_at_snapshot_json_is_replaced("snapshot.json", Make(make_fifo), true)]
#[case::an_empty_directory_at_snapshot_json_is_removed("snapshot.json", Make(directory), true)]
#[case::a_full_directory_at_snapshot_json_stays("snapshot.json", Make(full_directory), false)]
#[case::a_fifo_at_objects("objects", Make(make_fifo), false)]
fn save(#[case] at: &str, #[case] Make(make): Make, #[case] saved: bool) {
    let base = tempfile::tempdir().unwrap();
    let cache = base.path().join("cache");
    let mut first = state_dir(&cache);
    assert!(bounded("first", first.save(&[])), "first");
    drop(first);
    let path = cache.join(at);
    if path.is_dir() {
        std::fs::remove_dir_all(&path).unwrap();
    } else {
        std::fs::remove_file(&path).unwrap();
    }
    if !make(&path) {
        return;
    }
    let mut state = state_dir(&cache);
    let got = bounded("save", async {
        let _ = state.restore().await;
        state.save(&[]).await
    });
    assert_eq!(got, saved);
}

#[rstest]
#[tokio::test]
async fn a_link_planted_at_objects_is_neither_written_nor_cleared() {
    let base = tempfile::tempdir().unwrap();
    let cache = base.path().join("cache");
    let outside = base.path().join("outside");
    std::fs::create_dir(&outside).unwrap();
    // the name of an object that no snapshot names: a save removes such a file from its own directory
    let other = "0".repeat(64);
    std::fs::write(outside.join(&other), "theirs").unwrap();
    let mut state = state_dir(&cache);
    assert!(state.save(&[]).await, "the first save");
    std::fs::remove_dir(cache.join("objects")).unwrap();
    symlink(&outside, cache.join("objects")).unwrap();
    assert!(!state.save(&[]).await, "the save through the link");
    let left: Vec<String> = std::fs::read_dir(&outside)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(left, [other]);
}

/// Semaphore `statedir` over `os.Root`: the directory that was locked is the one that is written and cleared, also
/// when a link to another cache directory takes its path.
#[rstest]
#[tokio::test]
async fn a_link_that_takes_the_place_of_the_held_directory_is_not_followed() {
    let base = tempfile::tempdir().unwrap();
    let (cache, moved, theirs) = (
        base.path().join("cache"),
        base.path().join("moved"),
        base.path().join("theirs"),
    );
    // another cache directory, with an object that its snapshot does not name
    let other = "0".repeat(64);
    assert!(state_dir(&theirs).save(&[]).await, "their save");
    std::fs::write(theirs.join("objects").join(&other), "theirs").unwrap();
    let mut state = state_dir(&cache);
    assert!(state.save(&[]).await, "the first save");
    std::fs::rename(&cache, &moved).unwrap();
    symlink(&theirs, &cache).unwrap();
    std::fs::remove_file(moved.join("snapshot.json")).unwrap();
    assert!(state.save(&[]).await, "the save after the swap");
    let got = (
        theirs.join("objects").join(&other).exists(),
        moved.join("snapshot.json").exists(),
    );
    assert_eq!(got, (true, true), "theirs is left, ours is written");
}

#[rstest]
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

#[rstest]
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
#[rstest]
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
#[rstest]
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
#[rstest]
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
