//! The decoder of the saved state: whatever the directory holds, a restore returns and never panics, and what was
//! saved reads back as it was.

#![cfg(test)]

use std::path::Path;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use proptest::prelude::{Just, Strategy, any, prop, prop_oneof};
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use semaffore_core::cache::{Clock, ObjectRecord, SetRecord, SnapshotCache, set_id};
use semaffore_core::text::hex;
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
        "version": 1,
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

// a later flag file wins on a flag key and the first segments file keeps a segment name, so a file listed again is
// saved where the read let it stand
#[test]
fn a_file_listed_again_is_saved_where_it_stands() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let object = |segments: bool, key: &str| ObjectRecord {
        segments,
        connection: "c".to_owned(),
        key: key.to_owned(),
        body: Arc::from(key.as_bytes()),
        modified: None,
    };
    let listed = [
        object(false, "x"),
        object(false, "y"),
        object(false, "x"),
        object(true, "z"),
        object(true, "a"),
        object(true, "z"),
    ];
    let set = Arc::new(SetRecord {
        name: "s".to_owned(),
        connection: "c".to_owned(),
        id: set_id(Some(("c", "sets/s.yaml"))),
        api_keys: Vec::new(),
        objects: listed.to_vec(),
        modified: None,
        definition: None,
    });
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    assert!(runtime.block_on(state_dir(&cache).save(&[set])));
    let restored = runtime.block_on(state_dir(&cache).restore());
    let order: Vec<&str> = restored
        .iter()
        .flat_map(|set| &set.objects)
        .map(|object| object.key.as_str())
        .collect();
    assert_eq!(order, ["y", "x", "z", "a"]);
}
