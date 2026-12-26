//! A flag set that names a file twice, over a save and a restore of the cache directory.

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use semaffore_core::{Clock, ObjectRecord, SetRecord, SnapshotCache, set_id};
use semaffore_file::StateDir;

/// A clock that stands still.
struct At(jiff::Timestamp);

impl Clock for At {
    fn now(&self) -> jiff::Timestamp {
        self.0
    }
}

fn state_dir(dir: impl Into<std::path::PathBuf>) -> StateDir {
    StateDir::new(dir, Arc::new(At(jiff::Timestamp::UNIX_EPOCH)))
}

// a later flag file wins on a flag key and the first segments file keeps a segment name
#[tokio::test]
async fn a_file_that_is_named_again_is_restored_where_it_stands() {
    struct Case {
        name: &'static str,
        segments: bool,
        saved: &'static [&'static str],
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "a flag file",
            segments: false,
            saved: &["a.yaml", "b.yaml", "a.yaml"],
            want: &["b.yaml", "a.yaml"],
        },
        Case {
            name: "a segments file",
            segments: true,
            saved: &["f.yaml", "a.yaml", "b.yaml", "a.yaml"],
            want: &["f.yaml", "a.yaml", "b.yaml"],
        },
    ];
    for case in cases {
        let dir = tempfile::tempdir().unwrap();
        let set = Arc::new(SetRecord {
            name: "s".to_owned(),
            connection: "c".to_owned(),
            id: set_id(Some(("c", "sets/s.yaml"))),
            api_keys: Vec::new(),
            objects: case
                .saved
                .iter()
                .map(|key| ObjectRecord {
                    // a flag set is saved only with a flag file
                    segments: case.segments && *key != "f.yaml",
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
        assert!(writer.save(&[set]).await, "{}", case.name);
        drop(writer);
        let restored = state_dir(dir.path().join("cache")).restore().await;
        let keys: Vec<&str> = restored
            .iter()
            .flat_map(|set| &set.objects)
            .map(|object| object.key.as_str())
            .collect();
        assert_eq!(keys, case.want, "{}", case.name);
    }
}

/// The part of `snapshot.json` that the row reads.
#[derive(serde::Deserialize)]
struct Envelope {
    snapshot: String,
}

#[tokio::test]
async fn a_saved_generation_is_dated_by_the_clock_it_was_given() {
    let dir = tempfile::tempdir().unwrap();
    let at = "2001-02-03T04:05:06Z".parse().unwrap();
    let mut state = StateDir::new(dir.path().join("cache"), Arc::new(At(at)));
    let set = Arc::new(SetRecord {
        name: "s".to_owned(),
        connection: "c".to_owned(),
        id: set_id(Some(("c", "sets/s.yaml"))),
        api_keys: Vec::new(),
        objects: Vec::new(),
        modified: None,
        definition: None,
        source: None,
    });
    assert!(state.save(&[set]).await);
    let saved = std::fs::read(dir.path().join("cache/snapshot.json")).unwrap();
    let envelope: Envelope = serde_json::from_slice(&saved).unwrap();
    let document = String::from_utf8(BASE64.decode(envelope.snapshot).unwrap()).unwrap();
    assert!(
        document.contains("createdAt: 2001-02-03T04:05:06Z"),
        "{document}"
    );
}
