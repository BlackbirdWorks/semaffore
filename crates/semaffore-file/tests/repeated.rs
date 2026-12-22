//! A flag set that names a file twice, over a save and a restore of the cache directory.

use std::sync::Arc;

use semaffore_core::cache::{ObjectRecord, SetRecord, SnapshotCache, set_id};
use semaffore_file::StateDir;

#[tokio::test]
async fn a_file_that_is_named_again_is_restored_where_it_is_named_last() {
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
            want: &["f.yaml", "b.yaml", "a.yaml"],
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
        });
        let mut writer = StateDir::new(dir.path().join("cache"));
        assert!(writer.save(&[set]).await, "{}", case.name);
        drop(writer);
        let restored = StateDir::new(dir.path().join("cache")).restore().await;
        let keys: Vec<&str> = restored
            .iter()
            .flat_map(|set| &set.objects)
            .map(|object| object.key.as_str())
            .collect();
        assert_eq!(keys, case.want, "{}", case.name);
    }
}
