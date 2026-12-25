//! A `prefix:` names a folder, wherever it is written (semaphore `normalize` and `resolvePrefix`): `team` reads nothing
//! of `team-secret/`, which may be the folder of another flag set.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::path::Path;
use std::sync::Arc;

use from_bootstrap::from_bootstrap;
use semaffore_core::loader::Loader;
use semaffore_core::state::{Registry, Status};

fn flag(key: &str) -> String {
    format!("{key}:\n  variations: {{a: 1, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n")
}

fn write(root: &Path, key: &str, text: &str) {
    let path = root.join(key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// The served flag sets with their flag keys after one pass, and how many files are told as not usable.
async fn served(root: &Path, rest: &str) -> (Vec<(String, Vec<String>)>, usize) {
    let port = semaffore_testhelpers::free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: {}}}\n{rest}server:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
        root.display()
    );
    let parts = from_bootstrap(&semaffore_testhelpers::bootstrap(&yaml).unwrap(), &|_| None)
        .await
        .unwrap();
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    semaffore_testhelpers::Steps::new(loader).pass().await;
    let snapshot = registry.load();
    let info = semaffore_http::config_info::config_info(&status, &snapshot, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let invalid = info["flagSources"]["invalidCount"].as_u64().unwrap_or(0);
    let mut sets: Vec<(String, Vec<String>)> = snapshot
        .sets()
        .map(|set| (set.name.clone(), set.flags.keys().cloned().collect()))
        .collect();
    sets.sort();
    (sets, usize::try_from(invalid).unwrap())
}

fn set(name: &str, flags: &[&str]) -> (String, Vec<String>) {
    (
        name.to_owned(),
        flags.iter().map(|f| (*f).to_owned()).collect(),
    )
}

#[tokio::test]
async fn the_prefix_of_a_flag_set_source_is_a_folder() {
    let dir = tempfile::tempdir().unwrap();
    for folder in ["team", "team-secret"] {
        let name = folder.replace('-', "");
        write(
            dir.path(),
            &format!("{folder}/{name}.yaml"),
            "public: true\nflags:\n  - key: f.yaml\n",
        );
    }
    write(dir.path(), "f.yaml", &flag("f"));
    for prefix in ["team", "team/"] {
        let sources = format!("flagSets:\n  sources:\n    - {{connection: c, prefix: {prefix}}}\n");
        let (sets, _) = served(dir.path(), &sources).await;
        assert_eq!(sets, [set("team", &["f"])], "{prefix}");
    }
    // semaphore `normalize`: both spellings are one source
    let both = "flagSets:\n  sources:\n    - {connection: c, prefix: team}\n    - {connection: c, prefix: team/}\n";
    let (sets, invalid) = served(dir.path(), both).await;
    assert_eq!((sets, invalid), (vec![set("team", &["f"])], 0), "both");
}

/// A folder of the flag set and a sibling whose name starts with it, with flag files and a segments file that does not
/// parse.
fn folders() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "team/own.yaml", &flag("own"));
    write(dir.path(), "team-secret/other.yaml", &flag("other"));
    write(
        dir.path(),
        "seg/own.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n",
    );
    write(dir.path(), "seg-secret/other.yaml", "not: [segments");
    dir
}

#[tokio::test]
async fn the_prefix_entries_of_a_flag_set_file_are_folders() {
    let dir = folders();
    write(
        dir.path(),
        "sets/x.yaml",
        "public: true\nflags:\n  - prefix: team\nsegments:\n  - prefix: seg\n",
    );
    let (sets, invalid) = served(
        dir.path(),
        "flagSets:\n  sources:\n    - {connection: c, prefix: sets}\n",
    )
    .await;
    assert_eq!((sets, invalid), (vec![set("x", &["own"])], 0));
}

#[tokio::test]
async fn the_prefix_entries_of_the_flags_block_are_folders() {
    let dir = folders();
    let block = "flags:\n  sources:\n    - {connection: c, prefix: team}\n  segments:\n    - {connection: c, prefix: seg}\n";
    let (sets, invalid) = served(dir.path(), block).await;
    assert_eq!((sets, invalid), (vec![set("default", &["own"])], 0));
}
