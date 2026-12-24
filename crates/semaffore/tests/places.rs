//! A pass of one place (semaphore `polling.Source.RefreshFiles`): the flag sets of the other places are not read.

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;

use from_bootstrap::from_bootstrap;
use semaffore_core::loader::Loader;
use semaffore_core::state::{Registry, Status};

// a flag key for each place: public sets may not share one
fn flag(key: &str, value: u32) -> String {
    format!(
        "{key}:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n"
    )
}

#[tokio::test]
async fn a_pass_of_one_place_reads_only_that_place() {
    let dir = tempfile::tempdir().unwrap();
    for place in ["a", "b"] {
        let root = dir.path().join(place);
        std::fs::create_dir_all(root.join("sets")).unwrap();
        std::fs::write(
            root.join("sets").join(format!("{place}.yaml")),
            format!("name: {place}\npublic: true\nflags:\n  - key: f.yaml\n"),
        )
        .unwrap();
        std::fs::write(root.join("f.yaml"), flag(place, 1)).unwrap();
    }
    let api_port = semaffore_testhelpers::free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  one: {{type: file, path: {a}}}\n  two: {{type: file, path: {b}}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: sets/}}\n    - {{connection: two, prefix: sets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
        a = dir.path().join("a").display(),
        b = dir.path().join("b").display(),
    );
    let parts = from_bootstrap(&semaffore_testhelpers::bootstrap(&yaml).unwrap(), &|_| None)
        .await
        .unwrap();
    let registry = Arc::new(Registry::new());
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::new(Status::new()),
    ));
    assert_eq!(
        loader.loader().places(),
        3,
        "two set sources and the default set"
    );
    loader.pass().await;
    let version = |name: &str| {
        registry
            .load()
            .sets()
            .find(|set| set.name == name)
            .map(|set| set.version.clone())
    };
    let (a_before, b_before) = (version("a"), version("b"));
    assert!(a_before.is_some() && b_before.is_some());
    for place in ["a", "b"] {
        std::fs::write(
            dir.path()
                .join(place)
                .join("sets")
                .join(format!("{place}.yaml")),
            format!("name: {place}\npublic: true\nflags:\n  - key: f.yaml\n# changed\n"),
        )
        .unwrap();
        std::fs::write(dir.path().join(place).join("f.yaml"), flag(place, 22)).unwrap();
    }
    let report = loader.pass_of(0).await.unwrap();
    assert!(version("a").is_some(), "place 0 still serves its set");
    assert_ne!(version("a"), a_before, "place 0 was read");
    assert_eq!(version("b"), b_before, "place 1 was not read");
    assert_eq!(report.failures, 0);
    loader.pass().await;
    assert!(version("b").is_some(), "place 1 still serves its set");
    assert_ne!(
        version("b"),
        b_before,
        "the next pass of every place reads it"
    );
}
