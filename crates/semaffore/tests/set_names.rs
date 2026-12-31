//! The name rule of a flag set (semaphore `flagspec.ValidName`): a file whose name breaks it is not served, so no set
//! can take the name of the merged public flag set.

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;

use from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore_core::{Loader, Registry, Status};

#[rstest]
#[case::the_reserved_name("a.yaml", "name: \"@public\"\nflags:\n  - key: f.yaml\n", false)]
#[case::an_upper_case_name(
    "a.yaml",
    "name: Alpha\npublic: true\nflags:\n  - key: f.yaml\n",
    false
)]
#[case::a_file_name_that_breaks_the_rule("Bad_Name.yaml", "flags:\n  - key: f.yaml\n", false)]
#[case::a_good_name_in_the_file(
    "a.yaml",
    "name: alpha-1\npublic: true\nflags:\n  - key: f.yaml\n",
    true
)]
#[case::a_good_file_name("alpha.yaml", "public: true\nflags:\n  - key: f.yaml\n", true)]
#[tokio::test]
async fn a_flag_set_file_with_a_bad_name_is_not_served(
    #[case] file: &str,
    #[case] text: &str,
    #[case] want_served: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sets")).unwrap();
    std::fs::write(dir.path().join("sets").join(file), text).unwrap();
    std::fs::write(
        dir.path().join("f.yaml"),
        "f:\n  variations: {a: 1, b: 0}\n  defaultRule: {name: d, variation: a}\n",
    )
    .unwrap();
    let port = semaffore_testhelpers::free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  one: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: sets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
        dir.path().display()
    );
    let parts = from_bootstrap(&semaffore_testhelpers::bootstrap(&yaml).unwrap(), &|_| None)
        .await
        .unwrap();
    let registry = Arc::new(Registry::default());
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::new(Status::new()),
    ));
    loader.pass().await;
    let served = registry.load().sets().count() > 0;
    assert_eq!(served, want_served);
}
