//! `Reloader`: what it has told already when it is made.

use std::sync::Arc;

use rstest::rstest;
use semaffore::app::WallClock;
use semaffore::reload::{ReloadFile, ReloadTarget, Reloader};
use semaffore_config::{Bootstrap, Overrides};
use semaffore_core::{Registry, ReloadedPlaces, Status};
use semaffore_testhelpers::{capture_logs, test_timeout};
use tokio::sync::watch;

const BOOTSTRAP: &str = "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";
const IGNORED: &str = "notifiers: {a: {kind: slack}}\n";

/// The start has logged the ignored keys of the file it runs: a reload tells them only when they are others.
#[rstest]
#[case::the_keys_the_start_told_are_not_told_again(IGNORED, 0)]
#[case::a_key_the_start_did_not_have_is_told("", 1)]
#[tokio::test]
async fn reloader_new(#[case] at_the_start: &str, #[case] want: usize) {
    let log = capture_logs();
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(&config, format!("{BOOTSTRAP}{IGNORED}")).unwrap();
    let started = format!("{BOOTSTRAP}{at_the_start}");
    let running = Bootstrap::from_yaml_with(&started, &Overrides::default()).unwrap();
    let (sources, _places) = watch::channel(ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: None,
    });
    let mut reloader = Reloader::new(
        ReloadFile {
            config: Arc::from(config.as_path()),
            overrides: Arc::new(Overrides::default()),
            running: Arc::new(running),
            var: Arc::new(|_: &str| None),
        },
        ReloadTarget {
            sources,
            registry: Arc::new(Registry::default()),
            status: Arc::new(Status::new()),
            clock: Arc::new(WallClock),
        },
    );
    tokio::time::timeout(test_timeout(), reloader.reload())
        .await
        .unwrap();
    assert_eq!(
        log.lines_with("bootstrap keys not supported"),
        want,
        "{}",
        log.text()
    );
}
