//! `run_refreshable`: a pass, then a wait, until the stop.

use std::collections::BTreeMap;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

use rstest::rstest;
use semaffore_core::{Registry, SetSource, Source, Spread, Status};
use semaffore_loader::{Loader, LoaderConfig, PollSettings, Polling};
use semaffore_testhelpers::{ManualWaiter, ScriptedSource, test_timeout};

/// A loader of the place `sets/` of the connection `c`.
fn loader(files: Arc<dyn Source>) -> Loader {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), files)]),
        Arc::new(Registry::default()),
        Arc::new(Status::new()),
    )
}

/// The first pass runs at once; each tick of the waiter lets one more run.
#[rstest]
#[case::no_tick(0, 1)]
#[case::one_tick(1, 2)]
#[case::three_ticks(3, 4)]
#[tokio::test]
async fn run_refreshable(#[case] ticks: u64, #[case] want: u64) {
    let files = Arc::new(ScriptedSource::default());
    let waiter = Arc::new(ManualWaiter::new());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let polling = Polling {
        loader: loader(Arc::<ScriptedSource>::clone(&files)),
        settings: PollSettings::default(),
        waiter: Arc::<ManualWaiter>::clone(&waiter),
        spread: Spread::new(1),
        stop: stopped,
    };
    let task = tokio::spawn(semaffore_loader::run_refreshable(polling, None));
    for passes in 1..=ticks.saturating_add(1) {
        if passes > 1 {
            waiter.tick();
        }
        assert!(files.listed(1).await, "pass {passes}");
    }
    stop.cancel();
    tokio::time::timeout(test_timeout(), task)
        .await
        .expect("the stop ends the passes")
        .unwrap();
    assert_eq!(files.lists(), want);
}
