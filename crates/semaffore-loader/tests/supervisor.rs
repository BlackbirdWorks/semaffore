//! The lanes of the flag sources as they run: one task for each place.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, LaneCount, Object, ObjectInfo, Registry, SetSource, Source, SourceError, Spread,
    Status, Waiter,
};
use semaffore_loader::{Loader, LoaderConfig, PollSettings, Schedule};
use semaffore_testhelpers::{wait_until, within_test_timeout};
use tokio::task::JoinHandle;

/// A schedule that never comes due: the lanes make their first pass and wait.
struct Never;

impl Waiter for Never {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

struct Empty;

impl Source for Empty {
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async { Err(SourceError::NotFound) })
    }
}

struct Running {
    count: LaneCount,
    status: Arc<Status>,
    stop: CancellationToken,
    task: JoinHandle<()>,
}

/// `places` flag set sources, run until the stop.
fn run(places: usize) -> Running {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: (0..places)
            .map(|place| SetSource {
                connection: "c".to_owned(),
                prefix: format!("{place}/"),
            })
            .collect(),
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(Empty);
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::new(Registry::default()),
        Arc::clone(&status),
    );
    let schedule = Schedule {
        settings: PollSettings::default(),
        waits: (Arc::new(Never), Arc::new(Never)),
        spread: Spread::new(1),
    };
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let count = LaneCount::default();
    let task = tokio::spawn(semaffore_loader::run_lanes(
        loader,
        schedule,
        stopped,
        None,
        Some(count.clone()),
    ));
    Running {
        count,
        status,
        stop,
        task,
    }
}

impl Running {
    /// Once every place was looked at.
    async fn read(&self) -> bool {
        wait_until(Duration::from_millis(1), async || {
            self.status.flag_sources_read()
        })
        .await
    }

    async fn end(self) -> Result<LaneCount, Box<dyn std::error::Error>> {
        self.stop.cancel();
        within_test_timeout("the lanes", self.task).await??;
        Ok(self.count)
    }
}

#[rstest]
#[case::no_place(0)]
#[case::a_lane_for_each_place(3)]
#[tokio::test]
async fn run_lanes(#[case] places: usize) -> Result<(), Box<dyn std::error::Error>> {
    let running = run(places);
    assert!(running.read().await);
    let count = running.end().await?;
    assert_eq!(count.live(), 0);
    Ok(())
}

#[rstest]
#[case::no_place(0)]
#[case::each_place_while_it_runs(2)]
#[tokio::test]
async fn live(#[case] places: usize) -> Result<(), Box<dyn std::error::Error>> {
    let running = run(places);
    assert!(running.read().await);
    assert_eq!(running.count.live(), places);
    running.end().await?;
    Ok(())
}

#[rstest]
#[case::none(0, 0)]
#[case::one_task_for_each_place(2, 2)]
#[tokio::test]
async fn started(
    #[case] places: usize,
    #[case] want: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let running = run(places);
    assert!(running.read().await);
    assert_eq!(running.end().await?.started(), want);
    Ok(())
}

/// The count goes up while the lanes run and back down when they end.
#[rstest]
#[case::one_place(1)]
#[case::three_places(3)]
#[tokio::test]
async fn live_goes_back_down(#[case] places: usize) -> Result<(), Box<dyn std::error::Error>> {
    let running = run(places);
    let started = wait_until(Duration::from_millis(1), async || {
        running.count.live() == places
    })
    .await;
    assert!(started, "the lanes start");
    let count = running.end().await?;
    assert_eq!(count.live(), 0);
    Ok(())
}
