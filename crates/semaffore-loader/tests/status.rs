//! The rows of the status that a loader and its lanes fill.
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, Object, ObjectInfo, Registry, SetRecord, SetSource, SnapshotCache, Source,
    SourceError, Spread, Status, TimerWaiter, Version,
};
use semaffore_loader::{Gather, LaneKey, Loader, LoaderConfig, PollSettings, Schedule};
use semaffore_testhelpers::{wait_until, within_test_timeout};

/// A cache directory whose restore gives nothing once it is told to.
struct Restore {
    /// Told once the restore runs.
    began: Option<tokio::sync::oneshot::Sender<()>>,
    answer: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl SnapshotCache for Restore {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        let (began, told) = (self.began.take(), self.answer.take());
        Box::pin(async move {
            if let Some(began) = began {
                _ = began.send(());
            }
            if let Some(told) = told {
                _ = told.await;
            }
            Vec::new()
        })
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async { true })
    }
}

/// One flag set over two flag files, the second of which may never be answered. Only a store that answers other reads
/// has a read abandoned.
struct Held {
    hangs: bool,
}

impl Source for Held {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        let found = ["sets/a.yaml", "flags/f.yaml", "flags/g.yaml"]
            .into_iter()
            .filter(|key| key.starts_with(prefix))
            .map(|key| ObjectInfo {
                key: key.to_owned(),
                version: Version::new("1"),
                size: None,
                modified: None,
            })
            .collect();
        Box::pin(async move { Ok(found) })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        if self.hangs && key == "flags/g.yaml" {
            return Box::pin(std::future::pending());
        }
        let body = if key.starts_with("flags/") {
            "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
        } else {
            "public: true\nflags:\n  - {key: flags/f.yaml}\n  - {key: flags/g.yaml}\n"
        };
        let found = Object {
            key: key.to_owned(),
            version: Version::new("1"),
            body: body.into(),
            modified: None,
        };
        Box::pin(async move { Ok(found) })
    }
}

/// The status after one pass with a bound on each read.
async fn passed_over(hangs: bool) -> (Arc<Status>, semaffore_testhelpers::Steps) {
    let status = Arc::new(Status::new());
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(Held { hangs });
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::new(Registry::default()),
        Arc::clone(&status),
    )
    .with_read_bound(Arc::new(TimerWaiter), Duration::from_secs(5))
    .with_start_timeout(Duration::from_secs(60));
    let mut steps = semaffore_testhelpers::Steps::new(loader);
    steps.pass().await;
    (status, steps)
}

#[rstest]
#[case::while_the_cache_is_read(false, true)]
#[case::once_it_was_read(true, false)]
#[tokio::test]
async fn is_restoring(
    #[case] answered: bool,
    #[case] want: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let status = Arc::new(Status::new());
    let (answer, waits) = tokio::sync::oneshot::channel();
    let (began, running) = tokio::sync::oneshot::channel();
    let loader = Loader::new(
        LoaderConfig::default(),
        BTreeMap::new(),
        Arc::new(Registry::default()),
        Arc::clone(&status),
    )
    .with_cache(Box::new(Restore {
        began: Some(began),
        answer: Some(waits),
    }));
    let schedule = Schedule {
        settings: PollSettings::default(),
        waits: (Arc::new(TimerWaiter), Arc::new(TimerWaiter)),
        spread: Spread::new(1),
    };
    let stopped = CancellationToken::new();
    let task = tokio::spawn(semaffore_loader::run_lanes(
        loader, schedule, stopped, None, None,
    ));
    within_test_timeout("the restore", running).await??;
    assert!(status.is_restoring(), "a restore that runs is not told");
    if answered {
        assert_eq!(answer.send(()), Ok(()));
        let over = wait_until(Duration::from_millis(1), async || !status.is_restoring()).await;
        assert!(over, "the restore did not end");
    }
    assert_eq!(status.is_restoring(), want);
    task.abort();
    Ok(())
}

#[rstest]
#[case::a_read_that_passed_its_bound(true, 1)]
#[case::every_read_answered(false, 0)]
#[tokio::test(start_paused = true)]
async fn slow_reads(#[case] hangs: bool, #[case] want: usize) {
    // the lanes are held: an object is counted as slow for as long as its lane lives
    let (status, _lanes) = passed_over(hangs).await;
    assert_eq!(status.slow_reads(), want);
}

#[rstest]
#[case::a_read_that_passed_its_bound(true, 1)]
#[case::every_read_answered(false, 0)]
#[tokio::test(start_paused = true)]
async fn slow_objects(#[case] hangs: bool, #[case] want: usize) {
    // the lanes are held: an object is counted as slow for as long as its lane lives
    let (status, _lanes) = passed_over(hangs).await;
    assert_eq!(status.slow_objects(), want);
}

#[rstest]
#[case::before_the_places_are_known(&[], None)]
#[case::the_places_still_waited_for(&["a/"], Some(vec!["s/a/".to_owned()]))]
fn start_places(#[case] prefixes: &[&str], #[case] want: Option<Vec<String>>) {
    let status = Arc::new(Status::new());
    if !prefixes.is_empty() {
        let order = prefixes
            .iter()
            .enumerate()
            .map(|(index, prefix)| {
                let source = SetSource {
                    connection: "s".to_owned(),
                    prefix: (*prefix).to_owned(),
                };
                (LaneKey::Source(source), index)
            })
            .collect();
        let registry = Arc::new(Registry::default());
        Gather::new(registry, Arc::clone(&status), None, order).settle_empty();
    }
    let got = status
        .start_places()
        .map(|places| places.never_read.clone());
    assert_eq!(got, want);
}

/// A schedule that never comes due.
struct Never;

impl semaffore_core::Waiter for Never {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

/// The lanes of a run that is given no count of its own are counted on the status of its loader.
#[rstest]
#[case::one_lane(1)]
#[case::three_lanes(3)]
#[tokio::test]
async fn lanes(#[case] places: usize) -> Result<(), Box<dyn std::error::Error>> {
    let status = Arc::new(Status::new());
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
    let source: Arc<dyn Source> = Arc::new(Held { hangs: false });
    let sources = BTreeMap::from([("c".to_owned(), source)]);
    let registry = Arc::new(Registry::default());
    let loader = Loader::new(config, sources, registry, Arc::clone(&status));
    let schedule = Schedule {
        settings: PollSettings::default(),
        waits: (Arc::new(Never), Arc::new(Never)),
        spread: Spread::new(1),
    };
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let task = tokio::spawn(semaffore_loader::run_lanes(
        loader, schedule, stopped, None, None,
    ));
    let every = Duration::from_millis(1);
    assert!(wait_until(every, async || status.flag_sources_read()).await);
    assert_eq!(status.lanes().live(), places);
    stop.cancel();
    within_test_timeout("the lanes", task).await??;
    assert_eq!(status.lanes().live(), 0);
    Ok(())
}

// `want`: the set files that the lanes hold, and the documents they parsed.
#[rstest]
#[case::no_lane_has_told(false, (0, 0))]
#[case::a_pass_of_a_lane(true, (1, 2))]
#[tokio::test]
async fn loader_totals(#[case] passed: bool, #[case] want: (usize, usize)) {
    let status = if passed {
        passed_over(false).await.0
    } else {
        Arc::new(Status::new())
    };
    let totals = status.loader_totals();
    assert_eq!((totals.set_files_held, totals.documents_parsed), want);
}
