//! A source pass prepares the next scheduled dates of the flags it holds, so that requests do not apply the steps.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use jiff::Timestamp;
use rstest::rstest;
use semaffore_core::{Registry, SetSource, Source, Status};
use semaffore_eval::Clock;
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::ScriptedSource;

const SET: &str = "name: s\npublic: true\nflags:\n  - key: f.yaml\n";

fn flags() -> String {
    let mut steps = String::new();
    for day in 1..=9 {
        let _ = writeln!(
            steps,
            "    - date: 2030-01-0{day}T00:00:00Z\n      version: v{day}"
        );
    }
    format!(
        "f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  scheduledRollout:\n{steps}"
    )
}

/// The clock of the relay, in seconds, moved by the test.
struct Seconds(Arc<AtomicI64>);

impl Clock for Seconds {
    fn now(&self) -> Timestamp {
        Timestamp::from_second(self.0.load(Ordering::SeqCst)).unwrap_or(Timestamp::UNIX_EPOCH)
    }
}

fn day(of: u8) -> Timestamp {
    format!("2030-01-0{of}T00:00:00Z").parse().unwrap()
}

#[rstest]
#[tokio::test]
async fn a_pass_prepares_the_dates_that_follow() {
    // the two files of one flag set; they never change
    let files = ScriptedSource::new([("flagsets/s.yaml", SET), ("f.yaml", flags().as_str())]);
    let source: Arc<dyn Source> = Arc::new(files);
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        default_set: None,
    };
    let clock = Arc::new(AtomicI64::new(day(1).as_second()));
    let registry = Arc::new(Registry::default());
    let mut loader = semaffore_testhelpers::Steps::new(
        Loader::new(
            config,
            BTreeMap::from([("flags".to_owned(), source)]),
            Arc::clone(&registry),
            Arc::new(Status::new()),
        )
        .with_clock(Arc::new(Seconds(Arc::clone(&clock)))),
    );
    // on 1 January the dates up to the 4th are ready; the pass on the 6th readies up to the 9th
    let ready = |of: u8| {
        let snapshot = registry.load();
        let set = snapshot.public().unwrap();
        set.flags["f"].is_prepared(day(of).as_nanosecond())
    };
    loader.pass().await;
    assert_eq!((ready(4), ready(6)), (true, false), "as loaded");
    clock.store(day(6).as_second(), Ordering::SeqCst);
    loader.pass().await;
    assert_eq!((ready(6), ready(9)), (true, true), "after a later pass");
}
