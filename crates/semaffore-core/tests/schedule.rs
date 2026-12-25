//! A source pass prepares the next scheduled dates of the flags it holds, so that requests do not apply the steps.

#![cfg(test)]

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use jiff::Timestamp;
use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Registry, Status};
use semaffore_eval::Clock;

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

/// The two files of one flag set; they never change.
#[derive(Default)]
struct Files(Mutex<BTreeMap<String, String>>);

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            let files = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(files
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| ObjectInfo {
                    key: key.clone(),
                    version: Version::new("1"),
                    size: u64::try_from(body.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let found = self
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(key)
                .cloned();
            let body = found.ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new("1"),
                body: body.into_bytes(),
                modified: None,
            })
        })
    }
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

#[tokio::test]
async fn a_pass_prepares_the_dates_that_follow() {
    let files = Files::default();
    files.0.lock().unwrap().extend([
        ("flagsets/s.yaml".to_owned(), SET.to_owned()),
        ("f.yaml".to_owned(), flags()),
    ]);
    let source: Arc<dyn Source> = Arc::new(files);
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: Some("flagsets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let clock = Arc::new(AtomicI64::new(day(1).as_second()));
    let registry = Arc::new(Registry::new());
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
