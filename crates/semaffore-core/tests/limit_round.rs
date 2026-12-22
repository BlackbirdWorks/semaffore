//! A request limit cuts a pass: the next one goes on with what the round has, so R requests take ceil(R / limit)
//! passes (semaphore `polling`: `partialList`, `carry`). The clock is the test's.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::ratelimit::{Elapsed, Limited};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Registry, Status};

const SETS: usize = 60;
const FLAGS: &str = "f1:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";

struct TestClock(Arc<AtomicU64>);

#[cfg(test)]
impl Elapsed for TestClock {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

/// Files in memory, with a count of the requests that reach them and a switch that fails the next one.
#[derive(Default)]
struct Files {
    objects: Mutex<BTreeMap<String, (u32, String)>>,
    requests: AtomicU64,
    fail_next: AtomicBool,
}

#[cfg(test)]
impl Files {
    fn put(&self, key: &str, body: &str) {
        let mut objects = self.objects.lock().unwrap();
        let version = objects.get(key).map_or(1, |(v, _)| v.saturating_add(1));
        objects.insert(key.to_owned(), (version, body.to_owned()));
    }

    fn request(&self) -> Result<(), SourceError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(SourceError::Failed("service".to_owned()));
        }
        Ok(())
    }
}

struct Shared(Arc<Files>);

#[cfg(test)]
impl Source for Shared {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            self.0.request()?;
            Ok(self
                .0
                .objects
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, (version, body))| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(version.to_string()),
                    size: u64::try_from(body.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.0.request()?;
            let found = self.0.objects.lock().unwrap().get(key).cloned();
            let (version, body) = found.ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(version.to_string()),
                body: body.into_bytes(),
            })
        })
    }
}

#[cfg(test)]
struct Rig {
    files: Arc<Files>,
    clock: Arc<AtomicU64>,
    loader: Loader,
}

#[cfg(test)]
fn rig(limit: u32) -> Rig {
    let files = Arc::new(Files::default());
    files.put("f.yaml", FLAGS);
    for i in 0..SETS {
        files.put(
            &format!("flagsets/s{i:02}.yaml"),
            // a key of its own: public sets may not share a flag key
            &format!("name: s{i:02}\napiKeys: [set-{i:02}]\nflags:\n  - key: f.yaml\n"),
        );
    }
    let clock = Arc::new(AtomicU64::new(0));
    let source = Limited::new(
        Shared(Arc::clone(&files)),
        limit,
        TestClock(Arc::clone(&clock)),
    );
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: Some("flagsets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let shared: Arc<dyn Source> = Arc::new(source);
    let sources = BTreeMap::from([("flags".to_owned(), shared)]);
    let loader = Loader::new(
        config,
        sources,
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    );
    Rig {
        files,
        clock,
        loader,
    }
}

#[cfg(test)]
impl Rig {
    /// One pass a second after the last one: the flag sets it serves and the requests it made.
    async fn pass(&mut self) -> (usize, u64) {
        let before = self.files.requests.load(Ordering::SeqCst);
        let report = self.loader.pass().await;
        self.clock.fetch_add(1, Ordering::SeqCst);
        let made = self
            .files
            .requests
            .load(Ordering::SeqCst)
            .saturating_sub(before);
        (report.sets, made)
    }

    /// Passes until every flag set is served, and the most requests of one pass.
    async fn until_served(&mut self) -> (u32, u64) {
        let mut most = 0;
        for passes in 1..=200 {
            let (sets, made) = self.pass().await;
            most = most.max(made);
            if sets == SETS {
                return (passes, most);
            }
        }
        (0, most)
    }
}

#[tokio::test]
async fn a_round_of_r_requests_ends_in_r_over_limit_passes() {
    struct Case {
        name: &'static str,
        limit: u32,
        want: (u32, u64),
    }
    // R = 63: the listing of the prefix, the listing of f.yaml, f.yaml and 60 flag set files
    let cases = [
        Case {
            name: "one a second",
            limit: 1,
            want: (63, 1),
        },
        Case {
            name: "semaphore measures 13",
            limit: 5,
            want: (13, 5),
        },
        Case {
            name: "one pass",
            limit: 100,
            want: (1, 63),
        },
    ];
    for case in cases {
        let got = rig(case.limit).until_served().await;
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[tokio::test]
async fn a_cut_pass_is_not_a_failed_one_unless_nothing_could_be_listed() {
    let mut rig = rig(5);
    let mut failures = Vec::new();
    for _ in 0..2 {
        failures.push(rig.loader.pass().await.failures);
        rig.clock.fetch_add(1, Ordering::SeqCst);
    }
    assert_eq!(failures, [0, 0], "cut while reading");
    let mut empty = self::rig(1);
    empty.files.fail_next.store(true, Ordering::SeqCst);
    assert_eq!(empty.loader.pass().await.failures, 1, "the listing failed");
}

#[tokio::test]
async fn a_round_ends_at_the_first_pass_the_limit_does_not_cut() {
    let mut rig = rig(5);
    rig.until_served().await;
    // the pass after the round lists fresh and sees the change
    rig.files.put("f.yaml", FLAGS);
    let requests: Vec<u64> = [rig.pass().await, rig.pass().await]
        .iter()
        .map(|(_, made)| *made)
        .collect();
    // the listing of the prefix, the listing of f.yaml and the changed file; then the two listings
    assert_eq!(requests, [3, 2]);
}

#[tokio::test]
async fn a_failure_of_the_store_drops_the_round() {
    let mut rig = rig(5);
    rig.pass().await;
    rig.pass().await;
    rig.files.fail_next.store(true, Ordering::SeqCst);
    rig.pass().await;
    let listed_again = rig.files.requests.load(Ordering::SeqCst);
    // what was read stays in the caches of the loader: the listings again, and only the files not read yet
    let (passes, _) = rig.until_served().await;
    let made = rig
        .files
        .requests
        .load(Ordering::SeqCst)
        .saturating_sub(listed_again);
    assert_eq!((passes, made), (10, 50));
}

#[tokio::test]
async fn a_set_of_several_files_is_served_only_whole() {
    let mut rig = rig(1);
    for i in 1..SETS {
        let key = format!("flagsets/s{i:02}.yaml");
        rig.files.objects.lock().unwrap().remove(&key);
    }
    rig.files.put("g.yaml", FLAGS);
    rig.files.put(
        "flagsets/s00.yaml",
        "name: s00\nflags:\n  - key: f.yaml\n  - key: g.yaml\n",
    );
    let mut served = Vec::new();
    for _ in 0..6 {
        served.push(rig.pass().await.0);
    }
    // the listings of the prefix, f.yaml and g.yaml, the set file, then the two flag files
    assert_eq!(served, [0, 0, 0, 0, 0, 1]);
}
