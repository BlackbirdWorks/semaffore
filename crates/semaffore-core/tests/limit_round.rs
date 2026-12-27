//! A request limit cuts a pass: the next one goes on with what the round has, so R requests take ceil(R / limit)
//! passes (semaphore `polling`: `partialList`, `carry`). The clock is the test's.

use semaffore_testhelpers::limited;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_config::{ApiKey, Entry};
use semaffore_core::{
    BoxFuture, DefaultSet, Elapsed, Loader, LoaderConfig, Object, ObjectInfo, Readiness, Registry,
    Round, SetSource, Source, SourceError, Status, TimerWaiter, Version, Waiter, decode_base64,
};
use semaffore_testhelpers::{LogCapture, ManualWaiter, capture_logs, wait_until};
use tokio::sync::{Barrier, Semaphore};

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
    bounds: Mutex<Vec<usize>>,
    /// Keys whose read and prefixes whose listing are refused.
    denied: Mutex<BTreeSet<String>>,
    /// Keys whose read fails.
    failing: Mutex<BTreeSet<String>>,
    /// Keys whose listing alone is refused.
    unlisted: Mutex<BTreeSet<String>>,
    set_listings: AtomicU64,
    /// Keys whose read the store refuses for its request limit, and keys whose read never ends.
    throttled: Mutex<BTreeSet<String>>,
    hung: Mutex<BTreeSet<String>>,
    /// Keys whose every read waits for a permit of its own and then fails.
    late_failing: Mutex<BTreeMap<String, Arc<Semaphore>>>,
    /// Keys whose `HeadObject` is answered only once as many are held as the barrier takes.
    held_heads: Mutex<BTreeMap<String, Arc<Barrier>>>,
    /// The keys whose `HeadObject` was asked for, and those it finds missing while the listing is refused.
    heads: Mutex<Vec<String>>,
    bare: Mutex<BTreeSet<String>>,
    /// The reads of hung and late failing keys that were asked for, and the late failing ones.
    waiting_reads: AtomicU64,
    late_reads: AtomicU64,
}

#[cfg(test)]
impl Files {
    fn put(&self, key: &str, body: &str) {
        let mut objects = self.objects.lock().unwrap();
        let version = objects.get(key).map_or(1, |(v, _)| v.saturating_add(1));
        objects.insert(key.to_owned(), (version, body.to_owned()));
    }

    fn refuses(&self, what: &str) -> Result<(), SourceError> {
        if self
            .denied
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(what)
        {
            return Err(SourceError::Denied);
        }
        Ok(())
    }

    fn request(&self) -> Result<(), SourceError> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(SourceError::failed("service"));
        }
        Ok(())
    }
}

struct Shared(Arc<Files>);

#[cfg(test)]
impl Source for Shared {
    fn list_bounded<'a>(
        &'a self,
        prefix: &'a str,
        max_keys: usize,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        self.0.bounds.lock().unwrap().push(max_keys);
        self.list_paged(prefix)
    }

    /// As the store of a relay: a key it does not describe is read, and the read says why.
    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            self.0.heads.lock().unwrap().push(key.to_owned());
            if self.0.bare.lock().unwrap().contains(key) {
                return (Err(SourceError::Unseen { down: true }), false);
            }
            let held = self.0.held_heads.lock().unwrap().get(key).cloned();
            if let Some(barrier) = held {
                barrier.wait().await;
            }
            if self.0.unlisted.lock().unwrap().contains(key) {
                return (Err(SourceError::Unseen { down: false }), false);
            }
            let found = self.list(key).await.map(|mut found| {
                found.retain(|o| o.key == key);
                found
            });
            (found, false)
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            self.0.request()?;
            self.0.refuses(prefix)?;
            if self.0.unlisted.lock().unwrap().contains(prefix) {
                return Err(SourceError::Denied);
            }
            if prefix == "flagsets/" {
                self.0.set_listings.fetch_add(1, Ordering::SeqCst);
            }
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
            self.0.refuses(key)?;
            if self.0.throttled.lock().unwrap().contains(key) {
                return Err(SourceError::Throttled);
            }
            let hangs = self.0.hung.lock().unwrap().contains(key);
            if hangs {
                self.0.waiting_reads.fetch_add(1, Ordering::SeqCst);
                std::future::pending::<()>().await;
            }
            let late = self.0.late_failing.lock().unwrap().get(key).cloned();
            if let Some(gate) = late {
                self.0.late_reads.fetch_add(1, Ordering::SeqCst);
                self.0.waiting_reads.fetch_add(1, Ordering::SeqCst);
                gate.acquire().await.unwrap().forget();
                return Err(SourceError::failed("service"));
            }
            if self.0.failing.lock().unwrap().contains(key) {
                return Err(SourceError::failed("service"));
            }
            let found = self.0.objects.lock().unwrap().get(key).cloned();
            let (version, body) = found.ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(version.to_string()),
                body: body.into_bytes(),
                modified: None,
            })
        })
    }
}

#[cfg(test)]
struct Rig {
    files: Arc<Files>,
    clock: Arc<AtomicU64>,
    loader: semaffore_testhelpers::Steps,
    registry: Arc<Registry>,
    status: Arc<Status>,
}

#[cfg(test)]
fn rig(limit: u32) -> Rig {
    rig_of(limit, SETS)
}

#[cfg(test)]
fn rig_of(limit: u32, sets: usize) -> Rig {
    let files = Arc::new(Files::default());
    files.put("f.yaml", FLAGS);
    for i in 0..sets {
        files.put(
            &format!("flagsets/s{i:02}.yaml"),
            // a key of its own: public sets may not share a flag key
            &format!("name: s{i:02}\napiKeys: [set-{i:02}]\nflags:\n  - key: f.yaml\n"),
        );
    }
    let clock = Arc::new(AtomicU64::new(0));
    let source = limited(
        Shared(Arc::clone(&files)),
        limit,
        TestClock(Arc::clone(&clock)),
    );
    let registry = Arc::new(Registry::new());
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        default_set: None,
    };
    let shared: Arc<dyn Source> = Arc::new(source);
    let sources = BTreeMap::from([("flags".to_owned(), shared)]);
    let status = Arc::new(Status::new());
    let loader = semaffore_testhelpers::Steps::new(Loader::new(
        config,
        sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    ));
    Rig {
        files,
        clock,
        loader,
        registry,
        status,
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
        "name: s00\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n",
    );
    let mut served = Vec::new();
    for _ in 0..6 {
        served.push(rig.pass().await.0);
    }
    // the listings of the prefix, f.yaml and g.yaml, the set file, then the two flag files
    assert_eq!(served, [0, 0, 0, 0, 0, 1]);
}

#[tokio::test]
async fn a_file_with_no_content_is_asked_once_in_a_round() {
    struct Case {
        name: &'static str,
        // what the two files listed before the good one hold, none for a file that is deleted after the listing
        before: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "empty files",
            before: Some(""),
        },
        Case {
            name: "files deleted after the listing",
            before: None,
        },
    ];
    for case in cases {
        let mut rig = rig_of(2, 1);
        rig.files.put("d/a.yaml", case.before.unwrap_or(FLAGS));
        rig.files.put("d/b.yaml", case.before.unwrap_or(FLAGS));
        rig.files.put("d/c.yaml", FLAGS);
        rig.files.put(
            "flagsets/s00.yaml",
            "name: s00\npublic: true\nflags:\n  - prefix: d/\n",
        );
        // the listing of the sets and the set file, then the listing of the folder
        rig.pass().await;
        rig.pass().await;
        if case.before.is_none() {
            let mut objects = rig.files.objects.lock().unwrap();
            objects.remove("d/a.yaml");
            objects.remove("d/b.yaml");
        }
        let mut served = 0;
        let mut requests = 0;
        for _ in 0..4 {
            let (sets, made) = rig.pass().await;
            requests = u64::saturating_add(requests, made);
            served = sets;
            if sets == 1 {
                break;
            }
        }
        // a.yaml was asked before the cut: then b.yaml once and c.yaml once
        assert_eq!((served, requests), (1, 2), "{}", case.name);
    }
}

#[tokio::test]
async fn a_set_with_keys_that_are_not_valid_serves_nothing_from_a_cut_pass() {
    struct Case {
        name: &'static str,
        limit: u32,
    }
    let cases = [
        Case {
            name: "the pass is cut",
            limit: 2,
        },
        Case {
            name: "the pass is not cut",
            limit: 100,
        },
    ];
    // two keys, decoded so that no secret text is in the source
    let old = decode_base64("b2xkLWtleQ==").unwrap();
    let new = decode_base64("bmV3LWtleQ==").unwrap();
    for case in cases {
        let mut rig = rig_of(case.limit, 1);
        rig.files.put(
            "flagsets/s00.yaml",
            &format!("name: s00\napiKeys: [{old}]\nflags:\n  - key: f.yaml\n"),
        );
        while rig.pass().await.0 != 1 {}
        rig.clock.fetch_add(100, Ordering::SeqCst);
        rig.files.put(
            "flagsets/s00.yaml",
            &format!("name: s00\napiKeys: [{new}, {new}]\nflags:\n  - key: f.yaml\n"),
        );
        rig.pass().await;
        let snapshot = rig.registry.load();
        assert!(snapshot.resolve(&new).is_none(), "{}", case.name);
        assert!(snapshot.resolve(&old).is_none(), "{}", case.name);
    }
}

#[cfg(test)]
fn long_rounds(log: &LogCapture) -> usize {
    log.text()
        .lines()
        .filter(|line| line.contains("a round of reads needs many polls"))
        .count()
}

#[tokio::test]
async fn a_round_is_warned_of_after_its_third_cut_pass_that_has_more_to_do() {
    struct Case {
        name: &'static str,
        limit: u32,
        // requests are the sets plus three: two listings and the flag file
        sets: usize,
        want: (u32, usize),
    }
    let cases = [
        Case {
            name: "16 requests at 5: three cut passes, the fourth ends the round (semaphore `carry`)",
            limit: 5,
            sets: 13,
            want: (4, 0),
        },
        Case {
            name: "21 requests at 5: four cut passes",
            limit: 5,
            sets: 18,
            want: (5, 1),
        },
        Case {
            name: "16 requests at 16: one pass",
            limit: 16,
            sets: 13,
            want: (1, 0),
        },
    ];
    for case in cases {
        let log = capture_logs();
        let mut rig = rig_of(case.limit, case.sets);
        let mut passes = 1;
        while rig.pass().await.0 != case.sets {
            passes = u32::saturating_add(passes, 1);
        }
        assert_eq!((passes, long_rounds(&log)), case.want, "{}", case.name);
    }
}

/// A listing of several pages, one of which the limit allows in each call.
struct Paged {
    pages: u32,
    answered: AtomicU64,
}

#[cfg(test)]
impl Source for Paged {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move { self.list_paged(prefix).await.0 })
    }

    fn list_paged<'a>(
        &'a self,
        _prefix: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            let page = self
                .answered
                .fetch_add(1, Ordering::SeqCst)
                .saturating_add(1);
            if page < u64::from(self.pages) {
                (Err(SourceError::Throttled), true)
            } else {
                (Ok(Vec::new()), true)
            }
        })
    }

    fn read<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move { Err(SourceError::NotFound) })
    }

    fn request_limit(&self) -> Option<u32> {
        Some(1)
    }
}

#[tokio::test]
async fn the_pages_of_a_listing_count_as_paid_passes() {
    struct Case {
        name: &'static str,
        pages: u32,
        want: usize,
    }
    let cases = [
        Case {
            name: "three cut passes",
            pages: 4,
            want: 0,
        },
        Case {
            name: "four cut passes",
            pages: 5,
            want: 1,
        },
    ];
    for case in cases {
        let log = capture_logs();
        let source: Arc<dyn Source> = Arc::new(Paged {
            pages: case.pages,
            answered: AtomicU64::new(0),
        });
        let config = LoaderConfig {
            unusable: BTreeMap::default(),
            set_sources: vec![SetSource {
                connection: "flags".to_owned(),
                prefix: "flagsets/".to_owned(),
            }],
            default_set: None,
        };
        let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
            config,
            BTreeMap::from([("flags".to_owned(), source)]),
            Arc::new(Registry::new()),
            Arc::new(Status::new()),
        ));
        for _ in 0..case.pages {
            loader.pass().await;
        }
        assert_eq!(long_rounds(&log), case.want, "{}", case.name);
    }
}

/// The readiness after each pass, as `/readyz` says it, without the repeats.
#[cfg(test)]
async fn readiness_until_served(rig: &mut Rig, sets: usize, seen: &mut Vec<Readiness>) {
    for _ in 0..100 {
        let (served, _) = rig.pass().await;
        let now = rig.status.readiness();
        if seen.last() != Some(&now) {
            seen.push(now);
        }
        if served == sets {
            return;
        }
    }
}

/// semaphore v1.15.0 `Readiness.state`: a read that the request limit holds back is a problem of its flag set file
/// (`polling/load.go` `unreadable`) until a later pass makes it, so `degraded` meanwhile.
#[tokio::test]
async fn a_round_under_the_request_limit_is_degraded_until_it_is_read() {
    struct Case {
        name: &'static str,
        limit: u32,
        // the first round, then a round that reads every flag set file again
        want: (Vec<Readiness>, Vec<Readiness>),
    }
    let unread = Readiness::NotReady("flag-source-unread");
    let degraded = Readiness::Ready("degraded");
    let serving = Readiness::Ready("serving");
    let cases = [
        Case {
            name: "the limit is spent by the listing: no flag set file is read yet",
            limit: 1,
            want: (vec![unread, degraded, serving], vec![degraded, serving]),
        },
        Case {
            name: "one flag set file is read by the first pass",
            limit: 2,
            want: (vec![degraded, serving], vec![degraded, serving]),
        },
        Case {
            name: "four flag set files are read by the first pass, not yet their flag file",
            limit: 5,
            want: (vec![degraded, serving], vec![degraded, serving]),
        },
        Case {
            name: "one pass reads everything",
            limit: 100,
            want: (vec![serving], vec![serving]),
        },
    ];
    for case in cases {
        let mut rig = rig_of(case.limit, 8);
        let mut first = Vec::new();
        readiness_until_served(&mut rig, 8, &mut first).await;
        for i in 0..8 {
            rig.files.put(
                &format!("flagsets/s{i:02}.yaml"),
                &format!("name: s{i:02}\napiKeys: [set-{i:02}]\nflags:\n  - key: f.yaml\n# v2\n"),
            );
        }
        let mut later = Vec::new();
        for _ in 0..30 {
            rig.pass().await;
            let now = rig.status.readiness();
            if later.last() != Some(&now) {
                later.push(now);
            }
        }
        // a limit below what one pass asks holds a read back again in a later one: the first recovery is what counts
        if case.limit < 100 {
            later.truncate(case.want.1.len());
        }
        assert_eq!((first, later), case.want, "{}", case.name);
    }
}

/// A refused flag set file stays `degraded` while the request limit holds back the read of its next version.
#[tokio::test]
async fn a_refused_file_stays_degraded_while_its_read_is_held_back() {
    let mut rig = rig_of(1, 1);
    rig.files.put("flagsets/s00.yaml", "name: [");
    // the listing, then the read
    rig.pass().await;
    rig.pass().await;
    let mut seen = vec![rig.status.readiness()];
    rig.files.put("flagsets/s00.yaml", "name: [[");
    for _ in 0..4 {
        rig.pass().await;
        let now = rig.status.readiness();
        if seen.last() != Some(&now) {
            seen.push(now);
        }
    }
    assert_eq!(seen, [Readiness::Ready("degraded")]);
}

#[tokio::test]
async fn the_warning_of_a_long_round_says_the_place_the_limit_and_what_is_left() {
    let log = capture_logs();
    let mut rig = rig_of(5, 18);
    while rig.pass().await.0 != 18 {}
    let text = log.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("a round of reads needs many polls"))
        .collect();
    assert_eq!(lines.len(), 1, "{text}");
    let fields = lines[0]
        .split_once("needs many polls ")
        .map(|(_, rest)| rest);
    assert_eq!(
        fields,
        Some(
            "source=flags/flagsets/ kind=\"object store\" connection=flags limit=5 passes=4 requests_still_to_make=1"
        ),
        "{text}"
    );
    assert!(!lines[0].contains("set-"), "{text}");
}

/// A place is refused for too many flag set files or for too many keys (semaphore `discover`): the warning names the
/// limit that was passed.
#[tokio::test]
async fn an_over_budget_place_is_told_with_the_limit_it_passed() {
    struct Case {
        name: &'static str,
        sets: usize,
        others: usize,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "too many flag set files",
            sets: 11,
            others: 0,
            want: "11 flag set files, the limit is 10",
        },
        Case {
            name: "too many keys",
            sets: 3,
            others: 25,
            want: "more than 20 keys under the prefix",
        },
        // the listing stops at the key bound, so the keys are what is told (semaphore `ErrTooManyKeys`)
        Case {
            name: "too many of both",
            sets: 11,
            others: 25,
            want: "more than 20 keys under the prefix",
        },
    ];
    for case in cases {
        let log = capture_logs();
        let files = Arc::new(Files::default());
        for i in 0..case.sets {
            files.put(
                &format!("flagsets/s{i:02}.yaml"),
                "public: true\nflags: []\n",
            );
        }
        for i in 0..case.others {
            files.put(&format!("flagsets/other{i:02}.txt"), "x");
        }
        let config = LoaderConfig {
            unusable: BTreeMap::default(),
            set_sources: vec![SetSource {
                connection: "flags".to_owned(),
                prefix: "flagsets/".to_owned(),
            }],
            default_set: None,
        };
        let source: Arc<dyn Source> = Arc::new(Shared(Arc::<Files>::clone(&files)));
        let mut loader = semaffore_testhelpers::Steps::new(
            Loader::new(
                config,
                BTreeMap::from([("flags".to_owned(), source)]),
                Arc::new(Registry::new()),
                Arc::new(Status::new()),
            )
            .with_max_objects(Some(10)),
        );
        loader.pass().await;
        assert_eq!(*files.bounds.lock().unwrap(), [20], "{}", case.name);
        // the listing's line and the line of the failed pass
        assert_eq!(
            log.lines_with(case.want),
            2,
            "{}: {}",
            case.name,
            log.text()
        );
    }
}

/// Go (`lane.note`): an object the store refuses is an answer about that object, so it does not end the round; a store
/// that failed does.
#[test]
fn only_a_failed_store_ends_the_round_and_a_refused_object_does_not() {
    struct Case {
        name: &'static str,
        error: SourceError,
        want: bool,
    }
    let cases = [
        Case {
            name: "the store refuses it",
            error: SourceError::Denied,
            want: false,
        },
        Case {
            name: "the store failed",
            error: SourceError::failed("down"),
            want: true,
        },
    ];
    for case in cases {
        let mut round = Round::default();
        round.note::<()>("c", "dir/", &Err(case.error));
        assert_eq!(round.hard(), case.want, "{}", case.name);
    }
}

/// Files whose `denied/` prefix the store refuses to list.
struct Refusing(Shared);

#[cfg(test)]
impl Source for Refusing {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        if prefix == "denied/" {
            return Box::pin(async { Err(SourceError::Denied) });
        }
        self.0.list(prefix)
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        self.0.read(key)
    }
}

/// The failures and the readiness of the first pass over flag sets `s00`, `s01`, ... with these `flags` lists.
#[cfg(test)]
async fn first_pass_of(limit: u32, entries: &[&str]) -> (usize, Readiness) {
    let files = Arc::new(Files::default());
    files.put("f.yaml", FLAGS);
    files.put("g.yaml", &FLAGS.replace("f1", "g1"));
    for (i, entry) in entries.iter().enumerate() {
        files.put(
            &format!("flagsets/s{i:02}.yaml"),
            &format!("name: s{i:02}\napiKeys: [set-{i:02}]\nflags: {entry}\n"),
        );
    }
    let clock = Arc::new(AtomicU64::new(0));
    let source = limited(Refusing(Shared(files)), limit, TestClock(clock));
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        default_set: None,
    };
    let shared: Arc<dyn Source> = Arc::new(source);
    let status = Arc::new(Status::new());
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        config,
        BTreeMap::from([("flags".to_owned(), shared)]),
        Arc::new(Registry::new()),
        Arc::clone(&status),
    ));
    (loader.pass().await.failures, status.readiness())
}

/// A prefix that the request limit refused is one refusal, so it does not take the invalid file of the same pass off
/// the failures.
#[tokio::test]
async fn a_refused_prefix_beside_an_invalid_file_leaves_the_pass_failed() {
    let (failures, _) = first_pass_of(3, &["[", "[{prefix: big/}]"]).await;
    assert_eq!(failures, 1);
}

/// semaphore `Readiness.state`: a listing that the store refused says `degraded`, also when the limit cut the pass.
#[tokio::test]
async fn a_denied_listing_is_degraded_beside_a_read_that_the_limit_refused() {
    // `s00` is served, so the answer is not `empty`; the limit refuses the read of `g.yaml`
    let entries = ["[{key: f.yaml}]", "[{prefix: denied/}]", "[{key: g.yaml}]"];
    let (_, readiness) = first_pass_of(8, &entries).await;
    assert_eq!(readiness, Readiness::Ready("degraded"));
}

#[cfg(test)]
impl Rig {
    /// Passes until the flag set files were listed `listings` times in all.
    async fn passes_until_listed(&mut self, listings: u64) -> u32 {
        for passes in 1..=100 {
            self.pass().await;
            if self.files.set_listings.load(Ordering::SeqCst) == listings {
                return passes;
            }
        }
        0
    }

    fn versions_of(&self, prefix: &str) -> Vec<(String, String)> {
        let snapshot = self.registry.load();
        let mut found: Vec<(String, String)> = snapshot
            .sets()
            .filter(|set| set.name.starts_with(prefix))
            .map(|set| (set.name.clone(), set.version.clone()))
            .collect();
        found.sort();
        found
    }
}

#[tokio::test]
async fn a_round_with_more_refused_requests_than_the_limit_ends() {
    #[derive(Clone, Copy)]
    enum Refused {
        Files,
        Folders,
    }
    struct Case {
        name: &'static str,
        what: Refused,
        refused: usize,
        /// Passes of the first round at one request each, the pass that lists again included: the listing, a set file
        /// of each flag set, one request for each refused entry, two for each good one.
        want: u32,
    }
    let cases = [
        Case {
            name: "two refused flag files",
            what: Refused::Files,
            refused: 2,
            want: 12,
        },
        Case {
            name: "five refused flag files",
            what: Refused::Files,
            refused: 5,
            want: 18,
        },
        Case {
            name: "two refused folder listings",
            what: Refused::Folders,
            refused: 2,
            want: 12,
        },
        Case {
            name: "five refused folder listings",
            what: Refused::Folders,
            refused: 5,
            want: 18,
        },
    ];
    for case in cases {
        let mut rig = rig_of(1, 0);
        for i in 0..case.refused {
            let (entry, denied) = match case.what {
                Refused::Files => (format!("key: d{i}.yaml"), format!("d{i}.yaml")),
                Refused::Folders => (format!("prefix: d{i}/"), format!("d{i}/")),
            };
            rig.files.put(
                &format!("flagsets/a{i}.yaml"),
                &format!("name: a{i}\napiKeys: [bad-{i}]\nflags:\n  - {entry}\n"),
            );
            rig.files.put(&format!("d{i}.yaml"), FLAGS);
            rig.files.denied.lock().unwrap().insert(denied);
        }
        for i in 0..2 {
            rig.files.put(&format!("g{i}.yaml"), FLAGS);
            rig.files.put(
                &format!("flagsets/g{i}.yaml"),
                &format!("name: g{i}\napiKeys: [good-{i}]\nflags:\n  - key: g{i}.yaml\n"),
            );
        }
        let passes = rig.passes_until_listed(2).await;
        assert_eq!(passes, case.want, "{}", case.name);
        let before = rig.versions_of("g");
        assert_eq!(before.len(), 2, "{}: the good files are read", case.name);
        rig.files.put("g1.yaml", &FLAGS.replace("f1:", "f2:"));
        assert_ne!(rig.passes_until_listed(4).await, 0, "{}", case.name);
        assert_ne!(rig.versions_of("g")[1], before[1], "{}", case.name);
    }
}

/// A paged listing over the limit is refused without a request, and says that no page was answered.
#[tokio::test]
async fn a_paged_listing_over_the_request_limit_is_refused_with_no_page() {
    let files = Arc::new(Files::default());
    let source = limited(
        Shared(Arc::clone(&files)),
        1,
        TestClock(Arc::new(AtomicU64::new(0))),
    );
    let (first, _) = source.list_paged("flagsets/").await;
    assert!(first.is_ok(), "within the limit: {first:?}");
    let (second, paged) = source.list_paged("flagsets/").await;
    assert!(
        matches!(second, Err(SourceError::Throttled)),
        "over the limit: {second:?}"
    );
    assert!(!paged, "over the limit: no page was answered");
    assert_eq!(files.requests.load(Ordering::SeqCst), 1, "over the limit");
    assert_eq!(source.refused(), 1, "over the limit");
}

/// semaphore v1.15.0 `failPrefix`: a flag set file with a prefix that cannot be listed is told in the log, though the
/// pass is a partial one; once, and after a second pass when the flag set never loaded (semaphore `noteInvalid`).
#[tokio::test]
async fn a_prefix_that_cannot_be_listed_is_told_in_the_log() {
    struct Case {
        name: &'static str,
        /// The prefix was listed before the refusal: its last content stands in.
        held: bool,
        /// What the log names, and the line of each pass after the refusal.
        file: &'static str,
        lines: [usize; 3],
    }
    let cases = [
        Case {
            name: "content stands in",
            held: true,
            file: "flags flags/p/",
            lines: [1, 1, 1],
        },
        Case {
            name: "the flag set never loaded",
            held: false,
            file: "flagsets/s00.yaml",
            lines: [0, 1, 1],
        },
    ];
    for case in cases {
        let log = capture_logs();
        let mut rig = rig_of(100, 1);
        rig.files.put("p/f.yaml", FLAGS);
        rig.files.put(
            "flagsets/s00.yaml",
            "name: s00\napiKeys: [set-00]\nflags:\n  - prefix: p/\n",
        );
        if case.held {
            rig.pass().await;
        }
        rig.files.denied.lock().unwrap().insert("p/".to_owned());
        for want in case.lines {
            rig.pass().await;
            let text = log.text();
            let lines: Vec<&str> = text
                .lines()
                .filter(|line| line.contains("a flag set file is not usable"))
                .collect();
            assert_eq!(lines.len(), want, "{}: {text}", case.name);
            assert!(
                lines.iter().all(|line| line.contains(case.file)),
                "{}: {text}",
                case.name
            );
        }
    }
}

/// semaphore v1.15.0 `claims.go` `lose`: a flag set file that lost its name, an API key or a public flag key is an
/// invalid one, so `degraded`.
#[tokio::test]
async fn a_lost_claim_is_degraded() {
    struct Case {
        name: &'static str,
        first: &'static str,
        second: &'static str,
    }
    let keyed = "name: s00\napiKeys: [set-00]\nflags:\n  - key: f.yaml\n";
    let cases = [
        Case {
            name: "a name",
            first: keyed,
            second: "name: s00\napiKeys: [set-01]\nflags:\n  - key: f.yaml\n",
        },
        Case {
            name: "an API key",
            first: keyed,
            second: "name: s01\napiKeys: [set-00]\nflags:\n  - key: f.yaml\n",
        },
        Case {
            name: "a public flag key",
            first: "name: s00\nflags:\n  - key: f.yaml\n",
            second: "name: s01\nflags:\n  - key: f.yaml\n",
        },
    ];
    for case in cases {
        let mut rig = rig_of(100, 1);
        rig.files.put("flagsets/s00.yaml", case.first);
        rig.files.put("flagsets/s01.yaml", case.second);
        rig.pass().await;
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("degraded"),
            "{}",
            case.name
        );
    }
}

/// A key that was listed before and now cannot be listed is read to judge it. With more such keys than requests a
/// second the round still ends, so the places are listed again and a new flag set file is served.
#[tokio::test]
async fn a_round_with_more_unlisted_keys_than_the_limit_ends() {
    let mut rig = rig_of(2, 1);
    let keys = ["a.yaml", "b.yaml", "c.yaml"];
    for (i, key) in keys.iter().enumerate() {
        rig.files.put(
            key,
            &format!("f{i}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"),
        );
    }
    rig.files.put(
        "flagsets/s00.yaml",
        "name: s00\napiKeys: [set-00]\nflags:\n  - key: a.yaml\n  - key: b.yaml\n  - key: c.yaml\n",
    );
    let mut loaded = false;
    for _ in 0..20 {
        loaded |= rig.pass().await.0 == 1;
    }
    assert!(loaded, "loaded while the keys can be listed");
    rig.files
        .unlisted
        .lock()
        .unwrap()
        .extend(keys.map(str::to_owned));
    rig.pass().await;
    rig.files.put(
        "flagsets/s01.yaml",
        "name: s01\napiKeys: [set-01]\nflags:\n  - key: f.yaml\n",
    );
    let mut served = 0;
    for _ in 0..20 {
        served = rig.pass().await.0;
    }
    assert_eq!(served, 2);
}

/// The `flags` block naming one flag file by `key:`, and a store that refuses every listing of it.
#[cfg(test)]
fn rig_by_unlisted_key() -> Rig {
    let mut rig = rig_of(100, 0);
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: Vec::new(),
        default_set: Some(block_of("k.yaml")),
    };
    let shared: Arc<dyn Source> = Arc::new(Shared(Arc::clone(&rig.files)));
    rig.loader = semaffore_testhelpers::Steps::new(Loader::new(
        config,
        BTreeMap::from([("flags".to_owned(), shared)]),
        Arc::clone(&rig.registry),
        Arc::clone(&rig.status),
    ));
    rig.files
        .unlisted
        .lock()
        .unwrap()
        .insert("k.yaml".to_owned());
    rig
}

fn block_of(key: &str) -> DefaultSet {
    DefaultSet {
        sources: vec![Entry {
            connection: Some("flags".to_owned()),
            key: Some(key.to_owned()),
            prefix: None,
        }],
        segments: Vec::new(),
        api_keys: vec![ApiKey::from("block".to_owned())],
        connection: String::new(),
    }
}

#[tokio::test]
async fn a_named_key_of_the_flags_block_is_read_and_judged_without_a_listing() {
    let flag =
        |key: &str| format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n");
    let log = capture_logs();
    let not_usable = || log.lines_with("is not usable");
    let names = |rig: &Rig| {
        let sets = rig.registry.load();
        sets.sets()
            .flat_map(|set| set.flags.keys().map(ToString::to_string))
            .collect::<Vec<_>>()
    };
    let invalid = |rig: &Rig| rig.status.report().place.invalid.len();

    // never read and unreadable
    let mut rig = rig_by_unlisted_key();
    rig.files.put("k.yaml", &flag("a"));
    rig.files.denied.lock().unwrap().insert("k.yaml".to_owned());
    for _ in 0..3 {
        rig.pass().await;
    }
    assert_eq!((names(&rig).len(), invalid(&rig)), (0, 1));

    // a place that is only read has no listing to fail
    assert_eq!(log.lines_with("could not be listed"), 0, "{}", log.text());
    assert_eq!(rig.status.report().place.incomplete, []);

    // readable: served, and unchanged it stays so
    rig.files.denied.lock().unwrap().clear();
    for _ in 0..3 {
        rig.pass().await;
        assert_eq!((names(&rig), invalid(&rig)), (vec!["a".to_owned()], 0));
    }
    // new content is served
    rig.files.put("k.yaml", &flag("b"));
    rig.pass().await;
    assert_eq!(names(&rig), ["b"]);
    // broken content, then unreadable: the last good content is served and the problem told
    for state in ["broken", "unreadable"] {
        if state == "broken" {
            rig.files.put("k.yaml", "f: {disable: [1]}\n");
        } else {
            rig.files.denied.lock().unwrap().insert("k.yaml".to_owned());
        }
        for _ in 0..4 {
            rig.pass().await;
        }
        assert_eq!(
            (names(&rig), invalid(&rig)),
            (vec!["b".to_owned()], 1),
            "{state}"
        );
    }
    assert_eq!(not_usable(), 3, "{}", log.text());
}

#[derive(Clone, Copy)]
enum Broken {
    Read,
    Listing,
    Object,
    EntryAndRead,
}

const NAMED: &str = "k:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";

/// The files of the places of a pass line row.
fn put_places(rig: &Rig, broken: Broken, by_key: bool) {
    let set = "name: a\napiKeys: [key-of-a]\nflags:\n  - key: f.yaml\n";
    let with_entry = "name: a\napiKeys: [key-of-a]\nflags:\n  - key: f.yaml\n  - prefix: extra/\n";
    rig.files.put("k.yaml", if by_key { NAMED } else { set });
    rig.files.put(
        "flagsets/s00.yaml",
        match broken {
            Broken::EntryAndRead => with_entry,
            Broken::Read | Broken::Listing | Broken::Object => set,
        },
    );
    rig.files.put("extra/x.yaml", NAMED);
    rig.files.put("f.yaml", NAMED);
}

/// Break what the row breaks; the sets of `files.denied` and `files.failing` undo it.
fn break_places(files: &Files, broken: Broken) {
    let (held, key) = match broken {
        Broken::Read => (&files.failing, "k.yaml"),
        Broken::Listing => (&files.denied, "flagsets/"),
        Broken::Object => (&files.denied, "k.yaml"),
        Broken::EntryAndRead => (&files.denied, "extra/"),
    };
    held.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(key.to_owned());
    if matches!(broken, Broken::EntryAndRead) {
        // a new version, so that it is read again, and the read fails
        files.put(
            "f.yaml",
            "j:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
        );
        files
            .failing
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert("f.yaml".to_owned());
    }
}

/// semaphore `lane.failed`: a pass that could not read all it needs is told once until what it lacks changes, and the
/// first pass that reads it all again is told. A problem of one object (refused) is no failed pass.
#[tokio::test]
async fn a_failed_pass_and_its_recovery_are_told_once() {
    const PART: &str =
        "flag source: part of the pass failed, what could not be read stays as it was";
    const WHOLE: &str = "flag source: the pass failed, the previous state stays";
    const RECOVERED: &str = "flag source recovered";
    struct Case {
        name: &'static str,
        by_key: bool,
        broken: Broken,
        line: &'static str,
        error: &'static str,
    }
    for case in [
        Case {
            name: "the read of a named key fails",
            by_key: true,
            broken: Broken::Read,
            line: PART,
            error: "polling: pass failed: cannot read the connection \"flags\": the store could not be read now (service)",
        },
        Case {
            name: "the only prefix cannot be listed",
            by_key: false,
            broken: Broken::Listing,
            line: WHOLE,
            error: "polling: pass failed: cannot list flags/flagsets/: ",
        },
        Case {
            name: "one object is refused",
            by_key: true,
            broken: Broken::Object,
            line: "",
            error: "",
        },
        Case {
            name: "a prefix of a set file cannot be listed and an object cannot be read",
            by_key: false,
            broken: Broken::EntryAndRead,
            line: PART,
            error: "polling: pass failed: cannot read the connection \"flags\": ",
        },
    ] {
        let log = capture_logs();
        let mut rig = if case.by_key {
            rig_by_unlisted_key()
        } else {
            rig_of(100, 0)
        };
        put_places(&rig, case.broken, case.by_key);
        rig.pass().await;
        let told = |line: &str| log.lines_with(line);
        assert_eq!((told(PART), told(WHOLE), told(RECOVERED)), (0, 0, 0));
        let files = Arc::clone(&rig.files);
        break_places(&files, case.broken);
        for _ in 0..3 {
            rig.pass().await;
        }
        let want = usize::from(!case.line.is_empty());
        assert_eq!(
            told(PART) + told(WHOLE),
            want,
            "{}: {}",
            case.name,
            log.text()
        );
        if want == 1 {
            let text = log.text();
            let line = text
                .lines()
                .find(|l| l.contains(case.line))
                .unwrap_or_default();
            assert!(line.contains("WARN"), "{}: {text}", case.name);
            assert!(line.contains(case.error), "{}: {text}", case.name);
            assert!(
                line.contains("component=\"flagsource\""),
                "{}: {text}",
                case.name
            );
        }
        files.denied.lock().unwrap().clear();
        files.failing.lock().unwrap().clear();
        for _ in 0..3 {
            rig.pass().await;
        }
        assert_eq!(told(RECOVERED), want, "{}: {}", case.name, log.text());
    }
}

/// Issue #261, under a request limit: a `key:` file of the `flags` block that turns unreadable inside a round is not judged while the round is
/// open, and is told once a round has read it, as semaphore (which reads it in the next round: `polling`, `held`).
#[tokio::test]
async fn a_key_that_turns_unreadable_inside_a_round_is_noticed_in_the_next_one() {
    const OTHERS: usize = 30;
    let mut rig = rig_of(100, 0);
    let set =
        |name: &str| format!("name: {name}\napiKeys: [key-of-{name}]\nflags:\n  - key: f.yaml\n");
    let named = "k:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
    rig.files.put("k.yaml", named);
    for i in 0..OTHERS {
        let name = format!("s{i:02}");
        rig.files.put(&format!("flagsets/{name}.yaml"), &set(&name));
    }
    rig.files
        .unlisted
        .lock()
        .unwrap()
        .insert("k.yaml".to_owned());
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        default_set: Some(block_of("k.yaml")),
    };
    let limited: Arc<dyn Source> = Arc::new(limited(
        Shared(Arc::clone(&rig.files)),
        5,
        TestClock(Arc::clone(&rig.clock)),
    ));
    rig.loader = semaffore_testhelpers::Steps::new(Loader::new(
        config,
        BTreeMap::from([("flags".to_owned(), limited)]),
        Arc::clone(&rig.registry),
        Arc::clone(&rig.status),
    ));
    // is the named key among the files that are told invalid?
    let told = |rig: &Rig| {
        let report = rig.status.report();
        report
            .place
            .invalid
            .iter()
            .any(|file| file.reason.contains("k.yaml"))
    };
    let served = OTHERS + 1;
    for _ in 0..30 {
        rig.pass().await;
    }
    assert_eq!((rig.pass().await.0, told(&rig)), (served, false));
    // every listed file changes: the next round takes several passes
    for i in 0..OTHERS {
        let name = format!("s{i:02}");
        rig.files.put(
            &format!("flagsets/{name}.yaml"),
            &format!("{}\n", set(&name)),
        );
    }
    rig.pass().await;
    rig.files.denied.lock().unwrap().insert("k.yaml".to_owned());
    // still the same round: nobody is judged by a pass that the limit cut
    assert_eq!((rig.pass().await.0, told(&rig)), (served, false));
    for _ in 0..30 {
        rig.pass().await;
    }
    // the next round read it: told, and the last good content is served
    assert_eq!((rig.pass().await.0, told(&rig)), (served, true));
}

/// "Once while it lasts" is per entry: a prefix that recovers and fails again is told again, also while another prefix
/// keeps every pass partial.
#[tokio::test]
async fn a_prefix_that_fails_again_is_told_again() {
    let log = capture_logs();
    let mut rig = rig_of(100, 2);
    for (set, prefix, flag) in [("s00", "p/", "p"), ("s01", "q/", "q")] {
        rig.files.put(
            &format!("{prefix}f.yaml"),
            &format!("{flag}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"),
        );
        rig.files.put(
            &format!("flagsets/{set}.yaml"),
            &format!("name: {set}\napiKeys: [key-of-{set}]\nflags:\n  - prefix: {prefix}\n"),
        );
    }
    rig.pass().await;
    let told = |log: &LogCapture| {
        log.text()
            .lines()
            .filter(|line| line.contains("a flag set file is not usable"))
            .count()
    };
    // whether q/ is refused at the pass, and the lines after it
    let passes = [(false, 1), (true, 2), (false, 2), (true, 3)];
    rig.files.denied.lock().unwrap().insert("p/".to_owned());
    for (refused, want) in passes {
        {
            let mut denied = rig.files.denied.lock().unwrap();
            if refused {
                denied.insert("q/".to_owned());
            } else {
                denied.remove("q/");
            }
        }
        rig.pass().await;
        assert_eq!(told(&log), want, "{}", log.text());
    }
}

/// semaphore `unreadOf` and `startCauses`: a source that lists its flag set files and could read none of them has the
/// cause of the first of them by name; the timeout cause is only of a source that no completed read explains.
#[tokio::test]
async fn a_source_whose_flag_set_files_cannot_be_read_tells_why_at_the_start() {
    struct Case {
        name: &'static str,
        denied: &'static [&'static str],
        failing: &'static [&'static str],
        reason: &'static str,
        detail: &'static str,
    }
    const DENIED: &str =
        "no flag set file of the place could be read: the store refuses the object (denied)";
    const FAILED: &str = "no flag set file of the place could be read: source failed: service";
    const FIRST: &str = "flagsets/s00.yaml";
    const SECOND: &str = "flagsets/s01.yaml";
    for case in [
        Case {
            name: "every read is refused",
            denied: &[FIRST, SECOND],
            failing: &[],
            reason: "refused",
            detail: DENIED,
        },
        Case {
            name: "every read fails",
            denied: &[],
            failing: &[FIRST, SECOND],
            reason: "unavailable",
            detail: FAILED,
        },
        Case {
            name: "the first file by name is told",
            denied: &[SECOND],
            failing: &[FIRST],
            reason: "unavailable",
            detail: FAILED,
        },
    ] {
        let mut rig = rig_of(100, 2);
        for (held, keys) in [
            (&rig.files.denied, case.denied),
            (&rig.files.failing, case.failing),
        ] {
            held.lock()
                .unwrap()
                .extend(keys.iter().map(|key| (*key).to_owned()));
        }
        assert_eq!(rig.pass().await.0, 0, "{}", case.name);
        let places = rig.status.start_places().unwrap();
        let causes = &places.causes;
        let [cause] = causes.as_slice() else {
            panic!("{}: {causes:?}", case.name);
        };
        assert_eq!(cause.source, "flags/flagsets/", "{}", case.name);
        assert_eq!(cause.reason, case.reason, "{}", case.name);
        assert_eq!(cause.detail, case.detail, "{}", case.name);
    }
}

/// Two places that list their flag set files and can read none of them: each is told with its own cause.
#[tokio::test]
async fn each_never_read_place_is_told_with_its_own_cause() {
    let log = capture_logs();
    let files = Arc::new(Files::default());
    files.put("f.yaml", FLAGS);
    files.put("p/a.yaml", "name: a\nflags:\n  - key: f.yaml\n");
    files.put("q/b.yaml", "name: b\nflags:\n  - key: f.yaml\n");
    files.denied.lock().unwrap().insert("p/a.yaml".to_owned());
    files.failing.lock().unwrap().insert("q/b.yaml".to_owned());
    let source: Arc<dyn Source> = Arc::new(Shared(Arc::clone(&files)));
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: ["p/", "q/"]
            .map(|prefix| SetSource {
                connection: "flags".to_owned(),
                prefix: prefix.to_owned(),
            })
            .into(),
        default_set: None,
    };
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        config,
        BTreeMap::from([("flags".to_owned(), source)]),
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    ));
    loader.pass().await;
    let text = log.text();
    let told: Vec<(&str, bool, bool)> = ["flags/p/", "flags/q/"]
        .into_iter()
        .map(|place| {
            let lines: Vec<&str> = text
                .lines()
                .filter(|line| line.contains("has never been read") && line.contains(place))
                .collect();
            (
                place,
                lines.iter().any(|line| line.contains("(denied)")),
                lines
                    .iter()
                    .any(|line| line.contains("source failed: service")),
            )
        })
        .collect();
    assert_eq!(
        told,
        [("flags/p/", true, false), ("flags/q/", false, true)],
        "{text}"
    );
}

/// A clock that moves only when it is waited on.
#[derive(Clone, Default)]
struct Stepped(Arc<Mutex<Duration>>);

#[cfg(test)]
impl Elapsed for Stepped {
    fn elapsed(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

#[cfg(test)]
impl Waiter for Stepped {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let mut passed = self.0.lock().unwrap();
        *passed = passed.saturating_add(delay);
        drop(passed);
        Box::pin(std::future::ready(()))
    }
}

/// `check` reads the files of a refused flag set file under the request limit as the store lets it: the limit is waited
/// for, and only the store's own answer is told of a file.
#[tokio::test]
async fn a_check_waits_for_the_limit_and_tells_why_a_file_cannot_be_read() {
    let files = Arc::new(Files::default());
    let keys = ["a.yaml", "b.yaml", "c.yaml", "d.yaml"];
    for key in keys {
        files.put(key, FLAGS);
    }
    files.denied.lock().unwrap().insert("d.yaml".to_owned());
    let mut set_file = "public: true\ncolour: red\nflags:\n".to_owned();
    for key in keys.iter().chain(&["gone.yaml"]) {
        writeln!(set_file, "  - key: {key}").unwrap();
    }
    files.put("flagsets/s.yaml", &set_file);
    // the listing and the set file of the pass use both requests of the first second
    let clock = Stepped::default();
    let source = limited(Shared(files), 2, clock.clone());
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        default_set: None,
    };
    let shared: Arc<dyn Source> = Arc::new(source);
    let mut loader = Loader::new(
        config,
        BTreeMap::from([("flags".to_owned(), shared)]),
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    )
    .with_check_waiter(Arc::new(clock.clone()));
    let told: Vec<(String, String)> = loader
        .check()
        .await
        .into_iter()
        .filter(|found| found.file != "flags/flagsets/s.yaml")
        .map(|found| (found.file, found.text))
        .collect();
    let unread = |file: &str, why: &str| {
        let text = format!("cannot be read: {why} (named by flagsets/s.yaml)");
        (file.to_owned(), text)
    };
    let want = [
        unread("d.yaml", "the store refuses the object (denied)"),
        unread("gone.yaml", "the object does not exist"),
    ];
    assert_eq!(told, want);
    assert!(
        clock.elapsed() >= Duration::from_secs(1),
        "the limit was waited for"
    );
}

/// A pass that did not ask all it needs shows no recovery: the failure stays told until a whole pass reads.
#[tokio::test]
async fn a_pass_the_request_limit_cuts_is_no_recovery() {
    let log = capture_logs();
    let mut rig = rig_by_unlisted_key();
    put_places(&rig, Broken::Read, true);
    rig.pass().await;
    let files = Arc::clone(&rig.files);
    files.failing.lock().unwrap().insert("k.yaml".to_owned());
    rig.pass().await;
    files.failing.lock().unwrap().clear();
    files.throttled.lock().unwrap().insert("k.yaml".to_owned());
    rig.pass().await;
    let recovered = || log.lines_with("flag source recovered");
    assert_eq!(recovered(), 0, "{}", log.text());
    files.throttled.lock().unwrap().clear();
    rig.pass().await;
    assert_eq!(recovered(), 1, "{}", log.text());
}

/// A store that answers for one object is not silent: one slow object beside a missing one is no line about the
/// connection.
#[tokio::test(start_paused = true)]
async fn an_answer_for_a_missing_object_is_an_answer_of_its_connection() {
    let log = capture_logs();
    let files = Arc::new(Files::default());
    files.put("h.yaml", NAMED);
    files.put("gone.yaml", "{}\n");
    // no listing answers for them: each is read
    files
        .unlisted
        .lock()
        .unwrap()
        .extend(["h.yaml".to_owned(), "gone.yaml".to_owned()]);
    let mut block = block_of("h.yaml");
    let mut gone = block_of("gone.yaml");
    block.sources.append(&mut gone.sources);
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: Vec::new(),
        default_set: Some(block),
    };
    let shared: Arc<dyn Source> = Arc::new(Shared(Arc::clone(&files)));
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        config,
        BTreeMap::from([("flags".to_owned(), shared)]),
        Arc::new(Registry::new()),
        status,
    )
    .with_read_bound(Arc::new(TimerWaiter), Duration::from_secs(5));
    let mut loader = semaffore_testhelpers::Steps::new(loader);
    loader.pass().await;
    files.objects.lock().unwrap().remove("gone.yaml");
    files.hung.lock().unwrap().insert("h.yaml".to_owned());
    loader.pass().await;
    loader.pass().await;
    assert_eq!(log.lines_with("no read answered"), 0, "{}", log.text());
}

/// semaphore `Readiness.state`: what could not be listed is looked at before whether anything is served, so a relay
/// with nothing to serve for a denied listing says `degraded` and not `empty`.
#[tokio::test]
async fn a_denied_listing_with_nothing_served_is_degraded() {
    let (_, readiness) = first_pass_of(100, &["[{key: denied/x.yaml}]"]).await;
    assert_eq!(readiness, Readiness::Ready("degraded"));
}

/// One pass in which the reads that do not end reach their time bound: the bound is ticked from the moment the store
/// holds such a read until the pass ends.
async fn bounded_pass(rig: &mut Rig, bound: &ManualWaiter) {
    let files = Arc::clone(&rig.files);
    let ticks = wait_until(Duration::from_millis(1), async || {
        if files.waiting_reads.load(Ordering::SeqCst) > 0 {
            bound.tick();
        }
        false
    });
    tokio::select! {
        _ = rig.pass() => {}
        ended = ticks => assert!(ended, "the pass never ended"),
    }
}

/// Flags of the served flag set `x`, and nothing else.
fn flags_of_x(rig: &Rig) -> Option<usize> {
    let snapshot = rig.registry.load();
    let mut sets = snapshot.sets();
    sets.find(|set| set.name == "x").map(|set| set.flags.len())
}

/// A file never read whose reads outlast their bound and then fail holds its flag set once: the next pass serves the
/// set without it, and every pass asks for the file again.
#[tokio::test]
async fn a_file_that_hangs_and_then_fails_holds_its_set_once() {
    let mut rig = rig_of(1000, 0);
    let bound = Arc::new(ManualWaiter::new());
    let waiter: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&bound);
    rig.loader = rig
        .loader
        .with(|loader| loader.with_read_bound(waiter, Duration::from_secs(7)));
    rig.files.put(
        "g.yaml",
        "f2:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
    );
    let gate = Arc::new(Semaphore::new(0));
    let late = Arc::clone(&gate);
    rig.files
        .late_failing
        .lock()
        .unwrap()
        .insert("g.yaml".to_owned(), late);
    // the start is over before the flag set comes
    rig.pass().await;
    rig.files.put(
        "flagsets/x.yaml",
        "name: x\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n",
    );
    bounded_pass(&mut rig, &bound).await;
    assert_eq!(flags_of_x(&rig), None, "not whole yet");
    gate.add_permits(1);
    let status = Arc::clone(&rig.status);
    let ended = wait_until(Duration::from_millis(1), async || status.slow_reads() == 0).await;
    assert!(ended, "the late read fails");
    bounded_pass(&mut rig, &bound).await;
    assert_eq!(
        (
            flags_of_x(&rig),
            rig.files.late_reads.load(Ordering::SeqCst)
        ),
        (Some(1), 2),
        "served without the file that fails, and the file asked for again"
    );
    // the second read fails late too: the set stays served
    gate.add_permits(1);
    let status = Arc::clone(&rig.status);
    let ended = wait_until(Duration::from_millis(1), async || status.slow_reads() == 0).await;
    assert!(ended, "the second late read fails");
    bounded_pass(&mut rig, &bound).await;
    assert_eq!(
        (
            flags_of_x(&rig),
            rig.files.late_reads.load(Ordering::SeqCst)
        ),
        (Some(1), 3),
        "still served, and the file asked for again"
    );
}

/// The `HeadObject` requests of the named keys after the first are sent at once during the start, so that several that
/// hang take one bound and not one each. The store answers neither of the two before it holds both.
#[tokio::test(start_paused = true)]
async fn the_start_probes_the_named_keys_at_once() {
    let mut rig = rig_of(1000, 0);
    let bound = Arc::new(ManualWaiter::new());
    let waiter: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&bound);
    rig.loader = rig
        .loader
        .with(|loader| loader.with_read_bound(waiter, Duration::from_secs(7)));
    // the first key is asked by itself and answers; the two after it are held until both were asked
    let barrier = Arc::new(Barrier::new(2));
    for i in 0..3 {
        let key = format!("h{i}.yaml");
        rig.files.put(
            &key,
            &format!("h{i}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"),
        );
        let held = Arc::clone(&barrier);
        if i > 0 {
            rig.files.held_heads.lock().unwrap().insert(key, held);
        }
    }
    rig.files.put(
        "flagsets/x.yaml",
        "name: x\npublic: true\nflags:\n  - key: h0.yaml\n  - key: h1.yaml\n  - key: h2.yaml\n",
    );
    // the clock is paused: it moves only when nothing else can go on
    let pass = tokio::time::timeout(Duration::from_secs(1), rig.pass()).await;
    assert!(pass.is_ok(), "the two later probes are held together");
    assert_eq!(flags_of_x(&rig), Some(3));
}

/// Ten named keys, the first answered and the second held: the rest are all asked while it is held, also beyond the
/// eight that are in flight at once.
#[tokio::test(start_paused = true)]
async fn a_held_probe_does_not_keep_an_answered_one_in_its_place() {
    let mut rig = rig_of(1000, 0);
    let mut entries = String::new();
    for i in 0..10 {
        let key = format!("h{i}.yaml");
        rig.files.put(
            &key,
            &format!("h{i}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"),
        );
        writeln!(entries, "  - key: {key}").unwrap();
    }
    let never = Arc::new(Barrier::new(2));
    rig.files
        .held_heads
        .lock()
        .unwrap()
        .insert("h1.yaml".to_owned(), never);
    rig.files.put(
        "flagsets/x.yaml",
        &format!("name: x\npublic: true\nflags:\n{entries}"),
    );
    let files = Arc::clone(&rig.files);
    let last_asked = wait_until(Duration::from_millis(1), async || {
        files.heads.lock().unwrap().iter().any(|k| k == "h9.yaml")
    });
    tokio::select! {
        _ = rig.pass() => panic!("the held probe ended"),
        asked = last_asked => assert!(asked, "the tenth key waits for the held one"),
    }
}

/// semaphore `probe`, `confirmAbsent`: after a first key that is refused, the next is still asked by itself, so that a
/// refused listing it shows stops the keys after it.
#[tokio::test]
async fn a_refused_first_key_does_not_send_the_rest_together() {
    // refused as a read says it, and as `HeadObject` of the S3 store says it: a key it does not describe
    for undescribed in [false, true] {
        refused_first_key(undescribed).await;
    }
}

#[cfg(test)]
async fn refused_first_key(undescribed: bool) {
    let files = Arc::new(Files::default());
    let refused = if undescribed {
        &files.unlisted
    } else {
        &files.denied
    };
    refused.lock().unwrap().insert("h0.yaml".to_owned());
    for key in ["h1.yaml", "h2.yaml"] {
        files.bare.lock().unwrap().insert(key.to_owned());
    }
    files.put(
        "flagsets/x.yaml",
        "name: x\npublic: true\nflags:\n  - {connection: keys, key: h0.yaml}\n  - {connection: keys, key: h1.yaml}\n  - {connection: keys, key: h2.yaml}\n",
    );
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: "flagsets/".to_owned(),
        }],
        default_set: None,
    };
    // the keys are on a connection that no listing of the pass reaches
    let sources = ["flags", "keys"].map(|name| {
        let source: Arc<dyn Source> = Arc::new(Shared(Arc::clone(&files)));
        (name.to_owned(), source)
    });
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        config,
        BTreeMap::from(sources),
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    ));
    loader.pass().await;
    let heads = files.heads.lock().unwrap().clone();
    assert!(heads.iter().any(|k| k == "h1.yaml"), "{heads:?}");
    assert!(!heads.iter().any(|k| k == "h2.yaml"), "{heads:?}");
}

/// Hung reads that take all eight readers at the start: a flag set whose file got no reader is not served without it,
/// at the start deadline and after it.
#[tokio::test]
async fn a_set_whose_file_gets_no_reader_at_the_start_is_not_served_without_it() {
    let mut rig = rig_of(1000, 0);
    let bound = Arc::new(ManualWaiter::new());
    let waiter: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&bound);
    rig.loader = rig.loader.with(|loader| {
        loader
            .with_read_bound(waiter, Duration::from_secs(7))
            .with_start_timeout(Duration::from_secs(60))
    });
    let flag =
        |name: &str| format!("{name}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n");
    for i in 0..8 {
        let key = format!("a/h{i}.yaml");
        rig.files.put(&key, &flag(&format!("h{i}")));
        rig.files.hung.lock().unwrap().insert(key);
    }
    rig.files.put("g.yaml", &flag("f2"));
    rig.files.put(
        "flagsets/a.yaml",
        "name: a\npublic: true\nflags:\n  - prefix: a/\n",
    );
    rig.files.put(
        "flagsets/x.yaml",
        "name: x\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n",
    );
    let files = Arc::clone(&rig.files);
    let status = Arc::clone(&rig.status);
    let start_end = wait_until(Duration::from_millis(1), async || {
        let waiting = files.waiting_reads.load(Ordering::SeqCst);
        if waiting > 0 {
            bound.tick();
        }
        if waiting >= 8 {
            status.pass_start_deadline();
        }
        false
    });
    tokio::select! {
        _ = rig.pass() => {}
        ended = start_end => assert!(ended, "the start never ended"),
    }
    assert_eq!(flags_of_x(&rig), None, "at the start deadline");
    bounded_pass(&mut rig, &bound).await;
    assert_eq!(flags_of_x(&rig), None, "a pass after it");
}
