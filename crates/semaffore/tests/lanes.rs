//! Every place is polled by a lane of its own (semaphore `polling.lane`): a place that hangs, fails or panics delays no
//! other place, an asked pass wakes the lane of its place only, and what the lanes serve is merged in the order of the
//! configuration, never in the order they end.
//!
//! The sources are in-memory doubles that the test holds, hangs or fails. The schedule and the bound of a pass have
//! waiters that the test ticks: no real time passes and nothing sleeps. A wait on a pass counts what the double saw.

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_sdk::metrics::data::{GaugeDataPoint, SumDataPoint};
use rstest::rstest;
use semaffore_core::{Asked, PassTrace, RefreshError, START_CUT, SharedTracer};
use semaffore_otel::{OtelTracer, RuntimeMetrics, Settings, Variables};
use semaffore_testhelpers::snapshot_of;
use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use semaffore_config::ApiKey;
use semaffore_core::{
    BoxFuture, CallBound, ConnStates, DefaultSet, Elapsed, FlagSetState, Gather, IncompleteSource,
    JOIN_BOUND, LaneCount, LaneOut, Loader, LoaderConfig, LoaderStats, Monotonic, Object,
    ObjectInfo, ObjectRecord, Places, PollSettings, Readiness, Registry, ReloadedPlaces, Schedule,
    SegmentSetup, SetRecord, SetSource, SnapshotCache, Source, SourceError, Spread, Status, Store,
    Version, Waiter, run_lanes, set_id,
};
use semaffore_testhelpers::{
    FixedClock, ManualTicker, ManualWaiter, MemoryStore, capture_logs, panic_at_logs, test_timeout,
    wait_until,
};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;

const KEYED_SET: &str = "name: x\nflags:\n  - key: f.yaml\n";
const SET: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\n";
const ONE: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const TWO: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\ntwo:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const SEGMENTS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";
/// The words of API keys.
const SERVED_KEY: &str = "old caller";
const OTHER_KEY: &str = "new caller";
const Y_KEY: &str = "ky";

/// A flag source that the test steers.
struct Double {
    files: Mutex<BTreeMap<String, String>>,
    /// The modification time the listing reports for a file, in seconds; none for a file that is not here.
    dates: Mutex<BTreeMap<&'static str, u64>>,
    lists: watch::Sender<u64>,
    /// Listings of anything else: the requests for flag files.
    file_lists: std::sync::atomic::AtomicU64,
    hang: AtomicBool,
    fail: AtomicBool,
    /// A prefix that can never be listed.
    denied: Mutex<Option<&'static str>>,
    /// The wait that the store asked for: every listing answers it, unless `fail` is set.
    wait: Mutex<Option<Asked>>,
    /// More prefixes whose listing is denied.
    unlisted: Mutex<Vec<&'static str>>,
    panics: AtomicBool,
    /// Every listing raises a panic that ends the task of its lane, as the subscriber panics at the line of the pass and
    /// at the line of the lane loop, both outside what is caught: at 3 the payload of the ended task panics when dropped
    /// too, at 4 the subscriber panics at the line that tells of the end too; no panic at 0.
    ends: AtomicU8,
    gated: AtomicBool,
    gate: Semaphore,
    /// The listing parks its thread (a synchronous wait, not a task wait) until the test lets it go.
    block: AtomicBool,
    parked: watch::Sender<u64>,
    let_go: Mutex<std::sync::mpsc::Receiver<()>>,
    go: std::sync::mpsc::Sender<()>,
    /// The drop of a hung listing parks its thread until the test lets it go: its lane cannot be joined meanwhile.
    hold_drop: AtomicBool,
    dropping: watch::Sender<u64>,
    /// What every read of a flag file answers instead of the file.
    read_fails: Mutex<Option<fn() -> SourceError>>,
    /// The reads that `read_fails` failed.
    failed_reads: std::sync::atomic::AtomicU64,
    /// The same for the reads of the flag set files.
    set_fails: Mutex<Option<fn() -> SourceError>>,
    /// A file whose next read ends only when `slow_gate` gets a permit.
    slow_read: Mutex<Option<&'static str>>,
    slow_gate: Semaphore,
    /// The reads that were asked for, by key.
    asked: Mutex<Vec<String>>,
    /// The reads that ended, by key: on a current-thread runtime the task that read has then ended too.
    answered: Arc<Mutex<Vec<String>>>,
    /// A file whose next read never ends.
    hang_read: Mutex<Option<&'static str>>,
    /// Files that cannot be read, by name.
    unreadable: Mutex<Vec<&'static str>>,
    /// The key whose reads the request limit refuses.
    refused_read: Mutex<Option<&'static str>>,
    /// What the listing of the flag set files answers instead of the files.
    list_fails: Mutex<Option<fn() -> SourceError>>,
    /// The handle of the pass, for a row about spans; and whether each read saw a span.
    pass: std::sync::OnceLock<PassTrace>,
    traced: Mutex<Vec<(String, bool)>>,
    /// The named key whose description never answers (`HeadObject`), and the keys that were asked for one.
    hang_head: Mutex<Option<&'static str>>,
    headed: Mutex<Vec<String>>,
    /// How many keys were asked for a description.
    heads: watch::Sender<u64>,
    /// The reads that wait at `slow_prefix` now, and the most that did at once.
    held_reads: std::sync::atomic::AtomicU64,
    most_held: std::sync::atomic::AtomicU64,
    /// Every read of a key with this prefix waits for `slow_gate`.
    slow_prefix: Mutex<Option<&'static str>>,
    /// The listing of this prefix is refused by the request limit, of 7 a second.
    throttled: Mutex<Option<&'static str>>,
    /// The number of the last listing that `hang` or `gated` held.
    held_lists: watch::Sender<u64>,
    /// The key whose next read waits for `slow_gate` and then panics.
    panic_read: Mutex<Option<&'static str>>,
    /// Every `HeadObject` says nothing, as a store that answers it with an error.
    unseen_heads: AtomicBool,
    /// The listing of this prefix never answers.
    hang_list: Mutex<Option<&'static str>>,
}

/// A panic payload whose drop panics again, this many times.
struct Fatal(u8);

impl Drop for Fatal {
    fn drop(&mut self) {
        if let Some(left) = self.0.checked_sub(1) {
            std::panic::resume_unwind(Box::new(Self(left)));
        }
    }
}

/// Raises a panic that the task of the caller does not outlive: see [`Double::ends`].
fn end_the_task(ends: u8) -> ! {
    let last: Box<dyn std::any::Any + Send> = if ends == 3 {
        Box::new(Fatal(1))
    } else {
        Box::new(())
    };
    let mut payloads: Vec<Box<dyn std::any::Any + Send>> = vec![Box::new(()), last];
    if ends > 3 {
        // at the line that tells of the end, too
        payloads.push(Box::new(()));
    }
    panic_at_logs("panicked", payloads);
    std::panic::resume_unwind(Box::new(()))
}

/// Notes a read as ended when its future ends.
struct Answered(Arc<Mutex<Vec<String>>>, String);

impl Drop for Answered {
    fn drop(&mut self) {
        let mut answered = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        answered.push(std::mem::take(&mut self.1));
    }
}

/// Held by a hung listing of a double with `hold_drop`.
struct HeldDrop<'a>(&'a Double);

impl Drop for HeldDrop<'_> {
    fn drop(&mut self) {
        self.0.dropping.send_modify(|n| *n = n.saturating_add(1));
        let _ = self
            .0
            .let_go
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .recv_timeout(test_timeout());
    }
}

impl Double {
    fn new(set: &str, flags: &str) -> Arc<Self> {
        let files = BTreeMap::from([
            ("sets/x.yaml".to_owned(), set.to_owned()),
            ("f.yaml".to_owned(), flags.to_owned()),
        ]);
        let (go, let_go) = std::sync::mpsc::channel();
        Arc::new(Self {
            block: AtomicBool::new(false),
            parked: watch::channel(0).0,
            let_go: Mutex::new(let_go),
            go,
            hold_drop: AtomicBool::new(false),
            dropping: watch::channel(0).0,
            read_fails: Mutex::new(None),
            set_fails: Mutex::new(None),
            failed_reads: std::sync::atomic::AtomicU64::new(0),
            unreadable: Mutex::new(Vec::new()),
            refused_read: Mutex::new(None),
            slow_read: Mutex::new(None),
            slow_gate: Semaphore::new(0),
            asked: Mutex::new(Vec::new()),
            answered: Arc::default(),
            hang_read: Mutex::new(None),
            list_fails: Mutex::new(None),
            pass: std::sync::OnceLock::new(),
            traced: Mutex::new(Vec::new()),
            hang_head: Mutex::new(None),
            headed: Mutex::new(Vec::new()),
            heads: watch::channel(0).0,
            slow_prefix: Mutex::new(None),
            held_reads: std::sync::atomic::AtomicU64::new(0),
            most_held: std::sync::atomic::AtomicU64::new(0),
            throttled: Mutex::new(None),
            held_lists: watch::channel(0).0,
            panic_read: Mutex::new(None),
            unseen_heads: AtomicBool::new(false),
            hang_list: Mutex::new(None),
            files: Mutex::new(files),
            dates: Mutex::new(BTreeMap::new()),
            lists: watch::channel(0).0,
            file_lists: std::sync::atomic::AtomicU64::new(0),
            hang: AtomicBool::new(false),
            fail: AtomicBool::new(false),
            denied: Mutex::new(None),
            wait: Mutex::new(None),
            unlisted: Mutex::new(Vec::new()),
            panics: AtomicBool::new(false),
            ends: AtomicU8::new(0),
            gated: AtomicBool::new(false),
            gate: Semaphore::new(0),
        })
    }

    fn files(&self) -> MutexGuard<'_, BTreeMap<String, String>> {
        self.files.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn put(&self, key: &str, text: &str) {
        self.files().insert(key.to_owned(), text.to_owned());
    }

    fn date(&self, key: &'static str, seconds: u64) {
        self.dates
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, seconds);
    }

    fn lists(&self) -> u64 {
        *self.lists.borrow()
    }

    async fn listed(&self, count: u64) {
        let mut seen = self.lists.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    async fn steer(&self) -> Result<(), SourceError> {
        let ends = self.ends.load(Ordering::SeqCst);
        if ends > 0 {
            end_the_task(ends);
        }
        let panics = self.panics.load(Ordering::SeqCst);
        if panics {
            self.parked.send_modify(|n| *n = n.saturating_add(1));
        }
        assert!(!panics, "the store panicked");
        if self.block.load(Ordering::SeqCst) {
            self.parked.send_modify(|n| *n = n.saturating_add(1));
            // a thread that is blocked until the test lets it go: such a row declares workers to spare
            let _ = self
                .let_go
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv_timeout(test_timeout());
            // told to panic while it was held: the pass it is in fails once it is let go
            let panics = self.panics.load(Ordering::SeqCst);
            assert!(!panics, "the store panicked");
        }
        if self.hang.load(Ordering::SeqCst) {
            let _held = self
                .hold_drop
                .load(Ordering::SeqCst)
                .then(|| HeldDrop(self));
            self.parked.send_modify(|n| *n = n.saturating_add(1));
            self.held_lists.send_replace(self.lists());
            std::future::pending::<()>().await;
        }
        if self.gated.load(Ordering::SeqCst) {
            self.held_lists.send_replace(self.lists());
            if let Ok(permit) = self.gate.acquire().await {
                permit.forget();
            }
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(SourceError::failed("down"));
        }
        Ok(())
    }

    async fn dropping(&self) {
        let mut seen = self.dropping.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= 1))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the hung listing was never dropped");
    }

    async fn parked(&self) {
        self.parked_at(1).await;
    }

    /// Waits until `count` requests have parked.
    async fn parked_at(&self, count: u64) {
        let mut seen = self.parked.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the listing never blocked its thread");
    }

    fn let_go(&self) {
        self.block.store(false, Ordering::SeqCst);
        let _ = self.go.send(());
    }

    fn info(key: &str, text: &str) -> ObjectInfo {
        ObjectInfo {
            key: key.to_owned(),
            version: Version::new(format!("{:x}", text.len())),
            size: None,
            modified: None,
        }
    }
}

impl Double {
    /// The error of a key that is set to be refused.
    fn refusal(&self, key: &str) -> Result<(), SourceError> {
        let refused = *self
            .refused_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if refused == Some(key) {
            return Err(SourceError::Throttled);
        }
        if self
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&key)
        {
            return Err(SourceError::failed("down"));
        }
        Ok(())
    }
}

impl Source for Double {
    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            self.headed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(key.to_owned());
            self.heads.send_modify(|n| *n = n.saturating_add(1));
            let hangs = *self
                .hang_head
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                == Some(key);
            if hangs {
                self.parked.send_modify(|n| *n = n.saturating_add(1));
                std::future::pending::<()>().await;
            }
            if self.unseen_heads.load(Ordering::SeqCst) {
                return (Err(SourceError::Unseen { down: false }), false);
            }
            let found = self.list(key).await.map(|mut found| {
                found.retain(|o| o.key == key);
                found
            });
            (found, false)
        })
    }

    fn asked_wait(&self) -> Option<Asked> {
        *self.wait.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn request_limit(&self) -> Option<u32> {
        let throttled = self
            .throttled
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        throttled.map(|_| 7)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            let failing = self.fail.load(Ordering::SeqCst);
            if let Some(asked) = self.asked_wait().filter(|_| !failing) {
                self.lists.send_modify(|n| *n = n.saturating_add(1));
                return Err(SourceError::Waiting { until: asked.until });
            }
            let held = *self
                .hang_list
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if held == Some(prefix) {
                self.parked.send_modify(|n| *n = n.saturating_add(1));
                std::future::pending::<()>().await;
            }
            let throttled = *self
                .throttled
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if throttled == Some(prefix) {
                return Err(SourceError::Throttled);
            }
            let refused = self
                .unlisted
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&prefix);
            if refused
                || *self.denied.lock().unwrap_or_else(PoisonError::into_inner) == Some(prefix)
            {
                return Err(SourceError::Denied);
            }
            // only the listing of the flag set files is a pass of the place; the listing of a flag file is part of it
            if prefix.starts_with("set") {
                self.lists.send_modify(|n| *n = n.saturating_add(1));
                self.steer().await?;
                let fails = *self
                    .list_fails
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(error) = fails {
                    return Err(error());
                }
            }
            if !prefix.starts_with("set") {
                self.file_lists.fetch_add(1, Ordering::SeqCst);
            }
            let files = self.files();
            let dates = self.dates.lock().unwrap_or_else(PoisonError::into_inner);
            Ok(files
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, text)| ObjectInfo {
                    modified: dates
                        .get(key.as_str())
                        .and_then(|at| std::time::UNIX_EPOCH.checked_add(Duration::from_secs(*at))),
                    ..Self::info(key, text)
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let _ended = Answered(Arc::clone(&self.answered), key.to_owned());
            self.asked
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(key.to_owned());
            let slow = self
                .slow_read
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take_if(|name| *name == key);
            if let Some(pass) = self.pass.get() {
                let traced = (key.to_owned(), pass.current().is_on());
                self.traced
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(traced);
            }
            // a read that is held answers with what the file held when it was asked for
            let held = slow.and_then(|_| self.files().get(key).cloned());
            if slow.is_some() {
                self.parked.send_modify(|n| *n = n.saturating_add(1));
                if let Ok(permit) = self.slow_gate.acquire().await {
                    permit.forget();
                }
            }
            let in_slow_prefix = self
                .slow_prefix
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_some_and(|prefix| key.starts_with(prefix));
            if in_slow_prefix {
                let held = self.held_reads.fetch_add(1, Ordering::SeqCst);
                self.most_held
                    .fetch_max(held.saturating_add(1), Ordering::SeqCst);
                self.parked.send_modify(|n| *n = n.saturating_add(1));
                if let Ok(permit) = self.slow_gate.acquire().await {
                    permit.forget();
                }
                self.held_reads.fetch_sub(1, Ordering::SeqCst);
            }
            let panics = self
                .panic_read
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take_if(|name| *name == key);
            if panics.is_some() {
                self.parked.send_modify(|n| *n = n.saturating_add(1));
                if let Ok(permit) = self.slow_gate.acquire().await {
                    permit.forget();
                }
            }
            assert!(panics.is_none(), "the store panicked");
            let hangs = self
                .hang_read
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take_if(|name| *name == key);
            if hangs.is_some() {
                self.parked.send_modify(|n| *n = n.saturating_add(1));
                std::future::pending::<()>().await;
            }
            let fails = *self
                .read_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(error) = fails.filter(|_| !key.starts_with("sets/")) {
                self.failed_reads.fetch_add(1, Ordering::SeqCst);
                return Err(error());
            }
            let fails = *self
                .set_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(error) = fails.filter(|_| key.starts_with("sets/")) {
                return Err(error());
            }
            self.refusal(key)?;
            let text = held
                .or_else(|| self.files().get(key).cloned())
                .ok_or(SourceError::NotFound)?;
            let modified = self
                .dates
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(key)
                .and_then(|at| std::time::UNIX_EPOCH.checked_add(Duration::from_secs(*at)));
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(format!("{:x}", text.len())),
                body: text.into_bytes(),
                modified,
            })
        })
    }
}

/// The time bound of one read, and the bytes that are read ahead.
type PerRead = (Arc<dyn Waiter>, u64);

/// A relay's poll loop over doubles, on waiters the test ticks.
struct Rig {
    registry: Arc<Registry>,
    status: Arc<Status>,
    schedule: Arc<ManualWaiter>,
    bound: Arc<ManualWaiter>,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    places: Arc<Places>,
    count: LaneCount,
    sources: ReloadedSources,
}

/// Ends the waits of the join of a lane at a tick, and no bound of a pass: a tick meant for a join cannot be left over
/// for a later pass, which would then be abandoned before it lists.
struct JoinsOnly(Arc<ManualWaiter>);

impl Waiter for JoinsOnly {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        if delay == JOIN_BOUND {
            self.0.wait(delay)
        } else {
            Box::pin(std::future::pending())
        }
    }
}

/// The places of a reload; its sources change and the `flags` block stays absent.
struct ReloadedSources(watch::Sender<ReloadedPlaces>);

impl ReloadedSources {
    fn send_replace(&self, set_sources: Vec<SetSource>) {
        self.0.send_replace(ReloadedPlaces {
            set_sources,
            default_set: None,
        });
    }
}

impl Rig {
    /// A loader for the doubles at `which`, each one a place (connection `c<index>`).
    fn loader(
        doubles: &[Arc<Double>],
        which: &[usize],
        default_set: Option<DefaultSet>,
        registry: &Arc<Registry>,
        status: &Arc<Status>,
    ) -> Loader {
        let sources: BTreeMap<String, Arc<dyn Source>> = doubles
            .iter()
            .enumerate()
            .map(|(i, double)| {
                let source: Arc<dyn Source> = Arc::<Double>::clone(double);
                (format!("c{i}"), source)
            })
            .collect();
        let cfg = LoaderConfig {
            unusable: BTreeMap::default(),
            set_sources: which
                .iter()
                .map(|i| SetSource {
                    connection: format!("c{i}"),
                    prefix: "sets/".to_owned(),
                })
                .collect(),
            default_set,
        };
        let mut loader = Loader::new(cfg, sources, Arc::clone(registry), Arc::clone(status));
        if let Some(pass) = doubles.iter().find_map(|double| double.pass.get()) {
            loader = loader.with_tracer(pass.follow(tracer()));
        }
        loader
            .with_refused_span_headers(&["x-team".to_owned()])
            .with_segments(SegmentSetup {
                states: ConnStates::default(),
                call: CallBound::default(),
                stores: BTreeMap::new(),
                prefixes: BTreeMap::new(),
                clock: Arc::new(ManualTicker::default()),
                lru: None,
                max_id: 0,
                normalize: semaffore_core::Normalize::None,
            })
    }

    fn start(doubles: &[Arc<Double>]) -> Self {
        let which: Vec<usize> = (0..doubles.len()).collect();
        Self::start_with(doubles, &which)
    }

    fn start_with(doubles: &[Arc<Double>], which: &[usize]) -> Self {
        Self::start_cached(doubles, which, None)
    }

    fn start_cached(doubles: &[Arc<Double>], which: &[usize], cache: Option<Saved>) -> Self {
        let cache = cache.map(|cache| -> Box<dyn SnapshotCache> { Box::new(cache) });
        Self::start_from(doubles, which, cache, None)
    }

    /// With a cache directory, and the `flags` block of the bootstrap file the relay starts from.
    fn start_from(
        doubles: &[Arc<Double>],
        which: &[usize],
        cache: Option<Box<dyn SnapshotCache>>,
        default_set: Option<DefaultSet>,
    ) -> Self {
        Self::start_bounded(doubles, which, cache, default_set, None)
    }

    /// One lane with a time bound per read, that reads ahead up to `bytes`.
    fn start_within(doubles: &[Arc<Double>], reads: Arc<ManualWaiter>, bytes: u64) -> Self {
        Self::start_set_up(doubles, &[0], None, None, (Some((reads, bytes)), None))
    }

    /// The same with a time bound per read, which `reads` measures.
    fn start_bounded(
        doubles: &[Arc<Double>],
        which: &[usize],
        cache: Option<Box<dyn SnapshotCache>>,
        default_set: Option<DefaultSet>,
        reads: Option<Arc<ManualWaiter>>,
    ) -> Self {
        // the default budget of the reads ahead is never reached by a test
        let reads = reads.map(|reads| -> (Arc<dyn Waiter>, u64) { (reads, u64::MAX) });
        Self::start_set_up(doubles, which, cache, default_set, (reads, None))
    }

    /// One lane in a start of `START`, with a poll interval of a minute: its bound of one read is 30 s, more than
    /// half of the start. `reads` measures it, so it ends at a tick only.
    fn start_timed(double: &Arc<Double>, reads: &Arc<ManualWaiter>) -> Self {
        let reads: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(reads);
        let reads = (Some((reads, u64::MAX)), Some(START));
        Self::start_set_up(&[Arc::clone(double)], &[0], None, None, reads)
    }

    /// The `bound` of this rig ends the joins of lanes only.
    fn start_bounding_joins(doubles: &[Arc<Double>]) -> Self {
        let which: Vec<usize> = (0..doubles.len()).collect();
        Self::start_waiting(doubles, &which, (None, None), (None, None), |bound| {
            Arc::new(JoinsOnly(bound))
        })
    }

    fn start_set_up(
        doubles: &[Arc<Double>],
        which: &[usize],
        cache: Option<Box<dyn SnapshotCache>>,
        default_set: Option<DefaultSet>,
        options: (Option<PerRead>, Option<Duration>),
    ) -> Self {
        Self::start_waiting(doubles, which, (cache, default_set), options, |bound| bound)
    }

    /// `as_bound` makes the waiter of the bound from the one that the rig ticks.
    fn start_waiting(
        doubles: &[Arc<Double>],
        which: &[usize],
        (cache, default_set): (Option<Box<dyn SnapshotCache>>, Option<DefaultSet>),
        (reads, start): (Option<PerRead>, Option<Duration>),
        as_bound: fn(Arc<ManualWaiter>) -> Arc<dyn Waiter>,
    ) -> Self {
        let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
        let schedule = Arc::new(ManualWaiter::new());
        let bound = Arc::new(ManualWaiter::new());
        let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
        let waiter: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&schedule);
        let places = Arc::new(Places::new(
            doubles.len().saturating_add(1),
            Duration::ZERO,
            &clock,
            &waiter,
        ));
        let (sources, changed) = watch::channel(ReloadedPlaces::default());
        let mut loader = Self::loader(doubles, which, default_set, &registry, &status)
            .with_place_map(places.map())
            .with_reload(changed);
        if let Some(cache) = cache {
            loader = loader.with_cache(cache);
        }
        if let Some((reads, bytes)) = reads {
            let interval = Duration::from_secs(if start.is_some() { 60 } else { 7 });
            loader = loader
                .with_read_bound(reads, interval)
                .with_read_ahead_bytes(bytes);
        }
        if let Some(timeout) = start {
            loader = loader.with_start_timeout(timeout);
        }
        let (stop, stopped) = watch::channel(false);
        let count = status.lanes().clone();
        let task = tokio::spawn({
            let counted = count.clone();
            let (schedule, bound, places) = (
                Arc::<ManualWaiter>::clone(&schedule),
                as_bound(Arc::clone(&bound)),
                Arc::clone(&places),
            );
            async move {
                let schedule: Arc<dyn Waiter> = schedule;
                run_lanes(
                    loader,
                    Schedule {
                        settings: PollSettings::default(),
                        waits: (schedule, bound),
                        spread: Spread::new(7),
                    },
                    stopped,
                    Some(places),
                    Some(counted),
                )
                .await;
            }
        });
        Self {
            registry,
            status,
            schedule,
            bound,
            stop,
            task,
            places,
            count,
            sources: ReloadedSources(sources),
        }
    }

    async fn passes(&self, count: u64) {
        let mut seen = self.status.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    fn flags_of_x(&self) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == "x")
            .map(|set| set.flags.len())
    }

    fn serves(&self, name: &str) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == name)
            .map(|set| set.flags.len())
    }

    fn segmented(&self, name: &str) -> bool {
        self.registry
            .load()
            .sets()
            .any(|set| set.name == name && set.segments.as_ref().is_some_and(|h| h.0.defines("s")))
    }

    /// Tick the schedule until `done` holds: a tick releases one lane, whichever waits first.
    async fn tick_until(&self, what: &str, done: impl Fn() -> bool + Send + Sync) {
        // bounded by the guard against a hang and not by a count of ticks: the passes of one lane can take any number of
        // them while the thread of the other does not run
        let reached = tokio::time::timeout(test_timeout(), async {
            while !done() {
                let before = *self.status.subscribe().borrow();
                self.schedule.tick();
                self.passes(before.saturating_add(1)).await;
            }
        })
        .await;
        assert!(reached.is_ok(), "{what}");
    }

    /// Tick the schedule until `done` holds, without a wait for a counted pass per tick. For a row that ticked the bound
    /// in a loop: a tick it left over abandons a later pass, and a pass that fails again publishes nothing.
    async fn ticks_until(&self, what: &str, done: impl Fn() -> bool + Send + Sync) {
        let reached = wait_until(Duration::from_millis(1), async || {
            self.schedule.tick();
            done()
        })
        .await;
        assert!(reached, "{what}");
    }

    /// Another spelling of the prefix: a new place that covers the flag set files of the first one.
    fn respell(&self) {
        self.sources.send_replace(vec![SetSource {
            connection: "c0".to_owned(),
            prefix: "sets".to_owned(),
        }]);
    }

    async fn stopped(self) {
        self.stop.send_replace(true);
        let joined = tokio::time::timeout(test_timeout(), self.task).await;
        assert!(
            matches!(joined, Ok(Ok(()))),
            "every lane is joined at the stop"
        );
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_hanging_place_does_not_delay_the_others() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", TWO),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.passes(1).await;
    for round in 2..=4 {
        rig.schedule.tick();
        b.listed(round).await;
    }
    assert_eq!(
        a.lists(),
        1,
        "the place that hangs is one attempt, never a pile"
    );
    assert!(b.lists() >= 4, "the other place kept its schedule");
    assert!(
        rig.registry.load().sets().any(|set| set.name == "y"),
        "the flag set of the other place serves while this place was never read"
    );
    assert_eq!(
        rig.status.readiness(),
        Readiness::NotReady("waiting-for-flag-sets"),
        "a place never read keeps the relay unready, and has not failed (semaphore `waitingReason`)"
    );
    rig.stopped().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_place_leaves_the_others_unaffected() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    b.listed(1).await;
    rig.passes(2).await;
    b.put("f.yaml", TWO);
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the change of the healthy place arrives", || {
        registry
            .load()
            .sets()
            .any(|set| set.name == "y" && set.flags.len() == 2)
    })
    .await;
    assert!(a.lists() >= 1);
    rig.stopped().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_panic_in_a_place_is_a_failed_pass_and_the_lane_goes_on() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.panics.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    // a tick releases whichever lane waits: one released while the panic still unwinds goes to the healthy lane, so
    // both lanes must be in their wait before the first
    let both_wait = wait_until(Duration::from_millis(1), async || rig.schedule.waits() >= 2);
    assert!(both_wait.await, "both lanes wait for their next tick");
    a.panics.store(false, Ordering::SeqCst);
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the place that panicked is read at its next tick", || {
        registry.load().sets().any(|set| set.name == "x")
    })
    .await;
    let count = rig.count.clone();
    assert_eq!(
        count.started(),
        2,
        "the panic is caught inside the lane: the lane is not started again"
    );
    assert_eq!(count.live(), 2, "no lane is lost or doubled");
    rig.stopped().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_past_its_bound_is_abandoned_and_the_lane_reads_again() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.passes(1).await;
    a.hang.store(false, Ordering::SeqCst);
    rig.bound.tick();
    // both lanes wait on the one bound waiter: the tick is taken by the abandoned pass before a schedule tick lets the
    // other lane start a pass that could take it
    rig.passes(2).await;
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the abandoned place reads again", || {
        registry.load().sets().any(|set| set.name == "x")
    })
    .await;
    assert!(a.lists() >= 2);
    rig.stopped().await;
}

/// How a pass of a place goes wrong.
#[derive(Clone, Copy, Debug)]
enum Fault {
    Panic,
    Bound,
}

impl Fault {
    /// Start the fault in `double`, release one scheduled pass into it and wait until the pass ended failed. The
    /// fault is on before the pass is released, so the pass cannot run healthy.
    async fn hit(self, double: &Arc<Double>, rig: &Rig, passes: u64) {
        match self {
            Self::Panic => {
                double.panics.store(true, Ordering::SeqCst);
                rig.schedule.tick();
                double.parked().await;
            }
            Self::Bound => {
                double.hang.store(true, Ordering::SeqCst);
                rig.schedule.tick();
                double.parked().await;
                rig.bound.tick();
            }
        }
        rig.passes(passes).await;
    }
}

struct FirstPassCase {
    named: Named,
    fault: Fault,
    want: Readiness,
}

/// Go `lane.guardedPass` and `merged.failed`: a pass that panics or runs past its bound is a failed pass of its place,
/// so a relay whose every place fails its first look says `flag-source-unread` (not `starting`) and has ended its start.
/// The `flags` block is in no never-read list (semaphore `flagdata.Consumer`): its first look has ended, so the relay is
/// ready, `degraded`.
#[rstest]
#[case::panic(FirstPassCase {
    named: Named::SetSource,
    fault: Fault::Panic,
    want: Readiness::NotReady("flag-source-unread"),
})]
#[case::bound(FirstPassCase {
    named: Named::SetSource,
    fault: Fault::Bound,
    want: Readiness::NotReady("flag-source-unread"),
})]
#[case::panic_of_the_block(FirstPassCase {
    named: Named::Block,
    fault: Fault::Panic,
    want: Readiness::Ready("degraded"),
})]
#[case::bound_of_the_block(FirstPassCase {
    named: Named::Block,
    fault: Fault::Bound,
    want: Readiness::Ready("degraded"),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_first_pass_that_panics_or_is_abandoned_leaves_the_place_unread(
    #[case] case: FirstPassCase,
) {
    let a = Double::new(SET, ONE);
    match case.fault {
        Fault::Panic => a.panics.store(true, Ordering::SeqCst),
        Fault::Bound => a.hang.store(true, Ordering::SeqCst),
    }
    let (which, block): (&[usize], _) = match case.named {
        Named::Block => (&[], Some(block_of_one_file())),
        Named::SetSource => (&[0], None),
    };
    let rig = Rig::start_from(&[Arc::clone(&a)], which, None, block);
    a.parked().await;
    if matches!(case.fault, Fault::Bound) {
        rig.bound.tick();
    }
    rig.passes(1).await;
    assert_eq!(rig.status.readiness(), case.want, "/readyz");
    assert!(
        rig.status.started(),
        "/startupz is 200 once the first look has ended"
    );
    assert_eq!(
        rig.status.flag_sources_read(),
        matches!(case.named, Named::Block),
        "only a flag set source is still unread"
    );
    rig.stopped().await;
}

struct PlaceServedCase {
    fault: Fault,
}

/// A place that served flags and then panics or is abandoned on every pass keeps serving them and shows as degraded.
#[rstest]
#[case::panic(PlaceServedCase { fault: Fault::Panic })]
#[case::bound(PlaceServedCase { fault: Fault::Bound })]
#[tokio::test(flavor = "multi_thread")]
async fn a_place_that_served_and_then_fails_every_pass_is_degraded(#[case] case: PlaceServedCase) {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("serving"),
        "before the fault"
    );
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    let before = *rig.status.subscribe().borrow();
    case.fault.hit(&a, &rig, before.saturating_add(1)).await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("degraded"),
        "/readyz"
    );
    assert_eq!(rig.flags_of_x(), Some(1), "still served");
    rig.stopped().await;
}

struct FirstDefinitionCase {
    a_first: bool,
}

#[rstest]
#[case::the_first_place_ends_first(FirstDefinitionCase { a_first: true })]
#[case::the_first_place_ends_last(FirstDefinitionCase { a_first: false })]
#[tokio::test(flavor = "multi_thread")]
async fn the_first_definition_wins_whichever_place_ends_first(#[case] case: FirstDefinitionCase) {
    let (a, b) = (Double::new(SET, ONE), Double::new(SET, TWO));
    for double in [&a, &b] {
        double.gated.store(true, Ordering::SeqCst);
    }
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    let (first, second) = if case.a_first { (&a, &b) } else { (&b, &a) };
    first.gate.add_permits(1);
    rig.passes(1).await;
    let alone = if case.a_first { 1 } else { 2 };
    assert_eq!(
        rig.flags_of_x(),
        Some(alone),
        "the place that ended serves until the other one ends"
    );
    second.gate.add_permits(1);
    rig.passes(2).await;
    assert_eq!(
        rig.flags_of_x(),
        Some(1),
        "the first place in the configuration wins"
    );
    rig.stopped().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn an_asked_pass_wakes_its_own_place_only_and_starves_nobody() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.passes(2).await;
    let gate = rig.places.get(0).unwrap().clone();
    for asked in 1_u64..=3 {
        tokio::time::timeout(test_timeout(), gate.refresh_for(None))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            a.lists(),
            1_u64.saturating_add(asked),
            "each ask is one pass of its place"
        );
        assert_eq!(b.lists(), 1, "the other place is not touched by the asks");
    }
    let (da, db) = (Arc::clone(&a), Arc::clone(&b));
    rig.tick_until("both places read at their schedule", || {
        da.lists() >= 5 && db.lists() >= 2
    })
    .await;
    rig.stopped().await;
}

/// Go `nudged` (`clearMisses`): a pass that a caller asked for looks again for a missing file, one of the schedule that
/// is inside its wait does not.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn an_asked_pass_looks_again_for_a_missing_file() {
    let a = Double::new(SET, ONE);
    a.files().remove("f.yaml");
    let rig = Rig::start(&[Arc::clone(&a)]);
    let asked = || a.file_lists.load(Ordering::SeqCst);
    rig.passes(1).await;
    assert_eq!(asked(), 1);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(asked(), 1, "inside the wait");
    let gate = rig.places.get(0).unwrap().clone();
    // the pass has a failure or not: only that it ran counts here
    let ran = tokio::time::timeout(test_timeout(), gate.refresh_for(None)).await;
    assert!(ran.is_ok(), "the asked pass ended");
    assert_eq!(asked(), 2, "asked for, so looked for again");
    rig.stopped().await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_joins_every_lane_while_one_place_hangs() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.stopped().await;
}

const Y_SET: &str = "name: y\npublic: true\nflags:\n  - key: f.yaml\n";

/// A lane whose source blocks its thread holds no other lane (the lanes are tasks on all the workers).
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lane_that_blocks_its_thread_does_not_stop_another_lane() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, TWO));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    for round in 2..=4 {
        rig.schedule.tick();
        b.listed(round).await;
    }
    assert_eq!(a.lists(), 1, "the blocked lane is still in its first pass");
    assert_eq!(rig.serves("y"), Some(2), "the other lane serves");
    a.let_go();
    rig.stopped().await;
}

/// The stop reaches a lane that cannot see it: after the bound the lane is aborted, after a second bound it is left
/// behind and `run_lanes` returns (a blocked thread cannot be stopped, and must not hold the shutdown).
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_returns_when_a_lane_is_stuck_on_a_blocked_thread() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.stop.send_replace(true);
    // ticks are not lost: the waits of the stop (the bound, then the second bound) take them whenever they ask
    let returned = tokio::time::timeout(test_timeout(), async {
        while !rig.task.is_finished() {
            rig.bound.tick();
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(returned.is_ok(), "run_lanes returns with the lane stuck");
    assert!(
        rig.count.live() >= 1,
        "the lane that did not stop is counted"
    );
    a.let_go();
}

/// A reload removes the place of a lane that is stuck on a blocked thread: the lane is left behind, and it stays in the
/// count of the lanes that run until it ends.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removed_lane_that_cannot_stop_is_counted_until_it_ends() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start_bounding_joins(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    // the two waits of the join of the removed lane: its bound, then the second one after the abort
    rig.bound.tick();
    rig.bound.tick();
    rig.sources.send_replace(vec![SetSource {
        connection: "c1".to_owned(),
        prefix: "sets/".to_owned(),
    }]);
    // the follow wakes the kept lane after it gave up on the removed one
    b.listed(2).await;
    assert_eq!(rig.count.live(), 2, "the lane left behind still runs");
    let mut live = rig.count.watch_live();
    a.let_go();
    let ended = tokio::time::timeout(test_timeout(), live.wait_for(|live| *live == 1))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(ended, "the lane is not counted once it ended");
    rig.stopped().await;
}

/// The lane that was aborted ends once its thread is free, within the first bound.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_joins_a_lane_whose_thread_is_freed_after_the_stop() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.stop.send_replace(true);
    a.let_go();
    let joined = tokio::time::timeout(test_timeout(), rig.task).await;
    assert!(matches!(joined, Ok(Ok(()))), "run_lanes returns");
}

/// Semaphore `laneSet.follow`: a place that stays keeps its lane, a removed one is joined and what it served goes at
/// once, unless a new place covers its flag set file, which then holds it until that place has answered.
#[rstest]
#[tokio::test]
async fn a_changed_source_list_replaces_the_lanes_of_the_places_that_changed() {
    struct Case {
        name: &'static str,
        sources: Vec<(usize, &'static str)>,
        hang: &'static [usize],
        /// The flags of the flag sets `x` and `y`.
        want: (Option<usize>, Option<usize>),
        /// The lanes that were spawned so far and the ones that run.
        lanes: (u64, usize),
    }
    let cases = [
        Case {
            name: "a place added",
            sources: vec![(0, "sets/"), (1, "sets/")],
            hang: &[],
            want: (Some(1), Some(2)),
            lanes: (2, 2),
        },
        Case {
            name: "the same places in another order",
            sources: vec![(1, "sets/"), (0, "sets/")],
            hang: &[],
            want: (Some(1), Some(2)),
            lanes: (2, 2),
        },
        Case {
            name: "a place removed",
            sources: vec![(1, "sets/")],
            hang: &[],
            want: (None, Some(2)),
            lanes: (2, 1),
        },
        Case {
            name: "a place replaced by one that covers its file and does not answer",
            sources: vec![(1, "sets")],
            hang: &[1],
            want: (None, Some(2)),
            lanes: (3, 1),
        },
        Case {
            name: "a place replaced by one that does not cover its file and does not answer",
            sources: vec![(0, "sets/")],
            hang: &[0],
            want: (None, None),
            lanes: (4, 1),
        },
    ];
    // public flag sets may not share a flag key: each gets a key of its own
    let doubles = [
        Double::new(&format!("{KEYED_SET}apiKeys: [set-x]\n"), ONE),
        Double::new(
            &format!(
                "{}apiKeys: [set-y]\n",
                KEYED_SET.replace("name: x", "name: y")
            ),
            TWO,
        ),
    ];
    let rig = Rig::start_with(&doubles, &[0]);
    rig.passes(1).await;
    for case in cases {
        for (i, double) in doubles.iter().enumerate() {
            double.hang.store(case.hang.contains(&i), Ordering::SeqCst);
        }
        let next = case
            .sources
            .iter()
            .map(|(i, prefix)| SetSource {
                connection: format!("c{i}"),
                prefix: (*prefix).to_owned(),
            })
            .collect();
        rig.sources.send_replace(next);
        let reached = tokio::time::timeout(test_timeout(), async {
            while (rig.serves("x"), rig.serves("y")) != case.want
                || (rig.count.started(), rig.count.live()) != case.lanes
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();
        assert!(
            reached,
            "{}: {:?}",
            case.name,
            (
                rig.serves("x"),
                rig.serves("y"),
                rig.count.started(),
                rig.count.live()
            )
        );
        assert!(
            matches!(rig.status.readiness(), Readiness::Ready(_)),
            "{}: ready stays",
            case.name
        );
    }
    let _ = rig.stop.send(true);
    assert!(rig.task.await.is_ok());
}

struct HeldFlagCase {
    /// The `apiKeys` line of the flag set `x`: none makes it the only public flag set.
    keys: &'static str,
    /// The prefix that the flag set `z` names and that cannot be listed.
    denied: &'static str,
    delete: bool,
    /// The flags of the flag set `x` once the new place has listed.
    want: Option<usize>,
}

/// Semaphore `Source.takenOver`: the new place says which flag set files it found. A held flag set whose file is not
/// among them goes, also when another entry of that place cannot be listed, unless what cannot be listed covers it.
#[rstest]
#[case::the_file_is_deleted(HeldFlagCase {
    keys: "apiKeys: [set-x]\n",
    denied: "bad/",
    delete: true,
    want: None,
})]
#[case::the_file_is_there(HeldFlagCase {
    keys: "apiKeys: [set-x]\n",
    denied: "bad/",
    delete: false,
    want: Some(1),
})]
// a prefix is a folder: `sets/x/` holds nothing of `sets/x.yaml`
#[case::a_refused_folder_beside_the_deleted_file_does_not_cover_it(HeldFlagCase {
    keys: "apiKeys: [set-x]\n",
    denied: "sets/x/",
    delete: true,
    want: None,
})]
#[case::the_only_keyless_file_is_deleted(HeldFlagCase {
    keys: "public: true\n",
    denied: "bad/",
    delete: true,
    want: None,
})]
#[case::the_only_keyless_file_is_there(HeldFlagCase {
    keys: "public: true\n",
    denied: "bad/",
    delete: false,
    want: Some(1),
})]
#[tokio::test]
async fn a_held_flag_set_goes_once_the_new_place_does_not_find_its_file(
    #[case] case: HeldFlagCase,
) {
    let double = Double::new(&format!("{KEYED_SET}{}", case.keys), ONE);
    double.put(
        "sets/z.yaml",
        &format!(
            "name: z\napiKeys: [set-z]\nflags:\n  - prefix: {}\n",
            case.denied
        ),
    );
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "before");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
    if case.delete {
        double.files().remove("sets/x.yaml");
    }
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    // one report of the change itself, one of the new place
    rig.passes(3).await;
    assert_eq!(rig.serves("x"), case.want);
    let public = rig.registry.load().public().map(|set| set.flags.len());
    let want_public = case.want.filter(|_| !case.keys.contains("apiKeys"));
    assert_eq!(public, want_public, "public");
    rig.stopped().await;
}

struct SourceDeniedCase {
    /// The flag set file the source holds, none for an empty source.
    set: Option<&'static str>,
    /// The prefix denied once the source was read.
    denied: &'static str,
    before: Readiness,
    want: Readiness,
}

/// Semaphore `Readiness.state`: a source that cannot be listed after it was read is `degraded` also when no flag set
/// is served. So is a flag set file whose own flag prefix cannot be listed (semaphore `failPrefix`).
#[rstest]
#[case::the_listing_of_the_flag_set_files_is_denied(SourceDeniedCase {
    set: None,
    denied: "sets/",
    before: Readiness::Ready("empty"),
    want: Readiness::Ready("degraded"),
})]
#[case::the_listing_of_a_flag_set_s_own_prefix_is_denied(SourceDeniedCase {
    set: Some("name: x\npublic: true\nflags:\n  - prefix: bad/\n"),
    denied: "bad/",
    before: Readiness::Ready("serving"),
    want: Readiness::Ready("degraded"),
})]
#[tokio::test]
async fn a_source_denied_after_it_listed_nothing_is_degraded_not_empty(
    #[case] case: SourceDeniedCase,
) {
    let double = Double::new(SET, ONE);
    double.files().clear();
    if let Some(set) = case.set {
        double.put("sets/x.yaml", set);
        double.put("bad/f.yaml", ONE);
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.status.readiness(), case.before, "before");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.status.readiness(), case.want, "/readyz");
    rig.stopped().await;
}

struct Clash {
    /// The second flag set file; `$KEY` is the API key of the first, `$OTHER` another one. None: there is none.
    second: Option<&'static str>,
    /// The first flag set file.
    first: &'static str,
    /// The second file is in a place of its own.
    apart: bool,
    /// Two places hold the same files.
    overlap: bool,
    want: &'static str,
}

const FIRST: &str = "name: x\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n";
const PUBLIC: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\n";
const SAME_NAME: &str = "name: x\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n";
const SAME_KEY: &str = "name: w\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n";
const SAME_FLAG: &str = "name: w\npublic: true\nflags:\n  - key: f.yaml\n";

/// Semaphore v1.15.0 `Readiness.state` with `claims.go` `lose`: a flag set file that lost its name, an API key or a
/// public flag key to another file is an invalid one, so `degraded`. One file that two places hold loses nothing.
#[rstest]
#[case::a_name_in_one_place(Clash {
    first: FIRST,
    second: Some(SAME_NAME),
    apart: false,
    overlap: false,
    want: "degraded",
})]
#[case::a_name_to_another_place(Clash {
    first: FIRST,
    second: Some(SAME_NAME),
    apart: true,
    overlap: false,
    want: "degraded",
})]
#[case::an_api_key_in_one_place(Clash {
    first: FIRST,
    second: Some(SAME_KEY),
    apart: false,
    overlap: false,
    want: "degraded",
})]
#[case::an_api_key_to_another_place(Clash {
    first: FIRST,
    second: Some(SAME_KEY),
    apart: true,
    overlap: false,
    want: "degraded",
})]
#[case::a_public_flag_key_in_one_place(Clash {
    first: PUBLIC,
    second: Some(SAME_FLAG),
    apart: false,
    overlap: false,
    want: "degraded",
})]
#[case::a_public_flag_key_to_another_place(Clash {
    first: PUBLIC,
    second: Some(SAME_FLAG),
    apart: true,
    overlap: false,
    want: "degraded",
})]
#[case::one_file_in_two_places(Clash {
    first: FIRST,
    second: None,
    apart: false,
    overlap: true,
    want: "serving",
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_flag_set_file_that_lost_a_claim_is_degraded(#[case] case: Clash) {
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let first = Double::new(&text(case.first), ONE);
    let mut doubles = vec![Arc::clone(&first)];
    if let Some(second) = case.second {
        if case.apart {
            doubles.push(Double::new(&text(second), ONE));
        } else {
            first.put("sets/y.yaml", &text(second));
        }
    }
    let rig = Rig::start(&doubles);
    if case.overlap {
        let place = |prefix: &str| SetSource {
            connection: "c0".to_owned(),
            prefix: prefix.to_owned(),
        };
        rig.passes(1).await;
        // two places that hold one file, as a folder inside a folder does
        rig.sources
            .send_replace(vec![place("sets/"), place("sets/x")]);
        // the report of the change itself, then each of the two places
        rig.passes(4).await;
    }
    // ready once every place has answered
    rig.tick_until("ready", || {
        matches!(rig.status.readiness(), Readiness::Ready(_))
    })
    .await;
    assert_eq!(rig.status.readiness(), Readiness::Ready(case.want));
    // semaphore `/info`: the loser is counted and listed, as `invalid`
    let want: Vec<(String, String, bool)> = case
        .second
        .map(|second| {
            let claimed = match second {
                SAME_KEY => "an API key",
                SAME_FLAG => "a flag key of the public flag sets",
                _ => "the flag set name \"x\"",
            };
            let (file, why) = if case.apart {
                ("c1/sets/x.yaml", " in an earlier source")
            } else {
                ("c0/sets/y.yaml", ", which comes first by its object key")
            };
            let reason = format!("{claimed} is claimed by c0/sets/x.yaml{why}");
            (file.to_owned(), reason, false)
        })
        .into_iter()
        .collect();
    let report = rig.status.report();
    assert_eq!(report.place.invalid_count, want.len());
    let listed: Vec<(String, String, bool)> = report
        .place
        .invalid
        .iter()
        .map(|file| (file.file.clone(), file.reason.clone(), file.kept_previous))
        .collect();
    assert_eq!(listed, want);
    rig.stopped().await;
}

struct UnlistedEntry {
    set: &'static str,
    denied: &'static str,
    /// The reads of the files of the flag set are denied too.
    unread: bool,
    /// The flag set file is written once the entry is denied already: nothing stands in.
    late: bool,
    want: &'static str,
}

const BY_PREFIX: &str = "name: x\npublic: true\nflags:\n  - prefix: p/\n";
const BY_KEY: &str = "name: x\npublic: true\nflags:\n  - key: p/f.yaml\n";
const BY_SEGMENTS: &str =
    "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - prefix: p/\n";
const BY_SEGMENTS_KEY: &str =
    "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: p/f.yaml\n";
const BY_TWO_SEGMENTS: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/a.yaml\n  - prefix: p/\n";

/// Semaphore v1.15.0: a prefix of a flag set file that cannot be listed is a problem of that file (`resolvePrefix`,
/// `failPrefix`), so `degraded`, whatever last content stands in. A key that was listed before and cannot be listed
/// now is read to judge it: only a read that fails too is a problem.
#[rstest]
#[case::a_flag_prefix_content_stands_in(UnlistedEntry {
    set: BY_PREFIX,
    denied: "p/",
    unread: false,
    late: false,
    want: "degraded",
})]
#[case::a_flag_prefix_nothing_stands_in(UnlistedEntry {
    set: BY_PREFIX,
    denied: "p/",
    unread: false,
    late: true,
    want: "degraded",
})]
#[case::a_flag_key_that_is_read(UnlistedEntry {
    set: BY_KEY,
    denied: "p/f.yaml",
    unread: false,
    late: false,
    want: "serving",
})]
#[case::a_flag_key_read_denied_too(UnlistedEntry {
    set: BY_KEY,
    denied: "p/f.yaml",
    unread: true,
    late: false,
    want: "degraded",
})]
#[case::a_segments_prefix_content_stands_in(UnlistedEntry {
    set: BY_SEGMENTS,
    denied: "p/",
    unread: false,
    late: false,
    want: "degraded",
})]
#[case::a_segments_key_that_is_read(UnlistedEntry {
    set: BY_SEGMENTS_KEY,
    denied: "p/f.yaml",
    unread: false,
    late: false,
    want: "serving",
})]
#[case::a_segments_key_read_denied_too(UnlistedEntry {
    set: BY_SEGMENTS_KEY,
    denied: "p/f.yaml",
    unread: true,
    late: false,
    want: "degraded",
})]
#[case::a_segments_prefix_after_a_key_that_is_read_both_unlisted(UnlistedEntry {
    set: BY_TWO_SEGMENTS,
    denied: "p/",
    unread: false,
    late: false,
    want: "degraded",
})]
#[tokio::test]
async fn an_entry_that_cannot_be_listed_is_degraded(#[case] case: UnlistedEntry) {
    let double = Double::new(SET, ONE);
    let segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n";
    let named = case.set.contains("segments:");
    double.put("p/f.yaml", if named { segments } else { ONE });
    let two = case.set == BY_TWO_SEGMENTS;
    if two {
        double.put("seg/a.yaml", segments);
    }
    if !case.late {
        double.put("sets/x.yaml", case.set);
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("serving"),
        "before"
    );
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
    if two {
        double
            .unlisted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push("seg/a.yaml");
    }
    if case.unread {
        *double
            .read_fails
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
    }
    if case.late {
        double.put("sets/x.yaml", case.set);
    }
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready(case.want));
    if two {
        let report = rig.status.report();
        let invalid = &report.place.invalid;
        // semaphore `failPrefix` names a prefix entry by its kind alone
        let named = invalid
            .iter()
            .any(|file| file.reason.starts_with("segments: the store "));
        assert!(named);
    }
    rig.stopped().await;
}

/// The entries of one block of a flag set file that cannot be listed: every one is listed and judged. A key is read to
/// judge it when the set holds it; a key the set holds nothing of, and any prefix, is a problem, whatever another flag
/// set read.
#[rstest]
// entry kind, block, position beside a key that is read, the set holds content, another set read the key
#[case::key_flags_first_held((Entry::Key, In::Flags, At::First, true, false), "serving")]
#[case::key_flags_first_held_read_by_another((Entry::Key, In::Flags, At::First, true, true), "serving")]
#[case::key_flags_first_not_held((Entry::Key, In::Flags, At::First, false, false), "degraded")]
#[case::key_flags_first_not_held_read_by_another((Entry::Key, In::Flags, At::First, false, true), "degraded")]
#[case::key_flags_later_held((Entry::Key, In::Flags, At::Later, true, false), "serving")]
#[case::key_flags_later_held_read_by_another((Entry::Key, In::Flags, At::Later, true, true), "serving")]
#[case::key_flags_later_not_held((Entry::Key, In::Flags, At::Later, false, false), "degraded")]
#[case::key_flags_later_not_held_read_by_another((Entry::Key, In::Flags, At::Later, false, true), "degraded")]
#[case::key_segments_first_held((Entry::Key, In::Segments, At::First, true, false), "serving")]
#[case::key_segments_first_held_read_by_another((Entry::Key, In::Segments, At::First, true, true), "serving")]
#[case::key_segments_first_not_held((Entry::Key, In::Segments, At::First, false, false), "degraded")]
#[case::key_segments_first_not_held_read_by_another((Entry::Key, In::Segments, At::First, false, true), "degraded")]
#[case::key_segments_later_held((Entry::Key, In::Segments, At::Later, true, false), "serving")]
#[case::key_segments_later_held_read_by_another((Entry::Key, In::Segments, At::Later, true, true), "serving")]
#[case::key_segments_later_not_held((Entry::Key, In::Segments, At::Later, false, false), "degraded")]
#[case::key_segments_later_not_held_read_by_another((Entry::Key, In::Segments, At::Later, false, true), "degraded")]
#[case::prefix_flags_first_held((Entry::Prefix, In::Flags, At::First, true, false), "degraded")]
#[case::prefix_flags_first_held_read_by_another((Entry::Prefix, In::Flags, At::First, true, true), "degraded")]
#[case::prefix_flags_first_not_held((Entry::Prefix, In::Flags, At::First, false, false), "degraded")]
#[case::prefix_flags_first_not_held_read_by_another((Entry::Prefix, In::Flags, At::First, false, true), "degraded")]
#[case::prefix_flags_later_held((Entry::Prefix, In::Flags, At::Later, true, false), "degraded")]
#[case::prefix_flags_later_held_read_by_another((Entry::Prefix, In::Flags, At::Later, true, true), "degraded")]
#[case::prefix_flags_later_not_held((Entry::Prefix, In::Flags, At::Later, false, false), "degraded")]
#[case::prefix_flags_later_not_held_read_by_another((Entry::Prefix, In::Flags, At::Later, false, true), "degraded")]
#[case::prefix_segments_first_held((Entry::Prefix, In::Segments, At::First, true, false), "degraded")]
#[case::prefix_segments_first_held_read_by_another((Entry::Prefix, In::Segments, At::First, true, true), "degraded")]
#[case::prefix_segments_first_not_held((Entry::Prefix, In::Segments, At::First, false, false), "degraded")]
#[case::prefix_segments_first_not_held_read_by_another((Entry::Prefix, In::Segments, At::First, false, true), "degraded")]
#[case::prefix_segments_later_held((Entry::Prefix, In::Segments, At::Later, true, false), "degraded")]
#[case::prefix_segments_later_held_read_by_another((Entry::Prefix, In::Segments, At::Later, true, true), "degraded")]
#[case::prefix_segments_later_not_held((Entry::Prefix, In::Segments, At::Later, false, false), "degraded")]
#[case::prefix_segments_later_not_held_read_by_another((Entry::Prefix, In::Segments, At::Later, false, true), "degraded")]
#[tokio::test]
async fn every_entry_that_cannot_be_listed_is_judged(
    #[case] (entry, block, at, holds, other): (Entry, In, At, bool, bool),
    #[case] want: &'static str,
) {
    use At::{First, Later};
    use Entry::{Key, Prefix};
    use In::{Flags, Segments};
    let target = match entry {
        Key => "  - key: p/f.yaml\n",
        Prefix => "  - prefix: p/\n",
    };
    let beside = "  - key: n/f.yaml\n";
    let entries = match at {
        First => format!("{target}{beside}"),
        Later => format!("{beside}{target}"),
    };
    let set = |name: &str, entries: &str| {
        let body = match block {
            Flags => format!("flags:\n{entries}"),
            Segments => format!("flags:\n  - key: f.yaml\nsegments:\n{entries}"),
        };
        format!("name: {name}\napiKeys: [set-{name}]\n{body}")
    };
    let x = set("x", &entries);
    let double = Double::new(
        if holds {
            &x
        } else {
            "name: z\npublic: true\nflags:\n  - key: f.yaml\n"
        },
        ONE,
    );
    let file = match block {
        Flags => ONE,
        Segments => "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n",
    };
    double.put("p/f.yaml", file);
    double.put("n/f.yaml", file);
    if other {
        double.put("sets/w.yaml", &set("w", "  - key: p/f.yaml\n"));
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let denied = match entry {
        Key => "p/f.yaml",
        Prefix => "p/",
    };
    *double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = vec![denied, "n/f.yaml"];
    if !holds {
        double.put("sets/x.yaml", &x);
    }
    rig.schedule.tick();
    rig.passes(2).await;
    let sources = format!("{:?}", rig.status.report().place.incomplete);
    let judged = [denied, "n/f.yaml"]
        .iter()
        .all(|part| sources.contains(&format!("\"c0/{part}\"")));
    assert_eq!(
        (rig.status.readiness(), judged),
        (Readiness::Ready(want), true),
        "{sources}"
    );
    rig.stopped().await;
}

#[derive(Debug, Clone, Copy)]
enum Entry {
    Key,
    Prefix,
}

#[derive(Debug, Clone, Copy)]
enum In {
    Flags,
    Segments,
}

#[derive(Debug, Clone, Copy)]
enum At {
    First,
    Later,
}

fn set_of_name(name: &str, more: &str) -> String {
    format!("name: {name}\napiKeys: [set-{name}]\nflags:\n  - key: f.yaml\n{more}")
}

const SHARED: &str = "segments:\n  - key: p/f.yaml\n";

struct SegmentsKeyCase {
    /// The first set, and its flag file, before the listing is denied.
    first: String,
    flags: &'static str,
    /// What is written once it is denied, and the flag set file that is told.
    then: (&'static str, String),
    told: &'static str,
}

/// A segments key that another flag set read, or that a failed build parsed, was not read for a flag set that holds
/// nothing of it: when it cannot be listed, that set is told as one that cannot be used.
#[rstest]
#[case::a_second_flag_set(SegmentsKeyCase {
    first: set_of_name("x", SHARED),
    flags: ONE,
    then: ("sets/y.yaml", set_of_name("y", SHARED)),
    told: "c0/sets/y.yaml",
})]
#[case::a_first_build_that_failed_on_its_flag_file(SegmentsKeyCase {
    first: set_of_name("x", SHARED),
    flags: "[",
    then: ("f.yaml", ONE.to_owned()),
    told: "c0/sets/x.yaml",
})]
#[case::a_served_flag_set_that_names_the_key_anew(SegmentsKeyCase {
    first: set_of_name("x", ""),
    flags: ONE,
    then: ("sets/x.yaml", set_of_name("x", SHARED)),
    told: "c0/sets/x.yaml",
})]
#[tokio::test]
async fn a_segments_key_that_the_set_holds_nothing_of_is_told(#[case] case: SegmentsKeyCase) {
    let double = Double::new(&case.first, case.flags);
    let segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n";
    double.put("p/f.yaml", segments);
    // the key is read and cached by a set of its own where the first set does not name it
    double.put("sets/w.yaml", &set_of_name("w", SHARED));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("p/f.yaml");
    double.put(case.then.0, &case.then.1);
    // a problem of a flag set that never loaded is told at its second pass
    for pass in 2..=3 {
        rig.schedule.tick();
        rig.passes(pass).await;
    }
    let told = rig
        .status
        .report()
        .place
        .invalid
        .iter()
        .any(|file| file.file == case.told);
    assert!(told);
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    rig.stopped().await;
}

/// A cache directory in memory: the names of the last save.
struct Saved {
    names: watch::Sender<Vec<String>>,
    /// The last save whole.
    records: watch::Sender<Vec<Arc<SetRecord>>>,
    /// What the restore gives.
    restores: Vec<Arc<SetRecord>>,
}

impl SnapshotCache for Saved {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        let restores = self.restores.clone();
        Box::pin(async { restores })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        let mut names: Vec<String> = sets.iter().map(|set| set.name.clone()).collect();
        names.sort();
        self.names.send_replace(names);
        self.records.send_replace(sets.to_vec());
        Box::pin(async { true })
    }
}

fn three(set: &str) -> Arc<Double> {
    let file = format!("name: {set}\npublic: true\nflags:\n  - key: {set}.yaml\n");
    let double = Double::new(&file, ONE);
    double.put(
        &format!("{set}.yaml"),
        &ONE.replace("one:", &format!("{set}:")),
    );
    double
}

fn source_of(place: usize) -> SetSource {
    SetSource {
        connection: format!("c{place}"),
        prefix: "sets/".to_owned(),
    }
}

struct SourceListCase {
    stop_meanwhile: bool,
}

/// A source list that drops places while the stop comes: a check that waits for a dropped place is done, and the
/// copy is written after the last change.
#[rstest]
#[case::a_check_waits_for_a_removed_place(SourceListCase { stop_meanwhile: false })]
#[case::the_stop_comes_while_the_removal_is_followed(SourceListCase { stop_meanwhile: true })]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_list_followed_around_the_stop(#[case] case: SourceListCase) {
    let (a, b, c) = (three("a"), three("b"), three("c"));
    let names = watch::Sender::new(Vec::new());
    let cache = Saved {
        names: names.clone(),
        records: watch::Sender::default(),
        restores: Vec::new(),
    };
    let doubles = [Arc::clone(&a), Arc::clone(&b), Arc::clone(&c)];
    let rig = Rig::start_cached(&doubles, &[0, 1, 2], Some(cache));
    rig.passes(3).await;
    let saved = tokio::time::timeout(test_timeout(), names.subscribe().wait_for(|n| n.len() == 3))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(saved, "the first save");
    b.hang.store(true, Ordering::SeqCst);
    c.hang.store(true, Ordering::SeqCst);
    c.hold_drop.store(true, Ordering::SeqCst);
    let gate = rig.places.get(1).unwrap();
    let check = tokio::spawn(async move { gate.refresh_for(None).await });
    b.parked().await;
    // an asked pass wakes the lane of its place only; a tick of the schedule goes to whichever lane waits. Its
    // answer is not waited for: the blocked thread below may hold the task that would get it
    let gate = rig.places.get(2).unwrap();
    tokio::spawn(async move { gate.refresh_for(None).await });
    c.parked().await;

    rig.sources.send_replace(vec![source_of(0)]);
    c.dropping().await;
    let answer = tokio::time::timeout(test_timeout(), check).await;
    assert!(matches!(answer, Ok(Ok(Ok(())))), "{answer:?}");
    if case.stop_meanwhile {
        rig.stop.send_replace(true);
        // the lane of `c` cannot end while its listing is held in its drop, so the removal is still being followed:
        // the writer goes on, and each change published after the stop is saved. Two of them, because a writer
        // that ended at the stop could still make one last save.
        let served = rig.registry.load();
        for left in ["b", "c"] {
            let sets = served.sets().filter(|set| set.name == left);
            let sets = sets.map(|set| FlagSetState::clone(set)).collect();
            rig.registry.store(snapshot_of(sets));
            let saved =
                tokio::time::timeout(test_timeout(), names.subscribe().wait_for(|n| n == &[left]))
                    .await
                    .is_ok_and(|waited| waited.is_ok());
            assert!(saved, "the writer ended early ({left})");
        }
        assert!(!rig.task.is_finished(), "the lanes ended");
        c.let_go();
    } else {
        c.let_go();
        let followed =
            tokio::time::timeout(test_timeout(), names.subscribe().wait_for(|n| n == &["a"]))
                .await
                .is_ok_and(|waited| waited.is_ok());
        assert!(followed, "the removal is saved");
    }
    rig.stopped().await;
    assert_eq!(*names.borrow(), ["a"]);
}

struct PlaceTakesCase {
    error: fn() -> SourceError,
}

/// A place that takes over a flag set of a removed one keeps serving it until it has read it, as a place keeps its
/// own last good flags.
#[rstest]
#[case::the_flag_file_cannot_be_read(PlaceTakesCase { error: || SourceError::failed("down") })]
#[case::the_request_limit_cuts_the_pass(PlaceTakesCase { error: || SourceError::Throttled })]
#[tokio::test(flavor = "multi_thread")]
async fn a_place_that_takes_over_keeps_what_it_cannot_read_yet(#[case] case: PlaceTakesCase) {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "served");
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.error);
    let before = *rig.status.subscribe().borrow();
    // another spelling of the prefix: a new place that covers the flag set file
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    // one report of the change itself, one of the new place
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(1), "after the reload");
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(rig.serves("x"), Some(1), "after a pass");
    rig.stopped().await;
}

/// A copy is given back to the source of the same prefix only, so what a place takes over is saved under the prefix
/// of that place: a restart while the store is down finds it.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_is_saved_under_the_prefix_of_its_new_place() {
    let a = Double::new(SET, ONE);
    let records = watch::Sender::default();
    let cache = Saved {
        names: watch::Sender::new(Vec::new()),
        records: records.clone(),
        restores: Vec::new(),
    };
    let rig = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(cache));
    rig.passes(1).await;
    let under = |prefix: &'static str| {
        let mut saved = records.subscribe();
        async move {
            let found = saved.wait_for(|records| {
                matches!(&records[..], [record] if record.source.as_deref() == Some(prefix))
            });
            tokio::time::timeout(test_timeout(), found)
                .await
                .is_ok_and(|waited| waited.is_ok())
        }
    };
    assert!(under("sets/").await, "as read");
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    a.unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("");
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: String::new(),
    }]);
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(1), "held");
    assert!(
        under("").await,
        "{:?}",
        records.borrow().first().map(|r| r.source.clone())
    );
    rig.stopped().await;
}

struct TakenOverFlagCase {
    /// Another file that defines `x`, listed before the one that was served, with the words of its API key.
    other: Option<&'static str>,
    /// The words of the API key that is asked with.
    asked: &'static str,
    want: Option<usize>,
}

/// What a place takes over stands in only for the flag set file it came from: another file that defines the same name
/// never gives its API keys the flags of that one.
#[rstest]
#[case::another_file_of_the_same_name_takes_over(TakenOverFlagCase {
    other: Some("new caller"),
    asked: "new caller",
    want: None,
})]
#[case::the_same_file_under_the_new_place(TakenOverFlagCase {
    other: None,
    asked: "old caller",
    want: Some(1),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_stands_in_for_its_own_file_only(#[case] case: TakenOverFlagCase) {
    let set = |key: &str| format!("{KEYED_SET}apiKeys: [{}]\n", word_of(key));
    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    double.put("sets/z.yaml", &set("old caller"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "served");
    if let Some(key) = case.other {
        double.put("sets/a.yaml", &set(key));
    }
    *double
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::failed("down"));
    let before = *rig.status.subscribe().borrow();
    // another spelling of the prefix: a new place that covers the flag set file
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    // one report of the change itself, one of the new place
    rig.passes(before.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    let got = rig
        .registry
        .load()
        .resolve(&word_of(case.asked))
        .map(|set| set.flags.len());
    assert_eq!(got, case.want);
    rig.stopped().await;
}

/// A row of the content table.
struct ContentCase {
    /// The `flags` entries of the flag set `x`.
    entries: &'static str,
    /// What the listing of the flag set files answers in the first pass of the new place.
    listing: Option<fn() -> SourceError>,
    /// What cannot be read, and the prefix that cannot be listed, in that pass.
    first: (&'static [&'static str], Option<&'static str>),
    /// What cannot be read in the pass after it.
    later: &'static [&'static str],
    /// The first flag file changes while the sources change.
    changed: bool,
    /// The flags of `x` after the first and after the later pass.
    want: (Option<usize>, Option<usize>),
}

const KEYS: &str = "  - key: p/f.yaml\n  - key: p/g.yaml\n";

/// Semaphore keeps the last good content of each file of a flag set, whichever place reads it: a flag set that a new
/// place takes over stays whole until that place has read its flag set file, and then each file that cannot be read
/// there keeps its last good content.
#[rstest]
#[case::one_set_file_of_the_first_pass_fails_while_another_reads(ContentCase {
    entries: KEYS,
    listing: None,
    first: (&["sets/x.yaml"], None),
    later: &["p/f.yaml"],
    changed: false,
    want: (Some(2), Some(2)),
})]
#[case::the_first_listing_fails(ContentCase {
    entries: KEYS,
    listing: Some(|| SourceError::failed("down")),
    first: (&[], None),
    later: &["p/f.yaml"],
    changed: false,
    want: (Some(2), Some(2)),
})]
#[case::the_request_limit_refuses_the_first_listing(ContentCase {
    entries: KEYS,
    listing: Some(|| SourceError::Throttled),
    first: (&[], None),
    later: &["p/f.yaml"],
    changed: false,
    want: (Some(2), Some(2)),
})]
#[case::only_some_flag_files_fail_at_the_new_place(ContentCase {
    entries: KEYS,
    listing: None,
    first: (&["p/g.yaml"], None),
    later: &["p/g.yaml"],
    changed: true,
    want: (Some(3), Some(3)),
})]
#[case::the_flag_files_cannot_be_listed_at_the_new_place(ContentCase {
    entries: "  - prefix: p/\n",
    listing: None,
    first: (&[], Some("p/")),
    later: &[],
    changed: false,
    want: (Some(2), Some(2)),
})]
#[case::a_segments_file_fails_at_the_new_place(ContentCase {
    entries: "  - key: p/f.yaml\n  - key: p/g.yaml\nsegments:\n  - key: seg/s.yaml\n",
    listing: None,
    first: (&["seg/s.yaml"], None),
    later: &["seg/s.yaml"],
    changed: true,
    want: (Some(3), Some(3)),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_keeps_the_last_good_content_of_each_file(#[case] case: ContentCase) {
    let double = Double::new(
        &format!("name: x\npublic: true\nflags:\n{}", case.entries),
        ONE,
    );
    double.put("seg/s.yaml", SEGMENTS);
    double.put(
        "sets/y.yaml",
        "name: y\napiKeys: [set-y]\nflags:\n  - key: f.yaml\n",
    );
    double.put("p/f.yaml", ONE);
    double.put("p/g.yaml", &ONE.replace("one:", "g:"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    *double
        .list_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.listing;
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.first.0.to_vec();
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = case.first.1;
    if case.changed {
        double.put("p/f.yaml", TWO);
    }
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    // one report of the change itself, one of the new place
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), case.want.0, "first");
    let segmented = case.entries.contains("segments:");
    assert_eq!(rig.segmented("x"), segmented, "segments");
    *double
        .list_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.later.to_vec();
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(rig.serves("x"), case.want.1, "later");
    rig.stopped().await;
}

struct ReadFlagCase {
    /// The name that the served file and the other file define at the new place.
    renamed: &'static str,
    want: Option<usize>,
}

/// A flag set file that the new place has read says what its flag set is, also when the name it defines now is taken
/// by another file: what was taken over for it goes, with its API keys.
#[rstest]
#[case::the_served_file_now_defines_a_name_that_an_earlier_file_takes(ReadFlagCase {
    renamed: "y",
    want: None,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_flag_set_file_ends_what_was_taken_over_for_it(#[case] case: ReadFlagCase) {
    let set = |name: &str, key: &str| {
        format!(
            "name: {name}\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
            word_of(key)
        )
    };
    let double = Double::new(&set("x", SERVED_KEY), ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "served");
    double.put("sets/x.yaml", &set(case.renamed, SERVED_KEY));
    double.put("sets/a.yaml", &set(case.renamed, OTHER_KEY));
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    let got = rig
        .registry
        .load()
        .resolve(&word_of(SERVED_KEY))
        .map(|set| set.flags.len());
    assert_eq!(got, case.want, "the old key");
    rig.stopped().await;
}

struct FileLeavesCase {
    /// The flag files that the flag set names at first and at the end, and after one has left.
    files: (&'static [&'static str], &'static [&'static str]),
    /// Another flag set of the place names a prefix that can never be listed.
    other_unlisted: bool,
}

/// A file that leaves a taken-over flag set is forgotten, although another problem of the flag set or of the place
/// lasts: its old content never serves again.
#[rstest]
#[case::another_file_of_the_flag_set_never_loads(FileLeavesCase {
    files: (
        &["p/f.yaml", "p/g.yaml", "p/never.yaml"],
        &["p/f.yaml", "p/never.yaml"],
    ),
    other_unlisted: false,
})]
#[case::and_another_flag_set_of_the_place_cannot_be_listed(FileLeavesCase {
    files: (
        &["p/f.yaml", "p/g.yaml", "p/never.yaml"],
        &["p/f.yaml", "p/never.yaml"],
    ),
    other_unlisted: true,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_leaves_a_taken_over_flag_set_is_forgotten(#[case] case: FileLeavesCase) {
    let set = |keys: &[&str]| {
        format!(
            "name: x\npublic: true\nflags:\n  - key: {}\n",
            keys.join("\n  - key: ")
        )
    };
    let (all, left) = case.files;
    let double = Double::new(&set(all), ONE);
    double.put("p/f.yaml", ONE);
    double.put("p/g.yaml", &ONE.replace("one:", "g:"));
    if case.other_unlisted {
        double.put(
            "sets/w.yaml",
            "name: w\npublic: true\nflags:\n  - prefix: q/\n",
        );
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("q/");
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    double.put("sets/x.yaml", &set(left));
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(rig.serves("x"), Some(1), "the file left");
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = vec!["p/g.yaml"];
    double.put("p/g.yaml", &ONE.replace("one:", "g-again:"));
    double.put("sets/x.yaml", &set(all));
    rig.schedule.tick();
    rig.passes(before.saturating_add(4)).await;
    assert_eq!(
        rig.serves("x"),
        Some(1),
        "added back while it cannot be read"
    );
    rig.stopped().await;
}

/// A file that a build dropped is not handed to a place that takes the flag set over, also when that build failed the
/// flag set as a whole and it goes on serving what it served before.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_file_is_not_handed_over_by_a_flag_set_that_failed_whole() {
    let set = |flags: &str, segments: &str| {
        format!("name: x\npublic: true\nflags:\n{flags}segments:\n  - key: {segments}\n")
    };
    let both = "  - key: p/f.yaml\n  - key: p/g.yaml\n";
    let double = Double::new(&set(both, "seg/s.yaml"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("p/f.yaml", ONE);
    double.put("p/g.yaml", &ONE.replace("one:", "g:"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    double.put(
        "sets/x.yaml",
        &set("  - key: p/f.yaml\n", "seg/missing.yaml"),
    );
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), Some(2), "failed whole: what was served");
    // the file comes back changed and cannot be read, and only a new place reads that
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("p/g.yaml");
    double.put("p/g.yaml", &ONE.replace("one:", "g-again:"));
    double.put("sets/x.yaml", &set(both, "seg/s.yaml"));
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(1), "the dropped content is gone");
    rig.stopped().await;
}

/// What was taken over stands in the way of no other flag set file: one that defines the same name is built as any new
/// one: it serves nothing while its segments cannot be listed (semaphore `resolveLoc`).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_does_not_hold_back_another_file_of_its_name() {
    let double = Double::new(SET, ONE);
    double.put("g.yaml", TWO);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "served");
    double.put(
        "sets/a.yaml",
        "name: x\npublic: true\nflags:\n  - key: g.yaml\nsegments:\n  - prefix: seg/\n",
    );
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/");
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), None, "never without its segments");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets/".to_owned(),
    }]);
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(2), "the earlier file is served");
    rig.stopped().await;
}

/// A flag set `name` with the key `SERVED_KEY` and the one flag file `f.yaml`.
fn keyed(name: &str) -> String {
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(SERVED_KEY)
    )
}

/// A flag set file that takes the API key of a flag set of another place loses, and neither what it served nor what it
/// holds stands in once the winner is gone: its keys changed (semaphore `dropChangedUnserved`).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn what_a_set_of_another_place_holds_while_it_loses_a_claim_never_stands_in() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    // a comment makes the file another size, which is the version of this double
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing stands in under the new key");
    rig.stopped().await;
}

struct ContentOldCase {
    renamed_to: &'static str,
    /// The winner is a file of an earlier place.
    winner_elsewhere: bool,
}

/// A flag set file that changes its keys, loses the claim and names a flag file that does not read keeps nothing, with
/// and without a rename in the same write (semaphore `dropChangedUnserved`).
#[rstest]
#[case::the_same_name(ContentOldCase { renamed_to: "z", winner_elsewhere: false })]
#[case::renamed_in_the_same_write(ContentOldCase { renamed_to: "z-new", winner_elsewhere: false })]
#[case::renamed_lost_to_an_earlier_place(ContentOldCase {
    renamed_to: "z-new",
    winner_elsewhere: true,
})]
#[tokio::test(flavor = "multi_thread")]
async fn content_of_the_old_key_is_dropped_by_a_key_change_that_loses(
    #[case] case: ContentOldCase,
) {
    let set = |name: &str, key: &str, file: &str| with_key(name, key, file);
    let first = Double::new(&set("a", OTHER_KEY, "f.yaml"), ONE);
    let doubles = if case.winner_elsewhere {
        vec![first, Double::new(&set("z", SERVED_KEY, "f.yaml"), ONE)]
    } else {
        first.put("sets/a.yaml", &set("a", OTHER_KEY, "f.yaml"));
        first.put("sets/x.yaml", &set("z", SERVED_KEY, "f.yaml"));
        vec![first]
    };
    let (winner, loser) = match doubles.as_slice() {
        [only] => (only, only),
        [first, second] => (first, second),
        _ => panic!("one or two places"),
    };
    loser.put("g.yaml", ONE);
    let rig = Rig::start(&doubles);
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    loser.put("g.yaml", "one: [");
    // the comment makes the file another size, which is the version of this double
    let moved = set(case.renamed_to, OTHER_KEY, "g.yaml");
    loser.put("sets/x.yaml", &format!("{moved}#\n"));
    rig.all_read(&doubles).await;
    let key = if case.winner_elsewhere {
        "sets/x.yaml"
    } else {
        "sets/a.yaml"
    };
    winner.files().remove(key);
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(
        (rig.serves("z"), rig.serves("z-new"), rig.serves("a")),
        (None, None, None)
    );
    rig.stopped().await;
}

/// The same across sources with the winner removed before the loser's next pass: what the loser holds was never
/// committed under the key it now names, so the key is refused (semaphore `dropChangedUnserved`).
#[rstest]
#[case::the_same_name("the same name", "z")]
#[case::renamed_in_the_same_write("renamed in the same write", "z-new")]
#[tokio::test]
async fn content_of_the_old_key_never_answers_a_winner_that_left_before_the_next_pass(
    #[case] name: &str,
    #[case] renamed_to: &str,
) {
    let winner = Double::new(&with_key("a", OTHER_KEY, "f.yaml"), ONE);
    let loser = Double::new(&with_key("z", SERVED_KEY, "g.yaml"), ONE);
    loser.put("g.yaml", ONE);
    let mut hand = Hand::new(&[Arc::clone(&winner), Arc::clone(&loser)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "{name}: served");
    loser.put("g.yaml", "one: [");
    // the comment makes the file another size, which is the version of this double
    let moved = with_key(renamed_to, OTHER_KEY, "g.yaml");
    loser.put("sets/x.yaml", &format!("{moved}#\n"));
    hand.read(1).await;
    winner.files().remove("sets/x.yaml");
    hand.read(0).await;
    let under_the_key = |hand: &Hand| {
        let snapshot = hand.registry.load();
        let set = snapshot.resolve(&word_of(OTHER_KEY));
        set.map(|set| set.name.clone())
    };
    assert_eq!(under_the_key(&hand), None, "{name}: before a pass");
    hand.read(1).await;
    assert_eq!(under_the_key(&hand), None, "{name}: after a pass");
}

/// The build of a flag set that loses a claim is served as soon as the winner is gone, with its own date: `/info` and
/// the date check of the config sync read it from the snapshot (semaphore `stage.dateOf`).
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_losing_build_is_served_with_its_own_date() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    doubles[1].date("f.yaml", 1_600_000_000);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    let date = || {
        let snapshot = rig.registry.load();
        snapshot.modified().get("z").map(|at| at.as_second())
    };
    assert_eq!(date(), Some(1_600_000_000), "served");
    doubles[1].date("f.yaml", 1_700_000_000);
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    // the later place is not read again: what is served next is what it published while it lost
    rig.hold_pass(&doubles[1]).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z").is_some())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "the losing build");
    assert_eq!(date(), Some(1_700_000_000), "and its date");
    // served now, so it is what a broken flag file leaves in place
    doubles[1].put("f.yaml", "{");
    rig.end_pass(&doubles[1]).await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "what was served stays");
    assert_eq!(date(), Some(1_700_000_000), "with its date");
    rig.stopped().await;
}

struct LostClaimCase {
    /// The second file is of the same place.
    same_place: bool,
    want: [&'static str; 2],
}

/// Semaphore `tellProblem` with `ProblemLost`: one line with the flag set and both files, once until the state changes;
/// the line and the `invalid` entry go with the clash, and a clash that comes back is told again.
#[rstest]
#[case::a_name_of_two_places(LostClaimCase {
    same_place: false,
    want: [
        "c1/sets/x.yaml",
        "is claimed by c0/sets/x.yaml in an earlier source",
    ],
})]
#[case::a_name_of_two_files_of_a_place(LostClaimCase {
    same_place: true,
    want: [
        "c0/sets/y.yaml",
        "is claimed by c0/sets/x.yaml, which comes first by its object key",
    ],
})]
#[tokio::test]
async fn a_lost_claim_is_told_once_until_the_clash_goes(#[case] case: LostClaimCase) {
    const TOLD: &str = "lost a name, API key or public flag key to another file";
    const DUPLICATE: &str = "a flag set name is defined twice";
    let logs = capture_logs();
    let first = Double::new(SET, ONE);
    let mut doubles = vec![Arc::clone(&first)];
    let (clashing, key) = if case.same_place {
        first.put("sets/y.yaml", SET);
        (Arc::clone(&first), "sets/y.yaml")
    } else {
        doubles.push(Double::new(SET, TWO));
        (Arc::clone(&doubles[1]), "sets/x.yaml")
    };
    let rig = Rig::start(&doubles);
    let places = u64::try_from(doubles.len()).unwrap();
    rig.passes(places).await;
    for pass in 1..=3 {
        rig.schedule.tick();
        rig.passes(places.saturating_add(pass)).await;
    }
    assert_eq!(logs.lines_with(TOLD), 1);
    assert_eq!(logs.lines_with(DUPLICATE), 0);
    for text in [case.want[0], case.want[1], "flagSet", "keptPrevious"] {
        assert!(logs.lines_with(text) >= 1, "{text}");
    }
    assert_eq!(rig.status.report().place.invalid_count, 1);

    let file = clashing.files().remove(key);
    assert!(file.is_some());
    rig.tick_until("the entry goes", || {
        rig.status.report().place.invalid.is_empty()
    })
    .await;
    rig.tick_until("serving", || {
        rig.status.readiness() == Readiness::Ready("serving")
    })
    .await;
    assert_eq!(logs.lines_with(TOLD), 1);
    clashing.put(key, SET);
    rig.tick_until("told again", || logs.lines_with(TOLD) == 2)
        .await;
    rig.stopped().await;
}

/// Semaphore `maxProblems`: with more losing files than the bound, the files that were told stay told, and no more
/// are named while they go on losing.
#[rstest]
#[tokio::test]
async fn files_told_of_a_lost_claim_keep_their_places_in_the_bound() {
    const TOLD: &str = "lost a name, API key or public flag key to another file";
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    for i in 0..20 {
        double.put(&format!("sets/z{i:02}.yaml"), SET);
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(logs.lines_with(TOLD), 20, "the bound");
    // these come before the told ones in the order of the losers
    for i in 0..20 {
        double.put(&format!("sets/y{i:02}.yaml"), SET);
    }
    for pass in 2..=4 {
        rig.schedule.tick();
        rig.passes(pass).await;
    }
    assert_eq!(rig.status.report().place.invalid_count, 40, "all lose");
    assert_eq!(logs.lines_with(TOLD), 20, "no file beyond the bound");
    rig.stopped().await;
}

/// A flag set file that loses its API key in one place does not stop the served flag set of the same name of another
/// place from being kept as served: its last good content is what stands in (semaphore `choose`, by file).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_loser_of_the_same_name_does_not_stop_the_served_set_from_being_kept() {
    let other = format!(
        "name: x\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&other, ONE)];
    doubles[0].put("sets/w.yaml", &keyed("w"));
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    assert_eq!(rig.serves("w"), Some(1), "the key of the first place");
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place serves x", || rig.serves("x") == Some(2))
        .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("x"), Some(2), "the last good content");
    rig.stopped().await;
}

/// A flag set that was taken over and is kept unread by a bound hands its content on to the next place.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_kept_unread_hands_its_content_on() {
    const BOTH: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";
    let double = Double::new(BOTH, ONE);
    double.put("g.yaml", &ONE.replace("one", "other"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    double.put(
        "sets/x.yaml",
        "name: x\npublic: true\nflags:\n  - key: /f.yaml\n",
    );
    for prefix in ["sets", "sets/"] {
        let before = *rig.status.subscribe().borrow();
        rig.sources.send_replace(vec![SetSource {
            connection: "c0".to_owned(),
            prefix: prefix.to_owned(),
        }]);
        rig.passes(before.saturating_add(2)).await;
        assert_eq!(rig.serves("x"), Some(2), "kept at {prefix}");
    }
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("f.yaml");
    double.put(
        "g.yaml",
        &TWO.replace("one", "three").replace("two", "four"),
    );
    double.put("sets/x.yaml", BOTH);
    rig.tick_until("the new content of g", || rig.serves("x") != Some(2))
        .await;
    assert_eq!(rig.serves("x"), Some(3), "and the handed-on content of f");
    rig.stopped().await;
}

struct TakenOverCase {
    /// The flag set file at the new place; none: it cannot be read.
    content: Option<&'static str>,
    /// A later place claims the same API key.
    claimed: bool,
    /// The flags behind the key.
    want: usize,
}

/// What was taken over yields its claims while the new place cannot use its flag set file (semaphore `assignClaims`,
/// phase two), and is served, and told as served, while nobody else claims them.
#[rstest]
#[case::an_invalid_file_the_key_claimed_by_a_later_place(TakenOverCase {
    content: Some("{"),
    claimed: true,
    want: 2,
})]
#[case::an_empty_file_the_key_claimed_by_a_later_place(TakenOverCase {
    content: Some(""),
    claimed: true,
    want: 2,
})]
#[case::a_file_that_cannot_be_read_the_key_claimed_by_a_later_place(TakenOverCase {
    content: None,
    claimed: true,
    want: 2,
})]
#[case::an_invalid_file_nobody_else_claims_the_key(TakenOverCase {
    content: Some("{"),
    claimed: false,
    want: 1,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_yields_while_its_file_cannot_be_used(#[case] case: TakenOverCase) {
    let mut doubles = vec![Double::new(&keyed("x"), ONE)];
    if case.claimed {
        doubles.push(Double::new(&keyed("z"), TWO));
    }
    let rig = Rig::start(&doubles);
    rig.passes(u64::try_from(doubles.len()).unwrap()).await;
    let key = word_of(SERVED_KEY);
    let behind = || rig.registry.load().resolve(&key).map(|set| set.flags.len());
    assert_eq!(behind(), Some(1), "served");
    match case.content {
        Some(content) => doubles[0].put("sets/x.yaml", content),
        None => doubles[0]
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push("sets/x.yaml"),
    }
    let before = *rig.status.subscribe().borrow();
    let sources = (0..doubles.len()).map(|at| SetSource {
        connection: format!("c{at}"),
        prefix: if at == 0 { "sets" } else { "sets/" }.to_owned(),
    });
    rig.sources.send_replace(sources.collect());
    // the change publishes once, then the new place and each place that stays publish a pass each, in any order: the
    // report is ahead of what is served until its pass is told, so wait for all of them, not for what it says
    rig.passes(
        before
            .saturating_add(1)
            .saturating_add(u64::try_from(doubles.len()).unwrap()),
    )
    .await;
    assert_eq!(behind(), Some(case.want), "the key");
    let kept: Vec<bool> = rig
        .status
        .report()
        .place
        .invalid
        .iter()
        .filter(|file| file.file == "c0/sets/x.yaml")
        .map(|file| file.kept_previous)
        .collect();
    assert_eq!(kept, [true], "told as kept");
    rig.stopped().await;
}

struct RefusalAnotherCase {
    broken: &'static str,
}

/// A refusal that another flag set of the pass stored for a flag file does not hide the content that was taken over.
#[rstest]
#[case::the_shared_file_is_not_yaml(RefusalAnotherCase { broken: "{" })]
#[case::the_shared_file_is_not_a_map_of_flags(RefusalAnotherCase { broken: "- a\n" })]
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_of_another_set_does_not_hide_the_taken_over_content(
    #[case] case: RefusalAnotherCase,
) {
    let double = Double::new(
        "name: x\npublic: true\nflags:\n  - key: p/f.yaml\n  - key: p/g.yaml\n",
        ONE,
    );
    double.put("p/f.yaml", ONE);
    double.put("p/g.yaml", &ONE.replace("one:", "g:"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    double.put(
        "sets/a.yaml",
        "name: a\npublic: true\nflags:\n  - key: p/g.yaml\n",
    );
    double.put("p/g.yaml", case.broken);
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(2), "first");
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(rig.serves("x"), Some(2), "later");
    rig.stopped().await;
}

struct UnknownFieldsCase {
    /// The flag file and the flag set file change while the sources change.
    change: &'static [(&'static str, &'static str)],
    /// How many lines say that the unknown fields are cleared.
    want: usize,
}

/// The unknown fields go with the content that is taken over: they are not told as cleared while they are served.
#[rstest]
#[case::an_unchanged_file(UnknownFieldsCase { change: &[], want: 0 })]
#[case::a_flag_set_file_that_is_not_usable_at_the_new_place(UnknownFieldsCase {
    change: &[("sets/x.yaml", "{")],
    want: 0,
})]
#[case::the_field_leaves_the_file(UnknownFieldsCase { change: &[("f.yaml", ONE)], want: 1 })]
#[tokio::test]
async fn unknown_fields_go_with_what_is_taken_over(#[case] case: UnknownFieldsCase) {
    let logs = capture_logs();
    let double = Double::new(SET, &format!("{ONE}  nope: 1\n"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(logs.lines_with("unknown fields in flag files"), 1, "told");
    for (key, text) in case.change {
        double.put(key, text);
    }
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(
        logs.lines_with("unknown fields cleared"),
        case.want,
        "cleared"
    );
    rig.stopped().await;
}

struct SegmentsPrefixCase {
    /// The prefix is listed once before it fails.
    built: bool,
}

/// A segments prefix that cannot be listed is told, in the log and on `/info`, as a flag prefix is.
#[rstest]
#[case::it_never_listed(SegmentsPrefixCase { built: false })]
#[case::it_fails_after_the_flag_set_was_built(SegmentsPrefixCase { built: true })]
#[tokio::test]
async fn a_segments_prefix_that_cannot_be_listed_is_told(#[case] case: SegmentsPrefixCase) {
    let logs = capture_logs();
    let double = Double::new(&format!("{SET}segments:\n  - prefix: seg/\n"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let deny = || *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/");
    if !case.built {
        deny();
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    if case.built {
        deny();
        rig.schedule.tick();
        rig.passes(2).await;
    }
    assert_eq!(
        rig.status.report().place.incomplete,
        [IncompleteSource {
            source: "c0/seg/".to_owned(),
            code: "unavailable",
            detail: "the store refuses the object (denied)".to_owned(),
        }],
        "/info"
    );
    // semaphore's line with its fields
    assert_eq!(
        (
            logs.lines_with(
                "flag data: a source could not be listed, its flag sets stay as they are"
            ),
            logs.lines_with("source=c0/seg/ reason=\"unavailable\" detail="),
        ),
        (1, 1),
        "log: {}",
        logs.text()
    );
    rig.stopped().await;
}

/// The count of the rejected flags is of one build: what an abandoned pass had counted is not added to the next.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_pass_leaves_no_rejected_count_behind() {
    let asks = format!(
        "{ONE}asks:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  spanAttributes: {{requestHeaders: [x-team]}}\n"
    );
    let double = Double::new(
        "name: x\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n",
        &asks,
    );
    double.put("g.yaml", &ONE.replace("one:", "g:"));
    *double
        .hang_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let rig = Rig::start(&[Arc::clone(&double)]);
    double.parked().await;
    rig.bound.tick();
    rig.passes(1).await;
    rig.tick_until("the place is read", || rig.serves("x") == Some(2))
        .await;
    let rejected: Vec<_> = rig
        .status
        .report()
        .sets
        .iter()
        .map(|set| set.rejected)
        .collect();
    assert_eq!(rejected, [1]);
    rig.stopped().await;
}

/// A segments file that a taken-over flag set serves and that has not changed stays listed on `/info`.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_segments_file_stays_listed() {
    let double = Double::new(
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
        ONE,
    );
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let listed = || {
        rig.status
            .report()
            .place
            .objects
            .iter()
            .map(|object| object.name.clone())
            .collect::<Vec<_>>()
    };
    let before = listed();
    assert!(
        before.iter().any(|name| name.starts_with("s-")),
        "{before:?}"
    );
    let passes = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(passes.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(passes.saturating_add(3)).await;
    assert_eq!(listed(), before);
    rig.stopped().await;
}

struct BuildNotCase {
    // the edit that drops the segments file
    edit: &'static str,
}

/// `/info` keeps naming the segments file of a set after a build that drops it is not served.
#[rstest]
#[case::the_flags_are_not_usable(BuildNotCase {
    edit: "name: x\npublic: true\nflags:\n  - key: gone.yaml\n",
})]
#[case::the_api_keys_are_not_valid(BuildNotCase {
    edit: "name: x\napiKeys: [set-d, set-d]\nflags:\n  - key: f.yaml\n",
})]
// revoked (semaphore keeps the files' last good content for the file that is fixed, `unit.good`)
#[case::an_api_key_is_empty(BuildNotCase {
    edit: "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n",
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_build_that_is_not_served_keeps_the_segments_file_listed(#[case] case: BuildNotCase) {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let listed = || {
        rig.status
            .report()
            .place
            .objects
            .iter()
            .map(|object| (object.kind.word(), object.key.clone()))
            .filter(|(kind, _)| *kind == "segments")
            .collect::<Vec<_>>()
    };
    let before = listed();
    assert_eq!(before.len(), 1, "first load");
    double.put("sets/x.yaml", case.edit);
    rig.schedule.tick();
    rig.passes(2).await;
    double.put("sets/x.yaml", SEGMENTED);
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(listed(), before, "the listing fails");
    assert_eq!(rig.serves("x"), Some(1), "served");
    rig.stopped().await;
}

/// The segments kept through a revocation are those of the revoked file's flag set: once another file has had the name,
/// the fixed file is not given what that one built.
#[rstest]
#[tokio::test]
async fn a_fixed_file_is_not_given_the_segments_of_another_file_of_its_name() {
    let set = |segments: &str| {
        format!("name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: {segments}\n")
    };
    let double = Double::new(&set("seg/s.yaml"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("seg/t.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n",
    );
    double.put("sets/y.yaml", &set("seg/t.yaml"));
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), Some(1), "the other file");
    double.put("sets/x.yaml", &set("seg/s.yaml"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    let report = rig.status.report();
    let other: Vec<&str> = report
        .place
        .objects
        .iter()
        .filter(|object| object.key == "seg/t.yaml")
        .map(|object| object.key.as_str())
        .collect();
    assert!(
        other.is_empty(),
        "the segments of the other file: {other:?}"
    );
    rig.stopped().await;
}

/// semaphore `unit.good`: a file that is fixed after its keys revoked it keeps its segments while their entry cannot
/// be listed, and so does the saved copy of it: a relay restored from the copy with the store down serves them.
#[rstest]
#[tokio::test]
async fn the_saved_copy_of_a_fixed_file_keeps_its_segments() {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let cache = |restores| Saved {
        names: watch::Sender::default(),
        records: watch::Sender::default(),
        restores,
    };
    let segments = |records: &[Arc<SetRecord>]| {
        records
            .iter()
            .flat_map(|record| &record.objects)
            .filter(|object| object.segments)
            .map(|object| object.key.clone())
            .collect::<Vec<_>>()
    };
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let saving = cache(Vec::new());
    let records = saving.records.clone();
    let rig = Rig::start_cached(&[Arc::clone(&double)], &[0], Some(saving));
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), None, "revoked");
    // the revocation is not forgotten when the next version is refused for something else
    double.put("sets/x.yaml", "name: [\n");
    rig.schedule.tick();
    rig.passes(3).await;
    double.put("sets/x.yaml", SEGMENTED);
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(rig.serves("x"), Some(1), "fixed");
    // the stop writes the copy of what is served last
    rig.stopped().await;
    let saved = records.borrow().clone();
    assert_eq!(segments(&saved), ["seg/s.yaml"], "the copy");

    let down = Double::new(SEGMENTED, ONE);
    down.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_cached(&[down], &[0], Some(cache(saved)));
    rig.tick_until("the copy is served", || rig.serves("x") == Some(1))
        .await;
    let provided = rig
        .registry
        .load()
        .sets()
        .any(|set| set.name == "x" && set.segments.is_some());
    assert!(provided, "served with its segments");
    rig.stopped().await;
}

/// The provider that is kept for a fixed file was built in the order of the entries before the revocation, so the
/// saved copy lists the segments files in that order, also when the fixed file names them in another one.
#[rstest]
#[tokio::test]
async fn the_saved_copy_of_a_fixed_file_keeps_the_build_order_of_its_segments() {
    let set = |first: &str, second: &str| {
        format!(
            "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: {first}\n  - key: {second}\n"
        )
    };
    let double = Double::new(&set("seg/s.yaml", "seg/t.yaml"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("seg/t.yaml", SEGMENTS);
    let saving = Saved {
        names: watch::Sender::default(),
        records: watch::Sender::default(),
        restores: Vec::new(),
    };
    let records = saving.records.clone();
    let rig = Rig::start_cached(&[Arc::clone(&double)], &[0], Some(saving));
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    double.put("sets/x.yaml", &set("seg/t.yaml", "seg/s.yaml"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("x"), Some(1), "fixed");
    rig.stopped().await;
    let saved = records.borrow().clone();
    let order: Vec<&str> = saved
        .iter()
        .flat_map(|record| &record.objects)
        .filter(|object| object.segments)
        .map(|object| object.key.as_str())
        .collect();
    assert_eq!(order, ["seg/s.yaml", "seg/t.yaml"]);
}

/// A public flag set of the saved copy is served at once, so it is named then: the first pass may take it away.
#[rstest]
#[tokio::test]
async fn a_restored_public_flag_set_that_the_first_pass_removes_is_named() {
    const TOLD: &str = "flag set is served without an API key (public)";
    let cache = |records, restores| Saved {
        names: watch::Sender::default(),
        records,
        restores,
    };
    let records = watch::Sender::default();
    let saving = cache(records.clone(), Vec::new());
    let rig = Rig::start_cached(&[Double::new(SET, ONE)], &[0], Some(saving));
    rig.passes(1).await;
    rig.stopped().await;
    let saved = records.borrow().clone();

    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    let logs = capture_logs();
    let restoring = cache(watch::Sender::default(), saved);
    let rig = Rig::start_cached(&[double], &[0], Some(restoring));
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), None, "removed");
    assert_eq!(logs.lines_with(TOLD), 1, "{}", logs.text());
    rig.stopped().await;
}

struct FixedFileCase {
    /// What happens between the revocation and the fix.
    other_file: bool,
    /// The first fixed version comes with a flag file that does not parse.
    flags_break: bool,
}

/// A revoked file keeps the segments it served until it serves again: also when the first fixed version of it cannot
/// be served, and when another file has had its flag set name in between.
#[rstest]
#[case::the_first_fix_is_not_served(FixedFileCase { other_file: false, flags_break: true })]
#[case::another_file_had_the_name(FixedFileCase { other_file: true, flags_break: false })]
#[tokio::test]
async fn a_fixed_file_has_its_own_segments_until_it_serves_again(#[case] case: FixedFileCase) {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    const REVOKED: &str = "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n";
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("seg/t.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put("sets/x.yaml", REVOKED);
    if case.other_file {
        double.put("sets/y.yaml", &SEGMENTED.replace("seg/s", "seg/t"));
    }
    rig.schedule.tick();
    rig.passes(2).await;
    let mut passes = 2_u64;
    if case.other_file {
        assert_eq!(rig.serves("x"), Some(1), "the other file");
        double.files().remove("sets/y.yaml");
        rig.schedule.tick();
        passes = passes.saturating_add(1);
        rig.passes(passes).await;
    }
    assert_eq!(rig.serves("x"), None, "revoked");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    double.put("sets/x.yaml", SEGMENTED);
    if case.flags_break {
        double.put("f.yaml", "{");
        rig.schedule.tick();
        passes = passes.saturating_add(1);
        rig.passes(passes).await;
        assert_eq!(rig.serves("x"), None, "not servable");
        double.put("f.yaml", TWO);
    }
    // the second of these passes finds the set served, and keeps its segments as any served set does
    for _ in 0..2 {
        rig.schedule.tick();
        passes = passes.saturating_add(1);
        rig.passes(passes).await;
    }
    let flags = if case.flags_break { 2 } else { 1 };
    assert_eq!(rig.serves("x"), Some(flags), "fixed");
    let listed: Vec<String> = rig
        .status
        .report()
        .place
        .objects
        .iter()
        .filter(|object| object.kind.word() == "segments")
        .map(|object| object.key.clone())
        .collect();
    assert_eq!(listed, ["seg/s.yaml"]);
    rig.stopped().await;
}

struct LosingBuildCase {
    /// The later place takes the key of the earlier one, else the earlier one takes the name of the later.
    keys_change: bool,
    want: Option<usize>,
}

/// The build of a flag set that loses a claim is not handed to the place that replaces its own, as nobody was served it.
/// What was served before the loss is handed over (semaphore `lastGood` stays with the file), unless the loss came with
/// a change of the keys: then nothing is (semaphore `dropChangedUnserved`).
#[rstest]
#[case::a_lost_name_what_was_served_before_the_loss_never_the_losing_build(LosingBuildCase {
    keys_change: false,
    want: Some(1),
})]
#[case::a_lost_key_after_a_key_change_nothing(LosingBuildCase { keys_change: true, want: None })]
#[tokio::test(flavor = "multi_thread")]
async fn a_losing_build_is_not_taken_over_by_a_new_place(#[case] case: LosingBuildCase) {
    let z = with_key("z", OTHER_KEY, "f.yaml");
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    // the comment makes a file another size, which is the version of this double
    if case.keys_change {
        doubles[1].put("f.yaml", TWO);
        doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    } else {
        doubles[0].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    }
    rig.tick_until("the later place loses", || {
        read_by(&rig, OTHER_KEY).is_none()
    })
    .await;
    doubles[1].put("f.yaml", TWO);
    rig.all_read(&doubles).await;
    doubles[1].put("f.yaml", "{");
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![
        SetSource {
            connection: "c0".to_owned(),
            prefix: "sets/".to_owned(),
        },
        SetSource {
            connection: "c1".to_owned(),
            prefix: "sets".to_owned(),
        },
    ]);
    rig.passes(before.saturating_add(2)).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

/// A flag set that only ever lost a claim was never served, so a broken flag file leaves nothing for it to serve once
/// the winner is gone (semaphore `lastGood` takes nothing of a loser).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_set_that_only_ever_lost_is_not_served_from_what_it_loaded() {
    let other = format!(
        "name: y\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&other, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    // z takes the place of y with the key of x: nothing ever served it
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place loses", || rig.serves("y").is_none())
        .await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "the earlier place has the key");
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.serves("x").is_none())
        .await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing was ever served for z");
    rig.stopped().await;
}

/// A claim that is released while the losing lane is in a pass, with a flag file that it cannot use, serves the build
/// that had lost, and the pass does not take it back: what was served is what stays.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_released_while_its_lane_is_in_a_pass_stays_served() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    doubles[1].put("f.yaml", "{");
    doubles[1].block.store(true, Ordering::SeqCst);
    // tick until it was the later place, which then is inside a pass and has read no flag file
    loop {
        let before = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[1].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z").is_some())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "the build that had lost");
    let before = *rig.status.subscribe().borrow();
    doubles[1].let_go();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(rig.serves("z"), Some(2), "the pass does not take it back");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "and it is what was served");
    rig.stopped().await;
}

/// A build released while its lane is in a pass that no longer lists its flag set file is not kept: the file coming back
/// with nothing usable does not serve the content from before it was removed.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_released_by_a_pass_without_its_file_is_not_kept() {
    let z = format!("{}#\n", keyed("z"));
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&keyed("w"), ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &z);
    // the later place has the key of the earlier one: it loses, and holds what it built
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    rig.all_read(&doubles).await;
    doubles[1].block.store(true, Ordering::SeqCst);
    loop {
        let before = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[1].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z") == Some(2))
        .await;
    doubles[1].files().remove("sets/x.yaml");
    let before = *rig.status.subscribe().borrow();
    doubles[1].let_go();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(rig.serves("z"), None, "its file is gone");
    doubles[1].put("f.yaml", "{");
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing from before the removal");
    rig.stopped().await;
}

/// A flag set file renamed while its segments file is not valid serves nothing, and is not told as kept.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_with_broken_segments_is_not_told_as_kept() {
    let set = "name: z\npublic: true\nflags:\n  - key: f.yaml\n";
    let double = Double::new(set, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    double.put("s.yaml", "{");
    double.put("sets/y.yaml", &format!("{set}segments:\n  - key: s.yaml\n"));
    double.files().remove("sets/x.yaml");
    rig.all_read(std::slice::from_ref(&double)).await;
    assert_eq!(rig.serves("z"), None, "nothing is served");
    let kept: Vec<bool> = rig
        .status
        .report()
        .place
        .invalid
        .iter()
        .filter(|file| file.file == "c0/sets/y.yaml")
        .map(|file| file.kept_previous)
        .collect();
    assert_eq!(kept, [false], "told as not kept");
    rig.stopped().await;
}

struct LoserServesCase {
    /// The losing flag set and the winner; `$KEY` is the loser's own API key, `$OTHER` another one.
    loser: &'static str,
    winner: &'static str,
    /// The flag files of the loser while it loses, when its definition changes then.
    losing: Option<&'static str>,
    same_place: bool,
    /// The flags of the loser once the winner is gone; none when it serves nothing.
    want: Option<usize>,
}

const OWN_SET: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";

const PUBLIC_LOSER_SET: &str = "name: z\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";

/// A lost name or public flag key is a lost claim like a lost API key, also between two flag sets of one place: once the
/// winner is gone and the flag file cannot be used, the loser serves what it served before the loss, whatever its
/// definition said while it lost (semaphore `choose`, `serveLastGood`).
#[rstest]
#[case::a_name_to_another_place(LoserServesCase {
    loser: OWN_SET,
    winner: "name: z\napiKeys: [$OTHER]\nflags:\n  - key: w.yaml\n",
    losing: None,
    same_place: false,
    want: Some(2),
})]
#[case::a_name_in_one_place(LoserServesCase {
    loser: OWN_SET,
    winner: "name: z\napiKeys: [$OTHER]\nflags:\n  - key: w.yaml\n",
    losing: None,
    same_place: true,
    // each file keeps its own content: the loser's, never the winner's flags under the loser's key
    want: Some(2),
})]
#[case::an_api_key_in_one_place(LoserServesCase {
    loser: OWN_SET,
    winner: "name: w\napiKeys: [$KEY]\nflags:\n  - key: w.yaml\n",
    losing: None,
    same_place: true,
    want: Some(2),
})]
#[case::a_public_flag_key_to_another_place(LoserServesCase {
    loser: PUBLIC_LOSER_SET,
    winner: "name: w\npublic: true\nflags:\n  - key: w.yaml\n",
    losing: None,
    same_place: false,
    want: Some(2),
})]
#[case::a_file_that_the_losing_definition_leaves_out(LoserServesCase {
    loser: OWN_SET,
    winner: "name: w\napiKeys: [$KEY]\nflags:\n  - key: w.yaml\n",
    losing: Some("name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
    same_place: false,
    // the whole content from before the loss, the file that was left out included
    want: Some(2),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_loser_serves_the_content_from_before_the_loss(#[case] case: LoserServesCase) {
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let other = ONE.replace("one", "other");
    let loser = Double::new(&text(case.loser), ONE);
    loser.put("g.yaml", &other);
    let first = Double::new("name: y\npublic: true\nflags:\n  - key: y.yaml\n", ONE);
    first.put("y.yaml", &ONE.replace("one", "y"));
    let doubles = if case.same_place {
        vec![Arc::clone(&loser)]
    } else {
        vec![Arc::clone(&first), Arc::clone(&loser)]
    };
    let winner = Arc::clone(&doubles[0]);
    let rig = Rig::start(&doubles);
    rig.passes(u64::try_from(doubles.len()).unwrap_or_default())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "served");
    // the winner is the smaller object key, for a winner in the same place
    // its flag key is one of the loser's, which two public flag sets claim
    winner.put("w.yaml", ONE);
    winner.put("sets/a.yaml", &text(case.winner));
    // the claim is taken before the loser changes: what it holds from here on is never served
    rig.all_read(&doubles).await;
    loser.put("g.yaml", &other.replace("other", "changed"));
    loser.put("f.yaml", TWO);
    if let Some(losing) = case.losing {
        loser.put("sets/x.yaml", &text(losing));
    }
    rig.all_read(&doubles).await;
    loser.put("f.yaml", "{");
    loser.put("g.yaml", "{");
    rig.all_read(&doubles).await;
    winner.files().remove("sets/a.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

/// A lane that finishes before an earlier place has published its claim is served until it does, so what it served then
/// is what it keeps.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_served_before_an_earlier_place_claims_is_kept() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    // the earlier place is inside a pass that will find the claim
    doubles[0].block.store(true, Ordering::SeqCst);
    loop {
        let before = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[0].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place serves", || rig.serves("z") == Some(2))
        .await;
    doubles[0].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[0].let_go();
    rig.tick_until("the earlier place has the name", || {
        rig.serves("z") == Some(1)
    })
    .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "what was served before the loss");
    rig.stopped().await;
}

/// One thing that a pass holds from before a loss.
struct Overlap {
    /// The entries of the losing flag set.
    entries: &'static str,
    /// The files of the losing place at the start, and the ones that change while it loses.
    first: Vec<(&'static str, String)>,
    newer: Vec<(&'static str, String)>,
    /// What the running pass cannot use: a flag file that is not valid, or a prefix that cannot be listed.
    broken: Option<&'static str>,
    denied: Option<&'static str>,
    /// Whether the losing flag set serves the newer content.
    is_newer: fn(&Rig) -> bool,
}

/// `flags` under two other flag keys.
fn under_other_keys(flags: &str) -> String {
    flags.replace("one:", "other:").replace("two:", "more:")
}

/// A pass that was running when the claim was released does not know what the release served: none of what it holds
/// from before the loss replaces that, whether it is a flag file, a flag file listing or a segment provider.
#[rstest]
#[case::a_flag_file(Overlap {
    entries: "flags:\n  - key: f.yaml\n  - key: g.yaml\n",
    first: vec![("g.yaml", under_other_keys(ONE))],
    newer: vec![
        ("f.yaml", TWO.to_owned()),
        ("g.yaml", under_other_keys(TWO)),
    ],
    broken: Some("f.yaml"),
    denied: None,
    is_newer: |rig| rig.serves("z") == Some(4),
})]
#[case::a_flag_file_listing(Overlap {
    entries: "flags:\n  - prefix: fl/\n",
    first: vec![("fl/f.yaml", ONE.to_owned())],
    newer: vec![("fl/g.yaml", under_other_keys(ONE))],
    broken: None,
    denied: Some("fl/"),
    is_newer: |rig| rig.serves("z") == Some(2),
})]
#[case::a_segment_provider(Overlap {
    entries: "flags:\n  - key: f.yaml\nsegments:\n  - prefix: seg/\n",
    first: vec![("seg/s.yaml", SEGMENTS.replace("name: s", "name: before"))],
    newer: vec![("seg/s.yaml", SEGMENTS.to_owned())],
    broken: None,
    denied: Some("seg/"),
    is_newer: |rig| rig.segmented("z"),
})]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_that_overlaps_a_release_puts_no_older_content_back(#[case] case: Overlap) {
    let z = format!(
        "name: z\napiKeys: [{}]\n{}",
        word_of(OTHER_KEY),
        case.entries
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    for (key, text) in &case.first {
        doubles[1].put(key, text);
    }
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    doubles[0].put("w.yaml", &three);
    doubles[0].put(
        "sets/x.yaml",
        &format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml")),
    );
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    rig.all_read(&doubles).await;
    for (key, text) in &case.newer {
        doubles[1].put(key, text);
    }
    rig.all_read(&doubles).await;
    if let Some(file) = case.broken {
        doubles[1].put(file, "{");
    }
    *doubles[1]
        .denied
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.denied;
    doubles[1].block.store(true, Ordering::SeqCst);
    loop {
        let before = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[1].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || (case.is_newer)(&rig))
        .await;
    let before = *rig.status.subscribe().borrow();
    doubles[1].let_go();
    rig.passes(before.saturating_add(1)).await;
    assert!((case.is_newer)(&rig), "the pass that overlapped");
    rig.all_read(&doubles).await;
    assert!((case.is_newer)(&rig), "the passes after it");
    rig.stopped().await;
}

struct CutPassCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
    /// How the read of the changed flag set file fails in the cut pass, when it does.
    set_file: Option<fn() -> SourceError>,
    want: Option<usize>,
}

/// A pass that the request limit cuts keeps the last full read of a losing flag set: once the winner goes, that read
/// is served, as semaphore serves the last version it read in full.
#[rstest]
#[case::a_set_that_was_served(CutPassCase { served: true, set_file: None, want: Some(2) })]
#[case::a_set_that_was_never_served(CutPassCase { served: false, set_file: None, want: Some(2) })]
#[case::served_and_the_set_file_read_is_throttled(CutPassCase {
    served: true,
    set_file: Some(|| SourceError::Throttled),
    want: Some(2),
})]
#[case::never_served_and_the_set_file_read_is_throttled(CutPassCase {
    served: false,
    set_file: Some(|| SourceError::Throttled),
    want: Some(2),
})]
#[case::served_the_set_file_read_failed(CutPassCase {
    served: true,
    set_file: Some(|| SourceError::failed("down")),
    want: Some(1),
})]
#[case::never_served_the_set_file_read_failed(CutPassCase {
    served: false,
    set_file: Some(|| SourceError::failed("down")),
    want: None,
})]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_pass_keeps_the_last_full_read_of_a_losing_set(#[case] case: CutPassCase) {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    let winner = format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml"));
    let first = if case.served {
        keyed("x")
    } else {
        winner.clone()
    };
    let doubles = [Double::new(&first, ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", &three);
    // the set that was never served comes only once the winner has the name
    if !case.served {
        doubles[1].files().remove("sets/x.yaml");
    }
    let rig = Rig::start(&doubles);
    rig.all_read(&doubles).await;
    doubles[0].put("sets/x.yaml", &winner);
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    doubles[1].put("f.yaml", TWO);
    rig.all_read(&doubles).await;
    // the next version is not read: the request limit cuts the pass. Every change comes while the pass of that place is
    // held in its listing: a pass that is cut keeps its listing for the next ones, so a flag set file that changed
    // after it is not read
    rig.hold_pass(&doubles[1]).await;
    *doubles[1]
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
    doubles[1].put("f.yaml", &three);
    if case.set_file.is_some() {
        *doubles[1]
            .set_fails
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = case.set_file;
        doubles[1].put("sets/x.yaml", &format!("{z}#\n"));
    }
    doubles[1].let_go();
    // the request limit then holds the listing of that place back too: only the winner's place is waited for
    rig.read_failed(&doubles[1]).await;
    rig.all_read(&doubles[..1]).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles[..1]).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

struct RefusedFileCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
    want: Option<usize>,
}

/// A flag set file that is refused while its set loses a claim publishes nothing that was read while losing: once the
/// winner goes, the set serves what it served before the loss, and a set that was never served serves nothing
/// (semaphore `assignClaims`: a refused file has no current version, so only its last good one stands).
#[rstest]
#[case::a_set_that_was_served(RefusedFileCase { served: true, want: Some(1) })]
#[case::a_set_that_was_never_served(RefusedFileCase { served: false, want: None })]
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_file_of_a_losing_set_serves_nothing_read_while_losing(
    #[case] case: RefusedFileCase,
) {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    let winner = format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml"));
    let first = if case.served {
        keyed("x")
    } else {
        winner.clone()
    };
    let doubles = [Double::new(&first, ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", &three);
    // the set that was never served comes only once the winner has the name
    if !case.served {
        doubles[1].files().remove("sets/x.yaml");
    }
    let rig = Rig::start(&doubles);
    rig.all_read(&doubles).await;
    doubles[0].put("sets/x.yaml", &winner);
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    doubles[1].put("f.yaml", TWO);
    rig.all_read(&doubles).await;
    // a leading slash is refused
    doubles[1].put("sets/x.yaml", &z.replace("key: f.yaml", "key: /f.yaml"));
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

/// A failed pass says again what its lane delivered last. A build that was served and committed since is not told as
/// one that no merge has served: a new place takes over that build, not what was served before it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_pass_after_a_commit_hands_on_what_was_served() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", &three);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the newer content is served", || rig.serves("z") == Some(2))
        .await;
    // the later place is held inside its next pass, and a winner claims the name meanwhile
    rig.hold_pass(&doubles[1]).await;
    doubles[0].put(
        "sets/x.yaml",
        &format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml")),
    );
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    // the held pass fails: released into a panic, so no tick of the bound that both places share is needed
    doubles[1].block.store(false, Ordering::SeqCst);
    doubles[1].panics.store(true, Ordering::SeqCst);
    rig.end_pass(&doubles[1]).await;
    doubles[1].panics.store(false, Ordering::SeqCst);
    // the new place hangs in its first listing
    doubles[1].hang.store(true, Ordering::SeqCst);
    let held = *doubles[1].parked.borrow();
    // a new place for the second source, which never reads it
    rig.sources.send_replace(vec![
        SetSource {
            connection: "c0".to_owned(),
            prefix: "sets/".to_owned(),
        },
        SetSource {
            connection: "c1".to_owned(),
            prefix: "sets".to_owned(),
        },
    ]);
    let mut parked = doubles[1].parked.subscribe();
    let taken_over = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n > held))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(taken_over, "the new place reads");
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.serves("z") != Some(3))
        .await;
    assert_eq!(rig.serves("z"), Some(2), "what was served last");
    rig.stopped().await;
}

/// The words of a third API key.
const THIRD_KEY: &str = "third caller";

impl Rig {
    /// Tick until two flag file reads of `double` failed: a lane delivers a pass before it starts the next one, so the
    /// first pass that a failure cut has then been told.
    async fn read_failed(&self, double: &Double) {
        self.tick_until("a read failed", || {
            double.failed_reads.load(Ordering::SeqCst) > 1
        })
        .await;
    }

    /// Tick until the pass of the place of `double` is inside its listing, and hold it there.
    async fn hold_pass(&self, double: &Double) {
        double.block.store(true, Ordering::SeqCst);
        loop {
            let before = *self.status.subscribe().borrow();
            self.schedule.tick();
            tokio::select! {
                () = double.parked() => break,
                () = self.passes(before.saturating_add(1)) => {}
            }
        }
    }

    /// Let the held pass of `double` end.
    async fn end_pass(&self, double: &Double) {
        let before = *self.status.subscribe().borrow();
        double.let_go();
        self.passes(before.saturating_add(1)).await;
    }

    /// Tick until the place of each double has ended a pass that started after this call: it listed twice more, and a
    /// lane starts a pass only once the one before is delivered. A count of passes alone may all be of one place.
    async fn all_read(&self, doubles: &[Arc<Double>]) {
        let want: Vec<u64> = doubles
            .iter()
            .map(|d| d.lists().saturating_add(2))
            .collect();
        self.tick_until("every place read", || {
            doubles
                .iter()
                .zip(&want)
                .all(|(d, want)| d.lists() >= *want)
        })
        .await;
    }
}

/// A flag set `name` with the key `key` (its words) and the one flag file `file`.
fn with_key(name: &str, key: &str, file: &str) -> String {
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: {file}\n",
        word_of(key)
    )
}

/// A place whose winner `z` has the name, three flags and the key `SERVED_KEY`.
fn winner_of_z() -> Arc<Double> {
    let winner = Double::new(&with_key("z", SERVED_KEY, "w.yaml"), ONE);
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    winner.put("w.yaml", &three);
    winner
}

struct ChildFileCase {
    /// The entries of the first and of the second flag set file.
    first: &'static str,
    second: &'static str,
    /// The shared child file that is broken.
    child: &'static str,
    /// The flags the second file serves once the first one is gone.
    want: Option<usize>,
}

/// Two flag set files of one place may name one flag set and one child file. What one of them was served with never
/// stands in for a child file that the other cannot use: its API keys would get the flags or segments of the first.
#[rstest]
#[case::a_flag_file(ChildFileCase {
    first: "flags:\n  - key: f.yaml\n",
    second: "flags:\n  - key: f.yaml\n  - key: g.yaml\n",
    child: "f.yaml",
    want: Some(1),
})]
#[case::a_segments_file(ChildFileCase {
    first: "flags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
    second: "flags:\n  - key: g.yaml\nsegments:\n  - key: seg/s.yaml\n",
    child: "seg/s.yaml",
    want: None,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_child_file_never_stands_in_for_another_flag_set_file(#[case] case: ChildFileCase) {
    let set = |key: &str, entries: &str| format!("name: z\napiKeys: [{}]\n{entries}", word_of(key));
    let double = Double::new(&set(SERVED_KEY, case.second), ONE);
    double.put("sets/a.yaml", &set(OTHER_KEY, case.first));
    double.put("g.yaml", &ONE.replace("one:", "other:"));
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert!(rig.serves("z").is_some(), "the first file");
    double.put(case.child, "{");
    rig.all_read(&[Arc::clone(&double)]).await;
    double.files().remove("sets/a.yaml");
    rig.all_read(&[Arc::clone(&double)]).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

/// A build that loses a claim keeps its own segment provider: once it is served, a later listing that fails keeps that
/// one, not one that an overlapping pass made and never served.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_build_keeps_its_own_segment_provider() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\nsegments:\n  - prefix: seg/\n",
        word_of(OTHER_KEY)
    );
    let doubles = [winner_of_z(), Double::new(&z, ONE)];
    doubles[1].files().remove("sets/x.yaml");
    doubles[1].put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    doubles[1].put("f.yaml", "{");
    doubles[1].put("seg/s.yaml", &SEGMENTS.replace("name: s", "name: before"));
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.segmented("z"))
        .await;
    rig.end_pass(&doubles[1]).await;
    *doubles[1]
        .denied
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("seg/");
    doubles[1].put("f.yaml", TWO);
    for _ in 0..3 {
        let next = rig.status.subscribe().borrow().saturating_add(1);
        rig.schedule.tick();
        rig.passes(next).await;
    }
    // semaphore keeps the last good version while a prefix cannot be listed: the new flags wait for the listing
    assert_eq!(rig.serves("z"), Some(1), "the version that was served");
    assert!(
        rig.segmented("z"),
        "the segments of the build that was served"
    );
    *doubles[1]
        .denied
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until("the new flags are served", || rig.serves("z") == Some(2))
        .await;
    rig.stopped().await;
}

/// A release during a pass gives the losing set its content back, not its turn: a flag set file that the pass found
/// invalid still yields its API key to a readable one.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_during_a_pass_leaves_an_invalid_file_yielding() {
    let doubles = [
        Double::new(&keyed("x"), ONE),
        Double::new(&with_key("z", OTHER_KEY, "f.yaml"), ONE),
        Double::new(&keyed("v"), ONE),
    ];
    let rig = Rig::start(&doubles);
    rig.passes(3).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the second place loses", || rig.serves("z").is_none())
        .await;
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    doubles[1].put("sets/x.yaml", "{");
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z") == Some(2))
        .await;
    rig.end_pass(&doubles[1]).await;
    assert_eq!(rig.serves("z"), None, "the invalid file yields");
    assert_eq!(rig.serves("v"), Some(1), "to the readable one");
    rig.stopped().await;
}

struct ReleaseDuringCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
    /// What changes while the pass is held.
    changes: Vec<(&'static str, String)>,
    want: usize,
}

/// A release during a pass that ends with only a fallback, or with nothing to serve, keeps the released build served.
#[rstest]
#[case::new_api_keys_and_a_flag_file_that_is_not_valid(ReleaseDuringCase {
    served: true,
    changes: vec![
        (
            "sets/x.yaml",
            format!("{}##\n", with_key("z", THIRD_KEY, "f.yaml")),
        ),
        ("f.yaml", "{".to_owned()),
    ],
    want: 2,
})]
#[case::never_served_its_flag_set_file_is_not_valid_now(ReleaseDuringCase {
    served: false,
    changes: vec![("sets/x.yaml", "{".to_owned())],
    want: 1,
})]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_during_a_pass_with_only_a_fallback_keeps_the_released_build(
    #[case] case: ReleaseDuringCase,
) {
    let z = with_key("z", OTHER_KEY, "f.yaml");
    let doubles = [winner_of_z(), Double::new(&z, ONE)];
    let winner = with_key("z", SERVED_KEY, "w.yaml");
    if case.served {
        doubles[0].files().remove("sets/x.yaml");
    } else {
        doubles[1].files().remove("sets/x.yaml");
    }
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    if case.served {
        doubles[0].put("sets/x.yaml", &winner);
        rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
            .await;
        doubles[1].put("f.yaml", TWO);
    } else {
        doubles[1].put("sets/x.yaml", &z);
    }
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    for (key, text) in &case.changes {
        doubles[1].put(key, text);
    }
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.serves("z") == Some(case.want))
        .await;
    rig.end_pass(&doubles[1]).await;
    assert_eq!(rig.serves("z"), Some(case.want));
    rig.stopped().await;
}

/// A new build under other API keys that overlaps a release hands on the released build, not what was served before it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_build_hands_on_what_the_release_served() {
    let doubles = [
        Double::new(&keyed("x"), ONE),
        Double::new(&with_key("z", OTHER_KEY, "f.yaml"), ONE),
    ];
    doubles[0].put("sets/y.yaml", &with_key("y", THIRD_KEY, "f.yaml"));
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    let third = format!("{}##\n", with_key("z", THIRD_KEY, "f.yaml"));
    doubles[1].put("sets/x.yaml", &third);
    doubles[1].put("f.yaml", &format!("{TWO}{}", ONE.replace("one:", "three:")));
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z") == Some(2))
        .await;
    rig.end_pass(&doubles[1]).await;
    assert_eq!(rig.serves("z"), None, "the new key is of another set");
    doubles[1].hang.store(true, Ordering::SeqCst);
    rig.sources.send_replace(vec![
        SetSource {
            connection: "c0".to_owned(),
            prefix: "sets/".to_owned(),
        },
        SetSource {
            connection: "c1".to_owned(),
            prefix: "sets".to_owned(),
        },
    ]);
    let mut parked = doubles[1].parked.subscribe();
    let taken_over = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= 2))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(taken_over, "the new place reads");
    doubles[0].files().remove("sets/y.yaml");
    rig.tick_until("the other set is gone", || rig.serves("z").is_some())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "what was served last");
    rig.stopped().await;
}

/// A build that a cut pass says again has the API keys of the definition on what a new place takes over too: a key that
/// was rotated out serves nothing there.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_last_read_hands_on_the_current_api_keys() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let rotated = z.replace(&word_of(OTHER_KEY), &word_of(THIRD_KEY));
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", ONE);
    let rig = Rig::start(&doubles);
    rig.all_read(&doubles).await;
    doubles[0].put(
        "sets/x.yaml",
        &format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml")),
    );
    let held = |key: &str| rig.registry.load().resolve(&word_of(key)).is_some();
    rig.tick_until("the later place loses", || !held(OTHER_KEY))
        .await;
    doubles[1].put("f.yaml", TWO);
    rig.all_read(&doubles).await;
    // the key is rotated in a pass that the request limit cuts. Every change comes while the pass of that place is held in
    // its listing: a pass that is cut keeps its listing, and would never read a flag set file that changed after it
    rig.hold_pass(&doubles[1]).await;
    *doubles[1]
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
    doubles[1].put("sets/x.yaml", &format!("{rotated}#\n"));
    doubles[1].put("f.yaml", &format!("{TWO}#\n"));
    doubles[1].let_go();
    rig.read_failed(&doubles[1]).await;
    rig.all_read(&doubles[..1]).await;
    // a new place for the second source, which never reads it
    doubles[1].fail.store(true, Ordering::SeqCst);
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![
        SetSource {
            connection: "c0".to_owned(),
            prefix: "sets/".to_owned(),
        },
        SetSource {
            connection: "c1".to_owned(),
            prefix: "sets".to_owned(),
        },
    ]);
    rig.passes(before.saturating_add(2)).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || !held(SERVED_KEY))
        .await;
    assert!(!held(OTHER_KEY), "the rotated-out key serves nothing");
    assert!(held(THIRD_KEY), "the set is served under its current key");
    rig.stopped().await;
}

struct PublicFlagCase {
    public_at_first: bool,
    /// The reload changes the flag file too; without it only the flag set file changes.
    flags_change: bool,
}

/// semaphore `notePublic`: a flag set served without a key is named, at the start and when a reload makes it public.
#[rstest]
#[case::public_at_the_start(PublicFlagCase { public_at_first: true, flags_change: true })]
#[case::made_public_by_a_reload(PublicFlagCase { public_at_first: false, flags_change: true })]
#[case::made_public_by_a_change_of_its_keys_alone(PublicFlagCase {
    public_at_first: false,
    flags_change: false,
})]
#[tokio::test]
async fn a_public_flag_set_is_named_at_the_start_and_when_it_becomes_public(
    #[case] case: PublicFlagCase,
) {
    const TOLD: &str = "flag set is served without an API key (public)";
    let logs = capture_logs();
    let first = if case.public_at_first {
        SET.to_owned()
    } else {
        keyed("x")
    };
    let double = Double::new(&first, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let at_start = usize::from(case.public_at_first);
    assert_eq!(logs.lines_with(TOLD), at_start, "start");
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(logs.lines_with(TOLD), at_start, "unchanged");
    double.put("sets/x.yaml", SET);
    if case.flags_change {
        double.put("f.yaml", TWO);
    }
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(logs.lines_with(TOLD), at_start.saturating_add(1), "changed");
    let told = logs.text();
    let named = told.lines().filter(|line| line.contains(TOLD));
    for line in named {
        assert!(line.contains("c0/sets/x.yaml"), "{line}");
        assert!(line.contains("flagSet=x"), "{line}");
    }
    assert!(!told.contains(&word_of(SERVED_KEY)), "a key");
    rig.stopped().await;
}

struct RefusedFlagCase {
    set: &'static str,
    want: Readiness,
    invalid: usize,
    /// Two places hold the file.
    overlap: bool,
}

/// semaphore `Readiness.state` and `/info` `invalidCount`: a refused flag set file is degraded, also when nothing else
/// is served.
#[rstest]
#[case::served(RefusedFlagCase {
    set: SET,
    want: Readiness::Ready("serving"),
    invalid: 0,
    overlap: false,
})]
#[case::neither_keys_nor_public(RefusedFlagCase {
    set: KEYED_SET,
    want: Readiness::Ready("degraded"),
    invalid: 1,
    overlap: false,
})]
#[case::one_refused_file_in_two_places(RefusedFlagCase {
    set: KEYED_SET,
    want: Readiness::Ready("degraded"),
    invalid: 1,
    overlap: true,
})]
#[tokio::test]
async fn a_refused_flag_set_file_is_degraded_and_counted(#[case] case: RefusedFlagCase) {
    let rig = Rig::start(&[Double::new(case.set, ONE)]);
    rig.passes(1).await;
    if case.overlap {
        let place = |prefix: &str| SetSource {
            connection: "c0".to_owned(),
            prefix: prefix.to_owned(),
        };
        // two places that hold one file, as a folder inside a folder does
        rig.sources
            .send_replace(vec![place("sets/"), place("sets/x")]);
        // the report of the change itself, then each of the two places
        rig.passes(4).await;
    }
    assert_eq!(rig.status.readiness(), case.want);
    let report = rig.status.report();
    assert_eq!(report.place.invalid_count, case.invalid);
    rig.stopped().await;
}

struct FileWithCase {
    edit: &'static str,
    kept: Option<usize>,
}

/// A file with a fault of its keys and another fault, in the order semaphore finds them: its reader goes past an unknown
/// field to `apiKeys` (`DecodeSetFile`), and it checks the name before the keys (`claimsOf`).
#[rstest]
#[case::an_unknown_key_then_a_bad_entry(FileWithCase {
    edit: "name: x\nnope: 1\napiKeys: [12]\nflags:\n  - key: f.yaml\n",
    kept: None,
})]
#[case::a_bad_entry_then_an_unknown_key(FileWithCase {
    edit: "name: x\napiKeys: [12]\nnope: 1\nflags:\n  - key: f.yaml\n",
    kept: None,
})]
#[case::an_unknown_key_then_a_bad_public(FileWithCase {
    edit: "name: x\nnope: 1\npublic: \"yes\"\nflags:\n  - key: f.yaml\n",
    kept: None,
})]
#[case::a_field_twice_beside_a_bad_entry(FileWithCase {
    edit: "name: x\napiKeys: [12]\nname: x\nflags:\n  - key: f.yaml\n",
    kept: Some(1),
})]
#[case::an_unknown_key_alone(FileWithCase {
    edit: "name: x\npublic: true\nnope: 1\nflags:\n  - key: f.yaml\n",
    kept: Some(1),
})]
#[case::a_reserved_name_and_neither_keys_nor_public(FileWithCase {
    edit: "name: default\nflags:\n  - key: f.yaml\n",
    kept: Some(1),
})]
#[tokio::test]
async fn a_file_with_two_faults_is_judged_as_semaphore_judges_it(#[case] case: FileWithCase) {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put("sets/x.yaml", case.edit);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), case.kept);
    rig.stopped().await;
}

/// A reload whose `flags` block reads `sets/` of the first double under these keys (their words); none for no block.
fn default_places(keys: Option<&[&str]>) -> ReloadedPlaces {
    ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: keys.map(|keys| DefaultSet {
            sources: vec![semaffore_config::Entry {
                connection: Some("c0".to_owned()),
                key: None,
                prefix: Some("sets/".to_owned()),
            }],
            segments: Vec::new(),
            api_keys: keys.iter().map(|key| ApiKey::from(word_of(key))).collect(),
            connection: String::new(),
        }),
    }
}

/// Whether the first and the second key, and no key, reach the flag set.
type Held = (bool, bool, bool);

/// The reloads made while a pass hangs.
struct KeyCase {
    name: &'static str,
    /// The keys of a reload that the hung lane never looks at, before the next one.
    between: Option<&'static [&'static str]>,
    next: Option<&'static [&'static str]>,
    /// At once, while the pass of the old block hangs.
    at_once: Held,
    /// After a pass of the new block failed.
    failed: Held,
    /// After a pass read the flags.
    read: Held,
}

/// Wait until the listings of `double` have parked `count` times.
async fn parked_lanes(double: &Double, count: u64) {
    let mut seen = double.parked.subscribe();
    let waited = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count));
    assert!(waited.await.is_ok_and(|seen| seen.is_ok()), "no new pass");
}

/// The keys of a reloaded `flags` block apply while its store hangs, and no pass that was made for the old block, or
/// that fails afterwards, brings a removed key back.
#[rstest]
#[case::a_key_replaced(KeyCase {
    name: "a key replaced",
    between: None,
    next: Some(&[OTHER_KEY]),
    at_once: (false, true, false),
    failed: (false, true, false),
    read: (false, true, false),
})]
#[case::a_key_added_with_the_next_pass(KeyCase {
    // semaphore `rederive`: the set takes the keys of the definition when a pass of it ends
    name: "a key added: with the next pass",
    between: None,
    next: Some(&[SERVED_KEY, OTHER_KEY]),
    at_once: (true, false, false),
    failed: (true, true, false),
    read: (true, true, false),
})]
#[case::every_key_removed_public_once_the_flags_are_read(KeyCase {
    name: "every key removed: public once the flags are read",
    between: None,
    next: Some(&[]),
    at_once: (false, false, false),
    failed: (false, false, false),
    read: (false, false, true),
})]
#[case::a_key_replaced_then_every_key_removed_the_first_key_stays_refused(KeyCase {
    name: "a key replaced, then every key removed: the first key stays refused",
    between: Some(&[OTHER_KEY]),
    next: Some(&[]),
    at_once: (false, false, false),
    failed: (false, false, false),
    read: (false, false, true),
})]
#[case::the_block_removed(KeyCase {
    name: "the block removed",
    between: None,
    next: None,
    at_once: (false, false, false),
    failed: (false, false, false),
    read: (false, false, false),
})]
#[tokio::test(flavor = "multi_thread")]
async fn the_keys_of_a_reloaded_default_set_do_not_wait_for_its_store(#[case] case: KeyCase) {
    let double = Double::new(ONE, ONE);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let held = || {
        let snapshot = rig.registry.load();
        (
            snapshot.resolve(&word_of(SERVED_KEY)).is_some(),
            snapshot.resolve(&word_of(OTHER_KEY)).is_some(),
            snapshot.public().is_some(),
        )
    };
    let reaches = async |step: &str, want: Held| {
        let reached = tokio::time::timeout(test_timeout(), async {
            while held() != want {
                tokio::task::yield_now().await;
            }
        });
        assert!(reached.await.is_ok(), "{}, {step}: {:?}", case.name, held());
    };
    rig.sources
        .0
        .send_replace(default_places(Some(&[SERVED_KEY])));
    reaches("start", (true, false, false)).await;

    double.hang.store(true, Ordering::SeqCst);
    rig.schedule.tick();
    double.parked().await;
    if let Some(keys) = case.between {
        rig.sources.0.send_replace(default_places(Some(keys)));
        reaches("between", (false, true, false)).await;
    }
    rig.sources.0.send_replace(default_places(case.next));
    reaches("at once", case.at_once).await;
    if let Some(keys) = case.next {
        // a block without keys gets a lane of its own, which hangs too; else the pass of the old block fails, then
        // the lane looks again and hangs
        if !keys.is_empty() {
            rig.bound.tick();
        }
        parked_lanes(&double, 2).await;
        assert_eq!(held(), case.at_once, "before a pass of it ends");
        let before = *rig.status.subscribe().borrow();
        rig.bound.tick();
        rig.passes(before.saturating_add(1)).await;
        assert_eq!(held(), case.failed, "a failed pass");
        double.hang.store(false, Ordering::SeqCst);
        rig.schedule.tick();
    }
    reaches("read", case.read).await;
    rig.stopped().await;
}

/// The flags that the first, the second and the third key reach, none for a refused one, and whether no key does.
type Reach = ([Option<usize>; 3], bool);

/// The reloads that change the flag files of the `flags` block, and one that does not.
struct MoveCase {
    name: &'static str,
    before: &'static [&'static str],
    /// The reloads made while the store hangs: the keys and the flag files of the block.
    reloads: &'static [(&'static [&'static str], &'static str, Reach)],
    /// Until a pass of the last block has read its file, after failed passes too.
    pending: Reach,
    /// After that pass.
    read: Reach,
}

/// What was read from the flag files of the block before a reload changed it is not served to a key that the reload
/// added, until a pass has read the new files.
#[rstest]
#[case::the_only_key_replaced_nothing_is_served(MoveCase {
    name: "the only key replaced: nothing is served",
    before: &[SERVED_KEY],
    reloads: &[(&[OTHER_KEY], "set2/", ([None, None, None], false))],
    pending: ([None, None, None], false),
    read: ([None, Some(2), None], false),
})]
#[case::a_key_that_stays_reads_the_old_file_a_new_one_is_refused(MoveCase {
    name: "a key that stays reads the old file, a new one is refused",
    before: &[SERVED_KEY, OTHER_KEY],
    reloads: &[(
        &[OTHER_KEY, THIRD_KEY],
        "set2/",
        ([None, Some(1), None], false),
    )],
    pending: ([None, Some(1), None], false),
    read: ([None, Some(2), Some(2)], false),
})]
#[case::a_second_reload_of_the_keys_alone_adds_no_reader_of_the_old_file(MoveCase {
    name: "a second reload of the keys alone adds no reader of the old file",
    before: &[SERVED_KEY, OTHER_KEY],
    reloads: &[
        (
            &[SERVED_KEY, OTHER_KEY],
            "set2/",
            ([Some(1), Some(1), None], false),
        ),
        (
            &[OTHER_KEY, THIRD_KEY],
            "set2/",
            ([None, Some(1), None], false),
        ),
    ],
    pending: ([None, Some(1), None], false),
    read: ([None, Some(2), Some(2)], false),
})]
#[case::the_keys_alone_changed_the_new_key_reads_what_is_held_after_the_next_pass(MoveCase {
    name: "the keys alone changed: the new key reads what is held after the next pass",
    before: &[SERVED_KEY, OTHER_KEY],
    reloads: &[(
        &[OTHER_KEY, THIRD_KEY],
        "sets/",
        ([None, Some(1), None], false),
    )],
    pending: ([None, Some(1), Some(1)], false),
    read: ([None, Some(1), Some(1)], false),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_key_added_with_a_new_flag_file_waits_for_that_file(#[case] case: MoveCase) {
    let double = Double::new(ONE, ONE);
    double.put("set2/x.yaml", TWO);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let reach = || {
        let snapshot = rig.registry.load();
        (
            [SERVED_KEY, OTHER_KEY, THIRD_KEY]
                .map(|key| snapshot.resolve(&word_of(key)).map(|set| set.flags.len())),
            snapshot.public().is_some(),
        )
    };
    let reaches = async |step: &str, want: Reach| {
        let reached = tokio::time::timeout(test_timeout(), async {
            while reach() != want {
                tokio::task::yield_now().await;
            }
        });
        assert!(
            reached.await.is_ok(),
            "{}, {step}: {:?}",
            case.name,
            reach()
        );
    };
    rig.sources
        .0
        .send_replace(one_place(case.before, None, Some("sets/")));
    let first = case.before.len();
    let start = [Some(1), (first > 1).then_some(1), None];
    reaches("start", (start, false)).await;

    double.hang.store(true, Ordering::SeqCst);
    rig.schedule.tick();
    double.parked().await;
    for (keys, file, at_once) in case.reloads {
        rig.sources
            .0
            .send_replace(one_place(keys, None, Some(file)));
        reaches("at once", *at_once).await;
    }
    // a lane that holds nothing was started in place of the hung one; else the hung pass fails first
    if case.pending != ([None, None, None], false) {
        rig.bound.tick();
    }
    let mut seen = double.parked.subscribe();
    let waited = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= 2));
    assert!(waited.await.is_ok_and(|seen| seen.is_ok()), "no new pass");
    let before = *rig.status.subscribe().borrow();
    rig.bound.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(reach(), case.pending, "a failed pass");
    double.hang.store(false, Ordering::SeqCst);
    rig.tick_until(case.name, || reach() == case.read).await;
    rig.stopped().await;
}

/// A `flags` block under `keys` (their words) that reads these flag and segments files of `c0`: a name that ends in `/`
/// is a prefix, any other a key.
fn read_block(keys: &[&str], flags: &[&str], segments: &[&str]) -> ReloadedPlaces {
    let entry = |name: &&str| semaffore_config::Entry {
        connection: Some("c0".to_owned()),
        key: (!name.ends_with('/')).then(|| (*name).to_owned()),
        prefix: name.ends_with('/').then(|| (*name).to_owned()),
    };
    let mut places = default_places(Some(keys));
    if let Some(default) = &mut places.default_set {
        default.sources = flags.iter().map(entry).collect();
        default.segments = segments.iter().map(entry).collect();
    }
    places
}

/// The flags a key reaches and the name of the segment it sees, none for a refused key.
type Seen = Option<(usize, &'static str)>;

/// The reloads with one file of the new block that cannot be listed or read.
struct PartCase {
    name: &'static str,
    /// The flag files and the segments place before the reload.
    before: (&'static [&'static str], &'static str),
    flags: &'static [&'static str],
    segments: &'static str,
    /// What cannot be listed.
    denied: Option<&'static str>,
    /// What cannot be listed and can still be read.
    unlisted: Option<&'static str>,
    /// What the reads of the files outside `sets/` answer.
    read_fails: Option<fn() -> SourceError>,
    /// What the key that stays sees meanwhile.
    pending: Seen,
    /// What both keys see once the files can be read.
    read: Seen,
}

/// A new key waits until a pass of the new block has read every one of its files: a pass that could not list or read
/// one of them, also one that the request limit held back, ends no wait, whatever stands in for that file.
#[rstest]
#[case::the_new_segments_place_cannot_be_listed(PartCase {
    name: "the new segments place cannot be listed",
    before: (&["sets/"], "seg/"),
    flags: &["sets/"],
    segments: "seg2/",
    denied: Some("seg2/"),
    unlisted: None,
    read_fails: None,
    pending: Some((1, "s")),
    read: Some((1, "t")),
})]
#[case::a_new_segments_file_cannot_be_read(PartCase {
    name: "a new segments file cannot be read",
    before: (&["sets/"], "seg/"),
    flags: &["sets/"],
    segments: "seg2/",
    denied: None,
    unlisted: None,
    read_fails: Some(|| SourceError::failed("down")),
    pending: Some((1, "s")),
    read: Some((1, "t")),
})]
#[case::the_new_flag_prefix_cannot_be_listed(PartCase {
    name: "the new flag prefix cannot be listed",
    before: (&["sets/"], "seg/"),
    flags: &["set2/"],
    segments: "seg/",
    denied: Some("set2/"),
    unlisted: None,
    read_fails: None,
    pending: Some((1, "s")),
    read: Some((2, "s")),
})]
#[case::one_of_two_flag_files_cannot_be_listed(PartCase {
    name: "one of two flag files cannot be listed",
    before: (&["sets/"], "seg/"),
    flags: &["sets/x.yaml", "set2/x.yaml"],
    segments: "seg/",
    denied: Some("set2/x.yaml"),
    unlisted: None,
    read_fails: None,
    pending: Some((1, "s")),
    read: Some((2, "s")),
})]
#[case::one_of_two_flag_files_cannot_be_read(PartCase {
    name: "one of two flag files cannot be read",
    before: (&["sets/"], "seg/"),
    flags: &["sets/x.yaml", "set2/x.yaml"],
    segments: "seg/",
    denied: None,
    unlisted: None,
    read_fails: Some(|| SourceError::failed("down")),
    pending: Some((1, "s")),
    read: Some((2, "s")),
})]
#[case::the_request_limit_holds_a_read_back(PartCase {
    name: "the request limit holds a read back",
    before: (&["sets/"], "seg/"),
    flags: &["sets/x.yaml", "set2/x.yaml"],
    segments: "seg/",
    denied: None,
    unlisted: None,
    read_fails: Some(|| SourceError::Throttled),
    pending: Some((1, "s")),
    read: Some((2, "s")),
})]
#[case::a_held_flag_key_that_cannot_be_listed_and_still_reads(PartCase {
    name: "a held flag key that cannot be listed and still reads",
    before: (&["sets/x.yaml"], "seg/"),
    flags: &["sets/x.yaml", "set2/x.yaml"],
    segments: "seg/",
    denied: None,
    unlisted: Some("sets/x.yaml"),
    read_fails: None,
    pending: Some((2, "s")),
    read: Some((2, "s")),
})]
#[case::a_held_segments_key_that_cannot_be_listed_and_still_reads(PartCase {
    name: "a held segments key that cannot be listed and still reads",
    before: (&["sets/"], "seg/a.yaml"),
    flags: &["sets/", "set2/x.yaml"],
    segments: "seg/a.yaml",
    denied: None,
    unlisted: Some("seg/a.yaml"),
    read_fails: None,
    pending: Some((2, "s")),
    read: Some((2, "s")),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_key_added_with_new_files_waits_until_all_of_them_are_read(#[case] case: PartCase) {
    let double = Double::new(ONE, ONE);
    double.put("set2/x.yaml", TWO);
    double.put("seg/a.yaml", SEGMENTS);
    double.put("seg2/a.yaml", &SEGMENTS.replace("name: s,", "name: t,"));
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let reach = || seen_by(&rig);
    let (flags, segments) = case.before;
    rig.sources
        .0
        .send_replace(read_block(&[SERVED_KEY], flags, &[segments]));
    rig.tick_until(case.name, || reach() == [Some((1, "s")), None])
        .await;

    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = case.denied;
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .extend(case.unlisted);
    *double
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.read_fails;
    rig.sources.0.send_replace(read_block(
        &[SERVED_KEY, OTHER_KEY],
        case.flags,
        &[case.segments],
    ));
    // a pass of the new block ran into the fault, and one more was merged after it. A pass of the old block that
    // was still running can run into a fault of a file that both name, so the key that stays is waited for too
    rig.tick_until(case.name, || {
        let report = rig.status.report();
        let faulted = !report.place.invalid.is_empty()
            || !report.place.incomplete.is_empty()
            || double.failed_reads.load(Ordering::SeqCst) > 0;
        faulted && reach()[0] == case.pending
    })
    .await;
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(reach(), [case.pending, None]);

    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    *double
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until(case.name, || reach() == [case.read, case.read])
        .await;
    rig.stopped().await;
}

/// A cache directory in memory that gives back what was saved last.
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Vec<Arc<SetRecord>>>>);

impl SnapshotCache for Kept {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        let records = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Box::pin(async { records })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = sets.to_vec();
        Box::pin(async { true })
    }
}

struct RestartCase {
    name: &'static str,
    /// The flag files and the segments place before the reload.
    before: (&'static [&'static str], &'static str),
    /// Those of the reload, and what of them cannot be listed.
    after: (&'static [&'static str], &'static str),
    denied: &'static str,
    /// It can still be read.
    reads: bool,
    /// What both keys see after the restart.
    restarted: Seen,
}

/// A copy saved while content of the old block stood in for a file of the new one is not restored under the new block: a
/// restart while the listing still fails gives no key that content.
#[rstest]
#[case::the_new_segments_place_cannot_be_listed_never_served_with_the_old_segments(RestartCase {
    name: "the new segments place cannot be listed: never served with the old segments",
    before: (&["sets/"], "seg/"),
    after: (&["sets/"], "seg2/"),
    denied: "seg2/",
    reads: false,
    restarted: None,
})]
#[case::one_of_two_flag_files_cannot_be_listed_only_the_file_that_was_read_is_served(RestartCase {
    name: "one of two flag files cannot be listed: only the file that was read is served",
    before: (&["set2/x.yaml"], "seg/"),
    after: (&["sets/x.yaml", "set2/x.yaml"], "seg/"),
    denied: "set2/x.yaml",
    reads: false,
    restarted: Some((1, "s")),
})]
#[case::a_held_flag_key_that_cannot_be_listed_and_still_reads_not_restored_with_it(RestartCase {
    name: "a held flag key that cannot be listed and still reads: not restored with it",
    before: (&["set2/x.yaml"], "seg/"),
    after: (&["sets/x.yaml", "set2/x.yaml"], "seg/"),
    denied: "set2/x.yaml",
    reads: true,
    restarted: Some((1, "s")),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_with_content_of_the_old_default_set_is_not_restored(#[case] case: RestartCase) {
    let double = Double::new(ONE, ONE);
    double.put("set2/x.yaml", TWO);
    double.put("seg/a.yaml", SEGMENTS);
    double.put("seg2/a.yaml", &SEGMENTS.replace("name: s,", "name: t,"));
    let cache = Kept::default();
    let rig = Rig::start_from(
        &[Arc::clone(&double)],
        &[],
        Some(Box::new(cache.clone())),
        None,
    );
    let (flags, segments) = case.before;
    rig.sources
        .0
        .send_replace(read_block(&[SERVED_KEY], flags, &[segments]));
    rig.tick_until(case.name, || seen_by(&rig)[0].is_some())
        .await;
    let pending = seen_by(&rig)[0];

    if case.reads {
        double
            .unlisted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(case.denied);
    } else {
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
    }
    let (flags, segments) = case.after;
    let block = read_block(&[SERVED_KEY, OTHER_KEY], flags, &[segments]);
    rig.sources.0.send_replace(block.clone());
    rig.tick_until(case.name, || {
        !rig.status.report().place.incomplete.is_empty()
    })
    .await;
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(seen_by(&rig), [pending, None], "before");
    rig.stopped().await;

    let rig = Rig::start_from(
        &[Arc::clone(&double)],
        &[],
        Some(Box::new(cache)),
        block.default_set,
    );
    rig.passes(1).await;
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    let want = [case.restarted, case.restarted];
    assert_eq!(seen_by(&rig), want, "restarted");
    rig.stopped().await;
}

/// What the first and the second key see.
fn seen_by(rig: &Rig) -> [Seen; 2] {
    let snapshot = rig.registry.load();
    [SERVED_KEY, OTHER_KEY].map(|key| {
        let set = snapshot.resolve(&word_of(key))?;
        let segments = set.segments.as_ref();
        let seen = ["s", "t"]
            .into_iter()
            .find(|name| segments.is_some_and(|h| h.0.defines(name)));
        Some((set.flags.len(), seen.unwrap_or("")))
    })
}

/// A pass that reads the flags for the old block and ends after the reload publishes nothing, and what it read does not
/// stand in for the pass of the new block when that one fails.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_made_for_the_old_default_set_does_not_bring_a_removed_key_back() {
    let double = Double::new(ONE, ONE);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let flags = |key: &str| {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(key)).map(|set| set.flags.len())
    };
    rig.sources
        .0
        .send_replace(default_places(Some(&[SERVED_KEY])));
    // the first pass of the lane needs no tick; a tick too many would let a later pass run by itself
    let started = tokio::time::timeout(test_timeout(), async {
        while flags(SERVED_KEY) != Some(1) {
            tokio::task::yield_now().await;
        }
    });
    assert!(started.await.is_ok(), "the default set was never served");
    double.gated.store(true, Ordering::SeqCst);
    let listed = double.lists();
    rig.schedule.tick();
    double.listed(listed.saturating_add(1)).await;
    // the pass of the old block reads this once it goes on
    double.put("sets/x.yaml", TWO);
    rig.sources
        .0
        .send_replace(default_places(Some(&[OTHER_KEY])));
    // the keys apply at once, which shows that the reload was followed
    let rekeyed = tokio::time::timeout(test_timeout(), async {
        while flags(OTHER_KEY).is_none() {
            tokio::task::yield_now().await;
        }
    });
    assert!(rekeyed.await.is_ok(), "the reload was not followed");
    // this lets the pass of the old block go, and the next one stops at the gate
    double.gate.add_permits(1);
    double.listed(listed.saturating_add(2)).await;
    // the answer of the old block, with its two flags, was not published
    assert_eq!((flags(SERVED_KEY), flags(OTHER_KEY)), (None, Some(1)));
    // the pass of the new block fails at its bound
    let before = *rig.status.subscribe().borrow();
    rig.bound.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!((flags(SERVED_KEY), flags(OTHER_KEY)), (None, Some(1)));
    rig.stopped().await;
}

/// A reload that points the `flags` block at another connection serves its file, also when both stores give the same
/// name and version for it.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_reloaded_default_set_reads_the_file_of_its_new_connection() {
    let doubles = [
        Double::new(ONE, ONE),
        Double::new(&ONE.replace("one:", "two:"), ONE),
    ];
    let rig = Rig::start_with(&doubles, &[]);
    let serves = |flag: &str| {
        let snapshot = rig.registry.load();
        snapshot
            .resolve(&word_of(SERVED_KEY))
            .is_some_and(|set| set.flags.contains_key(flag))
    };
    let mut places = default_places(Some(&[SERVED_KEY]));
    rig.sources.0.send_replace(places.clone());
    rig.tick_until("the first connection", || serves("one"))
        .await;
    if let Some(default) = &mut places.default_set {
        default.sources[0].connection = Some("c1".to_owned());
    }
    rig.sources.0.send_replace(places);
    rig.tick_until("the second connection", || serves("two"))
        .await;
    rig.stopped().await;
}

/// An entry that names no connection reads the one of the block: a reload that changes that one changes where the
/// flags are read, and a key added with it waits.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_key_added_with_a_new_fallback_connection_waits_for_it() {
    let doubles = [
        Double::new(ONE, ONE),
        Double::new(&ONE.replace("one:", "two:"), ONE),
    ];
    let rig = Rig::start_with(&doubles, &[]);
    let block = |keys: &[&str], connection: &str| {
        let mut places = default_places(Some(keys));
        if let Some(default) = &mut places.default_set {
            connection.clone_into(&mut default.connection);
            for entry in &mut default.sources {
                entry.connection = None;
            }
        }
        places
    };
    let reaches = |key: &str, flag: &str| {
        let snapshot = rig.registry.load();
        snapshot
            .resolve(&word_of(key))
            .is_some_and(|set| set.flags.contains_key(flag))
    };
    rig.sources
        .0
        .send_replace(block(&[SERVED_KEY, THIRD_KEY], "c0"));
    rig.tick_until("the first connection", || reaches(THIRD_KEY, "one"))
        .await;
    doubles[1].hang.store(true, Ordering::SeqCst);
    rig.sources
        .0
        .send_replace(block(&[SERVED_KEY, OTHER_KEY], "c1"));
    rig.tick_until("the reload is applied", || !reaches(THIRD_KEY, "one"))
        .await;
    assert!(reaches(SERVED_KEY, "one"), "the key that stays");
    assert!(!reaches(OTHER_KEY, "one"), "the new key, the old content");
    doubles[1].hang.store(false, Ordering::SeqCst);
    rig.bound.tick();
    rig.tick_until("the second connection", || reaches(OTHER_KEY, "two"))
        .await;
    rig.stopped().await;
}

/// The `flags` block that reads one place of `c0` under `keys` (their words).
fn one_place(keys: &[&str], key: Option<&str>, prefix: Option<&str>) -> ReloadedPlaces {
    let mut places = default_places(Some(keys));
    if let Some(entry) = places
        .default_set
        .as_mut()
        .and_then(|default| default.sources.first_mut())
    {
        entry.key = key.map(str::to_owned);
        entry.prefix = prefix.map(str::to_owned);
    }
    places
}

struct ReloadRemovesCase {
    name: &'static str,
    key: Option<&'static str>,
    prefix: Option<&'static str>,
    denied: Option<&'static str>,
}

/// What was read for a block with API keys is never served without a key: a reload that removes every key and names
/// files that cannot be read serves nothing until a pass of the new block reads them.
#[rstest]
#[case::a_file_that_is_not_there(ReloadRemovesCase {
    name: "a file that is not there",
    key: Some("g.yaml"),
    prefix: None,
    denied: None,
})]
#[case::a_prefix_that_matches_nothing(ReloadRemovesCase {
    name: "a prefix that matches nothing",
    key: None,
    prefix: Some("none/"),
    denied: None,
})]
#[case::a_listing_that_is_denied(ReloadRemovesCase {
    name: "a listing that is denied",
    key: None,
    prefix: Some("sets/"),
    denied: Some("sets/"),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_that_removes_every_key_never_serves_what_was_behind_them(
    #[case] case: ReloadRemovesCase,
) {
    let double = Double::new(ONE, ONE);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let public = || rig.registry.load().public().is_some();
    let keyed = || {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(SERVED_KEY)).is_some()
    };
    rig.sources
        .0
        .send_replace(one_place(&[SERVED_KEY], Some("f.yaml"), None));
    rig.tick_until(case.name, keyed).await;
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = case.denied;
    rig.sources
        .0
        .send_replace(one_place(&[], case.key, case.prefix));
    let looked = tokio::time::timeout(test_timeout(), async {
        loop {
            let report = rig.status.report();
            let told = !report.place.invalid.is_empty() || !report.place.incomplete.is_empty();
            if public() || told {
                break;
            }
            tokio::task::yield_now().await;
        }
    });
    assert!(looked.await.is_ok(), "no pass told");
    assert_eq!((public(), keyed()), (false, false));

    // the files can be read: the block is served, without a key
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    double.put("g.yaml", ONE);
    double.put("none/x.yaml", ONE);
    rig.tick_until(case.name, public).await;
    rig.stopped().await;
}

/// What a new place takes over from a removed one was read under keys, also when the new place never reads the file
/// with valid keys.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_flag_set_taken_over_by_a_reload_is_never_served_without_a_key() {
    const BODY: &str = "flags:\n  - key: f.yaml\n  - key: g.yaml\n";
    const HIDDEN: &str =
        "secret-flag:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let key = word_of(SERVED_KEY);
    let double = Double::new(&format!("apiKeys: [{key}]\n{BODY}"), HIDDEN);
    double.put("g.yaml", ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    let keyed = || rig.registry.load().resolve(&key).is_some();
    rig.tick_until("keyed", keyed).await;
    let settle = async || {
        for _ in 0..3 {
            let next = rig.status.subscribe().borrow().saturating_add(1);
            rig.schedule.tick();
            rig.passes(next).await;
        }
    };

    double.put("sets/x.yaml", &format!("apiKeys: [{key}, {key}]\n{BODY}"));
    rig.respell();
    rig.tick_until("the keys are refused", || !keyed()).await;
    settle().await;
    double.put(
        "sets/x.yaml",
        &format!("public: true\napiKeys: ['']\n{BODY}"),
    );
    settle().await;
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("f.yaml");
    double.put("sets/x.yaml", &format!("public: true\n{BODY}"));
    let public = || rig.registry.load().public().is_some();
    rig.tick_until("public", public).await;
    settle().await;
    let snapshot = rig.registry.load();
    let leaked = snapshot
        .public()
        .is_some_and(|set| set.flags.contains_key("secret-flag"));
    assert!(!leaked, "the flag read under the keys");
    assert_eq!(snapshot.public().map(|set| set.flags.len()), Some(1));
    rig.stopped().await;
}

/// A pass of the new block that the request limit cuts does not serve what the dropped pass of the old block read.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_pass_does_not_serve_what_a_dropped_pass_read() {
    let double = Double::new(ONE, ONE);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let flags = |key: &str| {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(key)).map(|set| set.flags.len())
    };
    rig.sources
        .0
        .send_replace(default_places(Some(&[SERVED_KEY])));
    let started = tokio::time::timeout(test_timeout(), async {
        while flags(SERVED_KEY) != Some(1) {
            tokio::task::yield_now().await;
        }
    });
    assert!(started.await.is_ok(), "the default set was never served");
    double.gated.store(true, Ordering::SeqCst);
    let listed = double.lists();
    rig.schedule.tick();
    double.listed(listed.saturating_add(1)).await;
    double.put("sets/x.yaml", TWO);
    rig.sources
        .0
        .send_replace(default_places(Some(&[OTHER_KEY])));
    // the keys apply at once, which shows that the reload was followed
    let rekeyed = tokio::time::timeout(test_timeout(), async {
        while flags(OTHER_KEY).is_none() {
            tokio::task::yield_now().await;
        }
    });
    assert!(rekeyed.await.is_ok(), "the reload was not followed");
    // the pass of the old block reads the two flags and is dropped; the pass of the new block stops at the gate
    double.gate.add_permits(1);
    double.listed(listed.saturating_add(2)).await;
    assert_eq!(flags(OTHER_KEY), Some(1));
    // it finds a file that changed again, and the limit refuses its read
    double.put("sets/x.yaml", &format!("{TWO}# changed\n"));
    *double
        .set_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
    let before = *rig.status.subscribe().borrow();
    double.gated.store(false, Ordering::SeqCst);
    double.gate.add_permits(8);
    rig.passes(before.saturating_add(1)).await;
    assert_eq!((flags(SERVED_KEY), flags(OTHER_KEY)), (None, Some(1)));
    rig.stopped().await;
}

struct KeyWaitsCase {
    name: &'static str,
    /// The keys of the block after the reload; the flag set file names the last two keys.
    now: &'static [&'static str],
    /// Whether a pass of the new definition is abandoned before the one that ends.
    abandoned: bool,
}

/// A key that a reload adds to the `flags` block is the block's once a pass of the new definition has ended, whether
/// or not it could read the new files (semaphore `assignClaims` takes the claims of what a pass offered). Until then the
/// flag set file that names it answers it, and every other key of that file; an abandoned pass offered nothing.
#[rstest]
#[case::one_key_stays(KeyWaitsCase {
    name: "one key stays",
    now: &[SERVED_KEY, OTHER_KEY],
    abandoned: false,
})]
#[case::no_key_stays(KeyWaitsCase { name: "no key stays", now: &[OTHER_KEY], abandoned: false })]
#[case::one_key_stays_and_a_pass_is_abandoned(KeyWaitsCase {
    name: "one key stays and a pass is abandoned",
    now: &[SERVED_KEY, OTHER_KEY],
    abandoned: true,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_waits_for_the_block_is_its_own_once_a_pass_ends(#[case] case: KeyWaitsCase) {
    let double = Double::new(SET, ONE);
    let keys = [word_of(OTHER_KEY), word_of(THIRD_KEY)].join(", ");
    double.put(
        "sets/y.yaml",
        &format!("name: y\napiKeys: [{keys}]\nflags:\n  - key: f.yaml\n"),
    );
    double.put("d/old.yaml", TWO);
    let block = |keys: &[&str], file: &str| one_place(keys, Some(file), None).default_set;
    let first = block(&[SERVED_KEY], "d/old.yaml");
    let rig = Rig::start_from(&[Arc::clone(&double)], &[0], None, first);
    let flags = |key| {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(key)).map(|set| set.flags.len())
    };
    let file = || (flags(OTHER_KEY), flags(THIRD_KEY));
    rig.tick_until(case.name, || {
        (flags(SERVED_KEY), file()) == (Some(2), (Some(1), Some(1)))
    })
    .await;

    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("d/new");
    // the new file of the block is listed and cannot be used
    double.put("d/new.yaml", "{");
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: vec![source_of(0)],
        default_set: block(case.now, "d/new.yaml"),
    });
    double.parked().await;
    let held = case.now.contains(&SERVED_KEY).then_some(2);
    assert_eq!(flags(SERVED_KEY), held, "the old key");
    assert_eq!(file(), (Some(1), Some(1)), "waiting");
    if case.abandoned {
        // the lane reads the file again only once its abandoned pass was merged
        let again = wait_until(Duration::from_millis(1), async || {
            rig.bound.tick();
            rig.schedule.tick();
            let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.iter().filter(|key| *key == "d/new.yaml").count() > 1
        })
        .await;
        assert!(again, "no second pass");
        assert_eq!(file(), (Some(1), Some(1)), "abandoned");
    }

    // the pass ends without the new file: the block claims its keys, and the file that loses one serves nothing
    double.slow_gate.add_permits(8);
    rig.ticks_until(case.name, || file() == (None, None)).await;
    assert_eq!(flags(SERVED_KEY), held, "the old key stays");

    double.put("d/new.yaml", TWO);
    rig.ticks_until(case.name, || flags(OTHER_KEY) == Some(2))
        .await;
    assert_eq!(flags(THIRD_KEY), None, "lost as a whole");
    rig.stopped().await;
}

/// A reload that replaces every key of the `flags` block leaves the block unanswered until its new read ends: `/readyz`
/// does not report it as read.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_lost_every_key_has_not_answered() {
    let double = Double::new(SET, ONE);
    double.put("d/old.yaml", TWO);
    let block = |key: &str, file: &str| one_place(&[key], Some(file), None).default_set;
    let first = block(SERVED_KEY, "d/old.yaml");
    let rig = Rig::start_from(&[Arc::clone(&double)], &[], None, first);
    let flags = || {
        let snapshot = rig.registry.load();
        snapshot
            .resolve(&word_of(SERVED_KEY))
            .map(|set| set.flags.len())
    };
    rig.tick_until("start", || flags() == Some(2)).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));

    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("d/");
    double.put("d/new.yaml", TWO);
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: block(OTHER_KEY, "d/new.yaml"),
    });
    double.parked().await;
    assert_eq!(flags(), None, "the removed key");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));

    double.slow_gate.add_permits(8);
    rig.tick_until("read", || {
        rig.status.readiness() == Readiness::Ready("serving")
    })
    .await;
    rig.stopped().await;
}

struct BlockHasCase {
    name: &'static str,
    /// The keys of the block of each reload, in turn; the last names the key of the flag set file.
    reloads: &'static [&'static [&'static str]],
    /// How the first pass of the last definition fails; none while it still reads.
    fault: Option<Fault>,
}

/// A `flags` block that a reload added and that has not answered yet claims nothing (semaphore `assignClaims`:
/// `if claim.unt.claims == nil { continue }`): a flag set file that names one of its keys answers all its keys while the
/// first read of the block hangs, and after that pass was abandoned or panicked. Once the block answers, the key is the
/// block's and the file serves nothing.
#[rstest]
#[case::a_reload_adds_the_block(BlockHasCase {
    name: "a reload adds the block",
    reloads: &[&[SERVED_KEY, OTHER_KEY]],
    fault: None,
})]
#[case::the_block_is_defined_again_before_it_answered(BlockHasCase {
    name: "the block is defined again before it answered",
    reloads: &[&[SERVED_KEY], &[SERVED_KEY, OTHER_KEY]],
    fault: None,
})]
#[case::the_first_pass_of_the_added_block_panics(BlockHasCase {
    name: "the first pass of the added block panics",
    reloads: &[&[SERVED_KEY, OTHER_KEY]],
    fault: Some(Fault::Panic),
})]
#[case::the_first_pass_of_the_added_block_is_abandoned(BlockHasCase {
    name: "the first pass of the added block is abandoned",
    reloads: &[&[SERVED_KEY, OTHER_KEY]],
    fault: Some(Fault::Bound),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_has_not_answered_takes_no_key_from_a_flag_set_file(
    #[case] case: BlockHasCase,
) {
    let double = Double::new(SET, ONE);
    let keys = [word_of(OTHER_KEY), word_of(THIRD_KEY)].join(", ");
    double.put(
        "sets/y.yaml",
        &format!("name: y\napiKeys: [{keys}]\nflags:\n  - key: f.yaml\n"),
    );
    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("d/");
    let rig = Rig::start_from(&[Arc::clone(&double)], &[0], None, None);
    let flags = |key| {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(key)).map(|set| set.flags.len())
    };
    let answers = || (flags(OTHER_KEY), flags(THIRD_KEY));
    rig.tick_until(case.name, || answers() == (Some(1), Some(1)))
        .await;

    for (turn, keys) in case.reloads.iter().enumerate() {
        let file = format!("d/{turn}.yaml");
        double.put(&file, TWO);
        if matches!(case.fault, Some(Fault::Panic)) {
            *double
                .panic_read
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some("d/0.yaml");
        }
        rig.sources.0.send_replace(ReloadedPlaces {
            set_sources: vec![source_of(0)],
            default_set: one_place(keys, Some(&file), None).default_set,
        });
        // the lane of the block reads again once the read of the definition before has ended; what that pass read
        // is dropped
        if turn > 0 {
            double.slow_gate.add_permits(1);
        }
        // the lane of this definition has begun to read, so the reload was followed
        let reads = wait_until(Duration::from_millis(1), async || {
            rig.schedule.tick();
            let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.contains(&file)
        })
        .await;
        assert!(reads, "{file} was not read");
    }
    if let Some(fault) = case.fault {
        // the first permit ends the slow read, the second the one that panics
        if matches!(fault, Fault::Panic) {
            double.slow_gate.add_permits(2);
        }
        // the lane reads the file again only once its failed pass was merged
        let again = wait_until(Duration::from_millis(1), async || {
            if matches!(fault, Fault::Bound) {
                rig.bound.tick();
            }
            rig.schedule.tick();
            let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.iter().filter(|key| *key == "d/0.yaml").count() > 1
        })
        .await;
        assert!(again, "no second pass");
    }
    assert_eq!(answers(), (Some(1), Some(1)), "waiting");

    double.slow_gate.add_permits(8);
    rig.ticks_until(case.name, || answers() == (Some(2), None))
        .await;
    rig.stopped().await;
}

/// semaphore `onUnreadable`: after a version that was refused for its API keys, a read of the next version that fails
/// serves nothing: the version before the refused one does not come back with its keys.
#[rstest]
#[case::public_beside_keys("public beside keys", |keyed: &str| format!("public: true\n{keyed}"))]
#[case::an_empty_key("an empty key", |_: &str| "name: x\napiKeys: ['']\nflags: []\n".to_owned())]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_after_a_key_refusal_serves_no_older_keys(
    #[case] name: &str,
    #[case] refused: fn(&str) -> String,
) {
    let key = word_of(SERVED_KEY);
    let keyed = format!("name: x\napiKeys: [{key}]\nflags:\n  - key: f.yaml\n");
    let refused = refused(&keyed);
    let double = Double::new(&keyed, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    let reached = || rig.registry.load().resolve(&key).is_some();
    rig.tick_until(name, reached).await;
    double.put("sets/x.yaml", &refused);
    rig.respell();
    rig.tick_until(name, || !reached()).await;

    *double
        .set_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::failed("down"));
    double.put("sets/x.yaml", &format!("{keyed}# next\n"));
    rig.respell();
    for _ in 0..3 {
        let next = rig.status.subscribe().borrow().saturating_add(1);
        rig.schedule.tick();
        rig.passes(next).await;
        assert!(!reached(), "{name}: the older keys");
    }
    rig.stopped().await;
}

/// A public flag set file beside a `flags` block whose keys and files change: with no key of the old block left, nothing
/// of the block is served, not without a key either; the public flag set file still is, and a file without `public: true`
/// and without keys stays refused.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_of_the_block_keys_leaves_the_flag_set_files_as_they_are() {
    let double = Double::new(SET, ONE);
    double.put("sets/y.yaml", "name: y\nflags:\n  - key: f.yaml\n");
    double.put("d/old.yaml", TWO);
    let block = |key: &str, file: &str| one_place(&[key], Some(file), None).default_set;
    let first = block(SERVED_KEY, "d/old.yaml");
    let rig = Rig::start_from(&[Arc::clone(&double)], &[0], None, first);
    let reached = || {
        let snapshot = rig.registry.load();
        let flags = |key| snapshot.resolve(&word_of(key)).map(|set| set.flags.len());
        let public = snapshot.public().map(|set| set.flags.len());
        (flags(SERVED_KEY), flags(OTHER_KEY), public)
    };
    // the refused flag set files; a file of the block that is not there is told apart
    let refused = || {
        let report = rig.status.report();
        report
            .place
            .invalid
            .iter()
            .filter(|f| f.file.ends_with("sets/y.yaml"))
            .count()
    };
    rig.tick_until("start", || reached() == (Some(2), None, Some(1)))
        .await;
    assert_eq!(refused(), 1, "start");

    // the new file is not there yet: the new key waits
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: vec![source_of(0)],
        default_set: block(OTHER_KEY, "d/new.yaml"),
    });
    rig.tick_until("replaced", || reached() == (None, None, Some(1)))
        .await;
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(reached(), (None, None, Some(1)), "after a pass");
    assert_eq!(refused(), 1, "after a pass");

    double.put("d/new.yaml", TWO);
    rig.tick_until("read", || reached() == (None, Some(2), Some(1)))
        .await;
    assert_eq!(refused(), 1, "read");
    rig.stopped().await;
}

/// The lanes of a relay driven by hand, so that the test says when a pass is merged and when a lane keeps what the merge
/// serves. Place 0 is the earlier one. The segment connection `mem` is a store that records what it is told.
struct Hand {
    gather: Arc<Gather>,
    lanes: Vec<Loader>,
    store: Arc<MemoryStore>,
    registry: Arc<Registry>,
    status: Arc<Status>,
}

impl Hand {
    fn new(doubles: &[Arc<Double>]) -> Self {
        Self::bounded(doubles, None)
    }

    /// The same with a time bound per read, which `reads` measures.
    fn bounded(doubles: &[Arc<Double>], reads: Option<Arc<ManualWaiter>>) -> Self {
        let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
        let store = Arc::new(MemoryStore::new());
        let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let which: Vec<usize> = (0..doubles.len()).collect();
        let loader =
            Rig::loader(doubles, &which, None, &registry, &status).with_segments(SegmentSetup {
                states: ConnStates::default(),
                call: CallBound::default(),
                stores: BTreeMap::from([("mem".to_owned(), shared)]),
                prefixes: BTreeMap::new(),
                clock: Arc::new(ManualTicker::default()),
                lru: None,
                max_id: 0,
                normalize: semaffore_core::Normalize::None,
            });
        let loader = match reads {
            Some(reads) => loader.with_read_bound(reads, Duration::from_secs(7)),
            None => loader,
        };
        let (gather, lanes) = loader.into_lanes();
        Self {
            gather,
            lanes,
            store,
            registry,
            status,
        }
    }

    /// A pass of the lane of `place` that is not merged yet.
    async fn pass(&mut self, place: usize) -> Option<LaneOut> {
        let lane = self.lanes.get_mut(place)?;
        lane.marked_pass(&AtomicBool::new(false)).await;
        lane.take_out()
    }

    /// A pass of the lane of `place` that is abandoned while it reads a file of `double`, as at the pass bound: the
    /// future is dropped and no answer is made.
    async fn abandoned_pass(&mut self, place: usize, double: &Double, hang: &'static str) {
        *double
            .hang_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(hang);
        let abandoned = AtomicBool::new(true);
        if let Some(lane) = self.lanes.get_mut(place) {
            let ended = tokio::select! {
                _ = lane.marked_pass(&abandoned) => true,
                () = double.parked() => false,
            };
            assert!(!ended, "the pass ended before it read the file");
        }
    }

    fn merge(&self, place: usize, out: Option<LaneOut>) {
        let key = self.lanes.get(place).and_then(Loader::lane_key);
        if let (Some(key), Some(out)) = (key, out) {
            self.gather.publish(key, out);
        }
    }

    fn keep(&mut self, place: usize) {
        if let Some(lane) = self.lanes.get_mut(place) {
            lane.keep(&self.gather);
        }
    }

    fn stats(&self, place: usize) -> LoaderStats {
        self.lanes.get(place).map_or_default(Loader::stats)
    }

    /// A whole pass of the lane of `place`: made, merged and kept.
    async fn read(&mut self, place: usize) {
        let out = self.pass(place).await;
        self.merge(place, out);
        self.keep(place);
    }

    fn serves(&self, name: &str) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == name)
            .map(|set| set.flags.len())
    }

    /// The keys of the commands the store was told, in order.
    fn told(&self) -> Vec<String> {
        let plans = self.store.declared_plans();
        let sets = plans.iter().flat_map(|plan| &plan.sets);
        sets.map(|(key, _)| key.clone()).collect()
    }

    /// The flag and segments files that `/info` lists, once `x` and its place's files are gone.
    fn listed(&self) -> Vec<String> {
        let report = self.status.report();
        let mut listed: Vec<String> = report
            .place
            .objects
            .iter()
            .map(|object| format!("{} {}", object.kind.word(), object.key))
            // the flag set files are listed under a hash: the files they name are what tells the builds apart
            .filter(|line| line.starts_with("flags ") || line.starts_with("segments "))
            .collect();
        listed.sort();
        listed
    }

    fn date(&self) -> Option<i64> {
        let snapshot = self.registry.load();
        snapshot.modified().get("z").map(|at| at.as_second())
    }
}

/// The flag set `z` with the key `key` (its words), the flag file `flags` and the segments file `segments`.
fn segmented_z(key: &str, flags: &str, segments: &str) -> String {
    format!(
        "{}segments:\n  - key: {segments}\n",
        with_key("z", key, flags)
    )
}

/// A segments file whose one segment is looked up in the store, in the set `key`.
fn looked_up(key: &str) -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, connection: mem, mode: lookup, key: {key}}}\n"
    )
}

/// The winner `x` in the earlier place and the loser `z` in the later one. `z` holds its own key and is served when
/// `served`, else it claims the key of `x` from the start.
fn winner_and_loser(served: bool, segments: &str) -> [Arc<Double>; 2] {
    let key = if served { OTHER_KEY } else { SERVED_KEY };
    let loser = Double::new(&segmented_z(key, "f.yaml", "seg/s.yaml"), ONE);
    loser.put("seg/s.yaml", segments);
    [Double::new(&keyed("x"), ONE), loser]
}

/// `z` now claims the key of `x`; the comment makes its file another size, which is the version of this double.
fn claim_the_key_of_x(loser: &Double, flags: &str, segments: &str) {
    loser.put(
        "sets/x.yaml",
        &format!("{}#\n", segmented_z(SERVED_KEY, flags, segments)),
    );
}

struct StoresToldCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
    /// What the store was told while the set loses, and once it stands.
    want: (&'static [&'static str], &'static [&'static str]),
}

/// The stores are told nothing of a flag set that loses a claim, and are told once when it starts to stand.
#[rstest]
#[case::a_set_that_was_never_served(StoresToldCase { served: false, want: (&[], &["losing-set"]) })]
#[case::a_served_set_whose_segments_file_changes_while_it_loses(StoresToldCase {
    served: true,
    want: (&["first"], &["first", "losing-set"]),
})]
#[tokio::test]
async fn the_stores_are_told_of_a_set_only_while_it_stands(#[case] case: StoresToldCase) {
    let first = if case.served { "first" } else { "losing-set" };
    let doubles = winner_and_loser(case.served, &looked_up(first));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    if case.served {
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        doubles[1].put("seg/s.yaml", &looked_up("losing-set"));
    }
    for _ in 0..3 {
        hand.read(1).await;
    }
    assert_eq!(hand.serves("z"), None, "it loses");
    assert_eq!(hand.told(), case.want.0, "while it loses");
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(1), "it stands");
    assert_eq!(hand.told(), case.want.1, "once it stands");
    for _ in 0..3 {
        hand.read(1).await;
    }
    assert_eq!(hand.told(), case.want.1, "and only once");
}

struct SetServedCase {
    /// Whether the later lane keeps its build only after the earlier place was merged.
    keeps_late: bool,
}

/// A lane that finishes before an earlier place has published its claim is served until it does, also at the start of
/// the relay, and what it served then is what it keeps (semaphore `choose`: `lastGood` is taken of every generation),
/// whether the lane keeps it before or after the earlier place is merged.
#[rstest]
#[case::kept_before_the_earlier_place_is_merged(SetServedCase { keeps_late: false })]
#[case::kept_after_the_earlier_place_is_merged(SetServedCase { keeps_late: true })]
#[tokio::test]
async fn a_set_served_before_an_earlier_place_was_first_read_is_kept(#[case] case: SetServedCase) {
    let doubles = winner_and_loser(false, &looked_up("early"));
    let mut hand = Hand::new(&doubles);
    let out = hand.pass(1).await;
    hand.merge(1, out);
    assert_eq!(hand.serves("z"), Some(1), "served first");
    if !case.keeps_late {
        hand.keep(1);
    }
    hand.read(0).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    hand.keep(1);
    doubles[1].put("f.yaml", "{");
    hand.read(1).await;
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "kept");
    assert_eq!(hand.told(), ["early"], "told");
}

struct WhatReleaseCase {
    /// Whether the losing lane makes a pass after the release was published and before it is merged.
    before_the_merge: bool,
}

/// A claim released while the losing place does not run: what the merge then serves is kept, with its commands told,
/// its files on `/info` and its date. The same when the release is published and not yet merged while the losing lane
/// makes a pass.
#[rstest]
#[case::the_losing_place_does_not_run(WhatReleaseCase { before_the_merge: false })]
#[case::the_release_is_published_and_not_merged_yet(WhatReleaseCase { before_the_merge: true })]
#[tokio::test]
async fn what_a_release_serves_is_kept_with_its_commands_files_and_date(
    #[case] case: WhatReleaseCase,
) {
    let files = ["flags g.yaml", "segments seg/t.yaml"];
    let doubles = winner_and_loser(true, &looked_up("first"));
    doubles[1].date("f.yaml", 1_600_000_000);
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "g.yaml", "seg/t.yaml");
    doubles[1].put("g.yaml", TWO);
    doubles[1].put("seg/t.yaml", &looked_up("losing-set"));
    doubles[1].date("g.yaml", 1_700_000_000);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    doubles[0].files().remove("sets/x.yaml");
    let release = hand.pass(0).await;
    if case.before_the_merge {
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "not merged yet");
    }
    hand.merge(0, release);
    hand.keep(0);
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(2), "served");
    assert_eq!(hand.told(), ["first", "losing-set"], "told");
    assert_eq!(hand.listed(), files, "/info");
    assert_eq!(hand.date(), Some(1_700_000_000), "date");
    // kept, not only served: a pass that cannot use the new files leaves all of it
    doubles[1].put("g.yaml", "{");
    doubles[1].put("seg/t.yaml", "{");
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(2), "stays");
    assert_eq!(hand.told(), ["first", "losing-set"], "once");
    assert_eq!(hand.listed(), files, "/info stays");
    assert_eq!(hand.date(), Some(1_700_000_000), "date stays");
}

/// An abandoned pass says nothing of what there is: a release serves the build that the last whole pass made, and the
/// lane keeps it, also when the listing of the abandoned pass no longer had its flag set file (semaphore `carry`: a
/// stopped pass drops what its round listed).
#[rstest]
#[tokio::test]
async fn a_build_released_after_an_abandoned_pass_is_kept() {
    let doubles = winner_and_loser(true, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "g.yaml", "seg/s.yaml");
    doubles[1].put("g.yaml", TWO);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    // the file of `z` is not listed, and the pass hangs on the flag file of another set of the place
    let held = doubles[1].files().remove("sets/x.yaml").unwrap_or_default();
    doubles[1].put("sets/w.yaml", &with_key("w", THIRD_KEY, "w.yaml"));
    doubles[1].put("w.yaml", ONE);
    hand.abandoned_pass(1, &doubles[1], "w.yaml").await;
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(2), "released");
    // the file is listed again and its new flag file cannot be used: what was served stays
    doubles[1].put("sets/x.yaml", &held);
    doubles[1].put("g.yaml", "{");
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(2), "kept");
}

/// A pass that was running while its claim was released, and that read everything, is served when it is merged
/// (semaphore `consumer.go`: `onSet`, then `choose` takes the new build).
#[rstest]
#[tokio::test]
async fn a_whole_read_that_overlaps_a_release_is_served() {
    let doubles = winner_and_loser(true, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "g.yaml", "seg/s.yaml");
    doubles[1].put("g.yaml", TWO);
    hand.read(1).await;
    doubles[0].files().remove("sets/x.yaml");
    let release = hand.pass(0).await;
    doubles[1].put("g.yaml", ONE);
    let overlapping = hand.pass(1).await;
    hand.merge(0, release);
    hand.merge(1, overlapping);
    hand.keep(0);
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(1), "served by the overlapping pass");
    // kept, not only served
    doubles[1].put("g.yaml", "{");
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "kept");
}

struct ThrottledSetCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
}

/// A pass in which only the read of the flag set file is refused by the request limit, the flag files coming from the
/// cache, keeps the last full read of a losing flag set too.
#[rstest]
#[case::a_set_that_was_served(ThrottledSetCase { served: true })]
#[case::a_set_that_was_never_served(ThrottledSetCase { served: false })]
#[tokio::test]
async fn a_throttled_set_file_alone_keeps_the_last_full_read_of_a_losing_set(
    #[case] case: ThrottledSetCase,
) {
    let doubles = winner_and_loser(case.served, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    if case.served {
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
    }
    doubles[1].put("f.yaml", TWO);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    *doubles[1]
        .set_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
    let file = doubles[1].files().get("sets/x.yaml").cloned();
    doubles[1].put("sets/x.yaml", &format!("{}#\n", file.unwrap_or_default()));
    hand.read(1).await;
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(2), "released");
}

/// A narrower prefix that was never listed is not stood in by the files that a wider one listed: the whole last good
/// version stays.
#[rstest]
#[tokio::test]
async fn a_narrower_prefix_that_was_never_listed_keeps_the_whole_version() {
    let set = |prefix: &str| format!("name: x\npublic: true\nflags:\n  - prefix: {prefix}\n");
    let double = Double::new(&set("p/"), ONE);
    double.put("p/f.yaml", ONE);
    double.put("p/a/g.yaml", &ONE.replace("one:", "three:"));
    let mut hand = Hand::new(std::slice::from_ref(&double));
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(2), "read");
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("p/a/");
    double.put("sets/x.yaml", &format!("{}#\n", set("p/a/")));
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(2), "cannot be listed");
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "listed");
}

/// A file whose flag set does not hold its key, or held it and then lost it to an earlier file, is not served: a
/// problem of it keeps no previous version (semaphore `KeptPrevious: chosen != nil`).
#[rstest]
#[case::a_set_that_only_ever_lost(false)]
#[case::a_served_set_that_lost_its_key(true)]
#[tokio::test]
async fn a_set_without_its_key_keeps_no_previous_version(#[case] served: bool) {
    let doubles = winner_and_loser(served, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    if served {
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        hand.read(1).await;
    }
    doubles[1].put("sets/x.yaml", "name: z\nflags: [not a list");
    // the second pass finds the refused file unchanged
    for pass in 1..=2 {
        hand.read(1).await;
        let report = hand.status.report();
        let kept: Vec<bool> = report
            .place
            .invalid
            .iter()
            .map(|file| file.kept_previous)
            .collect();
        assert_eq!(kept, [false], "pass {pass}");
    }
}

/// A served flag set that loses, with changed segments files, makes its segment provider once and not on every pass:
/// each provider that is made reads the metadata of its snapshot segment once.
#[rstest]
#[tokio::test]
async fn a_served_loser_makes_its_segment_provider_once() {
    let snapshot = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: mem, mode: snapshot}\n";
    let doubles = winner_and_loser(true, snapshot);
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.store.meta_calls(), 1, "the served provider");
    claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
    doubles[1].put(
        "seg/s.yaml",
        &format!("{snapshot}  - {{name: o, members: [u]}}\n"),
    );
    for pass in 1..=3 {
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "pass {pass}: it loses");
        assert_eq!(hand.store.meta_calls(), 2, "pass {pass}: one provider");
    }
}

struct LosingSetCase {
    served: bool,
}

/// A losing flag set whose files are unchanged merges its flags and terms once.
#[rstest]
#[case::a_set_that_was_never_served(LosingSetCase { served: false })]
#[case::a_served_set_whose_flag_file_changes_while_it_loses(LosingSetCase { served: true })]
#[tokio::test]
async fn a_losing_set_with_unchanged_files_merges_once(#[case] case: LosingSetCase) {
    let doubles = winner_and_loser(case.served, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    if case.served {
        hand.read(1).await;
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        doubles[1].put("f.yaml", TWO);
    }
    let before = hand.stats(1).flag_merges;
    for pass in 1..=3 {
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "pass {pass}");
        assert_eq!(
            hand.stats(1).flag_merges,
            before.saturating_add(1),
            "pass {pass}"
        );
    }
}

struct ProviderLosingCase {
    served: bool,
    /// The providers held while the set loses.
    want: usize,
}

/// `segment_providers_held` counts the provider held for a losing build beside the served one.
#[rstest]
#[case::a_set_that_was_never_served(ProviderLosingCase { served: false, want: 1 })]
#[case::a_served_set_whose_segments_file_changes_while_it_loses(ProviderLosingCase {
    served: true,
    want: 2,
})]
#[tokio::test]
async fn the_provider_of_a_losing_build_is_counted_as_held(#[case] case: ProviderLosingCase) {
    let doubles = winner_and_loser(case.served, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    if case.served {
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        doubles[1].put("seg/s.yaml", &looked_up("losing-set"));
    }
    hand.read(1).await;
    let held = |hand: &Hand| hand.stats(1).segment_providers_held;
    assert_eq!(hand.serves("z"), None, "it loses");
    assert_eq!(held(&hand), case.want, "while it loses");
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(held(&hand), 1, "once it stands");
}

/// Which part of the bootstrap file names the one flag source of a relay.
#[derive(Clone, Copy)]
enum Named {
    Block,
    SetSource,
}

/// How the first look of that source goes.
#[derive(Clone, Copy)]
enum FirstLook {
    Fails,
    Silent,
}

/// Where the block of these tests keeps its one flag file: a double steers the listing of a prefix that starts `set`, so
/// the block's listing fails or waits as that of a flag set source does.
const BLOCK_PLACE: &str = "setblock/";

/// The `flags` block that lists [`BLOCK_PLACE`] of the first double.
fn block_of_one_file() -> DefaultSet {
    DefaultSet {
        sources: vec![semaffore_config::Entry {
            connection: Some("c0".to_owned()),
            key: None,
            prefix: Some(BLOCK_PLACE.to_owned()),
        }],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    }
}

struct ReadinessAfterCase {
    named: Named,
    first: FirstLook,
    before: Readiness,
}

/// semaphore `flagdata.Consumer`: `neverRead` holds the places of `flagSets.sources` only. A flag set source that
/// fails its first look keeps the relay not ready; the `flags` block waits for its first look and is then ready,
/// `degraded`, whether or not the look worked.
#[rstest]
#[case::the_block_fails_its_first_look(ReadinessAfterCase {
    named: Named::Block,
    first: FirstLook::Fails,
    before: Readiness::Ready("degraded"),
})]
#[case::a_flag_set_source_fails_its_first_look(ReadinessAfterCase {
    named: Named::SetSource,
    first: FirstLook::Fails,
    before: Readiness::NotReady("flag-source-unread"),
})]
#[case::the_block_has_not_answered(ReadinessAfterCase {
    named: Named::Block,
    first: FirstLook::Silent,
    before: Readiness::NotReady("waiting-for-flag-sets"),
})]
#[case::a_flag_set_source_has_not_answered(ReadinessAfterCase {
    named: Named::SetSource,
    first: FirstLook::Silent,
    before: Readiness::NotReady("waiting-for-flag-sets"),
})]
#[tokio::test(flavor = "multi_thread")]
async fn readiness_after_the_first_look_of_the_block_and_of_a_flag_set_source(
    #[case] case: ReadinessAfterCase,
) {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    match case.first {
        FirstLook::Fails => a.fail.store(true, Ordering::SeqCst),
        FirstLook::Silent => a.gated.store(true, Ordering::SeqCst),
    }
    let (which, block): (&[usize], _) = match case.named {
        Named::Block => (&[], Some(block_of_one_file())),
        Named::SetSource => (&[0], None),
    };
    let rig = Rig::start_from(&[Arc::clone(&a)], which, None, block);
    rig.status.bootstrapped();
    let passes = match case.first {
        FirstLook::Fails => {
            rig.passes(1).await;
            assert_eq!(rig.status.readiness(), case.before);
            a.fail.store(false, Ordering::SeqCst);
            rig.schedule.tick();
            2
        }
        FirstLook::Silent => {
            assert_eq!(rig.status.readiness(), case.before);
            a.gate.add_permits(100);
            1
        }
    };
    assert!(rig.status.started(), "/startupz");
    rig.passes(passes).await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("serving"),
        "after the source was read"
    );
    rig.stopped().await;
}

/// Start the watchdog of the start bound over `status` and let the bound fall. Returns whether it ended the start.
fn start_bound_falls(status: &Arc<Status>) -> bool {
    let waiter = ManualWaiter::new();
    let (_stop, signal) = watch::channel(false);
    let mut watchdog = std::pin::pin!(semaffore::app::start_watchdog(
        Arc::clone(status),
        signal,
        START,
        &waiter
    ));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(watchdog.as_mut().poll(&mut context).is_pending());
    waiter.tick();
    watchdog.as_mut().poll(&mut context).is_ready()
}

/// Which places of a relay never answer when the start bound falls.
#[derive(Clone, Copy)]
enum AtBound {
    /// The `flags` block is the one source, and hangs.
    Block,
    /// The block fails its first look at once.
    BlockFails,
    /// The block hangs beside a flag set source that answers.
    BlockBesideSource,
    /// Two flag set sources, one of which hangs.
    Sources,
}

/// The relay of one row, the double that never answers (none: its listing fails at once) and the passes to wait for.
fn rig_at_bound(at_bound: AtBound) -> (Rig, Option<Arc<Double>>, u64) {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    let b = Double::new(SET, ONE);
    let both = vec![Arc::clone(&a), b];
    let (doubles, which, block, hangs, passes): (_, &[usize], _, _, u64) = match at_bound {
        AtBound::Block => (both, &[], Some(block_of_one_file()), true, 0),
        AtBound::BlockFails => (both, &[], Some(block_of_one_file()), false, 1),
        AtBound::BlockBesideSource => (both, &[1], Some(block_of_one_file()), true, 1),
        AtBound::Sources => (both, &[0, 1], None, true, 1),
    };
    if hangs {
        a.hang.store(true, Ordering::SeqCst);
    } else {
        a.fail.store(true, Ordering::SeqCst);
    }
    let rig = Rig::start_from(&doubles, which, None, block);
    (rig, hangs.then_some(a), passes)
}

struct StartBoundCase {
    at_bound: AtBound,
    before: Readiness,
    after: Readiness,
    exits: bool,
}

/// semaphore `Consumer.expire`: the start fails at the bound only when a place of `flagSets.sources` was never read.
/// The `flags` block is in no such list: the relay is then ready, `degraded`, and goes on. Run against semaphore `main`.
#[rstest]
#[case::the_block_never_answers(StartBoundCase {
    at_bound: AtBound::Block,
    before: Readiness::NotReady("waiting-for-flag-sets"),
    after: Readiness::Ready("degraded"),
    exits: false,
})]
#[case::the_block_fails_at_once(StartBoundCase {
    at_bound: AtBound::BlockFails,
    before: Readiness::Ready("degraded"),
    after: Readiness::Ready("degraded"),
    exits: false,
})]
#[case::the_block_never_answers_beside_a_source_that_does(StartBoundCase {
    at_bound: AtBound::BlockBesideSource,
    before: Readiness::NotReady("waiting-for-flag-sets"),
    after: Readiness::Ready("degraded"),
    exits: false,
})]
#[case::a_flag_set_source_never_answers(StartBoundCase {
    at_bound: AtBound::Sources,
    before: Readiness::NotReady("waiting-for-flag-sets"),
    after: Readiness::NotReady("waiting-for-flag-sets"),
    exits: true,
})]
#[tokio::test(flavor = "multi_thread")]
async fn the_start_bound_fails_the_start_only_for_a_flag_set_source_never_read(
    #[case] case: StartBoundCase,
) {
    let (rig, silent, passes) = rig_at_bound(case.at_bound);
    rig.status.bootstrapped();
    rig.passes(passes).await;
    if let Some(silent) = &silent {
        silent.parked().await;
    }
    assert_eq!(rig.status.readiness(), case.before, "before");
    assert!(rig.status.started(), "/startupz before");

    assert_eq!(start_bound_falls(&rig.status), case.exits);
    assert_eq!(rig.status.readiness(), case.after, "after");
    assert!(rig.status.started(), "/startupz after");
    // a relay whose bound found nothing wrong did not time out
    let timed_out = !matches!(case.at_bound, AtBound::BlockFails);
    assert_eq!(
        rig.status.start_timed_out(),
        timed_out,
        "/info startTimedOut"
    );
    rig.stopped().await;
}

/// semaphore `tellProblem` of a `flags` block whose read the start bound cuts: the line says what is served of it.
#[rstest]
#[case::nothing_restored(
    false,
    "keptPrevious=false serving=\"the flag set is not served until the file is fixed\""
)]
#[case::a_restored_copy(
    true,
    "keptPrevious=true serving=\"the flag set keeps serving its last good version\""
)]
#[tokio::test(flavor = "multi_thread")]
async fn the_line_of_a_flags_block_cut_at_the_start_bound(
    #[case] restored: bool,
    #[case] served: &str,
) {
    let (a, cache) = restored_block().await;
    a.hang.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        restored.then(|| -> Box<dyn SnapshotCache> { Box::new(cache) }),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;

    let logs = capture_logs();
    assert!(!start_bound_falls(&rig.status));

    let told = logs.text();
    let lines: Vec<&str> = told
        .lines()
        .filter_map(|line| Some(line.split_once("semaffore::app::shutdown: ")?.1))
        .collect();
    let want = format!(
        "flag data: a flag set file is not usable file=\"the flags section of the bootstrap file\" reason=flags c0/{BLOCK_PLACE}: {START_CUT} {served} flagSet=\"default\""
    );
    assert_eq!(lines, [want]);
    rig.stopped().await;
}

/// How the first pass of a restored flag set source stands when the start bound falls.
#[derive(Clone, Copy)]
enum FirstPass {
    Hangs,
    Panics,
    RunsPastItsBound,
}

/// semaphore `Consumer.decide`: a flag set source whose restored copy is served is no place that was never read, so the
/// start bound ends the wait for its listing and does not fail the start, whatever its first pass did.
#[rstest]
#[case::the_first_pass_hangs("the first pass hangs", FirstPass::Hangs)]
#[case::the_first_pass_panics("the first pass panics", FirstPass::Panics)]
#[case::the_first_pass_is_abandoned_at_its_bound(
    "the first pass is abandoned at its bound",
    FirstPass::RunsPastItsBound
)]
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_source_that_never_answers_is_ready_at_the_start_bound(
    #[case] name: &str,
    #[case] first_pass: FirstPass,
) {
    let saved = |restores| Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores,
    };
    let first_cache = saved(Vec::new());
    let records = first_cache.records.clone();
    let mut writes = records.subscribe();
    let a = Double::new(SET, ONE);
    let first = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(first_cache));
    let saved_one = tokio::time::timeout(test_timeout(), writes.wait_for(|sets| !sets.is_empty()))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(saved_one, "{name}: no save");
    first.stopped().await;
    let cache = saved(records.borrow().clone());

    match first_pass {
        FirstPass::Panics => a.panics.store(true, Ordering::SeqCst),
        FirstPass::Hangs | FirstPass::RunsPastItsBound => a.hang.store(true, Ordering::SeqCst),
    }
    let rig = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(cache));
    rig.status.bootstrapped();
    a.parked().await;
    match first_pass {
        FirstPass::Hangs => {}
        FirstPass::Panics => rig.passes(1).await,
        FirstPass::RunsPastItsBound => {
            rig.bound.tick();
            rig.passes(1).await;
        }
    }
    assert!(!rig.status.flag_sources_read(), "{name}");

    assert!(!start_bound_falls(&rig.status), "{name}");
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("degraded"),
        "{name}"
    );
    assert_eq!(rig.serves("x"), Some(1), "{name}: the restored copy");
    rig.stopped().await;
}

/// How the first of two flag set sources stands when the start bound falls, beside one that was never read.
#[derive(Clone, Copy)]
enum Beside {
    /// It listed its flag set files and could read none of them.
    Unreadable,
    /// It was read, and its listing failed after that.
    ReadThenDown,
}

struct LineStartCase {
    first: Beside,
    named: &'static str,
}

/// semaphore `Consumer.noteTimeout`: the line of the bound names the flag set sources that were never read, and no
/// other: one whose flag set files none could be read is such a source, one that was read and failed later is not.
#[rstest]
#[case::listed_and_unreadable(LineStartCase {
    first: Beside::Unreadable,
    named: r#"["c0/sets/", "c1/sets/"]"#,
})]
#[case::read_then_down(LineStartCase { first: Beside::ReadThenDown, named: r#"["c1/sets/"]"# })]
#[tokio::test(flavor = "multi_thread")]
async fn the_line_of_the_start_bound_names_the_places_that_were_never_read(
    #[case] case: LineStartCase,
) {
    let logs = capture_logs();
    let (a, b) = (Double::new(SET, ONE), Double::new(SET, ONE));
    b.hang.store(true, Ordering::SeqCst);
    if matches!(case.first, Beside::Unreadable) {
        *a.unreadable.lock().unwrap_or_else(PoisonError::into_inner) = vec!["sets/x.yaml"];
    }
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    rig.passes(1).await;
    b.parked().await;
    if matches!(case.first, Beside::ReadThenDown) {
        a.fail.store(true, Ordering::SeqCst);
        rig.schedule.tick();
        rig.passes(2).await;
    }
    assert!(start_bound_falls(&rig.status));
    assert_eq!(logs.lines_with(&format!("sources={}", case.named)), 1);
    rig.stopped().await;
}

/// A double that holds one flag file of the `flags` block, and a cache with the copy that an earlier run of the block
/// saved.
async fn restored_block() -> (Arc<Double>, Saved) {
    restored_block_of(block_of_one_file).await
}

/// [`restored_block`] for the block that `block` defines; every place of it that the double does not hold is empty.
async fn restored_block_of(block: fn() -> DefaultSet) -> (Arc<Double>, Saved) {
    let saved = |restores| Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores,
    };
    let first_cache = saved(Vec::new());
    let records = first_cache.records.clone();
    let mut writes = records.subscribe();
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    a.put(SEGMENTS_FILE, SEGMENTS);
    let first = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(first_cache)),
        Some(block()),
    );
    let saved_one = tokio::time::timeout(test_timeout(), writes.wait_for(|sets| !sets.is_empty()))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(saved_one, "no save");
    first.stopped().await;
    let cache = saved(records.borrow().clone());
    (a, cache)
}

/// What the read of a restored `flags` block does after the start bound cut it.
#[derive(Clone, Copy)]
enum AfterCut {
    Answers,
    Fails,
    RunsPastItsBound,
}

/// What `/info` says of the flag sources: `restoredUnconfirmed`, the reasons of the `invalid` entries, `invalidCount`
/// and `flagSets`.
fn info_of_the_sources(rig: &Rig) -> serde_json::Value {
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap_or_default();
    let field = |name: &str| info.pointer(&format!("/flagSources/{name}")).cloned();
    let reasons: Vec<serde_json::Value> = field("invalid")
        .iter()
        .filter_map(serde_json::Value::as_array)
        .flatten()
        .filter_map(|file| file.get("reason").cloned())
        .collect();
    serde_json::json!({
        "restoredUnconfirmed": field("restoredUnconfirmed"),
        "invalid": reasons,
        "invalidCount": field("invalidCount"),
        "flagSets": field("flagSets"),
    })
}

/// The pass after the cut one, which goes as `then` says.
async fn next_read(rig: &Rig, a: &Double, then: AfterCut) {
    let next = a.lists().saturating_add(1);
    match then {
        AfterCut::Answers => a.gate.add_permits(100),
        AfterCut::Fails => {
            a.fail.store(true, Ordering::SeqCst);
            a.gate.add_permits(100);
        }
        AfterCut::RunsPastItsBound => {}
    }
    rig.schedule.tick();
    if matches!(then, AfterCut::RunsPastItsBound) {
        a.listed(next).await;
        rig.bound.tick();
    }
    rig.passes(2).await;
}

/// semaphore with a restored copy of the `flags` block whose read hangs: the copy counts as `restoredUnconfirmed`
/// while the read runs, and stays served when the start bound cuts it; the block is then listed as not usable, keeping
/// what it had, until a read of the block answers. Run against semaphore `main` (semaphore#858, #873).
#[rstest]
#[case::the_read_answers("the read answers", AfterCut::Answers)]
#[case::the_read_fails("the read fails", AfterCut::Fails)]
#[case::the_read_runs_past_its_bound("the read runs past its bound", AfterCut::RunsPastItsBound)]
#[tokio::test(flavor = "multi_thread")]
async fn info_of_a_restored_block_that_never_answers_before_and_after_the_start_bound(
    #[case] name: &str,
    #[case] then: AfterCut,
) {
    let waiting = serde_json::json!(
        {"restoredUnconfirmed": 1, "invalid": [], "invalidCount": 0, "flagSets": 0}
    );
    let back = serde_json::json!(
        {"restoredUnconfirmed": null, "invalid": [], "invalidCount": 0, "flagSets": 1}
    );
    // semaphore `onUnreadable`: what a later pass finds of the block stands for the cut read
    let refused = serde_json::json!(
        {"restoredUnconfirmed": null, "invalid": ["flags: the store cannot list a prefix now (error)"], "invalidCount": 1, "flagSets": 1}
    );
    let (a, cache) = restored_block().await;
    // what the cache directory holds: the restored copy until a save replaces it
    let disk = cache.records.clone();
    disk.send_replace(cache.restores.clone());
    let names = cache.names.clone();
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), Some(1), "{name}: before the bound");
    assert_eq!(info_of_the_sources(&rig), waiting, "{name}: before");

    assert!(!start_bound_falls(&rig.status), "{name}");
    assert_eq!(rig.serves("default"), Some(1), "{name}: after the bound");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));

    rig.passes(1).await;
    assert_eq!(info_of_the_sources(&rig), refused, "{name}: the cut pass");
    next_read(&rig, &a, then).await;
    let (ready, want) = match then {
        AfterCut::Answers => ("serving", &back),
        AfterCut::Fails | AfterCut::RunsPastItsBound => ("degraded", &refused),
    };
    assert_eq!(rig.serves("default"), Some(1), "{name}: the read ended");
    let ready = Readiness::Ready(ready);
    assert_eq!(rig.status.readiness(), ready, "{name}: the read ended");
    assert_eq!(&info_of_the_sources(&rig), want, "{name}: the read ended");
    // semaphore counts a pass whose listing of a `flags` entry failed as a pass, not as a failed one
    if matches!(then, AfterCut::Fails) {
        assert_eq!(rig.status.report().tally.failures, 0, "{name}: failures");
    }
    rig.stopped().await;

    // the next start, with a store that does not answer, serves the block from the saved copy
    let saved = Saved {
        names,
        records: watch::channel(Vec::new()).0,
        restores: disk.borrow().clone(),
    };
    a.fail.store(false, Ordering::SeqCst);
    a.hang.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let again = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(saved)),
        Some(block_of_one_file()),
    );
    a.listed(looks).await;
    assert_eq!(again.serves("default"), Some(1), "{name}: after a restart");
    again.stopped().await;
}

/// How the first read of the `flags` block goes.
#[derive(Clone, Copy, Debug)]
enum Read {
    Answers,
    /// The listing fails at once.
    Fails,
    /// No answer; the read is abandoned at the pass bound only after the start bound.
    Hangs,
    /// No answer until after the start bound, then an error.
    HangsThenErrors,
    /// No answer until after the start bound, then the files.
    HangsThenAnswers,
    Panics,
    /// Abandoned at the pass bound, before the start bound.
    Abandoned,
}

/// What an operator sees at one moment: `/startupz` is 200, `/readyz`, whether the flag of the block is served,
/// `invalidCount` and the number of `invalid` entries of `/info`, and `startTimedOut`.
#[derive(Debug, PartialEq, Eq)]
struct Seen272 {
    started: bool,
    readyz: Readiness,
    served: bool,
    invalid_count: u64,
    listed: usize,
    timed_out: bool,
}

/// `served`; `invalid`: the block is listed as not usable; `timed_out`.
fn cell(readyz: Readiness, served: bool, invalid: bool, timed_out: bool) -> Seen272 {
    Seen272 {
        started: true,
        readyz,
        served,
        invalid_count: u64::from(invalid),
        listed: usize::from(invalid),
        timed_out,
    }
}

fn waiting(served: bool) -> Seen272 {
    cell(
        Readiness::NotReady("waiting-for-flag-sets"),
        served,
        false,
        false,
    )
}

fn degraded(served: bool, invalid: bool, timed_out: bool) -> Seen272 {
    cell(Readiness::Ready("degraded"), served, invalid, timed_out)
}

fn serving(timed_out: bool) -> Seen272 {
    cell(Readiness::Ready("serving"), true, false, timed_out)
}

fn empty(timed_out: bool) -> Seen272 {
    cell(Readiness::Ready("empty"), false, false, timed_out)
}

/// One history of the `flags` block, observed in this order: before the start bound, at it, after the late outcome
/// (what the first read ends with after the bound, else a further read that goes as the first), after a read that works,
/// and after a reload that removes the block.
struct History {
    restored: bool,
    /// A flag set source that lists no flag set stands beside the block.
    beside: bool,
    first: Read,
    want: [Seen272; 5],
}

const fn row(restored: bool, first: Read, want: [Seen272; 5]) -> History {
    History {
        restored,
        beside: false,
        first,
        want,
    }
}

const fn beside(first: Read, want: [Seen272; 5]) -> History {
    History {
        restored: false,
        beside: true,
        first,
        want,
    }
}

fn fails(kept: bool) -> [Seen272; 5] {
    [
        degraded(kept, true, false),
        degraded(kept, true, false),
        degraded(kept, true, false),
        serving(false),
        empty(false),
    ]
}

fn answers() -> [Seen272; 5] {
    [
        serving(false),
        serving(false),
        serving(false),
        serving(false),
        empty(false),
    ]
}

fn cut(kept: bool) -> [Seen272; 5] {
    [
        waiting(kept),
        degraded(kept, true, true),
        degraded(kept, true, true),
        serving(true),
        empty(true),
    ]
}

fn late(kept: bool) -> [Seen272; 5] {
    [
        waiting(kept),
        degraded(kept, true, true),
        serving(true),
        serving(true),
        empty(true),
    ]
}

fn lost(kept: bool) -> [Seen272; 5] {
    [
        degraded(kept, false, false),
        degraded(kept, false, false),
        degraded(kept, false, false),
        serving(false),
        empty(false),
    ]
}

fn seen_272(rig: &Rig) -> Seen272 {
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap_or_default();
    let field = |name: &str| info.pointer(&format!("/flagSources/{name}"));
    Seen272 {
        started: rig.status.started(),
        readyz: rig.status.readiness(),
        served: rig.serves("default").is_some(),
        invalid_count: field("invalidCount")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_default(),
        listed: field("invalid")
            .and_then(serde_json::Value::as_array)
            .map_or(0, Vec::len),
        timed_out: field("startTimedOut")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or_default(),
    }
}

/// Tick until `double` was listed `count` times: a tick releases the wait of whichever lane took it, so it is given
/// again until then. Not waited for by a count of passes: a pass that fails again after one that failed is not counted,
/// and a tick of the bound that was left over fails a pass.
async fn listed_by_ticks(rig: &Rig, double: &Double, count: u64) {
    rig.ticks_until("the count was not reached", || double.lists() >= count)
        .await;
}

/// Abandon the read of `double` that hangs, and tick the schedule until it is listed again. One waiter measures the
/// passes of every lane, so with a source `beside` the block a tick of it may go to the pass of that source: it is
/// given again until the lane of `double` has moved, and the ticks that no pass took are then taken back.
async fn abandon_the_hung_read(rig: &Rig, double: &Double, beside: bool) {
    let next = double.lists().saturating_add(1);
    if !beside {
        // the one lane: its hung pass alone waits on the bound, so one tick abandons it and none is left over
        rig.bound.tick();
    }
    rig.ticks_until("the hung read was not abandoned", || {
        let listed = double.lists() >= next;
        if beside && !listed {
            rig.bound.tick();
        }
        listed
    })
    .await;
    rig.bound.withdraw();
}

/// Let the lane of `double` read it and merge what it read: the lane is past that once it starts the read after.
async fn read_again(rig: &Rig, double: &Double) {
    let next = double.lists().saturating_add(1);
    listed_by_ticks(rig, double, next).await;
    listed_by_ticks(rig, double, next.saturating_add(1)).await;
}

/// What the first read comes to after the start bound; when it has ended already, a further read that goes as it did.
async fn late_outcome(rig: &Rig, a: &Double, first: Read, beside: bool) {
    match first {
        Read::Answers | Read::Fails | Read::Panics => read_again(rig, a).await,
        // semaphore cuts a read that is open at the start bound, so what comes later is the outcome of the next one
        Read::Abandoned | Read::Hangs => {
            let next = a.lists().saturating_add(1);
            listed_by_ticks(rig, a, next).await;
            // the read after the abandoned one hangs too: the lane is past the merge of that one
            abandon_the_hung_read(rig, a, beside).await;
            // a listing is counted before it looks whether it hangs: cleared in between, it would end, and the tick
            // that is to abandon it would be left to abandon a later read that works
            let mut held = a.held_lists.subscribe();
            let last = next.saturating_add(1);
            let holds = tokio::time::timeout(test_timeout(), held.wait_for(|n| *n >= last))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(holds, "the last listing hangs");
        }
        Read::HangsThenErrors | Read::HangsThenAnswers => {
            a.fail
                .store(matches!(first, Read::HangsThenErrors), Ordering::SeqCst);
            a.gate.add_permits(100);
            read_again(rig, a).await;
        }
    }
}

/// Drive one history and give what was seen at its five moments.
async fn run_history(restored: bool, beside: bool, first: Read) -> Vec<Seen272> {
    let (a, cache) = block_of_history(restored).await;
    let none = Double::new(SET, ONE);
    none.files().clear();
    arm(&a, first);
    let looks = a.lists().saturating_add(1);
    let which: &[usize] = if beside { &[1] } else { &[] };
    let rig = Rig::start_from(
        &[Arc::clone(&a), Arc::clone(&none)],
        which,
        cache,
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    let mut seen = Vec::new();

    a.listed(looks).await;
    let others = u64::from(beside);
    first_passes(&rig, first, others).await;
    seen.push(seen_272(&rig));

    cut_at_the_start_bound(&rig, first, others).await;
    seen.push(seen_272(&rig));

    late_outcome(&rig, &a, first, beside).await;
    seen.push(seen_272(&rig));

    read_that_works(&rig, &a, first, beside).await;
    seen.push(seen_272(&rig));

    remove_the_block(&rig, which).await;
    seen.push(seen_272(&rig));
    rig.stopped().await;
    seen
}

/// The source of the block of a history, with its cache when a copy of it is restored.
async fn block_of_history(restored: bool) -> (Arc<Double>, Option<Box<dyn SnapshotCache>>) {
    if restored {
        let (a, cache) = restored_block().await;
        let cache: Box<dyn SnapshotCache> = Box::new(cache);
        (a, Some(cache))
    } else {
        let a = Double::new(SET, ONE);
        a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
        (a, None)
    }
}

/// Make the first read of `a` go as `first` says.
fn arm(a: &Double, first: Read) {
    match first {
        Read::Answers => {}
        Read::Fails => a.fail.store(true, Ordering::SeqCst),
        Read::Panics => a.panics.store(true, Ordering::SeqCst),
        Read::Abandoned => a.hang.store(true, Ordering::SeqCst),
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers => {
            a.gated.store(true, Ordering::SeqCst);
        }
    }
}

/// The passes that end before the start bound, `others` being the sources beside the block.
async fn first_passes(rig: &Rig, first: Read, others: u64) {
    match first {
        Read::Answers | Read::Fails | Read::Panics => rig.passes(others.saturating_add(1)).await,
        Read::Abandoned => {
            // the source beside the block has ended its pass, so the tick can only go to the block
            rig.passes(others).await;
            rig.bound.tick();
            rig.passes(others.saturating_add(1)).await;
        }
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers => rig.passes(others).await,
    }
}

async fn cut_at_the_start_bound(rig: &Rig, first: Read, others: u64) {
    start_bound_falls(&rig.status);
    if matches!(
        first,
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers
    ) {
        // the cut pass ends
        rig.passes(others.saturating_add(1)).await;
    }
}

/// Clear the faults of `a` and wait for a read of the block that works.
async fn read_that_works(rig: &Rig, a: &Double, first: Read, beside: bool) {
    for fault in [&a.fail, &a.panics, &a.hang, &a.gated] {
        fault.store(false, Ordering::SeqCst);
    }
    if matches!(first, Read::Abandoned | Read::Hangs) {
        abandon_the_hung_read(rig, a, beside).await;
    }
    read_again(rig, a).await;
    // one read that works restores `serving`, and the row looks right after it. The exception is the row that abandons
    // beside another source: a tick of the bound that the pass of that source gave back late may fail this read
    // (no row abandons a read beside a source, so `Abandoned` needs no such wait)
    if beside && matches!(first, Read::Hangs) {
        let status = Arc::clone(&rig.status);
        rig.ticks_until("the read of the block beside a source is merged", || {
            status.readiness() == Readiness::Ready("serving")
        })
        .await;
    }
}

/// Reload with the places of `which` only, so without the block, and wait for the relay to be empty.
async fn remove_the_block(rig: &Rig, which: &[usize]) {
    let mut passes = rig.status.subscribe();
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: which
            .iter()
            .map(|i| SetSource {
                connection: format!("c{i}"),
                prefix: "sets/".to_owned(),
            })
            .collect(),
        default_set: None,
    });
    // the reload merges twice, with the answer of the block dropped and then without its place, and a read that was
    // running may merge too: waited for by what the last of them says. Every row ends `empty`; one that does not is
    // waited for up to the guard and then fails on what was seen
    let status = Arc::clone(&rig.status);
    let _ = tokio::time::timeout(
        test_timeout(),
        passes.wait_for(|_| status.readiness() == Readiness::Ready("empty")),
    )
    .await;
}

/// The state table of the `flags` block (issue #272): {no restored copy, a restored one} x {how the first read goes} x
/// {the moment it is looked at}. Every state is as semaphore `flagdata.Consumer` has it. A case marked "run" was run
/// against semaphore `main`; one marked "from reading" follows its source: a failed or abandoned pass keeps the units
/// (so the cut read stays listed), a panic or an abandoned pass leaves a place incomplete and lists no file, and
/// `startTimedOut` is never taken back.
#[rstest]
// from reading
#[case::cold_answers(row(false, Read::Answers, answers()))]
// from reading
#[case::restored_answers(row(true, Read::Answers, answers()))]
// run: before and at the bound
#[case::cold_fails(row(false, Read::Fails, fails(false)))]
// run: before and at the bound
#[case::restored_fails(row(true, Read::Fails, fails(true)))]
// run: before and at the bound
#[case::cold_hangs(row(false, Read::Hangs, cut(false)))]
// run: before and at the bound
#[case::restored_hangs(row(true, Read::Hangs, cut(true)))]
// from reading: the late outcome
#[case::cold_hangs_then_errors(row(false, Read::HangsThenErrors, cut(false)))]
// from reading: the late outcome
#[case::restored_hangs_then_errors(row(true, Read::HangsThenErrors, cut(true)))]
// from reading
#[case::cold_hangs_then_answers(row(false, Read::HangsThenAnswers, late(false)))]
// run: up to the late answer
#[case::restored_hangs_then_answers(row(true, Read::HangsThenAnswers, late(true)))]
// from reading
#[case::cold_panics(row(false, Read::Panics, lost(false)))]
// from reading
#[case::restored_panics(row(true, Read::Panics, lost(true)))]
// from reading
#[case::cold_abandoned(row(false, Read::Abandoned, lost(false)))]
// from reading
#[case::restored_abandoned(row(true, Read::Abandoned, lost(true)))]
// from reading (the bound itself was run)
#[case::beside_a_source_hangs(beside(Read::Hangs, cut(false)))]
// from reading
#[case::beside_a_source_hangs_then_errors(beside(Read::HangsThenErrors, cut(false)))]
#[tokio::test(flavor = "multi_thread")]
async fn every_state_of_the_flags_block_is_as_semaphore_has_it(#[case] history: History) {
    const MOMENTS: [&str; 5] = [
        "before the start bound",
        "at the start bound",
        "after the late outcome",
        "after a read that works",
        "after the block is removed",
    ];
    let History {
        restored,
        beside,
        first,
        want,
    } = history;
    let seen = run_history(restored, beside, first).await;
    let wrong: Vec<String> = MOMENTS
        .iter()
        .zip(seen.into_iter().zip(want))
        .filter(|(_, (seen, want))| seen != want)
        .map(|(moment, (seen, want))| format!("{moment}:\n  seen {seen:?}\n  want {want:?}"))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A `flags` block that the start bound cut, and whose read keeps failing, is `degraded` and no more: the unknown
/// fields of the flag set sources are still told.
#[rstest]
#[tokio::test]
async fn a_cut_flags_block_does_not_hold_back_the_unknown_fields_of_the_sources() {
    let logs = capture_logs();
    let block = Double::new(SET, ONE);
    block.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    block.hang.store(true, Ordering::SeqCst);
    let source = Double::new(SET, &format!("{ONE}  nope: 1\n"));
    let rig = Rig::start_from(
        &[Arc::clone(&block), source],
        &[1],
        None,
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    block.parked().await;
    rig.passes(1).await;
    assert!(!start_bound_falls(&rig.status));
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(logs.lines_with("unknown fields in flag files"), 1);
    rig.stopped().await;
}

/// Where [`block_with_segments`] keeps its segments file.
const SEGMENTS_FILE: &str = "segs/s.yaml";

/// [`block_of_one_file`] that names a segments file too.
fn block_with_segments() -> DefaultSet {
    let mut block = block_of_one_file();
    block.segments.push(semaffore_config::Entry {
        connection: Some("c0".to_owned()),
        key: Some(SEGMENTS_FILE.to_owned()),
        prefix: None,
    });
    block
}

/// A `flags` block that the start bound cut stays as the cut left it over a later read that is abandoned and one that
/// lists nothing: with a restored copy it stays served, without one it stays cut.
#[rstest]
#[case::a_restored_copy_stays_served(true, Some(1), 1)]
#[case::without_a_cache_directory_it_stays_cut(false, None, 0)]
#[tokio::test(flavor = "multi_thread")]
async fn a_block_cut_at_the_start_bound_stays_over_an_abandoned_read_and_one_that_lists_nothing(
    #[case] restored: bool,
    #[case] served: Option<usize>,
    #[case] flag_sets: usize,
) {
    let (a, cache) = restored_block_of(block_with_segments).await;
    a.gated.store(true, Ordering::SeqCst);
    // the place answers that it holds nothing, which no later pass is given again without asking
    *a.list_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::NotFound);
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(SEGMENTS_FILE);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        restored.then(|| -> Box<dyn SnapshotCache> { Box::new(cache) }),
        Some(block_with_segments()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert!(!start_bound_falls(&rig.status));

    rig.passes(1).await;
    a.gate.add_permits(100);
    rig.schedule.tick();
    a.parked().await;
    rig.bound.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("default"), served, "abandoned");

    a.fail.store(true, Ordering::SeqCst);
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("default"), served, "a read that listed nothing");
    assert_eq!(
        info_of_the_sources(&rig),
        serde_json::json!({
            "restoredUnconfirmed": null,
            "invalid": ["flags: the store cannot list a prefix now (error)"],
            "invalidCount": 1,
            "flagSets": flag_sets,
        }),
        "/info"
    );
    rig.stopped().await;
}

/// A restore that ends when the test says so.
struct Late {
    cache: Saved,
    asked: Arc<Semaphore>,
    ready: Arc<Semaphore>,
}

impl SnapshotCache for Late {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async {
            self.asked.add_permits(1);
            let _ready = self.ready.acquire().await;
            self.cache.restore().await
        })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        self.cache.save(sets)
    }
}

/// What the pass that the start bound cuts finds, and whether it ends before the bound falls.
#[derive(Clone, Copy)]
enum Order {
    PassFirst,
    BoundFirst,
}

/// semaphore `TestConsumer_Run_RestoredBlockAtBoundInEveryOrder`: what is served of a restored `flags` block whose read
/// is cut is the same whether the cut pass ends first or the start bound falls first. Its rows with a pass that lists
/// no flag set have no form here: a configured `flags` block is always one that a pass lists.
#[rstest]
#[case::the_cut_pass_first(Order::PassFirst, false)]
#[case::the_start_bound_first(Order::BoundFirst, false)]
#[case::beside_a_source_the_cut_pass_first(Order::PassFirst, true)]
#[case::beside_a_source_the_start_bound_first(Order::BoundFirst, true)]
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_block_at_the_start_bound_in_every_order(
    #[case] order: Order,
    #[case] beside_a_source: bool,
) {
    let (a, cache) = restored_block().await;
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let keyed = format!(
        "name: beside\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(SERVED_KEY)
    );
    let mut sources = vec![Arc::clone(&a)];
    sources.extend(beside_a_source.then(|| Double::new(&keyed, ONE)));
    let which: Vec<usize> = (1..sources.len()).collect();
    let rig = Rig::start_from(
        &sources,
        &which,
        Some(Box::new(cache)),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), Some(1), "the restored copy");
    // the source beside the block has read its place before anything is cut
    if beside_a_source {
        rig.passes(1).await;
    }
    let ended = u64::try_from(sources.len()).unwrap_or(u64::MAX);
    match order {
        Order::PassFirst => {
            // the start deadline ends the requests of the first pass, with no tick of the pass bound; its result is
            // merged before the bound's own step
            rig.status.pass_start_deadline();
            rig.passes(ended).await;
            assert!(!start_bound_falls(&rig.status));
        }
        Order::BoundFirst => {
            assert!(!start_bound_falls(&rig.status));
            rig.passes(ended).await;
        }
    }
    assert_eq!(rig.serves("default"), Some(1));
    assert_eq!(
        info_of_the_sources(&rig).get("flagSets"),
        Some(&sources.len().into()),
        "/info"
    );
    rig.stopped().await;
}

/// The start bound can fall while the copy of the cache directory is still being made ready: the copy that arrives
/// afterwards is served all the same, as semaphore keeps restored flags at the bound.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_restored_after_the_start_bound_is_served() {
    let (a, cache) = restored_block().await;
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let (asked, ready) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let cache = Late {
        cache,
        asked: Arc::clone(&asked),
        ready: Arc::clone(&ready),
    };
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    // the restore is asked for once the places are known
    let restoring = tokio::time::timeout(test_timeout(), asked.acquire())
        .await
        .is_ok_and(|asked| asked.is_ok());
    assert!(restoring, "no restore");
    let logs = capture_logs();
    assert!(!start_bound_falls(&rig.status));
    let told = logs.text();
    let lines: Vec<&str> = told
        .lines()
        .filter_map(|line| Some(line.split_once("semaffore::app::shutdown: ")?.1))
        .collect();
    // the copy may still arrive: the line must not say that the flag set is not served
    let want = format!(
        "flag data: a flag set file is not usable file=\"the flags section of the bootstrap file\" reason=flags c0/{BLOCK_PLACE}: {START_CUT} keptPrevious=false serving=\"the cache directory is still being restored, its copy of the flag set is served if it holds one\" flagSet=\"default\""
    );
    assert_eq!(lines, [want]);

    ready.add_permits(1);
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), Some(1), "the restored copy");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(
        info_of_the_sources(&rig),
        serde_json::json!(
            {"restoredUnconfirmed": 1, "invalid": [], "invalidCount": 0, "flagSets": 0}
        )
    );
    a.gate.add_permits(100);
    rig.passes(1).await;
    assert_eq!(rig.serves("default"), Some(1), "the read answers");
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    rig.stopped().await;
}

/// The cut of the start bound belongs to the read it cut: a `flags` block that a later reload adds again is not listed
/// as cut.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_flags_block_added_after_the_start_bound_was_not_cut() {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start_from(&[Arc::clone(&a)], &[], None, Some(block_of_one_file()));
    rig.status.bootstrapped();
    a.parked().await;
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(
        info_of_the_sources(&rig).get("invalidCount"),
        Some(&1.into()),
        "the cut read"
    );

    let reload = |default_set| {
        rig.sources.0.send_replace(ReloadedPlaces {
            set_sources: Vec::new(),
            default_set,
        });
    };
    // no lane is left once the block is gone, so no tick brings a further pass: the reload's own merge is waited for
    let mut passes = rig.status.subscribe();
    reload(None);
    let gone = tokio::time::timeout(
        test_timeout(),
        passes.wait_for(|_| info_of_the_sources(&rig).get("invalidCount") == Some(&0.into())),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(gone, "the block is gone");
    let looks = a.lists().saturating_add(1);
    reload(Some(block_of_one_file()));
    a.listed(looks).await;
    assert_eq!(
        info_of_the_sources(&rig).get("invalidCount"),
        Some(&0.into()),
        "a new read"
    );
    rig.stopped().await;
}

/// semaphore `/readyz` and `/info` of a restored `flags` block whose first listing fails: ready, `degraded`, at once and
/// at the start bound alike; the look is over, so nothing counts as `restoredUnconfirmed` and no start timed out; the
/// block is listed as not usable and keeps the restored flags. Run against semaphore `main`.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn info_of_a_restored_block_whose_first_listing_fails() {
    let (a, cache) = restored_block().await;
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.serves("default"), Some(1), "the restored copy");
    let want = serde_json::json!({
        "restoredUnconfirmed": null,
        "startTimedOut": null,
        "invalidCount": 1,
        "keptPrevious": true,
        "flagSets": 1,
        "flags": 1,
        "waitingFor": null,
    });
    let info = || {
        let served = rig.registry.load();
        let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
        let info = serde_json::to_value(&info).unwrap();
        let sources = &info["flagSources"];
        serde_json::json!({
            "restoredUnconfirmed": sources["restoredUnconfirmed"],
            "startTimedOut": sources["startTimedOut"],
            "invalidCount": sources["invalidCount"],
            "keptPrevious": sources["invalid"][0]["keptPrevious"],
            "flagSets": sources["flagSets"],
            "flags": sources["flags"],
            "waitingFor": sources["waitingFor"],
        })
    };
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(info(), want, "before the bound");
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(info(), want, "after the bound");
    rig.stopped().await;
}

/// semaphore `Consumer.apply`: the cut read of the `flags` block has its place in the name order of the files that are
/// not usable, so with a full list of files before it, it is counted and not listed.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn info_lists_the_first_files_by_name_with_a_cut_block_among_them() {
    let (block, set) = (Double::new(SET, ONE), Double::new(SET, ONE));
    block.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    for n in 10..30 {
        set.put(&format!("sets/bad{n}.yaml"), "name: [");
    }
    block.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start_from(
        &[Arc::clone(&block), set],
        &[1],
        None,
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    block.parked().await;
    assert!(!start_bound_falls(&rig.status));
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let sources = &info["flagSources"];
    assert_eq!(sources["invalidCount"], 21);
    let files: Vec<&str> = sources["invalid"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| file["file"].as_str().unwrap())
        .collect();
    assert_eq!(files.len(), 20, "{files:?}");
    assert!(files.is_sorted(), "{files:?}");
    assert!(
        files.iter().all(|file| file.starts_with("c1/")),
        "{files:?}"
    );
    rig.stopped().await;
}

/// [`block_of_one_file`] behind the key [`SERVED_KEY`].
fn keyed_block() -> DefaultSet {
    let mut block = block_of_one_file();
    block.api_keys.push(ApiKey::from(word_of(SERVED_KEY)));
    block
}

struct KeyedBlockCase {
    name: &'static str,
    /// The block of the run that is cut.
    block: fn() -> DefaultSet,
    then: AfterCut,
}

/// A restored copy of a `flags` block with keys that the start bound cuts comes back under the keys only: no key that
/// the block loses on the way makes it public.
#[rstest]
#[case::the_keys_stay_and_the_read_answers(KeyedBlockCase {
    name: "the keys stay and the read answers",
    block: keyed_block,
    then: AfterCut::Answers,
})]
#[case::the_keys_stay_and_the_read_fails(KeyedBlockCase {
    name: "the keys stay and the read fails",
    block: keyed_block,
    then: AfterCut::Fails,
})]
#[case::the_keys_went_and_the_read_fails(KeyedBlockCase {
    name: "the keys went and the read fails",
    block: block_of_one_file,
    then: AfterCut::Fails,
})]
#[case::the_keys_went_and_the_read_runs_past_its_bound(KeyedBlockCase {
    name: "the keys went and the read runs past its bound",
    block: block_of_one_file,
    then: AfterCut::RunsPastItsBound,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_block_cut_at_the_start_bound_never_comes_back_public(
    #[case] case: KeyedBlockCase,
) {
    let name = case.name;
    let (a, cache) = restored_block_of(keyed_block).await;
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some((case.block)()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert!(rig.registry.load().public().is_none(), "{name}: before");
    assert!(!start_bound_falls(&rig.status), "{name}");
    // a copy that was saved under keys is restored only while the block has keys
    let keyed = !(case.block)().api_keys.is_empty();
    let kept = rig.registry.load().resolve(&word_of(SERVED_KEY)).is_some();
    assert_eq!(kept, keyed, "{name}: cut");
    // the cut pass ends; the next one asks again
    rig.passes(1).await;
    next_read(&rig, &a, case.then).await;
    let snapshot = rig.registry.load();
    assert!(snapshot.public().is_none(), "{name}: public");
    assert_eq!(
        snapshot
            .resolve(&word_of(SERVED_KEY))
            .map(|set| set.flags.len()),
        keyed.then_some(1),
        "{name}: under the key"
    );
    rig.stopped().await;
}

/// Versions say nothing of keys: a public file that takes a name from a keyed one with the same version strings takes
/// nothing of the keyed build, and serves its own files.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_public_file_with_the_same_versions_never_takes_the_keyed_build() {
    const ENTRY: &str = "flags:\n  - key: f.yaml\n    connection: c";
    let keyed = format!("name: x\napiKeys: [{}]\n{ENTRY}0\n", word_of(SERVED_KEY));
    // the double's version of a file is its length: both set files and both flag files are as long as each other
    let head = format!("name: x\npublic: true\n{ENTRY}1\n#");
    let public = format!(
        "{head}{}\n",
        "-".repeat(keyed.len().saturating_sub(head.len()).saturating_sub(1))
    );
    assert_eq!(public.len(), keyed.len());
    let other = ONE.replace("one:", "two:");
    let (a, b) = (Double::new(&keyed, ONE), Double::new(SET, &other));
    let rig = Rig::start_with(&[Arc::clone(&a), b], &[0]);
    rig.status.bootstrapped();
    rig.passes(1).await;
    a.put("sets/y.yaml", &public);
    rig.schedule.tick();
    rig.passes(2).await;
    assert!(rig.registry.load().public().is_none(), "y lost the name");

    a.put("sets/x.yaml", "name: [");
    rig.tick_until("y takes the name", || {
        rig.registry.load().public().is_some()
    })
    .await;
    let public = rig.registry.load().public();
    let flags: Vec<String> = public
        .iter()
        .flat_map(|set| set.flags.keys().map(ToString::to_string))
        .collect();
    assert_eq!(flags, ["two"]);
    rig.stopped().await;
}

/// semaphore `carry`: a pass that was stopped drops what its round listed. After a pass was abandoned at its bound the
/// next one lists again, and sees a flag set file written meanwhile.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_after_an_abandoned_one_lists_again() {
    let a = Double::new(SET, ONE);
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.status.bootstrapped();
    a.parked().await;
    rig.bound.tick();
    rig.passes(1).await;
    a.put("sets/y.yaml", &keyed("y"));
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("y"), Some(1));
    rig.stopped().await;
}

/// semaphore `waitingFor`: once another place has reported, the `flags` block whose first look has not ended is named,
/// as `$bootstrap/`, until the start bound cuts its read.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn info_names_the_flags_block_that_the_start_waits_for() {
    let (block, set) = (Double::new(SET, ONE), Double::new(SET, ONE));
    block.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start_from(
        &[Arc::clone(&block), set],
        &[1],
        None,
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let waiting = || rig.status.report().place.waiting_for.clone();
    assert_eq!(waiting(), ["$bootstrap/"]);
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(waiting(), Vec::<String>::new());
    rig.stopped().await;
}

/// The `slowReads` and the reasons of `invalid` of `/info`.
fn slow_of_info(rig: &Rig) -> serde_json::Value {
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap_or_default();
    let reasons: Vec<serde_json::Value> = info
        .pointer("/flagSources/invalid")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|file| file.get("reason").cloned())
        .collect();
    serde_json::json!([info.pointer("/flagSources/slowReads"), reasons])
}

/// semaphore `loopConfig`: the wait after a first pass that worked is shortened by a random part of up to 5 s, so
/// that relays started together do not poll in step; the start itself waits for nothing.
#[rstest]
#[tokio::test]
async fn the_wait_after_the_first_good_pass_is_shortened_by_the_start_phase() {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    rig.schedule.tick();
    rig.passes(2).await;
    rig.schedule.tick();
    rig.passes(3).await;

    // the draws of the one lane, in order
    let mut spread = Spread::new(7).fork();
    let settings = PollSettings::default();
    let first = settings.delay(0, spread.next_unit());
    let first = first.saturating_sub(Duration::from_secs(5).mul_f64(spread.next_unit()));
    let second = settings.delay(0, spread.next_unit());
    assert_eq!(rig.schedule.delays().get(..2), Some(&[first, second][..]));
    rig.stopped().await;
}

/// semaphore `poller.pause`: the start phase is for the wait after the very first pass. A first pass that failed uses
/// it up, so no later wait is shortened.
#[rstest]
#[tokio::test]
async fn a_failed_first_pass_leaves_no_start_phase() {
    let a = Double::new(SET, ONE);
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    a.fail.store(false, Ordering::SeqCst);
    rig.schedule.tick();
    rig.passes(2).await;
    rig.schedule.tick();
    rig.passes(3).await;

    let mut spread = Spread::new(7).fork();
    let _failed = spread.next_unit();
    let good = PollSettings::default().delay(0, spread.next_unit());
    assert_eq!(rig.schedule.delays().get(1), Some(&good));
    rig.stopped().await;
}

/// The `slowObjects` of `/info`, `null` while no object is remembered as slow.
fn slow_objects_of_info(rig: &Rig) -> serde_json::Value {
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap_or_default();
    let count = info.pointer("/flagSources/slowObjects");
    count.cloned().unwrap_or_default()
}

fn asked(double: &Double, key: &str) -> usize {
    let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
    asked.iter().filter(|name| *name == key).count()
}

/// semaphore `boundedRead`: a flag file whose read passes its bound keeps the last good version, the pass goes on
/// with the other flag sets and `/info` counts the read. No second read of it starts, and its answer is applied by a
/// pass of its own, with no new request.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_past_its_bound_is_left_running_and_its_answer_is_applied() {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.flags_of_x(), Some(1));

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    assert_eq!(reads.delays().last(), Some(&Duration::from_secs(7)));
    assert_eq!(rig.flags_of_x(), Some(1), "the last good version stays");
    let cut = "flags c0/f.yaml: the read took longer than 7s and still runs";
    assert_eq!(slow_of_info(&rig), serde_json::json!([1, [cut]]));
    // semaphore `tally.silent`: no read of the connection answered in the pass, so the pass is a failed one
    let silent = "cannot read the connection \"c0\": no read answered before its deadline (1 objects took too long)";
    assert_eq!(
        (
            rig.status.report().tally.failures,
            rig.status.report().place.unread_connections.clone()
        ),
        (1, vec![silent.to_owned()])
    );
    // semaphore `Stats.SlowObjects`: the object is counted until it is read
    assert_eq!(slow_objects_of_info(&rig), serde_json::json!(1));
    // every key that is served now, `slowReads` among them, is one of semaphore's model
    let model: BTreeMap<String, Vec<String>> = serde_json::from_str(include_str!(
        "../../semaffore-http/tests/golden/info_model.json"
    ))
    .unwrap();
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let sources = info["flagSources"].as_object().unwrap();
    assert!(sources.contains_key("slowReads"));
    assert!(sources.contains_key("slowObjects"));
    assert!(
        sources
            .keys()
            // `sources` is an addition of this relay
            .all(|key| key == "sources" || model["FlagSourceInfo"].contains(key))
    );

    a.put("g.yaml", &ONE.replace("one:", "other:"));
    a.put(
        "sets/y.yaml",
        "name: y\npublic: true\nflags:\n  - key: g.yaml\n",
    );
    let before = asked(&a, "f.yaml");
    rig.tick_until("the other flag set", || rig.serves("y").is_some())
        .await;
    assert_eq!(
        asked(&a, "f.yaml"),
        before,
        "one read of an object at a time"
    );
    assert_eq!(rig.flags_of_x(), Some(1));

    let passes = *rig.status.subscribe().borrow();
    a.slow_gate.add_permits(1);
    rig.passes(passes.saturating_add(1)).await;
    assert_eq!(rig.flags_of_x(), Some(2), "without a tick of the schedule");
    assert_eq!(slow_of_info(&rig), serde_json::json!([null, []]));
    assert_eq!(slow_objects_of_info(&rig), serde_json::Value::Null);
    rig.stopped().await;
}

/// semaphore `Stats.SlowObjects`: a read that the start gave up and that then ends in a failure is no longer counted
/// once a later read of the object answers, also with an error (semaphore `noteRead`).
#[rstest]
#[tokio::test]
async fn a_read_the_start_gave_up_is_not_counted_once_the_object_is_read() {
    let a = Double::new(SET, ONE);
    a.put("g.yaml", ONE);
    a.put("sets/y.yaml", &with_key("y", Y_KEY, "g.yaml"));
    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&a, &reads);
    rig.status.bootstrapped();
    a.parked().await;
    // another flag file has answered, so the start need not wait for this one once it is past its bound
    let others = wait_until(Duration::from_millis(1), async || {
        answered_under(&a, "g.yaml") == 1 && !reads.delays().is_empty()
    });
    assert!(others.await, "the other flag file answers");
    run_until_idle().await;
    reads.tick();
    rig.passes(1).await;
    assert_eq!(slow_objects_of_info(&rig), serde_json::json!(1));
    // the left read ends in a failure, and the object is asked for again
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("broken"));
    a.slow_gate.add_permits(1);
    rig.tick_until("the late read and the next one fail", || {
        a.failed_reads.load(Ordering::SeqCst) >= 2
            && slow_objects_of_info(&rig) == serde_json::Value::Null
    })
    .await;
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until("the file is read", || rig.flags_of_x() == Some(1))
        .await;
    assert_eq!(slow_objects_of_info(&rig), serde_json::Value::Null);
    rig.stopped().await;
}

/// A read that was started for a flag set with API keys and answered late gives a flag set without keys nothing: the
/// file is read again.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_of_a_keyed_read_is_read_again_without_keys() {
    let a = Double::new(&keyed("x"), ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;

    a.put("sets/x.yaml", SET);
    rig.schedule.tick();
    rig.passes(3).await;
    let before = asked(&a, "f.yaml");
    a.slow_gate.add_permits(1);
    rig.passes(4).await;
    assert_eq!(asked(&a, "f.yaml"), before.saturating_add(1));
    assert_eq!(rig.flags_of_x(), Some(2));
    rig.stopped().await;
}

/// A flag set file of the set `name`, public or with an API key, that names `key` as a flag or a segments file.
fn naming(name: &str, public: bool, block: &str, key: &str) -> String {
    let access = if public {
        "public: true".to_owned()
    } else {
        format!("apiKeys: [{}]", word_of(SERVED_KEY))
    };
    // a flag set names at least one flags file
    let also = if block == "flags" {
        ""
    } else {
        "flags:\n  - key: g.yaml\n"
    };
    format!("name: {name}\n{access}\n{also}{block}:\n  - key: {key}\n")
}

/// semaphore `keyedOnlyOf`: whether an object is read under keys is decided from all the flag sets that name it, so one
/// late answer serves a keyed and a public flag set in either order, and the reads stop.
#[rstest]
#[case::flags("flags", "f.yaml", ONE, TWO.to_owned())]
#[case::segments(
    "segments",
    "s.yaml",
    SEGMENTS,
    format!("{SEGMENTS}  - {{name: t, members: [u]}}\n")
)]
#[tokio::test(flavor = "multi_thread")]
async fn one_late_answer_serves_a_keyed_and_a_public_flag_set_in_either_order(
    #[case] block: &str,
    #[case] key: &'static str,
    #[case] first: &str,
    #[case] second: String,
    #[values(true, false)] keyed_first: bool,
) {
    let case = format!("{block}, the keyed set first: {keyed_first}");
    // `sets/a.yaml` is listed before `sets/x.yaml`
    let a = Double::new(&naming("x", keyed_first, block, key), ONE);
    a.put("sets/a.yaml", &naming("a", !keyed_first, block, key));
    a.put("g.yaml", ONE);
    a.put(key, first);
    let reads = Arc::new(ManualWaiter::new());
    let bound = Some(Arc::clone(&reads));
    let rig = Rig::start_bounded(&[Arc::clone(&a)], &[0], None, None, bound);
    rig.status.bootstrapped();
    rig.passes(1).await;
    let applied = |name: &str| {
        if block == "flags" {
            rig.serves(name) == Some(2)
        } else {
            let served = rig.registry.load();
            let mut sets = served.sets().filter(|set| set.name == name);
            sets.any(|set| set.segments.as_ref().is_some_and(|h| h.0.defines("t")))
        }
    };

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = Some(key);
    a.put(key, &second);
    let before = asked(&a, key);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    a.slow_gate.add_permits(1);
    // the woken pass ends, or waits for a second read
    let settled = wait_until(Duration::from_millis(1), async || {
        *rig.status.subscribe().borrow() >= 3 || asked(&a, key) > before.saturating_add(1)
    })
    .await;
    assert!(settled, "{case}");
    assert_eq!(asked(&a, key), before.saturating_add(1), "{case}: one read");
    rig.passes(3).await;
    assert!(applied("a") && applied("x"), "{case}: both sets are new");
    assert_eq!(slow_of_info(&rig), serde_json::json!([null, []]), "{case}");

    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(asked(&a, key), before.saturating_add(1), "{case}: no more");
    rig.stopped().await;
}

/// What a read gave that was started while only keyed flag sets named the file is never served to a public one, also
/// one that starts to name the file while the read runs: the file is read again, once, and then serves both.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_started_under_keys_alone_is_not_given_to_a_public_set_that_names_the_file_later(
    #[values("sets/a.yaml", "sets/z.yaml")] public: &str,
) {
    let a = Double::new(&naming("x", false, "flags", "f.yaml"), ONE);
    let reads = Arc::new(ManualWaiter::new());
    let bound = Some(Arc::clone(&reads));
    let rig = Rig::start_bounded(&[Arc::clone(&a)], &[0], None, None, bound);
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    let before = asked(&a, "f.yaml");
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    a.put(public, &naming("p", true, "flags", "f.yaml"));
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("p"), None, "{public}: nothing to serve yet");

    a.slow_gate.add_permits(1);
    a.parked_at(2).await;
    reads.tick();
    rig.passes(4).await;
    assert_ne!(rig.serves("p"), Some(2), "{public}: read under keys alone");
    assert_eq!(asked(&a, "f.yaml"), before.saturating_add(2), "{public}");

    a.slow_gate.add_permits(1);
    rig.passes(5).await;
    assert_eq!(rig.serves("x"), Some(2), "{public}");
    assert_eq!(rig.serves("p"), Some(2), "{public}");
    assert_eq!(asked(&a, "f.yaml"), before.saturating_add(2), "{public}");
    rig.stopped().await;
}

/// A named flag set file that `HeadObject` does not describe has no listed version: one that was refused as too large
/// is read again.
/// semaphore `Consumer.decide`: a source that the cache directory brought back and whose first pass fails does not keep
/// the first pull open (issue #278).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_source_whose_first_listing_fails_is_ready_at_once() {
    let (a, cache) = restored_source().await;
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(cache));
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(rig.serves("x"), Some(1), "the restored copy");
    rig.stopped().await;
}

/// A source double and the cache with the copy that an earlier run of it saved.
async fn restored_source() -> (Arc<Double>, Saved) {
    let saved = |restores| Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores,
    };
    let first_cache = saved(Vec::new());
    let records = first_cache.records.clone();
    let mut writes = records.subscribe();
    let a = Double::new(SET, ONE);
    let first = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(first_cache));
    let saved_one = tokio::time::timeout(test_timeout(), writes.wait_for(|sets| !sets.is_empty()))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(saved_one, "no save");
    first.stopped().await;
    let cache = saved(records.borrow().clone());
    (a, cache)
}

/// semaphore restores the cache directory before it looks at the start bound: a restore that runs past `startTimeout`
/// beside a source that hangs does not fail the start (issue #278).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_slower_than_the_start_bound_does_not_fail_the_start() {
    let (a, cache) = restored_source().await;
    a.hang.store(true, Ordering::SeqCst);
    let (asked, gate) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let cache = Late {
        cache,
        asked: Arc::clone(&asked),
        ready: Arc::clone(&gate),
    };
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.status.bootstrapped();
    let restoring = tokio::time::timeout(test_timeout(), asked.acquire())
        .await
        .is_ok_and(|asked| asked.is_ok());
    assert!(restoring, "no restore");

    let waiter = ManualWaiter::new();
    let (_stop, signal) = watch::channel(false);
    let mut watchdog = std::pin::pin!(semaffore::app::start_watchdog(
        Arc::clone(&rig.status),
        signal,
        START,
        &waiter
    ));
    assert!(
        watchdog
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    waiter.tick();
    assert!(
        watchdog
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending(),
        "the start failed while the copy was being restored"
    );

    gate.add_permits(1);
    // the place is looked at once the copy is served
    a.parked().await;
    waiter.tick();
    assert!(
        watchdog
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(rig.serves("x"), Some(1), "the restored copy");
    rig.stopped().await;
}

/// A reload that removes the `flags` block merges once: no look finds the block without an answer (issue #278). The
/// lane of the block cannot be joined while the test looks, so what is seen is what the first merge left.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_that_removes_the_flags_block_is_empty_at_once() {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    let rig = Rig::start_from(&[Arc::clone(&a)], &[], None, Some(block_of_one_file()));
    rig.passes(1).await;
    a.hang.store(true, Ordering::SeqCst);
    a.hold_drop.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    rig.schedule.tick();
    a.listed(looks).await;
    let mut dropping = a.dropping.subscribe();
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: None,
    });
    dropping.wait_for(|drops| *drops > 0).await.unwrap();
    assert_eq!(rig.status.readiness(), Readiness::Ready("empty"));
    a.hang.store(false, Ordering::SeqCst);
    a.go.send(()).unwrap();
    rig.stopped().await;
}

fn tracer() -> SharedTracer {
    let settings = Settings {
        endpoint: None,
        service_name: None,
        sampler: Some(semaffore_config::Sampler::AlwaysOn),
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    };
    Arc::new(OtelTracer::with_simple_exporter(
        &settings,
        opentelemetry_sdk::trace::InMemorySpanExporter::default(),
    ))
}

/// The reads of a later pass run on tasks of their own; they are still under the span of the pass that asked.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_of_a_later_pass_is_under_the_span_of_its_pass() {
    let a = Double::new(SET, ONE);
    assert!(a.pass.set(PassTrace::default()).is_ok());
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(&[Arc::clone(&a)], &[0], None, None, Some(reads));
    rig.status.bootstrapped();
    rig.passes(1).await;
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    rig.passes(2).await;
    let traced = a
        .traced
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let of_file: Vec<bool> = traced
        .iter()
        .filter(|(key, _)| key == "f.yaml")
        .map(|(_, on)| *on)
        .collect();
    assert_eq!(of_file, [true, true]);
    rig.stopped().await;
}

/// semaphore `starting = started == 1 && now < StartDeadline`: a place that a reload adds after the start deadline has
/// the read bound at its first pass.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_place_added_by_a_reload_has_the_read_bound() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", TWO),
    );
    *b.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a), Arc::clone(&b)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    rig.status.pass_start_deadline();
    let place = |index: usize| SetSource {
        connection: format!("c{index}"),
        prefix: "sets/".to_owned(),
    };
    rig.sources.send_replace(vec![place(0), place(1)]);
    b.parked().await;
    reads.tick();
    let cut = "flags c1/f.yaml: the read took longer than 7s and still runs";
    let want = serde_json::json!([1, [cut]]);
    let mut passes = rig.status.subscribe();
    let told = tokio::time::timeout(
        test_timeout(),
        passes.wait_for(|_| slow_of_info(&rig) == want),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(told, "{}", slow_of_info(&rig));
    rig.stopped().await;
}

/// The watchdog tells that the start deadline passed also after a start that ended before it.
#[rstest]
#[tokio::test]
async fn the_start_deadline_passes_after_a_start_that_ended_in_time() {
    let status = Arc::new(Status::new());
    let waiter = Arc::new(ManualWaiter::new());
    let (_stop, signal) = watch::channel(false);
    let watchdog = tokio::spawn({
        let (status, waiter) = (Arc::clone(&status), Arc::clone(&waiter));
        async move {
            semaffore::app::start_watchdog(status, signal, Duration::from_secs(30), &*waiter).await
        }
    });
    status.pass_done(false, false, false);
    assert!(!status.start_deadline_passed());
    let mut told = status.subscribe();
    waiter.tick();
    let passed = tokio::time::timeout(
        test_timeout(),
        told.wait_for(|_| status.start_deadline_passed()),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(passed, "the deadline was never told");
    assert!(!status.ended_at_bound());
    watchdog.abort();
}

/// An answer that comes after the file changed is judged as what was read, not as what the listing says by then: the
/// fixed file is read and served.
#[rstest]
#[case::flag_file("f.yaml", TWO.to_owned())]
#[case::set_file("sets/x.yaml", format!("{SET}\n"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_bad_answer_does_not_block_the_fixed_file(
    #[case] held: &'static str,
    #[case] fixed: String,
) {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(held);
    a.put(held, "not: [valid");
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;

    a.put(held, &fixed);
    a.put("f.yaml", TWO);
    a.slow_gate.add_permits(1);
    rig.passes(3).await;
    rig.tick_until(held, || {
        rig.flags_of_x() == Some(2) && slow_of_info(&rig) == serde_json::json!([null, []])
    })
    .await;
    rig.stopped().await;
}

/// semaphore `settle`: a read that failed late wakes no pass, the next scheduled one asks again; and it does not count
/// as a file that can be read.
#[rstest]
#[tokio::test]
async fn a_late_failure_wakes_no_pass_and_is_not_a_read() {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;

    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
    a.slow_gate.add_permits(1);
    while rig.status.slow_reads() > 0 {
        tokio::task::yield_now().await;
    }
    // a woken lane runs on this thread while it yields
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        (*rig.status.subscribe().borrow(), asked(&a, "f.yaml")),
        (2, 2),
        "no pass of its own"
    );

    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    let unlisted = "flags c0/f.yaml: the store cannot list an entry now";
    assert_eq!(slow_of_info(&rig), serde_json::json!([null, [unlisted]]));
    rig.stopped().await;
}

/// Three contents of a flag file, one, two and three flags: the double versions a content by its length.
const THREE: &str = include_str!("fixtures/lanes_flags.yaml");

/// semaphore `admit`: the answer of a slow read is taken by the next pass that asks for the object, whatever the listing
/// says then, and is gone after that. An answer that was left for a later version would serve a withdrawn content
/// when that version is pushed.
#[rstest]
#[case::a_flag_file("f.yaml", [ONE, TWO, THREE].map(str::to_owned))]
#[case::a_flag_set_file(
    "sets/x.yaml",
    [
        SET.to_owned(),
        SET.replace("f.yaml", "g.yaml") + "\n",
        SET.replace("f.yaml", "h.yaml") + "\n\n",
    ]
)]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_is_taken_by_the_next_pass_and_never_for_a_later_version(
    #[case] key: &'static str,
    #[case] versions: [String; 3],
) {
    let [v1, v2, v3] = versions.each_ref().map(String::as_str);
    let a = Double::new(SET, ONE);
    a.put("g.yaml", TWO);
    a.put("h.yaml", THREE);
    let reads = Arc::new(ManualWaiter::new());
    let mut hand = Hand::bounded(&[Arc::clone(&a)], Some(Arc::clone(&reads)));
    hand.status.bootstrapped();
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "{key}");

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(key);
    a.put(key, v2);
    tokio::join!(hand.read(0), async {
        a.parked().await;
        reads.tick();
    });
    assert_eq!(hand.serves("x"), Some(1), "{key}");
    // the change is withdrawn while the read of it still runs
    a.put(key, v1);
    a.slow_gate.add_permits(1);
    while hand.status.slow_reads() > 0 {
        tokio::task::yield_now().await;
    }

    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(2), "{key}: as semaphore, applied");
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "{key}: what the store holds");
    a.put(key, v3);
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(3), "{key}: not the withdrawn one");
}

/// semaphore `boundedRead`: a late answer that the listing does not name wakes the next pass at once.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_that_the_listing_does_not_name_is_followed_by_a_pass() {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    a.put("f.yaml", ONE);
    a.slow_gate.add_permits(1);
    // the woken pass applies the late answer, and the one that it wakes reads what the store holds
    rig.passes(4).await;
    assert_eq!(rig.flags_of_x(), Some(1));
    rig.stopped().await;
}

/// Parks the thread of a left read right after it has told that it ended: its task has not returned yet, and the pass
/// that it woke may run now.
struct HeldRead {
    status: Arc<Status>,
    armed: Arc<AtomicBool>,
    held: watch::Sender<bool>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for HeldRead {
    fn on_exit(&self, _: &tracing::span::Id, _: tracing_subscriber::layer::Context<'_, S>) {
        // the count of slow reads falls when the read tells that it ended
        if self.status.slow_reads() == 0 && self.armed.swap(false, Ordering::SeqCst) {
            self.held.send_replace(true);
            let _ = self
                .release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv_timeout(test_timeout());
        }
    }
}

/// The wake of a pass comes before the task of the read has returned. That pass still takes the read as ended: it
/// describes the key, so that it knows what the listing names now and can ask for the pass after it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_woken_by_a_read_that_has_not_returned_describes_its_key() {
    use tracing::instrument::{Instrument as _, WithSubscriber as _};
    use tracing_subscriber::layer::SubscriberExt as _;

    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let mut hand = Hand::bounded(&[Arc::clone(&a)], Some(Arc::clone(&reads)));
    hand.status.bootstrapped();
    hand.read(0).await;

    let armed = Arc::new(AtomicBool::new(false));
    let (held, mut is_held) = watch::channel(false);
    let (release, released) = std::sync::mpsc::channel();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(HeldRead {
        status: Arc::clone(&hand.status),
        armed: Arc::clone(&armed),
        held,
        release: Mutex::new(released),
    }));
    let span = tracing::dispatcher::with_default(&dispatch, || tracing::info_span!("held read"));

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    let left = hand.read(0).instrument(span).with_subscriber(dispatch);
    tokio::join!(left, async {
        a.parked().await;
        reads.tick();
    });
    a.put("f.yaml", ONE);
    let described = *a.heads.borrow();
    armed.store(true, Ordering::SeqCst);
    a.slow_gate.add_permits(1);
    let parked = tokio::time::timeout(test_timeout(), is_held.wait_for(|held| *held))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(parked, "the read never ended");

    let mut heads = a.heads.subscribe();
    tokio::join!(hand.read(0), async {
        let asked = tokio::time::timeout(test_timeout(), heads.wait_for(|n| *n > described))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(asked, "the key of the ended read was not described");
        let _ = release.send(());
    });
    // the late answer is applied with no new request
    assert_eq!((hand.serves("x"), asked(&a, "f.yaml")), (Some(2), 2));
}

/// semaphore `startRead`: a read that a pass left has the pass timeout (five minutes here) from its start, so that a
/// read that never ends does not keep its object from being read for good.
#[rstest]
#[tokio::test(start_paused = true)]
async fn an_abandoned_read_ends_at_the_pass_timeout() {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let mut hand = Hand::bounded(&[Arc::clone(&a)], Some(Arc::clone(&reads)));
    hand.status.bootstrapped();
    hand.read(0).await;

    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    tokio::join!(hand.read(0), async {
        a.parked().await;
        reads.tick();
    });
    // short of the limit, the read runs on and no other starts
    tokio::time::advance(Duration::from_secs(299)).await;
    hand.read(0).await;
    assert_eq!((hand.status.slow_reads(), asked(&a, "f.yaml")), (1, 2));

    tokio::time::advance(Duration::from_secs(2)).await;
    // the task of the read runs on this thread while it yields
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
    hand.read(0).await;
    assert_eq!((hand.status.slow_reads(), asked(&a, "f.yaml")), (0, 3));
    assert_eq!(hand.serves("x"), Some(2), "the object is read again");
}

fn times(seen: &Mutex<Vec<String>>, key: &str) -> usize {
    let seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
    seen.iter().filter(|name| *name == key).count()
}

/// A named object that `HeadObject` does not describe in time is read, and the answer of the read gives its version and
/// date (semaphore `entry`: `ETag`, `modified`): content that did not change builds nothing and keeps its date, also
/// when the read is slow too.
#[rstest]
#[case::a_flag_file("f.yaml", false)]
#[case::a_flag_file_whose_read_hangs("f.yaml", true)]
// a segments file is dated by its read too
#[case::a_segments_file("seg/s.yaml", false)]
#[tokio::test(flavor = "multi_thread")]
async fn a_named_object_that_is_not_described_keeps_its_version_and_date(
    #[case] named: &'static str,
    #[case] read_hangs: bool,
) {
    let case = format!("{named}, read hangs: {read_hangs}");
    let segmented = named.starts_with("seg/");
    let set = "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let a = Double::new(if segmented { set } else { SET }, ONE);
    if segmented {
        let file =
            "apiVersion: semaphore/v1\nkind: Segments\nsegments: [{name: s, members: [u]}]\n";
        a.put("seg/s.yaml", file);
        a.date("seg/s.yaml", 1000);
    }
    // the object that is not described is the newest one, so its date is that of the flag set
    a.date("sets/x.yaml", 1000);
    a.date("f.yaml", 1000);
    a.date(named, 2000);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let served = || {
        let snapshot = rig.registry.load();
        let set = snapshot.sets().find(|set| set.name == "x").cloned();
        set.map(|set| snapshot.identity(&set))
    };
    let first = served().unwrap_or_else(|| panic!("{case}: the flag set is served"));
    let date = jiff::Timestamp::from_second(2000).unwrap();
    assert_eq!(first.modified, Some(date), "{case}");

    *a.hang_head.lock().unwrap_or_else(PoisonError::into_inner) = Some(named);
    if read_hangs {
        *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(named);
    }
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    if read_hangs {
        a.parked_at(2).await;
        reads.tick();
    }
    rig.passes(2).await;
    assert_eq!(served(), Some(first), "{case}");
    rig.stopped().await;
}

/// The `HeadObject` of a named key has the read bound: a store that stops answering for one object does not hold the
/// pass for the whole store operation. The key is read instead (semaphore `probe`), and that read has the bound and
/// `slowReads`. While it runs, the key is not described again.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_description_of_a_named_key_past_the_bound_does_not_hold_the_pass(
    #[values(true, false)] read_hangs: bool,
) {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.hang_head.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    if read_hangs {
        *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    }
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    if !read_hangs {
        rig.passes(2).await;
        assert_eq!(rig.flags_of_x(), Some(2), "the key is read instead");
        assert_eq!(slow_of_info(&rig), serde_json::json!([null, []]));
        rig.stopped().await;
        return;
    }
    a.parked_at(2).await;
    reads.tick();
    rig.passes(2).await;
    assert_eq!(rig.flags_of_x(), Some(1), "the last good version stays");
    let cut = "flags c0/f.yaml: the read took longer than 7s and still runs";
    assert_eq!(slow_of_info(&rig), serde_json::json!([1, [cut]]));

    let described = times(&a.headed, "f.yaml");
    let passes = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(passes.saturating_add(1)).await;
    assert_eq!(times(&a.headed, "f.yaml"), described);
    assert_eq!(slow_of_info(&rig), serde_json::json!([1, [cut]]));
    rig.stopped().await;
}

/// The keys of the flag files of [`nine_files`].
const NINE: [&str; 9] = [
    "k/0.yaml", "k/1.yaml", "k/2.yaml", "k/3.yaml", "k/4.yaml", "k/5.yaml", "k/6.yaml", "k/7.yaml",
    "k/8.yaml",
];

/// A double with a flag set of nine named flag files, one more than the reads that may run.
fn nine_files() -> Arc<Double> {
    let set = NINE
        .iter()
        .fold("name: x\npublic: true\nflags:\n".to_owned(), |set, key| {
            format!("{set}  - key: {key}\n")
        });
    let a = Double::new(&set, ONE);
    for key in NINE {
        a.put(key, ONE);
    }
    a
}

/// semaphore `takeSlot`, `settle`: with 8 reads still running no other is started, and the first of them that ends
/// wakes a pass for it, also when it failed.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_that_found_no_free_reader_is_started_when_one_ends() {
    let a = nine_files();
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = Some("k/");
    for key in NINE {
        a.put(key, TWO);
    }
    rig.schedule.tick();
    for parked in 1..=8 {
        a.parked_at(parked).await;
        reads.tick();
    }
    rig.passes(2).await;
    assert_eq!(slow_of_info(&rig)[0], 8);
    assert_eq!(times(&a.asked, "k/8.yaml"), 1, "the ninth is not started");

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = None;
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    a.slow_gate.add_permits(1);
    rig.passes(3).await;
    assert_eq!(
        times(&a.asked, "k/8.yaml"),
        2,
        "without a tick of the schedule"
    );
    rig.stopped().await;
}

/// semaphore `latePasses`: a late answer that no pass asks for is kept for four passes, then dropped.
#[rstest]
#[case::asked_the_next_pass(1_u64, 0_usize)]
#[case::asked_after_seven_passes(7, 1)]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_that_no_pass_asks_for_is_dropped_in_time(
    #[case] passes_without: u64,
    #[case] read_again: usize,
) {
    let a = Double::new(SET, ONE);
    a.put("g.yaml", ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let next = async || {
        let passes = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        rig.passes(passes.saturating_add(1)).await;
    };

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    // no flag set names the file any more
    // (the double versions a file by its length, so the line added here tells the change)
    a.put(
        "sets/x.yaml",
        &format!("{}\n", SET.replace("f.yaml", "g.yaml")),
    );
    next().await;
    let passes = *rig.status.subscribe().borrow();
    a.slow_gate.add_permits(1);
    // the late answer wakes a pass of its own
    rig.passes(passes.saturating_add(1)).await;
    for _ in 0..passes_without {
        next().await;
    }
    let before = times(&a.asked, "f.yaml");
    a.put("sets/x.yaml", SET);
    next().await;
    assert_eq!(
        times(&a.asked, "f.yaml").saturating_sub(before),
        read_again,
        "{passes_without} passes"
    );
    assert_eq!(rig.flags_of_x(), Some(2), "{passes_without} passes");
    rig.stopped().await;
}

/// A read that panics after its pass left it is logged once, when it panics.
#[rstest]
#[tokio::test]
async fn a_panic_in_an_abandoned_read_is_logged() {
    let logs = capture_logs();
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.panic_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    let line = "the read of an object panicked";
    assert_eq!(logs.lines_with(line), 0);
    // the read that panicked wakes no pass: the next scheduled one asks again
    a.slow_gate.add_permits(1);
    rig.tick_until("the file is read again", || rig.flags_of_x() == Some(2))
        .await;
    assert_eq!(logs.lines_with(line), 1);
    rig.stopped().await;
}

/// semaphore counts a pass whose listing of a `flags` block prefix the start bound cut as a pass, and not as a failed
/// one.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_of_the_block_cut_at_the_start_bound_is_counted_as_a_pass() {
    let (rig, hung, passes) = rig_at_bound(AtBound::Block);
    rig.status.bootstrapped();
    rig.passes(passes).await;
    let a = hung.unwrap();
    a.listed(1).await;
    assert!(!start_bound_falls(&rig.status));
    rig.passes(1).await;
    let report = rig.status.report();
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let sources = &info["flagSources"];
    assert_eq!(
        (&sources["passes"], &sources["failures"]),
        (&serde_json::json!(1), &serde_json::json!(0)),
        "{:?}",
        report.place.incomplete
    );
    rig.stopped().await;
}

/// semaphore `failPrefix`: a listing that the request limit refused is told by the text of the limit.
#[rstest]
#[tokio::test]
async fn a_prefix_that_the_request_limit_refuses_to_list_is_told_as_semaphore_tells_it() {
    let log = capture_logs();
    let double = Double::new(SET, ONE);
    double.put("p/f.yaml", ONE);
    double.put("sets/x.yaml", BY_PREFIX);
    *double
        .throttled
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("p/");
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    // one pass may be a cut of a round: nothing is logged yet
    assert_eq!(log.lines_with("a flag set file is not usable"), 0);
    assert_eq!(
        info_of_the_sources(&rig)["invalid"],
        serde_json::json!([
            "flags: request rate limit reached: connection \"c0\" allows 7 requests per second"
        ])
    );
    for pass in 2..=4 {
        rig.schedule.tick();
        rig.passes(pass).await;
    }
    // a refusal that lasts is logged, once
    assert_eq!(
        log.lines_with("a flag set file is not usable"),
        1,
        "{}",
        log.text()
    );
    rig.stopped().await;
}

/// semaphore `keyedOnlyOf`: a public flag set that names a file as a segments file does not name it as a flag file, and
/// one with a problem names nothing. What was read under keys alone is read again for a public one.
#[rstest]
#[tokio::test]
async fn what_names_a_file_publicly_is_told_by_the_kind_of_naming() {
    let other = "other:\n  variations: {a: 1, b: 0}\n  defaultRule: {name: d, variation: a}\n";
    let keyed = "apiKeys: [set-x]\nflags:\n  - key: f.yaml\n";
    let public = |rest: &str| format!("name: z\npublic: true\nflags:\n  - key: g.yaml\n{rest}");
    let double = Double::new(keyed, ONE);
    double.put("g.yaml", other);
    double.put("sets/z.yaml", &public("segments:\n  - key: f.yaml\n"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let before = asked(&double, "f.yaml");
    double.put("sets/z.yaml", &public("  - key: f.yaml\n"));
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("z"), Some(2));
    assert_eq!(
        asked(&double, "f.yaml"),
        before.saturating_add(1),
        "read again"
    );
    rig.stopped().await;

    // a public flag set whose other entry cannot be listed: it is not given what a keyed one read
    let double = Double::new(keyed, ONE);
    double.put("g.yaml", other);
    double.put("sets/z.yaml", &public("  - key: f.yaml\n  - prefix: q/\n"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("q/");
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(asked(&double, "f.yaml"), 2, "read for each");
    rig.stopped().await;
}

/// The `flags` block that names one file of [`BLOCK_PLACE`] by its key.
fn block_of_one_key() -> DefaultSet {
    let mut block = block_of_one_file();
    for entry in &mut block.sources {
        entry.key = entry.prefix.take().map(|prefix| format!("{prefix}f.yaml"));
    }
    block
}

/// semaphore `Consumer.expire`: the restored copy of a block that the start bound cut stays, also over a later pass
/// whose `HeadObject` says nothing and whose read fails.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_block_that_names_a_key_keeps_its_copy_while_the_store_does_not_answer() {
    let (a, cache) = restored_block_of(block_of_one_key).await;
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_of_one_key()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), Some(1), "before the bound");
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(rig.serves("default"), Some(1), "after the bound");
    rig.passes(1).await;

    a.unseen_heads.store(true, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    a.gate.add_permits(100);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("default"), Some(1), "no answer");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));

    a.unseen_heads.store(false, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = None;
    a.gate.add_permits(100);
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("default"), Some(1), "the store answers");
    rig.stopped().await;
}

/// The prefix of the flag set file is a shorter start of the one the copy was read from: the copy is served until the
/// new folder is listed, as semaphore.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_set_serves_its_copy_while_its_shortened_folder_cannot_be_listed() {
    let object = |key: &str, text: &str| ObjectRecord {
        connection: "c0".to_owned(),
        key: key.to_owned(),
        body: Arc::from(text.as_bytes()),
        modified: None,
        segments: false,
    };
    let record = SetRecord {
        name: "x".to_owned(),
        connection: "c0".to_owned(),
        id: set_id(Some(("c0", "sets/x.yaml"))),
        api_keys: Vec::new(),
        objects: vec![object("team-v2/a.yaml", ONE)],
        modified: None,
        definition: None,
        source: Some("sets/".to_owned()),
    };
    let cache = Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores: vec![Arc::new(record)],
    };
    let a = Double::new("name: x\npublic: true\nflags:\n  - prefix: team\n", ONE);
    *a.hang_list.lock().unwrap_or_else(PoisonError::into_inner) = Some("team/");
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.status.bootstrapped();
    a.parked().await;
    assert_eq!(rig.serves("x"), Some(1));
    rig.stopped().await;
}

/// A file whose key settings are invalid keeps nothing, also one that was taken over from a removed place: its report
/// does not say that the flag set is still served.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_file_of_a_taken_over_flag_set_is_not_reported_as_kept() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put("sets/x.yaml", &format!("{KEYED_SET}apiKeys: []\n"));
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    rig.passes(before.saturating_add(2)).await;
    let invalid = rig.status.report().place.invalid.clone();
    let kept: Vec<bool> = invalid.iter().map(|file| file.kept_previous).collect();
    assert_eq!((rig.serves("x"), kept), (None, vec![false]), "{invalid:?}");
    rig.stopped().await;
}

type Start = fn(&Arc<Double>) -> (Rig, &'static str);

fn start_of_a_flag_set_file(a: &Arc<Double>) -> (Rig, &'static str) {
    (Rig::start(&[Arc::clone(a)]), "x")
}

fn start_of_the_flags_block(a: &Arc<Double>) -> (Rig, &'static str) {
    let block = Some(block_of_one_key());
    let rig = Rig::start_from(&[Arc::clone(a)], &[], None, block);
    (rig, "default")
}

/// semaphore `readLoop`: a read that the store fails fails the pass (`ErrPass`), so a full outage of the files that the
/// entries name by their keys is no success: the pass is counted failed, the readiness says so and the last good
/// version stays.
#[rstest]
#[case::a_flag_set_file("a flag set file", start_of_a_flag_set_file)]
#[case::the_flags_block("the flags block", start_of_the_flags_block)]
#[tokio::test(flavor = "multi_thread")]
async fn a_full_outage_of_the_files_named_by_key_is_a_failed_pass(
    #[case] name: &str,
    #[case] start: Start,
) {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    let (rig, set) = start(&a);
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.serves(set), Some(1), "{name}: before");
    assert_eq!(rig.status.report().tally.failures, 0, "{name}: before");

    a.unseen_heads.store(true, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    // the counters of a pass are published before its readiness is told
    rig.ticks_until(name, || {
        rig.status.report().tally.failures > 0
            && rig.status.readiness() == Readiness::Ready("degraded")
    })
    .await;
    let unread = rig.status.report().place.unread_connections.clone();
    assert_eq!(
        unread,
        ["cannot read the connection \"c0\": the store could not be read now (down)"],
        "{name}: the error of /info"
    );
    assert_eq!(rig.serves(set), Some(1), "{name}: during");
    rig.stopped().await;
}

/// semaphore counts a pass with trouble as failed, also the start pass that the start bound cut: a read that failed
/// counts although another read of its connection answered.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_start_pass_with_a_failed_read_beside_a_cut_one_is_a_failed_pass() {
    let mut block = block_of_one_key();
    let entry = block.sources.remove(0);
    let keys = ["f.yaml", "h.yaml", "g.yaml"].map(|name| format!("{BLOCK_PLACE}{name}"));
    block.sources = keys
        .iter()
        .map(|key| {
            let mut entry = entry.clone();
            entry.key = Some(key.clone());
            entry
        })
        .collect();
    let a = Double::new(SET, ONE);
    for key in &keys {
        a.put(key, ONE);
    }
    a.unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("setblock/f.yaml");
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("setblock/g.yaml");
    let rig = Rig::start_from(&[Arc::clone(&a)], &[], None, Some(block));
    rig.status.bootstrapped();
    a.parked().await;
    assert!(!start_bound_falls(&rig.status));
    rig.passes(1).await;
    let report = rig.status.report();
    assert_eq!(
        report.place.unread_connections.len(),
        1,
        "{:?}",
        report.place
    );
    assert_eq!((report.tally.passes, report.tally.failures), (1, 1));
    rig.stopped().await;
}

/// semaphore `polling`: a pass that cannot list reads no file, so its error does not repeat the connection that an
/// earlier pass could not read.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_listing_does_not_repeat_the_read_error_of_an_earlier_pass() {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.status.bootstrapped();
    rig.passes(1).await;

    a.unseen_heads.store(true, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    rig.ticks_until("the read fails", || {
        !rig.status.report().place.unread_connections.is_empty()
    })
    .await;

    *a.list_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("gone"));
    rig.ticks_until("the listing fails", || {
        !rig.status.report().place.incomplete.is_empty()
    })
    .await;
    let place = rig.status.report().place.clone();
    assert_eq!(place.unread_connections, Vec::<String>::new());
    let trouble = place.latest_trouble.unwrap_or_default();
    assert!(
        trouble.starts_with("cannot list ") && !trouble.contains("down"),
        "{trouble}"
    );
    assert_eq!(rig.serves("x"), Some(1));
    rig.stopped().await;
}

type UnreadFault = fn(&Double);

fn the_store_fails(a: &Double) {
    *a.set_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
}

fn the_store_refuses(a: &Double) {
    *a.set_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
}

fn the_file_does_not_parse(a: &Double) {
    a.put("sets/x.yaml", "name: [");
}

/// semaphore `KeptPrevious: chosen != nil`: after a restart, a flag set file whose first read fails says that the
/// restored copy of it is kept.
#[rstest]
#[case::the_store_fails("the store fails", the_store_fails)]
#[case::the_store_refuses("the store refuses", the_store_refuses)]
#[case::the_file_does_not_parse("the file does not parse", the_file_does_not_parse)]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_first_read_of_a_restored_flag_set_file_says_it_is_kept(
    #[case] name: &str,
    #[case] fault: UnreadFault,
) {
    let record = SetRecord {
        name: "x".to_owned(),
        connection: "c0".to_owned(),
        id: set_id(Some(("c0", "sets/x.yaml"))),
        api_keys: Vec::new(),
        objects: vec![ObjectRecord {
            connection: "c0".to_owned(),
            key: "f.yaml".to_owned(),
            body: Arc::from(ONE.as_bytes()),
            modified: None,
            segments: false,
        }],
        modified: None,
        definition: None,
        source: Some("sets/".to_owned()),
    };
    let cache = Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores: vec![Arc::new(record)],
    };
    let a = Double::new(SET, ONE);
    fault(&a);
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.status.bootstrapped();
    // the first pass alone: no tick
    let told = wait_until(Duration::from_millis(1), async || {
        rig.status.report().place.invalid_count > 0
    });
    assert!(told.await, "{name}: told");
    let invalid = rig.status.report().place.invalid.clone();
    let kept: Vec<bool> = invalid.iter().map(|file| file.kept_previous).collect();
    assert_eq!(
        (rig.serves("x"), kept),
        (Some(1), vec![true]),
        "{name}: {invalid:?}"
    );
    rig.stopped().await;
}

/// The flags of the flag set that `key` reads, as (name, flag count).
fn read_by(rig: &Rig, key: &str) -> Option<(String, usize)> {
    rig.registry
        .load()
        .resolve(&word_of(key))
        .map(|set| (set.name.clone(), set.flags.len()))
}

struct RenamedFlagCase {
    /// The new definition of the flag set file; `$KEY` is the first API key, `$OTHER` another one.
    renamed: &'static str,
    /// The flag file that is broken before the rename.
    broken: Option<&'static str>,
    /// What the first key, the other key and the flag set `renamed` without a key serve afterwards.
    want: (Option<usize>, Option<usize>, Option<usize>),
}

/// The last good content belongs to the flag set file, not to its name (semaphore `serveLastGood`, `rederive`).
#[rstest]
#[case::a_missing_segments_file_another_key(RenamedFlagCase {
    renamed: "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n",
    broken: None,
    want: (None, Some(2), Some(2)),
})]
#[case::one_broken_flag_file(RenamedFlagCase {
    renamed: "name: renamed\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n",
    broken: Some("g.yaml"),
    want: (Some(2), None, Some(2)),
})]
#[case::made_public_in_the_same_change(RenamedFlagCase {
    renamed: "name: renamed\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n",
    broken: None,
    want: (None, None, None),
})]
#[case::made_public_one_broken_flag_file(RenamedFlagCase {
    renamed: "name: renamed\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n",
    broken: Some("g.yaml"),
    // what was read under the key never serves without one: only the file read now
    want: (None, None, Some(1)),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_keeps_its_last_good_content(#[case] case: RenamedFlagCase) {
    const BEFORE: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n";
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let double = Double::new(&text(BEFORE), ONE);
    double.put("g.yaml", &ONE.replace("one", "other"));
    double.put("s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("z"), Some(2), "served");
    if let Some(file) = case.broken {
        double.put(file, "one: [");
        rig.all_read(std::slice::from_ref(&double)).await;
    }
    // the double versions a file by its length: the comment makes each new text another one
    double.put("sets/x.yaml", &format!("{}# renamed\n", text(case.renamed)));
    rig.all_read(std::slice::from_ref(&double)).await;
    rig.all_read(std::slice::from_ref(&double)).await;
    let got = (
        read_by(&rig, SERVED_KEY).map(|(_, flags)| flags),
        read_by(&rig, OTHER_KEY).map(|(_, flags)| flags),
        rig.serves("renamed"),
    );
    assert_eq!(got, case.want);
    assert_eq!(rig.serves("z"), None, "the old name");
    rig.stopped().await;
}

struct FileRefusedForCase {
    third: &'static str,
}

/// A flag set file that loses an API key takes no claim, its name included (semaphore `assignClaims`, `firstLoss`).
#[rstest]
#[case::the_third_file_has_a_key(FileRefusedForCase {
    third: "name: y\napiKeys: [$OTHER]\nflags:\n  - key: g.yaml\n",
})]
#[case::the_third_file_is_public(FileRefusedForCase {
    third: "name: y\npublic: true\nflags:\n  - key: g.yaml\n",
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_refused_for_its_key_does_not_block_its_name(#[case] case: FileRefusedForCase) {
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
            .replace("$THIRD", &word_of(THIRD_KEY))
    };
    let double = Double::new(
        &text("name: x\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
        ONE,
    );
    double.put("g.yaml", TWO);
    double.put(
        "sets/y1.yaml",
        &text("name: y\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
    );
    double.put("sets/y2.yaml", &text(case.third));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.all_read(std::slice::from_ref(&double)).await;
    let invalid = |rig: &Rig| -> Vec<String> {
        let report = rig.status.report();
        report
            .place
            .invalid
            .iter()
            .map(|f| f.file.clone())
            .collect()
    };
    assert_eq!(rig.serves("x"), Some(1), "the first");
    assert_eq!(rig.serves("y"), Some(2), "the third");
    assert_eq!(invalid(&rig), ["c0/sets/y1.yaml"]);
    // the second file is corrected: the name goes back to it
    double.put(
        "sets/y1.yaml",
        &text("name: y\napiKeys: [$THIRD]\nflags:\n  - key: f.yaml\n"),
    );
    rig.all_read(std::slice::from_ref(&double)).await;
    rig.all_read(std::slice::from_ref(&double)).await;
    assert_eq!(
        read_by(&rig, THIRD_KEY),
        Some(("y".to_owned(), 1)),
        "corrected"
    );
    assert_eq!(invalid(&rig), ["c0/sets/y2.yaml"]);
    rig.stopped().await;
}

struct FileRefusedCase {
    /// The keys of the first file.
    keys: &'static str,
    /// The first file cannot be read after it was served.
    fails: bool,
}

/// A file that could not be read, or lists a key twice, keeps its API key, so the merge gives that key to no other file:
/// the one that names it gives up its name as well.
#[rstest]
#[case::the_first_file_lists_its_key_twice(FileRefusedCase { keys: "[$KEY, $KEY]", fails: false })]
#[case::the_first_file_cannot_be_read_now(FileRefusedCase { keys: "[$KEY]", fails: true })]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_refused_for_the_key_of_a_file_that_is_not_served_does_not_block_its_name(
    #[case] case: FileRefusedCase,
) {
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let first = text(&format!(
        "name: x\napiKeys: {}\nflags:\n  - key: f.yaml\n",
        case.keys
    ));
    let double = Double::new(&first, ONE);
    double.put("g.yaml", TWO);
    double.put(
        "sets/y1.yaml",
        &text("name: y\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
    );
    double.put(
        "sets/y2.yaml",
        &text("name: y\napiKeys: [$OTHER]\nflags:\n  - key: g.yaml\n"),
    );
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.all_read(std::slice::from_ref(&double)).await;
    if case.fails {
        assert_eq!(rig.serves("y"), Some(2), "before");
        double
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push("sets/x.yaml");
        double.put("sets/x.yaml", &format!("{first}# changed\n"));
        rig.ticks_until("the read fails", || {
            let report = rig.status.report();
            report
                .place
                .invalid
                .iter()
                .any(|f| f.file == "c0/sets/x.yaml")
        })
        .await;
    }
    assert_eq!(read_by(&rig, OTHER_KEY), Some(("y".to_owned(), 2)));
    rig.stopped().await;
}

/// A renamed file that changed its keys and lost a claim keeps no served version (semaphore `dropChangedUnserved`),
/// also when the winner is gone before the file builds again.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_that_loses_a_claim_keeps_nothing() {
    let other = word_of(OTHER_KEY);
    let set = |name: &str, key: &str, segments: &str| {
        format!(
            "name: {name}\napiKeys: [{key}]\nflags:\n  - key: f.yaml\nsegments:\n  - key: {segments}\n"
        )
    };
    let double = Double::new(&set("z", &word_of(SERVED_KEY), "s.yaml"), ONE);
    double.put("s.yaml", SEGMENTS);
    double.put(
        "sets/a.yaml",
        &format!("name: a\napiKeys: [{other}]\nflags:\n  - key: f.yaml\n"),
    );
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start(&doubles);
    rig.passes(1).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    double.put("sets/x.yaml", &set("renamed", &other, "missing.yaml"));
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("renamed"), None, "lost the key");
    double.files().remove("sets/a.yaml");
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(read_by(&rig, OTHER_KEY), None, "the winner is gone");
    rig.stopped().await;
}

/// Two files that exchange their names each keep their own last good content.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn files_that_exchange_their_names_keep_their_own_content() {
    let set = |name: &str, key: &str, files: &str| {
        format!("name: {name}\napiKeys: [{}]\nflags:\n{files}", word_of(key))
    };
    let (two, one) = ("  - key: f.yaml\n  - key: g.yaml\n", "  - key: h.yaml\n");
    let double = Double::new(&set("z", SERVED_KEY, two), ONE);
    double.put("g.yaml", &ONE.replace("one", "other"));
    double.put("h.yaml", ONE);
    double.put("sets/w.yaml", &set("v", OTHER_KEY, one));
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start(&doubles);
    rig.passes(1).await;
    double.put("g.yaml", "one: [");
    double.put("h.yaml", "one: [");
    rig.all_read(&doubles).await;
    for (file, text) in [
        ("sets/x.yaml", set("v", SERVED_KEY, two)),
        ("sets/w.yaml", set("z", OTHER_KEY, one)),
    ] {
        double.put(file, &format!("{text}# exchanged\n"));
    }
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    let got = (read_by(&rig, SERVED_KEY), read_by(&rig, OTHER_KEY));
    let want = (Some(("v".to_owned(), 2)), Some(("z".to_owned(), 1)));
    assert_eq!(got, want);
    rig.stopped().await;
}

struct OnlyWhatCase {
    set: &'static str,
    files: &'static [&'static str],
    /// How many more files are put under `big/`.
    many: usize,
    want: &'static [&'static str],
}

/// Nothing is read ahead that no build of the pass reads: a file under a prefix that is hidden or not YAML, and every
/// file of a flag set file with a prefix over its bound.
#[rstest]
#[case::a_prefix_with_a_hidden_file_and_one_that_is_not_yaml(OnlyWhatCase {
    set: "name: y\napiKeys: [k]\nflags:\n  - prefix: p/\n",
    files: &["p/.draft.yaml", "p/a.txt", "p/live.yaml"],
    many: 0,
    want: &["f.yaml", "p/live.yaml", "sets/x.yaml", "sets/y.yaml"],
})]
#[case::a_named_file_beside_a_prefix_over_its_bound(OnlyWhatCase {
    set: "name: y\napiKeys: [k]\nflags:\n  - key: g.yaml\n  - prefix: big/\n",
    files: &["g.yaml"],
    many: 1001,
    want: &["f.yaml", "sets/x.yaml", "sets/y.yaml"],
})]
#[tokio::test]
async fn only_what_the_pass_reads_is_read_ahead(#[case] case: OnlyWhatCase) {
    let double = Double::new("name: x\npublic: true\nflags:\n  - key: f.yaml\n", ONE);
    double.put("sets/y.yaml", case.set);
    for file in case.files {
        double.put(file, TWO);
    }
    for n in 0..case.many {
        double.put(&format!("big/{n}.yaml"), ONE);
    }
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    rig.passes(1).await;
    let mut asked = double
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    asked.sort();
    assert_eq!(asked, case.want);
    rig.stopped().await;
}

struct FileWasCase {
    /// The flag set files before the eight others.
    first: &'static [(&'static str, &'static str)],
    /// A flag set file that a later pass finds, beside new versions of the files of the eight; none holds the files
    /// of the first pass.
    later: Option<(&'static str, &'static str)>,
}

/// No more than 8 reads run at once, also with a file that was not read ahead, and the files of a flag set file that
/// takes a name over are read with the others.
#[rstest]
// what is held was read under a key: a public flag set reads it again
#[case::a_public_file_that_names_what_another_one_holds_under_its_key(FileWasCase {
    first: &[(
        "sets/a.yaml",
        "name: a\napiKeys: [ka]\nflags:\n  - key: p/first/f.yaml\n",
    )],
    later: Some((
        "sets/b.yaml",
        "name: b\npublic: true\nflags:\n  - key: p/first/f.yaml\n",
    )),
})]
#[case::the_second_file_of_a_name_that_the_first_gives_up(FileWasCase {
    first: &[
        (
            "sets/a.yaml",
            "name: a\napiKeys: [ka]\nflags:\n  - prefix: q/\n",
        ),
        (
            "sets/b.yaml",
            "name: b\napiKeys: [ka]\nflags:\n  - prefix: q/\n",
        ),
        (
            "sets/c.yaml",
            "name: b\napiKeys: [kb]\nflags:\n  - prefix: p/first/\n",
        ),
    ],
    later: None,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_was_not_read_ahead_waits_for_a_reader(#[case] case: FileWasCase) {
    let double = Double::new("name: z\npublic: true\nflags:\n  - prefix: q/\n", ONE);
    double.put("q/f.yaml", ONE);
    for (file, set) in case.first {
        double.put(file, set);
    }
    double.put("p/first/f.yaml", TWO);
    for n in 10..18 {
        let set = format!("name: s{n}\napiKeys: [k{n}]\nflags:\n  - prefix: p/{n}/\n");
        double.put(&format!("sets/s{n}.yaml"), &set);
        double.put(&format!("p/{n}/f.yaml"), ONE);
    }
    let hold = || {
        *double
            .slow_prefix
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some("p/");
    };
    if case.later.is_none() {
        hold();
    }
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(Arc::clone(&reads)));
    if let Some((file, set)) = case.later {
        rig.passes(1).await;
        let before = reads.waits();
        hold();
        double.put(file, set);
        for n in 10..18 {
            double.put(&format!("p/{n}/f.yaml"), TWO);
        }
        rig.schedule.tick();
        // the eight that run, and one wait more: for a reader, or of a ninth read
        let waiting = wait_until(Duration::from_millis(1), async || {
            reads.waits() >= before.saturating_add(10)
        })
        .await;
        assert!(waiting, "the readers are busy");
    } else {
        let mut parked = double.parked.subscribe();
        let waiting = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= 8))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(waiting, "the readers are busy");
        let first = double
            .asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|key| key == "p/first/f.yaml");
        assert!(first, "read with the others");
    }
    double.slow_gate.add_permits(100);
    rig.passes(if case.later.is_some() { 2 } else { 1 }).await;
    assert_eq!(double.most_held.load(Ordering::SeqCst), 8);
    rig.stopped().await;
}

/// Twenty flag sets `s10` to `s29`, each a flag set file with its own key and its own flag file.
fn twenty_sets() -> Arc<Double> {
    let double = Double::new("name: s00\npublic: true\nflags:\n  - key: f.yaml\n", ONE);
    double.files().remove("sets/x.yaml");
    for n in 10..30 {
        let set = format!("name: s{n}\napiKeys: [k{n}]\nflags:\n  - key: flags/{n}.yaml\n");
        double.put(&format!("sets/{n}.yaml"), &set);
        double.put(&format!("flags/{n}.yaml"), ONE);
    }
    double
}

struct PassReadsCase {
    /// The reads under this prefix are held.
    held: &'static str,
    /// The files are held on a pass after the start and not on the first.
    later: bool,
}

/// The files of one pass are read with up to 8 readers, as semaphore reads them (`polling.DefaultConcurrency`): all 8
/// are in flight together and never more.
#[rstest]
#[case::flag_set_files_at_the_start(PassReadsCase { held: "sets/", later: false })]
#[case::flag_files_at_the_start(PassReadsCase { held: "flags/", later: false })]
#[case::flag_set_files_of_a_later_pass(PassReadsCase { held: "sets/", later: true })]
#[case::flag_files_of_a_later_pass(PassReadsCase { held: "flags/", later: true })]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_reads_up_to_eight_files_at_once(#[case] case: PassReadsCase) {
    let double = twenty_sets();
    let hold = || {
        *double
            .slow_prefix
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(case.held);
    };
    if !case.later {
        hold();
    }
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(Arc::clone(&reads)));
    if case.later {
        rig.passes(1).await;
        hold();
        // another length of each file is another version of it
        for n in 10..30 {
            let keys = [format!("sets/{n}.yaml"), format!("flags/{n}.yaml")];
            for key in keys {
                let text = double.files().get(&key).cloned().unwrap_or_default();
                double.put(&key, &format!("{text}#\n"));
            }
        }
        rig.schedule.tick();
    }
    let mut parked = double.parked.subscribe();
    let all = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= 8))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(all, "8 reads are in flight together");
    // the time bound of each counts from its start, not from when the pass comes to it
    let counting = wait_until(Duration::from_millis(1), async || reads.waits() >= 8).await;
    assert!(counting, "the bound of each read runs");
    // one read ends at a time, each making room for one more
    for released in 1..=12_u64 {
        double.slow_gate.add_permits(1);
        let next = released.saturating_add(8);
        let more = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= next))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(more, "read {next}");
    }
    double.slow_gate.add_permits(8);
    rig.passes(if case.later { 2 } else { 1 }).await;
    assert_eq!(double.most_held.load(Ordering::SeqCst), 8);
    assert_eq!(rig.registry.load().sets().count(), 20);
    rig.stopped().await;
}

struct ReadsAtCase {
    /// The reads under this prefix end only after the others.
    last: Option<&'static str>,
}

/// What a pass serves and tells does not depend on the order in which the reads of its files end.
#[rstest]
#[case::as_they_come(ReadsAtCase { last: None })]
#[case::the_winner_of_the_key_is_read_last(ReadsAtCase { last: Some("sets/10") })]
#[tokio::test(flavor = "multi_thread")]
async fn reads_at_once_give_the_results_of_one_at_a_time(#[case] case: ReadsAtCase) {
    let double = twenty_sets();
    // 11 claims the key of 10, and 12 cannot be read
    double.put(
        "sets/11.yaml",
        "name: s11\napiKeys: [k10]\nflags:\n  - key: flags/11.yaml\n",
    );
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("sets/12.yaml");
    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.last;
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    if case.last.is_some() {
        let mut parked = double.parked.subscribe();
        let held = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= 1))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(held, "held");
        // a read that is not held answers as it is asked: all 20 asked are 19 ended
        let others = wait_until(Duration::from_millis(1), async || {
            let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.len() >= 20
        })
        .await;
        assert!(others, "the others are read");
        double.slow_gate.add_permits(1);
    }
    rig.passes(1).await;
    let report = rig.status.report();
    let invalid: Vec<(String, String)> = report
        .place
        .invalid
        .iter()
        .map(|f| (f.file.clone(), f.reason.clone()))
        .collect();
    let served: Vec<String> = (10..30)
        .map(|n| format!("s{n}"))
        .filter(|name| rig.serves(name).is_some())
        .collect();
    let want: Vec<String> = (10..30)
        .filter(|n| ![11, 12].contains(n))
        .map(|n| format!("s{n}"))
        .collect();
    assert_eq!(served, want);
    assert_eq!(
        invalid,
        [
            (
                "c0/sets/11.yaml".to_owned(),
                "an API key is claimed by c0/sets/10.yaml, which comes first by its object key"
                    .to_owned()
            ),
            (
                "c0/sets/12.yaml".to_owned(),
                "source failed: down".to_owned()
            ),
        ]
    );
    rig.stopped().await;
}

/// After the first read a pass downloads only the files whose listing entry changed, as semaphore decides it by the
/// marker of the listing (`polling.held`, `s3store`: `ETag/size`): the rest is known from the listing alone.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_reads_only_the_files_that_changed() {
    struct Case {
        name: &'static str,
        /// Files written (a text) or removed (none) before the pass.
        changes: &'static [(&'static str, Option<&'static str>)],
        /// The objects read, sorted, and how many flag sets are served.
        want: (&'static [&'static str], usize),
    }
    const ADDED: &str = "name: s30\napiKeys: [k30]\nflags:\n  - key: flags/30.yaml\n";
    const EDITED: &str = "name: s11\napiKeys: [k11]\nflags:\n  - key: flags/11.yaml\n# edited\n";
    let cases = [
        Case {
            name: "nothing changed",
            changes: &[],
            want: (&[], 20),
        },
        Case {
            name: "one flag file changed",
            changes: &[("flags/10.yaml", Some(TWO))],
            want: (&["flags/10.yaml"], 20),
        },
        Case {
            name: "one flag set file changed",
            changes: &[("sets/11.yaml", Some(EDITED))],
            want: (&["sets/11.yaml"], 20),
        },
        Case {
            name: "a flag set added",
            changes: &[("flags/30.yaml", Some(ONE)), ("sets/30.yaml", Some(ADDED))],
            want: (&["flags/30.yaml", "sets/30.yaml"], 21),
        },
        Case {
            name: "a flag set removed",
            changes: &[("flags/30.yaml", None), ("sets/30.yaml", None)],
            want: (&[], 20),
        },
    ];
    let double = twenty_sets();
    let doubles = [Arc::clone(&double)];
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    rig.passes(1).await;
    let taken = || {
        let mut asked =
            std::mem::take(&mut *double.asked.lock().unwrap_or_else(PoisonError::into_inner));
        asked.sort();
        asked
    };
    assert_eq!(taken().len(), 40, "the first read: every file once");
    for case in cases {
        for (key, text) in case.changes {
            match text {
                Some(text) => double.put(key, text),
                None => drop(double.files().remove(*key)),
            }
        }
        rig.all_read(&doubles).await;
        let got = (taken(), rig.registry.load().sets().count());
        let want: Vec<String> = case.want.0.iter().map(|key| (*key).to_owned()).collect();
        assert_eq!(got, (want, case.want.1), "{}", case.name);
    }
    rig.stopped().await;
}

/// Runs every task that can run, on a current-thread runtime: what is not asked for afterwards is not started.
async fn run_until_idle() {
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
}

/// Only a request that has not answered by the start bound is given up: an answer that was read ahead is taken.
#[rstest]
#[tokio::test]
async fn an_answer_read_ahead_is_taken_after_the_start_bound() {
    let sets = Double::new(
        "name: a\npublic: true\nflags:\n  - key: a.yaml\n    connection: c1\n",
        ONE,
    );
    for name in ["b", "c"] {
        let set = format!(
            "name: {name}\npublic: false\napiKeys: [k{name}]\nflags:\n  - key: {name}.yaml\n    connection: c1\n"
        );
        sets.put(&format!("sets/{name}.yaml"), &set);
    }
    let files = Double::new(SET, ONE);
    for name in ["a", "b", "c"] {
        files.put(&format!("{name}.yaml"), ONE);
    }
    *files
        .hang_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("a.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [sets, Arc::clone(&files)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    rig.status.bootstrapped();
    let answered = wait_until(Duration::from_millis(1), async || {
        let ended = files
            .answered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ["b.yaml", "c.yaml"]
            .iter()
            .all(|key| ended.iter().any(|name| name == key))
    })
    .await;
    assert!(answered, "read ahead");
    rig.status.pass_start_deadline();
    rig.passes(1).await;
    assert_eq!((rig.serves("b"), rig.serves("c")), (Some(1), Some(1)));
    let report = rig.status.report();
    assert_eq!(report.place.unread_connections, Vec::<String>::new());
    rig.stopped().await;
}

/// Reads go on past a slow file until the answers the pass has not taken fill the byte budget.
#[rstest]
#[tokio::test]
async fn reads_go_on_past_a_slow_file_up_to_the_byte_budget() {
    let double = twenty_sets();
    let body = format!("{ONE}#{}\n", "x".repeat(1000));
    for n in 10..30 {
        double.put(&format!("flags/{n}.yaml"), &body);
    }
    *double
        .slow_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("flags/10.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_within(&doubles, reads, 10_000);
    double.parked().await;
    run_until_idle().await;
    // the guard goes with the statement: the reads that follow take the same lock
    let started = double
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|key| key.starts_with("flags/"))
        .count();
    // the slow one, 10 answers that fill the budget, and at most the 7 others that ran when the last of them came
    assert!((11..=18).contains(&started), "{started}");
    double.slow_gate.add_permits(1);
    rig.passes(1).await;
    assert_eq!(rig.registry.load().sets().count(), 20);
    rig.stopped().await;
}

/// One hung file at the start costs the others nothing: all that answer are served at the start bound.
#[rstest]
#[tokio::test]
async fn one_hung_file_among_100_leaves_99_served_at_the_start_bound() {
    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    for n in 100..200 {
        let set = format!("name: s{n}\napiKeys: [k{n}]\nflags:\n  - key: flags/{n}.yaml\n");
        double.put(&format!("sets/{n}.yaml"), &set);
        double.put(&format!("flags/{n}.yaml"), ONE);
    }
    *double
        .hang_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("flags/100.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    rig.status.bootstrapped();
    let all_ended = wait_until(Duration::from_millis(1), async || {
        let ended = double
            .answered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ended.len() >= 199
    })
    .await;
    assert!(all_ended, "read past the hung file");
    rig.status.pass_start_deadline();
    rig.passes(1).await;
    assert_eq!(rig.registry.load().sets().count(), 99);
    rig.stopped().await;
}

const START: Duration = Duration::from_secs(40);

/// Half of `START`: how long the start waits for a flag set file that hangs.
const SET_FILE_BOUND: Duration = Duration::from_secs(20);

/// 100 flag set files, each with a flag file of its own; `x.yaml` is not one of them.
fn hundred_sets() -> Arc<Double> {
    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    for n in 100..200 {
        let set = format!("name: s{n}\napiKeys: [k{n}]\nflags:\n  - key: flags/{n}.yaml\n");
        double.put(&format!("sets/{n}.yaml"), &set);
        double.put(&format!("flags/{n}.yaml"), ONE);
    }
    double
}

struct OneHungCase {
    name: &'static str,
    hung: &'static str,
    answers_in_time: bool,
}

/// A flag set file that hangs at start is waited for until half of the start, also when every other flag set file has
/// answered, so a file that is only slow is served with the first ready answer. At the bound the 99 others are served.
#[rstest]
#[case::the_first_file_of_the_listing(OneHungCase {
    name: "the first file of the listing",
    hung: "sets/100.yaml",
    answers_in_time: false,
})]
#[case::a_file_in_the_middle(OneHungCase {
    name: "a file in the middle",
    hung: "sets/150.yaml",
    answers_in_time: false,
})]
#[case::the_last_file(OneHungCase {
    name: "the last file",
    hung: "sets/199.yaml",
    answers_in_time: false,
})]
#[case::it_answers_before_the_bound(OneHungCase {
    name: "it answers before the bound",
    hung: "sets/150.yaml",
    answers_in_time: true,
})]
// one thread: what `run_until_idle` shows as idle is every worker
#[tokio::test]
async fn one_hung_set_file_among_100_is_waited_for_to_its_bound(#[case] case: OneHungCase) {
    let name = case.name;
    let double = hundred_sets();
    *double
        .slow_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(case.hung);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&double, &reads);
    rig.status.bootstrapped();
    let others = wait_until(Duration::from_millis(1), async || {
        answered_under(&double, "sets/") == 99 && !reads.delays().is_empty()
    });
    assert!(others.await, "{name}: the 99 others answer");
    run_until_idle().await;
    assert_eq!(reads.delays(), [SET_FILE_BOUND], "{name}");
    assert_eq!(*rig.status.subscribe().borrow(), 0, "{name}");
    assert_eq!(rig.registry.load().sets().count(), 0, "{name}");

    let first = if case.answers_in_time {
        double.slow_gate.add_permits(1);
        100
    } else {
        reads.tick();
        99
    };
    rig.passes(1).await;
    assert_eq!(rig.registry.load().sets().count(), first, "{name}");

    if !case.answers_in_time {
        double.slow_gate.add_permits(1);
        rig.tick_until(name, || rig.registry.load().sets().count() == 100)
            .await;
    }
    rig.stopped().await;
}

/// How many reads of keys with `prefix` have ended.
fn answered_under(double: &Double, prefix: &str) -> usize {
    let answered = double
        .answered
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    answered
        .iter()
        .filter(|key| key.starts_with(prefix))
        .count()
}

/// A store that is slow for the flag set files loses no flag set from the first pass: the reads answer one after
/// another, within their bound, and every one of them is waited for.
#[rstest]
// one answers at once, listed before the slow ones
#[case::all_but_one("all but one", "sets/1", 101)]
// every flag set file is slow
#[case::all_of_them("all of them", "sets/", 100)]
#[tokio::test]
async fn flag_set_files_that_are_all_slow_are_waited_for(
    #[case] name: &str,
    #[case] slow: &'static str,
    #[case] count: usize,
) {
    let double = hundred_sets();
    if count > 100 {
        double.put("sets/000.yaml", SET);
    }
    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(slow);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&double, &reads);
    rig.status.bootstrapped();
    let full = wait_until(Duration::from_millis(1), async || {
        double.held_reads.load(Ordering::SeqCst) == 8
    });
    assert!(full.await, "{name}: every reader is taken");
    for n in 1..=100 {
        run_until_idle().await;
        if *rig.status.subscribe().borrow() > 0 {
            break;
        }
        double.slow_gate.add_permits(1);
        let one = wait_until(Duration::from_millis(1), async || {
            answered_under(&double, slow) >= n
        });
        assert!(one.await, "{name}: read {n} answers");
    }
    rig.passes(1).await;
    assert_eq!(rig.registry.load().sets().count(), count, "{name}");
    rig.stopped().await;
}

struct NameClaimedCase {
    name: &'static str,
    hung: &'static str,
    /// The flags of the set while the file hangs.
    meanwhile: usize,
}

/// Two flag set files claim one name and one of them hangs at start: the other has the name until the hung one answers,
/// and then the first of the listing has it, as when both answer at once.
#[rstest]
#[case::the_first_of_the_listing_hangs(NameClaimedCase {
    name: "the first of the listing hangs",
    hung: "sets/a.yaml",
    meanwhile: 2,
})]
#[case::the_second_of_the_listing_hangs(NameClaimedCase {
    name: "the second of the listing hangs",
    hung: "sets/b.yaml",
    meanwhile: 1,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_name_claimed_twice_is_decided_when_the_hung_file_answers(#[case] case: NameClaimedCase) {
    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    double.put(
        "sets/a.yaml",
        "name: n\napiKeys: [ka]\nflags:\n  - key: f.yaml\n",
    );
    double.put(
        "sets/b.yaml",
        "name: n\napiKeys: [kb]\nflags:\n  - key: g.yaml\n",
    );
    let two = format!("{ONE}{}", ONE.replace("one:", "other:"));
    double.put("g.yaml", &two);
    *double
        .slow_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(case.hung);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&double, &reads);
    rig.status.bootstrapped();
    let other = wait_until(Duration::from_millis(1), async || {
        answered_under(&double, "sets/") == 1 && !reads.delays().is_empty()
    });
    assert!(other.await, "the other file answers");
    reads.tick();
    rig.passes(1).await;
    assert_eq!(rig.serves("n"), Some(case.meanwhile));

    double.slow_gate.add_permits(1);
    let ended = wait_until(Duration::from_millis(1), async || {
        rig.status.slow_reads() == 0
    });
    assert!(ended.await);
    // the pass that runs now may have begun before the answer: the one after it has it
    let after = rig.status.subscribe().borrow().saturating_add(2);
    rig.tick_until(case.name, || *rig.status.subscribe().borrow() >= after)
        .await;
    assert_eq!(rig.serves("n"), Some(1));
    rig.stopped().await;
}

/// After a pass has taken a refusal of the request limit it starts nothing more ahead, also not the files that it
/// queues afterwards.
#[rstest]
#[tokio::test]
async fn nothing_is_read_ahead_after_a_refusal() {
    let double = twenty_sets();
    *double
        .refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("sets/10.yaml");
    *double
        .slow_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("flags/11.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    double.parked().await;
    run_until_idle().await;
    let started: Vec<String> = double
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|key| key.starts_with("flags/"))
        .cloned()
        .collect();
    assert_eq!(started, ["flags/11.yaml"]);
    double.slow_gate.add_permits(1);
    rig.passes(1).await;
    rig.stopped().await;
}

/// The report of a pass counts a flag set name once, also when the file that lost a key and the one that took the
/// name both have a state (semaphore serves one flag set per name).
#[rstest]
#[tokio::test]
async fn the_report_of_a_pass_counts_a_name_once() {
    let set = |name: &str, key: &str| {
        format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: f.yaml\n")
    };
    let double = Double::new(&set("a", "ka"), ONE);
    double.put("sets/y.yaml", &set("n", "ka"));
    double.put("sets/z.yaml", &set("n", "kn"));
    let mut hand = Hand::new(&[Arc::clone(&double)]);
    let lane = hand.lanes.get_mut(0).unwrap();
    let report = lane.marked_pass(&AtomicBool::new(false)).await;
    assert_eq!((report.sets, report.flags, report.failures), (2, 2, 0));
    // the published answer holds both files of the name: a failed listing counts it once too
    *double
        .list_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
    let report = lane.marked_pass(&AtomicBool::new(false)).await;
    assert_eq!((report.sets, report.flags), (2, 2));
}

struct HeldContentCase {
    /// The new definition of the renamed file, which names the key of the other source.
    renamed: &'static str,
    /// The other source takes the key before the rename, else after the pass that follows it.
    held_before: bool,
    /// The lane of the renamed file cannot list once the other file is gone.
    listing_fails: bool,
    /// A pass of the renamed file is under way while the other source takes the key and gives it up.
    mid_pass: bool,
}

const FAILS: &str =
    "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\nsegments:\n  - key: missing.yaml\n";

const CUT: &str = "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n  - key: h.yaml\n";

/// What a renamed file held is never served under a key of another file, also when that file goes before the next pass
/// of the lane (before the rename was followed, such a file served nothing).
#[rstest]
#[case::a_failed_build(HeldContentCase {
    renamed: FAILS,
    held_before: true,
    listing_fails: false,
    mid_pass: false,
})]
#[case::a_pass_cut_by_the_request_limit(HeldContentCase {
    renamed: CUT,
    held_before: true,
    listing_fails: false,
    mid_pass: false,
})]
#[case::the_listing_fails_afterwards(HeldContentCase {
    renamed: FAILS,
    held_before: true,
    listing_fails: true,
    mid_pass: false,
})]
#[case::the_key_is_taken_after_the_rename(HeldContentCase {
    renamed: FAILS,
    held_before: false,
    listing_fails: false,
    mid_pass: false,
})]
#[case::the_key_is_taken_during_a_pass(HeldContentCase {
    renamed: FAILS,
    held_before: false,
    listing_fails: false,
    mid_pass: true,
})]
#[tokio::test]
async fn held_content_of_a_renamed_file_never_reaches_a_key_of_another_file(
    #[case] case: HeldContentCase,
) {
    const BEFORE: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n";
    const HOLDER: &str = "name: holder\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n";
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let other = Double::new(
        "name: stays\napiKeys: [k-stays]\nflags:\n  - key: f.yaml\n",
        ONE,
    );
    if case.held_before {
        other.put("sets/y.yaml", &text(HOLDER));
    }
    let double = Double::new(&text(BEFORE), ONE);
    double.put("h.yaml", TWO);
    let mut hand = Hand::new(&[Arc::clone(&other), Arc::clone(&double)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "served");
    *double
        .refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("h.yaml");
    // the double versions a file by its length: the comment makes the new text another one
    double.put("sets/x.yaml", &format!("{}# renamed\n", text(case.renamed)));
    hand.read(1).await;
    let mid = if case.mid_pass {
        hand.pass(1).await
    } else {
        None
    };
    if !case.held_before {
        other.put("sets/y.yaml", &text(HOLDER));
        hand.read(0).await;
    }
    other.files().remove("sets/y.yaml");
    hand.read(0).await;
    hand.merge(1, mid);
    let under_the_key = |hand: &Hand| {
        let snapshot = hand.registry.load();
        let set = snapshot.resolve(&word_of(OTHER_KEY));
        set.map(|set| set.name.clone())
    };
    assert_eq!(under_the_key(&hand), None, "before a pass");
    if case.listing_fails {
        *double
            .list_fails
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
    }
    // as a lane does: what a merge told it is kept before its next pass
    hand.keep(1);
    hand.read(1).await;
    assert_eq!(under_the_key(&hand), None, "after a pass");
}

/// Of two files with one name the one that was served is put back, not the first of the name, which lost its key.
#[rstest]
#[tokio::test]
async fn the_put_back_takes_the_file_that_was_served_of_a_name() {
    let set = |name: &str, key: &str, flags: &str| {
        format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: {flags}\n")
    };
    let other = Double::new(&set("holder", "kn", "f.yaml"), ONE);
    let double = Double::new(&set("a", "ka", "f.yaml"), ONE);
    double.put("sets/y.yaml", &set("n", "ka", "f.yaml"));
    double.put("sets/z.yaml", &set("n", "kn", "g.yaml"));
    double.put("g.yaml", ONE);
    let mut hand = Hand::new(&[Arc::clone(&other), Arc::clone(&double)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.serves("n"), None, "lost to the other source");
    double.put("g.yaml", "one: [");
    let mid = hand.pass(1).await;
    other.put("sets/x.yaml", &set("holder", "kept", "f.yaml"));
    hand.read(0).await;
    assert_eq!(hand.serves("n"), Some(1), "released");
    hand.merge(1, mid);
    assert_eq!(hand.serves("n"), Some(1), "put back");
}

/// Segments that are kept through a revocation go with a rename, as the rest of the file does.
#[rstest]
#[tokio::test]
async fn segments_kept_through_a_revocation_follow_a_rename() {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), None, "revoked");
    double.put(
        "sets/x.yaml",
        &SEGMENTED.replace("name: x", "name: renamed"),
    );
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("renamed"), Some(1), "fixed and renamed");
    assert!(rig.segmented("renamed"), "with its segments");
    rig.stopped().await;
}

/// Where a copy of [`Panicking`] panics, once.
#[derive(Clone, Copy, PartialEq)]
enum CachePanic {
    Refused,
    OverLimit,
}

/// A copy that panics once outside its save, and counts the saves. Its first save fails, so that it is asked about its
/// limit.
struct Panicking {
    at: CachePanic,
    armed: AtomicBool,
    saves: watch::Sender<u64>,
}

impl Panicking {
    fn once(&self, at: CachePanic) {
        let fires = self.at == at && self.armed.swap(false, Ordering::SeqCst);
        assert!(!fires, "the copy panicked");
    }
}

impl SnapshotCache for Panicking {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async { Vec::new() })
    }

    fn refused(&self) -> bool {
        self.once(CachePanic::Refused);
        false
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        let first = *self.saves.borrow() == 0;
        self.saves.send_modify(|n| *n = n.saturating_add(1));
        Box::pin(async move { !first })
    }

    fn over_limit(&self) -> bool {
        self.once(CachePanic::OverLimit);
        false
    }
}

/// A panic of the copy outside its save is told and the lanes go on: the next change is served and, where the copy is
/// still in use, saved.
// one thread: the captured log is that of the thread of the test
#[rstest]
#[case::over_limit("over_limit", CachePanic::OverLimit, true, 0)]
#[case::refused("refused", CachePanic::Refused, false, 1)]
#[tokio::test]
async fn a_panic_of_the_cache_writer_leaves_the_flags_loading(
    #[case] case: &str,
    #[case] at: CachePanic,
    #[case] saved_again: bool,
    #[case] told_off: usize,
) {
    // a subscriber for the line: a call site first hit without one stays off for the tests that count it
    let log = capture_logs();
    let a = Double::new(SET, ONE);
    let (saves, seen) = watch::channel(0);
    let cache = Panicking {
        at,
        armed: AtomicBool::new(true),
        saves,
    };
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.passes(1).await;
    if saved_again {
        let reached = wait_until(Duration::from_millis(1), async || *seen.borrow() >= 1);
        assert!(reached.await, "{case}");
    }
    a.put("f.yaml", TWO);
    rig.tick_until(case, || rig.flags_of_x() == Some(2)).await;
    if saved_again {
        let reached = wait_until(Duration::from_millis(1), async || *seen.borrow() >= 2);
        assert!(reached.await, "{case}");
    }
    rig.stopped().await;
    // only the copy that cannot say whether it is in use is left alone until a restart
    let off =
        "the cache directory cannot say whether it is in use, nothing is saved until a restart";
    assert_eq!(log.lines_with(off), told_off);
}

/// A flag set of the files `keys`, public.
fn set_of(keys: &[&str]) -> String {
    use std::fmt::Write as _;
    keys.iter().fold(
        "name: x\npublic: true\nflags:\n".to_owned(),
        |mut set, key| {
            let _ = writeln!(set, "  - key: {key}");
            set
        },
    )
}

/// A request that the request limit refuses is no read: a flag set that was never served goes on waiting for the file.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_first_read_that_the_request_limit_refuses_keeps_the_set_waiting() {
    let a = Double::new(&set_of(&["f.yaml", "g.yaml", "k.yaml"]), ONE);
    a.put("g.yaml", &ONE.replace("one:", "other:"));
    a.put("k.yaml", &ONE.replace("one:", "third:"));
    *a.refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    // a read that fails as well ends the round of the limit, so that the next pass lists afresh
    a.unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("k.yaml");
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), None);
    // the next pass cannot ask for the key at all: the file is still one that was never read
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    rig.tick_until("the next pass", || *rig.status.subscribe().borrow() >= 2)
        .await;
    assert_eq!(rig.serves("x"), None);
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    *a.refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    a.unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    rig.tick_until("served whole", || rig.serves("x") == Some(3))
        .await;
    rig.stopped().await;
}

/// A rig with a time bound per read, past the start: the flag set file `set` arrives after the first pass.
async fn after_the_start(a: &Arc<Double>, set: &str, reads: &Arc<ManualWaiter>) -> Rig {
    a.files().remove("sets/x.yaml");
    let bound = Some(Arc::clone(reads));
    let rig = Rig::start_bounded(&[Arc::clone(a)], &[0], None, None, bound);
    rig.status.bootstrapped();
    rig.passes(1).await;
    a.put("sets/x.yaml", set);
    rig
}

/// Ticks the bound of a read until `passes` passes have ended: a tick before the wait is registered is lost.
async fn leave_reads(rig: &Rig, reads: &ManualWaiter, passes: u64) {
    let ended = wait_until(Duration::from_millis(1), async || {
        reads.tick();
        *rig.status.subscribe().borrow() >= passes
    });
    assert!(ended.await, "pass {passes} ends");
}

/// A read that was left running and ends refused by the request limit ends no wait.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_left_read_that_the_request_limit_refuses_ends_no_wait() {
    let a = Double::new(&set_of(&["f.yaml", "g.yaml"]), ONE);
    a.put("g.yaml", &ONE.replace("one:", "other:"));
    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let rig = after_the_start(&a, &set_of(&["f.yaml", "g.yaml"]), &reads).await;
    rig.ticks_until("the left read starts", || *a.parked.borrow() >= 1)
        .await;
    leave_reads(&rig, &reads, 2).await;
    assert_eq!(rig.serves("x"), None);

    *a.refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    a.slow_gate.add_permits(1);
    let ended = wait_until(Duration::from_millis(1), async || {
        rig.status.slow_reads() == 0
    });
    assert!(ended.await, "the left read ends");
    // the next pass cannot ask for the key at all, so what it knows of the file is what the left read gave
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let before = *rig.status.subscribe().borrow();
    rig.tick_until("the next pass", || {
        *rig.status.subscribe().borrow() > before
    })
    .await;
    assert_eq!(rig.serves("x"), None);
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    *a.refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until("served whole", || rig.serves("x") == Some(2))
        .await;
    rig.stopped().await;
}

struct FileEndedCase {
    name: &'static str,
    key: &'static str,
    error: fn() -> SourceError,
    /// Files of the prefix `d/`, which a second flag set names; none: no such set.
    folder: usize,
}

/// A file that a read found missing, or that failed before a listing which does not tell all of its prefix, does not
/// hold its flag set again when a later read of it hangs.
#[rstest]
#[case::a_read_that_found_no_object(FileEndedCase {
    name: "a read that found no object",
    key: "g.yaml",
    error: || SourceError::NotFound,
    folder: 0,
})]
#[case::a_hidden_file_under_a_listed_prefix(FileEndedCase {
    name: "a hidden file under a listed prefix",
    key: "d/.g.yaml",
    error: || SourceError::failed("down"),
    folder: 1,
})]
#[case::a_file_beyond_the_key_bound_of_a_listed_prefix(FileEndedCase {
    name: "a file beyond the key bound of a listed prefix",
    key: "d/zz.yaml",
    error: || SourceError::failed("down"),
    folder: 1001,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_ended_without_content_holds_its_set_no_more(#[case] case: FileEndedCase) {
    let a = Double::new(&set_of(&[case.key, "h.yaml"]), ONE);
    a.put(case.key, &ONE.replace("one:", "other:"));
    a.put("h.yaml", ONE);
    if case.folder > 0 {
        a.put(
            "sets/y.yaml",
            "name: y\npublic: true\nflags:\n  - prefix: d/\n",
        );
    }
    for n in 0..case.folder {
        a.put(
            &format!("d/a{n:04}.yaml"),
            &ONE.replace("one:", &format!("f{n}:")),
        );
    }
    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("h.yaml");
    // the reads of the folder are not the ones under test
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.error);
    let reads = Arc::new(ManualWaiter::new());
    let rig = after_the_start(&a, &set_of(&[case.key, "h.yaml"]), &reads).await;
    rig.ticks_until(case.name, || *a.parked.borrow() >= 1).await;
    let failed = wait_until(Duration::from_millis(1), async || {
        a.answered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|key| key == case.key)
    });
    assert!(failed.await);
    leave_reads(&rig, &reads, 2).await;
    assert_eq!(rig.serves("x"), None);

    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = None;
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.key);
    rig.ticks_until(case.name, || *a.parked.borrow() >= 2).await;
    leave_reads(&rig, &reads, 3).await;
    a.slow_gate.add_permits(1);
    // the hung file does not end in this test: the set is served without it or not at all
    rig.tick_until(case.name, || rig.serves("x") == Some(1))
        .await;
    rig.stopped().await;
}

/// semaphore `yamlProblem`: a flag set file that does not decode is told by its line and the kind of the problem, never
/// by its text.
#[rstest]
#[case::an_unknown_field("name: x\npublic: true\nnope: 1\n", "line 3: unknown field")]
#[case::a_wrong_type("name: x\npublic: true\nflags: 5\n", "line 3: wrong type")]
#[case::a_tab_indent("name: x\n\tpublic: true\n", "line 2: syntax error")]
#[case::an_open_list("name: x\npublic: true\nflags: [a\n", "line 4: syntax error")]
#[case::a_key_without_a_value("name: x\npublic\nflags:\n  - key: a\n", "line 3: syntax error")]
#[case::a_repeated_key("name: x\nname: y\n", "line 2: syntax error")]
#[tokio::test(flavor = "multi_thread")]
async fn a_flag_set_file_that_does_not_decode_is_told_by_its_kind(
    #[case] text: &str,
    #[case] told: &str,
) {
    let a = Double::new(text, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    let reasons = slow_of_info(&rig)[1].to_string();
    assert!(
        reasons.contains(&format!("not a flag set file: {told}\"")),
        "{told}: {reasons}"
    );
    rig.stopped().await;
}

/// A file that the start deadline cuts, not one that was left early, was never read: its flag set is not served
/// without it.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_the_start_deadline_cuts_keeps_its_set_back() {
    let a = Double::new(&set_of(&["f.yaml", "g.yaml"]), ONE);
    a.put("g.yaml", &ONE.replace("one:", "other:"));
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(&[Arc::clone(&a)], &[0], None, None, Some(reads));
    a.parked().await;
    rig.status.pass_start_deadline();
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), None);
    rig.tick_until("served whole", || rig.serves("x") == Some(2))
        .await;
    rig.stopped().await;
}

/// What was told of a slow read leaves with its file: without that the relay would remember every removed file that was
/// slow once. So a file of the same name that comes back and reads well is not told to be read "again".
#[rstest]
#[tokio::test]
async fn a_slow_file_that_is_removed_is_not_remembered() {
    let logs = capture_logs();
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let set = naming("y", false, "flags", "g.yaml");
    a.put("g.yaml", ONE);
    a.put("sets/y.yaml", &set);
    rig.tick_until("the flag set y", || rig.serves("y").is_some())
        .await;

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    a.put("g.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    let passes = *rig.status.subscribe().borrow();
    reads.tick();
    rig.passes(passes.saturating_add(1)).await;
    assert_eq!(
        logs.lines_with("the read of an object reached its time bound"),
        1
    );
    assert_eq!(slow_objects_of_info(&rig), serde_json::json!(1));

    a.files().remove("sets/y.yaml");
    rig.tick_until("y left", || rig.serves("y").is_none()).await;
    a.slow_gate.add_permits(1);
    // the answer that no pass asks for is dropped after a few passes, and the pass after that forgets the file
    for _ in 0..8 {
        let passes = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        rig.passes(passes.saturating_add(1)).await;
    }

    assert_eq!(slow_objects_of_info(&rig), serde_json::Value::Null);

    a.put("sets/y.yaml", &set);
    rig.tick_until("y is back", || rig.serves("y") == Some(2))
        .await;
    assert_eq!(logs.lines_with("is read again"), 0);
    rig.stopped().await;
}

/// The same for files that a flag set names by their prefix, as dated files in a bucket: the prefix still covers the
/// name of a removed file, but its listing no longer gives it.
#[rstest]
#[tokio::test]
async fn slow_files_removed_from_under_a_named_prefix_are_not_remembered() {
    const FILES: usize = 200;
    let logs = capture_logs();
    let a = Double::new(BY_PREFIX, ONE);
    a.put("p/base.yaml", ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    rig.tick_until("the flag set x", || rig.serves("x") == Some(1))
        .await;

    // one flag of its own for each file
    let file = |n: usize| {
        (
            format!("p/slow-{n:03}.yaml"),
            ONE.replace("one:", &format!("k{n}:")),
        )
    };
    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = Some("p/slow-");
    for (parked, n) in (1_u64..).zip(0..FILES) {
        let (key, text) = file(n);
        a.put(&key, &text);
        rig.schedule.tick();
        a.parked_at(parked).await;
        let passes = *rig.status.subscribe().borrow();
        reads.tick();
        rig.passes(passes.saturating_add(1)).await;
        a.files().remove(&key);
        a.slow_gate.add_permits(1);
        // the answer that no pass asks for is dropped after a few passes, and the listing after that forgets the file
        for _ in 0..8 {
            let passes = *rig.status.subscribe().borrow();
            rig.schedule.tick();
            rig.passes(passes.saturating_add(1)).await;
        }
    }
    assert_eq!(
        logs.lines_with("the read of an object reached its time bound"),
        FILES
    );

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = None;
    for (key, text) in (0..FILES).map(file) {
        a.put(&key, &text);
    }
    rig.tick_until("every file is back", || {
        rig.serves("x") == Some(FILES.saturating_add(1))
    })
    .await;
    assert_eq!(logs.lines_with("is read again"), 0);
    rig.stopped().await;
}

/// A flag set with the API key `key` (their words) and the one flag file `file`.
fn one_file_set(name: &str, key: &str, file: &str, padding: usize) -> String {
    // the double versions a file by its length: the padding makes each new text another one
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: {file}\n#{}\n",
        word_of(key),
        "#".repeat(padding)
    )
}

/// The flag sets that the two keys of a row read.
fn read_by_both(hand: &Hand) -> [Option<String>; 2] {
    let snapshot = hand.registry.load();
    [OTHER_KEY, THIRD_KEY].map(|key| {
        let set = snapshot.resolve(&word_of(key));
        set.map(|set| set.name.clone())
    })
}

/// A flag set file that loses a claim and changed its keys keeps nothing that a later change could serve again
/// (semaphore `dropChangedUnserved`). `sets/x.yaml` holds the name `x`; `sets/y.yaml` is served as `y` under
/// `OTHER_KEY` and then takes each step in turn. A step is its name, its key and whether its flag file is there.
#[rstest]
#[case::new_keys_with_the_clash_then_the_old_key(&[("x", THIRD_KEY, true), ("z", OTHER_KEY, false)])]
#[case::the_same_under_the_first_name(&[("x", THIRD_KEY, true), ("y", OTHER_KEY, false)])]
#[case::new_keys_without_a_flag_file(&[("x", THIRD_KEY, false), ("z", OTHER_KEY, false)])]
#[case::a_key_taken_by_last_good_content_then_left(
    &[("y", THIRD_KEY, false), ("x", OTHER_KEY, true), ("y", OTHER_KEY, false)]
)]
#[tokio::test]
async fn a_lost_name_with_other_keys_leaves_nothing(#[case] steps: &[(&str, &str, bool)]) {
    let double = Double::new(&one_file_set("x", SERVED_KEY, "f.yaml", 0), ONE);
    double.put("g.yaml", ONE);
    double.put("sets/y.yaml", &one_file_set("y", OTHER_KEY, "g.yaml", 0));
    let mut hand = Hand::new(&[Arc::clone(&double)]);
    hand.read(0).await;
    assert_eq!(read_by_both(&hand), [Some("y".to_owned()), None], "served");
    for (step, (name, key, there)) in steps.iter().enumerate() {
        if *there {
            double.put("g.yaml", ONE);
        } else {
            double.files().remove("g.yaml");
        }
        let text = one_file_set(
            name,
            key,
            "g.yaml",
            3_usize.saturating_mul(step.saturating_add(1)),
        );
        double.put("sets/y.yaml", &text);
        hand.read(0).await;
    }
    assert_eq!(read_by_both(&hand), [None, None]);
}

/// The same when the claim goes to a file of another source that appears together with the change.
#[rstest]
#[case::the_renamed_file_loses_its_key("moved", THIRD_KEY, "g.yaml")]
#[case::the_file_loses_its_key("y", THIRD_KEY, "g.yaml")]
#[case::the_renamed_file_loses_its_key_and_does_not_build("moved", THIRD_KEY, "missing.yaml")]
#[case::the_file_loses_its_key_and_does_not_build("y", THIRD_KEY, "missing.yaml")]
#[tokio::test]
async fn a_key_lost_to_another_source_leaves_nothing(
    #[case] name: &str,
    #[case] key: &str,
    #[case] file: &str,
) {
    let other = Double::new(&one_file_set("stays", SERVED_KEY, "f.yaml", 0), ONE);
    let double = Double::new(&one_file_set("y", OTHER_KEY, "g.yaml", 0), ONE);
    double.put("g.yaml", ONE);
    let mut hand = Hand::new(&[Arc::clone(&other), Arc::clone(&double)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(read_by_both(&hand), [Some("y".to_owned()), None], "served");
    double.put("sets/x.yaml", &one_file_set(name, key, file, 3));
    other.put(
        "sets/holder.yaml",
        &one_file_set("holder", key, "f.yaml", 0),
    );
    hand.read(0).await;
    hand.read(1).await;
    let holder = Some("holder".to_owned());
    assert_eq!(read_by_both(&hand), [None, holder], "lost");
    // the winner goes and the file is back under its first key, with a flag file that is not there
    other.files().remove("sets/holder.yaml");
    double.files().remove("g.yaml");
    double.put("sets/x.yaml", &one_file_set(name, OTHER_KEY, "g.yaml", 6));
    // the file's place is read while the winner still stands, then the winner's
    hand.read(1).await;
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(read_by_both(&hand), [None, None]);
}

/// `/info` lists every unusable file of a flag set that is served (semaphore `fileProblem`). A flag set file none of
/// whose files can be read, or that only claims its keys, is listed once (`variantOf`, `pick`).
#[rstest]
#[case::served_beside_three_broken_files(
    "public: true",
    &["b1.yaml", "b2.yaml", "b3.yaml", "f.yaml"],
    &["c0/sets/x.yaml / flags c0/b1.yaml", "c0/sets/x.yaml / flags c0/b2.yaml", "c0/sets/x.yaml / flags c0/b3.yaml"]
)]
#[case::no_file_of_it_readable("public: true", &["b1.yaml", "b2.yaml", "b3.yaml"], &["c0/sets/x.yaml"])]
#[case::not_served_for_a_repeated_api_key(
    "apiKeys: [k, k]",
    &["b1.yaml", "b2.yaml", "f.yaml"],
    &["c0/sets/x.yaml"]
)]
#[tokio::test]
async fn every_unusable_file_of_a_flag_set_is_listed(
    #[case] keys: &str,
    #[case] files: &[&str],
    #[case] want: &[&str],
) {
    let double = Double::new(&set_of_files(keys, files), ONE);
    for file in ["b1.yaml", "b2.yaml", "b3.yaml"] {
        double.put(file, "one: [");
    }
    let mut hand = Hand::new(&[double]);
    hand.read(0).await;
    assert_listed(&hand, want);
}

/// The flag set file `x` that names `files` as its flag files.
fn set_of_files(keys: &str, files: &[&str]) -> String {
    let entries = ["  - key: ", &files.join("\n  - key: "), "\n"].concat();
    format!("name: x\n{keys}\nflags:\n{entries}")
}

/// `/info` lists exactly the files `want`.
fn assert_listed(hand: &Hand, want: &[&str]) {
    let report = hand.status.report();
    let told: Vec<&str> = report
        .place
        .invalid
        .iter()
        .map(|f| f.file.as_str())
        .collect();
    assert_eq!(
        (told.as_slice(), report.place.invalid_count),
        (want, want.len())
    );
}

/// The flag files that a row of the listing matrix breaks.
#[derive(Clone, Copy, PartialEq)]
enum Broken {
    /// New to the flag set: no content of them is held.
    New,
    /// Served before: their last good content stands in.
    Held,
}

/// The segments file of a row of the listing matrix.
#[derive(Clone, Copy, PartialEq)]
enum SegmentsFile {
    Absent,
    /// Served before and unchanged.
    Reads,
    /// New to the flag set and not valid: it never loaded.
    Broken,
}

/// What becomes of the build of a row of the listing matrix.
#[derive(Clone, Copy, PartialEq)]
enum Build {
    Whole,
    /// The API keys are not valid: the flag set claims them and serves nothing.
    ClaimsOnly,
    /// The request limit refuses the read of a third, new flag file.
    Cut,
}

const ONCE: &[&str] = &["c0/sets/x.yaml"];
const EACH: &[&str] = &[
    "c0/sets/x.yaml / flags c0/b1.yaml",
    "c0/sets/x.yaml / flags c0/b2.yaml",
];
const EACH_AND_THE_REFUSED: &[&str] = &[
    "c0/sets/x.yaml / flags c0/b1.yaml",
    "c0/sets/x.yaml / flags c0/b2.yaml",
    "c0/sets/x.yaml / flags c0/c.yaml",
];

/// `/info` lists the files of a flag set file one by one only when the version that is there now is built from
/// something that reads: else the flag set file once (semaphore `variantOf`, `pick`).
#[rstest]
#[case::new_alone(Broken::New, SegmentsFile::Absent, Build::Whole, ONCE)]
#[case::new_alone_claimed(Broken::New, SegmentsFile::Absent, Build::ClaimsOnly, ONCE)]
#[case::new_alone_cut(Broken::New, SegmentsFile::Absent, Build::Cut, ONCE)]
#[case::new_segments_read(Broken::New, SegmentsFile::Reads, Build::Whole, ONCE)]
#[case::new_segments_read_claimed(Broken::New, SegmentsFile::Reads, Build::ClaimsOnly, ONCE)]
#[case::new_segments_read_cut(Broken::New, SegmentsFile::Reads, Build::Cut, ONCE)]
#[case::new_segments_broken(Broken::New, SegmentsFile::Broken, Build::Whole, ONCE)]
#[case::new_segments_broken_claimed(Broken::New, SegmentsFile::Broken, Build::ClaimsOnly, ONCE)]
#[case::new_segments_broken_cut(Broken::New, SegmentsFile::Broken, Build::Cut, ONCE)]
#[case::held_alone(Broken::Held, SegmentsFile::Absent, Build::Whole, ONCE)]
#[case::held_alone_claimed(Broken::Held, SegmentsFile::Absent, Build::ClaimsOnly, ONCE)]
#[case::held_alone_cut(Broken::Held, SegmentsFile::Absent, Build::Cut, ONCE)]
#[case::held_segments_read(Broken::Held, SegmentsFile::Reads, Build::Whole, EACH)]
#[case::held_segments_read_claimed(Broken::Held, SegmentsFile::Reads, Build::ClaimsOnly, ONCE)]
#[case::held_segments_read_cut(Broken::Held, SegmentsFile::Reads, Build::Cut, EACH_AND_THE_REFUSED)]
#[case::held_segments_broken(Broken::Held, SegmentsFile::Broken, Build::Whole, ONCE)]
#[case::held_segments_broken_claimed(Broken::Held, SegmentsFile::Broken, Build::ClaimsOnly, ONCE)]
#[case::held_segments_broken_cut(Broken::Held, SegmentsFile::Broken, Build::Cut, ONCE)]
#[tokio::test]
async fn broken_flag_files_are_listed_as_the_version_is_built(
    #[case] broken: Broken,
    #[case] segments: SegmentsFile,
    #[case] build: Build,
    #[case] want: &[&str],
) {
    let entry = "segments:\n  - key: seg/s.yaml\n";
    let both = ["b1.yaml", "b2.yaml"];
    let first: &[&str] = match broken {
        Broken::New => &["f.yaml"],
        Broken::Held => &both,
    };
    let mut before = set_of_files("public: true", first);
    if segments == SegmentsFile::Reads {
        before.push_str(entry);
    }
    let double = Double::new(&before, ONE);
    for file in both {
        double.put(file, ONE);
    }
    double.put("seg/s.yaml", SEGMENTS);
    let mut hand = Hand::new(&[Arc::clone(&double)]);
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "served");

    for file in both {
        double.put(file, "one: [");
    }
    let mut files = both.to_vec();
    if build == Build::Cut {
        double.put("c.yaml", ONE);
        files.push("c.yaml");
        *double
            .refused_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some("c.yaml");
    }
    let keys = if build == Build::ClaimsOnly {
        "apiKeys: ['']"
    } else {
        "public: true"
    };
    let mut after = set_of_files(keys, &files);
    if segments == SegmentsFile::Broken {
        double.put("seg/s.yaml", "segments: [");
    }
    if segments != SegmentsFile::Absent {
        after.push_str(entry);
    }
    double.put("sets/x.yaml", &after);
    hand.read(0).await;
    assert_listed(&hand, want);
}

/// A flag set file that lost a claim is listed once, also when an object key holds the text that separates a flag set
/// file from its files; the files of another flag set file whose key begins with that of the loser are listed still.
#[rstest]
#[case::the_loser_holds_the_separator("sets/team / x.yaml", None, &["c1/sets/team / x.yaml"])]
#[case::another_file_begins_with_the_loser(
    "sets/team.yaml",
    Some("sets/team.yaml / y.yaml"),
    &["c1/sets/team.yaml", "c1/sets/team.yaml / y.yaml / flags c1/b1.yaml"]
)]
#[tokio::test]
async fn a_lost_flag_set_file_takes_its_own_files_only(
    #[case] lost: &str,
    #[case] other: Option<&str>,
    #[case] want: &[&str],
) {
    let winner = Double::new(&keyed("x"), ONE);
    let loser = Double::new(SET, ONE);
    loser.files().remove("sets/x.yaml");
    loser.put("b1.yaml", "one: [");
    let set = |name: &str, key: &str| {
        let keys = format!("apiKeys: [{key}]");
        set_of_files(&keys, &["f.yaml", "b1.yaml"]).replacen('x', name, 1)
    };
    loser.put(lost, &set("z", &word_of(SERVED_KEY)));
    if let Some(other) = other {
        loser.put(other, &set("y", "k"));
    }
    let mut hand = Hand::new(&[winner, loser]);
    hand.read(0).await;
    hand.read(1).await;
    assert_listed(&hand, want);
}

struct AskedCase {
    seconds: u64,
    fail: bool,
    /// The least wait before the next pass.
    wait: u64,
}

/// The pass after a wait that a store asked for is not scheduled before its end (the backoff still applies when it is
/// longer), and a refresh is told of the wait unless the pass also failed for another reason.
#[rstest]
#[case::a_wait_longer_than_the_backoff(AskedCase { seconds: 86_400, fail: false, wait: 86_400 })]
#[case::a_wait_shorter_than_the_backoff(AskedCase { seconds: 1, fail: false, wait: 60 })]
#[case::another_failure_is_named(AskedCase { seconds: 86_400, fail: true, wait: 86_400 })]
#[tokio::test]
async fn a_wait_that_a_store_asked_for(#[case] case: AskedCase) {
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    let until = jiff::Timestamp::UNIX_EPOCH;
    *double.wait.lock().unwrap_or_else(PoisonError::into_inner) = Some(Asked {
        left: Duration::from_secs(case.seconds),
        until,
    });
    double.fail.store(case.fail, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let gate = rig.places.get(0).unwrap();
    let told = tokio::time::timeout(test_timeout(), gate.refresh_for(None))
        .await
        .unwrap();
    let want = if case.fail {
        RefreshError::Pass
    } else {
        RefreshError::Waiting { until }
    };
    assert_eq!(told, Err(want));
    let first = rig.schedule.delays()[0];
    assert!(first >= Duration::from_secs(case.wait), "{first:?}");
    // one line for the wait, however many passes meet it
    assert_eq!(
        logs.lines_with("flag source: waiting, as its store asked"),
        1
    );
}

/// A wait that ends after `startTimeout` is told as one that fails the start, and the next pass still waits for it.
#[rstest]
#[tokio::test]
async fn a_wait_past_the_start_deadline_is_told_as_one() {
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    let wait = Duration::from_hours(24);
    *double.wait.lock().unwrap_or_else(PoisonError::into_inner) = Some(Asked {
        left: wait,
        until: jiff::Timestamp::UNIX_EPOCH,
    });
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&double, &reads);
    rig.passes(1).await;
    assert!(wait_until(Duration::from_millis(1), async || rig.schedule.waits() >= 1).await);
    assert_eq!(
        (
            logs.lines_with("past the start deadline"),
            rig.schedule.delays().first().copied()
        ),
        (1, Some(wait))
    );
}

/// What `/info` lists for a place whose lane task ended and is not started again yet.
fn no_reader(source: &str) -> IncompleteSource {
    IncompleteSource {
        source: source.to_owned(),
        code: "reader-ended",
        detail: "the task that reads the source ended; it is started again".to_owned(),
    }
}

impl Rig {
    async fn live(&self, want: usize) {
        let mut live = self.count.watch_live();
        let reached = tokio::time::timeout(test_timeout(), live.wait_for(|n| *n == want))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "{want} lanes never ran at once");
    }

    async fn waited(&self, want: u64) {
        let reached = wait_until(Duration::from_millis(1), async || {
            self.schedule.waits() >= want
        });
        assert!(reached.await, "wait {want} on the schedule never began");
    }

    /// The one lane, which has ended `ends` of its passes before this, ends in its next pass.
    async fn end_the_lane(&self, double: &Double, passes: u64) {
        double.ends.store(2, Ordering::SeqCst);
        self.schedule.tick();
        self.live(0).await;
        self.passes(passes).await;
    }

    /// The restart that is pending is due.
    fn restart(&self, double: &Double) {
        double.ends.store(0, Ordering::SeqCst);
        self.schedule.tick();
    }

    fn lane_counts(&self) -> (u64, usize) {
        (self.count.started(), self.count.live())
    }

    fn missing(&self) -> Vec<IncompleteSource> {
        self.status.report().place.incomplete.clone()
    }
}

/// A lane whose task is ended, by where it reads and what the ended task carries.
struct EndedCase {
    /// The lane of the `flags` block, not of a flag set source.
    block: bool,
    drops: u8,
    set: &'static str,
    place: &'static str,
}

/// Data is never stuck: a lane task that a panic ended outside its guards is started again, and until then what it
/// served stays served and the relay stays ready (semaphore `Readiness.Ready`: once ready it stays ready, `degraded`
/// while a source is incomplete).
#[rstest]
#[case::a_flag_set_source(EndedCase { block: false, drops: 2, set: "x", place: "c0/sets/" })]
#[case::the_flags_block(EndedCase { block: true, drops: 2, set: "default", place: "$bootstrap/" })]
#[case::the_payload_of_the_ended_task_panics_when_dropped(EndedCase {
    block: false,
    drops: 3,
    set: "x",
    place: "c0/sets/",
})]
#[tokio::test]
async fn a_lane_whose_task_ends_is_started_again(#[case] case: EndedCase) {
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    let block_file = format!("{BLOCK_PLACE}f.yaml");
    double.put(&block_file, ONE);
    let (which, block, file): (&[usize], _, _) = if case.block {
        (&[], Some(block_of_one_file()), block_file.as_str())
    } else {
        (&[0], None, "f.yaml")
    };
    let rig = Rig::start_from(&[Arc::clone(&double)], which, None, block);
    rig.status.bootstrapped();
    rig.passes(1).await;
    double.ends.store(case.drops, Ordering::SeqCst);
    rig.schedule.tick();
    rig.live(0).await;
    rig.passes(2).await;
    assert_eq!(
        (
            rig.lane_counts(),
            rig.serves(case.set),
            rig.status.readiness(),
            rig.missing()
        ),
        (
            (1, 0),
            Some(1),
            Readiness::Ready("degraded"),
            vec![no_reader(case.place)]
        )
    );
    double.put(file, TWO);
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(
        (
            rig.lane_counts(),
            rig.serves(case.set),
            rig.status.readiness(),
            rig.missing()
        ),
        ((2, 1), Some(2), Readiness::Ready("serving"), Vec::new())
    );
    assert_eq!(
        (
            logs.lines_with("panicked outside a pass and ended; it is started again"),
            logs.lines_with("a flag source has no reader until it is started again")
        ),
        (1, 1)
    );
    rig.stopped().await;
}

/// The restart is queued before the lines that tell of the end: a subscriber that panics at one of them loses the
/// lines, not the reader.
#[rstest]
#[tokio::test]
async fn a_log_that_panics_at_the_end_of_a_lane_does_not_leave_the_place_unread() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.waited(1).await;
    double.ends.store(4, Ordering::SeqCst);
    rig.schedule.tick();
    rig.live(0).await;
    rig.waited(2).await;
    double.put("f.yaml", TWO);
    rig.restart(&double);
    rig.passes(2).await;
    assert_eq!((rig.lane_counts(), rig.serves("x")), ((2, 1), Some(2)));
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn the_wait_before_a_restart_doubles_up_to_the_poll_interval() {
    let double = Double::new(SET, ONE);
    double.ends.store(2, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&double)]);
    for restart in 1..=8 {
        rig.waited(restart).await;
        rig.schedule.tick();
    }
    rig.waited(9).await;
    let waits: Vec<u64> = rig
        .schedule
        .delays()
        .iter()
        .map(Duration::as_secs)
        .collect();
    assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
    assert_eq!(
        (rig.count.started(), rig.status.readiness()),
        (9, Readiness::NotReady("flag-source-unread")),
        "a place that was never read is unread, as after a failed first pass"
    );
    rig.stopped().await;
}

// `unreadable`: what the lane that works cannot read; a pass with such a file did not read everything
#[rstest]
#[case::all_is_read(&[], [1, 2, 1])]
#[case::a_flag_file_is_not_read(&["f.yaml"], [1, 2, 4])]
#[tokio::test]
async fn a_pass_that_works_starts_the_wait_before_a_restart_again(
    #[case] unreadable: &'static [&'static str],
    #[case] want: [u64; 3],
) {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.waited(1).await;
    rig.end_the_lane(&double, 2).await;
    rig.waited(2).await;
    rig.schedule.tick();
    rig.waited(3).await;
    double.put("f.yaml", TWO);
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = unreadable.to_vec();
    rig.restart(&double);
    // the first pass of the lane that works, then its wait for the next one
    rig.waited(4).await;
    rig.live(1).await;
    rig.end_the_lane(&double, 5).await;
    rig.waited(5).await;
    let waits = rig.schedule.delays();
    assert_eq!(
        [waits[1], waits[2], waits[4]].map(|wait| wait.as_secs()),
        want
    );
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn a_reload_that_removes_a_place_without_a_lane_does_not_bring_it_back() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    let rig = Rig::start_with(&[Arc::clone(&a), Arc::clone(&b)], &[0]);
    rig.passes(1).await;
    rig.end_the_lane(&a, 2).await;
    a.ends.store(0, Ordering::SeqCst);
    rig.sources.send_replace(vec![source_of(1)]);
    b.listed(1).await;
    // the pending restart takes a tick of its own and no pass is counted for it
    rig.ticks_until("the schedule goes on", || b.lists() >= 3)
        .await;
    assert_eq!(
        (rig.lane_counts(), a.lists(), rig.flags_of_x()),
        ((2, 1), 2, None)
    );
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn the_stop_does_not_wait_for_a_pending_restart() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn a_check_for_a_place_without_a_lane_ends_at_once() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let gate = rig.places.get(0).unwrap();
    let check = async || {
        tokio::time::timeout(test_timeout(), gate.refresh_for(None))
            .await
            .expect("the check ends")
    };
    double.ends.store(2, Ordering::SeqCst);
    assert_eq!(
        check().await,
        Err(RefreshError::Pass),
        "the check whose pass ends the lane"
    );
    rig.live(0).await;
    assert_eq!(
        check().await,
        Err(RefreshError::Pass),
        "a check while there is no lane"
    );
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(check().await, Ok(()), "a check once the lane is back");
    rig.stopped().await;
}

/// What the source cannot give when the lane is started again.
enum Down {
    Listing,
    File(&'static str),
    InvalidSetFile,
    /// Not down: the flag set file is gone, and its flag set goes with it.
    Removed,
}

/// The lane that is started again holds what the one before served: a source that is down by then takes nothing away.
#[rstest]
#[case::the_listing_fails(Down::Listing, Some(1))]
#[case::the_flag_file_cannot_be_read(Down::File("f.yaml"), Some(1))]
#[case::the_flag_set_file_cannot_be_read(Down::File("sets/x.yaml"), Some(1))]
#[case::the_flag_set_file_is_invalid(Down::InvalidSetFile, Some(1))]
#[case::the_flag_set_file_is_removed(Down::Removed, None)]
#[tokio::test]
async fn a_restarted_lane_keeps_what_was_served(#[case] down: Down, #[case] want: Option<usize>) {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    match down {
        Down::Listing => double.fail.store(true, Ordering::SeqCst),
        Down::File(key) => {
            // a new version of each, so the new lane has to read it
            double.put("f.yaml", TWO);
            double.put("sets/x.yaml", &format!("{SET}# changed\n"));
            *double
                .unreadable
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = vec![key];
        }
        Down::InvalidSetFile => double.put("sets/x.yaml", "name: ["),
        Down::Removed => {
            double.files().remove("sets/x.yaml");
        }
    }
    rig.restart(&double);
    rig.passes(3).await;
    let state = if want.is_some() { "degraded" } else { "empty" };
    assert_eq!(
        (rig.flags_of_x(), rig.status.readiness()),
        (want, Readiness::Ready(state))
    );
    rig.stopped().await;
}

/// Read by the second pass of the new lane, after a first one that gave no answer.
#[rstest]
#[case::the_first_pass_panics(Fault::Panic)]
#[case::the_first_pass_is_abandoned(Fault::Bound)]
#[tokio::test]
async fn a_restarted_lane_whose_first_pass_fails_keeps_what_was_served(#[case] fault: Fault) {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    match fault {
        Fault::Panic => double.panics.store(true, Ordering::SeqCst),
        Fault::Bound => double.hang.store(true, Ordering::SeqCst),
    }
    rig.restart(&double);
    double.parked().await;
    if matches!(fault, Fault::Bound) {
        rig.bound.tick();
    }
    rig.passes(3).await;
    assert_eq!(rig.missing(), Vec::new(), "there is a reader again");
    double.panics.store(false, Ordering::SeqCst);
    double.hang.store(false, Ordering::SeqCst);
    double.put("sets/x.yaml", &format!("{SET}# changed\n"));
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = vec!["sets/x.yaml"];
    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(rig.flags_of_x(), Some(1));
    rig.stopped().await;
}

/// The new lane of a place that was read knows it: a listing that fails is not of a place never read, and the next
/// lane holds what is served too.
#[rstest]
#[tokio::test]
async fn a_restarted_lane_whose_listing_fails_is_not_of_a_place_never_read() {
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    double.fail.store(true, Ordering::SeqCst);
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(
        (logs.lines_with("has never been read"), rig.flags_of_x()),
        (0, Some(1))
    );
    rig.end_the_lane(&double, 4).await;
    rig.restart(&double);
    rig.passes(5).await;
    double.fail.store(false, Ordering::SeqCst);
    double.put("sets/x.yaml", &format!("{SET}# changed\n"));
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = vec!["sets/x.yaml"];
    rig.schedule.tick();
    rig.passes(6).await;
    assert_eq!(
        (logs.lines_with("has never been read"), rig.flags_of_x()),
        (0, Some(1))
    );
    rig.stopped().await;
}

/// What the new lane holds is held only until it reads the file or the listing drops it.
#[rstest]
#[tokio::test]
async fn a_restarted_lane_holds_a_flag_set_until_it_reads_or_misses_its_file() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    double.put("sets/x.yaml", &format!("{SET}# changed\n"));
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = vec!["sets/x.yaml"];
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(rig.flags_of_x(), Some(1), "held");
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    double.put("f.yaml", TWO);
    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(rig.flags_of_x(), Some(2), "read");
    double.files().remove("sets/x.yaml");
    rig.schedule.tick();
    rig.passes(5).await;
    assert_eq!(rig.flags_of_x(), None, "removed");
    rig.stopped().await;
}

/// What the relay saves of a source that it read.
async fn saved_records() -> Vec<Arc<SetRecord>> {
    let records = watch::Sender::default();
    let cache = Saved {
        names: watch::Sender::new(Vec::new()),
        records: records.clone(),
        restores: Vec::new(),
    };
    let rig = Rig::start_cached(&[Double::new(SET, ONE)], &[0], Some(cache));
    rig.passes(1).await;
    let mut saved = records.subscribe();
    let found = tokio::time::timeout(
        test_timeout(),
        saved.wait_for(|records| !records.is_empty()),
    )
    .await
    .ok()
    .and_then(Result::ok)
    .map_or_else(Vec::new, |records| records.clone());
    assert!(!found.is_empty(), "the save");
    rig.stopped().await;
    found
}

/// A flag set restored from the cache directory, that no lane has confirmed yet, is one that the new lane holds: its
/// file is listed and cannot be read.
#[rstest]
#[tokio::test]
async fn a_restarted_lane_keeps_what_was_restored() {
    let cache = Saved {
        names: watch::Sender::new(Vec::new()),
        records: watch::Sender::default(),
        restores: saved_records().await,
    };
    let double = Double::new(SET, ONE);
    double.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_cached(&[Arc::clone(&double)], &[0], Some(cache));
    rig.passes(1).await;
    assert_eq!(rig.flags_of_x(), Some(1), "restored");
    rig.end_the_lane(&double, 2).await;
    double.fail.store(false, Ordering::SeqCst);
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = vec!["sets/x.yaml"];
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(rig.flags_of_x(), Some(1), "after the restart");
    rig.stopped().await;
}

/// The same for the `flags` block, which has no flag set file: the last good content of each of its flag files.
#[rstest]
#[case::nothing_fails(&[], 3)]
#[case::one_flag_file_cannot_be_read(&["setblock/g.yaml"], 3)]
#[tokio::test]
async fn a_restarted_block_lane_keeps_each_flag_file(
    #[case] unreadable: &'static [&'static str],
    #[case] want: usize,
) {
    let double = Double::new(SET, ONE);
    let flag = |key: &str| {
        format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{name: d, variation: a}}\n")
    };
    double.put("setblock/f.yaml", ONE);
    double.put("setblock/g.yaml", &flag("bee"));
    let rig = Rig::start_from(&[Arc::clone(&double)], &[], None, Some(block_of_one_file()));
    rig.status.bootstrapped();
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    double.put("setblock/f.yaml", &(flag("one") + &flag("wasp")));
    double.put("setblock/g.yaml", &(flag("bee") + "# changed\n"));
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = unreadable.to_vec();
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(rig.serves("default"), Some(want));
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn a_place_without_a_lane_leaves_the_others_read() {
    // flag keys of their own: two public flag sets cannot both serve one
    let flag = |key: &str| {
        format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{name: d, variation: a}}\n")
    };
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new(
            "name: y\npublic: true\nflags:\n  - key: f.yaml\n",
            &flag("bee"),
        ),
    );
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    rig.passes(2).await;
    a.ends.store(2, Ordering::SeqCst);
    b.put("f.yaml", &(flag("bee") + &flag("wasp")));
    rig.ticks_until("the other place is read", || {
        rig.serves("y") == Some(2) && rig.count.started() >= 3
    })
    .await;
    assert_eq!(rig.flags_of_x(), Some(1));
    rig.stopped().await;
}

/// `semaffore.flagsource.lanes` drops and comes back, `semaffore.flagsource.lanes.started` rises.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_metrics_tell_of_a_lane_that_ended_and_was_started_again() {
    let exporter = InMemoryMetricExporter::default();
    let settings = Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    };
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    metrics.observe_relay(&rig.registry, &rig.status, Arc::new(FixedClock::epoch()));
    let lanes = || {
        exporter.reset();
        assert!(metrics.meter_provider().force_flush().is_ok());
        [
            "semaffore.flagsource.lanes",
            "semaffore.flagsource.lanes.started",
        ]
        .map(|name| exported_count(&exporter, name))
    };
    rig.passes(1).await;
    assert_eq!(lanes(), [Some(1), Some(1)]);
    rig.end_the_lane(&double, 2).await;
    assert_eq!(lanes(), [Some(0), Some(1)]);
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(lanes(), [Some(1), Some(2)]);
    rig.stopped().await;
}

fn exported_count(exporter: &InMemoryMetricExporter, name: &str) -> Option<u64> {
    let batches = exporter.get_finished_metrics().unwrap_or_default();
    let mut metrics = batches
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics);
    let metric = metrics.find(|metric| metric.name() == name)?;
    match metric.data() {
        AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
            gauge.data_points().map(GaugeDataPoint::value).next()
        }
        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
            sum.data_points().map(SumDataPoint::value).next()
        }
        _ => None,
    }
}

/// What the lanes hold now: set files, segment providers, entry lists.
fn held_by_lanes(rig: &Rig) -> (usize, usize, usize) {
    let totals = rig.status.loader_totals();
    (
        totals.set_files_held,
        totals.segment_providers_held,
        totals.entry_lists_held,
    )
}

/// What the lanes have done: documents parsed, queries parsed, flag merges.
fn done_by_lanes(rig: &Rig) -> [usize; 3] {
    let totals = rig.status.loader_totals();
    [
        totals.documents_parsed,
        totals.queries_parsed,
        totals.flag_merges,
    ]
}

fn never_down(before: [usize; 3], after: [usize; 3]) -> bool {
    before.iter().zip(after).all(|(was, is)| is >= *was)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_loader_totals_hold_only_the_places_that_a_reload_left() {
    let a = Double::new(SET, ONE);
    // each set has its own key: only one set can be served without a key
    let keyed = |name: &str, key: &str, rest: &str| {
        format!("name: {name}\napiKeys: [{}]\n{rest}", word_of(key))
    };
    let y = keyed(
        "y",
        OTHER_KEY,
        "flags:\n  - prefix: p/\nsegments:\n  - key: s.yaml\n",
    );
    let b = Double::new(&y, ONE);
    b.put(
        "p/q.yaml",
        "q:\n  variations: {a: 1}\n  targeting:\n    - {query: 'targetingKey eq \"u\"', variation: a}\n  defaultRule: {name: d, variation: a}\n",
    );
    b.put("s.yaml", SEGMENTS);
    let c = Double::new(&keyed("z", Y_KEY, "flags:\n  - key: f.yaml\n"), ONE);
    let rig = Rig::start_with(&[a, b, c], &[0, 1]);
    rig.tick_until("both places are served and counted", || {
        rig.serves("y").is_some() && held_by_lanes(&rig) == (2, 1, 2)
    })
    .await;
    let both = done_by_lanes(&rig);
    let place = |connection: &str| SetSource {
        connection: connection.to_owned(),
        prefix: "sets/".to_owned(),
    };

    rig.sources.send_replace(vec![place("c0")]);
    rig.tick_until("the place is gone", || rig.serves("y").is_none())
        .await;
    assert_eq!(held_by_lanes(&rig), (1, 0, 1), "one place is left");
    let one = done_by_lanes(&rig);
    assert!(never_down(both, one), "{both:?} then {one:?}");

    rig.sources.send_replace(vec![place("c0"), place("c2")]);
    rig.tick_until("the new place is counted", || {
        rig.serves("z").is_some() && held_by_lanes(&rig).0 >= 2
    })
    .await;
    assert_eq!(held_by_lanes(&rig), (2, 0, 2), "two places again");
    let added = done_by_lanes(&rig);
    assert!(never_down(one, added), "{one:?} then {added:?}");
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_loader_totals_leave_out_the_lane_of_a_keyed_block_that_became_public() {
    let double = Double::new(SET, ONE);
    double.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    let mut keyed = block_of_one_file();
    keyed.api_keys.push(ApiKey::from(word_of(SERVED_KEY)));
    let rig = Rig::start_from(&[double], &[], None, Some(keyed));
    rig.tick_until("the block is counted", || held_by_lanes(&rig).2 == 1)
        .await;
    let before = done_by_lanes(&rig);
    let lanes = rig.count.started();

    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: Some(block_of_one_file()),
    });
    rig.tick_until("the new lane has parsed", || {
        rig.count.started() > lanes && done_by_lanes(&rig)[0] > before[0]
    })
    .await;
    assert_eq!(held_by_lanes(&rig), (0, 0, 1), "one lane of the block");
    let after = done_by_lanes(&rig);
    assert!(never_down(before, after), "{before:?} then {after:?}");
    rig.stopped().await;
}
