//! Every place is polled by a lane of its own (semaphore `polling.lane`): a place that hangs, fails or panics delays no
//! other place, an asked pass wakes the lane of its place only, and what the lanes serve is merged in the order of the
//! configuration, never in the order they end.
//!
//! The sources are in-memory doubles that the test holds, hangs or fails. The schedule and the bound of a pass have
//! waiters that the test ticks: no real time passes and nothing sleeps. A wait on a pass counts what the double saw.
//!
//! The doubles and the rig that drive the lanes are here, with what more than one module uses.

#![cfg(test)]

#[cfg(test)]
mod claims;
#[cfg(test)]
mod flags_block;
#[cfg(test)]
mod isolation;
#[cfg(test)]
mod late_reads;
#[cfg(test)]
mod listing;
#[cfg(test)]
mod read_ahead;
#[cfg(test)]
mod release;
#[cfg(test)]
mod reload;
#[cfg(test)]
mod reload_keys;
#[cfg(test)]
mod renames;
#[cfg(test)]
mod restore;
#[cfg(test)]
mod segments;
#[cfg(test)]
mod start;
#[cfg(test)]
mod told;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore_core::BoxFuture;
use semaffore_core::CallBound;
use semaffore_core::ConnStates;
use semaffore_core::DefaultSet;
use semaffore_core::Elapsed;
use semaffore_core::Gather;
use semaffore_core::LaneCount;
use semaffore_core::LaneOut;
use semaffore_core::Loader;
use semaffore_core::LoaderConfig;
use semaffore_core::LoaderStats;
use semaffore_core::Monotonic;
use semaffore_core::Object;
use semaffore_core::ObjectInfo;
use semaffore_core::PassTrace;
use semaffore_core::Places;
use semaffore_core::PollSettings;
use semaffore_core::Registry;
use semaffore_core::ReloadedPlaces;
use semaffore_core::Schedule;
use semaffore_core::SegmentSetup;
use semaffore_core::SetRecord;
use semaffore_core::SetSource;
use semaffore_core::SharedTracer;
use semaffore_core::SnapshotCache;
use semaffore_core::Source;
use semaffore_core::SourceError;
use semaffore_core::Spread;
use semaffore_core::Status;
use semaffore_core::Store;
use semaffore_core::Version;
use semaffore_core::Waiter;
use semaffore_core::run_lanes;
use semaffore_otel::OtelTracer;
use semaffore_otel::Settings;
use semaffore_otel::Variables;
use semaffore_testhelpers::ManualTicker;
use semaffore_testhelpers::ManualWaiter;
use semaffore_testhelpers::MemoryStore;
use semaffore_testhelpers::scaled;
use semaffore_testhelpers::wait_until;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const KEYED_SET: &str = "name: x\nflags:\n  - key: f.yaml\n";

const SET: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\n";

const ONE: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";

const TWO: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\ntwo:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";

/// The longest a test waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(60);

const SEGMENTS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";

/// API keys, in base64.
const SERVED_KEY: &str = "b2xkLWtleQ==";

const OTHER_KEY: &str = "bmV3LWtleQ==";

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
    /// More prefixes whose listing is denied.
    unlisted: Mutex<Vec<&'static str>>,
    panics: AtomicBool,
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
            .recv_timeout(scaled(GUARD));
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
            unlisted: Mutex::new(Vec::new()),
            panics: AtomicBool::new(false),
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
        let reached = tokio::time::timeout(scaled(GUARD), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    async fn steer(&self) -> Result<(), SourceError> {
        let panics = self.panics.load(Ordering::SeqCst);
        if panics {
            self.parked.send_modify(|n| *n = n.saturating_add(1));
        }
        assert!(!panics, "the store panicked");
        if self.block.load(Ordering::SeqCst) {
            self.parked.send_modify(|n| *n = n.saturating_add(1));
            // a thread that is blocked, bounded: the test lets it go
            let _ = self
                .let_go
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv_timeout(scaled(GUARD));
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
        let reached = tokio::time::timeout(scaled(GUARD), seen.wait_for(|n| *n >= 1))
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
        let reached = tokio::time::timeout(scaled(GUARD), seen.wait_for(|n| *n >= count))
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

    fn request_limit(&self) -> Option<u32> {
        let throttled = self
            .throttled
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        throttled.map(|_| 7)
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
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

    /// One lane in a start of `START`, with a poll interval of a minute: its bound of one read is 30 s, which is also
    /// half of the start. `reads` measures it, so it ends at a tick only.
    fn start_timed(double: &Arc<Double>, reads: &Arc<ManualWaiter>) -> Self {
        let reads: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(reads);
        let reads = (Some((reads, u64::MAX)), Some(START));
        Self::start_set_up(&[Arc::clone(double)], &[0], None, None, reads)
    }

    fn start_set_up(
        doubles: &[Arc<Double>],
        which: &[usize],
        cache: Option<Box<dyn SnapshotCache>>,
        default_set: Option<DefaultSet>,
        (reads, start): (Option<PerRead>, Option<Duration>),
    ) -> Self {
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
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
        let count = LaneCount::default();
        let task = tokio::spawn({
            let counted = count.clone();
            let (schedule, bound, places) = (
                Arc::<ManualWaiter>::clone(&schedule),
                Arc::<ManualWaiter>::clone(&bound),
                Arc::clone(&places),
            );
            async move {
                let (schedule, bound): (Arc<dyn Waiter>, Arc<dyn Waiter>) = (schedule, bound);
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
        let reached = tokio::time::timeout(scaled(GUARD), seen.wait_for(|n| *n >= count))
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
        let reached = tokio::time::timeout(scaled(GUARD), async {
            while !done() {
                let before = self.status.passes();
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
        let reached = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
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
        let joined = tokio::time::timeout(scaled(GUARD), self.task).await;
        assert!(
            matches!(joined, Ok(Ok(()))),
            "every lane is joined at the stop"
        );
    }
}

/// How a pass of a place goes wrong.
#[derive(Clone, Copy, Debug)]
enum Fault {
    Panic,
    Bound,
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

fn source_of(place: usize) -> SetSource {
    SetSource {
        connection: format!("c{place}"),
        prefix: "sets/".to_owned(),
    }
}

fn decoded(key: &str) -> String {
    String::from_utf8_lossy(&STANDARD.decode(key).unwrap_or_default()).into_owned()
}

/// A flag set `name` with the key `SERVED_KEY` and the one flag file `f.yaml`.
fn keyed(name: &str) -> String {
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(SERVED_KEY)
    )
}

/// A third API key, in base64.
const THIRD_KEY: &str = "dGhpcmQta2V5";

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
            let before = self.status.passes();
            self.schedule.tick();
            tokio::select! {
                () = double.parked() => break,
                () = self.passes(before.saturating_add(1)) => {}
            }
        }
    }

    /// Let the held pass of `double` end.
    async fn end_pass(&self, double: &Double) {
        let before = self.status.passes();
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

/// A flag set `name` with the key `key` (in base64) and the one flag file `file`.
fn with_key(name: &str, key: &str, file: &str) -> String {
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: {file}\n",
        decoded(key)
    )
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
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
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

/// Which part of the bootstrap file names the one flag source of a relay.
#[derive(Clone, Copy)]
enum Named {
    Block,
    SetSource,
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

/// Start the watchdog of the start bound over `status` and let the bound fall. Returns whether it ended the start.
fn start_bound_falls(status: &Arc<Status>) -> bool {
    let waiter = ManualWaiter::new();
    let (_stop, signal) = watch::channel(false);
    let mut watchdog = std::pin::pin!(semaffore::app::start_watchdog(
        Arc::clone(status),
        signal,
        GUARD,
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
    let saved_one = tokio::time::timeout(scaled(GUARD), writes.wait_for(|sets| !sets.is_empty()))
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

/// Where [`block_with_segments`] keeps its segments file.
const SEGMENTS_FILE: &str = "segs/s.yaml";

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

fn asked(double: &Double, key: &str) -> usize {
    let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
    asked.iter().filter(|name| *name == key).count()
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

/// The `flags` block that names one file of [`BLOCK_PLACE`] by its key.
fn block_of_one_key() -> DefaultSet {
    let mut block = block_of_one_file();
    for entry in &mut block.sources {
        entry.key = entry.prefix.take().map(|prefix| format!("{prefix}f.yaml"));
    }
    block
}

/// The flags of the flag set that `key` reads, as (name, flag count).
fn read_by(rig: &Rig, key: &str) -> Option<(String, usize)> {
    rig.registry
        .load()
        .resolve(&decoded(key))
        .map(|set| (set.name.clone(), set.flags.len()))
}

const START: Duration = Duration::from_secs(60);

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
