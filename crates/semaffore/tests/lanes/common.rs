use semaffore_core::{Asked, PassTrace, SharedTracer};
use semaffore_otel::{OtelTracer, Settings, Variables};
use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use semaffore_core::{
    BoxFuture, CallBound, ConnStates, DefaultSet, Elapsed, Gather, IncompleteSource, JOIN_BOUND,
    LaneCount, LaneOut, Loader, LoaderConfig, LoaderStats, Monotonic, Object, ObjectInfo, Places,
    PollSettings, Registry, ReloadedPlaces, Schedule, SegmentSetup, SetRecord, SetSource,
    SnapshotCache, Source, SourceError, Spread, Status, Store, Version, Waiter, run_lanes,
};
use semaffore_testhelpers::{
    ManualTicker, ManualWaiter, MemoryStore, panic_at_logs, test_timeout, wait_until,
};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;

pub(crate) const KEYED_SET: &str = "name: x\nflags:\n  - key: f.yaml\n";
pub(crate) const SET: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\n";
pub(crate) const ONE: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
pub(crate) const TWO: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\ntwo:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
pub(crate) const SEGMENTS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";
/// The words of API keys.
pub(crate) const SERVED_KEY: &str = "old caller";
pub(crate) const OTHER_KEY: &str = "new caller";
pub(crate) const Y_KEY: &str = "ky";

/// A flag source that the test steers.
pub(crate) struct Double {
    pub(crate) files: Mutex<BTreeMap<String, String>>,
    /// The modification time the listing reports for a file, in seconds; none for a file that is not here.
    pub(crate) dates: Mutex<BTreeMap<&'static str, u64>>,
    pub(crate) lists: watch::Sender<u64>,
    /// Listings of anything else: the requests for flag files.
    pub(crate) file_lists: std::sync::atomic::AtomicU64,
    pub(crate) hang: AtomicBool,
    pub(crate) fail: AtomicBool,
    /// A prefix that can never be listed.
    pub(crate) denied: Mutex<Option<&'static str>>,
    /// The wait that the store asked for: every listing answers it, unless `fail` is set.
    pub(crate) wait: Mutex<Option<Asked>>,
    /// More prefixes whose listing is denied.
    pub(crate) unlisted: Mutex<Vec<&'static str>>,
    pub(crate) panics: AtomicBool,
    /// Every listing raises a panic that ends the task of its lane, as the subscriber panics at the line of the pass and
    /// at the line of the lane loop, both outside what is caught: at 3 the payload of the ended task panics when dropped
    /// too, at 4 the subscriber panics at the line that tells of the end too; no panic at 0.
    pub(crate) ends: AtomicU8,
    pub(crate) gated: AtomicBool,
    pub(crate) gate: Semaphore,
    /// The listing parks its thread (a synchronous wait, not a task wait) until the test lets it go.
    pub(crate) block: AtomicBool,
    pub(crate) parked: watch::Sender<u64>,
    pub(crate) let_go: Mutex<std::sync::mpsc::Receiver<()>>,
    pub(crate) go: std::sync::mpsc::Sender<()>,
    /// The drop of a hung listing parks its thread until the test lets it go: its lane cannot be joined meanwhile.
    pub(crate) hold_drop: AtomicBool,
    pub(crate) dropping: watch::Sender<u64>,
    /// What every read of a flag file answers instead of the file.
    pub(crate) read_fails: Mutex<Option<fn() -> SourceError>>,
    /// The reads that `read_fails` failed.
    pub(crate) failed_reads: std::sync::atomic::AtomicU64,
    /// The same for the reads of the flag set files.
    pub(crate) set_fails: Mutex<Option<fn() -> SourceError>>,
    /// A file whose next read ends only when `slow_gate` gets a permit.
    pub(crate) slow_read: Mutex<Option<&'static str>>,
    pub(crate) slow_gate: Semaphore,
    /// The reads that were asked for, by key.
    pub(crate) asked: Mutex<Vec<String>>,
    /// The reads that ended, by key: on a current-thread runtime the task that read has then ended too.
    pub(crate) answered: Arc<Mutex<Vec<String>>>,
    /// A file whose next read never ends.
    pub(crate) hang_read: Mutex<Option<&'static str>>,
    /// Files that cannot be read, by name.
    pub(crate) unreadable: Mutex<Vec<&'static str>>,
    /// The key whose reads the request limit refuses.
    pub(crate) refused_read: Mutex<Option<&'static str>>,
    /// What the listing of the flag set files answers instead of the files.
    pub(crate) list_fails: Mutex<Option<fn() -> SourceError>>,
    /// The handle of the pass, for a row about spans; and whether each read saw a span.
    pub(crate) pass: std::sync::OnceLock<PassTrace>,
    pub(crate) traced: Mutex<Vec<(String, bool)>>,
    /// The named key whose description never answers (`HeadObject`), and the keys that were asked for one.
    pub(crate) hang_head: Mutex<Option<&'static str>>,
    pub(crate) headed: Mutex<Vec<String>>,
    /// How many keys were asked for a description.
    pub(crate) heads: watch::Sender<u64>,
    /// The reads that wait at `slow_prefix` now, and the most that did at once.
    pub(crate) held_reads: std::sync::atomic::AtomicU64,
    pub(crate) most_held: std::sync::atomic::AtomicU64,
    /// Every read of a key with this prefix waits for `slow_gate`.
    pub(crate) slow_prefix: Mutex<Option<&'static str>>,
    /// The listing of this prefix is refused by the request limit, of 7 a second.
    pub(crate) throttled: Mutex<Option<&'static str>>,
    /// The number of the last listing that `hang` or `gated` held.
    pub(crate) held_lists: watch::Sender<u64>,
    /// The key whose next read waits for `slow_gate` and then panics.
    pub(crate) panic_read: Mutex<Option<&'static str>>,
    /// Every `HeadObject` says nothing, as a store that answers it with an error.
    pub(crate) unseen_heads: AtomicBool,
    /// The listing of this prefix never answers.
    pub(crate) hang_list: Mutex<Option<&'static str>>,
}

/// A panic payload whose drop panics again, this many times.
pub(crate) struct Fatal(pub(crate) u8);

impl Drop for Fatal {
    fn drop(&mut self) {
        if let Some(left) = self.0.checked_sub(1) {
            std::panic::resume_unwind(Box::new(Self(left)));
        }
    }
}

/// Raises a panic that the task of the caller does not outlive: see [`Double::ends`].
pub(crate) fn end_the_task(ends: u8) -> ! {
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
pub(crate) struct Answered(pub(crate) Arc<Mutex<Vec<String>>>, pub(crate) String);

impl Drop for Answered {
    fn drop(&mut self) {
        let mut answered = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        answered.push(std::mem::take(&mut self.1));
    }
}

/// Held by a hung listing of a double with `hold_drop`.
pub(crate) struct HeldDrop<'a>(pub(crate) &'a Double);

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
    pub(crate) fn new(set: &str, flags: &str) -> Arc<Self> {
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

    pub(crate) fn files(&self) -> MutexGuard<'_, BTreeMap<String, String>> {
        self.files.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn put(&self, key: &str, text: &str) {
        self.files().insert(key.to_owned(), text.to_owned());
    }

    pub(crate) fn date(&self, key: &'static str, seconds: u64) {
        self.dates
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, seconds);
    }

    pub(crate) fn lists(&self) -> u64 {
        *self.lists.borrow()
    }

    pub(crate) async fn listed(&self, count: u64) {
        let mut seen = self.lists.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    pub(crate) async fn steer(&self) -> Result<(), SourceError> {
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

    pub(crate) async fn dropping(&self) {
        let mut seen = self.dropping.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= 1))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the hung listing was never dropped");
    }

    pub(crate) async fn parked(&self) {
        self.parked_at(1).await;
    }

    /// Waits until `count` requests have parked.
    pub(crate) async fn parked_at(&self, count: u64) {
        let mut seen = self.parked.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the listing never blocked its thread");
    }

    pub(crate) fn let_go(&self) {
        self.block.store(false, Ordering::SeqCst);
        let _ = self.go.send(());
    }

    pub(crate) fn info(key: &str, text: &str) -> ObjectInfo {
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
    pub(crate) fn refusal(&self, key: &str) -> Result<(), SourceError> {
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
pub(crate) type PerRead = (Arc<dyn Waiter>, u64);

/// A relay's poll loop over doubles, on waiters the test ticks.
pub(crate) struct Rig {
    pub(crate) registry: Arc<Registry>,
    pub(crate) status: Arc<Status>,
    pub(crate) schedule: Arc<ManualWaiter>,
    pub(crate) bound: Arc<ManualWaiter>,
    pub(crate) stop: watch::Sender<bool>,
    pub(crate) task: JoinHandle<()>,
    pub(crate) places: Arc<Places>,
    pub(crate) count: LaneCount,
    pub(crate) sources: ReloadedSources,
}

/// Ends the waits of the join of a lane at a tick, and no bound of a pass: a tick meant for a join cannot be left over
/// for a later pass, which would then be abandoned before it lists.
pub(crate) struct JoinsOnly(pub(crate) Arc<ManualWaiter>);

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
pub(crate) struct ReloadedSources(pub(crate) watch::Sender<ReloadedPlaces>);

impl ReloadedSources {
    pub(crate) fn send_replace(&self, set_sources: Vec<SetSource>) {
        self.0.send_replace(ReloadedPlaces {
            set_sources,
            default_set: None,
        });
    }
}

impl Rig {
    /// A loader for the doubles at `which`, each one a place (connection `c<index>`).
    pub(crate) fn loader(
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

    pub(crate) fn start(doubles: &[Arc<Double>]) -> Self {
        let which: Vec<usize> = (0..doubles.len()).collect();
        Self::start_with(doubles, &which)
    }

    pub(crate) fn start_with(doubles: &[Arc<Double>], which: &[usize]) -> Self {
        Self::start_cached(doubles, which, None)
    }

    pub(crate) fn start_cached(
        doubles: &[Arc<Double>],
        which: &[usize],
        cache: Option<Saved>,
    ) -> Self {
        let cache = cache.map(|cache| -> Box<dyn SnapshotCache> { Box::new(cache) });
        Self::start_from(doubles, which, cache, None)
    }

    /// With a cache directory, and the `flags` block of the bootstrap file the relay starts from.
    pub(crate) fn start_from(
        doubles: &[Arc<Double>],
        which: &[usize],
        cache: Option<Box<dyn SnapshotCache>>,
        default_set: Option<DefaultSet>,
    ) -> Self {
        Self::start_bounded(doubles, which, cache, default_set, None)
    }

    /// One lane with a time bound per read, that reads ahead up to `bytes`.
    pub(crate) fn start_within(
        doubles: &[Arc<Double>],
        reads: Arc<ManualWaiter>,
        bytes: u64,
    ) -> Self {
        Self::start_set_up(doubles, &[0], None, None, (Some((reads, bytes)), None))
    }

    /// The same with a time bound per read, which `reads` measures.
    pub(crate) fn start_bounded(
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
    pub(crate) fn start_timed(double: &Arc<Double>, reads: &Arc<ManualWaiter>) -> Self {
        let reads: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(reads);
        let reads = (Some((reads, u64::MAX)), Some(START));
        Self::start_set_up(&[Arc::clone(double)], &[0], None, None, reads)
    }

    /// The `bound` of this rig ends the joins of lanes only.
    pub(crate) fn start_bounding_joins(doubles: &[Arc<Double>]) -> Self {
        let which: Vec<usize> = (0..doubles.len()).collect();
        Self::start_waiting(doubles, &which, (None, None), (None, None), |bound| {
            Arc::new(JoinsOnly(bound))
        })
    }

    pub(crate) fn start_set_up(
        doubles: &[Arc<Double>],
        which: &[usize],
        cache: Option<Box<dyn SnapshotCache>>,
        default_set: Option<DefaultSet>,
        options: (Option<PerRead>, Option<Duration>),
    ) -> Self {
        Self::start_waiting(doubles, which, (cache, default_set), options, |bound| bound)
    }

    /// `as_bound` makes the waiter of the bound from the one that the rig ticks.
    pub(crate) fn start_waiting(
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

    pub(crate) async fn passes(&self, count: u64) {
        let mut seen = self.status.subscribe();
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    pub(crate) fn flags_of_x(&self) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == "x")
            .map(|set| set.flags.len())
    }

    pub(crate) fn serves(&self, name: &str) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == name)
            .map(|set| set.flags.len())
    }

    pub(crate) fn segmented(&self, name: &str) -> bool {
        self.registry
            .load()
            .sets()
            .any(|set| set.name == name && set.segments.as_ref().is_some_and(|h| h.0.defines("s")))
    }

    /// Tick the schedule until `done` holds: a tick releases one lane, whichever waits first.
    pub(crate) async fn tick_until(&self, what: &str, done: impl Fn() -> bool + Send + Sync) {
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
    pub(crate) async fn ticks_until(&self, what: &str, done: impl Fn() -> bool + Send + Sync) {
        let reached = wait_until(Duration::from_millis(1), async || {
            self.schedule.tick();
            done()
        })
        .await;
        assert!(reached, "{what}");
    }

    /// Another spelling of the prefix: a new place that covers the flag set files of the first one.
    pub(crate) fn respell(&self) {
        self.sources.send_replace(vec![SetSource {
            connection: "c0".to_owned(),
            prefix: "sets".to_owned(),
        }]);
    }

    pub(crate) async fn stopped(self) {
        self.stop.send_replace(true);
        let joined = tokio::time::timeout(test_timeout(), self.task).await;
        assert!(
            matches!(joined, Ok(Ok(()))),
            "every lane is joined at the stop"
        );
    }
}

/// How a pass of a place goes wrong.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Fault {
    Panic,
    Bound,
}

/// A cache directory in memory: the names of the last save.
pub(crate) struct Saved {
    pub(crate) names: watch::Sender<Vec<String>>,
    /// The last save whole.
    pub(crate) records: watch::Sender<Vec<Arc<SetRecord>>>,
    /// What the restore gives.
    pub(crate) restores: Vec<Arc<SetRecord>>,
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

pub(crate) fn three(set: &str) -> Arc<Double> {
    let file = format!("name: {set}\npublic: true\nflags:\n  - key: {set}.yaml\n");
    let double = Double::new(&file, ONE);
    double.put(
        &format!("{set}.yaml"),
        &ONE.replace("one:", &format!("{set}:")),
    );
    double
}

pub(crate) fn source_of(place: usize) -> SetSource {
    SetSource {
        connection: format!("c{place}"),
        prefix: "sets/".to_owned(),
    }
}

/// A flag set `name` with the key `SERVED_KEY` and the one flag file `f.yaml`.
pub(crate) fn keyed(name: &str) -> String {
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(SERVED_KEY)
    )
}

/// The words of a third API key.
pub(crate) const THIRD_KEY: &str = "third caller";

/// A flag set `name` with the key `key` (its words) and the one flag file `file`.
pub(crate) fn with_key(name: &str, key: &str, file: &str) -> String {
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: {file}\n",
        word_of(key)
    )
}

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

/// The lanes of a relay driven by hand, so that the test says when a pass is merged and when a lane keeps what the merge
/// serves. Place 0 is the earlier one. The segment connection `mem` is a store that records what it is told.
pub(crate) struct Hand {
    pub(crate) gather: Arc<Gather>,
    pub(crate) lanes: Vec<Loader>,
    pub(crate) store: Arc<MemoryStore>,
    pub(crate) registry: Arc<Registry>,
    pub(crate) status: Arc<Status>,
}

impl Hand {
    pub(crate) fn new(doubles: &[Arc<Double>]) -> Self {
        Self::bounded(doubles, None)
    }

    /// The same with a time bound per read, which `reads` measures.
    pub(crate) fn bounded(doubles: &[Arc<Double>], reads: Option<Arc<ManualWaiter>>) -> Self {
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
    pub(crate) async fn pass(&mut self, place: usize) -> Option<LaneOut> {
        let lane = self.lanes.get_mut(place)?;
        lane.marked_pass(&AtomicBool::new(false)).await;
        lane.take_out()
    }

    /// A pass of the lane of `place` that is abandoned while it reads a file of `double`, as at the pass bound: the
    /// future is dropped and no answer is made.
    pub(crate) async fn abandoned_pass(
        &mut self,
        place: usize,
        double: &Double,
        hang: &'static str,
    ) {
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

    pub(crate) fn merge(&self, place: usize, out: Option<LaneOut>) {
        let key = self.lanes.get(place).and_then(Loader::lane_key);
        if let (Some(key), Some(out)) = (key, out) {
            self.gather.publish(key, out);
        }
    }

    pub(crate) fn keep(&mut self, place: usize) {
        if let Some(lane) = self.lanes.get_mut(place) {
            lane.keep(&self.gather);
        }
    }

    pub(crate) fn stats(&self, place: usize) -> LoaderStats {
        self.lanes.get(place).map_or_default(Loader::stats)
    }

    /// A whole pass of the lane of `place`: made, merged and kept.
    pub(crate) async fn read(&mut self, place: usize) {
        let out = self.pass(place).await;
        self.merge(place, out);
        self.keep(place);
    }

    pub(crate) fn serves(&self, name: &str) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == name)
            .map(|set| set.flags.len())
    }

    /// The keys of the commands the store was told, in order.
    pub(crate) fn told(&self) -> Vec<String> {
        let plans = self.store.declared_plans();
        let sets = plans.iter().flat_map(|plan| &plan.sets);
        sets.map(|(key, _)| key.clone()).collect()
    }

    /// The flag and segments files that `/info` lists, once `x` and its place's files are gone.
    pub(crate) fn listed(&self) -> Vec<String> {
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

    pub(crate) fn date(&self) -> Option<i64> {
        let snapshot = self.registry.load();
        snapshot.modified().get("z").map(|at| at.as_second())
    }
}

/// The `flags` block that lists [`BLOCK_PLACE`] of the first double.
pub(crate) fn block_of_one_file() -> DefaultSet {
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
pub(crate) fn start_bound_falls(status: &Arc<Status>) -> bool {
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
pub(crate) enum AtBound {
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
pub(crate) fn rig_at_bound(at_bound: AtBound) -> (Rig, Option<Arc<Double>>, u64) {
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

/// [`restored_block`] for the block that `block` defines; every place of it that the double does not hold is empty.
pub(crate) async fn restored_block_of(block: fn() -> DefaultSet) -> (Arc<Double>, Saved) {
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

/// What `/info` says of the flag sources: `restoredUnconfirmed`, the reasons of the `invalid` entries, `invalidCount`
/// and `flagSets`.
pub(crate) fn info_of_the_sources(rig: &Rig) -> serde_json::Value {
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

/// Let the lane of `double` read it and merge what it read: the lane is past that once it starts the read after.
pub(crate) async fn read_again(rig: &Rig, double: &Double) {
    let next = double.lists().saturating_add(1);
    listed_by_ticks(rig, double, next).await;
    listed_by_ticks(rig, double, next.saturating_add(1)).await;
}

/// The `slowReads` and the reasons of `invalid` of `/info`.
pub(crate) fn slow_of_info(rig: &Rig) -> serde_json::Value {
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

/// The `slowObjects` of `/info`, `null` while no object is remembered as slow.
pub(crate) fn slow_objects_of_info(rig: &Rig) -> serde_json::Value {
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap_or_default();
    let count = info.pointer("/flagSources/slowObjects");
    count.cloned().unwrap_or_default()
}

pub(crate) fn asked(double: &Double, key: &str) -> usize {
    let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
    asked.iter().filter(|name| *name == key).count()
}

/// A flag set file of the set `name`, public or with an API key, that names `key` as a flag or a segments file.
pub(crate) fn naming(name: &str, public: bool, block: &str, key: &str) -> String {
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

pub(crate) fn tracer() -> SharedTracer {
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

/// The flags of the flag set that `key` reads, as (name, flag count).
pub(crate) fn read_by(rig: &Rig, key: &str) -> Option<(String, usize)> {
    rig.registry
        .load()
        .resolve(&word_of(key))
        .map(|set| (set.name.clone(), set.flags.len()))
}

/// Runs every task that can run, on a current-thread runtime: what is not asked for afterwards is not started.
pub(crate) async fn run_until_idle() {
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
}

pub(crate) const START: Duration = Duration::from_secs(40);

/// How many reads of keys with `prefix` have ended.
pub(crate) fn answered_under(double: &Double, prefix: &str) -> usize {
    let answered = double
        .answered
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    answered
        .iter()
        .filter(|key| key.starts_with(prefix))
        .count()
}

/// What `/info` lists for a place whose lane task ended and is not started again yet.
pub(crate) fn no_reader(source: &str) -> IncompleteSource {
    IncompleteSource {
        source: source.to_owned(),
        code: "reader-ended",
        detail: "the task that reads the source ended; it is started again".to_owned(),
    }
}

impl Rig {
    pub(crate) async fn live(&self, want: usize) {
        let mut live = self.count.watch_live();
        let reached = tokio::time::timeout(test_timeout(), live.wait_for(|n| *n == want))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "{want} lanes never ran at once");
    }

    pub(crate) async fn waited(&self, want: u64) {
        let reached = wait_until(Duration::from_millis(1), async || {
            self.schedule.waits() >= want
        });
        assert!(reached.await, "wait {want} on the schedule never began");
    }

    /// The one lane, which has ended `ends` of its passes before this, ends in its next pass.
    pub(crate) async fn end_the_lane(&self, double: &Double, passes: u64) {
        double.ends.store(2, Ordering::SeqCst);
        self.schedule.tick();
        self.live(0).await;
        self.passes(passes).await;
    }

    /// The restart that is pending is due.
    pub(crate) fn restart(&self, double: &Double) {
        double.ends.store(0, Ordering::SeqCst);
        self.schedule.tick();
    }

    pub(crate) fn lane_counts(&self) -> (u64, usize) {
        (self.count.started(), self.count.live())
    }

    pub(crate) fn missing(&self) -> Vec<IncompleteSource> {
        self.status.report().place.incomplete.clone()
    }
}

/// Which part of the bootstrap file names the one flag source of a relay.
#[derive(Clone, Copy)]
pub(crate) enum Named {
    Block,
    SetSource,
}

/// Where the block of these tests keeps its one flag file: a double steers the listing of a prefix that starts `set`, so
/// the block's listing fails or waits as that of a flag set source does.
pub(crate) const BLOCK_PLACE: &str = "setblock/";

/// A restore that ends when the test says so.
pub(crate) struct Late {
    pub(crate) cache: Saved,
    pub(crate) asked: Arc<Semaphore>,
    pub(crate) ready: Arc<Semaphore>,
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

pub(crate) const BY_PREFIX: &str = "name: x\npublic: true\nflags:\n  - prefix: p/\n";

/// A cache directory in memory that gives back what was saved last.
#[derive(Clone, Default)]
pub(crate) struct Kept(pub(crate) Arc<Mutex<Vec<Arc<SetRecord>>>>);

/// Where [`block_with_segments`] keeps its segments file.
pub(crate) const SEGMENTS_FILE: &str = "segs/s.yaml";

/// Tick until `double` was listed `count` times: a tick releases the wait of whichever lane took it, so it is given
/// again until then. Not waited for by a count of passes: a pass that fails again after one that failed is not counted,
/// and a tick of the bound that was left over fails a pass.
pub(crate) async fn listed_by_ticks(rig: &Rig, double: &Double, count: u64) {
    rig.ticks_until("the count was not reached", || double.lists() >= count)
        .await;
}
