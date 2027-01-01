//! A start that meets a fault of the store: a first read that fails, and a flag set file whose read hangs. On the
//! paused clock, with the loader as the relay builds it.

use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use rstest::rstest;
use semaffore::app::{RunError, start_watchdog};
use semaffore_config::Entry;
use semaffore_core::{
    BoxFuture, CallBound, ConnStates, DefaultSet, Elapsed, Limit, Limited, Monotonic, Normalize,
    Object, ObjectInfo, Readiness, Registry, SegmentSetup, SetRecord, SetSource, SnapshotCache,
    Source, SourceError, Spread, Status, TimerWaiter, Version, Waiter,
};
use semaffore_loader::{Loader, LoaderConfig, PollSettings, Schedule, run_lanes};
use semaffore_testhelpers::word_of;
use semaffore_testhelpers::{ManualTicker, capture_logs};
use tokio::task::JoinHandle;
use tokio::time::Instant;

const START: Duration = Duration::from_secs(60);

/// The words that start every API key.
const KEY_PREFIX: &str = "caller of set ";

#[derive(Default)]
struct Store {
    files: Mutex<BTreeMap<String, String>>,
    /// Requests fail before this instant.
    down_until: Mutex<Option<Instant>>,
    /// Keys whose read never ends.
    hung: Mutex<BTreeSet<String>>,
    /// Keys that cannot be listed or read.
    broken: Mutex<BTreeSet<String>>,
    /// Keys whose next read, and that one only, the request limit refuses.
    limited: Mutex<BTreeSet<String>>,
    /// Keys whose read is denied.
    denied: Mutex<BTreeSet<String>>,
    /// Keys whose `HeadObject` never ends.
    hung_heads: Mutex<BTreeSet<String>>,
    /// Keys whose read takes this long.
    slow: Mutex<BTreeMap<String, Duration>>,
    /// Keys whose next read, and that one only, takes this long.
    slow_once: Mutex<BTreeMap<String, Duration>>,
    /// The listings of the flag set files, with their instants.
    lists: Mutex<Vec<Instant>>,
    /// The listings of the flag file `f/000.yaml`, with their instants: a `flags` block that names it asks for it
    /// once a pass.
    named: Mutex<Vec<Instant>>,
}

fn info(key: &str, text: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new(format!("{:x}", text.len())),
        size: u64::try_from(text.len()).ok(),
        modified: None,
    }
}

impl Store {
    /// `count` flag sets `s000`…, each with a flag file of its own that holds one flag.
    fn with_sets(count: usize) -> Arc<Self> {
        let prefix = word_of(KEY_PREFIX);
        let files = (0..count).flat_map(|at| {
            [
                (
                    format!("sets/s{at:03}.yaml"),
                    format!(
                        "name: s{at:03}\napiKeys: [{prefix}{at:03}]\nflags:\n  - key: f/{at:03}.yaml\n"
                    ),
                ),
                (
                    format!("f/{at:03}.yaml"),
                    "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n".to_owned(),
                ),
            ]
        });
        let store = Self {
            files: Mutex::new(files.collect()),
            ..Self::default()
        };
        Arc::new(store)
    }

    fn hang(&self, key: &str) {
        self.hung.lock().insert(key.to_owned());
    }

    fn down_for(&self, time: Duration) {
        *self.down_until.lock() = Instant::now().checked_add(time);
    }

    fn up(&self) -> Result<(), SourceError> {
        let down = self
            .down_until
            .lock()
            .is_some_and(|until| Instant::now() < until);
        if down {
            return Err(SourceError::failed("down"));
        }
        Ok(())
    }

    fn listed(&self) -> Vec<Instant> {
        self.lists.lock().clone()
    }
}

impl Source for Store {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            if prefix == "f/000.yaml" {
                self.named.lock().push(Instant::now());
            }
            if prefix == "sets/" {
                self.lists.lock().push(Instant::now());
            }
            self.up()?;
            if self.broken.lock().contains(prefix) {
                return Err(SourceError::failed("broken"));
            }
            Ok(self
                .files
                .lock()
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, text)| info(key, text))
                .collect())
        })
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            let hung = self.hung_heads.lock().contains(key);
            if hung {
                std::future::pending::<()>().await;
            }
            let found = self.list(key).await.map(|mut found| {
                found.retain(|object| object.key == key);
                found
            });
            (found, false)
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let limited = self.limited.lock().remove(key);
            if limited {
                return Err(SourceError::Throttled);
            }
            let hung = self.hung.lock().contains(key);
            if hung {
                std::future::pending::<()>().await;
            }
            let once = self.slow_once.lock().remove(key);
            let delay = once.or_else(|| self.slow.lock().get(key).copied());
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            self.up()?;
            if self.broken.lock().contains(key) {
                return Err(SourceError::failed("broken"));
            }
            if self.denied.lock().contains(key) {
                return Err(SourceError::Denied);
            }
            let text = self
                .files
                .lock()
                .get(key)
                .cloned()
                .ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: info(key, &text).version,
                body: text.into_bytes(),
                modified: None,
            })
        })
    }
}

/// The saved flag sets of a cache directory.
#[derive(Clone, Default)]
struct Saved(Arc<Mutex<Vec<Arc<SetRecord>>>>, Duration);

impl SnapshotCache for Saved {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async move {
            TimerWaiter.wait(self.1).await;
            self.0.lock().clone()
        })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            *self.0.lock() = sets.to_vec();
            true
        })
    }
}

/// A relay's poll loop and start watchdog over one store, on the clock of the runtime.
struct Relay {
    registry: Arc<Registry>,
    status: Arc<Status>,
    began: Instant,
    watchdog: JoinHandle<Result<(), RunError>>,
    _stop: CancellationToken,
    _signal: CancellationToken,
}

impl Relay {
    fn start(source: Arc<dyn Source>, timeout: Duration) -> Self {
        let places = vec![SetSource {
            connection: "s3".to_owned(),
            prefix: "sets/".to_owned(),
        }];
        Self::start_from(source, timeout, places, None)
    }

    fn start_from(
        source: Arc<dyn Source>,
        timeout: Duration,
        set_sources: Vec<SetSource>,
        default_set: Option<DefaultSet>,
    ) -> Self {
        Self::start_cached(source, timeout, (set_sources, default_set), None)
    }

    fn start_cached(
        source: Arc<dyn Source>,
        timeout: Duration,
        places: (Vec<SetSource>, Option<DefaultSet>),
        cache: Option<Saved>,
    ) -> Self {
        // the byte budget of semaphore, the default of the loader
        let limits = (cache, 1 << 30, PollSettings::default());
        Self::start_with(source, timeout, places, limits)
    }

    fn start_with(
        source: Arc<dyn Source>,
        timeout: Duration,
        (set_sources, default_set): (Vec<SetSource>, Option<DefaultSet>),
        (cache, ahead_bytes, settings): (Option<Saved>, u64, PollSettings),
    ) -> Self {
        let limits = (cache, ahead_bytes, settings, None);
        Self::start_clocked(source, timeout, (set_sources, default_set), limits)
    }

    /// `used`: what the clock of the start already reads when the lanes are run.
    fn start_clocked(
        source: Arc<dyn Source>,
        timeout: Duration,
        (set_sources, default_set): (Vec<SetSource>, Option<DefaultSet>),
        (cache, ahead_bytes, settings, used): (Option<Saved>, u64, PollSettings, Option<Duration>),
    ) -> Self {
        let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
        let cfg = LoaderConfig {
            unusable: BTreeMap::new(),
            set_sources,
            default_set,
        };
        let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
        let mut loader = Loader::new(
            cfg,
            BTreeMap::from([("s3".to_owned(), source)]),
            Arc::clone(&registry),
            Arc::clone(&status),
        )
        .with_read_bound(Arc::clone(&waiter), settings.interval)
        .with_read_ahead_bytes(ahead_bytes)
        .with_start_timeout(timeout)
        .with_segments(SegmentSetup {
            states: ConnStates::default(),
            call: CallBound::default(),
            stores: BTreeMap::new(),
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: Normalize::None,
        });
        if let Some(cache) = cache {
            loader = loader.with_cache(Box::new(cache));
        }
        if let Some(used) = used {
            loader = loader.with_start_clock(Arc::new(Used(Monotonic::start(), used)));
        }
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let signal = CancellationToken::new();
        let signalled = signal.clone();
        let began = Instant::now();
        let watched = Arc::clone(&status);
        let watchdog =
            tokio::spawn(
                async move { start_watchdog(watched, signalled, timeout, &TimerWaiter).await },
            );
        let schedule = Schedule {
            settings,
            waits: (Arc::clone(&waiter), waiter),
            spread: Spread::new(7),
        };
        tokio::spawn(run_lanes(loader, schedule, stopped, None, None));
        Self {
            registry,
            status,
            began,
            watchdog,
            _stop: stop,
            _signal: signal,
        }
    }

    /// How long after the start every source was read; `None` when the start failed first.
    async fn read_after(&mut self) -> Option<Duration> {
        let mut passes = self.status.subscribe();
        loop {
            if self.status.flag_sources_read() {
                return Some(self.began.elapsed());
            }
            tokio::select! {
                _ = passes.changed() => {}
                _ = &mut self.watchdog => return None,
            }
        }
    }

    /// The flag sets that serve a flag.
    fn served(&self) -> usize {
        self.registry
            .load()
            .sets()
            .filter(|set| set.flags.len() == 1)
            .count()
    }

    /// The number of flags of each flag set that serves any, in order.
    fn flags(&self) -> Vec<usize> {
        let registry = self.registry.load();
        let mut flags: Vec<usize> = registry
            .sets()
            .map(|set| set.flags.len())
            .filter(|flags| *flags > 0)
            .collect();
        flags.sort_unstable();
        flags
    }

    /// Whether a served flag set holds `flag` turned off.
    fn off(&self, flag: &str) -> bool {
        let registry = self.registry.load();
        registry
            .sets()
            .any(|set| set.flags.get(flag).is_some_and(|f| f.disable == Some(true)))
    }

    fn ready(&self) -> bool {
        matches!(self.status.readiness(), Readiness::Ready(_))
    }
}

/// `down`: how long the store is down; `attempts`: the most listings until it is read.
#[rstest]
#[case::down_1_s(Duration::from_secs(1), 3)]
#[case::down_5_s(Duration::from_secs(5), 5)]
#[case::down_20_s(Duration::from_secs(20), 7)]
#[case::down_45_s(Duration::from_secs(45), 11)]
#[tokio::test(start_paused = true)]
async fn a_first_read_that_fails_is_tried_again_before_the_start_ends(
    #[case] down: Duration,
    #[case] attempts: usize,
) {
    let store = Store::with_sets(1);
    store.down_for(down);
    let mut relay = Relay::start(Arc::<Store>::clone(&store), START);
    let read = relay.read_after().await;
    assert!(read.is_some_and(|after| after < START), "{read:?}");
    assert_eq!(relay.served(), 1);
    assert!(
        store.listed().len() <= attempts,
        "{} attempts",
        store.listed().len()
    );
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_failed_first_read_of_the_flags_block_is_tried_again_too() {
    let store = Store::with_sets(1);
    store.down_for(Duration::from_secs(5));
    let block = DefaultSet {
        sources: vec![Entry {
            connection: Some("s3".to_owned()),
            key: Some("f/000.yaml".to_owned()),
            prefix: None,
        }],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    };
    let source = Arc::<Store>::clone(&store);
    let relay = Relay::start_from(source, START, Vec::new(), Some(block));
    // the block fails no start, so what counts is that its flags come before the start would end
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!((relay.served(), relay.ready()), (1, true));
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_flags_block_restored_from_the_cache_is_not_tried_again_soon() {
    let store = Store::with_sets(1);
    let cache = Saved::default();
    let block = || DefaultSet {
        sources: vec![Entry {
            connection: Some("s3".to_owned()),
            key: Some("f/000.yaml".to_owned()),
            prefix: None,
        }],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    };
    let places = || (Vec::new(), Some(block()));
    let source = Arc::<Store>::clone(&store);
    let first = Relay::start_cached(source, START, places(), Some(cache.clone()));
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(!cache.0.lock().is_empty(), "nothing was saved");
    drop(first);
    store.down_for(Duration::from_hours(1));
    store.named.lock().clear();
    let source = Arc::<Store>::clone(&store);
    let relay = Relay::start_cached(source, START, places(), Some(cache));
    tokio::time::sleep(Duration::from_secs(45)).await;
    assert_eq!((relay.served(), store.named.lock().len()), (1, 1));
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_source_that_never_returns_ends_the_start_at_its_deadline() {
    let store = Store::with_sets(1);
    store.down_for(Duration::from_hours(1));
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    let began = relay.began;
    let ended = relay.watchdog.await;
    assert!(
        matches!(ended, Ok(Err(RunError::StartTimeout))),
        "{ended:?}"
    );
    assert_eq!(began.elapsed(), START);
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn after_the_first_read_a_failed_pass_waits_as_before() {
    let store = Store::with_sets(1);
    let mut relay = Relay::start(Arc::<Store>::clone(&store), START);
    assert!(relay.read_after().await.is_some());
    store.down_for(Duration::from_hours(1));
    tokio::time::sleep(Duration::from_secs(600)).await;
    let listed = store.listed();
    // the first read, a failed pass and the pass after it: without them there is no gap to judge
    assert!(listed.len() >= 3, "{} listings", listed.len());
    let gaps: Vec<u64> = listed
        .windows(2)
        .filter_map(|pair| match pair {
            [first, second] => Some(second.duration_since(*first).as_secs()),
            _ => None,
        })
        .collect();
    // the interval of 60 s, then at least half of twice it
    assert!(gaps.iter().all(|gap| *gap >= 54), "{gaps:?}");
}

/// The retries of the start do not count towards the backoff: the first wait after it is the one of one failed pass.
#[rstest]
#[tokio::test(start_paused = true)]
async fn after_a_start_with_a_store_down_the_next_pass_waits_as_after_one_failure() {
    let store = Store::with_sets(1);
    store.down_for(Duration::from_secs(75));
    let block = DefaultSet {
        sources: vec![entry("f/000.yaml")],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    };
    let source = Arc::<Store>::clone(&store);
    let relay = Relay::start_from(source, START, Vec::new(), Some(block));
    tokio::time::sleep(Duration::from_secs(70)).await;
    assert_eq!((relay.ready(), relay.served()), (true, 0));
    tokio::time::sleep(Duration::from_secs(400)).await;
    let asked = store.named.lock().clone();
    // a retry is at most half of the start apart: the first longer gap is the wait of the schedule
    let wait = asked
        .windows(2)
        .filter_map(|pair| match pair {
            [first, second] => Some(second.duration_since(*first)),
            _ => None,
        })
        .find(|gap| *gap > Duration::from_secs(30));
    assert!(
        wait.is_some_and(|wait| {
            (Duration::from_secs(60)..=Duration::from_secs(120)).contains(&wait)
        }),
        "{wait:?}"
    );
    assert_eq!(relay.served(), 1);
}

/// With `jitter: 0` the retries of the start are exact too (semaphore `startWait`): 1 s doubling, up to 30 s
/// and at most half of what is left of `startTimeout`, never under one second. What is left is counted from when the
/// lanes are run, before the restore of the cache directory, so a long restore comes out of it; a clock of the start
/// that is handed over counts in its place. `restore`: how long the restore of a cache directory takes, `None` without
/// one. `run`: how long the retries are watched. `want`: the gaps between the listings, in milliseconds.
#[rstest]
#[case::the_whole_start_is_left(
    None,
    None,
    Duration::from_secs(55),
    &[1000, 2000, 4000, 8000, 16_000, 14_500, 7250]
)]
#[case::the_clock_of_the_start_is_ahead(
    Some(Duration::from_secs(40)),
    Some(Duration::ZERO),
    Duration::from_secs(65),
    &[1000, 2000, 4000, 6500, 3250, 1625, 1000, 1000]
)]
#[case::the_restore_takes_long(
    None,
    Some(Duration::from_secs(40)),
    Duration::from_secs(65),
    &[1000, 2000, 4000, 6500, 3250, 1625, 1000, 1000]
)]
#[tokio::test(start_paused = true)]
async fn the_retries_of_the_start_are_exact(
    #[case] used: Option<Duration>,
    #[case] restore: Option<Duration>,
    #[case] run: Duration,
    #[case] want: &[u128],
) {
    let store = Store::with_sets(1);
    store.down_for(Duration::from_secs(75));
    let places = vec![SetSource {
        connection: "s3".to_owned(),
        prefix: "sets/".to_owned(),
    }];
    let settings = PollSettings {
        jitter: 0.0,
        ..PollSettings::default()
    };
    let cache = restore.map(|restore| Saved(Arc::default(), restore));
    let source = Arc::<Store>::clone(&store);
    let limits = (cache, 1 << 30, settings, used);
    let _relay = Relay::start_clocked(source, START, (places, None), limits);
    tokio::time::sleep(run).await;
    let gaps: Vec<u128> = store
        .listed()
        .windows(2)
        .filter_map(|pair| match pair {
            [first, second] => Some(second.duration_since(*first).as_millis()),
            _ => None,
        })
        .collect();
    // the timer counts whole milliseconds, so half of what is left may be off by one or two
    assert_eq!(gaps.len(), want.len(), "{gaps:?}");
    assert!(
        gaps.iter()
            .zip(want)
            .all(|(gap, want)| gap.abs_diff(*want) <= 5),
        "{gaps:?}"
    );
}

fn entry(key: &str) -> Entry {
    Entry {
        connection: Some("s3".to_owned()),
        key: Some(key.to_owned()),
        prefix: None,
    }
}

/// A clock of the request limit that stands still: its one token is never given back.
struct Frozen;

impl Elapsed for Frozen {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

/// A clock of the start that had already counted some time when it was handed over.
struct Used(Monotonic, Duration);

impl Elapsed for Used {
    fn elapsed(&self) -> Duration {
        self.1.saturating_add(self.0.elapsed())
    }
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn the_request_limit_holds_while_the_start_tries_again() {
    let store = Store::with_sets(1);
    let limit = Arc::new(Limit::new(1, Arc::new(Frozen)));
    let source = Limited::behind(StoreRef(Arc::clone(&store)), Arc::clone(&limit));
    let mut relay = Relay::start(Arc::new(source), START);
    assert_eq!(relay.read_after().await, None);
    // the one request of the limit is the first listing: no retry reaches the store
    assert_eq!(store.listed().len(), 1);
    assert!(limit.refused() >= 7, "{} refused", limit.refused());
}

struct StoreRef(Arc<Store>);

impl Source for StoreRef {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        self.0.list(prefix)
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        self.0.head(key)
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        self.0.read(key)
    }
}

/// `ready`: the seconds the relay may be ready in: a flag set file is left at half of the start, a flag file or
/// segments file at a quarter.
#[rstest]
#[case::the_first_flag_set_file(100, "sets/s000.yaml", START, (30, 31))]
#[case::the_last_flag_set_file(100, "sets/s099.yaml", START, (30, 31))]
#[case::the_second_of_two_flag_set_files(2, "sets/s001.yaml", START, (30, 31))]
#[case::a_flag_set_file_in_the_middle_a_short_start(100, "sets/s050.yaml", Duration::from_secs(10), (5, 6))]
#[case::one_slow_flag_set_file_of_400_flag_sets(400, "sets/s007.yaml", START, (30, 31))]
#[case::a_flag_file(100, "f/000.yaml", START, (15, 16))]
#[case::a_flag_file_that_is_not_the_first(100, "f/099.yaml", START, (15, 16))]
#[case::a_segments_file(100, "seg/000.yaml", START, (15, 16))]
#[tokio::test(start_paused = true)]
async fn one_file_that_hangs_leaves_the_other_flag_sets_served(
    #[case] sets: usize,
    #[case] hung: &str,
    #[case] timeout: Duration,
    #[case] ready: (u64, u64),
) {
    let store = Store::with_sets(sets);
    if hung.starts_with("seg/") {
        let doc =
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [u]}\n";
        let mut files = store.files.lock();
        files.insert(hung.to_owned(), doc.to_owned());
        if let Some(set) = files.get_mut("sets/s000.yaml") {
            *set = format!("{set}segments:\n  - key: {hung}\n");
        }
    }
    store.hang(hung);
    let mut relay = Relay::start(Arc::<Store>::clone(&store), timeout);
    let read = relay.read_after().await;
    // the watchdog ends the first pull of the passes that wait to the deadline
    tokio::time::sleep_until(
        relay
            .began
            .checked_add(timeout.saturating_add(Duration::from_secs(1)))
            .unwrap_or_else(Instant::now),
    )
    .await;
    assert_eq!(
        (relay.served(), relay.ready()),
        (sets.saturating_sub(1), true),
        "read after {read:?}"
    );
    assert!(
        read.is_some_and(|after| {
            let (from, to) = ready;
            (Duration::from_secs(from)..=Duration::from_secs(to)).contains(&after)
        }),
        "{read:?}"
    );
}

/// A named key whose `HeadObject` hangs during the start is read after a quarter of `startTimeout`, as any other.
#[rstest]
#[case::the_read_answers(false, 100)]
#[case::nor_the_read(true, 99)]
#[tokio::test(start_paused = true)]
async fn a_head_object_that_hangs_leaves_the_flag_sets_served(
    #[case] read_hangs_too: bool,
    #[case] served: usize,
) {
    let store = Store::with_sets(100);
    store.hung_heads.lock().insert("f/000.yaml".to_owned());
    if read_hangs_too {
        store.hang("f/000.yaml");
    }
    let mut relay = Relay::start(Arc::<Store>::clone(&store), START);
    let read = relay.read_after().await;
    assert!(
        read.is_some_and(|after| after <= Duration::from_secs(31)),
        "{read:?}"
    );
    assert_eq!((relay.served(), relay.ready()), (served, true));
}

/// A flag set and what of it is served over time, with one file of it slow.
struct Whole {
    slow: &'static str,
    takes: u64,
    block: bool,
    // false: nothing is read ahead, so the second file is asked for by the pass itself; a flag set file that names
    // it is the last one, as such a read holds back every one after it
    ahead: bool,
    // the seconds after the start, the flags of each served flag set then, and whether the relay is ready
    looks: &'static [(u64, &'static [usize], bool)],
}
/// Whatever read the start leaves behind, a flag set that was never served is served whole or not at all: looked at while the slow read
/// still runs, and after its answer.
#[rstest]
#[case::the_flags_block_with_two_files(Whole {
    slow: "f/001.yaml",
    takes: 35,
    block: true,
    ahead: true,
    looks: &[(20, &[], false), (36, &[2], true)],
})]
#[case::a_flag_set_file_that_names_two_flag_files(Whole {
    slow: "g/000.yaml",
    takes: 35,
    block: false,
    ahead: true,
    looks: &[(20, &[1], true), (36, &[1, 2], true)],
})]
#[case::one_of_the_two_answers_after_the_start(Whole {
    slow: "g/000.yaml",
    takes: 200,
    block: false,
    ahead: true,
    looks: &[
        (20, &[1], true),
        (70, &[1], true),
        (190, &[1], true),
        (201, &[1, 2], true),
    ],
})]
#[case::a_flag_set_file(Whole {
    slow: "sets/s001.yaml",
    takes: 35,
    block: false,
    ahead: true,
    looks: &[(20, &[], false), (36, &[1, 2], true)],
})]
#[case::the_flags_block_the_second_file_cut_at_the_deadline(Whole {
    slow: "f/001.yaml",
    takes: 200,
    block: true,
    ahead: true,
    looks: &[(20, &[], false), (70, &[], true), (500, &[2], true)],
})]
#[case::a_second_flag_file_with_no_read_ahead_answers_before_the_deadline(Whole {
    slow: "g/000.yaml",
    takes: 35,
    block: false,
    ahead: false,
    looks: &[(36, &[1, 2], true)],
})]
#[case::the_flags_block_with_nothing_read_ahead_the_second_file_cut_at_the_deadline(Whole {
    slow: "f/001.yaml",
    takes: 200,
    block: true,
    ahead: false,
    looks: &[(20, &[], false), (70, &[], true), (500, &[2], true)],
})]
#[tokio::test(start_paused = true)]
async fn a_flag_set_is_served_whole_or_not_at_all(#[case] case: Whole) {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(2);
    // the block merges its files, so the second one names another flag
    let (file, set) = if case.block {
        ("f/001.yaml", None)
    } else {
        let of = if case.ahead {
            "sets/s000.yaml"
        } else {
            "sets/s001.yaml"
        };
        let text = store.files.lock().get(of).cloned();
        let text = text.map(|text| format!("{text}  - key: g/000.yaml\n"));
        ("g/000.yaml", text.map(|text| (of, text)))
    };
    store
        .files
        .lock()
        .insert(file.to_owned(), second.to_owned());
    if let Some((of, text)) = set {
        store.files.lock().insert(of.to_owned(), text);
    }
    store
        .slow
        .lock()
        .insert(case.slow.to_owned(), Duration::from_secs(case.takes));
    let block = case.block.then(|| DefaultSet {
        sources: vec![entry("f/000.yaml"), entry("f/001.yaml")],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    });
    let places = (!case.block).then(|| SetSource {
        connection: "s3".to_owned(),
        prefix: "sets/".to_owned(),
    });
    let source = Arc::<Store>::clone(&store);
    let places = places.into_iter().collect();
    let ahead_bytes = if case.ahead { 1 << 30 } else { 0 };
    let relay = Relay::start_with(
        source,
        START,
        (places, block),
        (None, ahead_bytes, PollSettings::default()),
    );
    look(&relay, case.looks, "the slow file").await;
}

/// A read that the request limit of the relay refuses never asked the store, so it is no end of a read: the flag set
/// still waits for the file.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_refusal_by_the_request_limit_does_not_end_the_wait_for_a_file() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let slow = Duration::from_secs(200);
    let store = Store::with_sets(1);
    store
        .files
        .lock()
        .insert("f/001.yaml".to_owned(), second.to_owned());
    store.slow_once.lock().insert("f/001.yaml".to_owned(), slow);
    let block = DefaultSet {
        sources: vec![entry("f/000.yaml"), entry("f/001.yaml")],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    };
    let source = Arc::<Store>::clone(&store);
    let relay = Relay::start_from(source, START, Vec::new(), Some(block));
    // the first read runs: the deadline of the start cuts it, and the limit refuses the next one
    tokio::time::sleep(Duration::from_secs(20)).await;
    store.limited.lock().insert("f/001.yaml".to_owned());
    let mut seen = Vec::new();
    let mut refused = false;
    for _ in 0..1200 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if !refused && store.limited.lock().is_empty() {
            refused = true;
            store.slow_once.lock().insert("f/001.yaml".to_owned(), slow);
        }
        let flags = relay.flags();
        if seen.last() != Some(&flags) {
            seen.push(flags);
        }
    }
    assert!(refused);
    assert_eq!(seen, [vec![], vec![2]]);
}

/// A flag file that was never read keeps a never served flag set back in any pass that leaves its read running, not only in one
/// of the start: the flag set file itself answers late, or appears after the start.
#[rstest]
#[case::a_slow_flag_set_file_the_second_flag_file_hangs(false, None)]
#[case::a_slow_flag_set_file_the_second_flag_file_is_slow(false, Some(Duration::from_secs(40)))]
#[case::a_new_flag_set_file_the_second_flag_file_hangs(true, None)]
#[case::a_new_flag_set_file_the_second_flag_file_is_slow(true, Some(Duration::from_secs(200)))]
#[tokio::test(start_paused = true)]
async fn a_flag_file_left_by_any_pass_keeps_its_flag_set_back(
    #[case] later: bool,
    #[case] takes: Option<Duration>,
) {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(2);
    let set = store
        .files
        .lock()
        .remove("sets/s001.yaml")
        .unwrap_or_default();
    let set = format!("{set}  - key: g/000.yaml\n");
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), second.to_owned());
    match takes {
        Some(takes) => {
            store.slow.lock().insert("g/000.yaml".to_owned(), takes);
        }
        None => store.hang("g/000.yaml"),
    }
    if !later {
        store
            .files
            .lock()
            .insert("sets/s001.yaml".to_owned(), set.clone());
        let takes = Duration::from_secs(35);
        store.slow.lock().insert("sets/s001.yaml".to_owned(), takes);
    }
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    if later {
        tokio::time::sleep(Duration::from_secs(100)).await;
        store.files.lock().insert("sets/s001.yaml".to_owned(), set);
    }
    let mut seen = Vec::new();
    for _ in 0..600 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let flags = relay.flags();
        if seen.last() != Some(&flags) {
            seen.push(flags);
        }
    }
    // at the start nothing is served until the slow flag set file is left
    let mut whole = if later {
        vec![vec![1]]
    } else {
        vec![vec![], vec![1]]
    };
    // a file that hangs is left out once the time limit of its read has ended it
    whole.push(takes.map_or_else(|| vec![1, 1], |_| vec![1, 2]));
    assert_eq!(seen, whole);
    assert!(relay.ready());
}

/// A flag file whose read cannot start, as every reader is held by reads that hang, was never read either: its flag
/// set is not served without it.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_flag_file_with_no_free_reader_keeps_its_flag_set_back() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    tokio::time::sleep(Duration::from_secs(100)).await;
    let set = store.files.lock().get("sets/s000.yaml").cloned();
    let set = set.unwrap_or_default();
    let keys: Vec<String> = (0..8).map(|at| format!("g/{at:03}.yaml")).collect();
    let named = format!("  - key: {}\n", keys.join("\n  - key: "));
    for key in &keys {
        store.files.lock().insert(key.clone(), second.to_owned());
        store.hang(key);
    }
    store
        .files
        .lock()
        .insert("h/000.yaml".to_owned(), second.to_owned());
    // one set takes every reader, the next one names a file that is held and one that is new
    let hung = set
        .replace("name: s000", "name: s001")
        .replace("000]", "001]");
    let next = set
        .replace("name: s000", "name: s002")
        .replace("000]", "002]");
    let next = format!("{next}  - key: h/000.yaml\n");
    store
        .files
        .lock()
        .insert("sets/s001.yaml".to_owned(), format!("{hung}{named}"));
    store.files.lock().insert("sets/s002.yaml".to_owned(), next);
    let mut seen = Vec::new();
    for _ in 0..600 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let flags = relay.flags();
        if seen.last() != Some(&flags) {
            seen.push(flags);
        }
    }
    // a reader comes free when a hung read is given up: the last set is then served whole, and the set of the hung
    // files without them, as their reads have ended at the time limit
    assert_eq!(seen, [vec![1], vec![1, 1, 2]]);
}

/// A flag set that is already served keeps moving: a new file whose first read has not ended is left out until it
/// reads, and every other change of the set goes live.
#[rstest]
// `whole`: the flags of the set once the new file has ended
#[case::it_hangs(None, 2)]
#[case::it_is_slow(Some(Duration::from_secs(100)), 3)]
#[tokio::test(start_paused = true)]
async fn a_served_flag_set_keeps_moving_while_a_new_file_is_slow(
    #[case] takes: Option<Duration>,
    #[case] whole: usize,
) {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let off = format!("{second}  disable: true\n");
    let late = "three:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    let set = store.files.lock().get("sets/s000.yaml").cloned();
    let set = format!("{}  - prefix: g/\n", set.unwrap_or_default());
    store.files.lock().insert("sets/s000.yaml".to_owned(), set);
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), second.to_owned());
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    tokio::time::sleep(Duration::from_secs(100)).await;
    assert_eq!(relay.flags(), [2]);
    match takes {
        Some(takes) => {
            store.slow.lock().insert("g/001.yaml".to_owned(), takes);
        }
        None => store.hang("g/001.yaml"),
    }
    store
        .files
        .lock()
        .insert("g/001.yaml".to_owned(), late.to_owned());
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), off.clone());
    tokio::time::sleep(Duration::from_secs(100)).await;
    assert_eq!(
        (relay.flags(), relay.off("two"), relay.status.slow_reads()),
        (vec![2], true, 1),
        "while the new file is read"
    );
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(
        (relay.flags(), relay.off("two"), relay.ready()),
        (vec![whole], true, true),
        "at the end"
    );
}

/// What was served under API keys is dropped when its set turns public, so the public set has never been served: it
/// waits for every file to be read again, and the old content is not served without a key.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_set_that_turns_public_does_not_serve_what_was_read_under_keys() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    let public = "name: s000\npublic: true\nflags:\n  - key: f/000.yaml\n  - key: g/000.yaml\n";
    let set = store.files.lock().get("sets/s000.yaml").cloned();
    let set = format!("{}  - key: g/000.yaml\n", set.unwrap_or_default());
    store.files.lock().insert("sets/s000.yaml".to_owned(), set);
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), second.to_owned());
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    tokio::time::sleep(Duration::from_secs(100)).await;
    assert_eq!(relay.flags(), [2]);
    let takes = Duration::from_secs(100);
    store.slow.lock().insert("g/000.yaml".to_owned(), takes);
    store
        .files
        .lock()
        .insert("sets/s000.yaml".to_owned(), public.to_owned());
    // the read still runs
    tokio::time::sleep(Duration::from_secs(100)).await;
    assert_eq!(relay.flags(), [0; 0]);
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(relay.flags(), [2]);
}

/// A flag file that was read before and is slow now keeps serving what it held, and the rest of its flag set changes.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_flag_file_read_before_serves_its_last_content_while_slow() {
    let store = Store::with_sets(1);
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(relay.flags(), [1]);
    store.hang("f/000.yaml");
    // another content, so that it is read again
    let changed = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n\
                   two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    store
        .files
        .lock()
        .insert("f/000.yaml".to_owned(), changed.to_owned());
    for _ in 0..600 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(relay.flags(), [1]);
    }
}

/// A file under a prefix that was never read and is gone from a complete listing is forgotten: when a file of that
/// name comes again and cannot be read, it is only left out, as any other.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_never_read_file_that_left_its_prefix_is_forgotten() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    let set = store.files.lock().get("sets/s000.yaml").cloned();
    let set = format!("{}  - prefix: g/\n", set.unwrap_or_default());
    store.files.lock().insert("sets/s000.yaml".to_owned(), set);
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), second.to_owned());
    let takes = Duration::from_secs(35);
    store.slow.lock().insert("g/000.yaml".to_owned(), takes);
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    tokio::time::sleep(Duration::from_secs(20)).await;
    store.files.lock().remove("g/000.yaml");
    tokio::time::sleep(Duration::from_secs(300)).await;
    assert_eq!((relay.flags(), relay.ready()), (vec![1], true));
    // the file is back and fails at once
    store.slow.lock().clear();
    store.broken.lock().insert("g/000.yaml".to_owned());
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), second.to_owned());
    let changed = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n\
                   three:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    store
        .files
        .lock()
        .insert("f/000.yaml".to_owned(), changed.to_owned());
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(relay.flags(), [2]);
}

/// A `flags` block waits for the `HeadObject` of a named key to the start deadline. A key that the deadline cut was
/// never read: the block is not served without it, also when the next pass cannot list it.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_head_object_cut_at_the_deadline_keeps_the_flags_block_back() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    store
        .files
        .lock()
        .insert("f/001.yaml".to_owned(), second.to_owned());
    store.hung_heads.lock().insert("f/001.yaml".to_owned());
    let block = DefaultSet {
        sources: vec![entry("f/000.yaml"), entry("f/001.yaml")],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    };
    let source = Arc::<Store>::clone(&store);
    let relay = Relay::start_from(source, START, Vec::new(), Some(block));
    tokio::time::sleep(Duration::from_secs(70)).await;
    assert_eq!((relay.flags(), relay.ready()), (vec![], true));
    // a later pass gives up the `HeadObject` and reads the key: that read ends in a failure, and the file is left
    // out as one whose first read failed
    store.broken.lock().insert("f/001.yaml".to_owned());
    tokio::time::sleep(Duration::from_secs(400)).await;
    assert_eq!((relay.flags(), relay.ready()), (vec![1], true));
    store.broken.lock().clear();
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!((relay.flags(), relay.ready()), (vec![2], true));
}

/// A named key that cannot be listed says nothing of its content: a flag file whose read has not ended keeps its
/// flag set back then too. The end of that read in a failure ends the hold, also when no pass takes the answer, and so
/// does a listing that says the file is missing.
#[rstest]
#[case::never_listed_again(false)]
#[case::missing_before_it_cannot_be_listed(true)]
#[tokio::test(start_paused = true)]
async fn a_left_flag_file_that_cannot_be_listed_is_unread_until_its_read_ends(
    #[case] deleted_first: bool,
) {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    // another file of the set changes: served only when the set is not held
    let changed = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n\
                   two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(2);
    let set = store.files.lock().get("sets/s000.yaml").cloned();
    let set = set.map(|text| format!("{text}  - key: g/000.yaml\n"));
    store
        .files
        .lock()
        .insert("sets/s000.yaml".to_owned(), set.unwrap_or_default());
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), second.to_owned());
    store
        .slow
        .lock()
        .insert("g/000.yaml".to_owned(), Duration::from_secs(35));
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    tokio::time::sleep(Duration::from_secs(20)).await;
    if deleted_first {
        store.files.lock().remove("g/000.yaml");
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert_eq!(relay.flags(), [1, 1], "while missing");
        store.broken.lock().insert("g/000.yaml".to_owned());
        store
            .files
            .lock()
            .insert("f/000.yaml".to_owned(), changed.to_owned());
    } else {
        store.broken.lock().insert("g/000.yaml".to_owned());
        store
            .files
            .lock()
            .insert("f/000.yaml".to_owned(), changed.to_owned());
        tokio::time::sleep(Duration::from_secs(10)).await;
        // the read still runs
        assert_eq!(relay.flags(), [1], "while the read runs");
    }
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!((relay.flags(), relay.ready()), (vec![1, 2], true));
}

/// A new file whose first read passes its bound and whose reads then are denied holds its flag set back only until
/// that first read ends: it is then left out as one whose first read failed, and is told as a problem.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_slow_new_file_that_is_then_denied_does_not_keep_its_flag_set_back() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let changed = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n\
                   three:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let logs = capture_logs();
    let store = Store::with_sets(1);
    let set = store.files.lock().get("sets/s000.yaml").cloned();
    let set = format!("{}  - prefix: g/\n", set.unwrap_or_default());
    store.files.lock().insert("sets/s000.yaml".to_owned(), set);
    let takes = Duration::from_secs(35);
    store
        .slow_once
        .lock()
        .insert("g/000.yaml".to_owned(), takes);
    store.denied.lock().insert("g/000.yaml".to_owned());
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), second.to_owned());
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(relay.flags(), [0; 0]);
    tokio::time::sleep(Duration::from_secs(300)).await;
    // the slow read was made
    assert!(store.slow_once.lock().is_empty());
    store
        .files
        .lock()
        .insert("f/000.yaml".to_owned(), changed.to_owned());
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(relay.flags(), [2]);
    let logs = logs.text();
    assert!(logs.contains("g/000.yaml"), "{logs}");
    assert!(logs.contains("denied"), "{logs}");
}

/// A read that the start leaves behind is told as any read past its bound, once.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_read_left_during_the_start_is_told() {
    let logs = capture_logs();
    let store = Store::with_sets(2);
    store.hang("sets/s001.yaml");
    let mut relay = Relay::start(Arc::<Store>::clone(&store), START);
    assert!(relay.read_after().await.is_some());
    let told = logs
        .text()
        .matches("the read of an object reached its time bound")
        .count();
    assert_eq!(told, 1);
}

/// What is looked at: the seconds after the start, the flags that are served and whether the relay is ready.
async fn look(relay: &Relay, looks: &[(u64, &[usize], bool)], name: &str) {
    for &(at, flags, ready) in looks {
        let until = relay.began.checked_add(Duration::from_secs(at));
        tokio::time::sleep_until(until.unwrap_or_else(Instant::now)).await;
        assert_eq!(
            (relay.flags(), relay.ready()),
            (flags.to_vec(), ready),
            "{name} at {at} s"
        );
    }
}

/// A read that the relay drops at its time limit (five minutes here) has ended: a never served flag set waits for it
/// once, and is then served without the file, which joins when a later read of it answers.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_new_flag_set_waits_for_a_hung_file_one_time_limit_only() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let third = "three:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    look(&relay, &[(100, &[1], true)], "before").await;
    let set = store.files.lock().get("sets/s000.yaml").cloned();
    let set = set
        .unwrap_or_default()
        .replace("name: s000", "name: s001")
        .replace("000]", "001]")
        .replace("f/000.yaml", "g/000.yaml\n  - key: g/001.yaml");
    store.hang("g/001.yaml");
    store
        .files
        .lock()
        .insert("g/000.yaml".to_owned(), second.to_owned());
    store
        .files
        .lock()
        .insert("g/001.yaml".to_owned(), third.to_owned());
    store.files.lock().insert("sets/s001.yaml".to_owned(), set);
    let looks: &[(u64, &[usize], bool)] = &[(300, &[1], true), (600, &[1, 1], true)];
    look(&relay, looks, "the file hangs").await;
    // later reads stay unserved without it, and nothing is taken back
    look(&relay, &[(2000, &[1, 1], true)], "the file still hangs").await;
    store.hung.lock().clear();
    look(&relay, &[(3000, &[1, 2], true)], "the file answers").await;
}

/// The same for the `flags` block, whose first read the start deadline cut: that cut is no end of the read, the time
/// limit of the next one is.
#[rstest]
#[tokio::test(start_paused = true)]
async fn the_flags_block_waits_for_a_hung_file_one_time_limit_only() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    store
        .files
        .lock()
        .insert("f/001.yaml".to_owned(), second.to_owned());
    store.hang("f/001.yaml");
    let block = DefaultSet {
        sources: vec![entry("f/000.yaml"), entry("f/001.yaml")],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    };
    let relay = Relay::start_from(Arc::<Store>::clone(&store), START, Vec::new(), Some(block));
    let looks: &[(u64, &[usize], bool)] = &[(300, &[], true), (900, &[1], true)];
    look(&relay, looks, "the file hangs").await;
    store.hung.lock().clear();
    look(&relay, &[(4000, &[2], true)], "the file answers").await;
}

/// A `flags` block with a file that is refused is read: it is served without the file and the next pass comes after
/// the polling interval, not after the short retry of a block that was never read.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_flags_block_with_a_denied_file_is_not_tried_again_soon() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    store
        .files
        .lock()
        .insert("f/001.yaml".to_owned(), second.to_owned());
    store.denied.lock().insert("f/001.yaml".to_owned());
    let block = DefaultSet {
        sources: vec![entry("f/000.yaml"), entry("f/001.yaml")],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    };
    let relay = Relay::start_from(Arc::<Store>::clone(&store), START, Vec::new(), Some(block));
    look(&relay, &[(30, &[1], true)], "served without the file").await;
    assert_eq!(store.named.lock().len(), 1);
}

/// A first read that failed outright ended too: a later read of that file that has not finished does not keep the
/// never served flag set back.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_file_whose_first_read_failed_does_not_keep_its_flag_set_back_later() {
    let second = "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let third = "three:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let store = Store::with_sets(1);
    store
        .files
        .lock()
        .insert("f/001.yaml".to_owned(), second.to_owned());
    store
        .files
        .lock()
        .insert("f/002.yaml".to_owned(), third.to_owned());
    store.denied.lock().insert("f/001.yaml".to_owned());
    // cut at the start deadline, and it answers after it
    store
        .slow_once
        .lock()
        .insert("f/002.yaml".to_owned(), Duration::from_secs(100));
    let block = DefaultSet {
        sources: vec![
            entry("f/000.yaml"),
            entry("f/001.yaml"),
            entry("f/002.yaml"),
        ],
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: String::new(),
    };
    let relay = Relay::start_from(Arc::<Store>::clone(&store), START, Vec::new(), Some(block));
    look(&relay, &[(20, &[], false)], "the third file is slow").await;
    // from the next pass on the second file hangs, and the first one has changed, so that the pass reads something
    store.denied.lock().clear();
    store.hang("f/001.yaml");
    let changed =
        "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n  disable: true\n";
    store
        .files
        .lock()
        .insert("f/000.yaml".to_owned(), changed.to_owned());
    look(&relay, &[(300, &[2], true)], "the second file hangs").await;
}

/// A `startup: wait` connection that has not answered holds the start deadline back, not the end of the short retry:
/// after `startTimeout` a source that cannot be listed is tried as after the start.
#[rstest]
#[tokio::test(start_paused = true)]
async fn the_short_retry_ends_at_the_start_timeout_while_a_connection_is_waited_for() {
    let store = Store::with_sets(1);
    store.down_for(Duration::from_hours(1));
    let relay = Relay::start(Arc::<Store>::clone(&store), START);
    relay.status.waiting_for_connections(true);
    tokio::time::sleep(Duration::from_mins(15)).await;
    let late: Vec<Instant> = store
        .listed()
        .into_iter()
        .filter(|at| at.duration_since(relay.began) > Duration::from_secs(70))
        .collect();
    assert!(late.len() >= 3, "{} listings", late.len());
    let gaps: Vec<u64> = late
        .windows(2)
        .filter_map(|pair| match pair {
            [first, second] => Some(second.duration_since(*first).as_secs()),
            _ => None,
        })
        .collect();
    assert!(gaps.iter().all(|gap| *gap >= 54), "{gaps:?}");
}
