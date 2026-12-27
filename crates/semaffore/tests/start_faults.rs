//! A start that meets a fault of the store: a first read that fails, and a flag set file whose read hangs. On the
//! paused clock, with the loader as the relay builds it.

#![cfg(test)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore::app::{RunError, start_watchdog};
use semaffore_config::Entry;
use semaffore_core::{
    BoxFuture, DefaultSet, Elapsed, Limit, Limited, Loader, LoaderConfig, Object, ObjectInfo,
    PollSettings, Readiness, Registry, Schedule, SetSource, Source, SourceError, Spread, Status,
    TimerWaiter, Version, Waiter, run_lanes,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

const START: Duration = Duration::from_secs(60);

/// The start of every API key, in base64.
const KEY_PREFIX: &str = "a2V5LW9mLXNldC0=";

#[derive(Default)]
struct Store {
    files: Mutex<BTreeMap<String, String>>,
    /// Requests fail before this instant.
    down_until: Mutex<Option<Instant>>,
    /// Keys whose read never ends.
    hung: Mutex<BTreeSet<String>>,
    /// Keys whose `HeadObject` never ends.
    hung_heads: Mutex<BTreeSet<String>>,
    /// Keys whose read takes this long.
    slow: Mutex<BTreeMap<String, Duration>>,
    /// The listings of the flag set files, with their instants.
    lists: Mutex<Vec<Instant>>,
}

fn locked<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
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
        let prefix = STANDARD
            .decode(KEY_PREFIX)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .unwrap_or_default();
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
        locked(&self.hung).insert(key.to_owned());
    }

    fn down_for(&self, time: Duration) {
        *locked(&self.down_until) = Instant::now().checked_add(time);
    }

    fn up(&self) -> Result<(), SourceError> {
        let down = locked(&self.down_until).is_some_and(|until| Instant::now() < until);
        if down {
            return Err(SourceError::failed("down"));
        }
        Ok(())
    }

    fn listed(&self) -> Vec<Instant> {
        locked(&self.lists).clone()
    }
}

impl Source for Store {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            if prefix == "sets/" {
                locked(&self.lists).push(Instant::now());
            }
            self.up()?;
            Ok(locked(&self.files)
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
            let hung = locked(&self.hung_heads).contains(key);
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
            let hung = locked(&self.hung).contains(key);
            if hung {
                std::future::pending::<()>().await;
            }
            let delay = locked(&self.slow).get(key).copied();
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            self.up()?;
            let text = locked(&self.files)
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

/// A relay's poll loop and start watchdog over one store, on the clock of the runtime.
struct Relay {
    registry: Arc<Registry>,
    status: Arc<Status>,
    began: Instant,
    watchdog: JoinHandle<Result<(), RunError>>,
    _stop: watch::Sender<bool>,
    _signal: watch::Sender<bool>,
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
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let cfg = LoaderConfig {
            unusable: BTreeMap::new(),
            set_sources,
            default_set,
        };
        let settings = PollSettings::default();
        let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
        let loader = Loader::new(
            cfg,
            BTreeMap::from([("s3".to_owned(), source)]),
            Arc::clone(&registry),
            Arc::clone(&status),
        )
        .with_read_bound(Arc::clone(&waiter), settings.interval)
        .with_start_timeout(timeout);
        let (stop, stopped) = watch::channel(false);
        let (signal, signalled) = watch::channel(false);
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

    fn ready(&self) -> bool {
        matches!(self.status.readiness(), Readiness::Ready(_))
    }
}

#[tokio::test(start_paused = true)]
async fn a_first_read_that_fails_is_tried_again_before_the_start_ends() {
    // how long the store is down, and the most attempts until it is read
    for (down, attempts) in [(1, 3), (5, 5), (20, 7), (45, 11)] {
        let store = Store::with_sets(1);
        store.down_for(Duration::from_secs(down));
        let mut relay = Relay::start(Arc::<Store>::clone(&store), START);
        let read = relay.read_after().await;
        assert!(
            read.is_some_and(|after| after < START),
            "down {down} s: {read:?}"
        );
        assert_eq!(relay.served(), 1, "down {down} s");
        assert!(
            store.listed().len() <= attempts,
            "down {down} s: {} attempts",
            store.listed().len()
        );
    }
}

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

/// A clock of the request limit that stands still: its one token is never given back.
struct Frozen;

impl Elapsed for Frozen {
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
}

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

#[tokio::test(start_paused = true)]
async fn one_file_that_hangs_leaves_the_other_flag_sets_served() {
    struct Case {
        name: &'static str,
        sets: usize,
        hung: &'static str,
        timeout: Duration,
        // the seconds the relay may be ready in: a flag set file is left at half of the start, a flag file at a
        // quarter
        ready: (u64, u64),
    }
    let cases = [
        Case {
            name: "the first flag set file",
            sets: 100,
            hung: "sets/s000.yaml",
            timeout: START,
            ready: (30, 31),
        },
        Case {
            name: "the last flag set file",
            sets: 100,
            hung: "sets/s099.yaml",
            timeout: START,
            ready: (30, 31),
        },
        Case {
            name: "the second of two flag set files",
            sets: 2,
            hung: "sets/s001.yaml",
            timeout: START,
            ready: (30, 31),
        },
        Case {
            name: "a flag set file in the middle, a short start",
            sets: 100,
            hung: "sets/s050.yaml",
            timeout: Duration::from_secs(10),
            ready: (5, 6),
        },
        Case {
            name: "400 flag sets, one slow flag set file",
            sets: 400,
            hung: "sets/s007.yaml",
            timeout: START,
            ready: (30, 31),
        },
        Case {
            name: "a flag file",
            sets: 100,
            hung: "f/000.yaml",
            timeout: START,
            ready: (15, 16),
        },
        Case {
            name: "a flag file that is not the first",
            sets: 100,
            hung: "f/099.yaml",
            timeout: START,
            ready: (15, 16),
        },
    ];
    for case in cases {
        let store = Store::with_sets(case.sets);
        store.hang(case.hung);
        let mut relay = Relay::start(Arc::<Store>::clone(&store), case.timeout);
        let read = relay.read_after().await;
        // the watchdog ends the first pull of the passes that wait to the deadline
        tokio::time::sleep_until(
            relay
                .began
                .checked_add(case.timeout.saturating_add(Duration::from_secs(1)))
                .unwrap_or_else(Instant::now),
        )
        .await;
        assert_eq!(
            (relay.served(), relay.ready()),
            (case.sets.saturating_sub(1), true),
            "{}: read after {read:?}",
            case.name
        );
        assert!(
            read.is_some_and(|after| {
                let (from, to) = case.ready;
                (Duration::from_secs(from)..=Duration::from_secs(to)).contains(&after)
            }),
            "{}: {read:?}",
            case.name
        );
    }
}

/// A named key whose `HeadObject` hangs during the start is read after a quarter of `startTimeout`, as any other.
#[tokio::test(start_paused = true)]
async fn a_head_object_that_hangs_leaves_the_flag_sets_served() {
    for (name, read_hangs_too, served) in
        [("the read answers", false, 100), ("nor the read", true, 99)]
    {
        let store = Store::with_sets(100);
        locked(&store.hung_heads).insert("f/000.yaml".to_owned());
        if read_hangs_too {
            store.hang("f/000.yaml");
        }
        let mut relay = Relay::start(Arc::<Store>::clone(&store), START);
        let read = relay.read_after().await;
        assert!(
            read.is_some_and(|after| after <= Duration::from_secs(31)),
            "{name}: {read:?}"
        );
        assert_eq!((relay.served(), relay.ready()), (served, true), "{name}");
    }
}

/// A read that is left and then answers inside `startTimeout` is taken, with no second request.
#[tokio::test(start_paused = true)]
async fn a_file_that_is_only_slow_is_served_before_the_start_ends() {
    struct Case {
        name: &'static str,
        slow: &'static str,
        block: bool,
    }
    let cases = [
        Case {
            name: "a flag file of the flags block",
            slow: "f/001.yaml",
            block: true,
        },
        Case {
            name: "a flag set file",
            slow: "sets/s001.yaml",
            block: false,
        },
    ];
    for case in cases {
        let store = Store::with_sets(2);
        // the block merges its files, so the second one names another flag
        locked(&store.files).insert(
            "f/001.yaml".to_owned(),
            "two:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n".to_owned(),
        );
        locked(&store.slow).insert(case.slow.to_owned(), Duration::from_secs(35));
        let entry = |key: &str| Entry {
            connection: Some("s3".to_owned()),
            key: Some(key.to_owned()),
            prefix: None,
        };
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
        let relay = Relay::start_from(source, START, places.into_iter().collect(), block);
        tokio::time::sleep(Duration::from_secs(36)).await;
        let flags: usize = relay
            .registry
            .load()
            .sets()
            .map(|set| set.flags.len())
            .sum();
        assert_eq!((flags, relay.ready()), (2, true), "{}", case.name);
    }
}
