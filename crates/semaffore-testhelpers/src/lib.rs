//! Test doubles of the ports of `semaffore-core`, shared by the tests of every crate. Dev-dependency only.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Utc};
use semaffore_core::segments::{Command, Reply, Store, StoreError, Ticker};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError};
use semaffore_eval::Clock;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The one in-memory segment store: sets, plain keys, version values, a switch that makes every call fail, and
/// the record of the calls and commands it received.
#[derive(Default)]
pub struct MemoryStore {
    sets: Mutex<HashMap<String, HashSet<String>>>,
    keys: Mutex<HashSet<String>>,
    versions: Mutex<HashMap<String, String>>,
    down: AtomicBool,
    calls: AtomicU64,
    commands: Mutex<Vec<Command>>,
}

impl MemoryStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Puts a set with its members.
    pub fn put_set(&self, key: &str, members: &[&str]) {
        lock(&self.sets).insert(
            key.to_owned(),
            members.iter().map(|m| (*m).to_owned()).collect(),
        );
    }

    /// Puts a plain key (the `keys` layout).
    pub fn put_key(&self, key: &str) {
        lock(&self.keys).insert(key.to_owned());
    }

    /// Sets the value of a version key.
    pub fn put_version(&self, key: &str, value: &str) {
        lock(&self.versions).insert(key.to_owned(), value.to_owned());
    }

    /// Makes every following call fail (or work again).
    pub fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    /// The number of lookup round trips received (failed ones included).
    #[must_use]
    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    /// Every command received by lookup round trips, in order.
    #[must_use]
    pub fn commands(&self) -> Vec<Command> {
        lock(&self.commands).clone()
    }
}

impl Store for MemoryStore {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            lock(&self.commands).extend(commands.iter().cloned());
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            let sets = lock(&self.sets);
            let keys = lock(&self.keys);
            Ok(commands
                .iter()
                .map(|command| match command {
                    Command::Members { key, ids } => Ok(Reply::Flags(
                        ids.iter()
                            .map(|id| sets.get(key).is_some_and(|set| set.contains(id)))
                            .collect(),
                    )),
                    Command::Exists { key } => {
                        Ok(Reply::Exists(sets.contains_key(key) || keys.contains(key)))
                    }
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async move {
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            Ok(lock(&self.sets).get(key).cloned())
        })
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(async move {
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            Ok(Some(lock(&self.sets).get(key).map_or(0, HashSet::len)))
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move { Ok(lock(&self.versions).get(key).cloned()) })
    }
}

/// A ticker the test moves by hand; it starts at zero, so it also serves as a frozen one.
#[derive(Default)]
pub struct ManualTicker(AtomicU64);

impl ManualTicker {
    /// Moves the time forward.
    pub fn advance(&self, by: Duration) {
        let millis = u64::try_from(by.as_millis()).unwrap_or(u64::MAX);
        self.0.fetch_add(millis, Ordering::SeqCst);
    }
}

impl Ticker for ManualTicker {
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::SeqCst))
    }
}

/// A clock that always answers the same instant.
pub struct FixedClock(pub DateTime<Utc>);

impl FixedClock {
    /// The Unix epoch.
    #[must_use]
    pub const fn epoch() -> Self {
        Self(DateTime::UNIX_EPOCH)
    }
}

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
}

/// A flag source that fails every call and counts them.
#[derive(Default)]
pub struct FailingSource(AtomicU64);

impl FailingSource {
    /// The number of calls received.
    #[must_use]
    pub fn calls(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

impl Source for FailingSource {
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(SourceError::Failed("unreachable".to_owned())) })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(SourceError::Failed("unreachable".to_owned())) })
    }
}
