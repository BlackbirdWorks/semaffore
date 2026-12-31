//! Test doubles of the ports of `semaffore-core`, shared by the tests of every crate. Dev-dependency only.

mod body;
pub mod complexity;
mod config_forms;
pub mod conformance;
pub mod containers;
mod core_forms;
mod corpus;
mod delay_proxy;
mod encoded;
mod environment;
mod eval_forms;
pub mod fixtures;
pub mod gofuzz;
mod helpers;
mod logs;
mod port;
mod proptest_cases;
pub mod rulecase;
mod sample;
mod script;
mod scripted_source;
mod scripted_store;
mod segment_stats;
mod signal;
mod spread;
mod steps;
mod store_proxy;
mod switch_store;
mod timeout;

pub use body::read_json;
pub use config_forms::{metadata_value, set_file_from_yaml, sound_entries};
pub use core_forms::{evaluate_many_in, evaluate_one_in, snapshot_of, stamp_at};
pub use corpus::{corpus_sample, corpus_sample_from, same_json};
pub use delay_proxy::DelayProxy;
pub use encoded::{decoded_corpus, sha256_hex, spread_encoded_lines};
pub use environment::clear_environment;
pub use environment::clear_environment_from;
pub use environment::{expected_allocator, expected_allocator_from};
pub use eval_forms::prepare_flag;
pub use helpers::{NoSpan, announced, count, lookup_spec, segment_setup, segments_on, write_file};
pub use helpers::{make_fifo, make_socket, yield_until};
pub use logs::{LogBuffer, LogCapture, capture_all_logs, capture_logs, install_logs};
pub use port::free_port;
pub use sample::sample;
pub use script::Hold;
pub use scripted_source::ScriptedSource;
pub use scripted_store::{ScriptedStore, StoreCall};
pub use segment_stats::{SegmentStats, segment_stats};
pub use signal::signal_target;
pub use spread::spread_lines;
pub use steps::Steps;
pub use store_proxy::{Fault, StoreProxy};
pub use switch_store::SwitchStore;
pub use timeout::{
    NoAnswer, test_timeout, test_timeout_from, wait_until, wait_until_within, wait_up, within,
    within_test_timeout,
};

/// The places, among the first 64, with a pass that a call asked for and the poll loop has not begun.
///
/// ```
/// use std::sync::Arc;
/// use std::time::Duration;
/// use semaffore_core::{Members, TimerWaiter, Waiter};
/// use semaffore_core::{Elapsed, Monotonic};
/// use semaffore_core::Places;
///
/// let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
/// let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
/// let places = Places::new(2, Duration::from_secs(1), &clock, &waiter);
/// assert!(semaffore_testhelpers::asked_places(&places).is_empty());
/// ```
#[must_use]
pub fn asked_places(places: &Places) -> Vec<usize> {
    (0..64)
        .filter(|place| places.get(*place).is_some_and(|gate| gate.is_asked()))
        .collect()
}

/// One entry for the `connections:` section: a file connection that a flag source can name.
pub const FLAG_CONNECTION: &str = "  fs: {type: file, path: .}\n";

/// A `flags:` section with one source on [`FLAG_CONNECTION`]: semaphore's `Load` refuses a file that serves no flags.
pub const FLAG_SECTION: &str = "flags: {sources: [{connection: fs, key: a.json}]}\n";

use semaffore_core::Members;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use jiff::Timestamp;
use semaffore_config::{ApiKey, Bootstrap, ConfigError, Flag, Flags, Overrides, SegmentsDocument};
use semaffore_core::{
    AttemptId, BoxFuture, Command, Due, Elapsed, FileId, FlagMap, FlagSetState, InitError, Limit,
    Limited, MetaRead, Object, ObjectInfo, PassLines, Places, ProbePlan, Reply, RuleFailureLog,
    SegmentSetup, Segments, Settlement, SharedTracer, Source, SourceError, SpanNames, Store,
    StoreError, Ticker, UsageError, UsageRecord, UsageSink, Waiter, WatchRead,
};
use semaffore_eval::Clock;
use semaffore_eval::Queries;
use std::collections::BTreeMap;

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
    metas: Mutex<HashMap<String, MetaRead>>,
    meta_calls: AtomicU64,
    /// The watcher calls with metadata keys to answer before one whose metadata reads fail.
    meta_fails_after: Mutex<Option<u64>>,
    watched: Mutex<Vec<(Vec<String>, Vec<String>)>>,
    down: AtomicBool,
    wrong_type: AtomicBool,
    slow: AtomicBool,
    refused: Mutex<HashSet<String>>,
    calls: AtomicU64,
    set_reads: AtomicU64,
    set_answers: AtomicU64,
    commands: Mutex<Vec<Command>>,
    inits: Mutex<VecDeque<Option<Result<(), InitError>>>>,
    init_plans: Mutex<Vec<ProbePlan>>,
    declared: Mutex<Vec<ProbePlan>>,
    has_check: AtomicBool,
    meta_denied: AtomicBool,
    hangs: AtomicBool,
    lag: Mutex<Duration>,
    held_back: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    held_watch: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
}

impl MemoryStore {
    /// An empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The answers of the next checks of the store ([`Store::init`]), in order; once they are used up it passes.
    pub fn script_init(&self, answers: impl IntoIterator<Item = Option<Result<(), InitError>>>) {
        self.has_check.store(true, Ordering::SeqCst);
        lock(&self.inits).extend(answers);
    }

    /// Leaves a refusal of the metadata read for [`Store::take_meta_denial`], as a check of the store does.
    pub fn deny_meta_check(&self) {
        self.meta_denied.store(true, Ordering::SeqCst);
    }

    /// The plan of every check asked so far.
    #[must_use]
    pub fn init_plans(&self) -> Vec<ProbePlan> {
        lock(&self.init_plans).clone()
    }

    /// Every plan the store was told ([`Store::declare`]), in order.
    ///
    /// ```
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// assert!(MemoryStore::new().declared_plans().is_empty());
    /// ```
    #[must_use]
    pub fn declared_plans(&self) -> Vec<ProbePlan> {
        lock(&self.declared).clone()
    }

    /// Puts a set with its members.
    pub fn put_set(&self, key: &str, members: &[&str]) {
        lock(&self.sets).insert(
            key.to_owned(),
            members.iter().map(|m| (*m).to_owned()).collect(),
        );
    }

    /// Removes a set: a read of it then finds no key.
    pub fn remove_set(&self, key: &str) {
        lock(&self.sets).remove(key);
    }

    /// Puts a plain key (the `keys` layout).
    pub fn put_key(&self, key: &str) {
        lock(&self.keys).insert(key.to_owned());
    }

    /// Sets the value of a version key.
    pub fn put_version(&self, key: &str, value: &str) {
        lock(&self.versions).insert(key.to_owned(), value.to_owned());
    }

    /// Sets what the metadata key answers (an absent key answers [`MetaRead::Absent`]).
    pub fn put_meta(&self, key: &str, read: MetaRead) {
        lock(&self.metas).insert(key.to_owned(), read);
    }

    /// Removes the metadata of a key.
    pub fn remove_meta(&self, key: &str) {
        lock(&self.metas).remove(key);
    }

    /// The number of calls that read metadata (one call carries every key).
    #[must_use]
    pub fn meta_calls(&self) -> u64 {
        self.meta_calls.load(Ordering::SeqCst)
    }

    /// The metadata reads of one watcher call fail: the one after `answered` more calls that read metadata.
    ///
    /// # Examples
    ///
    /// ```
    /// semaffore_testhelpers::MemoryStore::new().fail_meta_watch_after(0);
    /// ```
    pub fn fail_meta_watch_after(&self, answered: u64) {
        *lock(&self.meta_fails_after) = Some(answered);
    }

    /// Is this watcher call the one whose metadata reads fail?
    fn meta_read_fails(&self) -> bool {
        let mut after = lock(&self.meta_fails_after);
        let fails = *after == Some(0);
        *after = after.and_then(|left| left.checked_sub(1));
        fails
    }

    /// Removes a version key.
    pub fn remove_version(&self, key: &str) {
        lock(&self.versions).remove(key);
    }

    /// Every watcher call received, in order: the version keys and the metadata keys it carried (one call each).
    #[must_use]
    pub fn watched(&self) -> Vec<(Vec<String>, Vec<String>)> {
        lock(&self.watched).clone()
    }

    /// Makes every following read of a whole set never answer.
    pub fn hang(&self) {
        self.hangs.store(true, Ordering::SeqCst);
    }

    async fn lagging(&self) {
        let lag = *lock(&self.lag);
        if !lag.is_zero() {
            tokio::time::sleep(lag).await;
        }
    }

    /// Every following count and read of a whole set takes `lag`, on the clock of the runtime (a test pauses it).
    ///
    /// ```
    /// let store = semaffore_testhelpers::MemoryStore::default();
    /// store.lag(std::time::Duration::from_secs(1));
    /// ```
    pub fn lag(&self, lag: Duration) {
        *lock(&self.lag) = lag;
    }

    /// Holds back the answer of every following read of a whole set until [`MemoryStore::let_go`].
    pub fn hold_back(&self) {
        *lock(&self.held_back) = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    }

    /// Answers the reads that [`MemoryStore::hold_back`] holds, and those that follow.
    pub fn let_go(&self) {
        let held = lock(&self.held_back).take();
        if let Some(gate) = held {
            gate.close();
        }
    }

    /// Holds back the answer of every following watcher call until [`MemoryStore::let_watch_go`].
    pub fn hold_watch(&self) {
        *lock(&self.held_watch) = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    }

    /// Answers the calls that [`MemoryStore::hold_watch`] holds, and those that follow.
    pub fn let_watch_go(&self) {
        let held = lock(&self.held_watch).take();
        if let Some(gate) = held {
            gate.close();
        }
    }

    /// Makes every following call fail (or work again).
    pub fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    /// Makes every following lookup call end as one the store did not answer in time (or work again).
    pub fn set_slow(&self, slow: bool) {
        self.slow.store(slow, Ordering::SeqCst);
    }

    /// Makes every read of a whole set answer that its key holds a value of another type.
    pub fn set_wrong_type(&self, wrong: bool) {
        self.wrong_type.store(wrong, Ordering::SeqCst);
    }

    /// Makes every command on `key` answer an error reply (a key of the wrong type, a command the user may not run).
    pub fn refuse_key(&self, key: &str) {
        lock(&self.refused).insert(key.to_owned());
    }

    /// The number of lookup round trips received (failed ones included).
    #[must_use]
    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    /// The number of reads of a whole set, failed ones included.
    #[must_use]
    pub fn set_reads(&self) -> u64 {
        self.set_reads.load(Ordering::SeqCst)
    }

    /// The number of reads of a whole set that were answered, failed ones included: a read counted by
    /// [`MemoryStore::set_reads`] may still be on its way.
    #[must_use]
    pub fn set_answers(&self) -> u64 {
        self.set_answers.load(Ordering::SeqCst)
    }

    /// Every command received by lookup round trips, in order.
    #[must_use]
    pub fn commands(&self) -> Vec<Command> {
        lock(&self.commands).clone()
    }
}

impl Store for MemoryStore {
    fn declare(&self, plan: &ProbePlan) {
        lock(&self.declared).push(plan.clone());
    }

    fn kind(&self) -> &'static str {
        "valkey"
    }

    /// The stand-in of a Valkey store: its calls get client spans.
    fn span_names(&self) -> Option<SpanNames> {
        Some(SpanNames {
            system: "valkey",
            members: "SMISMEMBER",
            exists: "EXISTS",
            wrapper: Some(["MULTI", "EXEC"]),
        })
    }

    fn checks_after_start(&self) -> bool {
        self.has_check.load(Ordering::SeqCst)
    }

    fn take_meta_denial(&self) -> bool {
        self.meta_denied.swap(false, Ordering::SeqCst)
    }

    fn init<'a>(&'a self, plan: &'a ProbePlan) -> BoxFuture<'a, Option<Result<(), InitError>>> {
        lock(&self.init_plans).push(plan.clone());
        let answer = lock(&self.inits).pop_front().unwrap_or(Some(Ok(())));
        Box::pin(async move { answer })
    }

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
            if self.slow.load(Ordering::SeqCst) {
                return Err(StoreError::Timeout);
            }
            let sets = lock(&self.sets);
            let keys = lock(&self.keys);
            let refused = lock(&self.refused);
            Ok(commands
                .iter()
                .map(|command| match command {
                    Command::Members { key, .. } | Command::Exists { key }
                        if refused.contains(key) =>
                    {
                        Err(StoreError::Protocol)
                    }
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

    fn members<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
        Box::pin(async move {
            self.set_reads.fetch_add(1, Ordering::SeqCst);
            // as a store across a network does, this is not answered at the first poll
            tokio::task::yield_now().await;
            let gate = lock(&self.held_back).clone();
            if let Some(gate) = gate {
                // nothing is ever added: the wait ends when the gate is closed
                let _closed = gate.acquire().await;
            }
            if self.hangs.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            self.lagging().await;
            let answer = if self.down.load(Ordering::SeqCst) {
                Err(StoreError::Unavailable)
            } else if self.wrong_type.load(Ordering::SeqCst) {
                Err(StoreError::WrongType)
            } else {
                Ok(lock(&self.sets).get(key).map(|ids| ids.iter().collect()))
            };
            self.set_answers.fetch_add(1, Ordering::SeqCst);
            answer
        })
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(async move {
            self.lagging().await;
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            Ok(Some(lock(&self.sets).get(key).map_or(0, HashSet::len)))
        })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            self.meta_calls.fetch_add(1, Ordering::SeqCst);
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            let metas = lock(&self.metas);
            Ok(keys
                .iter()
                .map(|key| metas.get(key).cloned().unwrap_or(MetaRead::Absent))
                .collect())
        })
    }

    fn watch<'a>(
        &'a self,
        versions: &'a [String],
        meta: &'a [String],
    ) -> BoxFuture<'a, Result<WatchRead, StoreError>> {
        Box::pin(async move {
            lock(&self.watched).push((versions.to_vec(), meta.to_vec()));
            if !meta.is_empty() {
                self.meta_calls.fetch_add(1, Ordering::SeqCst);
            }
            let meta_fails = !meta.is_empty() && self.meta_read_fails();
            let gate = lock(&self.held_watch).clone();
            if let Some(gate) = gate {
                // nothing is ever added: the wait ends when the gate is closed
                let _closed = gate.acquire().await;
            }
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            let tokens = lock(&self.versions);
            let metas = lock(&self.metas);
            Ok(WatchRead {
                versions: versions
                    .iter()
                    .map(|key| Ok(tokens.get(key).cloned()))
                    .collect(),
                meta: meta
                    .iter()
                    .map(|key| metas.get(key).cloned().unwrap_or(MetaRead::Absent))
                    .map(|read| if meta_fails { MetaRead::Failed } else { read })
                    .collect(),
            })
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

impl Elapsed for ManualTicker {
    fn elapsed(&self) -> Duration {
        Ticker::elapsed(self)
    }
}

/// A clock that always answers the same instant.
pub struct FixedClock(pub Timestamp);

impl FixedClock {
    /// The Unix epoch.
    #[must_use]
    pub const fn epoch() -> Self {
        Self(Timestamp::UNIX_EPOCH)
    }
}

impl Clock for FixedClock {
    fn now(&self) -> Timestamp {
        self.0
    }
}

/// A waiter whose every wait is over at once.
pub struct NoWait;

impl Waiter for NoWait {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {})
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
        Box::pin(async { Err(SourceError::failed("unreachable")) })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(SourceError::failed("unreachable")) })
    }
}

/// A usage sink that records every batch it takes. Scripted answers (`script`) are given first, one for each call; when
/// the script is empty a call is answered `Ok`. A refused batch is recorded too.
#[derive(Default)]
pub struct MemoryUsageSink {
    batches: Mutex<Vec<Vec<UsageRecord>>>,
    script: Mutex<VecDeque<Result<(), UsageError>>>,
    /// The answers of `settle`, in order; `NotApplied` when empty.
    settlements: Mutex<VecDeque<Settlement>>,
    /// The batches that were applied although the answer was lost (`Lost` in the script applies when it is listed
    /// here by `applied_on_loss`).
    applied_on_loss: AtomicBool,
    settled: AtomicU64,
    abandoned: AtomicU64,
}

impl MemoryUsageSink {
    /// An empty sink.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Answer the next calls with these results, in order.
    pub fn script(&self, answers: impl IntoIterator<Item = Result<(), UsageError>>) {
        lock(&self.script).extend(answers);
    }

    /// Answer the next `settle` calls with these, in order.
    pub fn settlements(&self, answers: impl IntoIterator<Item = Settlement>) {
        lock(&self.settlements).extend(answers);
    }

    /// A scripted `Lost` answer applies the batch, as a transaction whose answer was lost on the way back.
    pub fn apply_when_lost(&self) {
        self.applied_on_loss.store(true, Ordering::SeqCst);
    }

    /// How many times `settle` was asked.
    #[must_use]
    pub fn settled(&self) -> u64 {
        self.settled.load(Ordering::SeqCst)
    }

    /// How many attempts were abandoned (`UsageSink::abandon`).
    #[must_use]
    pub fn abandoned(&self) -> u64 {
        self.abandoned.load(Ordering::SeqCst)
    }

    /// The batches received so far, in order.
    #[must_use]
    pub fn batches(&self) -> Vec<Vec<UsageRecord>> {
        lock(&self.batches).clone()
    }

    /// The sum of the counts of the batches the sink took, by flag set and flag.
    #[must_use]
    pub fn totals(&self) -> BTreeMap<(String, String), i64> {
        let mut out = BTreeMap::new();
        for record in lock(&self.batches).iter().flatten() {
            let total = out
                .entry((record.flag_set.clone(), record.flag.clone()))
                .or_insert(0_i64);
            *total = total.saturating_add(record.count);
        }
        out
    }
}

impl UsageSink for MemoryUsageSink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let answer = lock(&self.script).pop_front().unwrap_or(Ok(()));
        let lost_and_applied = matches!(answer, Err(UsageError::Lost(_)))
            && self.applied_on_loss.load(Ordering::SeqCst);
        if answer.is_ok() || lost_and_applied {
            lock(&self.batches).push(records.to_vec());
        }
        Box::pin(async move { answer })
    }

    fn settle(&self, _attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        self.settled.fetch_add(1, Ordering::SeqCst);
        let answer = lock(&self.settlements)
            .pop_front()
            .unwrap_or(Settlement::NotApplied);
        Box::pin(async move { answer })
    }

    fn abandon(&self, _attempt: AttemptId) {
        self.abandoned.fetch_add(1, Ordering::SeqCst);
    }
}

/// A waiter that resolves only when the test lets it: `tick` lets one wait resolve. No timer, no sleep.
pub struct ManualWaiter {
    permits: tokio::sync::Semaphore,
    waits: AtomicU64,
    delays: Mutex<Vec<Duration>>,
}

impl Default for ManualWaiter {
    fn default() -> Self {
        Self::new()
    }
}

impl ManualWaiter {
    /// A waiter with no tick.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            permits: tokio::sync::Semaphore::const_new(0),
            waits: AtomicU64::new(0),
            delays: Mutex::new(Vec::new()),
        }
    }

    /// Let one wait resolve.
    pub fn tick(&self) {
        self.permits.add_permits(1);
    }

    /// Take back the ticks that no wait has taken, so that none of them lets a later wait resolve.
    pub fn withdraw(&self) {
        self.permits.forget_permits(usize::MAX);
    }

    /// The delay of every wait that was asked for, in order.
    #[must_use]
    pub fn delays(&self) -> Vec<Duration> {
        lock(&self.delays).clone()
    }

    /// How many waits were asked for.
    #[must_use]
    pub fn waits(&self) -> u64 {
        self.waits.load(Ordering::SeqCst)
    }
}

impl Waiter for ManualWaiter {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        lock(&self.delays).push(delay);
        self.waits.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if let Ok(permit) = self.permits.acquire().await {
                permit.forget();
            }
        })
    }
}

/// Counts the passes of the watcher of the versions (`run_meta_watch`): the loop never waits for a pass, so a test that
/// drives the ticks waits for the pass it caused instead of sleeping.
#[derive(Debug, Default)]
pub struct Passes {
    started: AtomicU64,
    ended: AtomicU64,
}

impl Passes {
    /// The call for `run_meta_watch`: `true` when a pass starts, `false` when it ends.
    #[must_use]
    pub fn hook(self: &Arc<Self>) -> Arc<dyn Fn(bool) + Send + Sync> {
        let passes = Arc::clone(self);
        Arc::new(move |running| {
            let counter = if running {
                &passes.started
            } else {
                &passes.ended
            };
            counter.fetch_add(1, Ordering::SeqCst);
        })
    }

    /// How many passes started.
    #[must_use]
    pub fn started(&self) -> u64 {
        self.started.load(Ordering::SeqCst)
    }

    /// Let the loop run until every pass that started has ended.
    pub async fn idle(&self) {
        while self.ended.load(Ordering::SeqCst) < self.started.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    }
}

/// The S3 emulator of the emulator tests: gopherstack 1.10.4, by digest. The one place that names it in code; the
/// workflow `.github/workflows/ci.yaml` pulls the same digest (a test compares the two).
pub const GOPHERSTACK_IMAGE: &str = "ghcr.io/blackbirdworks/gopherstack@sha256:2c7909f91f62c66a4440c3299067a81621ee6d42c85bb1c1b28591273664b302";

/// The Go relay of the differential test: semaphore v1.17.0, by digest of the multi-arch index.
///
/// To refresh: `docker buildx imagetools inspect ghcr.io/blackbirdworks/semaphore:<tag>`, then change this constant
/// and the digest in the `differential` job of the workflow (a test compares the two).
pub const GO_RELAY_IMAGE: &str = "ghcr.io/blackbirdworks/semaphore@sha256:b138285c7e7df24190dba45616275a5dbec38499be6f103b764d56aa868b65b4";

/// `image` as the tests pull it: [`behind_registry`] with the prefix of the environment variable `IMAGE_REGISTRY`,
/// for a private mirror.
///
/// ```
/// let image = semaffore_testhelpers::pulled(semaffore_testhelpers::GO_RELAY_IMAGE);
/// assert!(image.ends_with(semaffore_testhelpers::GO_RELAY_IMAGE));
/// ```
#[must_use]
pub fn pulled(image: &str) -> String {
    behind_registry(&std::env::var("IMAGE_REGISTRY").unwrap_or_default(), image)
}

/// `image` with the registry `prefix` in front of its full name; as it is written when `prefix` is empty.
///
/// ```
/// let image = semaffore_testhelpers::behind_registry("mirror.example", "ghcr.io/owner/name:1");
/// assert_eq!(image, "mirror.example/ghcr.io/owner/name:1");
/// ```
#[must_use]
pub fn behind_registry(prefix: &str, image: &str) -> String {
    match prefix.trim_end_matches('/') {
        "" => image.to_owned(),
        prefix => format!("{prefix}/{image}"),
    }
}

/// A full tick of the watcher of `connection` for what is `due`, with its lines written at once, as for a connection
/// that is up. Returns how many segments could not be read.
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{Due, Segments, SystemTicker};
///
/// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// assert_eq!(semaffore_testhelpers::watch_pass(&segments, "a", Due::ALL, None).await, 0);
/// # });
/// ```
pub async fn watch_pass(
    segments: &Segments,
    connection: &str,
    due: Due,
    tracer: Option<&SharedTracer>,
) -> usize {
    let mut lines = PassLines::default();
    let unread = segments
        .watch_pass_lines(connection, due, tracer, &mut lines)
        .await;
    lines.write(connection, false);
    unread
}

/// One step of the holder of `segments`. Returns how many segments failed, on every connection together.
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{Segments, SystemTicker};
///
/// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// assert_eq!(semaffore_testhelpers::refresh_held(&segments, None).await, 0);
/// # });
/// ```
pub async fn refresh_held(segments: &Segments, tracer: Option<&SharedTracer>) -> usize {
    segments
        .refresh_held_by_connection(tracer)
        .await
        .into_iter()
        .map(|(_, failed)| failed)
        .sum()
}

/// Every check of the store of `connection`, due or not. Returns the failures that were not returned last time.
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{Segments, SystemTicker};
///
/// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// assert!(semaffore_testhelpers::probe_store(&segments, "a", None).await.is_empty());
/// # });
/// ```
pub async fn probe_store(
    segments: &Segments,
    connection: &str,
    tracer: Option<&SharedTracer>,
) -> Vec<InitError> {
    let checks = segments.checks_of(connection);
    segments.ask_store(connection, checks, tracer).await
}

/// [`Segments::checked_by_object`] for documents that came with no object: each document is a file of its own.
///
/// A file is told apart by the address of its document: keep every document alive until the last call that must not
/// share with it.
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{CallBound, ConnStates, SegmentSetup, SystemTicker};
///
/// let setup = SegmentSetup {
///     states: ConnStates::default(),
///     call: CallBound::default(),
///     stores: Default::default(),
///     prefixes: Default::default(),
///     clock: Arc::new(SystemTicker::start()),
///     lru: None,
///     max_id: 0,
///     normalize: semaffore_core::Normalize::None,
/// };
/// let segments = semaffore_testhelpers::checked_by_file(setup.build(&[]), &setup, []);
/// assert!(!segments.needs_probe("a"));
/// ```
#[must_use]
pub fn checked_by_file<'a>(
    segments: Segments,
    setup: &SegmentSetup,
    files: impl IntoIterator<Item = &'a Arc<SegmentsDocument>>,
) -> Segments {
    let files: Vec<_> = files
        .into_iter()
        .map(|file| {
            let address = Arc::as_ptr(file).addr().to_string();
            let id = FileId::new(&address, "", &[]);
            (id, Arc::clone(file))
        })
        .collect();
    segments.checked_by_object(setup, &files)
}

/// `inner` behind `per_second` requests per second.
///
/// ```
/// use semaffore_core::Monotonic;
///
/// let limited = semaffore_testhelpers::limited(
///     semaffore_testhelpers::FailingSource::default(),
///     1,
///     Monotonic::start(),
/// );
/// # let _ = limited;
/// ```
#[must_use]
pub fn limited<S: Source>(inner: S, per_second: u32, clock: impl Elapsed + 'static) -> Limited<S> {
    let limit = Arc::new(Limit::new(per_second, Arc::new(clock)));
    Limited::behind(inner, limit)
}

/// A pass of the place `place` begins; nothing for a place that is not there.
///
/// ```
/// use std::sync::Arc;
/// use std::time::Duration;
/// use semaffore_core::{TimerWaiter, Waiter};
/// use semaffore_core::{Elapsed, Monotonic};
/// use semaffore_core::Places;
///
/// let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
/// let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
/// let places = Places::new(1, Duration::from_secs(1), &clock, &waiter);
/// semaffore_testhelpers::begin_place(&places, 0);
/// semaffore_testhelpers::end_place(&places, 0, &[0]);
/// ```
pub fn begin_place(places: &Places, place: usize) {
    if let Some(refresher) = places.get(place) {
        _ = refresher.begin();
    }
}

/// A pass of the place `place` ended, with the failures of every place by its number.
pub fn end_place(places: &Places, place: usize, failures: &[usize]) {
    if let Some(refresher) = places.get(place) {
        refresher.end(failures.get(place).copied().unwrap_or(0) == 0);
    }
}

/// `body`, a `segments:` block, as a segments file the relay reads: with `apiVersion` and `kind`.
///
/// ```
/// let file = semaffore_testhelpers::segments_file("segments: []\n");
/// assert!(semaffore_config::SegmentsDocument::from_yaml_noting(&file).is_ok());
/// ```
#[must_use]
pub fn segments_file(body: &str) -> String {
    format!("apiVersion: semaphore/v1\nkind: Segments\n{body}")
}

/// A bootstrap file read as the relay reads it, with no command line flag and no variable applied over it.
///
/// ```
/// assert!(semaffore_testhelpers::bootstrap("version: 1").is_err());
/// ```
///
/// # Errors
/// As [`Bootstrap::from_yaml_with`].
pub fn bootstrap(text: &str) -> Result<Bootstrap, ConfigError> {
    Bootstrap::from_yaml_with(text, &Overrides::default())
}

/// The flags of a flag file, read as the relay reads it.
///
/// ```
/// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1}}");
/// assert!(flags.is_ok_and(|flags| flags.0.contains_key("f")));
/// ```
///
/// # Errors
/// As [`Flags::from_yaml_noting`].
pub fn flags(text: &str) -> Result<Flags, ConfigError> {
    Flags::from_yaml_noting(text).map(|(flags, _)| flags)
}

/// A segments document, read and checked as the relay reads it: the header must be there.
///
/// ```
/// assert!(semaffore_testhelpers::segments_document("segments: []").is_err());
/// ```
///
/// # Errors
/// As [`SegmentsDocument::from_yaml_noting`].
pub fn segments_document(text: &str) -> Result<SegmentsDocument, ConfigError> {
    SegmentsDocument::from_yaml_noting(text).map(|(document, _)| document)
}

/// A flag set as one load makes it: no segments yet, and a rule failure log of its own, counting into `counter`.
///
/// ```
/// use std::collections::BTreeMap;
///
/// let set = semaffore_testhelpers::flag_set(
///     "a".to_owned(),
///     Vec::new(),
///     (BTreeMap::new(), Default::default()),
///     "v1".to_owned(),
///     Default::default(),
/// );
/// assert_eq!(set.name, "a");
/// ```
#[must_use]
pub fn flag_set(
    name: String,
    api_keys: Vec<ApiKey>,
    (flags, queries): (BTreeMap<String, Flag>, Queries),
    version: String,
    counter: Arc<AtomicU64>,
) -> FlagSetState {
    let failures = Arc::new(RuleFailureLog::new(counter));
    let flags: FlagMap = flags
        .into_iter()
        .map(|(key, flag)| (key, Arc::new(prepare_flag(flag, &queries)).into()))
        .collect();
    FlagSetState::shared(
        name,
        api_keys,
        (Arc::new(flags), Arc::new(queries)),
        version,
        failures,
    )
}

/// A value of a test, built from plain words: `word_of("flag routes")` is `flag-routes`.
///
/// ```
/// assert_eq!(semaffore_testhelpers::word_of("flag routes"), "flag-routes");
/// ```
#[must_use]
pub fn word_of(words: &str) -> String {
    words.replace(' ', "-")
}

/// A value of a test in a format of its own, written in pieces that are apart by a space.
///
/// ```
/// assert_eq!(semaffore_testhelpers::joined("a @ b"), "a@b");
/// ```
#[must_use]
pub fn joined(pieces: &str) -> String {
    pieces.replace(' ', "")
}

/// The places a fixture holds where a key that bears a secret stands, and the pieces of its name.
const PLACES: [(&str, &str); 9] = [
    ("%w", "pass word"),
    ("%a", "secret Access Key"),
    ("%t", "session Token"),
    ("%i", "access Key Id"),
    ("%e", "external Id"),
    ("%k", "api Keys"),
    ("%d", "admin Keys"),
    ("%h", "Author ization"),
    ("%s", "sec ret"),
];

/// A fixture with the names of its secret-bearing keys written in their places.
///
/// ```
/// let filled = semaffore_testhelpers::fill("%k: []");
/// assert!(filled.ends_with("Keys: []"));
/// ```
///
/// # Panics
///
/// Panics on a place, `%` and a small letter, that has no name.
#[must_use]
pub fn fill(fixture: &str) -> String {
    let filled = PLACES
        .iter()
        .fold(fixture.to_owned(), |text, (place, name)| {
            text.replace(place, &joined(name))
        });
    let unknown = filled
        .split('%')
        .skip(1)
        .any(|rest| rest.starts_with(|c: char| c.is_ascii_lowercase()));
    assert!(!unknown, "a place of a fixture has no name");
    filled
}
