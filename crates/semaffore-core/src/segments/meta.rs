//! The metadata of the segment writer, read off the request path (port of semaphore `valkeysegment` `RefreshMeta`,
//! `probeMeta`, `disableMeta`, `retryMeta`, and of the version poll of `segmentruntime`).
//!
//! The state of a connection (is the read denied, when is the next try, has the denial been told) belongs to the
//! connection, as semaphore keeps it on the provider that every flag set shares: [`ConnStates`] hands one
//! [`ConnState`] to every flag set that uses the connection. One read per connection covers the segments of one
//! segments file, whichever flag sets list it ([`Segments::watch_pass_lines`]); the metadata table is the file's too.

mod held_sets;

mod reads;

mod passes;

use super::BreakerState;
use super::gate::Gate;
use crate::store::{Command, MetaFault, MetaRead, SdkMeta, StoreError};
use parking_lot::{Mutex, MutexGuard};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{FileId, MetaTable, Segments};
use crate::{
    segments::ReadClass,
    trace::{Attr, BackgroundSpan, Component, SharedTracer},
};

/// How soon a snapshot that never loaded is read again (semaphore `firstPollSpread`).
const UNLOADED_RETRY: Duration = Duration::from_secs(1);

/// The longest spread of the first poll of a binding (semaphore `firstPollSpread`).
const FIRST_POLL_SPREAD: Duration = Duration::from_secs(1);

/// How many snapshot intervals a set may go without a refresh that worked before it answers STALE (semaphore
/// `overdueAfter`).
const OVERDUE_AFTER: u32 = 3;

/// First wait before the read of the metadata is tried again after a denial, and the longest wait (as semaphore
/// `recheck`).
const META_RECHECK_FIRST: Duration = Duration::from_mins(1);
const META_RECHECK_MAX: Duration = Duration::from_mins(15);

/// The answer of a metadata read about a snapshot set.
#[derive(Debug, Clone)]
enum Said {
    /// A format that is read, with its version token.
    Token(Option<String>),
    Unsupported,
}

/// What was last said of one metadata key of a snapshot. The segments that follow the key hold it, so it is gone
/// with the last of them: nothing is pulled by an answer the relay no longer follows.
#[derive(Debug, Default)]
pub(super) struct SaidCell(Mutex<Option<Said>>);

/// Cache-line-padded stripe for hot per-lookup counters so concurrent cores do not bounce one cache line.
#[repr(align(64))]
#[derive(Debug, Default)]
struct LookupStripe {
    lookups: AtomicU64,
    cache_hits: AtomicU64,
}

const LOOKUP_STRIPES: usize = 16;

thread_local! {
    static THREAD_STRIPE: usize = {
        let mut hasher = std::hash::DefaultHasher::new();
        std::hash::Hash::hash(&std::thread::current().id(), &mut hasher);
        usize::try_from(std::hash::Hasher::finish(&hasher)).unwrap_or(0) & (LOOKUP_STRIPES - 1)
    };
}

fn stripe_index() -> usize {
    THREAD_STRIPE.with(|&idx| idx)
}

#[derive(Debug, Default)]
struct LookupStripes([LookupStripe; LOOKUP_STRIPES]);

impl LookupStripes {
    fn current(&self) -> Option<&LookupStripe> {
        let idx = stripe_index();
        self.0.get(idx).or_else(|| self.0.first())
    }

    fn totals(&self) -> (u64, u64) {
        self.0.iter().fold((0_u64, 0_u64), |(lookups, hits), s| {
            (
                lookups.saturating_add(s.lookups.load(Ordering::Relaxed)),
                hits.saturating_add(s.cache_hits.load(Ordering::Relaxed)),
            )
        })
    }
}

/// What one connection remembers about the metadata read, whatever the flag set.
#[derive(Debug, Default)]
pub struct ConnState {
    /// While the store denies the read: when the next try is due and the wait after a failed one. The presence is
    /// also the "told once" mark of the denial.
    off: Mutex<Option<(Duration, Duration)>>,
    /// One read of the connection at a time (the first read at build and the watcher): the decision to read and what the
    /// read found are one step for the state, as semaphore reads through one provider.
    gate: tokio::sync::Mutex<()>,
    /// What the last answered read of each metadata key of a snapshot said, for any binding of the connection that
    /// follows the key ([`SaidCell`]). A build that skips the read pulls by it.
    said: Mutex<HashMap<String, Weak<SaidCell>>>,
    /// The last call of any kind failed (semaphore `Provider.Health`).
    failing: AtomicBool,
    /// The last call of a lookup failed: what `/info` says of the lookup segments (semaphore's resolver `Health`).
    lookups_failing: AtomicBool,
    /// What the calls of lookups and pulls told last (semaphore `connection.observe`).
    calls: Mutex<Calls>,
    /// Striped lookups and cache hits to avoid cross-core cache-line bouncing on hot evaluation paths.
    lookup_stripes: LookupStripes,
    store_errors: AtomicU64,
    /// Lookups left unknown, by [`UnknownReason`].
    unknown: [AtomicU64; 5],
    /// The store calls of the lookups and of the background work, by kind.
    store_calls: StoreCallCounters,
    /// Changes of the breakers into the closed, open and half open state.
    transitions: [AtomicU64; 3],
    /// The cap on the lookup calls of this connection, made by the first miss when one is configured.
    cap: OnceLock<Gate>,
    /// Lookups refused by the cap.
    refused: AtomicU64,
    /// The name of the connection, for [`LookupTimer`]: copied without an allocation.
    name: Arc<str>,
    /// See [`ConnStates::time_lookups`].
    timer: Arc<OnceLock<Arc<dyn LookupTimer>>>,
}

#[derive(Debug, Default)]
struct StoreCallCounters {
    round_trips: AtomicU64,
    members_commands: AtomicU64,
    exists_commands: AtomicU64,
    snapshot_loads: AtomicU64,
    meta_reads: AtomicU64,
}

/// What the relay asked of the store of one connection, since it started.
///
/// ```
/// use semaffore_core::StoreCalls;
///
/// assert_eq!(StoreCalls::default().round_trips, 0);
/// ```
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StoreCalls {
    /// Store calls made for lookups.
    pub round_trips: u64,
    /// `SMISMEMBER` commands of those calls.
    pub members_commands: u64,
    /// `EXISTS` commands of those calls.
    pub exists_commands: u64,
    /// Snapshot sets read.
    pub snapshot_loads: u64,
    /// Reads of the version and metadata keys that asked for metadata.
    pub meta_reads: u64,
}

/// How one store call of the lookups ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupOutcome {
    /// Every command was answered.
    Ok,
    /// The call, or one of its commands, failed.
    Error,
    /// The call ran over its bound.
    Timeout,
}

impl LookupOutcome {
    /// The word of the metric attribute.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Timeout => "timeout",
        }
    }
}

/// Is told of each store call of the lookups, never of an answer from memory.
pub trait LookupTimer: std::fmt::Debug + Send + Sync {
    /// The call to the store of `connection` ended after `took`.
    fn ran(&self, connection: &Arc<str>, took: Duration, outcome: LookupOutcome);
}

/// Why a lookup stayed unknown (the reasons of semaphore `resolver.Reason` that the relay can meet).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnknownReason {
    Store,
    CircuitOpen,
    Timeout,
    UnsupportedFormat,
    Unanswered,
}

/// The words of the reasons, in the order of [`UnknownReason`].
pub(super) const UNKNOWN_REASONS: [&str; 5] = [
    "store",
    "circuit_open",
    "timeout",
    "unsupported_format",
    "unanswered",
];

impl ConnState {
    pub(crate) fn count_lookup(&self, hit: bool) {
        if let Some(stripe) = self.lookup_stripes.current() {
            stripe.lookups.fetch_add(1, Ordering::Relaxed);
            if hit {
                stripe.cache_hits.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// A lookup already counted that the cache answered after all.
    pub(crate) fn count_late_hit(&self) {
        if let Some(stripe) = self.lookup_stripes.current() {
            stripe.cache_hits.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// One lookup call that carries `commands` goes to the store.
    pub(super) fn count_round_trip(&self, commands: &[Command]) {
        let calls = &self.store_calls;
        calls.round_trips.fetch_add(1, Ordering::Relaxed);
        for command in commands {
            match command {
                Command::Members { .. } => &calls.members_commands,
                Command::Exists { .. } => &calls.exists_commands,
            }
            .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn count_snapshot_load(&self) {
        self.store_calls
            .snapshot_loads
            .fetch_add(1, Ordering::Relaxed);
    }

    fn count_meta_read(&self) {
        self.store_calls.meta_reads.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn store_calls(&self) -> StoreCalls {
        let calls = &self.store_calls;
        StoreCalls {
            round_trips: calls.round_trips.load(Ordering::Relaxed),
            members_commands: calls.members_commands.load(Ordering::Relaxed),
            exists_commands: calls.exists_commands.load(Ordering::Relaxed),
            snapshot_loads: calls.snapshot_loads.load(Ordering::Relaxed),
            meta_reads: calls.meta_reads.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn count_store_error(&self) {
        self.store_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn count_unknown(&self, reason: UnknownReason) {
        let [store, circuit_open, timeout, unsupported_format, unanswered] = &self.unknown;
        match reason {
            UnknownReason::Store => store,
            UnknownReason::CircuitOpen => circuit_open,
            UnknownReason::Timeout => timeout,
            UnknownReason::UnsupportedFormat => unsupported_format,
            UnknownReason::Unanswered => unanswered,
        }
        .fetch_add(1, Ordering::Relaxed);
    }

    /// The cap of this connection, of `limit` calls; the first limit asked for stands.
    pub(super) fn cap(&self, limit: NonZeroUsize) -> &Gate {
        self.cap.get_or_init(|| Gate::new(limit.get()))
    }

    pub(super) fn count_refused(&self) {
        self.refused.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn refused_count(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    pub(super) fn count_transition(&self, entered: BreakerState) {
        let [closed, open, half_open] = &self.transitions;
        match entered {
            BreakerState::Closed => closed,
            BreakerState::Open => open,
            BreakerState::HalfOpen => half_open,
        }
        .fetch_add(1, Ordering::Relaxed);
    }

    /// Lookups left unknown by reason, and breaker changes by the state entered.
    pub(super) fn event_counts(&self) -> ([u64; 5], [u64; 3]) {
        (
            self.unknown.each_ref().map(|c| c.load(Ordering::Relaxed)),
            self.transitions
                .each_ref()
                .map(|c| c.load(Ordering::Relaxed)),
        )
    }

    pub(super) fn time_lookup(&self, took: Duration, outcome: LookupOutcome) {
        if let Some(timer) = self.timer.get() {
            timer.ran(&self.name, took, outcome);
        }
    }

    /// Lookups, cache hits and store errors.
    pub(crate) fn counts(&self) -> (u64, u64, u64) {
        let (lookups, cache_hits) = self.lookup_stripes.totals();
        (
            lookups,
            cache_hits,
            self.store_errors.load(Ordering::Relaxed),
        )
    }
}

/// The state of the calls of the lookups and of the snapshot pulls of a connection.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Calls {
    #[default]
    Unknown,
    Working,
    /// With the count of the calls that failed.
    Failing(u64),
}

/// What a read of the connection found, for the state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// The store denied the read.
    Denied,
    /// The read is off and this try got no answer.
    StillOff,
    /// The store answered (or the read was never off).
    Read,
}

/// One reading of a connection: what is due, and whether the versions are part of it.
struct Tick<'a> {
    connection: &'a str,
    due: Due,
    versions: bool,
    tracer: Option<&'a SharedTracer>,
    share: &'a mut PassShare,
}

impl ConnState {
    /// The cell of `key`: the one its followers hold, or an empty one when it has none.
    pub(super) fn said_of(&self, key: &str) -> Arc<SaidCell> {
        let mut said = self.said.lock();
        if let Some(cell) = said.get(key).and_then(Weak::upgrade) {
            return cell;
        }
        // dead cells are dropped only when the map is full, and room is made: not one scan for each new key
        if said.len() == said.capacity() {
            said.retain(|_, cell| cell.strong_count() > 0);
            let live = said.len().saturating_add(1);
            said.reserve(live);
        }
        let cell = Arc::default();
        said.insert(key.to_owned(), Arc::downgrade(&cell));
        cell
    }

    /// The cell of `key` when a snapshot follows it.
    fn live_said(&self, key: &str) -> Option<Arc<SaidCell>> {
        self.said.lock().get(key).and_then(Weak::upgrade)
    }

    /// Keeps how the last call ended.
    pub(super) fn record(&self, ok: bool) {
        self.failing.store(!ok, Ordering::Release);
    }

    /// Did the last call fail?
    pub(super) fn is_failing(&self) -> bool {
        self.failing.load(Ordering::Acquire)
    }

    /// The call of a lookup ended.
    pub(super) fn observe_lookup(&self, connection: &str, result: Result<(), StoreError>) {
        self.lookups_failing
            .store(result.is_err(), Ordering::Release);
        self.observe_call(connection, result);
    }

    pub(super) fn lookups_failing(&self) -> bool {
        self.lookups_failing.load(Ordering::Acquire)
    }

    /// The call of a lookup or of a pull ended: tells the first failure and the recovery, once each.
    pub(super) fn observe_call(&self, connection: &str, result: Result<(), StoreError>) {
        self.record(result.is_ok());
        let mut calls = self.calls.lock();
        match (result, *calls) {
            (Ok(()), Calls::Working) => {}
            (Ok(()), Calls::Unknown) => {
                tracing::info!(connection = %connection, "a segment store answered its first lookup");
                *calls = Calls::Working;
            }
            (Ok(()), Calls::Failing(failed)) => {
                tracing::info!(connection = %connection, failed, "a segment store recovered");
                *calls = Calls::Working;
            }
            (Err(_), Calls::Failing(failed)) => {
                *calls = Calls::Failing(failed.saturating_add(1));
            }
            (Err(error), Calls::Unknown | Calls::Working) => {
                tracing::warn!(
                    connection = %connection,
                    error = %error,
                    "a segment store is failing: its segments answer STORE_ERROR and each flag follows the onError of its segment"
                );
                *calls = Calls::Failing(1);
            }
        }
    }

    /// May the metadata be read now? A denied connection is not read until its try is due.
    fn due(&self, now: Duration) -> bool {
        self.off.lock().is_none_or(|(due, _)| now >= due)
    }

    /// Is the read denied (off)?
    #[must_use]
    pub fn is_off(&self) -> bool {
        self.off.lock().is_some()
    }

    /// Record what one read found: one warning for the change into the denial, one wait that doubles from a minute to
    /// 15 minutes while the denial lasts, and only an answer ends it.
    fn observe(&self, connection: &str, denied: bool, answered: bool, now: Duration) -> Verdict {
        let mut off = self.off.lock();
        if denied {
            let wait = if let Some((_, wait)) = *off {
                wait.saturating_mul(2).min(META_RECHECK_MAX)
            } else {
                tracing::warn!(
                    connection = %connection,
                    "the user may not read the metadata of the segment writer (HMGET): it is not followed; a snapshot segment with no version is read in full at every refresh and a lookup segment keeps its cached answers until their time-to-live; the relay tries again after one minute, then at twice the wait up to 15 minutes"
                );
                META_RECHECK_FIRST
            };
            *off = Some((now.saturating_add(wait), wait));
            return Verdict::Denied;
        }
        let Some((_, wait)) = *off else {
            return Verdict::Read;
        };
        if !answered {
            // only an answer ends the denial: a read that failed leaves it off and the wait doubles
            let wait = wait.saturating_mul(2).min(META_RECHECK_MAX);
            *off = Some((now.saturating_add(wait), wait));
            return Verdict::StillOff;
        }
        *off = None;
        drop(off);
        tracing::info!(connection = %connection, "the user may read the metadata of the segment writer again: it is followed again");
        Verdict::Read
    }
}

/// Each binding that is held, with its place in the order they were made.
type Units = HashMap<FileId, (u64, Weak<Segments>)>;

/// The state of every connection, by name.
///
/// Cloning shares it: the bootstrap wiring makes one and hands it to the [`super::SegmentSetup`], so every flag set sees
/// the same state and a reload keeps it. The bootstrap file is read once, so a connection lives as long as the relay.
#[derive(Debug, Clone, Default)]
pub struct ConnStates {
    conns: Arc<Mutex<HashMap<String, Arc<ConnState>>>>,
    /// The binding of each segments file that a flag set still holds.
    units: Arc<Mutex<Units>>,
    /// See [`ConnStates::adopting`].
    holders: Arc<Mutex<()>>,
    /// See [`ConnStates::members_installed`].
    installed: Arc<tokio::sync::Notify>,
    /// Shared with every [`ConnState`].
    timer: Arc<OnceLock<Arc<dyn LookupTimer>>>,
    /// Lists of members written into rules, see [`ConnStates::member_lists`].
    member_lists: Arc<AtomicU64>,
    /// The owner of the store calls of lookups, which may outlive their requests. Lock-free, as a request spawns here
    /// (`AGENTS.md`, rule 6).
    pub(super) calls: TaskTracker,
    /// Cancelled by [`ConnStates::end_calls`]; every call runs under it.
    pub(super) end: CancellationToken,
}

impl ConnStates {
    /// Waits until no store call of a lookup runs. A call outlives its request, so a stop waits here once nothing
    /// asks any more; each call ends at its bound (`lookupTimeout`).
    ///
    /// ```
    /// use semaffore_core::ConnStates;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// ConnStates::default().calls_ended().await;
    /// # }
    /// ```
    pub async fn calls_ended(&self) {
        // a closed tracker still takes tasks; closed only says that the wait may end once none runs
        self.calls.close();
        self.calls.wait().await;
    }

    /// Ends every store call of a lookup that still runs and waits until each is gone, for a stop whose bound passed:
    /// none uses a store after this returns. A request that waits for an ended call answers by the `onError` of its
    /// segment, and a call asked for later ends before it reaches the store.
    ///
    /// ```
    /// use semaffore_core::ConnStates;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// ConnStates::default().end_calls().await;
    /// # }
    /// ```
    pub async fn end_calls(&self) {
        self.end.cancel();
        self.calls_ended().await;
    }

    /// Waits until a snapshot segment of one of these connections gets the members of a load (semaphore
    /// `Engine.SnapshotChanged`). A load that ends while nothing waits is kept for the next wait, several as one. For
    /// one reader.
    ///
    /// ```
    /// use semaffore_core::ConnStates;
    ///
    /// let states = ConnStates::default();
    /// let _next_load = states.members_installed();
    /// ```
    pub async fn members_installed(&self) {
        self.installed.notified().await;
    }

    /// The members of a load are in place.
    pub(super) fn tell_installed(&self) {
        self.installed.notify_one();
    }

    /// The binding of `file`, made by `make` the first time: one for all the flag sets that hold this file (semaphore
    /// `flagdata.objectName`: connection, key and content), for as long as one of them holds it.
    /// `make` is given the binding that was made last of the other contents of the same file that are still held.
    pub(super) fn unit(
        &self,
        file: &FileId,
        make: impl FnOnce(Option<Arc<Segments>>) -> Segments,
    ) -> Arc<Segments> {
        // a file whose content has no checksum cannot be told from another version of it
        if !file.has_digest() {
            return Arc::new(make(None));
        }
        let mut units = self.units.lock();
        units.retain(|_, (_, held)| held.strong_count() > 0);
        if let Some(unit) = units.get(file).and_then(|(_, held)| held.upgrade()) {
            return unit;
        }
        let last = units
            .iter()
            .filter(|(id, _)| id.same_object(file))
            .max_by_key(|(_, (turn, _))| *turn);
        let turn = last.map_or(0, |(_, (turn, _))| turn.saturating_add(1));
        let earlier = last.and_then(|(_, (_, held))| held.upgrade());
        let unit = Arc::new(make(earlier));
        units.insert(file.clone(), (turn, Arc::downgrade(&unit)));
        unit
    }

    /// Held while a flag set takes or leaves segments of a binding, so that who holds what does not change beneath it.
    pub(super) fn adopting(&self) -> MutexGuard<'_, ()> {
        self.holders.lock()
    }

    /// The state of a connection, made on first use.
    #[must_use]
    pub fn of(&self, connection: &str) -> Arc<ConnState> {
        let mut conns = self.conns.lock();
        // asked for each call to a store: the name is copied once, when the connection is first seen
        if let Some(state) = conns.get(connection) {
            return Arc::clone(state);
        }
        let made = Arc::new(ConnState {
            name: Arc::from(connection),
            timer: Arc::clone(&self.timer),
            ..ConnState::default()
        });
        conns.insert(connection.to_owned(), Arc::clone(&made));
        drop(conns);
        made
    }

    pub(super) fn count_member_list(&self) {
        self.member_lists.fetch_add(1, Ordering::Relaxed);
    }

    /// How many lists of members were made for the rules that are evaluated in the client, since the relay started.
    ///
    /// ```
    /// use semaffore_core::ConnStates;
    ///
    /// assert_eq!(ConnStates::default().member_lists(), 0);
    /// ```
    #[must_use]
    pub fn member_lists(&self) -> u64 {
        self.member_lists.load(Ordering::Relaxed)
    }

    /// From now on `timer` is told of every store call of the lookups of these connections. The first one stands.
    ///
    /// ```
    /// use semaffore_core::{ConnStates, LookupOutcome, LookupTimer};
    ///
    /// #[derive(Debug)]
    /// struct Silent;
    ///
    /// impl LookupTimer for Silent {
    ///     fn ran(&self, _: &std::sync::Arc<str>, _: std::time::Duration, _: LookupOutcome) {}
    /// }
    ///
    /// ConnStates::default().time_lookups(std::sync::Arc::new(Silent));
    /// ```
    pub fn time_lookups(&self, timer: Arc<dyn LookupTimer>) {
        // a second one is not taken: a relay has one set of instruments
        drop(self.timer.set(timer));
    }
}

/// What one read of the metadata of one connection found, for the segments of one flag set.
#[derive(Default)]
struct MetaPass {
    seen: HashMap<String, SdkMeta>,
    failed: HashSet<String>,
    bad: HashMap<String, MetaFault>,
    /// With the number of the format, when it is one.
    unsupported: HashMap<String, (Option<u64>, bool)>,
    /// The segments whose read was refused.
    denied: HashSet<String>,
    /// At least one key was answered (a set hash, no hash, or a key of another kind), so the store did read it.
    answered: bool,
}

/// `(segment, key)` of the segments of one flag set that follow a version of one connection.
type Keys = Vec<(String, String)>;

/// The keys one read of a connection asked for, and those it could not read.
struct Answered<'a> {
    connection: &'a str,
    segs: &'a Keys,
    failed: &'a HashSet<String>,
}

impl<'a> Answered<'a> {
    /// The segments the read answered for.
    fn names(&self) -> impl Iterator<Item = &'a String> {
        let failed = self.failed;
        self.segs
            .iter()
            .map(|(name, _)| name)
            .filter(move |name| !failed.contains(*name))
    }
}

/// What the last good read said of the segments that failed now stands; a hash that is newly malformed, or
/// malformed in another way, is told. Returns whether there was one.
fn keep_last_read(
    table: &MetaTable,
    answered: &Answered<'_>,
    seen: &mut HashMap<String, SdkMeta>,
    bad: &mut HashMap<String, MetaFault>,
) -> bool {
    let connection = answered.connection;
    for (name, _) in answered.segs {
        if answered.failed.contains(name) {
            if let Some(meta) = table.seen.get(name) {
                seen.insert(name.clone(), meta.clone());
            }
            if let Some(fault) = table.bad.get(name) {
                bad.insert(name.clone(), fault.clone());
            }
        }
    }
    let mut newly = false;
    for (name, fault) in &*bad {
        if table.bad.get(name) != Some(fault) {
            newly = true;
            tracing::warn!(connection = %connection, segment = %name, fault = %fault, "the metadata of the segment is malformed: read as a segment with no metadata");
        }
    }
    newly
}

/// What these segments want read at one tick of the watcher: the declared version keys and the metadata keys.
#[derive(Default)]
struct Wants {
    versions: Keys,
    meta: Keys,
}

/// What one pass of a connection has read already, for the bindings that serve the same (semaphore `passShare`).
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{Due, PassLines, PassShare, Segments, SystemTicker};
///
/// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
/// let (mut lines, mut share) = (PassLines::default(), PassShare::default());
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// // one share for the whole pass: each binding of the connection reads with it
/// for binding in [&segments, &segments] {
///     let pass = ("audiences", Due::ALL);
///     let unread = binding.watch_pass_shared(pass, None, &mut lines, &mut share).await;
///     assert_eq!(unread, 0);
/// }
/// # });
/// assert!(lines.is_empty());
/// ```
#[derive(Default)]
pub struct PassShare {
    /// The read of a version key, by the address of what the lookup segments that follow it share.
    versions: HashMap<usize, Result<Option<String>, StoreError>>,
    /// How the refresh of a snapshot set ended, by the address of the set.
    sets: HashMap<usize, Option<ReadClass>>,
}

/// The answers of version keys that are read already, by segment name.
type Known = HashMap<String, Result<Option<String>, StoreError>>;

/// The outcome of a refresh of a set that another binding of the pass did: how it failed, if it did.
struct Taken(Option<ReadClass>);

/// Which groups of segments are due at one tick: as semaphore `segBinding` keeps one due time for its snapshot segments
/// and one for its lookup segments.
///
/// # Examples
///
/// ```
/// use semaffore_core::Due;
///
/// assert!(Due::ALL.snapshots && Due::ALL.lookups);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Due {
    /// The snapshot segments are refreshed.
    pub snapshots: bool,
    /// The lookup segments are read.
    pub lookups: bool,
}

impl Due {
    /// Both groups.
    pub const ALL: Self = Self {
        snapshots: true,
        lookups: true,
    };
}

/// How often the segments of a connection are read.
///
/// The shortest interval of the snapshot segments and of the lookup segments that follow a version (semaphore
/// `segBinding.snapInterval`, `lookupInterval`, `minInterval`). `None`: the group follows nothing.
///
/// # Examples
///
/// ```
/// use semaffore_core::Plan;
///
/// // the default follows nothing
/// assert_eq!((Plan::default().snapshots, Plan::default().lookups), (None, None));
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Plan {
    /// The interval of the snapshot segments.
    pub snapshots: Option<Duration>,
    /// The interval of the lookup segments.
    pub lookups: Option<Duration>,
}

/// What one binding (these segments on one connection, semaphore `segBinding`) keeps between two ticks: the absolute
/// due times, and what it told about its failures.
#[derive(Debug, Default)]
pub(super) struct Watch {
    armed: bool,
    plan: Plan,
    /// The watcher time of the last tick that asked.
    now: Duration,
    /// When the first poll is due (the first tick plus the spread).
    first: Duration,
    /// `lastOK`: when each snapshot set was last refreshed (or first seen failing), for the overdue rule.
    pub(super) last_ok: HashMap<String, Duration>,
    /// `snapNext`: when the snapshot segments are refreshed again.
    snap_next: Duration,
    /// `lookupNext`: when the lookup segments are read again.
    lookup_next: Duration,
    /// When a snapshot that never loaded is tried again.
    retry_next: Duration,
    /// When a check of the store that has not passed is asked again.
    /// `metaErr`: the text of the metadata failure told last (`failureNote`).
    meta_text: Option<String>,
    /// `lastClass`: the class of the failure told last for each snapshot segment.
    pub(super) classes: HashMap<String, ReadClass>,
}

/// What one tick decided for a snapshot segment.
enum Refresh {
    /// The version is the one the set was read under.
    Current,
    /// The set is pulled again, under this token.
    Pull(Option<String>),
    /// The version could not be read.
    Failed,
}

/// Outcome of the metadata part of a watcher pass, for [`Segments::tell`].
enum MetaOutcome {
    /// Metadata was not read on this pass.
    Skipped,
    /// Metadata was read without error.
    Ok,
    /// Metadata failed with this error text.
    Failed(String),
}

/// Failure summary of one watcher pass, passed to [`Segments::tell`].
struct TickReport<'a> {
    connection: &'a str,
    version_failure: Option<(usize, String)>,
    meta: MetaOutcome,
    outcomes: &'a [(String, Option<ReadClass>)],
}

/// Inputs to [`Segments::apply_metas`] for one connection's metadata read.
struct MetaApply<'a> {
    wanted: &'a Keys,
    reads: Option<Vec<MetaRead>>,
    /// Why a segment of this read that is failed could not be read.
    failure: StoreError,
    state: &'a ConnState,
    now: Duration,
    connection: &'a str,
    settle: bool,
}

/// Result of applying declared version reads for one watcher pass.
struct VersionOutcome<'a> {
    results: HashMap<&'a str, Result<Option<String>, StoreError>>,
    failed: usize,
    text: Option<String>,
}

pub(super) fn segment_span(
    tracer: Option<&SharedTracer>,
    operation: &str,
    connection: &str,
) -> BackgroundSpan {
    let mut span = BackgroundSpan::start(
        tracer,
        Component::Segments,
        operation,
        "segment store refresh failed",
    );
    span.set_with("semaphore.segment.connection", || {
        Attr::Str(connection.to_owned())
    });
    span
}

impl Segments {
    /// Mark the segments whose metadata is in a format the relay does not read, and tell of each change.
    fn note_formats(
        &self,
        table: &mut MetaTable,
        answered: &Answered<'_>,
        unsupported: &HashMap<String, (Option<u64>, bool)>,
    ) {
        let connection = answered.connection;
        // a read that failed says nothing of the format: what the last good read said stands
        for name in answered.names() {
            let found = unsupported.get(name);
            let before = match found {
                Some(format) => table.unsupported.insert(name.clone(), *format),
                None => table.unsupported.remove(name),
            };
            // applied at every read, as semaphore does (`inspectSegmentList`): a content that a reload made shares the
            // segment with the earlier one, which may have marked it, while this table has nothing about it yet
            self.set_unsupported(name, found.is_some());
            if before.map(|(format, _)| format) == found.map(|(format, _)| *format) {
                continue;
            }
            match found {
                Some((format, _)) => {
                    let format = format.map_or_else(|| "invalid".to_owned(), |n| n.to_string());
                    tracing::warn!(connection = %connection, segment = %name, format = %format, supportedFormat = 1, "a segment uses an unsupported metadata format");
                }
                None => {
                    tracing::info!(connection = %connection, segment = %name, supportedFormat = 1, "a segment metadata format is supported again");
                }
            }
        }
    }

    /// Tell of each segment whose writer records other settings than the relay has, once while they stay the same.
    fn note_mismatches(
        &self,
        table: &mut MetaTable,
        answered: &Answered<'_>,
        seen: &HashMap<String, SdkMeta>,
    ) {
        let connection = answered.connection;
        // as for the format, a read that failed says nothing of the writer's settings
        for name in answered.names() {
            let differ = seen.get(name).map(|meta| self.mismatches(name, meta));
            let told = differ
                .unwrap_or_default()
                .iter()
                .map(|m| format!("{}:{}!={}", m.field, m.writer, m.relay))
                .collect::<Vec<_>>()
                .join(",");
            if told.is_empty() {
                let recorded = seen.get(name).is_some_and(|meta| meta.version.is_some());
                if table.mismatched.remove(name).is_some() && recorded {
                    tracing::info!(connection = %connection, segment = %name, "segment writer settings match the relay configuration again");
                }
            } else if table.mismatched.insert(name.clone(), told.clone()).as_ref() != Some(&told) {
                tracing::warn!(connection = %connection, segment = %name, mismatches = %told, "a segment writer setting differs from the relay configuration");
            }
        }
    }
}
