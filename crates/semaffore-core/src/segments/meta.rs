//! The metadata of the segment writer, read off the request path (port of semaphore `valkeysegment` `RefreshMeta`,
//! `probeMeta`, `disableMeta`, `retryMeta`, and of the version poll of `segmentruntime`).
//!
//! The state of a connection (is the read denied, when is the next try, has the denial been told) belongs to the
//! connection, as semaphore keeps it on the provider that every flag set shares: [`ConnStates`] hands one
//! [`ConnState`] to every flag set that uses the connection. One read per connection covers the segments of one
//! segments file, whichever flag sets list it ([`Segments::watch_pass_lines`]); the metadata table is the file's too.

use super::BreakerState;
use super::gate::Gate;
use super::snapshots::PullEnd;
use crate::store::{Command, Members, MetaFault, MetaRead, SdkMeta, StoreError, WatchRead};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{
    DEFAULT_VERSION_INTERVAL, FileId, HeldSet, MetaTable, PassLines, Segments, SnapshotVersion,
    StoreCheck, lock,
};
use crate::{
    segments::PassLine,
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
    /// Ids looked up in the lookup segments, those the relay answered itself, and failed lookup calls and pulls: for
    /// the metrics, since the start of the relay.
    lookups: AtomicU64,
    cache_hits: AtomicU64,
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
        self.lookups.fetch_add(1, Ordering::Relaxed);
        if hit {
            self.count_late_hit();
        }
    }

    /// A lookup already counted that the cache answered after all.
    pub(crate) fn count_late_hit(&self) {
        self.cache_hits.fetch_add(1, Ordering::Relaxed);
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
        (
            self.lookups.load(Ordering::Relaxed),
            self.cache_hits.load(Ordering::Relaxed),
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
        let mut said = lock(&self.said);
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
        lock(&self.said).get(key).and_then(Weak::upgrade)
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
        let mut calls = lock(&self.calls);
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
        lock(&self.off).is_none_or(|(due, _)| now >= due)
    }

    /// Is the read denied (off)?
    #[must_use]
    pub fn is_off(&self) -> bool {
        lock(&self.off).is_some()
    }

    /// Record what one read found: one warning for the change into the denial, one wait that doubles from a minute to
    /// 15 minutes while the denial lasts, and only an answer ends it.
    fn observe(&self, connection: &str, denied: bool, answered: bool, now: Duration) -> Verdict {
        let mut off = lock(&self.off);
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
        let mut units = lock(&self.units);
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
        lock(&self.holders)
    }

    /// The state of a connection, made on first use.
    #[must_use]
    pub fn of(&self, connection: &str) -> Arc<ConnState> {
        let mut conns = lock(&self.conns);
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
    denied: bool,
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
    /// What the segments of a connection follow, and how often. Every snapshot segment counts: with a
    /// declared key its interval, otherwise the default (`bindObject`).
    #[must_use]
    pub fn watch_plan(&self, connection: &str) -> Plan {
        let snapshots = self
            .used_snapshots()
            .map(|(_, snap)| snap)
            .filter(|snap| snap.spec.connection == connection)
            .map(|snap| match &snap.spec.version {
                SnapshotVersion::Key(_) => snap.spec.interval,
                SnapshotVersion::Always | SnapshotVersion::Fixed => DEFAULT_VERSION_INTERVAL,
            })
            .min();
        let lookups = self
            .used_lookups()
            .map(|(_, seg)| seg)
            .filter(|seg| seg.spec.connection == connection)
            .filter_map(|seg| {
                if seg.spec.version_key.is_some() {
                    Some(seg.spec.interval)
                } else {
                    seg.spec.meta_key.as_ref().map(|_| DEFAULT_VERSION_INTERVAL)
                }
            })
            .min();
        Plan { snapshots, lookups }
    }

    /// The connections these segments poll.
    #[must_use]
    pub fn meta_connections(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .used_snapshots()
            .map(|(_, s)| &s.spec.connection)
            .chain(self.used_lookups().map(|(_, s)| &s.spec.connection))
            .filter(|connection| self.watch_plan(connection) != Plan::default())
            .cloned()
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    /// Which groups of this binding are due at `now` (the time of the watcher, the sum of its ticks), and schedule the
    /// next time of each (semaphore `segBinding.due` and `poll`). The first tick arms the binding: its first poll is due
    /// after a spread of `jitter(min(interval, 1 s))` (`firstPollSpread`), and both groups start due at once
    /// (`snapNext` and `lookupNext` start at 0); after a read the group is due an interval later. The due times are
    /// absolute and live with the segments: a reload that keeps the segments moves nothing. A snapshot that never
    /// loaded is tried again after a second (`nextWake`). An idle tick does no heap work.
    #[must_use]
    pub fn watch_due(
        &self,
        connection: &str,
        now: Duration,
        jitter: &mut dyn FnMut(Duration) -> Duration,
    ) -> Due {
        let mut watches = lock(&self.watch);
        let none = Due {
            snapshots: false,
            lookups: false,
        };
        if !watches.get(connection).is_some_and(|watch| watch.armed) {
            let plan = self.watch_plan(connection);
            let interval = [plan.snapshots, plan.lookups]
                .into_iter()
                .flatten()
                .min()
                .unwrap_or_default();
            let first = now.saturating_add(jitter(interval.min(FIRST_POLL_SPREAD)));
            let watch = watches.entry(connection.to_owned()).or_default();
            watch.armed = true;
            watch.plan = plan;
            watch.first = first;
        }
        let Some(watch) = watches.get_mut(connection) else {
            return none;
        };
        // a flag set may take or leave a segment of this binding between two ticks
        watch.plan = self.watch_plan(connection);
        watch.now = now;
        if now < watch.first {
            return none;
        }
        let mut due = none;
        if let Some(every) = watch.plan.snapshots {
            let unloaded = now >= watch.retry_next
                && self.used_snapshots().any(|(_, snap)| {
                    // one in an unsupported format is not pulled, so no sooner tick would load it
                    snap.spec.connection == connection
                        && !snap.loaded.load(Ordering::Acquire)
                        && !snap.unsupported.load(Ordering::Acquire)
                });
            if now >= watch.snap_next || unloaded {
                due.snapshots = true;
                watch.snap_next = now.saturating_add(every);
                watch.retry_next = now.saturating_add(UNLOADED_RETRY);
            }
        }
        if let Some(every) = watch.plan.lookups
            && now >= watch.lookup_next
        {
            due.lookups = true;
            watch.lookup_next = now.saturating_add(every);
        }
        drop(watches);
        due
    }

    /// The checks of the store that are asked at this tick: not before the first poll is due (semaphore
    /// `firstPollSpread`), and then once a second for each check, however many flag sets share it.
    #[must_use]
    pub fn watch_probe(&self, connection: &str, now: Duration) -> Vec<StoreCheck> {
        let first_poll_due = || {
            lock(&self.watch)
                .get(connection)
                .is_some_and(|watch| now >= watch.first)
        };
        if !(self.needs_probe(connection) && first_poll_due()) {
            return Vec::new();
        }
        let mut checks = self.checks_of(connection);
        checks.retain(|check| {
            let mut probe = lock(&check.probe);
            let asked = !probe.passed && now >= probe.next;
            if asked {
                probe.next = now.saturating_add(UNLOADED_RETRY);
            }
            asked
        });
        checks
    }

    /// Mark the snapshot sets that no refresh reached for more than three snapshot intervals: they answer STALE,
    /// whatever keeps them from being refreshed (semaphore `checkOverdue`, `overdueAfter`). Allocates only the first
    /// time a set is seen.
    pub fn watch_overdue(&self, connection: &str) {
        let mut watches = lock(&self.watch);
        let Some(watch) = watches.get_mut(connection) else {
            return;
        };
        let Some(every) = watch.plan.snapshots else {
            return;
        };
        // the clock `refreshed` stores: the watcher's summed ticks start later and run slow, so a set would be told late
        let now = self.clock.elapsed();
        for (name, snap) in self.used_snapshots() {
            if snap.spec.connection != connection {
                continue;
            }
            let Some(last) = watch.last_ok.get(name.as_str()).copied() else {
                watch.last_ok.insert(name.clone(), now);
                continue;
            };
            if now.saturating_sub(last) > every.saturating_mul(OVERDUE_AFTER) {
                snap.overdue.store(true, Ordering::Release);
            }
        }
        drop(watches);
    }

    /// The outcome of a refresh of one snapshot set (semaphore `segBinding.refreshed`): one that worked clears the
    /// overdue mark; a failed one starts the count if the set has none.
    fn refreshed(&self, connection: &str, name: &str, snap: &super::SnapshotSegment, worked: bool) {
        let mut watches = lock(&self.watch);
        let Some(watch) = watches.get_mut(connection) else {
            return;
        };
        // the time of the end of this refresh, not the start of the read (semaphore `refreshed` takes `env.now()`)
        let now = self.clock.elapsed();
        if worked {
            watch.last_ok.insert(name.to_owned(), now);
            snap.overdue.store(false, Ordering::Release);
        } else {
            watch.last_ok.entry(name.to_owned()).or_insert(now);
        }
        drop(watches);
    }

    /// The segments of a connection that are due and follow a version, with their keys, sorted. `versions` false leaves
    /// the declared keys out (the first read at build reads the metadata only, as semaphore `probeMeta`).
    fn watch_wants(&self, connection: &str, due: Due, versions: bool) -> Wants {
        let mut wants = Wants::default();
        if due.snapshots {
            self.snapshot_wants(connection, versions, &mut wants);
        }
        if due.lookups {
            self.lookup_wants(connection, versions, &mut wants);
        }
        wants.versions.sort_unstable();
        wants.meta.sort_unstable();
        wants
    }

    /// The keys that the snapshot segments of a connection follow.
    fn snapshot_wants(&self, connection: &str, versions: bool, wants: &mut Wants) {
        for (name, snap) in self.used_snapshots() {
            if snap.spec.connection != connection {
                continue;
            }
            if let SnapshotVersion::Key(key) = &snap.spec.version
                && versions
            {
                wants.versions.push((name.clone(), key.clone()));
            }
            if let Some(key) = &snap.spec.meta_key {
                wants.meta.push((name.clone(), key.clone()));
            }
        }
    }

    /// The keys that the lookup segments of a connection follow.
    fn lookup_wants(&self, connection: &str, versions: bool, wants: &mut Wants) {
        for (name, seg) in self.used_lookups() {
            if seg.spec.connection != connection {
                continue;
            }
            if let Some(key) = &seg.spec.version_key
                && versions
            {
                wants.versions.push((name.clone(), key.clone()));
            }
            if let Some(key) = &seg.spec.meta_key {
                wants.meta.push((name.clone(), key.clone()));
            }
        }
    }

    /// The first read of the metadata of the segment writer, as the provider does at load (`probeMeta`): the metadata
    /// only, no version key. Returns how many segments could not be read.
    pub async fn follow_meta(&self) -> usize {
        if self.units.is_empty() {
            return self.follow_own_meta().await.0;
        }
        let mut unread = 0_usize;
        for unit in &self.units {
            // once for the binding, however many flag sets take it; the watcher reads it from then on. A read that
            // was skipped, the connection being read, is left to a later build too
            // and again while the format of one of its snapshot sets is not known
            if !unit.followed_first.load(Ordering::Acquire) || unit.has_unanswered_snapshot() {
                let (failed, ran) = unit.follow_own_meta().await;
                unread = unread.saturating_add(failed);
                unit.followed_first.store(ran, Ordering::Release);
            }
        }
        unread
    }

    /// How many segments could not be read, and whether every connection was read: one that is being read is skipped.
    async fn follow_own_meta(&self) -> (usize, bool) {
        let mut unread = 0_usize;
        let mut ran = true;
        for connection in self.meta_connections() {
            let mut lines = Vec::new();
            let tick = Tick {
                connection: &connection,
                due: Due::ALL,
                versions: false,
                tracer: None,
                share: &mut PassShare::default(),
            };
            match self.read(tick, &mut lines).await {
                Some(failed) => unread = unread.saturating_add(failed),
                None => ran = false,
            }
            for line in lines {
                line.write(&connection, false);
            }
        }
        (unread, ran)
    }

    /// One tick of the binding of these segments on a connection, for what is `due` (see [`Segments::watch_due`]).
    ///
    /// ONE call carrying the declared version keys and the metadata, the state of the connection in one place. Every due
    /// snapshot segment is refreshed as semaphore `Holder.Refresh` does: its version is read and the set is pulled when
    /// it changed; a segment with no version (none declared, a fixed value, no metadata) is pulled in full. A changed
    /// version drops the cached answers and the held set of a lookup segment (`Resolver.SetVersion`); a followed
    /// version that is gone drops them once (`forgetOn`). A version that cannot be read keeps the one the segment has.
    /// A connection whose metadata read is denied is not read for it until its try is due. Failures are told as
    /// semaphore tells them: a lookup version at every tick, the metadata once for each text, a snapshot once for each
    /// class. Returns how many segments could not be read. `segments snapshot refresh` and `segments version check`
    /// root spans are started when `tracer` is set; the first of them is an error for a new failure only, the ones
    /// that are told.
    /// The lines are added to `lines`, for the caller to write once it has read every flag set.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Due, PassLines, Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// let mut lines = PassLines::default();
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// let unread = segments.watch_pass_lines("audiences", Due::ALL, None, &mut lines).await;
    /// assert_eq!(unread, 0);
    /// # });
    /// lines.write("audiences", false);
    /// ```
    pub async fn watch_pass_lines(
        &self,
        connection: &str,
        due: Due,
        tracer: Option<&SharedTracer>,
        lines: &mut PassLines,
    ) -> usize {
        let mut share = PassShare::default();
        self.watch_pass_shared((connection, due), tracer, lines, &mut share)
            .await
    }

    /// [`Segments::watch_pass_lines`] as one binding of a pass that reads for several.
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
    /// let pass = ("audiences", Due::ALL);
    /// let unread = segments.watch_pass_shared(pass, None, &mut lines, &mut share).await;
    /// assert_eq!(unread, 0);
    /// # });
    /// ```
    pub async fn watch_pass_shared(
        &self,
        (connection, due): (&str, Due),
        tracer: Option<&SharedTracer>,
        lines: &mut PassLines,
        share: &mut PassShare,
    ) -> usize {
        let tick = Tick {
            connection,
            due,
            versions: true,
            tracer,
            share,
        };
        self.read(tick, &mut lines.0).await.unwrap_or(0)
    }

    /// Makes the groups of this binding due that share with a due one of `leads` what that one reads now, so that it
    /// is read once for both and their intervals run together from then on (semaphore `joinShared`).
    pub fn join_shared<'a>(
        &self,
        connection: &str,
        mut due: Due,
        leads: impl Iterator<Item = (&'a Self, Due)>,
    ) -> Due {
        for (lead, lead_due) in leads {
            let lookups = !due.lookups && lead_due.lookups && self.shares_version(connection, lead);
            let snapshots =
                !due.snapshots && lead_due.snapshots && self.shares_set(connection, lead);
            if !(lookups || snapshots) {
                continue;
            }
            due.lookups |= lookups;
            due.snapshots |= snapshots;
            let mut watches = lock(&self.watch);
            if let Some(watch) = watches.get_mut(connection) {
                let now = watch.now;
                watch.first = watch.first.min(now);
                if let Some(every) = watch.plan.lookups.filter(|_| lookups) {
                    watch.lookup_next = now.saturating_add(every);
                }
                if let Some(every) = watch.plan.snapshots.filter(|_| snapshots) {
                    watch.snap_next = now.saturating_add(every);
                    watch.retry_next = now.saturating_add(UNLOADED_RETRY);
                }
            }
        }
        due
    }

    /// Do both follow a version key with one lookup segment?
    fn shares_version(&self, connection: &str, other: &Self) -> bool {
        self.used_lookups()
            .filter(|(_, seg)| seg.spec.connection == connection && seg.declares_version)
            .any(|(name, seg)| {
                other
                    .lookups
                    .get(name)
                    .is_some_and(|of| Arc::ptr_eq(&seg.kept, &of.kept))
            })
    }

    /// Do both refresh one snapshot set?
    fn shares_set(&self, connection: &str, other: &Self) -> bool {
        self.used_snapshots()
            .filter(|(_, snap)| snap.spec.connection == connection)
            .any(|(name, snap)| {
                other
                    .snapshots
                    .get(name)
                    .is_some_and(|of| Arc::ptr_eq(&snap.set, &of.set))
            })
    }

    /// The reads of this binding that the pass has made already: the answers for its lookup segments by name, and
    /// the version keys that are left to read. The snapshot sets the pass has refreshed are taken out of `wants`.
    fn take_known(&self, wants: &mut Keys, share: &PassShare) -> (Known, Vec<String>) {
        wants.retain(|(name, _)| {
            self.snapshots
                .get(name)
                .is_none_or(|snap| !share.sets.contains_key(&Arc::as_ptr(&snap.set).addr()))
        });
        let mut known = Known::new();
        let mut keys = Vec::with_capacity(wants.len());
        for (name, key) in wants.iter() {
            let read = self
                .lookups
                .get(name)
                .and_then(|seg| share.versions.get(&Arc::as_ptr(&seg.kept).addr()));
            match read {
                Some(read) => {
                    known.insert(name.clone(), read.clone());
                }
                None => keys.push(key.clone()),
            }
        }
        (known, keys)
    }

    /// The outcome of the refresh that another binding of this pass did of the set, if it is taken over (semaphore
    /// `takeRefresh`). A set that follows the metadata of the writer is refreshed by each binding, after it has read
    /// the metadata: the other one may have used an older read. It is taken over when it worked and either there is no
    /// version (the members were pulled whole) or the read of this binding failed (its own refresh could only fail).
    fn taken_over(
        &self,
        name: &str,
        snap: &super::SnapshotSegment,
        share: &PassShare,
    ) -> Option<Taken> {
        let class = *share.sets.get(&Arc::as_ptr(&snap.set).addr())?;
        let follows =
            matches!(snap.spec.version, SnapshotVersion::Always) && snap.spec.meta_key.is_some();
        // in its own statement: the guard is gone before `meta` is taken (the lock order at `Segments`)
        let versioned = lock(&snap.seen_version).is_some();
        let own =
            follows && (class.is_some() || (versioned && !lock(&self.meta).failed.contains(name)));
        (!own).then_some(Taken(class))
    }

    /// Records a refresh that another binding did as one of this binding, with no line.
    fn note_taken(
        &self,
        connection: &str,
        name: &str,
        snap: &super::SnapshotSegment,
        class: Option<ReadClass>,
    ) {
        self.refreshed(connection, name, snap, class.is_none());
        self.note_class(connection, name, class);
    }

    /// `lastClass` of a snapshot segment that is not told of.
    fn note_class(&self, connection: &str, name: &str, class: Option<ReadClass>) {
        let mut watches = lock(&self.watch);
        let classes = &mut watches.entry(connection.to_owned()).or_default().classes;
        match class {
            Some(class) => classes.insert(name.to_owned(), class),
            None => classes.remove(name),
        };
        drop(watches);
    }

    /// [`Self::note_class`] for a set that was read outside a pass: a connection with no watch yet was told nothing.
    pub(super) fn forget_class(&self, connection: &str, name: &str) {
        if let Some(watch) = lock(&self.watch).get_mut(connection) {
            watch.classes.remove(name);
        }
    }

    fn has_snapshots(&self, connection: &str) -> bool {
        self.snapshots
            .values()
            .any(|snap| snap.spec.connection == connection)
    }

    /// The turn on a connection: the watcher waits for its turn; the build (no versions) never waits behind a read
    /// that hangs, a connection that is being read is read by the watcher, which carries the metadata too.
    async fn turn(state: &ConnState, versions: bool) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        if versions {
            Some(state.gate.lock().await)
        } else {
            state.gate.try_lock().ok()
        }
    }

    async fn watch_store(
        &self,
        connection: &str,
        version_keys: &[String],
        meta_keys: &[String],
    ) -> Result<Option<WatchRead>, StoreError> {
        if meta_keys.is_empty() && version_keys.is_empty() {
            return Ok(None);
        }
        if !meta_keys.is_empty() {
            self.states.of(connection).count_meta_read();
        }
        let Some(store) = self.stores.get(connection) else {
            return Err(StoreError::Unavailable);
        };
        let got = store.watch(version_keys, meta_keys).await;
        let worked = got.as_ref().is_ok_and(|got| {
            got.versions.iter().all(Result::is_ok)
                && !got.meta.iter().any(|read| matches!(read, MetaRead::Failed))
        });
        // a refused metadata read is no answer of the store: what the call before it found stays (semaphore
        // `disableMeta` records nothing)
        let denied = got
            .as_ref()
            .is_ok_and(|got| got.meta.iter().any(|read| matches!(read, MetaRead::Denied)));
        if !(worked && denied) {
            self.states.of(connection).record(worked);
        }
        match got {
            Ok(got)
                if got.versions.len() == version_keys.len()
                    && got.meta.len() == meta_keys.len() =>
            {
                Ok(Some(got))
            }
            Ok(_) => Err(StoreError::Protocol),
            Err(err) => Err(err),
        }
    }

    fn apply_version_reads<'a>(
        &'a self,
        versions: &'a Keys,
        watched: Result<Option<WatchRead>, StoreError>,
        (mut known, share): (Known, &mut PassShare),
    ) -> VersionOutcome<'a> {
        let mut version_text: Option<String> = None;
        let mut version_failed = 0_usize;
        let mut results: HashMap<&str, Result<Option<String>, StoreError>> = HashMap::new();
        let (failure, mut reads) = match watched {
            Ok(Some(got)) => (None, got.versions.into_iter()),
            Ok(None) => (None, Vec::new().into_iter()),
            Err(err) => (Some(err), Vec::new().into_iter()),
        };
        for (name, _) in versions {
            let result = known
                .remove(name)
                .unwrap_or_else(|| match (&failure, reads.next()) {
                    (Some(err), _) => Err(err.clone()),
                    (None, Some(result)) => result,
                    (None, None) => Err(StoreError::Unavailable),
                });
            if let Some(seg) = self.lookups.get(name) {
                share
                    .versions
                    .insert(Arc::as_ptr(&seg.kept).addr(), result.clone());
                match result {
                    Ok(token) => Self::follow(seg, token),
                    Err(err) => {
                        version_failed = version_failed.saturating_add(1);
                        version_text.get_or_insert_with(|| err.to_string());
                    }
                }
            } else {
                results.insert(name.as_str(), result);
            }
        }
        VersionOutcome {
            results,
            failed: version_failed,
            text: version_text,
        }
    }

    /// Apply the metadata that the call of this pass read: how it ended, how many segments are unread, and whether a
    /// hash is newly malformed.
    fn apply_watched_meta(
        &self,
        watched: &mut Result<Option<WatchRead>, StoreError>,
        mut apply: MetaApply<'_>,
    ) -> (MetaOutcome, usize, bool) {
        apply.reads = match watched {
            Ok(Some(got)) => Some(std::mem::take(&mut got.meta)),
            Ok(None) | Err(_) => None,
        };
        let (unread, any_failed, newly_bad) = self.apply_metas(apply);
        let outcome = if let Err(err) = &*watched {
            MetaOutcome::Failed(err.to_string())
        } else if any_failed {
            MetaOutcome::Failed(StoreError::Unavailable.to_string())
        } else {
            MetaOutcome::Ok
        };
        (outcome, unread, newly_bad)
    }

    /// None when the connection is being read and this tick does not wait for its turn.
    async fn read(&self, tick: Tick<'_>, lines: &mut Vec<PassLine>) -> Option<usize> {
        let Tick {
            connection,
            due,
            versions,
            tracer,
            share,
        } = tick;
        let mut wants = self.watch_wants(connection, due, versions);
        let state = self.states.of(connection);
        let _gate = Self::turn(&state, versions).await?;
        let now = self.clock.elapsed();
        // taken also while off: a refusal left behind would turn the following off again after it came back
        if !wants.meta.is_empty()
            && self
                .stores
                .get(connection)
                .is_some_and(|store| store.take_meta_denial())
            && !state.is_off()
        {
            // the start check was refused the metadata read: the connection starts off (one warning, the retry schedule)
            state.observe(connection, true, false, now);
        }
        let meta_on = state.due(now);
        let meta_wanted: Keys = wants.meta.iter().filter(|_| meta_on).cloned().collect();
        let meta_keys: Vec<String> = meta_wanted.iter().map(|(_, key)| key.clone()).collect();
        let (known, version_keys) = self.take_known(&mut wants.versions, share);
        let run_lookups = versions
            && due.lookups
            && (wants
                .versions
                .iter()
                .any(|(name, _)| self.lookups.contains_key(name))
                || meta_wanted
                    .iter()
                    .any(|(name, _)| self.lookups.contains_key(name)));
        let snapshot_span = (versions && due.snapshots && self.has_snapshots(connection))
            .then(|| segment_span(tracer, "snapshot refresh", connection));
        let version_span = run_lookups.then(|| segment_span(tracer, "version check", connection));
        let mut watched = self
            .watch_store(connection, &version_keys, &meta_keys)
            .await;
        let mut lookups_unread = 0_usize;
        let mut meta_newly_bad = false;
        let meta = if meta_keys.is_empty() {
            MetaOutcome::Skipped
        } else {
            let (outcome, unread, newly_bad) = self.apply_watched_meta(
                &mut watched,
                MetaApply {
                    wanted: &meta_wanted,
                    reads: None,
                    state: &state,
                    now,
                    connection,
                    settle: due.lookups,
                },
            );
            lookups_unread = lookups_unread.saturating_add(unread);
            meta_newly_bad = newly_bad;
            outcome
        };
        let VersionOutcome {
            mut results,
            failed: version_failed,
            text: version_text,
        } = self.apply_version_reads(&wants.versions, watched, (known, share));
        let lookup_failed = lookups_unread.saturating_add(version_failed);
        if let Some(span) = version_span {
            span.finish(lookup_failed > 0);
        }
        let mut outcomes: Vec<(String, Option<ReadClass>)> = Vec::new();
        let snapshot_failed = if versions && due.snapshots {
            self.refresh_snapshots(connection, &mut results, &mut outcomes, share)
                .await
        } else {
            0
        };
        let told_new = self.tell(
            TickReport {
                connection,
                version_failure: version_text.map(|text| (version_failed, text)),
                meta,
                outcomes: &outcomes,
            },
            lines,
        );
        // semaphore `refreshHolders` and `refreshMeta` give the span only the failures that are new
        if let Some(span) = snapshot_span {
            span.finish(told_new || meta_newly_bad);
        }
        Some(lookup_failed.saturating_add(snapshot_failed))
    }

    /// Refresh every snapshot segment of the connection, in name order (`refreshHolders`). Returns how many failed.
    async fn refresh_snapshots(
        &self,
        connection: &str,
        results: &mut HashMap<&str, Result<Option<String>, StoreError>>,
        outcomes: &mut Vec<(String, Option<ReadClass>)>,
        share: &mut PassShare,
    ) -> usize {
        let mut failed = 0_usize;
        let mut names: Vec<&String> = self
            .used_snapshots()
            .filter(|(_, snap)| snap.spec.connection == connection)
            .map(|(name, _)| name)
            .collect();
        names.sort_unstable();
        for name in names {
            let Some(snap) = self.snapshots.get(name) else {
                continue;
            };
            let read = results.remove(name.as_str());
            if snap.unsupported.load(Ordering::Acquire) {
                // not pulled: the last good set answers as stale, and the change of format was told when it was read
                snap.failing.store(true, Ordering::Release);
                self.refreshed(connection, name, snap, false);
                // semaphore `refreshHolders` notes the failed version read of such a set as the last class, so the
                // same class after the format is read again is not a new one
                self.note_class(connection, name, Some(ReadClass::Version));
                continue;
            }
            if let Some(Taken(class)) = self.taken_over(name, snap, share) {
                self.note_taken(connection, name, snap, class);
                continue;
            }
            // taken by a flag set while the versions were read: this pass did not ask about it, the next one does
            if (read.is_none() && matches!(snap.spec.version, SnapshotVersion::Key(_)))
                || !self.metadata_asked(name, snap)
            {
                continue;
            }
            // discarded: nothing is told or counted of it, here or in another binding of this pass
            let Some(class) = self.refresh_class(name, snap, read).await else {
                continue;
            };
            if self.record_refresh((connection, name, snap), class, share) {
                failed = failed.saturating_add(usize::from(class.is_some()));
                outcomes.push((name.clone(), class));
            }
        }
        failed
    }

    /// Keep how the pull of a set ended. `false` when its format turned while it was pulled.
    fn record_refresh(
        &self,
        (connection, name, snap): (&str, &str, &super::SnapshotSegment),
        class: Option<ReadClass>,
        share: &mut PassShare,
    ) -> bool {
        // the format turned while it was pulled: as for a set that is not pulled, and no line of its own
        if snap.unsupported.load(Ordering::Acquire) {
            self.refreshed(connection, name, snap, false);
            return false;
        }
        snap.broken
            .store(class == Some(ReadClass::Set), Ordering::Release);
        snap.failing.store(class.is_some(), Ordering::Release);
        self.refreshed(connection, name, snap, class.is_none());
        share.sets.insert(Arc::as_ptr(&snap.set).addr(), class);
        true
    }

    /// Refresh one snapshot set; how it failed, if it did. `None` when the pull was discarded.
    async fn refresh_class(
        &self,
        name: &str,
        snap: &super::SnapshotSegment,
        read: Option<Result<Option<String>, StoreError>>,
    ) -> Option<Option<ReadClass>> {
        match self.decide(name, snap, read) {
            Refresh::Current => Some(None),
            Refresh::Failed => Some(Some(ReadClass::Version)),
            Refresh::Pull(token) => match self.load_snapshot(snap, token).await {
                Ok(PullEnd::Stands) => Some(None),
                Ok(PullEnd::Discarded) => None,
                Err(StoreError::WrongType) => Some(Some(ReadClass::Set)),
                Err(
                    StoreError::Unavailable
                    | StoreError::Unreached(_)
                    | StoreError::Timeout
                    | StoreError::ReadOnly
                    | StoreError::Protocol
                    | StoreError::CursorLoop,
                ) => Some(Some(ReadClass::Read)),
            },
        }
    }

    /// What `Holder.Refresh` does for one snapshot segment: read its version, pull when it changed or when nothing tells
    /// a change.
    fn decide(
        &self,
        name: &str,
        snap: &super::SnapshotSegment,
        read: Option<Result<Option<String>, StoreError>>,
    ) -> Refresh {
        let token = match (&snap.spec.version, &snap.spec.meta_key) {
            (SnapshotVersion::Key(_), _) => match read {
                Some(Ok(token)) => token,
                Some(Err(_)) | None => return Refresh::Failed,
            },
            (SnapshotVersion::Always, Some(_)) => match self.snapshot_token(name) {
                Ok(Some(token)) => Some(token),
                Ok(None) => return Refresh::Pull(None),
                Err(_) => return Refresh::Failed,
            },
            // no version at all, or a fixed value: nothing tells a change, the set is pulled in full (`ErrNoVersion`)
            (SnapshotVersion::Always, None) | (SnapshotVersion::Fixed, _) => {
                return Refresh::Pull(None);
            }
        };
        if snap.loaded.load(Ordering::Acquire) && *lock(&snap.seen_version) == token {
            Refresh::Current
        } else {
            Refresh::Pull(token)
        }
    }

    /// Whether the metadata of a snapshot segment that follows it has a say on the set: it was answered, its read
    /// failed, or the connection denies it.
    fn metadata_asked(&self, name: &str, snap: &super::SnapshotSegment) -> bool {
        if !matches!(snap.spec.version, SnapshotVersion::Always) || snap.spec.meta_key.is_none() {
            return true;
        }
        if snap.state.is_off() {
            return true;
        }
        let table = lock(&self.meta);
        table.answered.contains(name) || table.failed.contains(name)
    }

    fn has_unanswered_snapshot(&self) -> bool {
        self.used_snapshots()
            .any(|(name, snap)| !self.metadata_asked(name, snap))
    }

    /// The version token a snapshot segment that follows the metadata is pulled under. An error, so that nothing is
    /// pulled, while the format of the set is not known to be one that is read here: not answered yet (the build skips
    /// a connection that is being read), a failed read, or an unsupported format.
    pub(super) fn snapshot_token(&self, name: &str) -> Result<Option<String>, StoreError> {
        // a connection that denies the read keeps no token: the set is read in full (semaphore `disableMeta`)
        if self
            .snapshots
            .get(name)
            .is_some_and(|snap| snap.state.is_off())
        {
            return Ok(None);
        }
        let table = lock(&self.meta);
        if table.unsupported.contains_key(name) {
            return Err(StoreError::Protocol);
        }
        if table.failed.contains(name) {
            return Err(StoreError::Unavailable);
        }
        if table.answered.contains(name) {
            return Ok(table.seen.get(name).and_then(SdkMeta::token));
        }
        drop(table);
        // not asked by this binding yet (an edited segments file built while the connection is read): what another
        // binding was last told of the same key
        let snap = self.snapshots.get(name).ok_or(StoreError::Unavailable)?;
        let key = snap.spec.meta_key.as_ref();
        match key.and_then(|key| lock(&snap.said(key).0).clone()) {
            Some(Said::Token(token)) => Ok(token),
            Some(Said::Unsupported) => Err(StoreError::Protocol),
            None => Err(StoreError::Unavailable),
        }
    }

    /// The lines of the failures of a tick, each told once as often as semaphore does. Returns whether a failure of
    /// the metadata or of a snapshot segment is a new one.
    fn tell(&self, report: TickReport<'_>, lines: &mut Vec<PassLine>) -> bool {
        let TickReport {
            connection,
            version_failure,
            meta,
            outcomes,
        } = report;
        if let Some((failed, error)) = version_failure {
            // `RefreshVersions` has no filter: each tick that fails says so
            lines.push(PassLine::Versions { failed, error });
        }
        let mut new = false;
        let mut watches = lock(&self.watch);
        let watch = watches.entry(connection.to_owned()).or_default();
        match meta {
            MetaOutcome::Skipped => {}
            MetaOutcome::Ok => watch.meta_text = None,
            // `failureNote.repeats`: once for each distinct text, cleared by a read that worked
            MetaOutcome::Failed(text) => {
                if watch.meta_text.as_deref() != Some(text.as_str()) {
                    new = true;
                    lines.push(PassLine::Metadata(text.clone()));
                    watch.meta_text = Some(text);
                }
            }
        }
        for (name, class) in outcomes {
            match class {
                Some(class) => {
                    if watch.classes.insert(name.clone(), *class) != Some(*class) {
                        new = true;
                        lines.push(PassLine::Snapshot {
                            segment: name.clone(),
                            class: *class,
                        });
                    }
                }
                None => {
                    watch.classes.remove(name);
                }
            }
        }
        drop(watches);
        new
    }

    /// Apply the metadata that one call read. Returns how many lookup segments could not be read, whether a key
    /// failed, and whether a segment's metadata is newly malformed.
    fn apply_metas(&self, apply: MetaApply<'_>) -> (usize, bool, bool) {
        let MetaApply {
            wanted,
            reads,
            state,
            now,
            connection,
            settle,
        } = apply;
        let mut cursor = reads.into_iter().flatten();
        let mut pass = MetaPass::default();
        for (name, _) in wanted {
            let name = name.clone();
            match cursor.next().unwrap_or(MetaRead::Failed) {
                MetaRead::Absent => pass.answered = true,
                MetaRead::Found(meta) => {
                    pass.answered = true;
                    pass.seen.insert(name, meta);
                }
                MetaRead::Bad(fault) => {
                    pass.answered = true;
                    pass.bad.insert(name, fault);
                }
                MetaRead::Unsupported(format, pending) => {
                    pass.answered = true;
                    pass.unsupported.insert(name, (format, pending));
                }
                MetaRead::Denied => pass.denied = true,
                MetaRead::Failed => {
                    pass.failed.insert(name);
                }
            }
        }
        let any_failed = !pass.failed.is_empty();
        let verdict = state.observe(connection, pass.denied, pass.answered, now);
        let newly_bad = self.apply_meta(connection, wanted, pass, verdict);
        let unread = if settle {
            self.settle(wanted, state)
        } else {
            0
        };
        (unread, any_failed, newly_bad)
    }

    /// Put what one connection's read found into the table. A failed read of a segment keeps what was read before for
    /// it (the last good fields and the malformed mark, semaphore `keepMeta`). The table is read and written under one
    /// lock, with no wait inside, so a reader never sees it empty.
    fn apply_meta(&self, connection: &str, segs: &Keys, pass: MetaPass, verdict: Verdict) -> bool {
        let MetaPass {
            mut seen,
            failed,
            mut bad,
            unsupported,
            ..
        } = pass;
        let mut table = lock(&self.meta);
        match verdict {
            Verdict::StillOff => return false,
            Verdict::Denied => {
                self.forget_denied(&mut table, segs);
                return false;
            }
            Verdict::Read => {}
        }
        let answered = Answered {
            connection,
            segs,
            failed: &failed,
        };
        let newly_bad = keep_last_read(&table, &answered, &mut seen, &mut bad);
        self.note_formats(&mut table, &answered, &unsupported);
        self.note_mismatches(&mut table, &answered, &seen);
        for (name, _) in segs {
            table.seen.remove(name);
            table.failed.remove(name);
            table.bad.remove(name);
            if !failed.contains(name) {
                table.answered.insert(name.clone());
            }
        }
        self.keep_said(segs, &failed, &unsupported, &seen);
        table.seen.extend(seen);
        table.failed.extend(failed);
        table.bad.extend(bad);
        newly_bad
    }

    /// Drop what was read of the metadata of a connection that refuses to give it.
    fn forget_denied(&self, table: &mut MetaTable, segs: &Keys) {
        for (name, _) in segs {
            table.seen.remove(name);
            table.failed.remove(name);
            table.bad.remove(name);
            table.unsupported.remove(name);
            self.set_unsupported(name, false);
        }
    }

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

    /// Keeps what a read of the metadata answered for the snapshots that follow each key: what a lookup read is as
    /// new as what a snapshot read.
    fn keep_said(
        &self,
        segs: &Keys,
        failed: &HashSet<String>,
        unsupported: &HashMap<String, (Option<u64>, bool)>,
        seen: &HashMap<String, SdkMeta>,
    ) {
        for (name, key) in segs.iter().filter(|(name, _)| !failed.contains(name)) {
            let cell = self.snapshots.get(name).map_or_else(
                || {
                    let lookup = self.lookups.get(name)?;
                    lookup.state.live_said(key)
                },
                |snap| Some(snap.said(key)),
            );
            if let Some(cell) = cell {
                let said = if unsupported.contains_key(name) {
                    Said::Unsupported
                } else {
                    Said::Token(seen.get(name).and_then(SdkMeta::token))
                };
                *lock(&cell.0) = Some(said);
            }
        }
    }

    /// A segment in a format that is not read drops what was answered and held for it, so nothing of it is served;
    /// once the format is read again its held set is due at once. A snapshot keeps its last good set.
    pub(super) fn set_unsupported(&self, name: &str, unsupported: bool) {
        if let Some(snap) = self.snapshots.get(name) {
            let publish = lock(&snap.seen_version);
            if snap.unsupported.swap(unsupported, Ordering::AcqRel) != unsupported {
                snap.format_changes.fetch_add(1, Ordering::AcqRel);
                // stale at once, not at the next pass of the watcher: only a pull that works ends it
                if unsupported && snap.loaded.load(Ordering::Acquire) {
                    snap.failing.store(true, Ordering::Release);
                }
            }
            drop(publish);
        }
        let Some(seg) = self.lookups.get(name) else {
            return;
        };
        let mut due = lock(&seg.hold_due);
        if seg.unsupported.swap(unsupported, Ordering::AcqRel) == unsupported {
            return;
        }
        seg.epoch.fetch_add(1, Ordering::AcqRel);
        seg.cache.clear();
        seg.held.store(Arc::new(None));
        *due = None;
    }

    /// Apply the versions the read found to the lookup segments it asked about, and to no other: a segment may share
    /// what it holds with one of an earlier content, and this table says nothing of one it never read. A denied
    /// connection keeps what its segments follow: the cached answers live until their ttl. Returns how many segments
    /// could not be read.
    fn settle(&self, wanted: &Keys, state: &ConnState) -> usize {
        if state.is_off() {
            return 0;
        }
        let mut unread = 0_usize;
        for (name, _) in wanted {
            let Some(seg) = self.lookups.get(name).filter(|seg| !seg.declares_version) else {
                continue;
            };
            match self.meta_version(name) {
                Err(_) => unread = unread.saturating_add(1),
                Ok(token) => Self::follow(seg, token),
            }
        }
        unread
    }

    /// The connections with a held set that is due, each with the time its longest waiting set became due.
    #[must_use]
    pub fn held_due(&self) -> Vec<(&str, Duration)> {
        let now = self.clock.elapsed();
        self.used_lookups()
            .map(|(_, seg)| seg)
            .filter(|seg| seg.holds() && !seg.unsupported.load(Ordering::Acquire))
            .filter_map(|seg| {
                let due = lock(&seg.hold_due).unwrap_or_default();
                (due <= now).then_some((seg.spec.connection.as_str(), due))
            })
            .collect()
    }

    /// Read the due held sets of one connection, the one that waits longest first. The round ends at the first call
    /// the store does not answer: the sets after it stay due, and are read before it in a later round.
    pub async fn refresh_held_of(
        &self,
        connection: &str,
        tracer: Option<&SharedTracer>,
    ) -> (usize, bool, bool) {
        let now = self.clock.elapsed();
        let mut due_sets: Vec<(Duration, &str, &Arc<super::LookupSegment>)> = self
            .used_lookups()
            .filter(|(_, seg)| seg.holds() && seg.spec.connection == connection)
            .filter(|(_, seg)| !seg.unsupported.load(Ordering::Acquire))
            .filter_map(|(name, seg)| {
                let due = lock(&seg.hold_due).unwrap_or_default();
                (due <= now).then_some((due, name.as_str(), seg))
            })
            .collect();
        // the sets that could not be read, and whether the store did not answer
        let (mut failed, mut silent) = (0_usize, false);
        if due_sets.is_empty() {
            return (failed, silent, false);
        }
        let mut reads = 0_usize;
        due_sets.sort_by_key(|(due, ..)| *due);
        let span = segment_span(tracer, "hold refresh", connection);
        for (_, name, seg) in due_sets {
            let step_now = self.clock.elapsed();
            // under the lock that a change of format and of version take: one that came while the sets before this one
            // were read is seen here (semaphore `refreshHeldOne`)
            let Some(epoch) = seg.due_epoch(step_now) else {
                continue;
            };
            let read = self.read_whole(seg).await;
            reads = reads.saturating_add(1);
            if let Err(error) = settle_held((name, seg), (epoch, step_now), read) {
                failed = failed.saturating_add(1);
                silent = unanswered(&error);
            }
            if silent {
                break;
            }
        }
        span.finish(failed > 0);
        // whether the failure is news (semaphore `holdErr.repeats`): told once until a round reads all it asks
        let news = if failed > 0 {
            lock(&self.hold_failing).insert(connection.to_owned())
        } else {
            if reads > 0 {
                lock(&self.hold_failing).remove(connection);
            }
            false
        };
        (failed, silent, news)
    }

    /// One step of the holder: every lookup segment that may hold its set and is due reads it whole (a count first)
    /// and holds it when it fits in `max_entries`; a read that fails keeps the old set until it is a ttl old. A store
    /// that does not answer ends the step of its connection.
    ///
    /// Returns how many segments failed on each connection with a failure. A `segments hold refresh` root span is
    /// started per connection with due held sets when `tracer` is set.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// assert!(segments.refresh_held_by_connection(None).await.is_empty());
    /// # });
    /// ```
    pub async fn refresh_held_by_connection(
        &self,
        tracer: Option<&SharedTracer>,
    ) -> Vec<(String, usize)> {
        let mut connections: Vec<&str> =
            self.held_due().into_iter().map(|(name, _)| name).collect();
        connections.sort_unstable();
        connections.dedup();
        let mut failed = Vec::new();
        for connection in connections {
            let (unread, ..) = self.refresh_held_of(connection, tracer).await;
            if unread > 0 {
                failed.push((connection.to_owned(), unread));
            }
        }
        failed
    }
}

/// Hold what a whole read of a set gave, unless the set is of an older generation by now. The error of the read.
fn settle_held(
    (name, seg): (&str, &super::LookupSegment),
    (epoch, read_at): (u64, Duration),
    read: Result<Option<Members>, StoreError>,
) -> Result<(), StoreError> {
    let mut due = lock(&seg.hold_due);
    if seg.epoch.load(Ordering::Acquire) != epoch {
        // the members are of an older set; a call that failed still counts, and ends the round
        drop(due);
        return read.map(drop);
    }
    *due = Some(read_at.saturating_add(seg.hold_period()));
    let ended = match read {
        Err(error) => {
            let expired = (**seg.held.load())
                .as_ref()
                .is_some_and(|held| read_at.saturating_sub(held.read_at) >= seg.spec.ttl);
            if expired {
                seg.held.store(Arc::new(None));
            }
            Err(error)
        }
        Ok(None) => {
            seg.held.store(Arc::new(None));
            Ok(())
        }
        Ok(Some(members)) => {
            // a new generation (semaphore `RefreshHeld`): a lookup still on its way is older than the set,
            // so it is neither cached nor joined
            seg.epoch.fetch_add(1, Ordering::AcqRel);
            seg.cache.clear();
            seg.held.store(Arc::new(Some(HeldSet { members, read_at })));
            seg.taken.store(true, Ordering::Release);
            Segments::note_present(name, seg);
            Ok(())
        }
    };
    drop(due);
    ended
}

/// A store that answered about one key (another type, a bad reply) still answers the next call.
const fn unanswered(error: &StoreError) -> bool {
    match error {
        StoreError::Unavailable | StoreError::Unreached(_) | StoreError::Timeout => true,
        StoreError::ReadOnly
        | StoreError::Protocol
        | StoreError::WrongType
        | StoreError::CursorLoop => false,
    }
}
