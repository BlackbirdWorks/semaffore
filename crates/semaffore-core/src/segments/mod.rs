//! Segment membership: static sets, dynamic `snapshot` and dynamic `lookup` segments (port of semaphore's
//! `modules/core/segment`, `resolver` and `valkeysegment`).
//!
//! One evaluation is one store round trip: [`Segments::prefetch_traced`] takes every `(segment, id)` pair that the rules of a
//! flag need, answers what it can from memory (static sets, snapshots, cache hits), sends all the misses of all
//! segments of one connection in ONE call, and returns a [`Prefetched`] that the rules engine reads synchronously.

mod breaker;
mod build;
mod flight;
mod info;
mod inline;
mod lru;
mod meta;
mod probe;
mod store;

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::RandomState;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use arc_swap::ArcSwap;
use futures_util::future::join_all;
use semaffore_config::{Layout, MissingKey, SegmentDefinition, SegmentOnError};
use semaffore_rules::fold;
use semaffore_rules::{
    EvalContext, SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus, SegmentTerm, Subject,
    subject_ref,
};
use serde_json::Value;

use flight::{Flights, Lead, Part, Told};
use lru::ShardedLru;

pub use breaker::{Breaker, BreakerState, BreakerTuning, Outcome};
pub use build::{CallBound, DEFAULT_CALL_TIMEOUT, SegmentSetup, SystemTicker};
pub use info::{
    Bindings, ConnectionCounts, HeldSets, LookupEntries, SegmentStates, SnapshotState, Stores,
    VersionSource, connection_counts,
};
pub use lru::Lru;
pub use meta::{ConnState, ConnStates, Due, Plan};
pub use probe::{MAX_INIT_PROBES, PROBE_ID, ProbePlan, ProbeSegment, SnapshotProbe};
pub use store::{
    Command, DialState, InitError, MetaRead, Reply, SdkMeta, Store, StoreError, WatchRead,
    WriterHints,
};

use crate::poll;
use crate::report::ContentDigest;
use crate::trace::{Attr, Child, SharedTracer, SpanKind, Trace};

/// The key prefix of a segment that names no key.
pub const DEFAULT_KEY_PREFIX: &str = "semaphore:segment:";
/// Most ids in one `SMISMEMBER`; more ids of a segment are several commands in the same round trip.
pub const MAX_IDS_PER_COMMAND: usize = 1000;
/// How often a version is read when the definition names no interval (semaphore `DefaultVersionInterval`).
pub const DEFAULT_VERSION_INTERVAL: Duration = Duration::from_secs(5);
/// Default longest id that is looked up.
pub const DEFAULT_MAX_ID_BYTES: usize = 512;

/// A monotonic clock (offset from an arbitrary start), injected so tests control expiry.
pub trait Ticker: Send + Sync {
    /// Time elapsed since the clock started.
    fn elapsed(&self) -> Duration;
}

/// How ids are normalised before the cache and the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Normalize {
    /// Ids as they are.
    #[default]
    None,
    /// Trim white space around the id and lower-case it.
    TrimLower,
}

/// The default key of a segment: `<prefix>{<name>}` for a set (the name is a hash tag, so a temporary key of the
/// same tag lands in one cluster slot), `<prefix><name>:` for the keys layout.
#[must_use]
pub fn default_key(prefix: &str, name: &str, layout: Layout) -> String {
    let prefix = if prefix.is_empty() {
        DEFAULT_KEY_PREFIX
    } else {
        prefix
    };
    match layout {
        Layout::Keys => format!("{prefix}{name}:"),
        Layout::Set => format!("{prefix}{{{name}}}"),
    }
}

/// The key of the metadata hash of a segment: `<prefix>{<name>}:meta` (semaphore `redisproto.MetaKey`).
///
/// An empty prefix is [`DEFAULT_KEY_PREFIX`]. The name is the hash tag, so the metadata of a segment with the default key lands
/// in the cluster slot of its set; for the keys layout it is outside the prefix of the member keys.
#[must_use]
pub fn meta_key(prefix: &str, name: &str) -> String {
    let prefix = if prefix.is_empty() {
        DEFAULT_KEY_PREFIX
    } else {
        prefix
    };
    format!("{prefix}{{{name}}}:meta")
}

/// The id as it is cached and looked up (semaphore `resolver.KeyWithin`): `trim-lower` trims the Unicode white space
/// and lower-cases rune by rune, see [`fold`].
///
/// # Errors
/// [`TooLong`] when the normalised id is over `max` bytes (`max` 0 means no limit).
pub fn normalize_id(norm: Normalize, id: &str, max: usize) -> Result<String, TooLong> {
    let over = |len: usize| max > 0 && len > max;
    match norm {
        // checked first: an id over the limit comes from the request and is not copied
        Normalize::None if over(id.len()) => Err(TooLong),
        Normalize::None => Ok(id.to_owned()),
        Normalize::TrimLower => {
            let trimmed = id.trim();
            // lowercasing changes the length both ways, so the lowercased length is counted before the copy
            let mut len = 0_usize;
            let too_long = max > 0
                && trimmed.chars().map(fold::lower_char).any(|c| {
                    len = len.saturating_add(c.len_utf8());
                    over(len)
                });
            if too_long {
                Err(TooLong)
            } else {
                Ok(fold::lower(trimmed))
            }
        }
    }
}

/// An id longer than the limit: it is not a member and is never sent to the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the id is longer than the limit")]
pub struct TooLong;

/// Settings of a lookup segment.
#[derive(Debug, Clone)]
pub struct LookupSpec {
    /// Name of the bootstrap connection that holds the members.
    pub connection: String,
    /// Layout in the store.
    pub layout: Layout,
    /// Set key, or prefix of the member keys.
    pub key: String,
    /// What a missing set means.
    pub missing: MissingKey,
    /// What a failed lookup becomes.
    pub on_error: SegmentOnError,
    /// Id normalisation.
    pub normalize: Normalize,
    /// Time a member answer is cached (semaphore default 30 s).
    pub ttl: Duration,
    /// Time a non-member answer is cached (semaphore default 5 s).
    pub negative_ttl: Duration,
    /// Entries of the cache (semaphore default 10000); 0 turns the cache off.
    pub max_entries: usize,
    /// Locks of the cache (`lru.shards`, semaphore default 16), never more than `max_entries` nor 4096.
    pub shards: usize,
    /// Hold the whole set in memory when it fits in `max_entries` (semaphore default on; the set layout only).
    pub hold: bool,
    /// The metadata key whose version drops the cached answers when it changes; `None` for a segment that declares a
    /// version or has no cache.
    pub meta_key: Option<String>,
    /// The version key the definition declares (`version.key`); `None` for a segment that has none or has no cache. The
    /// relay reads it off the flag pass, every `interval`, and a changed value drops the cached answers.
    pub version_key: Option<String>,
    /// How often the declared version key is read (`version.interval`).
    pub interval: Duration,
}

/// The least time between two lines about ids over the limit, for one segment (semaphore `OversizeLogInterval`).
const OVERSIZE_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// The line about an id over the limit, at most once each [`OVERSIZE_LOG_INTERVAL`] for one segment: such an id arrives
/// with the request, so a caller could send millions of them (semaphore `OversizeLog`).
#[derive(Debug, Default)]
struct OversizeLog {
    /// The clock of the last line in nanoseconds plus one; 0 for none.
    last: AtomicU64,
}

impl OversizeLog {
    /// The line names the segment, the length and the limit, never the id.
    fn note(&self, segment: &str, length: usize, limit: usize, clock: &dyn Ticker) {
        let nanos = |d: Duration| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX - 1);
        let now = nanos(clock.elapsed());
        let last = self.last.load(Ordering::Relaxed);
        if last != 0 && now.saturating_sub(last.saturating_sub(1)) < nanos(OVERSIZE_LOG_INTERVAL) {
            return;
        }
        let taken = self.last.compare_exchange(
            last,
            now.saturating_add(1),
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        if taken.is_ok() {
            tracing::warn!(
                segment,
                length,
                limit,
                "a segment lookup id is longer than segments.resolver.maxIdBytes: it is not a member of any segment \
                 (a longer id can never be stored); this line is written at most once a minute for each segment"
            );
        }
    }
}

/// Counters that tests and later metrics read.
#[derive(Debug, Default)]
pub struct Stats {
    round_trips: AtomicU64,
    members_commands: AtomicU64,
    exists_commands: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    snapshot_loads: AtomicU64,
    meta_reads: AtomicU64,
    member_lists: AtomicU64,
}

/// A copy of the counters, and the answers held now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatsView {
    /// Store calls made for lookups.
    pub round_trips: u64,
    /// `SMISMEMBER` commands sent.
    pub members_commands: u64,
    /// `EXISTS` commands sent.
    pub exists_commands: u64,
    /// Lookups answered by the cache.
    pub lru_hits: u64,
    /// Lookups the cache could not answer.
    pub lru_misses: u64,
    /// Snapshots loaded.
    pub snapshot_loads: u64,
    /// Calls that read the metadata of the segments of one connection (one call per connection and interval).
    pub meta_reads: u64,
    /// Answers held by the caches of the lookup segments now; an expired one counts until it is asked for or evicted.
    pub entries: u64,
}

impl Stats {
    fn view(&self) -> StatsView {
        StatsView {
            round_trips: self.round_trips.load(Ordering::Relaxed),
            members_commands: self.members_commands.load(Ordering::Relaxed),
            exists_commands: self.exists_commands.load(Ordering::Relaxed),
            lru_hits: self.hits.load(Ordering::Relaxed),
            lru_misses: self.misses.load(Ordering::Relaxed),
            snapshot_loads: self.snapshot_loads.load(Ordering::Relaxed),
            meta_reads: self.meta_reads.load(Ordering::Relaxed),
            entries: 0,
        }
    }
}

/// The Valkey client library caps a span name at this many commands.
const OPERATION_NAME_LIMIT: usize = 5;

fn count(n: impl TryInto<i64>) -> i64 {
    n.try_into().unwrap_or(i64::MAX)
}

fn count_u64(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// What a store calls the things it sends, for the client spans of its calls ([`Store::span_names`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpanNames {
    /// The `db.system` of the span.
    pub system: &'static str,
    /// The name of a [`Command::Members`].
    pub members: &'static str,
    /// The name of a [`Command::Exists`].
    pub exists: &'static str,
    /// What is sent before and after the commands of a call that is one transaction.
    pub wrapper: Option<[&'static str; 2]>,
}

/// The client span of one call to a store.
///
/// A client span named after the commands, with `db.system`, `db.operation` and `db.stmt_size`, the size of the tokens
/// and never the statement. No span when `names` is `None` or the trace is off.
///
/// # Examples
///
/// ```
/// use semaffore_core::segments::{SpanNames, client_span};
/// use semaffore_core::trace::Trace;
///
/// let names = SpanNames { system: "mine", members: "Query", exists: "GetItem", wrapper: None };
/// // a trace that is off records nothing
/// let span = client_span(&Trace::off(), Some(names), &[]);
/// assert!(!span.is_on());
/// ```
pub fn client_span(trace: &Trace, names: Option<SpanNames>, commands: &[&Command]) -> Child {
    let Some(store) = names.filter(|_| trace.is_on()) else {
        return Child::default();
    };
    let names: Vec<&str> = commands
        .iter()
        .map(|command| match **command {
            Command::Members { .. } => store.members,
            Command::Exists { .. } => store.exists,
        })
        .collect();
    // what was sent: the wrapper around the commands of an atomic call, the name capped at 5 commands
    let mut sent: Vec<&str> = Vec::with_capacity(names.len().saturating_add(2));
    sent.extend(store.wrapper.map(|[open, _]| open));
    sent.extend(names.iter().copied());
    sent.extend(store.wrapper.map(|[_, close]| close));
    let operation = sent
        .iter()
        .take(OPERATION_NAME_LIMIT)
        .copied()
        .collect::<Vec<_>>()
        .join(" ");
    let wrapper: usize = store
        .wrapper
        .map_or(0, |[open, close]| open.len().saturating_add(close.len()));
    let size: usize = commands
        .iter()
        .zip(&names)
        .map(|(command, name)| {
            name.len().saturating_add(match *command {
                Command::Members { key, ids } => ids
                    .iter()
                    .fold(key.len(), |sum, id| sum.saturating_add(id.len())),
                Command::Exists { key } => key.len(),
            })
        })
        .fold(wrapper, usize::saturating_add);
    let mut span = trace.child(&operation, SpanKind::Client);
    span.set("db.system", Attr::Str(store.system.to_owned()));
    span.set("db.operation", Attr::Str(operation));
    span.set("db.stmt_size", Attr::Int(count(size)));
    span
}

/// The client span of one send of background work: `commands` are the words of each command sent, and the name and
/// the size are those of the request path ([`client_span`]).
///
/// ```
/// use semaffore_core::segments::{SpanNames, sent_span};
/// use semaffore_core::trace::Trace;
///
/// let names = SpanNames { system: "mine", members: "Query", exists: "GetItem", wrapper: None };
/// let span = sent_span(&Trace::off(), Some(names), &[vec!["GetItem", "key"]]);
/// assert!(!span.is_on());
/// ```
pub fn sent_span(trace: &Trace, names: Option<SpanNames>, commands: &[Vec<&str>]) -> Child {
    let Some(store) = names.filter(|_| trace.is_on()) else {
        return Child::default();
    };
    let around: &[&str] = store.wrapper.as_ref().map_or(&[], |wrapper| wrapper);
    let names = commands.iter().filter_map(|words| words.first().copied());
    let operation = around
        .iter()
        .take(1)
        .copied()
        .chain(names)
        .chain(around.iter().skip(1).copied())
        .take(OPERATION_NAME_LIMIT)
        .collect::<Vec<_>>()
        .join(" ");
    let size = commands
        .iter()
        .flatten()
        .chain(around)
        .map(|word| word.len())
        .fold(0, usize::saturating_add);
    let mut span = trace.child(&operation, SpanKind::Client);
    span.set("db.system", Attr::Str(store.system.to_owned()));
    span.set("db.operation", Attr::Str(operation));
    span.set("db.stmt_size", Attr::Int(count(size)));
    span
}

fn bump(counter: &AtomicU64, by: usize) {
    counter.fetch_add(u64::try_from(by).unwrap_or(u64::MAX), Ordering::Relaxed);
}

struct LookupSegment {
    spec: LookupSpec,
    /// The metadata is in a format that is not read: nothing is asked of the store and the answer is unknown.
    unsupported: AtomicBool,
    cache: ShardedLru,
    held: ArcSwap<Option<HeldSet>>,
    /// Also keeps a version change and the holder's apply apart; the request path never takes it.
    hold_due: Mutex<Option<Duration>>,
    /// The version token that was last applied from the metadata; `None` while the segment is not followed.
    followed: Mutex<Option<String>>,
    /// The generation of the cached answers: a change of version and an install of a held set each start a new one
    /// (semaphore `segState.epoch`), as does forgetting the segment. It is
    /// bumped before the shards of `cache` are cleared and read under the lock of the shard that is written, so an answer that was asked in an older generation is told to its
    /// evaluation and never cached (the newest change wins).
    epoch: AtomicU64,
    /// `None` with `noBreaker`.
    breaker: Option<Breaker>,
    /// The reconnects of the store when the breaker last looked while open.
    recovered: AtomicU64,
    flights: Arc<Flights>,
    /// The state of its connection, resolved when the segment is built: the request path takes no lock for it.
    state: Arc<ConnState>,
    /// A flag set took it since it was last forgotten ([`Segments::release_unheld`]).
    taken: AtomicBool,
    /// The store's last answer was that it has no such set, and `missingKey` is `unknown`: told once for each change.
    absent: AtomicBool,
    oversize: OversizeLog,
}

/// The leave of a breaker for one call. A call that is dropped before its end records nothing about the store, and a
/// probe is free again.
struct Permit<'a> {
    name: &'a str,
    breaker: Option<&'a Breaker>,
    /// `None`: refused.
    generation: Option<u64>,
    clock: &'a dyn Ticker,
}

impl Permit<'_> {
    fn record(&mut self, outcome: Outcome) {
        if let (Some(breaker), Some(generation)) = (self.breaker, self.generation.take()) {
            breaker.record(generation, outcome, self.clock.elapsed());
        }
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.record(Outcome::Neutral);
    }
}

/// The whole set of a lookup segment, read at `read_at` (clock offset): it answers while younger than the ttl.
struct HeldSet {
    members: HashSet<String>,
    read_at: Duration,
}

impl LookupSegment {
    /// May the segment hold its set whole? The set layout, a cache, and the setting.
    /// The generation to read the held set in; `None` when it is not due, or its format is not read.
    fn due_epoch(&self, now: Duration) -> Option<u64> {
        let due = lock(&self.hold_due);
        let skip = self.unsupported.load(Ordering::Acquire) || due.is_some_and(|due| now < due);
        let epoch = (!skip).then(|| self.epoch.load(Ordering::Acquire));
        drop(due);
        epoch
    }

    fn holds(&self) -> bool {
        self.spec.hold && self.spec.layout == Layout::Set && self.spec.max_entries > 0
    }

    /// How often a held set is read again: the shorter of the negative ttl and half the ttl.
    fn hold_period(&self) -> Duration {
        self.spec.ttl.div_f64(2.0).min(self.spec.negative_ttl)
    }
}

/// How a snapshot segment learns that its set changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotVersion {
    /// Never reloaded after the first load (a version the document carries).
    Fixed,
    /// A version key that the writer bumps: the set is reloaded when its value changes.
    Key(String),
    /// No version: the set is reloaded at every poll.
    Always,
}

/// Settings of a snapshot segment.
#[derive(Debug, Clone)]
pub struct SnapshotSpec {
    /// Name of the bootstrap connection.
    pub connection: String,
    /// Set key.
    pub key: String,
    /// What a missing set means.
    pub missing: MissingKey,
    /// What an unloaded snapshot becomes.
    pub on_error: SegmentOnError,
    /// Id normalisation.
    pub normalize: Normalize,
    /// Version rule.
    pub version: SnapshotVersion,
    /// The metadata key that tells a change when the definition declares no version (rule [`SnapshotVersion::Always`]);
    /// `None` when the definition declares one.
    pub meta_key: Option<String>,
    /// How often the declared version key ([`SnapshotVersion::Key`]) is read (`version.interval`).
    pub interval: Duration,
}

/// The set of a snapshot segment; none before the first load, and for a missing set that means unknown.
pub(crate) type HeldMembers = Option<HashSet<String>>;

struct SnapshotSegment {
    spec: SnapshotSpec,
    /// As [`LookupSegment::unsupported`]: the set is not pulled.
    unsupported: AtomicBool,
    members: ArcSwap<HeldMembers>,
    /// The sets that were published and may still be alive, for [`Segments::member_generations`].
    generations: Mutex<Vec<Weak<HeldMembers>>>,
    seen_version: Mutex<Option<String>>,
    /// Counts the changes of `unsupported`, under the lock of `seen_version`: a pull that one overtook publishes nothing.
    format_changes: AtomicU64,
    loaded: AtomicBool,
    /// The last refresh failed (`snap.failing`): the set answers STALE.
    failing: AtomicBool,
    /// The last failure was about this set alone (semaphore `ClassSet`): it says nothing of the store.
    broken: AtomicBool,
    /// No refresh worked for three intervals (`Holder.overdue`): the set answers STALE.
    overdue: AtomicBool,
    /// The last answer of the store was that it has no such set.
    missing: AtomicBool,
    /// The file whose definition this is (`checked_by_object`).
    file: Option<FileId>,
    /// As [`LookupSegment::taken`].
    taken: AtomicBool,
    /// The first load in flight: those that find the set not loaded share its result.
    first: Mutex<Arc<tokio::sync::OnceCell<Result<(), StoreError>>>>,
    /// As [`LookupSegment::state`].
    state: Arc<ConnState>,
    /// Its claim on what was said of its metadata key ([`SnapshotSegment::said`]), given up when no flag set holds
    /// it.
    said: Mutex<Option<Arc<meta::SaidCell>>>,
    oversize: OversizeLog,
}

impl SnapshotSegment {
    /// What was said of `key`, which this segment follows from now on.
    fn said(&self, key: &str) -> Arc<meta::SaidCell> {
        Arc::clone(lock(&self.said).get_or_insert_with(|| self.state.said_of(key)))
    }
}

/// Every segment of the relay.
pub struct Segments {
    /// What the segments files say of each segment, by name.
    definitions: HashMap<String, Definition>,
    statics: HashMap<String, Arc<HashSet<String>>>,
    // dynamic definitions whose connection serves no segments, with the connection
    rejected: BTreeMap<String, String>,
    lookups: HashMap<String, Arc<LookupSegment>>,
    snapshots: HashMap<String, Arc<SnapshotSegment>>,
    /// The bindings of the segments files these segments are made of, shared with every flag set that lists the same
    /// file (semaphore keeps one state for each segments object): the background work is theirs, and the maps above
    /// hold their segments. Empty for segments that no file made, and in a binding itself.
    units: Vec<Arc<Self>>,
    /// In a binding, the members written in its file that a flag set holds, so that all flag sets hold one copy; a
    /// binding builds none itself, or a definition that no flag set keeps would be in memory.
    shared_statics: Mutex<HashMap<String, Weak<HashSet<String>>>>,
    /// These segments are such a binding: it holds every definition of its file, and works only on those that a flag
    /// set holds too ([`Segments::used_lookups`], [`Segments::used_snapshots`]).
    shared: bool,
    /// The definitions of its files that are not loaded ([`Segments::conflicts`]).
    conflicts: Vec<SegmentConflict>,
    /// The first read of the metadata of this binding was made.
    followed_first: AtomicBool,
    /// The connections whose held sets could not be read and were told so.
    hold_failing: Mutex<HashSet<String>>,
    stores: HashMap<String, Arc<dyn Store>>,
    clock: Arc<dyn Ticker>,
    stats: Stats,
    /// The key of the hashes by which the in-process providers' answers tell the same members again.
    pub(crate) identity: RandomState,
    max_id: usize,
    meta: Mutex<MetaTable>,
    /// What the binding of these segments on each connection keeps between two ticks of the watcher.
    watch: Mutex<HashMap<String, meta::Watch>>,
    /// The state of each connection, shared with every other flag set that uses it.
    states: ConnStates,
    /// The bound of one lookup call.
    call: CallBound,
    /// The checks of the segments files read here, one for each file and connection (`checked_by_object`); empty for
    /// segments that no file made, which check each connection for themselves.
    checks: Vec<StoreCheck>,
    /// The check of each connection of segments that no file made; only the watcher reads it.
    probes: Mutex<HashMap<String, Arc<Mutex<Probe>>>>,
}

/// What the in-process providers are told of a segment definition.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Definition {
    /// The hash of the definition as it is written, with its members.
    pub(crate) hash: u64,
    /// The mode of a segment that is in a store; none for one whose members are written in the file.
    pub(crate) mode: Option<semaffore_config::Mode>,
}

/// Why the members of a segment are not written into a rule. It names no member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum NoList {
    #[error("the segment has no members in the relay")]
    NoMembers,
    #[error("the failure policy of the segment is not notMember")]
    FailurePolicy,
    #[error("the relay normalizes the ids of the segment")]
    Normalized,
    #[error("the segment is not loaded yet")]
    NotLoaded,
    #[error("a segment has {count} ids, the bound is {bound}")]
    Ids { count: usize, bound: usize },
    #[error("a member is longer than the {0} bytes that the relay looks up")]
    LongMember(usize),
    #[error("a segment has {size} bytes of ids, the bound is {bound}")]
    Bytes { size: usize, bound: usize },
    #[error(transparent)]
    Member(semaffore_rules::NotWritable),
}

/// The class of the failure of the refresh of one snapshot segment (semaphore `snapshot.Class`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Class {
    /// The store answered about this one set: its key holds a value of another type (semaphore `ClassSet`).
    Set,
    /// The version could not be read.
    Version,
    /// The members could not be read.
    Read,
}

impl Class {
    pub(crate) const fn word(self) -> &'static str {
        match self {
            Self::Set => "set",
            Self::Version => "version",
            Self::Read => "read",
        }
    }
}

/// One failure a pass has to tell, written when the whole pass is over (semaphore `reportErrors`): its level follows
/// the state of the whole connection then.
#[derive(Debug)]
pub(crate) enum PassLine {
    /// The check of the store of this [`Store::kind`] failed.
    Check(&'static str, InitError),
    /// The version keys of lookup segments could not be read.
    Versions { failed: usize, error: String },
    /// The metadata of the segment writer could not be read.
    Metadata(String),
    /// One snapshot segment could not be refreshed.
    Snapshot { segment: String, class: Class },
}

impl PassLine {
    /// Write the line of `connection`: a warning, or detail while the connection is down (its state line tells that),
    /// except for a set that the store answered about, which is always a warning.
    fn write(&self, connection: &str, down: bool) {
        macro_rules! line {
            ($detail:expr, $($rest:tt)*) => {
                if $detail {
                    tracing::debug!($($rest)*);
                } else {
                    tracing::warn!($($rest)*);
                }
            };
        }
        match self {
            Self::Check(store, error) => {
                // the check of a store with no connection never reached the provider (semaphore `lazyBinding.Init`)
                let init = match error {
                    InitError::NotConnected => String::new(),
                    InitError::Command(_) | InitError::Transaction(_) | InitError::Unanswered => {
                        format!("{store} segment: init failed: ")
                    }
                };
                let error = format!(
                    "connection {connection:?}: the segment store check: {init}{}",
                    error.log_text(store)
                );
                line!(down, error = %error, "a segment could not be refreshed");
            }
            Self::Versions { failed, error } => {
                line!(down, connection = %connection, failed, error = %error, "the version keys of lookup segments could not be read, they keep their version: the cached answers live until their ttl");
            }
            Self::Metadata(error) => {
                line!(down, connection = %connection, error = %error, "the metadata of the segment writer could not be read, the segments keep their version: the cached answers live until their ttl");
            }
            Self::Snapshot { segment, class } => {
                line!(down && *class != Class::Set, connection = %connection, segment = %segment, class = class.word(), "a segment could not be refreshed, it keeps the last good set");
            }
        }
    }
}

/// The definition that stands for each name: the first one, whatever the two are. `definitions` are in the order of
/// the `segments` list, key order within a prefix and document order within a file.
pub(crate) fn effective(definitions: &[SegmentDefinition]) -> BTreeMap<&str, &SegmentDefinition> {
    // a later entry of a map replaces an earlier one, so the first is put last
    definitions
        .iter()
        .rev()
        .map(|d| (d.name.as_str(), d))
        .collect()
}

/// A later definition of a segment name of a flag set, which is not loaded. It names files and the segment, nothing of
/// their content.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SegmentConflict {
    /// The segment.
    pub name: String,
    /// The file whose definition stands, as `connection/key`.
    pub kept: String,
    /// The file whose definition is skipped.
    pub skipped: String,
}

/// What makes a segments file the same file wherever it is named: its connection and key, and the digest of its content
/// (semaphore `flagdata.objectName`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FileId(Arc<((String, String), Option<ContentDigest>)>);

impl FileId {
    /// The file `key` of `connection` that holds `body`.
    ///
    /// ```
    /// use semaffore_core::segments::FileId;
    ///
    /// let file = FileId::new("audiences", "beta.yaml", b"segments: []");
    /// assert_eq!(file, FileId::new("audiences", "beta.yaml", b"segments: []"));
    /// assert_ne!(file, FileId::new("audiences", "beta.yaml", b"segments: [ ]"));
    /// ```
    #[must_use]
    pub fn new(connection: &str, key: &str, body: &[u8]) -> Self {
        let digest = Some(ContentDigest::of(body));
        Self::digested((connection.to_owned(), key.to_owned()), digest)
    }

    /// The file at `object`, with the digest the loader has of it, if any.
    pub(crate) fn digested(object: (String, String), digest: Option<ContentDigest>) -> Self {
        Self(Arc::new((object, digest)))
    }

    fn label(&self) -> String {
        let (connection, key) = &self.0.0;
        format!("{connection}/{key}")
    }

    fn has_digest(&self) -> bool {
        self.0.1.is_some()
    }
}

/// The lines a pass has to tell, kept until it is over and then written at once.
///
/// ```
/// use semaffore_core::segments::PassLines;
///
/// // nothing was read, so nothing is written
/// PassLines::default().write("audiences", false);
/// ```
#[derive(Debug, Default)]
pub struct PassLines(pub(crate) Vec<PassLine>);

impl PassLines {
    /// Write the lines of `connection`: a warning each, or detail while the connection is down (its state line tells
    /// that), except for a set that the store answered about, which is always a warning.
    pub fn write(&self, connection: &str, down: bool) {
        for line in &self.0 {
            line.write(connection, down);
        }
    }

    /// Whether there is nothing to tell.
    #[must_use]
    pub(crate) const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// One check of the store of a connection (semaphore `segBinding.probe`).
///
/// It holds the commands that the segments of one segments file need there, and where the check stands. Every flag set
/// that reads the file shares it.
#[derive(Debug, Clone)]
pub struct StoreCheck {
    connection: String,
    plan: ProbePlan,
    probe: Arc<Mutex<Probe>>,
    /// The file the check is of; none for segments that no file made.
    file: Option<FileId>,
}

/// Where one check stands.
#[derive(Debug, Default)]
struct Probe {
    passed: bool,
    /// The watcher asks again from this time on.
    next: Duration,
    /// The failure told last: the same one is not told again (semaphore `failureNote`).
    told: Option<InitError>,
}

/// What was read of the metadata of the segment writer, per segment.
#[derive(Default)]
struct MetaTable {
    seen: HashMap<String, SdkMeta>,
    /// Segments whose read of the last pass failed: `seen` is the last good read.
    failed: HashSet<String>,
    bad: HashSet<String>,
    /// The formats told as not read, to tell each change once.
    unsupported: HashMap<String, Option<u64>>,
    /// The writer settings that differ, as told, to tell each change once.
    mismatched: HashMap<String, String>,
    /// Segments whose metadata read was answered at least once: until then the format of a set is not known.
    answered: HashSet<String>,
}

/// A setting of the segment writer that differs from the relay's (semaphore `SettingMismatch`): a hint for the
/// operator, which changes no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingMismatch {
    /// `layout`, `maxIdBytes`, `mode` or `normalize`.
    pub field: &'static str,
    /// What the writer recorded, `invalid` when it is no such setting.
    pub writer: String,
    /// What the relay is configured with.
    pub relay: String,
}

/// The metadata of a segment as the relay last read it, with `stale` set while the last read failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetaStatus {
    /// What the writer recorded (the last good read).
    pub meta: SdkMeta,
    /// The last read of the metadata failed: the fields are the last good read (`STALE`).
    pub stale: bool,
}

/// The answers of one prefetch, read by the rules engine.
#[derive(Debug, Default)]
pub struct Prefetched {
    answers: Answers,
    tally: Tally,
}

/// Up to this many answers are kept in a list and found by a scan, as semaphore's `smallBatch`: the few lookups of one
/// flag cost no hashed collection.
const SMALL_BATCH: usize = 8;

/// The answers of one prefetch. A list while they are few; above [`SMALL_BATCH`] by id, then by segment name, so a
/// lookup borrows both and an id, which comes from the request, is held once however many segments are asked about it.
#[derive(Debug)]
enum Answers {
    Few(Vec<(String, String, SegmentAnswer)>),
    Many(HashMap<String, HashMap<String, SegmentAnswer>>),
}

impl Default for Answers {
    fn default() -> Self {
        Self::Few(Vec::new())
    }
}

impl Answers {
    fn get(&self, segment: &str, id: &str) -> Option<&SegmentAnswer> {
        match self {
            Self::Few(list) => list
                .iter()
                .find(|(of, name, _)| of == id && name == segment)
                .map(|(_, _, answer)| answer),
            Self::Many(map) => map.get(id)?.get(segment),
        }
    }

    fn insert(&mut self, segment: &str, id: &str, answer: SegmentAnswer) {
        match self {
            Self::Few(list) => {
                if let Some(held) = list
                    .iter_mut()
                    .find(|(of, name, _)| of == id && name == segment)
                {
                    held.2 = answer;
                } else if list.len() < SMALL_BATCH {
                    list.push((id.to_owned(), segment.to_owned(), answer));
                } else {
                    let mut map: HashMap<String, HashMap<String, SegmentAnswer>> = HashMap::new();
                    for (of, name, answer) in list.drain(..) {
                        map.entry(of).or_default().insert(name, answer);
                    }
                    *self = Self::Many(map);
                    self.insert(segment, id, answer);
                }
            }
            Self::Many(map) => {
                if let Some(segments) = map.get_mut(id) {
                    segments.insert(segment.to_owned(), answer);
                } else {
                    let segments = HashMap::from([(segment.to_owned(), answer)]);
                    map.insert(id.to_owned(), segments);
                }
            }
        }
    }

    fn extend(&mut self, other: Self) {
        match other {
            Self::Few(list) => {
                for (id, segment, answer) in list {
                    self.insert(&segment, &id, answer);
                }
            }
            Self::Many(map) => {
                for (id, segments) in map {
                    for (segment, answer) in segments {
                        self.insert(&segment, &id, answer);
                    }
                }
            }
        }
    }

    fn values(&self) -> impl Iterator<Item = &SegmentAnswer> {
        let (few, many) = match self {
            Self::Few(list) => (Some(list), None),
            Self::Many(map) => (None, Some(map)),
        };
        few.into_iter()
            .flatten()
            .map(|(_, _, answer)| answer)
            .chain(
                many.into_iter()
                    .flat_map(HashMap::values)
                    .flat_map(HashMap::values),
            )
    }
}

/// What one prefetch did, for the span of the evaluation (Go `resolver.Tally`): no id, key or segment name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tally {
    /// Lookups answered from the cache.
    pub hits: u64,
    /// Lookups the cache could not answer: asked of the store.
    pub misses: u64,
    /// Calls made to the store.
    pub store_calls: u64,
    /// Lookups that waited for the call of another evaluation.
    pub coalesced: u64,
    /// Lookups left without an answer.
    pub unanswered: u64,
    /// Whether a call to the store failed as a whole.
    pub failed: bool,
    /// Whether a call to the store ran over its bound.
    pub timed_out: bool,
    /// The class of the failure of the lookups; `None` when none failed.
    pub error_class: Option<poll::Class>,
}

impl Tally {
    /// Add the tally of another prefetch.
    pub const fn add(&mut self, other: Self) {
        self.hits = self.hits.saturating_add(other.hits);
        self.misses = self.misses.saturating_add(other.misses);
        self.store_calls = self.store_calls.saturating_add(other.store_calls);
        self.coalesced = self.coalesced.saturating_add(other.coalesced);
        self.unanswered = self.unanswered.saturating_add(other.unanswered);
        self.failed |= other.failed;
        self.timed_out |= other.timed_out;
        if let Some(class) = other.error_class {
            self.note_class(class);
        }
    }

    // the first class stands, except that a cause that is told apart replaces `Other`, as semaphore classifies the
    // joined errors of a batch
    const fn note_class(&mut self, class: poll::Class) {
        if matches!(self.error_class, None | Some(poll::Class::Other)) {
            self.error_class = Some(class);
        }
    }
}

impl Prefetched {
    /// What the prefetch did.
    #[must_use]
    pub const fn tally(&self) -> Tally {
        self.tally
    }
}

const fn healthy(state: SegmentState) -> SegmentAnswer {
    SegmentAnswer {
        state,
        status: SegmentStatus::Healthy,
    }
}

/// The answer after a call to the store: its state, or a store error when it could not answer.
const fn after_call(state: SegmentState, failed: bool) -> SegmentAnswer {
    SegmentAnswer {
        state,
        status: if failed {
            SegmentStatus::StoreError
        } else {
            SegmentStatus::Healthy
        },
    }
}

impl Prefetched {
    /// The answer of a pair; a rule asks several times for each, so nothing is allocated.
    fn held(&self, segment: &str, subject: Option<&Value>) -> Option<&SegmentAnswer> {
        let id = id_of(subject?)?;
        self.answers.get(segment, &id)
    }
}

impl SegmentLookup for Prefetched {
    /// An attribute that is no identifier, and a pair that was not asked (a segment nobody defines), is not a member.
    fn answer(&self, segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        self.held(segment, subject)
            .copied()
            .unwrap_or(SegmentAnswer {
                state: SegmentState::NotMember,
                status: SegmentStatus::None,
            })
    }
}

/// The identifier a segment lookup uses for the value of an attribute (semaphore `flagdef.SegmentID`): a non empty
/// string, an integer, a float that holds a whole number. Anything else is no identifier.
#[must_use]
pub fn segment_id(value: &Value) -> Option<String> {
    id_of(value).map(Cow::into_owned)
}

/// The id that the attribute at `path` gives, borrowed from the context: a subject is not copied to be asked about.
fn borrowed_id<'a>(ctx: &EvalContext<'a>, path: &[String]) -> Option<Cow<'a, str>> {
    match subject_ref(ctx, path)? {
        Subject::Text(text) => (!text.is_empty()).then_some(Cow::Borrowed(text)),
        Subject::Json(value) => id_of(value),
        Subject::Flag(_) => None,
    }
}

fn id_of(value: &Value) -> Option<Cow<'_, str>> {
    match value {
        Value::String(text) if !text.is_empty() => Some(Cow::Borrowed(text)),
        Value::Number(number) => {
            if let Some(int) = number.as_i64() {
                Some(Cow::Owned(int.to_string()))
            } else if let Some(int) = number.as_u64() {
                Some(Cow::Owned(int.to_string()))
            } else {
                let float = number.as_f64()?;
                (float.is_finite() && float.fract() == 0.0)
                    .then(|| Cow::Owned(format!("{float:.0}")))
            }
        }
        _ => None,
    }
}

fn resolve(on_error: SegmentOnError, state: SegmentState) -> SegmentState {
    if state != SegmentState::Unknown {
        return state;
    }
    match on_error {
        SegmentOnError::NotMember => SegmentState::NotMember,
        SegmentOnError::Member => SegmentState::Member,
        SegmentOnError::Unknown => SegmentState::Unknown,
    }
}

/// The misses of one connection that its breakers let through, to be asked in one round trip.
struct Fetch<'a, 'w> {
    misses: Vec<Miss<'w>>,
    permits: Vec<Permit<'a>>,
    now: Duration,
    trace: &'a Trace,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What a lookup of one id found without asking the connection.
enum Settled {
    /// The held set or the cache knew the answer: a hit.
    Cached(SegmentState),
    /// The id is over the limit, or has nothing left once normalised: it can never be stored, so it is not a member
    /// and nothing is asked or cached.
    Unsent,
    /// The segment is in a format that is not read: unknown, with no call to the store.
    Unsupported,
}

/// A miss that goes to the store.
struct Miss<'w> {
    segment: String,
    /// The id as the caller sent it, borrowed: padding that normalisation trims is not copied for each segment.
    raw: &'w str,
    id: String,
    /// The generation of the segment when the miss was found.
    epoch: u64,
    /// Set on the miss that this evaluation asks the store about.
    lead: Option<Lead>,
}

/// Where the replies of the commands go.
enum Slot {
    /// `SMISMEMBER` of the misses at `ats`, preceded (when `exists` is set) by the EXISTS of the set key.
    Members { ats: Vec<usize>, exists: bool },
    /// EXISTS of one member key of `misses[at]`.
    Key { at: usize },
}

impl Segments {
    /// Segments with no member: nothing is defined.
    #[must_use]
    pub fn new(clock: Arc<dyn Ticker>, max_id: usize) -> Self {
        Self {
            definitions: HashMap::new(),
            statics: HashMap::new(),
            rejected: BTreeMap::new(),
            lookups: HashMap::new(),
            snapshots: HashMap::new(),
            units: Vec::new(),
            shared_statics: Mutex::default(),
            shared: false,
            conflicts: Vec::new(),
            followed_first: AtomicBool::new(false),
            hold_failing: Mutex::default(),
            stores: HashMap::new(),
            clock,
            stats: Stats::default(),
            identity: RandomState::new(),
            meta: Mutex::new(MetaTable::default()),
            watch: Mutex::new(HashMap::new()),
            states: ConnStates::default(),
            call: CallBound::default(),
            checks: Vec::new(),
            probes: Mutex::new(HashMap::new()),
            max_id: if max_id == 0 {
                DEFAULT_MAX_ID_BYTES
            } else {
                max_id
            },
        }
    }

    /// Is `name` a static segment, one whose members are written in a segments file?
    #[must_use]
    pub(crate) fn is_static(&self, name: &str) -> bool {
        self.statics.contains_key(name)
    }

    /// What the segments files say of `name`; none when nothing there defines it.
    pub(crate) fn definition(&self, name: &str) -> Option<Definition> {
        self.definitions.get(name).copied()
    }

    /// Is `name` a segment whose connection serves no segments?
    pub(crate) fn is_rejected(&self, name: &str) -> bool {
        self.rejected.contains_key(name)
    }

    /// Define a static segment.
    pub fn add_static(&mut self, name: &str, members: impl IntoIterator<Item = String>) {
        self.statics
            .insert(name.to_owned(), Arc::new(members.into_iter().collect()));
    }

    /// Share the state of the connections (the denial of the metadata read, its wait) with the other flag sets.
    pub fn set_states(&mut self, states: ConnStates) {
        for seg in self.lookups.values_mut().filter_map(Arc::get_mut) {
            seg.state = states.of(&seg.spec.connection);
        }
        for snap in self.snapshots.values_mut().filter_map(Arc::get_mut) {
            snap.state = states.of(&snap.spec.connection);
        }
        self.states = states;
    }

    /// The bindings that the background work runs on: those of the segments files, or these segments when no file
    /// made them. Two flag sets that list one file give the same binding.
    pub(crate) fn bindings(self: &Arc<Self>) -> &[Arc<Self>] {
        if self.units.is_empty() {
            std::slice::from_ref(self)
        } else {
            &self.units
        }
    }

    /// The lookup segments the background work is for: in a binding of a file, those that a flag set holds. A
    /// definition that every flag set skips, for an earlier one of its name, costs no store command and holds nothing.
    fn used_lookups(&self) -> impl Iterator<Item = (&String, &Arc<LookupSegment>)> {
        self.lookups
            .iter()
            .filter(|(_, seg)| !self.shared || Arc::strong_count(seg) > 1)
    }

    /// The snapshot segments, as [`Segments::used_lookups`].
    fn used_snapshots(&self) -> impl Iterator<Item = (&String, &Arc<SnapshotSegment>)> {
        self.snapshots
            .iter()
            .filter(|(_, snap)| !self.shared || Arc::strong_count(snap) > 1)
    }

    /// Forget what was read for the segments of this binding that no flag set holds any more.
    ///
    /// The watcher does it, and never the drop of a flag set's segments: a request can be their last holder, and it
    /// takes no lock. The counts only fall while the lock is held, so a segment that two holders leave at once is seen
    /// here at the latest.
    pub(crate) fn release_unheld(&self) {
        if !self.shared {
            return;
        }
        let _one_at_a_time = self.states.adopting();
        for (name, seg) in &self.lookups {
            if Arc::strong_count(seg) == 1 && seg.taken.swap(false, Ordering::AcqRel) {
                self.forget(name);
            }
        }
        for (name, snap) in &self.snapshots {
            if Arc::strong_count(snap) == 1 && snap.taken.swap(false, Ordering::AcqRel) {
                self.forget(name);
            }
        }
    }

    /// Forget all that was read for the segment `name` of this binding, which no flag set holds: a flag set that
    /// takes it later loads it, and its store is checked for it.
    fn forget(&self, name: &str) {
        let mut connection = None;
        if let Some(seg) = self.lookups.get(name) {
            connection = Some(seg.spec.connection.as_str());
            *lock(&seg.followed) = None;
            let mut due = lock(&seg.hold_due);
            seg.epoch.fetch_add(1, Ordering::AcqRel);
            seg.cache.clear();
            seg.held.store(Arc::new(None));
            *due = None;
        }
        if let Some(snap) = self.snapshots.get(name) {
            connection = Some(snap.spec.connection.as_str());
            let mut seen = lock(&snap.seen_version);
            snap.members.store(Arc::new(None));
            *seen = None;
            *lock(&snap.said) = None;
            for flag in [
                &snap.loaded,
                &snap.failing,
                &snap.broken,
                &snap.overdue,
                &snap.missing,
            ] {
                flag.store(false, Ordering::Release);
            }
            drop(seen);
        }
        let Some(connection) = connection else {
            return;
        };
        self.set_unsupported(name, false);
        {
            let mut table = lock(&self.meta);
            table.seen.remove(name);
            table.failed.remove(name);
            table.bad.remove(name);
            table.unsupported.remove(name);
            table.mismatched.remove(name);
            table.answered.remove(name);
        }
        if let Some(watch) = lock(&self.watch).get_mut(connection) {
            watch.last_ok.remove(name);
            // the next holder of the segment is told of its failures, the same ones included
            watch.classes.remove(name);
        }
        for check in self.checks.iter().filter(|c| c.connection == connection) {
            *lock(&check.probe) = Probe::default();
        }
        self.followed_first.store(false, Ordering::Release);
    }

    /// Set the bound of one lookup call (semaphore `segments.resolver.callTimeout`).
    pub fn set_call_bound(&mut self, call: CallBound) {
        self.call = call;
    }

    /// Has a store that these segments need no outcome of its first dial yet?
    #[must_use]
    pub fn awaiting_first_dial(&self) -> bool {
        self.plans().keys().any(|connection| {
            self.stores
                .get(*connection)
                .is_some_and(|s| s.dial_state() == DialState::Connecting)
        })
    }

    /// Give a connection its store.
    pub fn add_store(&mut self, connection: &str, store: Arc<dyn Store>) {
        self.stores.insert(connection.to_owned(), store);
    }

    /// Tell each connection's store which commands the segments here need, for its start check (`Provider.Init` probes
    /// what the segments of its connection use). A connection that no segment here uses is told nothing.
    pub fn declare_uses(&self) {
        for (connection, plan) in self.plans() {
            if let Some(store) = self.stores.get(connection) {
                store.declare(&plan);
            }
        }
    }

    /// The commands the segments here need, for each connection.
    fn plans(&self) -> HashMap<&str, ProbePlan> {
        let mut by_connection: HashMap<&str, Vec<ProbeSegment>> = HashMap::new();
        for (name, lookup) in self.used_lookups() {
            by_connection
                .entry(lookup.spec.connection.as_str())
                .or_default()
                .push(ProbeSegment {
                    name: name.clone(),
                    layout: lookup.spec.layout,
                    key: lookup.spec.key.clone(),
                    missing: lookup.spec.missing,
                    snapshot: false,
                    version_key: None,
                    meta_key: lookup.spec.meta_key.clone(),
                });
        }
        for (name, snap) in self.used_snapshots() {
            by_connection
                .entry(snap.spec.connection.as_str())
                .or_default()
                .push(ProbeSegment {
                    name: name.clone(),
                    layout: Layout::Set,
                    key: snap.spec.key.clone(),
                    missing: snap.spec.missing,
                    snapshot: true,
                    version_key: match &snap.spec.version {
                        SnapshotVersion::Key(key) => Some(key.clone()),
                        SnapshotVersion::Fixed | SnapshotVersion::Always => None,
                    },
                    meta_key: snap.spec.meta_key.clone(),
                });
        }
        by_connection
            .into_iter()
            .map(|(connection, segments)| (connection, ProbePlan::of(&segments)))
            .collect()
    }

    /// Is a check of the store of `connection` still owed: a segment here uses it and its check has not passed yet?
    #[must_use]
    pub fn needs_probe(&self, connection: &str) -> bool {
        if !self
            .stores
            .get(connection)
            .is_some_and(|store| store.checks_after_start())
        {
            return false;
        }
        let used = self
            .used_lookups()
            .any(|(_, s)| s.spec.connection == connection)
            || self
                .used_snapshots()
                .any(|(_, s)| s.spec.connection == connection);
        if !self.checks.is_empty() {
            return used
                && self
                    .checks
                    .iter()
                    .any(|check| check.connection == connection && !lock(&check.probe).passed);
        }
        used && !lock(&self.probes)
            .get(connection)
            .is_some_and(|probe| lock(probe).passed)
    }

    /// The checks of `connection`: those of the files read here, else one for these segments.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::segments::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// assert!(segments.checks_of("audiences").is_empty());
    /// ```
    #[must_use]
    pub fn checks_of(&self, connection: &str) -> Vec<StoreCheck> {
        if !self.checks.is_empty() {
            let mut checks: Vec<StoreCheck> = self
                .checks
                .iter()
                .filter(|check| check.connection == connection)
                .cloned()
                .collect();
            // a binding asks for what is used now, not for what its file defines
            if self.shared {
                match self.plans().remove(connection) {
                    Some(plan) => checks.iter_mut().for_each(|c| c.plan = plan.clone()),
                    None => checks.clear(),
                }
            }
            return checks;
        }
        let Some(plan) = self.plans().remove(connection) else {
            return Vec::new();
        };
        let probe = Arc::clone(lock(&self.probes).entry(connection.to_owned()).or_default());
        vec![StoreCheck {
            connection: connection.to_owned(),
            plan,
            probe,
            file: None,
        }]
    }

    /// What the state line of `connection` reads from these segments (semaphore `connectionFailing`): does a lookup
    /// find the store failing, how many snapshot sets fail, and how many were tried.
    #[must_use]
    pub fn health(&self, connection: &str) -> (bool, usize, usize) {
        let lookups = self
            .used_lookups()
            .any(|(_, seg)| seg.spec.connection == connection && seg.state.is_failing());
        let (mut failing, mut total) = (0_usize, 0_usize);
        for (_, snap) in self.used_snapshots() {
            if snap.spec.connection != connection {
                continue;
            }
            let fails = snap.failing.load(Ordering::Acquire);
            // a set that the store answered about is not counted: one broken set is not a store that fails
            if snap.broken.load(Ordering::Acquire)
                || (!fails && !snap.loaded.load(Ordering::Acquire))
            {
                continue;
            }
            failing = failing.saturating_add(usize::from(fails));
            total = total.saturating_add(1);
        }
        (lookups, failing, total)
    }

    /// [`Segments::ask_store`] as the lines the watcher writes.
    pub(crate) async fn check_lines(
        &self,
        connection: &str,
        checks: Vec<StoreCheck>,
        tracer: Option<&SharedTracer>,
    ) -> Vec<PassLine> {
        let failed = self.ask_store(connection, checks, tracer).await;
        let kind = self
            .stores
            .get(connection)
            .map_or("custom", |store| store.kind());
        failed
            .into_iter()
            .map(|error| PassLine::Check(kind, error))
            .collect()
    }

    /// Asks the store of `connection` what `checks` need, unless that passed before. `checks` are of this connection:
    /// those of [`Segments::watch_probe`], which are due, or all of [`Segments::checks_of`].
    ///
    /// Returns the failures that were not returned last time. A `segments store check` root span covers it when the
    /// store is asked (semaphore `segBinding.probe`).
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::segments::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// let checks = segments.checks_of("audiences");
    /// assert!(segments.ask_store("audiences", checks, None).await.is_empty());
    /// # });
    /// ```
    pub async fn ask_store(
        &self,
        connection: &str,
        checks: Vec<StoreCheck>,
        tracer: Option<&SharedTracer>,
    ) -> Vec<InitError> {
        let mut failures = Vec::new();
        let Some(store) = self.stores.get(connection) else {
            return failures;
        };
        // one span for the checks of the connection, started when the store is first asked
        let (mut span, mut failed) = (None, false);
        for StoreCheck {
            mut plan, probe, ..
        } in checks
        {
            if !store.checks_after_start() || lock(&probe).passed {
                continue;
            }
            // the retry schedule owns a denied metadata read (`probeMeta` returns at `metaOff`)
            if self.states.of(connection).is_off() {
                plan.meta_key = None;
            }
            span.get_or_insert_with(|| meta::segment_span(tracer, "store check", connection));
            let Some(answer) = store.init(&plan).await else {
                // semaphore `lazyBinding.Init`: a store that is not connected is a failed check
                failed = true;
                let told = Self::note_probe(&mut lock(&probe), Err(InitError::NotConnected));
                failures.extend(told);
                continue;
            };
            self.states.of(connection).record(answer.is_ok());
            failed |= answer.is_err();
            failures.extend(Self::note_probe(&mut lock(&probe), answer));
        }
        if let Some(span) = span {
            span.finish(failed);
        }
        failures
    }

    /// Keeps the answer of one check; returns a failure that differs from the one kept before.
    fn note_probe(probe: &mut Probe, answer: Result<(), InitError>) -> Option<InitError> {
        match answer {
            Ok(()) => {
                probe.passed = true;
                probe.told = None;
                None
            }
            Err(error) if probe.told == Some(error) => None,
            Err(error) => {
                probe.told = Some(error);
                Some(error)
            }
        }
    }

    /// Define a segment whose connection is not one that serves segments (semaphore `CheckDynamic`): nobody is its
    /// member, whatever `onError` says, and the answer reads `NOT_CONFIGURED`.
    pub fn add_rejected(&mut self, name: &str, connection: &str) {
        self.rejected.insert(name.to_owned(), connection.to_owned());
    }

    /// How many segments are static, dynamic (the rejected ones included) and rejected.
    #[must_use]
    pub fn counts(&self) -> (usize, usize, usize) {
        let rejected = self.rejected.len();
        let served = self.lookups.len().saturating_add(self.snapshots.len());
        (
            self.statics.len(),
            served.saturating_add(rejected),
            rejected,
        )
    }

    /// The rejected definitions: segment name and connection.
    pub fn rejected(&self) -> impl Iterator<Item = (&str, &str)> {
        self.rejected
            .iter()
            .map(|(name, connection)| (name.as_str(), connection.as_str()))
    }

    /// Define a lookup segment.
    pub fn add_lookup(&mut self, name: &str, spec: LookupSpec) {
        let cache = ShardedLru::new(spec.max_entries, spec.shards);
        let state = self.states.of(&spec.connection);
        self.lookups.insert(
            name.to_owned(),
            Arc::new(LookupSegment {
                state,
                breaker: self.call.breaker().map(Breaker::new),
                recovered: AtomicU64::new(0),
                // a segment with no cache still coalesces its lookups
                flights: Arc::default(),
                spec,
                cache,
                held: ArcSwap::from_pointee(None),
                unsupported: AtomicBool::new(false),
                hold_due: Mutex::new(None),
                followed: Mutex::new(None),
                epoch: AtomicU64::new(0),
                taken: AtomicBool::new(false),
                absent: AtomicBool::new(false),
                oversize: OversizeLog::default(),
            }),
        );
    }

    /// Define a snapshot segment; it answers by `on_error` until [`Segments::refresh`] has loaded it.
    pub fn add_snapshot(&mut self, name: &str, spec: SnapshotSpec) {
        let state = self.states.of(&spec.connection);
        self.snapshots.insert(
            name.to_owned(),
            Arc::new(SnapshotSegment {
                state,
                said: Mutex::default(),
                file: None,
                taken: AtomicBool::new(false),
                first: Mutex::default(),
                spec,
                members: ArcSwap::from_pointee(None),
                generations: Mutex::default(),
                seen_version: Mutex::new(None),
                format_changes: AtomicU64::new(0),
                missing: AtomicBool::new(false),
                loaded: AtomicBool::new(false),
                unsupported: AtomicBool::new(false),
                failing: AtomicBool::new(false),
                broken: AtomicBool::new(false),
                overdue: AtomicBool::new(false),
                oversize: OversizeLog::default(),
            }),
        );
    }

    /// The later definitions of a name that the files of these segments hold and that are not loaded.
    #[must_use]
    pub fn conflicts(&self) -> &[SegmentConflict] {
        &self.conflicts
    }

    /// The counters.
    #[must_use]
    pub fn stats(&self) -> StatsView {
        // lookups are counted here, the background reads by the bindings, which flag sets share
        let mut view = self.stats.view();
        view.entries = self
            .lookups
            .values()
            .map(|seg| count_u64(seg.cache.len()))
            .fold(0, u64::saturating_add);
        self.units.iter().fold(view, |mut sum, unit| {
            let unit = unit.stats.view();
            sum.snapshot_loads = sum.snapshot_loads.saturating_add(unit.snapshot_loads);
            sum.meta_reads = sum.meta_reads.saturating_add(unit.meta_reads);
            sum
        })
    }

    /// Does it define no segment at all?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.statics.is_empty()
            && self.rejected.is_empty()
            && self.lookups.is_empty()
            && self.snapshots.is_empty()
    }

    /// Is the segment defined (static, snapshot or lookup)?
    #[must_use]
    pub fn defines(&self, name: &str) -> bool {
        self.statics.contains_key(name)
            || self.rejected.contains_key(name)
            || self.lookups.contains_key(name)
            || self.snapshots.contains_key(name)
    }

    /// Which lookup segments `terms` ask: the same number for one segment that several segments objects share.
    pub(crate) fn lookup_ids<'t>(
        &self,
        terms: impl IntoIterator<Item = &'t SegmentTerm>,
    ) -> HashSet<usize> {
        terms
            .into_iter()
            .filter_map(|term| self.lookups.get(&term.name))
            .map(|segment| Arc::as_ptr(segment).addr())
            .collect()
    }

    /// Answer the memberships a flag's rules can need for one evaluation.
    ///
    /// The attribute of each term is the id, the terms of segments that nobody defines are left out (they match nobody). Call it once for a flag, or once for
    /// all the flags of a bulk request. The spans of the lookups are children of `trace`.
    pub async fn prefetch_terms_traced<'a>(
        &self,
        terms: impl IntoIterator<Item = &'a SegmentTerm>,
        ctx: &EvalContext<'_>,
        trace: &Trace,
    ) -> Prefetched {
        let terms: Vec<&SegmentTerm> = terms.into_iter().collect();
        // a few terms are compared with each other: no hashed collection for the usual single flag
        if terms.len() <= SMALL_BATCH {
            let mut ids: Vec<(&str, Cow<'_, str>)> = Vec::with_capacity(terms.len());
            for term in terms {
                if !self.defines(&term.name) {
                    continue;
                }
                if let Some(id) = borrowed_id(ctx, &term.path)
                    && !ids.iter().any(|(name, of)| *name == term.name && *of == id)
                {
                    ids.push((&term.name, id));
                }
            }
            let wanted: Vec<(&str, &str)> =
                ids.iter().map(|(name, id)| (*name, id.as_ref())).collect();
            return self.prefetch_traced(&wanted, trace).await;
        }
        // many flags name the same term, and many segments the same attribute: each attribute is read once
        let mut seen: HashSet<&SegmentTerm> = HashSet::new();
        let mut subjects = HashMap::new();
        let mut named = Vec::new();
        for term in terms {
            if seen.insert(term) && self.defines(&term.name) {
                subjects
                    .entry(&term.path)
                    .or_insert_with(|| borrowed_id(ctx, &term.path));
                named.push(term);
            }
        }
        // two attributes may name one id: the store is asked about the pair once, and the id is not copied for it
        let mut asked = HashSet::new();
        let mut wanted: Vec<(&str, &str)> = Vec::new();
        for term in named {
            if let Some(Some(id)) = subjects.get(&term.path) {
                let pair = (term.name.as_str(), id.as_ref());
                if asked.insert(pair) {
                    wanted.push(pair);
                }
            }
        }
        self.prefetch_traced(&wanted, trace).await
    }

    /// The first load of the snapshot segments that hold nothing yet. A failure is tried again at the next pass (and by
    /// the watcher). Returns how many segments failed.
    pub async fn refresh(&self) -> usize {
        if self.units.is_empty() {
            return self.refresh_own().await;
        }
        let mut failed = 0_usize;
        for unit in &self.units {
            failed = failed.saturating_add(unit.refresh_own().await);
        }
        failed
    }

    async fn refresh_own(&self) -> usize {
        let mut failed = 0_usize;
        for (name, snap) in self.used_snapshots() {
            if self.refresh_one(name, snap).await.is_err() {
                failed = failed.saturating_add(1);
            }
        }
        failed
    }

    /// The metadata of a segment as the last pass read it (`STALE` while the read of the last pass failed); `None`
    /// for a segment with no metadata (written by hand, a declared version, or the read is denied).
    #[must_use]
    pub fn meta_of(&self, name: &str) -> Option<MetaStatus> {
        self.of_binding(name, |unit| unit.own_meta_of(name))
    }

    /// What `read` finds here or in the binding whose definition these segments took, not in one that was skipped.
    fn of_binding<T>(&self, name: &str, read: impl Fn(&Self) -> Option<T>) -> Option<T> {
        let takes = |unit: &&Arc<Self>| {
            let lookup = self.lookups.get(name).zip(unit.lookups.get(name));
            let snapshot = self.snapshots.get(name).zip(unit.snapshots.get(name));
            lookup.is_some_and(|(own, of)| Arc::ptr_eq(own, of))
                || snapshot.is_some_and(|(own, of)| Arc::ptr_eq(own, of))
        };
        read(self).or_else(|| read(self.units.iter().find(takes)?))
    }

    /// The writer settings of `meta` that differ from those of the segment (semaphore `segmentMismatches`), in the
    /// order of the names of the fields.
    fn mismatches(&self, name: &str, meta: &SdkMeta) -> Vec<SettingMismatch> {
        let (layout, mode, normalize) = if let Some(seg) = self.lookups.get(name) {
            (seg.spec.layout, "lookup", seg.spec.normalize)
        } else if let Some(snap) = self.snapshots.get(name) {
            (Layout::Set, "snapshot", snap.spec.normalize)
        } else {
            return Vec::new();
        };
        // nothing is told of a hash that records no version
        if meta.version.is_none() {
            return Vec::new();
        }
        let layout = match layout {
            Layout::Set => "set",
            Layout::Keys => "keys",
        };
        let normalize = match normalize {
            Normalize::None => "none",
            Normalize::TrimLower => "trimLower",
        };
        let hints = &meta.writer;
        let max_id = self.max_id.to_string();
        let max_written = hints.max_id_bytes.map(|bytes| bytes.to_string());
        [
            ("layout", hints.layout.as_deref(), layout, ["set", "keys"]),
            (
                "maxIdBytes",
                max_written.as_deref(),
                max_id.as_str(),
                [""; 2],
            ),
            ("mode", hints.mode.as_deref(), mode, ["snapshot", "lookup"]),
            (
                "normalize",
                hints.normalize.as_deref(),
                normalize,
                ["none", "trimLower"],
            ),
        ]
        .into_iter()
        .filter_map(|(field, writer, relay, known)| {
            let writer = writer.filter(|writer| *writer != relay)?;
            let shown = field == "maxIdBytes" || known.contains(&writer);
            Some(SettingMismatch {
                field,
                writer: if shown { writer } else { "invalid" }.to_owned(),
                relay: relay.to_owned(),
            })
        })
        .collect()
    }

    /// The label of the format of a segment that is not read for it, and whether the last read failed.
    fn own_unsupported_of(&self, name: &str) -> Option<(String, bool)> {
        let table = lock(&self.meta);
        table.unsupported.get(name).map(|format| {
            let label = format.map_or_else(|| "invalid".to_owned(), |n| n.to_string());
            (label, table.failed.contains(name))
        })
    }

    fn own_meta_of(&self, name: &str) -> Option<MetaStatus> {
        let table = lock(&self.meta);
        table.seen.get(name).map(|meta| MetaStatus {
            meta: meta.clone(),
            stale: table.failed.contains(name),
        })
    }

    /// The version token of a segment that follows the metadata: `None` when it has no announced metadata, the error
    /// when the read of the last pass failed (what was read before is never a fresh token).
    fn meta_version(&self, name: &str) -> Result<Option<String>, StoreError> {
        let table = lock(&self.meta);
        if table.failed.contains(name) {
            return Err(StoreError::Unavailable);
        }
        Ok(table.seen.get(name).and_then(SdkMeta::token))
    }

    /// Apply the version of the metadata to a lookup segment.
    fn follow(seg: &LookupSegment, token: Option<String>) {
        let mut followed = lock(&seg.followed);
        if *followed == token {
            return;
        }
        // a changed version (or a followed one that is gone) means a changed set: the answers are read again
        *followed = token;
        drop(followed);
        let mut due = lock(&seg.hold_due);
        seg.epoch.fetch_add(1, Ordering::AcqRel);
        seg.cache.clear();
        seg.held.store(Arc::new(None));
        *due = None;
        drop(due);
    }

    /// The first load of a snapshot segment (`Holder.Refresh` of a holder that holds nothing): its version is read, then
    /// the set. Every later refresh is the watcher's ([`Segments::watch_pass_lines`]).
    async fn refresh_one(&self, name: &str, snap: &SnapshotSegment) -> Result<(), StoreError> {
        if snap.loaded.load(Ordering::Acquire) {
            return Ok(());
        }
        if snap.unsupported.load(Ordering::Acquire) {
            return Err(StoreError::Protocol);
        }
        let version = match &snap.spec.version {
            SnapshotVersion::Key(key) => {
                let Some(store) = self.stores.get(&snap.spec.connection) else {
                    return Err(StoreError::Unavailable);
                };
                store.version(key).await?
            }
            SnapshotVersion::Always if snap.spec.meta_key.is_some() => self.snapshot_token(name)?,
            SnapshotVersion::Always | SnapshotVersion::Fixed => None,
        };
        self.load_snapshot(snap, version).await
    }

    /// Read the set of a snapshot segment and keep it with the version it was read under. A failure keeps the last good set.
    ///
    /// The flag sets of several loader lanes, and the watcher, can all find the set not loaded yet: one of them reads,
    /// and those that waited for it have its result.
    async fn load_snapshot(
        &self,
        snap: &SnapshotSegment,
        version: Option<String>,
    ) -> Result<(), StoreError> {
        if snap.loaded.load(Ordering::Acquire) {
            return self.pull_snapshot(snap, version).await;
        }
        let turn = Arc::clone(&lock(&snap.first));
        let loaded = turn
            .get_or_init(|| async {
                if snap.loaded.load(Ordering::Acquire) {
                    return Ok(());
                }
                self.pull_snapshot(snap, version).await
            })
            .await
            .clone();
        // the result is for those that waited for it: a segment that is not loaded later reads again
        let mut now = lock(&snap.first);
        if Arc::ptr_eq(&now, &turn) {
            *now = Arc::default();
        }
        drop(now);
        loaded
    }

    async fn pull_snapshot(
        &self,
        snap: &SnapshotSegment,
        version: Option<String>,
    ) -> Result<(), StoreError> {
        let Some(store) = self.stores.get(&snap.spec.connection) else {
            return Err(StoreError::Unavailable);
        };
        let format = snap.format_changes.load(Ordering::Acquire);
        let read = store.members(&snap.spec.key).await;
        // a pull tells a failure and no recovery: semaphore writes `recovered` after a lookup
        let state = &snap.state;
        match &read {
            Ok(_) => state.record(true),
            Err(error) => {
                state.count_store_error();
                state.observe_call(&snap.spec.connection, Err(error.clone()));
            }
        }
        let set = read?;
        let missing = set.is_none();
        bump(&self.stats.snapshot_loads, 1);
        // a missing set is held as empty when it means notMember, and not held (every answer Unknown) otherwise
        let held = match (set, snap.spec.missing) {
            (Some(set), _) => Some(set),
            (None, MissingKey::NotMember) => Some(HashSet::new()),
            (None, MissingKey::Unknown) => None,
        };
        // compared before the lock: the sets may be large
        let was_missing = snap.missing.load(Ordering::Acquire);
        let old = snap.members.load_full();
        let same = *old == held && (was_missing || !missing);
        // published under the lock that `forget` clears under: never loaded with the members forgotten
        let mut seen = lock(&snap.seen_version);
        // the format turned while the set was read: nothing says what was read is in the format read here
        if snap.unsupported.load(Ordering::Acquire)
            || snap.format_changes.load(Ordering::Acquire) != format
        {
            snap.failing.store(true, Ordering::Release);
            return Err(StoreError::Protocol);
        }
        snap.missing.store(missing, Ordering::Release);
        // the same members read again keep the held set, so nothing is told of a pull that brings nothing new
        // (semaphore `Holder.Refresh` and `markMissing`)
        let kept =
            same && snap.loaded.load(Ordering::Acquire) && Arc::ptr_eq(&snap.members.load(), &old);
        if !kept {
            let held = Arc::new(held);
            if held.is_some() {
                let mut generations = lock(&snap.generations);
                generations.retain(|old| old.strong_count() > 0);
                generations.push(Arc::downgrade(&held));
            }
            snap.members.store(held);
        }
        *seen = version;
        snap.loaded.store(true, Ordering::Release);
        drop(seen);
        if !kept {
            self.states.tell_installed();
        }
        // released while it was read: the next release looks at it again
        snap.taken.store(true, Ordering::Release);
        // a load that worked ends the failure, whichever path made it (semaphore `Holder.Refresh` stores a fresh state)
        snap.failing.store(false, Ordering::Release);
        snap.broken.store(false, Ordering::Release);
        Ok(())
    }

    /// Answer the memberships of `(segment, id)` pairs. All cache misses of all lookup segments of one connection go out
    /// as ONE round trip; an evaluation whose pairs are all answered from memory makes no call.
    ///
    /// Inside a `segmentLookups` span, a child of `trace` (Go `View.Fetch`), with one client span for each call to a store below it. No span when nothing is asked.
    pub async fn prefetch_traced(&self, wanted: &[(&str, &str)], trace: &Trace) -> Prefetched {
        if wanted.is_empty() || !trace.is_on() {
            return self.prefetch_in(wanted, &Trace::off()).await;
        }
        let mut span = trace.child("segmentLookups", SpanKind::Internal);
        let out = self.prefetch_in(wanted, &span.trace()).await;
        self.describe(&mut span, &out.tally, wanted.len());
        out
    }

    // Go `describeSpan`: the connections (names of the bootstrap file) and counts, never a segment, an identifier or
    // the text of an error.
    fn describe(&self, span: &mut Child, tally: &Tally, lookups: usize) {
        let result = if tally.timed_out {
            span.fail("timeout");
            "timeout"
        } else if tally.failed {
            span.fail("segment lookups failed");
            "failed"
        } else if tally.unanswered > 0 {
            "unanswered"
        } else {
            "answered"
        };
        let mut connections: Vec<String> = self.stores.keys().cloned().collect();
        connections.sort();
        span.set("semaphore.segment.connections", Attr::Strs(connections));
        span.set("semaphore.segment.lookups", Attr::Int(count(lookups)));
        span.set(
            "semaphore.segment.unanswered",
            Attr::Int(count(tally.unanswered)),
        );
        span.set("semaphore.segment.result", Attr::Str(result.to_owned()));
    }

    async fn prefetch_in(&self, wanted: &[(&str, &str)], trace: &Trace) -> Prefetched {
        let mut out = Prefetched::default();
        let mut misses = Vec::new();
        let now = self.clock.elapsed();
        for &(name, raw) in wanted {
            if out.answers.get(name, raw).is_some() {
                continue;
            }
            if let Some(set) = self.statics.get(name) {
                let state = if set.contains(raw) {
                    SegmentState::Member
                } else {
                    SegmentState::NotMember
                };
                out.answers.insert(name, raw, healthy(state));
            } else if self.rejected.contains_key(name) {
                let answer = SegmentAnswer {
                    state: SegmentState::NotMember,
                    status: SegmentStatus::NotConfigured,
                };
                out.answers.insert(name, raw, answer);
            } else if let Some(snap) = self.snapshots.get(name) {
                out.answers
                    .insert(name, raw, self.snapshot_state(name, snap, raw));
            } else if let Some(seg) = self.lookups.get(name) {
                match self.cached_or_miss(name, seg, raw, now) {
                    Ok(Settled::Cached(state)) => {
                        out.tally.hits = out.tally.hits.saturating_add(1);
                        out.answers.insert(name, raw, healthy(state));
                    }
                    // answered, not looked up and not cached: neither a hit nor a miss
                    Ok(Settled::Unsent) => {
                        out.answers
                            .insert(name, raw, healthy(SegmentState::NotMember));
                    }
                    Ok(Settled::Unsupported) => {
                        let state = resolve(seg.spec.on_error, SegmentState::Unknown);
                        out.answers.insert(name, raw, after_call(state, true));
                    }
                    Err(miss) => misses.push(miss),
                }
            }
        }
        // a second round only for the lookups whose caller went away with their call
        while !misses.is_empty() {
            misses = self.round(misses, now, &mut out, trace).await;
        }
        out.tally.unanswered = count_u64(
            out.answers
                .values()
                .filter(|answer| answer.state == SegmentState::Unknown)
                .count(),
        );
        out
    }

    /// Ask the store about the misses that no call is out for, one call for each connection and all at once, so a
    /// store that hangs delays no other (semaphore `Begin`, then `Wait`); then wait for the calls of others. All own calls end before the first wait, so two evaluations never wait for each other. Returns the
    /// lookups that nobody answered.
    async fn round<'w>(
        &self,
        misses: Vec<Miss<'w>>,
        now: Duration,
        out: &mut Prefetched,
        trace: &Trace,
    ) -> Vec<Miss<'w>> {
        let mut by_connection: HashMap<&str, Vec<Miss<'w>>> = HashMap::new();
        let mut joined = Vec::new();
        for mut miss in misses {
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            match seg.flights.enlist(&miss.id, miss.epoch) {
                Part::Wait(waiting) => joined.push((miss, waiting)),
                Part::Lead(lead) => {
                    // a call that ended between the first look and this one has filled the cache
                    let cached = seg.cache.get(&miss.id, now);
                    if let Some(state) = cached {
                        out.tally.hits = out.tally.hits.saturating_add(1);
                        seg.state.count_late_hit();
                        lead.publish(Told::answered(state));
                        out.answers.insert(&miss.segment, miss.raw, healthy(state));
                        continue;
                    }
                    out.tally.misses = out.tally.misses.saturating_add(1);
                    miss.lead = Some(lead);
                    by_connection
                        .entry(seg.spec.connection.as_str())
                        .or_default()
                        .push(miss);
                }
            }
        }
        let mut calls = Vec::new();
        for misses in by_connection.into_values() {
            let (misses, permits) = self.admit(misses, now, out);
            calls.push(self.fetch(Fetch {
                misses,
                permits,
                now,
                trace,
            }));
        }
        for got in join_all(calls).await {
            out.tally.add(got.tally);
            out.answers.extend(got.answers);
        }
        let mut left = Vec::new();
        for (mut miss, mut waiting) in joined {
            let told = waiting
                .wait_for(Option::is_some)
                .await
                .ok()
                .and_then(|told| *told);
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            let Some(told) = told else {
                // asked again as of now: a version that changed meanwhile has its own call, which this one joins
                miss.epoch = seg.epoch.load(Ordering::Acquire);
                left.push(miss);
                continue;
            };
            out.tally.coalesced = out.tally.coalesced.saturating_add(1);
            out.tally.failed |= told.failed;
            out.tally.timed_out |= told.timed_out;
            if let Some(class) = told.class {
                out.tally.note_class(class);
            }
            out.answers.insert(
                &miss.segment,
                miss.raw,
                after_call(resolve(seg.spec.on_error, told.state), told.failed),
            );
        }
        left
    }

    fn snapshot_state(&self, name: &str, snap: &SnapshotSegment, raw: &str) -> SegmentAnswer {
        let Ok(id) = normalize_id(snap.spec.normalize, raw, self.max_id) else {
            snap.oversize
                .note(name, raw.len(), self.max_id, self.clock.as_ref());
            return healthy(SegmentState::NotMember);
        };
        // Go `normalized.Answer`: under trim-lower an id with no key, the empty id too, is not asked of the set
        if snap.spec.normalize == Normalize::TrimLower && id.is_empty() {
            return healthy(SegmentState::NotMember);
        }
        let held = snap.members.load();
        let state = match &**held {
            // the writer's form, or the form a set loaded by hand holds
            Some(set) if set.contains(&id) || set.contains(raw) => SegmentState::Member,
            Some(_) => SegmentState::NotMember,
            None => SegmentState::Unknown,
        };
        // an unknown answer of a set that is missing (missingKey unknown) is healthy while the last answer of the
        // store was "missing" (semaphore `answerNoSet`); one of a set that was never loaded, or whose refresh then
        // failed, holds no set to serve as stale data: a store error
        let failed = state == SegmentState::Unknown
            && (!snap.loaded.load(Ordering::Acquire) || snap.failing.load(Ordering::Acquire));
        let old = !failed
            && (snap.failing.load(Ordering::Acquire) || snap.overdue.load(Ordering::Acquire));
        SegmentAnswer {
            state: resolve(snap.spec.on_error, state),
            status: if failed {
                SegmentStatus::StoreError
            } else if old {
                SegmentStatus::Stale
            } else {
                SegmentStatus::Healthy
            },
        }
    }

    fn cached_or_miss<'w>(
        &self,
        name: &str,
        seg: &LookupSegment,
        raw: &'w str,
        now: Duration,
    ) -> Result<Settled, Miss<'w>> {
        let Ok(id) = normalize_id(seg.spec.normalize, raw, self.max_id) else {
            seg.oversize
                .note(name, raw.len(), self.max_id, self.clock.as_ref());
            return Ok(Settled::Unsent); // over the limit
        };
        // Go `segState.normalize`: an id that trims to nothing names no member, so the store is not asked for ""
        if id.is_empty() && !raw.is_empty() {
            return Ok(Settled::Unsent);
        }
        if seg.unsupported.load(Ordering::Acquire) {
            return Ok(Settled::Unsupported);
        }
        if let Some(state) = Self::held_answer(seg, &id, now) {
            bump(&self.stats.hits, 1);
            seg.state.count_lookup(true);
            return Ok(Settled::Cached(state));
        }
        let hit = seg.cache.get(&id, now);
        if let Some(state) = hit {
            bump(&self.stats.hits, 1);
            seg.state.count_lookup(true);
            return Ok(Settled::Cached(state));
        }
        bump(&self.stats.misses, 1);
        seg.state.count_lookup(false);
        Err(Miss {
            segment: name.to_owned(),
            raw,
            id,
            epoch: seg.epoch.load(Ordering::Acquire),
            lead: None,
        })
    }

    /// The answer of the held set while it is younger than the ttl; an older set is dropped.
    fn held_answer(seg: &LookupSegment, id: &str, now: Duration) -> Option<SegmentState> {
        let guard = seg.held.load();
        let held = (**guard).as_ref()?;
        if now.saturating_sub(held.read_at) < seg.spec.ttl {
            return Some(if held.members.contains(id) {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            });
        }
        // only the set that was seen: a refresh may have held a fresh one since
        seg.held.compare_and_swap(&*guard, Arc::new(None));
        None
    }

    /// The set when it exists (or its absence means an empty set) and fits; `None` when it is not to be held now.
    async fn read_whole(&self, seg: &LookupSegment) -> Result<Option<HashSet<String>>, StoreError> {
        let Some(store) = self.stores.get(&seg.spec.connection) else {
            return Err(StoreError::Unavailable);
        };
        let Some(size) = store.size(&seg.spec.key).await? else {
            return Ok(None);
        };
        let empty = || (seg.spec.missing == MissingKey::NotMember).then(HashSet::new);
        if size > seg.spec.max_entries {
            return Ok(None);
        }
        if size == 0 {
            return Ok(empty());
        }
        let Some(mut set) = store.members(&seg.spec.key).await? else {
            return Ok(empty());
        };
        set.retain(|id| id.len() <= self.max_id);
        Ok((set.len() <= seg.spec.max_entries).then_some(set))
    }

    /// The one round trip of a connection, within the bound of a call; `None` when the store gave no reply.
    async fn ask(
        &self,
        seg: &LookupSegment,
        commands: &[Command],
        tally: &mut Tally,
        trace: &Trace,
    ) -> Option<Vec<Result<Reply, StoreError>>> {
        let connection = seg.spec.connection.as_str();
        let store = self.stores.get(connection)?;
        if commands.is_empty() {
            return None;
        }
        bump(&self.stats.round_trips, 1);
        tally.store_calls = tally.store_calls.saturating_add(1);
        // a call over the bound is a store that did not answer: the segments follow their `onError`
        let reply = self
            .call
            .run(store.round_trip_traced(commands, trace))
            .await
            .unwrap_or_else(|| {
                tally.timed_out = true;
                Err(StoreError::Timeout)
            });
        seg.state.observe_lookup(connection, ended(&reply));
        // a failed call, or a reply that is an error for any command (semaphore `LookupError` with `Failed > 0`)
        if reply
            .as_ref()
            .map_or(true, |replies| replies.iter().any(Result::is_err))
        {
            tally.failed = true;
            seg.state.count_store_error();
        }
        // every failure is looked at: a timeout of any command is the timeout of the call, wherever it stands
        // (semaphore `LookupError`: the most severe class)
        let errors = reply
            .iter()
            .flatten()
            .filter_map(|reply| reply.as_ref().err())
            .chain(reply.as_ref().err());
        for error in errors {
            tally.note_class(error.class());
            // a lookup that waited its bound for the first dial ran over it, as a call does
            tally.timed_out |= error.class() == poll::Class::Timeout;
        }
        reply.ok()
    }

    async fn fetch(
        &self,
        Fetch {
            misses,
            mut permits,
            now,
            trace,
        }: Fetch<'_, '_>,
    ) -> Prefetched {
        let mut out = Prefetched::default();
        let misses = misses.as_slice();
        let (commands, slots) = self.plan(misses);
        let mut call = Tally::default();
        // the misses are of one connection: the state of any of their segments is its state
        let asked = misses
            .first()
            .and_then(|miss| self.lookups.get(&miss.segment));
        let replies = match asked {
            Some(seg) => self.ask(seg, &commands, &mut call, trace).await,
            None => None,
        };
        out.tally.add(call);
        let mut states = vec![SegmentState::Unknown; misses.len()];
        let mut cacheable = vec![false; misses.len()];
        let mut absent = vec![false; misses.len()];
        if let Some(replies) = &replies {
            let mut cursor = replies.iter();
            for slot in &slots {
                match slot {
                    Slot::Key { at } => {
                        if let Some(Ok(Reply::Exists(found))) = cursor.next() {
                            set(
                                &mut states,
                                &mut cacheable,
                                *at,
                                if *found {
                                    SegmentState::Member
                                } else {
                                    SegmentState::NotMember
                                },
                            );
                        }
                    }
                    Slot::Members { ats, exists } => {
                        let key_exists = if *exists {
                            match cursor.next() {
                                Some(Ok(Reply::Exists(found))) => Some(*found),
                                Some(Ok(Reply::Flags(_)) | Err(_)) | None => None,
                            }
                        } else {
                            Some(true)
                        };
                        let Some(Ok(Reply::Flags(flags))) = cursor.next() else {
                            continue;
                        };
                        for (at, flag) in ats.iter().zip(flags) {
                            if *flag {
                                set(&mut states, &mut cacheable, *at, SegmentState::Member);
                            } else if key_exists == Some(true) {
                                set(&mut states, &mut cacheable, *at, SegmentState::NotMember);
                            }
                            // a non-member of a missing set (missingKey unknown) or a failed EXISTS stays unknown
                            else if key_exists == Some(false)
                                && let Some(slot) = absent.get_mut(*at)
                            {
                                *slot = true;
                            }
                        }
                    }
                }
            }
        }
        let call_failed = !commands.is_empty()
            && replies
                .as_ref()
                .is_none_or(|replies| replies.iter().any(Result::is_err));
        Self::record_call(&mut permits, misses, &states, call_failed);
        for (at, miss) in misses.iter().enumerate() {
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            let state = states.get(at).copied().unwrap_or(SegmentState::Unknown);
            if cacheable.get(at).copied().unwrap_or(false) {
                let ttl = if state == SegmentState::Member {
                    seg.spec.ttl
                } else {
                    seg.spec.negative_ttl
                };
                // a new generation since the lookup began: the answer is for this evaluation only
                seg.cache.put_if(&miss.id, state, (now, ttl), || {
                    seg.epoch.load(Ordering::Acquire) == miss.epoch
                });
            }
            let missing = Self::note_absent(&miss.segment, seg, state, absent.get(at));
            // a missing set is a healthy answer only while its call succeeded (semaphore `deliver`)
            let failed = state == SegmentState::Unknown && (call_failed || !missing);
            // after the cache has it, so a lookup that finds no flight finds the answer
            if let Some(lead) = &miss.lead {
                lead.publish(Told {
                    state,
                    failed,
                    timed_out: failed && call.timed_out,
                    class: call.error_class.filter(|_| failed),
                });
            }
            out.answers.insert(
                &miss.segment,
                miss.raw,
                after_call(resolve(seg.spec.on_error, state), failed),
            );
        }
        out
    }

    /// The line when the store changes its answer for a segment: a warning when it is first found missing (with
    /// `missingKey` `unknown`, so its lookups stay unknown), an info line when it is found again (semaphore
    /// `noteAbsent`). One line for each change of a segment, however many flag sets hold it. It carries no id.
    /// Returns whether the set of this lookup was missing.
    fn note_absent(
        name: &str,
        seg: &LookupSegment,
        state: SegmentState,
        missing: Option<&bool>,
    ) -> bool {
        let missing = missing == Some(&true);
        // an answer that is unknown for another reason says nothing of the set
        let absent = match (state, missing) {
            (SegmentState::Unknown, true) => true,
            (SegmentState::Unknown, false) => return missing,
            (SegmentState::Member | SegmentState::NotMember, _) => false,
        };
        // the common case writes nothing: one load
        if seg.absent.load(Ordering::Relaxed) == absent
            || seg.absent.swap(absent, Ordering::Relaxed) == absent
        {
            return missing;
        }
        if absent {
            tracing::warn!(
                segment = name,
                "a segment does not exist in the store and says missingKey unknown: its lookups stay unknown and \
                 the failure policy (onError) of the segment applies"
            );
        } else {
            Self::tell_back(name);
        }
        missing
    }

    fn tell_back(name: &str) {
        tracing::info!(
            segment = name,
            "a segment that was missing exists in the store again"
        );
    }

    /// The set of `seg` was read: if it was told as missing, tell that it is back, since lookups that are answered from
    /// the held set never reach [`Self::note_absent`].
    fn note_present(name: &str, seg: &LookupSegment) {
        if seg.absent.load(Ordering::Relaxed) && seg.absent.swap(false, Ordering::Relaxed) {
            Self::tell_back(name);
        }
    }

    /// Lets an open breaker probe at once when the store has opened its lost connection again since the breaker last
    /// looked while open (semaphore `reviveBreaker`).
    fn revive(&self, seg: &LookupSegment) {
        let Some(breaker) = &seg.breaker else {
            return;
        };
        if breaker.state() != BreakerState::Open {
            return;
        }
        let Some(store) = self.stores.get(&seg.spec.connection) else {
            return;
        };
        let done = store.reconnects();
        if seg.recovered.swap(done, Ordering::Relaxed) != done {
            breaker.revive();
        }
    }

    /// Ask the breaker of each segment once for this call. The misses of a refused segment are answered here by its
    /// `onError` and are not sent.
    fn admit<'a, 'w>(
        &'a self,
        misses: Vec<Miss<'w>>,
        now: Duration,
        out: &mut Prefetched,
    ) -> (Vec<Miss<'w>>, Vec<Permit<'a>>) {
        let mut permits: Vec<Permit<'a>> = Vec::new();
        let mut admitted = Vec::with_capacity(misses.len());
        for miss in misses {
            let Some((name, seg)) = self.lookups.get_key_value(&miss.segment) else {
                continue;
            };
            if !permits.iter().any(|permit| permit.name == name) {
                let breaker = seg.breaker.as_ref();
                self.revive(seg);
                permits.push(Permit {
                    name,
                    breaker,
                    generation: breaker.and_then(|b| b.allow(now)),
                    clock: self.clock.as_ref(),
                });
            }
            let allowed = permits.iter().any(|permit| {
                permit.name == name && (permit.breaker.is_none() || permit.generation.is_some())
            });
            if allowed {
                admitted.push(miss);
                continue;
            }
            // not a miss that goes to the store (semaphore counts it as short circuited)
            out.tally.misses = out.tally.misses.saturating_sub(1);
            out.tally.failed = true;
            out.tally.note_class(poll::Class::Other);
            if let Some(lead) = &miss.lead {
                lead.publish(Told {
                    failed: true,
                    class: Some(poll::Class::Other),
                    ..Told::answered(SegmentState::Unknown)
                });
            }
            out.answers.insert(
                &miss.segment,
                miss.raw,
                after_call(resolve(seg.spec.on_error, SegmentState::Unknown), true),
            );
        }
        (admitted, permits)
    }

    /// Tell each breaker how the call went for its segment (semaphore `Resolver.settle`).
    fn record_call(
        permits: &mut [Permit<'_>],
        misses: &[Miss],
        states: &[SegmentState],
        call_failed: bool,
    ) {
        for permit in permits {
            let (mut total, mut unknown) = (0_usize, 0_usize);
            for (miss, state) in misses.iter().zip(states) {
                if miss.segment == permit.name {
                    total = total.saturating_add(1);
                    if *state == SegmentState::Unknown {
                        unknown = unknown.saturating_add(1);
                    }
                }
            }
            permit.record(if unknown == 0 {
                Outcome::Success
            } else if call_failed {
                Outcome::Failure
            } else if unknown == total {
                Outcome::Neutral
            } else {
                Outcome::Success
            });
        }
    }

    /// The commands of a call: a set segment is one `SMISMEMBER` per 1000 ids (and an `EXISTS` of its key first when a
    /// missing set means unknown); a keys segment is one `EXISTS` per id.
    fn plan(&self, misses: &[Miss]) -> (Vec<Command>, Vec<Slot>) {
        let mut commands = Vec::new();
        let mut slots = Vec::new();
        let mut by_set: Vec<(&str, Vec<usize>)> = Vec::new();
        for (at, miss) in misses.iter().enumerate() {
            let Some(seg) = self.lookups.get(&miss.segment) else {
                continue;
            };
            if seg.spec.layout == Layout::Keys {
                if !miss.id.is_empty() {
                    commands.push(Command::Exists {
                        key: format!("{}{}", seg.spec.key, miss.id),
                    });
                    slots.push(Slot::Key { at });
                }
                continue;
            }
            match by_set.iter_mut().find(|(name, _)| *name == miss.segment) {
                Some((_, list)) => list.push(at),
                None => by_set.push((miss.segment.as_str(), vec![at])),
            }
        }
        for (name, list) in by_set {
            let Some(seg) = self.lookups.get(name) else {
                continue;
            };
            for chunk in list.chunks(MAX_IDS_PER_COMMAND) {
                let exists = seg.spec.missing == MissingKey::Unknown;
                if exists {
                    commands.push(Command::Exists {
                        key: seg.spec.key.clone(),
                    });
                }
                let ids = chunk
                    .iter()
                    .filter_map(|at| misses.get(*at))
                    .map(|miss| miss.id.clone())
                    .collect();
                commands.push(Command::Members {
                    key: seg.spec.key.clone(),
                    ids,
                });
                slots.push(Slot::Members {
                    ats: chunk.to_vec(),
                    exists,
                });
            }
        }
        for command in &commands {
            match command {
                Command::Members { .. } => bump(&self.stats.members_commands, 1),
                Command::Exists { .. } => bump(&self.stats.exists_commands, 1),
            }
        }
        (commands, slots)
    }
}

fn set(states: &mut [SegmentState], cacheable: &mut [bool], at: usize, state: SegmentState) {
    if let Some(slot) = states.get_mut(at) {
        *slot = state;
    }
    if let Some(slot) = cacheable.get_mut(at) {
        *slot = true;
    }
}

/// How a round trip of lookups ended: its own failure, or the first failed command.
fn ended(reply: &Result<Vec<Result<Reply, StoreError>>, StoreError>) -> Result<(), StoreError> {
    let replies = reply.as_ref().map_err(Clone::clone)?;
    replies
        .iter()
        .find_map(|reply| reply.as_ref().err().cloned())
        .map_or(Ok(()), Err)
}
