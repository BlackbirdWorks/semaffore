//! Segment membership: static sets, dynamic `snapshot` and dynamic `lookup` segments (port of semaphore's
//! `modules/core/segment`, `resolver` and `valkeysegment`).
//!
//! One evaluation is one store round trip: [`Segments::prefetch_traced`] takes every `(segment, id)` pair that the rules of a
//! flag need, answers what it can from memory (static sets, snapshots, cache hits), sends all the misses of all
//! segments of one connection in ONE call, and returns a [`Prefetched`] that the rules engine reads synchronously.

mod set;

use crate::evaluation::SegmentTally;
use crate::store::{InitError, Members, MetaFault, ProbePlan, Reply, SdkMeta, Store, StoreError};
use semaffore_config::Framed;
mod build;
mod call;
mod flight;
mod gate;
mod info;
mod inline;
use crate::inprocess::{Definition, HeldMembers};
mod lru;
mod meta;
mod request;
mod settings;
mod snapshots;

use crate::{Waiter, report::ContentDigest};
use arc_swap::ArcSwap;
use flight::Flights;
use lru::Answered;
use parking_lot::Mutex;
use semaffore_config::Layout;
use semaffore_config::MissingKey;
use semaffore_config::SegmentDefinition;
use semaffore_config::SegmentOnError;
use semaffore_rules::SegmentAnswer;
use semaffore_rules::SegmentState;
use semaffore_rules::SegmentTerm;
use semaffore_rules::fold;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::RandomState;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

pub use build::{CallBound, DEFAULT_CALL_TIMEOUT, SegmentSetup, SystemTicker};
pub use info::{
    Bindings, ConnectionCounts, HeldSets, LookupEntries, SegmentStates, SnapshotState,
    VersionSource, connection_counts,
};
pub use meta::{
    ConnState, ConnStates, Due, LookupOutcome, LookupTimer, PassShare, Plan, StoreCalls,
};
pub(crate) use request::OneLookup;
pub use semaffore_breaker::{Breaker, BreakerState, BreakerTuning, CallOutcome};
use semaffore_breaker::{Refusal, Turn};

/// The class of the failure of the refresh of one snapshot segment (semaphore `snapshot.Class`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadClass {
    /// The store answered about this one set: its key holds a value of another type (semaphore `ClassSet`).
    Set,
    /// The version could not be read.
    Version,
    /// The members could not be read.
    Read,
}

/// One failure a pass has to tell, written when the whole pass is over (semaphore `reportErrors`): its level follows
/// the state of the whole connection then.
#[derive(Debug)]
pub(crate) enum PassLine {
    /// The check of the store of this [`Store::kind`] failed.
    Check(&'static str, InitError),
    /// The version keys of lookup segments could not be read.
    Versions {
        /// How many reads failed.
        failed: usize,
        /// The text of the failure.
        error: String,
    },
    /// The metadata of the segment writer could not be read.
    Metadata(String),
    /// One snapshot segment could not be refreshed.
    Snapshot {
        /// The name of the segment.
        segment: String,
        /// The class of the failure.
        class: ReadClass,
    },
}

/// The key prefix of a segment that names no key.
const DEFAULT_KEY_PREFIX: &str = "semaphore:segment:";
/// Most ids in one `SMISMEMBER`; more ids of a segment are several commands in the same round trip.
const MAX_IDS_PER_COMMAND: usize = 1000;
/// How often a version is read when the definition names no interval (semaphore `DefaultVersionInterval`).
pub const DEFAULT_VERSION_INTERVAL: Duration = Duration::from_secs(5);
/// Default longest id that is looked up.
const DEFAULT_MAX_ID_BYTES: usize = 512;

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
/// An empty prefix is `semaphore:segment:`. The name is the hash tag, so the metadata of a segment with the default key lands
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

/// [`normalize_id`] without allocating when `id` is already normalized.
pub(crate) fn normalize_id_cow(
    norm: Normalize,
    id: &str,
    max: usize,
) -> Result<Cow<'_, str>, TooLong> {
    match norm {
        // checked first: an id over the limit comes from the request and is not copied
        Normalize::None if max > 0 && id.len() > max => Err(TooLong),
        Normalize::None => Ok(Cow::Borrowed(id)),
        Normalize::TrimLower => normalize_trim_lower(id, max),
    }
}

fn normalize_trim_lower(id: &str, max: usize) -> Result<Cow<'_, str>, TooLong> {
    let over = |len: usize| max > 0 && len > max;
    let trimmed = id.trim();
    if trimmed
        .bytes()
        .all(|byte| byte.is_ascii() && !byte.is_ascii_uppercase())
    {
        return if over(trimmed.len()) {
            Err(TooLong)
        } else {
            Ok(Cow::Borrowed(trimmed))
        };
    }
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
        Ok(Cow::Owned(fold::lower(trimmed)))
    }
}

/// The id as it is cached and looked up (semaphore `resolver.KeyWithin`): `trim-lower` trims the Unicode white space
/// and lower-cases rune by rune, see [`fold`].
///
/// # Errors
/// [`TooLong`] when the normalised id is over `max` bytes (`max` 0 means no limit).
pub fn normalize_id(norm: Normalize, id: &str, max: usize) -> Result<String, TooLong> {
    normalize_id_cow(norm, id, max).map(Cow::into_owned)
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
    /// Hold the whole set in memory when it fits in `max_entries` (semaphore default on; the set layout only).
    pub hold: bool,
    /// The metadata key of the segment, always set by the build (semaphore `metaKeyOf`): the format and the writer's
    /// settings are read from it. Its version drops the cached answers only when the definition declares no version.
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

/// The breaker a lookup segment starts with, and what a reload compares to keep it.
struct Guard {
    breaker: Option<BreakerTuning>,
    definition: Option<SegmentDefinition>,
}

struct LookupSegment {
    spec: LookupSpec,
    /// The definition declares a version, so the one of the metadata is not followed.
    declares_version: bool,
    /// What was read and answered for it. Shared as the breaker is, see `Segments::keep_state`.
    kept: Arc<Kept>,
    /// The calls in flight. Shared only when the breaker is shared too, or a waiter could be told of a refusal by a
    /// breaker that is not its own.
    flights: Arc<Flights>,
    /// `None` with `breaker.enabled: false`. Shared with the segment of an earlier content of the same file that it
    /// was kept from, see `Segments::keep_state`.
    breaker: Option<Arc<Breaker>>,
    /// What a reload compares to keep the state; `None` for a segment that no definition wrote.
    definition: Option<SegmentDefinition>,
    /// The state of its connection, resolved when the segment is built: the request path takes no lock for it.
    state: Arc<ConnState>,
    /// A flag set took it since it was last forgotten ([`Segments::release_unheld`]).
    taken: AtomicBool,
    /// Its `kept` is the one of an earlier content of the file, to be released even when no flag set takes this one.
    inherited: AtomicBool,
}

impl std::ops::Deref for LookupSegment {
    type Target = Kept;

    fn deref(&self) -> &Kept {
        &self.kept
    }
}

/// What a lookup segment holds of its store (semaphore `segState`), one for every content of a segments file that
/// defines it the same way.
struct Kept {
    /// The metadata is in a format that is not read: nothing is asked of the store and the answer is unknown.
    unsupported: AtomicBool,
    cache: Answered,
    held: ArcSwap<Option<HeldSet>>,
    /// Also keeps a version change and the holder's apply apart; the request path never takes it.
    hold_due: Mutex<Option<Duration>>,
    /// The version token that was last applied from the metadata; `None` while the segment is not followed.
    followed: Mutex<Option<String>>,
    /// The generation of the cached answers: a change of version and an install of a held set each start a new one
    /// (semaphore `segState.epoch`), as does forgetting the segment. It is
    /// bumped before `cache` is cleared and held with each answer of `cache`, so an answer that was asked in an older
    /// generation is told to its evaluation and never served from the cache (the newest change wins).
    epoch: AtomicU64,
    /// The store's last answer was that it has no such set, and `missingKey` is `unknown`: told once for each change.
    absent: AtomicBool,
    oversize: OversizeLog,
    /// The segments that share this, once a reload made it shared; empty while one segment has it.
    sharers: Mutex<Vec<Weak<LookupSegment>>>,
}

impl Kept {
    /// Does a flag set hold a segment that shares this? A segment that only its binding holds counts no more.
    fn in_use(&self) -> bool {
        self.sharers.lock().iter().any(|s| s.strong_count() > 1)
    }
}

/// A lookup segment whose lookups were refused, for the span of the lookups.
#[derive(Debug)]
struct Refused {
    segment: String,
    connection: String,
    why: Why,
}

/// Why the store was not asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Why {
    /// The breaker of the segment, as it was at the refusal.
    Open(Refusal),
    /// The connection had this many calls out, its cap.
    Capped(usize),
}

/// The leave of a breaker for one call. A call that is dropped before its end records nothing about the store, and a
/// probe is free again.
struct Permit {
    name: String,
    segment: Arc<LookupSegment>,
    /// `None`: refused, or the segment has no breaker.
    generation: Option<u64>,
    /// Why, when the breaker refused.
    refusal: Option<Refusal>,
    clock: Arc<dyn Ticker>,
}

impl Permit {
    fn record(&mut self, outcome: CallOutcome) {
        let breaker = self.segment.breaker.as_ref();
        if let (Some(breaker), Some(generation)) = (breaker, self.generation.take()) {
            let (entered, turn) = breaker.record_turn(generation, outcome, self.clock.elapsed());
            if let Some(entered) = entered {
                self.segment.state.count_transition(entered);
            }
            if let Some(turn) = turn {
                self.tell(turn);
            }
        }
    }

    /// The line of an opening or a closing, once for each: only the call that made the change gets it.
    fn tell(&self, turn: Turn) {
        let (segment, connection) = (&self.name, &self.segment.spec.connection);
        match turn {
            Turn::Opened {
                timed_out,
                failures,
                cooldown,
            } => tracing::warn!(
                segment = segment.as_str(),
                connection = connection.as_str(),
                cause = if timed_out { "timeout" } else { "store" },
                consecutive_failures = failures,
                cooldown = ?cooldown,
                "the circuit breaker of a segment opened: its lookups are not sent to the store and follow the \
                 onError of the segment"
            ),
            Turn::Closed { open_for } => tracing::info!(
                segment = segment.as_str(),
                connection = connection.as_str(),
                open_for = ?open_for,
                "the circuit breaker of a segment closed: the store answers its lookups again"
            ),
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.record(CallOutcome::Neutral);
    }
}

/// The whole set of a lookup segment, read at `read_at` (clock offset): it answers while younger than the ttl.
struct HeldSet {
    members: Arc<Members>,
    read_at: Duration,
}

impl LookupSegment {
    /// May the segment hold its set whole? The set layout, a cache, and the setting.
    /// The generation to read the held set in; `None` when it is not due, or its format is not read.
    fn due_epoch(&self, now: Duration) -> Option<u64> {
        let due = self.hold_due.lock();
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
    /// The metadata key of the segment, always set by the build (semaphore `metaKeyOf`): the format and the writer's
    /// settings are read from it. Its version tells a change only when the definition declares none (rule
    /// [`SnapshotVersion::Always`]).
    pub meta_key: Option<String>,
    /// How often the declared version key ([`SnapshotVersion::Key`]) is read (`version.interval`).
    pub interval: Duration,
}

struct SnapshotSegment {
    spec: SnapshotSpec,
    /// What was read of the set. A reload that keeps the definition shares it, so it is read once for the flag sets
    /// that keep the earlier content and those that follow the new one (semaphore: they share one `snapshot.Holder`).
    set: Arc<SnapshotSet>,
    /// The file whose definition this is (`checked_by_object`).
    file: Option<FileId>,
    /// As [`LookupSegment::taken`].
    taken: AtomicBool,
    /// What a reload compares to keep the set; `None` for a segment that no definition wrote.
    definition: Option<SegmentDefinition>,
    /// Its set was kept from an earlier content and no flag set took it yet: the first one that does keeps it.
    carried: AtomicBool,
    /// As [`LookupSegment::inherited`].
    inherited: AtomicBool,
    /// As [`LookupSegment::state`].
    state: Arc<ConnState>,
    /// Its claim on what was said of its metadata key ([`SnapshotSegment::said`]), given up when no flag set holds
    /// it.
    said: Mutex<Option<Arc<meta::SaidCell>>>,
}

impl std::ops::Deref for SnapshotSegment {
    type Target = SnapshotSet;

    fn deref(&self) -> &SnapshotSet {
        &self.set
    }
}

#[derive(Default)]
struct SnapshotSet {
    /// As [`LookupSegment::unsupported`]: the set is not pulled.
    unsupported: AtomicBool,
    members: ArcSwap<HeldMembers>,
    /// The sets that were published and may still be alive, for [`crate::Bindings::snapshot_sets`].
    generations: Mutex<Vec<Weak<HeldMembers>>>,
    seen_version: Mutex<Option<String>>,
    /// Counts the changes of `unsupported`, under the lock of `seen_version`: a pull that one overtook publishes nothing.
    format_changes: AtomicU64,
    /// Counts the calls of [`SnapshotSet::clear`], under the lock of `seen_version`: as `format_changes`, for a set
    /// that was forgotten while it was read or compared.
    clears: AtomicU64,
    loaded: AtomicBool,
    /// The last refresh failed (`snap.failing`): the set answers STALE.
    failing: AtomicBool,
    /// The last failure was about this set alone (semaphore `ClassSet`): it says nothing of the store.
    broken: AtomicBool,
    /// No refresh worked for three intervals (`Holder.overdue`): the set answers STALE.
    overdue: AtomicBool,
    /// The last answer of the store was that it has no such set.
    missing: AtomicBool,
    /// The first load in flight: those that find the set not loaded share its result.
    first: Mutex<Arc<tokio::sync::OnceCell<Result<snapshots::PullEnd, StoreError>>>>,
    oversize: OversizeLog,
    /// As [`Kept::sharers`].
    sharers: Mutex<Vec<Weak<SnapshotSegment>>>,
}

impl SnapshotSet {
    /// Drop all that was read.
    fn clear(&self) {
        let mut seen = self.seen_version.lock();
        self.members.store(Arc::new(None));
        *seen = None;
        self.clears.fetch_add(1, Ordering::AcqRel);
        for flag in [
            &self.loaded,
            &self.failing,
            &self.broken,
            &self.overdue,
            &self.missing,
        ] {
            flag.store(false, Ordering::Release);
        }
        drop(seen);
        // the load in flight publishes nothing: who takes the set from now on starts a read of its own
        *self.first.lock() = Arc::default();
    }

    /// As [`Kept::in_use`].
    fn in_use(&self) -> bool {
        self.sharers.lock().iter().any(|s| s.strong_count() > 1)
    }
}

impl SnapshotSegment {
    /// What was said of `key`, which this segment follows from now on.
    fn said(&self, key: &str) -> Arc<meta::SaidCell> {
        Arc::clone(
            self.said
                .lock()
                .get_or_insert_with(|| self.state.said_of(key)),
        )
    }
}

/// The members of a segment written in a segments file, with their digest, made when they are read.
struct StaticMembers {
    members: Members,
    digest: [u8; 32],
}

impl StaticMembers {
    fn new(members: Members) -> Self {
        let members = members.fitted();
        // the order of the ids in the set differs from one set to another, and from process to process
        let mut sorted: Vec<&str> = members.iter().collect();
        sorted.sort_unstable();
        let mut framed = Framed::new("semaffore static segment");
        framed.count(sorted.len());
        for id in sorted {
            framed.text(id);
        }
        let digest = framed.finish();
        Self { members, digest }
    }
}

impl std::ops::Deref for StaticMembers {
    type Target = Members;

    fn deref(&self) -> &Self::Target {
        &self.members
    }
}

/// Every segment of the relay.
//
// Lock order: a lock is taken only while the locks to its left are held, never one to its right.
//   `ConnState::gate` (async) and `ConnStates::units`, `ConnStates::holders` are outermost.
//   `units` > `conns`, `sharers`, `watch` (a reload keeps a set's last failure while `units` is held).
//   `holders` > every lock below.
//   `meta` > `SnapshotSegment::said` > `ConnState::said`; `meta` > `SaidCell`; `meta` > `seen_version`;
//   `meta` > `hold_due`.
//   `seen_version` > `generations`.  `hold_due` > the cache (`moka` locks inside).  `probes` > `Probe`.
// Every other lock is held alone. A guard made inside an expression lives to the end of the statement or of the
// lazy operand around it: read it into a local before the next lock.
pub struct Segments {
    /// What the segments files say of each segment, by name.
    definitions: NameMap<Definition>,
    statics: NameMap<Arc<StaticMembers>>,
    // dynamic definitions whose connection serves no segments, with the connection
    rejected: BTreeMap<String, String>,
    lookups: NameMap<Arc<LookupSegment>>,
    snapshots: NameMap<Arc<SnapshotSegment>>,
    /// The bindings of the segments files these segments are made of, shared with every flag set that lists the same
    /// file (semaphore keeps one state for each segments object): the background work is theirs, and the maps above
    /// hold their segments. Empty for segments that no file made, and in a binding itself.
    units: Vec<Arc<Self>>,
    /// In a binding, the members written in its file that a flag set holds, so that all flag sets hold one copy; a
    /// binding builds none itself, or a definition that no flag set keeps would be in memory.
    shared_statics: Mutex<HashMap<String, Weak<StaticMembers>>>,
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
    /// Ends a read of a whole set at its bound.
    waiter: Arc<dyn Waiter>,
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

impl ReadClass {
    pub(crate) const fn word(self) -> &'static str {
        match self {
            Self::Set => "set",
            Self::Version => "version",
            Self::Read => "read",
        }
    }
}

/// One event, as detail or as a warning.
macro_rules! line {
    ($detail:expr, $($rest:tt)*) => {
        if $detail {
            tracing::debug!($($rest)*);
        } else {
            tracing::warn!($($rest)*);
        }
    };
}

/// The line of a failed check of the segment store of `connection`.
fn write_check(connection: &str, down: bool, store: &str, error: &InitError) {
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

impl PassLine {
    /// Write the line of `connection`: a warning, or detail while the connection is down (its state line tells that),
    /// except for a set that the store answered about, which is always a warning.
    fn write(&self, connection: &str, down: bool) {
        match self {
            Self::Check(store, error) => write_check(connection, down, store, error),
            Self::Versions { failed, error } => {
                line!(down, connection = %connection, failed, error = %error, "the version keys of lookup segments could not be read, they keep their version: the cached answers live until their ttl");
            }
            Self::Metadata(error) => {
                line!(down, connection = %connection, error = %error, "the metadata of the segment writer could not be read, the segments keep their version: the cached answers live until their ttl");
            }
            Self::Snapshot { segment, class } => {
                line!(down && *class != ReadClass::Set, connection = %connection, segment = %segment, class = class.word(), "a segment could not be refreshed, it keeps the last good set");
            }
        }
    }
}

impl Segments {
    /// The definition that stands for each name: the first one, whatever the two are. `definitions` are in the order of
    /// the `segments` list, key order within a prefix and document order within a file.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Segments;
    ///
    /// assert!(Segments::effective([]).is_empty());
    /// ```
    pub fn effective<'a>(
        definitions: impl IntoIterator<Item = &'a SegmentDefinition, IntoIter: DoubleEndedIterator>,
    ) -> BTreeMap<&'a str, &'a SegmentDefinition> {
        // a later entry of a map replaces an earlier one, so the first is put last
        definitions
            .into_iter()
            .rev()
            .map(|d| (d.name.as_str(), d))
            .collect()
    }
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
    /// use semaffore_core::FileId;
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
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::FileId;
    ///
    /// let object = || ("audiences".to_owned(), "beta.yaml".to_owned());
    /// assert_eq!(FileId::digested(object(), None), FileId::digested(object(), None));
    /// ```
    #[must_use]
    pub fn digested(object: (String, String), digest: Option<ContentDigest>) -> Self {
        Self(Arc::new((object, digest)))
    }

    fn label(&self) -> String {
        let (connection, key) = &self.0.0;
        format!("{connection}/{key}")
    }

    /// The same connection and key, whatever the content.
    fn same_object(&self, other: &Self) -> bool {
        self.0.0 == other.0.0
    }

    fn has_digest(&self) -> bool {
        self.0.1.is_some()
    }
}

/// The lines a pass has to tell, kept until it is over and then written at once.
///
/// ```
/// use semaffore_core::PassLines;
///
/// // nothing was read, so there is nothing to write
/// let lines = PassLines::default();
/// assert!(lines.is_empty());
/// lines.write("audiences", false);
/// ```
#[derive(Debug, Default)]
pub struct PassLines(Vec<PassLine>);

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
    pub const fn is_empty(&self) -> bool {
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
    /// Segments whose last read failed, with that failure: `seen` is the last good read.
    failed: HashMap<String, StoreError>,
    bad: HashMap<String, MetaFault>,
    /// The formats told as not read, to tell each change once.
    unsupported: HashMap<String, (Option<u64>, bool)>,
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
    tally: SegmentTally,
    /// The segments whose lookups an open breaker or the cap refused; kept only when the lookups are traced.
    refused: Vec<Refused>,
}

/// The answers of one prefetch. Empty or one pair inline without a `Vec`; a list while they are few; above
/// [`SMALL_BATCH`] by id, then by segment name, so a lookup borrows both and an id, which comes from the request, is
/// held once however many segments are asked about it.
#[derive(Debug, Default)]
enum Answers {
    #[default]
    Empty,
    One {
        id: Box<str>,
        segment: Arc<str>,
        answer: SegmentAnswer,
    },
    Few(Vec<(Box<str>, Arc<str>, SegmentAnswer)>),
    /// Common bulk case where every segment rule asks the same single id: avoids outer `SipHash` per flag.
    OneId {
        id: Box<str>,
        segments: NameMap<SegmentAnswer>,
    },
    Many {
        /// Keyed by the id, which the request names: the randomly seeded `SipHash` of the standard library.
        ids: HashMap<String, NameMap<SegmentAnswer>>,
        /// The pairs the request asks: the room made for the names of its first id.
        expected: usize,
    },
}

/// A map keyed by names that the configuration holds (segments, flags, attribute paths), never by what a request sends:
/// a faster hasher than `SipHash`, randomly seeded.
type NameMap<V> = HashMap<Arc<str>, V, foldhash::fast::RandomState>;

impl Segments {
    /// Define a snapshot segment; it answers by `on_error` until [`Segments::refresh`] has loaded it.
    pub fn add_snapshot(&mut self, name: &str, spec: SnapshotSpec) {
        let state = self.states.of(&spec.connection);
        self.snapshots.insert(
            Arc::from(name),
            Arc::new(SnapshotSegment {
                state,
                said: Mutex::default(),
                file: None,
                definition: None,
                carried: AtomicBool::new(false),
                inherited: AtomicBool::new(false),
                taken: AtomicBool::new(false),
                spec,
                set: Arc::default(),
            }),
        );
    }

    /// The later definitions of a name that the files of these segments hold and that are not loaded.
    #[must_use]
    pub fn conflicts(&self) -> &[SegmentConflict] {
        &self.conflicts
    }

    /// Is the segment defined (static, snapshot or lookup)?
    #[must_use]
    pub fn defines(&self, name: &str) -> bool {
        (!self.statics.is_empty() && self.statics.contains_key(name))
            || (!self.rejected.is_empty() && self.rejected.contains_key(name))
            || (!self.lookups.is_empty() && self.lookups.contains_key(name))
            || (!self.snapshots.is_empty() && self.snapshots.contains_key(name))
    }

    /// Which lookup segments `terms` ask: the same number for one segment that several segments objects share.
    /// Whether the members of the segment live in a store: a lookup or snapshot segment, one whose connection serves
    /// none included (semaphore `Definition.Dynamic`). They change without a new flag.
    pub(crate) fn is_dynamic(&self, name: &str) -> bool {
        self.lookups.contains_key(name)
            || self.snapshots.contains_key(name)
            || self.rejected.contains_key(name)
    }

    pub(crate) fn lookup_ids<'t>(
        &self,
        terms: impl IntoIterator<Item = &'t SegmentTerm>,
    ) -> HashSet<usize> {
        terms
            .into_iter()
            .filter_map(|term| self.lookups.get(term.name.as_str()))
            .map(|segment| Arc::as_ptr(segment).addr())
            .collect()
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
