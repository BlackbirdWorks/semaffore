//! Segment membership: static sets, dynamic `snapshot` and dynamic `lookup` segments (port of semaphore's
//! `modules/core/segment`, `resolver` and `valkeysegment`).
//!
//! One evaluation is one store round trip: [`Segments::prefetch`] takes every `(segment, id)` pair that the rules of a
//! flag need, answers what it can from memory (static sets, snapshots, cache hits), sends all the misses of all
//! segments of one connection in ONE call, and returns a [`Prefetched`] that the rules engine reads synchronously.

mod build;
mod lru;
mod store;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use arc_swap::ArcSwap;
use semaffore_config::{Layout, MissingKey, SegmentOnError as OnError};
use semaffore_rules::{EvalContext, SegmentLookup, SegmentState, SegmentTerm};
use serde_json::Value;

pub use build::{SegmentSetup, SystemTicker};
pub use lru::Lru;
pub use store::{Command, MetaRead, Reply, SdkMeta, Store, StoreError};

/// The key prefix of a segment that names no key.
pub const DEFAULT_KEY_PREFIX: &str = "semaphore:segment:";
/// Most ids in one `SMISMEMBER`; more ids of a segment are several commands in the same round trip.
pub const MAX_IDS_PER_COMMAND: usize = 1000;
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

/// The id as it is cached and looked up. `None` is an id that has no key (invalid UTF-8 is impossible in a Rust
/// string, so only an empty id after trimming); `Err` is a key longer than `max` bytes.
///
/// # Errors
/// [`TooLong`] when the normalised id is over `max` bytes (`max` 0 means no limit).
pub fn normalize_id(norm: Normalize, id: &str, max: usize) -> Result<String, TooLong> {
    let out = match norm {
        Normalize::None => id.to_owned(),
        Normalize::TrimLower => id.trim().to_lowercase(),
    };
    if max > 0 && out.len() > max {
        return Err(TooLong);
    }
    Ok(out)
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
    pub on_error: OnError,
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
    /// The metadata key whose version drops the cached answers when it changes; `None` for a segment that declares a
    /// version or has no cache.
    pub meta_key: Option<String>,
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
}

/// A copy of the counters.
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
        }
    }
}

fn bump(counter: &AtomicU64, by: usize) {
    counter.fetch_add(u64::try_from(by).unwrap_or(u64::MAX), Ordering::Relaxed);
}

struct LookupSegment {
    spec: LookupSpec,
    cache: Mutex<Lru>,
    held: ArcSwap<Option<HeldSet>>,
    hold_due: Mutex<Option<Duration>>,
    /// The version token that was last applied from the metadata; `None` while the segment is not followed.
    followed: Mutex<Option<String>>,
    /// The generation of the cached answers: a change of version starts a new one (semaphore `segState.epoch`). It is
    /// bumped and written under the lock of `cache`, so an answer that was asked in an older generation is told to its
    /// evaluation and never cached (the newest change wins).
    epoch: AtomicU64,
}

/// The whole set of a lookup segment, read at `read_at` (clock offset): it answers while younger than the ttl.
struct HeldSet {
    members: HashSet<String>,
    read_at: Duration,
}

impl LookupSegment {
    /// May the segment hold its set whole? The set layout, a cache, and the setting.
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
    pub on_error: OnError,
    /// Id normalisation.
    pub normalize: Normalize,
    /// Version rule.
    pub version: SnapshotVersion,
    /// The metadata key that tells a change when the definition declares no version (rule [`SnapshotVersion::Always`]);
    /// `None` when the definition declares one.
    pub meta_key: Option<String>,
}

struct SnapshotSegment {
    spec: SnapshotSpec,
    members: ArcSwap<Option<HashSet<String>>>,
    seen_version: Mutex<Option<String>>,
    loaded: Mutex<bool>,
}

/// Every segment of the relay.
pub struct Segments {
    statics: HashMap<String, HashSet<String>>,
    lookups: HashMap<String, LookupSegment>,
    snapshots: HashMap<String, SnapshotSegment>,
    stores: HashMap<String, Arc<dyn Store>>,
    clock: Arc<dyn Ticker>,
    stats: Stats,
    max_id: usize,
    meta: Mutex<MetaTable>,
}

/// What was read of the metadata of the segment writer, per segment.
#[derive(Default)]
struct MetaTable {
    seen: HashMap<String, SdkMeta>,
    /// Segments whose read of the last pass failed: `seen` is the last good read.
    failed: HashSet<String>,
    bad: HashSet<String>,
    /// Connections whose store denies the read (the state is one per connection, as semaphore keeps it per provider):
    /// when the next try is due and the wait after a failed one.
    off: HashMap<String, (Duration, Duration)>,
}

/// What one read of the metadata of one connection found.
#[derive(Default)]
struct MetaPass {
    seen: HashMap<String, SdkMeta>,
    failed: HashSet<String>,
    bad: HashSet<String>,
    denied: bool,
    /// At least one key was answered (a set hash, no hash, or a key of another kind), so the store did read it.
    answered: bool,
}

/// First wait before the read of the metadata is tried again after a denial, and the longest wait (as semaphore
/// `recheck`).
const META_RECHECK_FIRST: Duration = Duration::from_mins(1);
const META_RECHECK_MAX: Duration = Duration::from_mins(15);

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
    answers: HashMap<(String, String), Answer>,
}

/// One answer: the state, and whether it comes from a store that could not answer (semaphore `StatusStoreError`).
#[derive(Debug, Clone, Copy)]
struct Answer {
    state: SegmentState,
    failed: bool,
}

impl Answer {
    const fn healthy(state: SegmentState) -> Self {
        Self {
            state,
            failed: false,
        }
    }
}

impl SegmentLookup for Prefetched {
    /// An attribute that is no identifier, and a pair that was not asked (a segment nobody defines), is not a member.
    fn state(&self, segment: &str, subject: Option<&Value>) -> SegmentState {
        let Some(id) = subject.and_then(segment_id) else {
            return SegmentState::NotMember;
        };
        self.answers
            .get(&(segment.to_owned(), id))
            .map_or(SegmentState::NotMember, |answer| answer.state)
    }

    fn asked(&self, segment: &str, subject: Option<&Value>) -> bool {
        subject
            .and_then(segment_id)
            .is_some_and(|id| self.answers.contains_key(&(segment.to_owned(), id)))
    }

    fn failed(&self, segment: &str, subject: Option<&Value>) -> bool {
        subject
            .and_then(segment_id)
            .and_then(|id| self.answers.get(&(segment.to_owned(), id)))
            .is_some_and(|answer| answer.failed)
    }
}

/// The identifier a segment lookup uses for the value of an attribute (semaphore `flagdef.SegmentID`): a non empty
/// string, an integer, a float that holds a whole number. Anything else is no identifier.
#[must_use]
pub fn segment_id(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => {
            if let Some(int) = number.as_i64() {
                Some(int.to_string())
            } else if let Some(int) = number.as_u64() {
                Some(int.to_string())
            } else {
                let float = number.as_f64()?;
                (float.is_finite() && float.fract() == 0.0).then(|| format!("{float:.0}"))
            }
        }
        _ => None,
    }
}

fn resolve(on_error: OnError, state: SegmentState) -> SegmentState {
    if state != SegmentState::Unknown {
        return state;
    }
    match on_error {
        OnError::NotMember => SegmentState::NotMember,
        OnError::Member => SegmentState::Member,
        OnError::Unknown => SegmentState::Unknown,
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A miss that goes to the store.
struct Miss {
    segment: String,
    raw: String,
    id: String,
    /// The generation of the segment when the miss was found.
    epoch: u64,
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
            statics: HashMap::new(),
            lookups: HashMap::new(),
            snapshots: HashMap::new(),
            stores: HashMap::new(),
            clock,
            stats: Stats::default(),
            meta: Mutex::new(MetaTable::default()),
            max_id: if max_id == 0 {
                DEFAULT_MAX_ID_BYTES
            } else {
                max_id
            },
        }
    }

    /// Define a static segment.
    pub fn add_static(&mut self, name: &str, members: impl IntoIterator<Item = String>) {
        self.statics
            .insert(name.to_owned(), members.into_iter().collect());
    }

    /// Give a connection its store.
    pub fn add_store(&mut self, connection: &str, store: Arc<dyn Store>) {
        self.stores.insert(connection.to_owned(), store);
    }

    /// Define a lookup segment.
    pub fn add_lookup(&mut self, name: &str, spec: LookupSpec) {
        let cache = Mutex::new(Lru::new(spec.max_entries));
        self.lookups.insert(
            name.to_owned(),
            LookupSegment {
                spec,
                cache,
                held: ArcSwap::from_pointee(None),
                hold_due: Mutex::new(None),
                followed: Mutex::new(None),
                epoch: AtomicU64::new(0),
            },
        );
    }

    /// Define a snapshot segment; it answers by `on_error` until [`Segments::refresh`] has loaded it.
    pub fn add_snapshot(&mut self, name: &str, spec: SnapshotSpec) {
        self.snapshots.insert(
            name.to_owned(),
            SnapshotSegment {
                spec,
                members: ArcSwap::from_pointee(None),
                seen_version: Mutex::new(None),
                loaded: Mutex::new(false),
            },
        );
    }

    /// The counters.
    #[must_use]
    pub fn stats(&self) -> StatsView {
        self.stats.view()
    }

    /// Does it define no segment at all?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.statics.is_empty() && self.lookups.is_empty() && self.snapshots.is_empty()
    }

    /// Is the segment defined (static, snapshot or lookup)?
    #[must_use]
    pub fn defines(&self, name: &str) -> bool {
        self.statics.contains_key(name)
            || self.lookups.contains_key(name)
            || self.snapshots.contains_key(name)
    }

    /// Answer the memberships a flag's rules can need for one evaluation: the attribute of each term is the id, the
    /// terms of segments that nobody defines are left out (they match nobody). Call it once for a flag, or once for
    /// all the flags of a bulk request.
    pub async fn prefetch_terms<'a>(
        &self,
        terms: impl IntoIterator<Item = &'a SegmentTerm>,
        ctx: &EvalContext<'_>,
    ) -> Prefetched {
        let mut pairs: Vec<(&str, String)> = Vec::new();
        for term in terms {
            if !self.defines(&term.name) {
                continue;
            }
            let Some(id) = path_value(ctx, &term.path).as_ref().and_then(segment_id) else {
                continue;
            };
            if !pairs.iter().any(|(n, i)| *n == term.name && *i == id) {
                pairs.push((term.name.as_str(), id));
            }
        }
        let wanted: Vec<(&str, &str)> = pairs.iter().map(|(n, i)| (*n, i.as_str())).collect();
        self.prefetch(&wanted).await
    }

    /// Is every snapshot loaded at least once?
    #[must_use]
    pub fn snapshots_ready(&self) -> bool {
        self.snapshots.values().all(|snap| *lock(&snap.loaded))
    }

    /// One poll of the snapshot segments: read the version, reload the set when it changed. A failure keeps the last
    /// good set. Returns how many segments failed.
    pub async fn refresh(&self) -> usize {
        let mut failed = self.refresh_meta().await;
        for (name, snap) in &self.snapshots {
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

    /// One read of the metadata of every segment that follows it: ONE call for each connection, whatever the number
    /// of segments. Applies the versions to the lookup segments (a changed version drops the cached answers and the
    /// held set, as semaphore `Resolver.SetVersion`; a followed version that is gone drops them once,
    /// `forgetOn`). Returns how many lookup segments could not be read.
    async fn refresh_meta(&self) -> usize {
        let now = self.clock.elapsed();
        let mut by_connection: BTreeMap<&str, Vec<(&str, &str)>> = BTreeMap::new();
        for (name, snap) in &self.snapshots {
            if let (SnapshotVersion::Always, Some(key)) = (&snap.spec.version, &snap.spec.meta_key)
            {
                by_connection
                    .entry(snap.spec.connection.as_str())
                    .or_default()
                    .push((name.as_str(), key.as_str()));
            }
        }
        for (name, seg) in &self.lookups {
            if let Some(key) = &seg.spec.meta_key {
                by_connection
                    .entry(seg.spec.connection.as_str())
                    .or_default()
                    .push((name.as_str(), key.as_str()));
            }
        }
        for (connection, mut segs) in by_connection {
            // a connection whose read is denied is not read until its try is due
            if lock(&self.meta)
                .off
                .get(connection)
                .is_some_and(|(due, _)| now < *due)
            {
                continue;
            }
            segs.sort_unstable();
            let pass = self.read_meta(connection, &segs).await;
            self.apply_meta(connection, &segs, pass, now);
        }
        let mut unread = 0_usize;
        for (name, seg) in &self.lookups {
            if seg.spec.meta_key.is_none() {
                continue;
            }
            // a denied connection keeps what its segments follow: the cached answers live until their ttl
            if lock(&self.meta).off.contains_key(&seg.spec.connection) {
                continue;
            }
            match self.meta_version(name) {
                Err(_) => unread = unread.saturating_add(1),
                Ok(token) => Self::follow(seg, token),
            }
        }
        unread
    }

    /// Carry the denial state of the previous segments of a flag set over to these, per connection name: the state
    /// belongs to the connection (semaphore keeps it on the provider, which outlives a reload), so a rebuild does not
    /// warn again or restart the wait. A connection that no segment of these follows is dropped.
    pub(crate) fn inherit_meta(&self, previous: &Self) {
        let followed: HashSet<&str> = self
            .snapshots
            .values()
            .filter(|s| s.spec.meta_key.is_some())
            .map(|s| s.spec.connection.as_str())
            .chain(
                self.lookups
                    .values()
                    .filter(|s| s.spec.meta_key.is_some())
                    .map(|s| s.spec.connection.as_str()),
            )
            .collect();
        let carried: Vec<(String, (Duration, Duration))> = lock(&previous.meta)
            .off
            .iter()
            .filter(|(connection, _)| followed.contains(connection.as_str()))
            .map(|(connection, state)| (connection.clone(), *state))
            .collect();
        lock(&self.meta).off.extend(carried);
    }

    /// ONE call for the metadata keys of the segments of a connection.
    async fn read_meta(&self, connection: &str, segs: &[(&str, &str)]) -> MetaPass {
        let mut pass = MetaPass::default();
        let all_failed = |pass: &mut MetaPass| {
            pass.failed
                .extend(segs.iter().map(|(name, _)| (*name).to_owned()));
        };
        let Some(store) = self.stores.get(connection) else {
            all_failed(&mut pass);
            return pass;
        };
        let keys: Vec<String> = segs.iter().map(|(_, key)| (*key).to_owned()).collect();
        bump(&self.stats.meta_reads, 1);
        let reads = match store.metadata(&keys).await {
            Ok(reads) if reads.len() == keys.len() => reads,
            _ => {
                all_failed(&mut pass);
                return pass;
            }
        };
        for ((name, _), read) in segs.iter().zip(reads) {
            let name = (*name).to_owned();
            match read {
                MetaRead::Absent => pass.answered = true,
                MetaRead::Found(meta) => {
                    pass.answered = true;
                    pass.seen.insert(name, meta);
                }
                MetaRead::Bad => {
                    pass.answered = true;
                    pass.bad.insert(name);
                }
                MetaRead::Denied => pass.denied = true,
                MetaRead::Failed => {
                    pass.failed.insert(name);
                }
            }
        }
        pass
    }

    /// Put what one connection's read found into the table. A failed read of a segment keeps what was read before for
    /// it (the last good fields and the malformed mark, semaphore `keepMeta`). The table is read and written under one
    /// lock, with no wait inside, so a reader never sees it empty.
    fn apply_meta(&self, connection: &str, segs: &[(&str, &str)], pass: MetaPass, now: Duration) {
        let MetaPass {
            mut seen,
            failed,
            bad,
            denied,
            answered,
        } = pass;
        let mut table = lock(&self.meta);
        let off = table.off.get(connection).copied();
        if denied {
            Self::deny_meta(&mut table, connection, segs, off, now);
            return;
        }
        if let Some((_, wait)) = off {
            if !answered {
                // only an answer ends the denial: a read that failed leaves it off and the wait doubles
                let wait = wait.saturating_mul(2).min(META_RECHECK_MAX);
                table
                    .off
                    .insert(connection.to_owned(), (now.saturating_add(wait), wait));
                return;
            }
            table.off.remove(connection);
            tracing::info!(connection = %connection, "the user may read the metadata of the segment writer again: it is followed again");
        }
        let mut bad = bad;
        for (name, _) in segs {
            if failed.contains(*name) {
                if let Some(meta) = table.seen.get(*name) {
                    seen.insert((*name).to_owned(), meta.clone());
                }
                if table.bad.contains(*name) {
                    bad.insert((*name).to_owned());
                }
            }
        }
        for name in &bad {
            if !table.bad.contains(name) {
                tracing::warn!(connection = %connection, segment = %name, "the metadata of the segment is malformed: read as a segment with no metadata");
            }
        }
        for (name, _) in segs {
            table.seen.remove(*name);
            table.failed.remove(*name);
            table.bad.remove(*name);
        }
        table.seen.extend(seen);
        table.failed.extend(failed);
        table.bad.extend(bad);
    }

    /// The store denies the read of the metadata of a connection: its following is off, with one warning for the
    /// change of state, and tried again at one minute, then at twice the wait up to 15 minutes.
    fn deny_meta(
        table: &mut MetaTable,
        connection: &str,
        segs: &[(&str, &str)],
        off: Option<(Duration, Duration)>,
        now: Duration,
    ) {
        let wait = if let Some((_, wait)) = off {
            wait.saturating_mul(2).min(META_RECHECK_MAX)
        } else {
            tracing::warn!(
                connection = %connection,
                "the user may not read the metadata of the segment writer (HMGET): it is not followed; a snapshot segment with no version is read in full at every refresh and a lookup segment keeps its cached answers until their time-to-live; the relay tries again after one minute, then at twice the wait up to 15 minutes"
            );
            META_RECHECK_FIRST
        };
        for (name, _) in segs {
            table.seen.remove(*name);
            table.failed.remove(*name);
            table.bad.remove(*name);
        }
        table
            .off
            .insert(connection.to_owned(), (now.saturating_add(wait), wait));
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
        let mut cache = lock(&seg.cache);
        seg.epoch.fetch_add(1, Ordering::AcqRel);
        cache.clear();
        seg.held.store(Arc::new(None));
        *lock(&seg.hold_due) = None;
        drop(cache);
    }

    async fn refresh_one(&self, name: &str, snap: &SnapshotSegment) -> Result<(), StoreError> {
        let Some(store) = self.stores.get(&snap.spec.connection) else {
            return Err(StoreError::Unavailable);
        };
        let version = match (&snap.spec.version, &snap.spec.meta_key) {
            (SnapshotVersion::Key(key), _) => store.version(key).await?,
            // no declared version: the metadata of the writer tells a change; with none the set is read every time
            (SnapshotVersion::Always, Some(_)) => self.meta_version(name)?,
            _ => None,
        };
        let loaded = *lock(&snap.loaded);
        let changed = match &snap.spec.version {
            SnapshotVersion::Always => {
                version.is_none() || !loaded || *lock(&snap.seen_version) != version
            }
            SnapshotVersion::Fixed => !loaded,
            SnapshotVersion::Key(_) => !loaded || *lock(&snap.seen_version) != version,
        };
        if !changed {
            return Ok(());
        }
        let set = store.members(&snap.spec.key).await?;
        bump(&self.stats.snapshot_loads, 1);
        // a missing set is held as empty when it means notMember, and not held (every answer Unknown) otherwise
        let held = match (set, snap.spec.missing) {
            (Some(set), _) => Some(set),
            (None, MissingKey::NotMember) => Some(HashSet::new()),
            (None, MissingKey::Unknown) => None,
        };
        snap.members.store(Arc::new(held));
        *lock(&snap.seen_version) = version;
        *lock(&snap.loaded) = true;
        Ok(())
    }

    /// Answer every wanted `(segment, id)` pair. All cache misses of all lookup segments of one connection go out as
    /// ONE round trip; an evaluation whose pairs are all answered from memory makes no call.
    pub async fn prefetch(&self, wanted: &[(&str, &str)]) -> Prefetched {
        let mut out = Prefetched::default();
        let mut by_connection: HashMap<&str, Vec<Miss>> = HashMap::new();
        let now = self.clock.elapsed();
        for &(name, raw) in wanted {
            let key = (name.to_owned(), raw.to_owned());
            if out.answers.contains_key(&key) {
                continue;
            }
            if let Some(set) = self.statics.get(name) {
                let state = if set.contains(raw) {
                    SegmentState::Member
                } else {
                    SegmentState::NotMember
                };
                out.answers.insert(key, Answer::healthy(state));
            } else if let Some(snap) = self.snapshots.get(name) {
                out.answers.insert(key, self.snapshot_state(snap, raw));
            } else if let Some(seg) = self.lookups.get(name) {
                match self.cached_or_miss(name, seg, raw, now) {
                    Ok(state) => {
                        out.answers.insert(key, Answer::healthy(state));
                    }
                    Err(miss) => by_connection
                        .entry(seg.spec.connection.as_str())
                        .or_default()
                        .push(miss),
                }
            }
        }
        for (connection, misses) in by_connection {
            self.fetch(connection, &misses, now, &mut out).await;
        }
        out
    }

    fn snapshot_state(&self, snap: &SnapshotSegment, raw: &str) -> Answer {
        let Ok(id) = normalize_id(snap.spec.normalize, raw, self.max_id) else {
            return Answer::healthy(SegmentState::NotMember);
        };
        let held = snap.members.load();
        let state = match &**held {
            Some(set) if set.contains(&id) => SegmentState::Member,
            Some(_) => SegmentState::NotMember,
            None => SegmentState::Unknown,
        };
        // an unknown answer of a set that is missing (missingKey unknown) is healthy; one of a set that was never
        // loaded is a store error
        let failed = state == SegmentState::Unknown && !*lock(&snap.loaded);
        Answer {
            state: resolve(snap.spec.on_error, state),
            failed,
        }
    }

    fn cached_or_miss(
        &self,
        name: &str,
        seg: &LookupSegment,
        raw: &str,
        now: Duration,
    ) -> Result<SegmentState, Miss> {
        let Ok(id) = normalize_id(seg.spec.normalize, raw, self.max_id) else {
            return Ok(SegmentState::NotMember); // too long: never sent
        };
        if let Some(state) = Self::held_answer(seg, &id, now) {
            bump(&self.stats.hits, 1);
            return Ok(state);
        }
        let hit = lock(&seg.cache).get(&id, now);
        if let Some(state) = hit {
            bump(&self.stats.hits, 1);
            return Ok(state);
        }
        bump(&self.stats.misses, 1);
        Err(Miss {
            segment: name.to_owned(),
            raw: raw.to_owned(),
            id,
            epoch: seg.epoch.load(Ordering::Acquire),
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
        drop(guard);
        seg.held.store(Arc::new(None));
        None
    }

    /// When the next held set is due to be read, as an offset of the clock; `None` when no segment holds its set.
    #[must_use]
    pub fn held_wait(&self) -> Option<Duration> {
        let now = self.clock.elapsed();
        self.lookups
            .values()
            .filter(|seg| seg.holds())
            .map(|seg| lock(&seg.hold_due).map_or(Duration::ZERO, |due| due.saturating_sub(now)))
            .min()
    }

    /// One step of the holder: every lookup segment that may hold its set and is due reads it whole (a count first)
    /// and holds it when it fits in `max_entries`; a read that fails keeps the old set until it is a ttl old.
    /// Returns how many segments failed.
    pub async fn refresh_held(&self) -> usize {
        let mut failed = 0_usize;
        for seg in self.lookups.values().filter(|seg| seg.holds()) {
            let now = self.clock.elapsed();
            if lock(&seg.hold_due).is_some_and(|due| now < due) {
                continue;
            }
            let epoch = seg.epoch.load(Ordering::Acquire);
            let read = self.read_whole(seg).await;
            // checked and applied under the lock of the cache, where `follow` starts a new generation: a version
            // change while the set was read means what was read is older than the change; it is dropped and the set
            // is read again at the next step (`follow` cleared the due time)
            let mut cache = lock(&seg.cache);
            if seg.epoch.load(Ordering::Acquire) != epoch {
                continue;
            }
            *lock(&seg.hold_due) = Some(now.saturating_add(seg.hold_period()));
            match read {
                Err(_) => {
                    failed = failed.saturating_add(1);
                    let expired = (**seg.held.load())
                        .as_ref()
                        .is_some_and(|held| now.saturating_sub(held.read_at) >= seg.spec.ttl);
                    if expired {
                        seg.held.store(Arc::new(None));
                    }
                }
                Ok(None) => seg.held.store(Arc::new(None)),
                Ok(Some(members)) => {
                    cache.clear();
                    seg.held.store(Arc::new(Some(HeldSet {
                        members,
                        read_at: now,
                    })));
                }
            }
            drop(cache);
        }
        failed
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

    async fn fetch(&self, connection: &str, misses: &[Miss], now: Duration, out: &mut Prefetched) {
        let (commands, slots) = self.plan(misses);
        let replies = match self.stores.get(connection) {
            Some(store) if !commands.is_empty() => {
                bump(&self.stats.round_trips, 1);
                store.round_trip(&commands).await.ok()
            }
            _ => None,
        };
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
                                _ => None,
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
                let mut cache = lock(&seg.cache);
                // a version change since the lookup began: the answer is for this evaluation only
                if seg.epoch.load(Ordering::Acquire) == miss.epoch {
                    cache.put(&miss.id, state, now, ttl);
                }
            }
            let failed =
                state == SegmentState::Unknown && !absent.get(at).copied().unwrap_or(false);
            out.answers.insert(
                (miss.segment.clone(), miss.raw.clone()),
                Answer {
                    state: resolve(seg.spec.on_error, state),
                    failed,
                },
            );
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

/// The value of the attribute at `path` of the context.
fn path_value(ctx: &EvalContext<'_>, path: &[String]) -> Option<Value> {
    let term = SegmentTerm {
        path: path.to_vec(),
        name: String::new(),
    };
    let query = semaffore_rules::Query {
        root: semaffore_rules::Node::Segment(0),
        terms: vec![term],
    };
    query.subjects(ctx).into_iter().next().flatten()
}
