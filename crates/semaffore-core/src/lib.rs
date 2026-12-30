//! The core of semaffore: the ports (small traits) and the application logic that uses only ports. No store client,
//! no HTTP server, no AWS: the adapter crates depend on this one, never the other way round.
//!
//! Ports: [`Source`] (flag files), [`Store`] (segment membership), [`Ticker`] and [`Waiter`] (clocks). Logic: the
//! loader (flag sets from sources, atomic swap), the poll loop, the segments (resolver, LRU, snapshots), the published
//! snapshot with its readiness, the request limit. Every module is private: the list below is the whole surface.
//!
//! Go to Rust map: `internal/relay/flagsource` and `flagruntime` -> `source`, `loader`, `poll`, `state`;
//! `modules/core/segment` and `resolver` -> `segments`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use arc_swap::ArcSwapOption;
use semaffore_config::{ApiKey, SegmentsDocument, UnknownKeys};
use semaffore_eval::Queries;
use tokio::sync::watch;

mod cache;
mod calls;
mod changes;
mod evaluation;
mod events;
mod flush;
mod guard;
mod inprocess;
mod lanes;
mod loader;
mod poll;
mod pretag;
mod ratelimit;
mod refresh;
mod report;
mod round;
mod rulefail;
mod scheduled;
mod secret;
mod segments;
mod source;
mod state;
mod supervisor;
mod text;
mod trace;
mod usage;

pub use cache::{Clock, ObjectRecord, SetRecord, SnapshotCache, set_id};
pub use calls::{CallTimer, Calls, TimedCall};
pub use changes::{
    Change, ChangeFeed, ChangeLane, ChangeSink, ConfigIdentity, ContentTag, Difference, ToldFlag,
    Transport, Update,
};
pub use evaluation::{BulkEvaluation, evaluate_entry_in, evaluate_many_in, evaluate_one_in};
pub use events::{
    ClientEvent, ENTRY_BYTES, EventCounts, EventIntake, EventKind, EventSink, FeatureEvent, Handed,
    MAX_ENTRIES, MAX_STRING_BYTES, MAX_VALUE_BYTES, MAX_VALUE_DEPTH, TrackingEvent,
};
pub use flush::{
    ExporterState, FLAGS_PER_CHUNK, FlushSettings, FlushStats, Flusher, OnExhausted, RetrySettings,
};
pub use guard::{guarded, guarded_call, pause};
pub use inprocess::{
    Builds, ChangeBody, Configuration, EncodeError, FlagChange, InProcess, InlineLimits,
    ShownEnrichment,
};
pub use lanes::{
    Coverage, Gather, Ghost, LaneEntry, LaneKey, LaneOut, Listed, Listing, Missed, RestoredLane,
    Unkept,
};
pub use loader::{
    DefaultSet, FileCopy, Loader, LoaderConfig, LoaderStats, MAX_PROBLEMS, PassReport,
    ReloadedPlaces, SetSource, UnknownFields,
};
pub use loader::{Finding, Severity};
pub use poll::{
    Awaited, CHECK_BOUND, CHECK_RETRY_EVERY, Check, CheckOutcome, CheckTally, Checked, Class,
    MetaWatch, PollSettings, Polling, Spread, StartFailed, StartGate, Target, TimerWaiter,
    TlsFault, Verdict, Waiter, run_after_connections_refreshable, run_bounded, run_check,
    run_holder_traced, run_meta_watch, run_refreshable,
};
pub use ratelimit::{Elapsed, Limit, Limited, Monotonic};
pub use refresh::{BoundedCheck, ConfigCheck, PlaceMap, Places, RefreshError, Refresher, WAIT};
pub use report::{
    FileStates, IncompleteSource, InvalidFile, LoadReport, ObjectKind, PlaceReport, RequestLimit,
    SegmentCounts, ServedObject, SetReport, SourceReport, Tally, UnknownSummary, UnreadFiles,
};
pub use round::{Long, Round};
pub use rulefail::{FlagFailures, MAX_FLAG_SERIES, RuleFailureLog, RuleStats};
pub use scheduled::{SCHEDULE_TICK, ScheduleTicks, stamp_of};
pub use secret::{Lookup, Unresolved, decode_base64, resolve_secret_with};
pub use segments::{
    Bindings, Breaker, BreakerState, BreakerTuning, CallBound, CallOutcome, Command, ConnState,
    ConnStates, ConnectionCounts, DEFAULT_CALL_TIMEOUT, DEFAULT_VERSION_INTERVAL, DialState, Due,
    FileId, HeldSets, InitError, LookupEntries, LookupOutcome, LookupSpec, LookupTimer, Lru,
    Members, MetaRead, MetaStatus, Normalize, PROBE_ID, PassLines, Plan, Prefetched, ProbePlan,
    ProbeSegment, Reply, SdkMeta, SegmentConflict, SegmentSetup, SegmentStates, SegmentTally,
    Segments, SettingMismatch, SnapshotProbe, SnapshotSpec, SnapshotState, SnapshotVersion,
    SpanNames, StatsView, Store, StoreCheck, StoreError, Stores, SystemTicker, Ticker, TooLong,
    VersionSource, WatchRead, WriterHints, client_span, connection_counts, default_key, meta_key,
    normalize_id, segment_id, sent_span,
};
pub use source::{
    Asked, BoxFuture, FolderPage, MAX_OBJECT_BYTES, MAX_SET_FILE_BYTES, Object, ObjectInfo, Source,
    SourceError, Version,
};
pub use state::{
    CacheState, Collisions, FlagEntry, FlagMap, FlagSetState, IgnoredReloads, KeyId, LineDrops,
    PUBLIC_NAME, Publications, Readiness, Registry, RejectedReloads, START_CUT, SegmentsHandle,
    Snapshot, StartCause, StartPlaces, Status,
};
pub use supervisor::{JOIN_BOUND, LaneCount, Schedule, run_lanes};
pub use text::{document, hex};
pub use trace::{
    Attr, BackgroundSpan, Child, Component, HeaderLookup, Parent, PassTrace, ServerStart,
    SharedTracer, Span, SpanEnd, SpanKind, SpanLink, Trace, Tracer, ids_span,
};
pub use usage::{
    AttemptId, SetCounters, Settlement, UsageError, UsageLedger, UsageRecord, UsageSink,
};

/// Which keys the content of a served entry belongs to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Content {
    /// Its own: built under them, or served under them before.
    #[default]
    Own,
    /// Held content under keys that are not the ones it was committed under.
    Carried,
}

/// The sum of a flag set, made once. A copy of a flag set, which may be changed, has none.
#[derive(Debug, Default)]
struct ContentSum(OnceLock<u64>);

/// One value for each segments object, in the order they were first named.
struct Groups<T> {
    list: Vec<(Arc<Segments>, T)>,
    /// The place in `list` by the address of the object; filled from the second object on, as one needs no search.
    at: HashMap<usize, usize>,
}

/// The members that one publication gives a flag set (semaphore `captureSnapshots`): what its changes and its tag are
/// made of, so that the earlier side of a change still shows the members it had.
#[derive(Debug)]
struct Captured {
    held: Held,
    configuration: OnceLock<Result<Arc<Configuration>, EncodeError>>,
    content: OnceLock<u64>,
}

/// The members that were last looked at, to see whether a segment holds others since.
#[derive(Debug)]
struct Looked(Seen);

/// The [`FlagSetState::awaitable`] of a published flag set. A copy, which may be changed, has none.
#[derive(Debug, Default)]
struct AwaitedSegments(OnceLock<Box<[(SegmentsHandle, String)]>>);

/// What the first request made of a flag set. A clone starts empty (it may be changed before it is published), and it is
/// no part of what makes two flag sets equal. The loader shares it with the next snapshot when the content is the same.
#[derive(Debug, Default)]
struct InProcessForms(Arc<Kept>);

#[derive(Debug, Default)]
struct Kept {
    forms: ArcSwapOption<Forms>,
    change: Flight<FlagChange>,
    configuration: Flight<Configuration>,
}

/// What the first request made, of the members that the snapshot segments held then.
#[derive(Debug)]
struct Forms {
    seen: Seen,
    made: Arc<MadeForms>,
}

#[derive(Debug, Default)]
struct MadeForms {
    change: OnceLock<Result<Arc<FlagChange>, EncodeError>>,
    configuration: OnceLock<Result<Arc<Configuration>, EncodeError>>,
}

/// What a build has published: nothing until it is done.
type BuiltForm<T> = Option<Result<Arc<T>, EncodeError>>;

/// The build under way of one of the two answers, none between two builds. It is swapped without a lock.
type Flight<T> = ArcSwapOption<Heard<T>>;

/// What the requests that wait for a build hear of it.
type Heard<T> = watch::Receiver<BuiltForm<T>>;

/// What a flag set file lost to another one.
#[derive(Clone, Copy)]
enum Claimed<'a> {
    Name(&'a str),
    ApiKey,
    PublicFlag,
}

/// The link of a lane loader to its place.
#[derive(Debug, Clone)]
struct LaneLink {
    key: LaneKey,
    place: usize,
}

/// Why a document that was read is refused. The text is what the log and the status say: it names no value.
#[derive(Debug, thiserror::Error)]
enum Refusal {
    #[error("{}", NOT_UTF8)]
    NotUtf8,
    /// A file that is named as something else than YAML.
    #[error("the object is not valid: only YAML is read")]
    NotYaml,
    /// The redacted text of the reader.
    #[error("{0}")]
    Document(String),
    #[error("the object is not valid: {count} problems, first problem: {first}, in flags {flags}")]
    Structure {
        count: usize,
        first: &'static str,
        flags: String,
    },
    #[error("the object is not valid: {count} flags do not pass the flag check: {flags}")]
    FlagCheck { count: usize, flags: String },
    /// The name or the API keys of a flag set file.
    #[error("{0}")]
    SetFile(String),
    /// `apiKeys` or `public` of a flag set file (semaphore: `ProblemInvalidKeys`).
    #[error("{0}")]
    KeySettings(String),
}

/// Where and how a content was read.
struct ReadFile {
    /// Read, or served, under a definition with API keys.
    keyed: bool,
    version: Version,
    /// The bytes, empty without a cache directory.
    body: Arc<[u8]>,
    modified: Option<jiff::Timestamp>,
    digest: ContentDigest,
    unknown: Option<UnknownFields>,
}

/// The content of a flag file that was read and valid: what flag sets are built from, and what stands in for the object
/// while a later one is refused or unreadable.
#[derive(Debug, Clone)]
struct CachedFlags {
    /// The content was read, or served, under a definition with API keys: a definition without keys never takes it.
    keyed: bool,
    /// The stamp of the object the content was read at: what a flag set that serves it is versioned by.
    version: Version,
    flags: Arc<FlagMap>,
    queries: Arc<Queries>,
    /// The bytes and date, for the cache directory (empty without one).
    body: Arc<[u8]>,
    modified: Option<jiff::Timestamp>,
    digest: ContentDigest,
    /// The shared parse of this content: [`Parses`] finds it for as long as this object holds it.
    parse: Arc<Parse>,
    unknown: Option<UnknownFields>,
}

impl CachedFlags {
    /// `parsed` is what `parse` holds.
    fn new(read: ReadFile, parsed: &Parsed, parse: Arc<Parse>) -> Self {
        let (flags, queries) = (Arc::clone(&parsed.flags), Arc::clone(&parsed.queries));
        Self {
            keyed: read.keyed,
            version: read.version,
            flags,
            queries,
            body: read.body,
            modified: read.modified,
            digest: read.digest,
            parse,
            unknown: read.unknown,
        }
    }

    const fn keyed(&self) -> bool {
        self.keyed
    }

    const fn mark_keyed(&mut self) {
        self.keyed = true;
    }

    const fn version(&self) -> &Version {
        &self.version
    }

    const fn flags(&self) -> &Arc<FlagMap> {
        &self.flags
    }

    /// The flags, to put the ones of a later scheduled date in their place.
    const fn flags_mut(&mut self) -> &mut Arc<FlagMap> {
        &mut self.flags
    }

    const fn queries(&self) -> &Arc<Queries> {
        &self.queries
    }

    /// Flags of the content that the relay does not serve: they ask for a header the operator refuses.
    fn rejected(&self) -> usize {
        let parsed = self.parse.as_ref().as_ref();
        parsed.map_or(0, |parsed| parsed.rejected)
    }

    const fn body(&self) -> &Arc<[u8]> {
        &self.body
    }

    const fn modified(&self) -> Option<jiff::Timestamp> {
        self.modified
    }

    const fn digest(&self) -> &ContentDigest {
        &self.digest
    }

    const fn unknown(&self) -> Option<&UnknownFields> {
        self.unknown.as_ref()
    }
}

/// What the log has told of the unknown fields, for each kind: the count and the capped paths.
type ToldUnknown = BTreeMap<&'static str, (usize, Vec<String>)>;

/// The saved flag sets built so far, by record id; none for one that does not load.
struct RebuiltSets {
    built: HashMap<String, Option<Rebuilt>>,
    /// The restored segments documents: flag sets that saved the same file share one, and so one check of its store.
    documents: HashMap<(ObjectId, ContentDigest), Arc<SegmentsDocument>>,
    /// True once the restore is not to wait for a segment store any more.
    give_up: watch::Receiver<bool>,
}

type ObjectId = (String, String);

/// The bytes of a file and when it changed.
type DatedBody = (Arc<[u8]>, Option<jiff::Timestamp>);

/// The table of a flag set, made by the first bulk evaluation. A clone starts empty (it may be changed before it is
/// published), and the table is no part of what makes two flag sets equal. A flag set that is
/// made again with the same content, for example under other API keys, shares it: a new generation would drop all that
/// is remembered.
#[derive(Debug, Default)]
struct PreTags(Arc<OnceLock<Table>>);

/// What [`FlagSetState::pre_tag`] computes once for a flag set.
#[derive(Debug)]
struct Table {
    /// Drawn at random: no other generation of a flag set has it, so an answer remembered for one is never taken for
    /// the answer of another.
    generation: u64,
    /// The flags whose answer the date decides.
    never: HashSet<String>,
    /// The flags with a segment term that the files do not answer: its members live in a store, or nothing defines it.
    looked_up: HashSet<String>,
}

/// The checksum and size of a content.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ContentDigest {
    checksum: String,
    size: u64,
}

/// What the merge of the places counted, between passes.
#[derive(Debug, Default)]
struct Counter {
    report: LoadReport,
    /// The API keys of the flag sets of the report, in its order: compared, never shown.
    keys: Vec<Vec<ApiKey>>,
}

/// The dated flags of a flag set, found once. A copy of a flag set, which may be changed, has none.
#[derive(Debug, Default)]
struct Dates(OnceLock<Dated>);

#[derive(Debug, Default)]
struct Dated {
    /// The keys of the flags that have dates.
    keys: Box<[String]>,
    /// Their dates in nanoseconds since the epoch, in order, each once.
    bounds: Box<[i128]>,
}

/// The set of a snapshot segment; none before the first load, and for a missing set that means unknown.
type HeldMembers = Option<Members>;

/// What the in-process providers are told of a segment definition.
#[derive(Debug, Clone, Copy)]
struct Definition {
    /// The hash of the definition as it is written, with its members.
    hash: u64,
    /// The mode of a segment that is in a store; none for one whose members are written in the file.
    mode: Option<semaffore_config::Mode>,
}

/// Why the members of a segment are not written into a rule. It names no member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum NoList {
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
enum ReadClass {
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
enum PassLine {
    /// The check of the store of this [`Store::kind`] failed.
    Check(&'static str, InitError),
    /// The version keys of lookup segments could not be read.
    Versions { failed: usize, error: String },
    /// The metadata of the segment writer could not be read.
    Metadata(String),
    /// One snapshot segment could not be refreshed.
    Snapshot { segment: String, class: ReadClass },
}

/// What a merge makes of the snapshot that is served ([`Snapshot::follow`]).
#[derive(Debug)]
struct Followed {
    /// The snapshot to publish; none when the served one says all of it already.
    next: Option<Snapshot>,
    /// The flag sets that keep their state object.
    reused: usize,
    /// The flag sets that got a new state object.
    rebuilt: usize,
}

/// The result of parsing one flag file: what it holds, or why it is refused.
type Parse = Result<Parsed, Refusal>;

/// What a flag file holds.
#[derive(Debug)]
struct Parsed {
    flags: Arc<FlagMap>,
    queries: Arc<Queries>,
    unknown: UnknownKeys,
    // the flags that the operator refuses, left out of `flags`
    rejected: usize,
}

/// The parses of flag files by the checksum of their bytes, those that some object still refers to (semaphore
/// `flagruntime/refcache.go`): the same content in two objects, or an object written again unchanged, is parsed once.
/// Every lane shares the one of the relay; it is read when an object is loaded, never by a request.
#[derive(Debug, Default)]
struct Parses(Mutex<HashMap<ContentDigest, Weak<Parse>>>);

/// What is warned of a skipped definition of a segment name; `check` says the same words.
const DEFINED_TWICE: &str =
    "a segment name is defined twice: the first definition stands, the later one is not loaded";

/// The text of the failure of a refused request.
const REFUSED: &str = "request rate limit reached";

/// What the start brought back from the cache directory.
#[derive(Default)]
struct Restored {
    /// What was restored, so that the removal of the last flag set is written too (semaphore writes every changed
    /// generation, also an empty one).
    saved: Vec<Arc<SetRecord>>,
    /// The copy of the flag set `default` that was refused for its definition.
    refused: Vec<Arc<SetRecord>>,
}

/// What the writer is told while it runs.
struct Watched {
    stop: watch::Receiver<bool>,
    reload: Option<watch::Receiver<ReloadedPlaces>>,
}

/// The connection of the flag set `default` in a record (semaphore `flagsource.BootstrapConnection`).
const BOOTSTRAP_CONNECTION: &str = "$bootstrap";

/// The sets of the snapshot segments that the flags of a flag set use, as they were at one time. `M` holds a set:
/// [`Held`] keeps it alive, [`Seen`] does not.
struct HeldBy<M> {
    /// None while in-process evaluation is off: then no set is looked at.
    limits: Option<InlineLimits>,
    groups: Vec<Group<M>>,
}

/// The sets as an answer is made of them.
type Held = HeldBy<Arc<HeldMembers>>;

/// The sets that something was made of, without keeping one that a newer one replaced. A weak pointer keeps its
/// address taken, so no newer set is ever found at it.
type Seen = HeldBy<Weak<HeldMembers>>;

struct Group<M> {
    segments: Arc<Segments>,
    sets: BTreeMap<String, HeldMemberSet<M>>,
}

struct HeldMemberSet<M> {
    members: M,
    /// What the answers tell of the members.
    hash: u64,
    /// A second hash of them under the key of their table, which tells the same members without keeping the old set.
    identity: u64,
}

/// A saved flag set as built, with the files it was built from.
#[derive(Clone)]
struct Rebuilt {
    state: FlagSetState,
    flag_files: Vec<(ObjectId, CachedFlags)>,
    segment_files: Vec<(ObjectId, DatedBody, Arc<SegmentsDocument>)>,
    segment_keys: String,
    segment_ids: BTreeSet<ObjectId>,
}

/// The reason of bytes that are not text (semaphore: `redactDecode`, a decoder error without a line).
const NOT_UTF8: &str = "the object is not a valid document: decode error";
