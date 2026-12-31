//! The core of semaffore: the ports (small traits) and the application logic that uses only ports. No store client,
//! no HTTP server, no AWS: the adapter crates depend on this one, never the other way round.
//!
//! Ports: [`Source`] (flag files), [`Store`] (segment membership), [`Ticker`] and [`Waiter`] (clocks). Logic: the
//! loader (flag sets from sources, atomic swap), the poll loop, the segments (resolver, LRU, snapshots), the published
//! snapshot with its readiness, the request limit. Every module is private: the list below is the whole surface.
//!
//! Go to Rust map: `internal/relay/flagsource` and `flagruntime` -> `source`, `loader`, `poll`, `state`;
//! `modules/core/segment` and `resolver` -> `segments`.

mod cache;
mod calls;
mod changes;
mod evaluation;
mod events;
mod flush;
mod guard;
mod inprocess;
mod lanes;
mod ledger;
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
mod store;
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
pub use evaluation::{BulkEvaluation, TagInputs, evaluate_entry_in};
pub use events::{
    ClientEvent, ENTRY_BYTES, EventCounts, EventIntake, EventKind, EventSink, FeatureEvent, Handed,
    MAX_ENTRIES, MAX_STRING_BYTES, MAX_VALUE_BYTES, MAX_VALUE_DEPTH, TrackingEvent,
};
pub use flush::{FLAGS_PER_CHUNK, FlushSettings, FlushStats, Flusher, OnExhausted, RetrySettings};
pub use guard::{discard_panic, guarded, guarded_call, pause};
pub use inprocess::{
    Builds, ChangeBody, Configuration, EncodeError, FlagChange, InProcess, InlineLimits,
    ShownEnrichment,
};
pub use lanes::{
    Coverage, Gather, Ghost, LaneEntry, LaneKey, LaneOut, Listed, Listing, Missed, RestoredLane,
    Unkept,
};
pub use ledger::UsageLedger;
pub use loader::{
    DefaultSet, FileCopy, Loader, LoaderConfig, LoaderStats, MAX_PROBLEMS, PassReport,
    ReloadedPlaces, SetSource, UnknownFields,
};
pub use loader::{Finding, Severity};
pub use poll::{
    Awaited, CHECK_BOUND, CHECK_RETRY_EVERY, Check, CheckOutcome, CheckTally, Checked, Class,
    PollSettings, Polling, Spread, StartFailed, StartGate, Target, TimerWaiter, TlsFault, Verdict,
    Waiter, run_after_connections_refreshable, run_bounded, run_check, run_refreshable,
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
    Bindings, Breaker, BreakerState, BreakerTuning, CallBound, CallOutcome, ConnState, ConnStates,
    ConnectionCounts, DEFAULT_CALL_TIMEOUT, DEFAULT_VERSION_INTERVAL, Due, FileId, HeldSets,
    LookupEntries, LookupOutcome, LookupSpec, LookupTimer, Lru, MetaStatus, MetaWatch, Normalize,
    PassLines, Plan, Prefetched, SegmentConflict, SegmentSetup, SegmentStates, SegmentTally,
    Segments, SettingMismatch, SnapshotSpec, SnapshotState, SnapshotVersion, StoreCalls,
    StoreCheck, SystemTicker, Ticker, TooLong, VersionSource, connection_counts, default_key,
    meta_key, normalize_id, run_holder_traced, run_meta_watch, segment_id,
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
pub use store::{
    Command, DialState, InitError, Members, MetaFault, MetaRead, PROBE_ID, ProbePlan, ProbeSegment,
    Reply, SdkMeta, SnapshotProbe, SpanNames, Store, StoreError, Stores, WatchRead, WriterHints,
    client_span, sent_span,
};
pub use supervisor::{JOIN_BOUND, LaneCount, Schedule, run_lanes};
pub use text::{document, hex};
pub use trace::{
    Attr, BackgroundSpan, Child, Component, HeaderLookup, Parent, PassTrace, ServerStart,
    SharedTracer, Span, SpanEnd, SpanKind, SpanLink, Trace, Tracer, ids_span,
};
pub use usage::{
    AttemptId, ExporterCounts, ExporterState, ExporterStatus, RetainCounters, SetCounters,
    Settlement, UsageError, UsageRecord, UsageSink, UsageSlot,
};
