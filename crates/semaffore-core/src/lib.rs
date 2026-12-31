//! The core of semaffore: the ports (small traits) and the application logic that uses only ports. No store client,
//! no HTTP server, no AWS: the adapter crates depend on this one, never the other way round.
//!
//! Ports: [`Source`] (flag files), [`Store`] (segment membership), [`Ticker`] and [`Waiter`] (clocks). Logic: the
//! segments (resolver, LRU, snapshots), the published snapshot with its readiness, the connection start checks, the
//! request limit. The loader and the poll loop are in `semaffore-loader`. Every module is private: the list below is
//! the whole surface.
//!
//! Go to Rust map: `internal/relay/flagsource` and `flagruntime` -> `source`, `state` and the crate
//! `semaffore-loader`; `modules/core/segment` and `resolver` -> `segments`.

mod cache;
mod calls;
mod changes;
mod evaluation;
mod events;
mod guard;
mod inprocess;
mod poll;
mod pretag;
mod ratelimit;
mod report;
mod rulefail;
mod scheduled;
mod secret;
mod segments;
mod source;
mod state;
mod store;
mod text;
mod trace;
mod usage;

pub use cache::{
    BOOTSTRAP_CONNECTION, Clock, ObjectRecord, Restored, SetRecord, SnapshotCache, Watched, set_id,
};
pub use calls::{CallTimer, Calls, TimedCall};
pub use changes::{
    Change, ChangeFeed, ChangeLane, ChangeSink, ConfigIdentity, ContentTag, Difference, ToldFlag,
    Transport, Update,
};
pub use evaluation::{BulkEvaluation, SegmentTally, TagInputs, evaluate_entry_in, segment_id};
pub use events::{
    ClientEvent, ENTRY_BYTES, EventCounts, EventIntake, EventKind, EventSink, FeatureEvent, Handed,
    MAX_ENTRIES, MAX_STRING_BYTES, MAX_VALUE_BYTES, MAX_VALUE_DEPTH, TrackingEvent,
};
pub use guard::{discard_panic, guarded, guarded_call, pause};
pub use inprocess::{
    Builds, ChangeBody, Configuration, EncodeError, FlagChange, InProcess, InlineLimits,
    ShownEnrichment,
};
pub use poll::{
    Awaited, CHECK_BOUND, CHECK_RETRY_EVERY, Check, CheckOutcome, CheckTally, Checked, Class,
    Spread, StartFailed, StartGate, Target, TimerWaiter, TlsFault, Verdict, Waiter, run_bounded,
    run_check, wait_for_connections,
};
pub use ratelimit::{Elapsed, Limit, Limited, Monotonic};
pub use report::{
    ContentDigest, Counter, FileStates, IncompleteSource, InvalidFile, LoadReport, MAX_PROBLEMS,
    ObjectKind, PlaceReport, RequestLimit, SegmentCounts, ServedObject, SetReport, SourceReport,
    Tally, UnknownSummary, UnreadFiles,
};
pub use rulefail::{FlagFailures, MAX_FLAG_SERIES, RuleFailureLog, RuleStats};
pub use scheduled::{SCHEDULE_TICK, ScheduleTicks, stamp_of};
pub use secret::{Lookup, Unresolved, decode_base64, resolve_secret_with};
pub use segments::{
    Bindings, Breaker, BreakerState, BreakerTuning, CallBound, CallOutcome, ConnState, ConnStates,
    ConnectionCounts, DEFAULT_CALL_TIMEOUT, DEFAULT_VERSION_INTERVAL, Due, FileId, HeldSets,
    LookupEntries, LookupOutcome, LookupSpec, LookupTimer, Lru, MetaStatus, Normalize, PassLine,
    PassLines, PassShare, Plan, Prefetched, ReadClass, SegmentConflict, SegmentSetup,
    SegmentStates, Segments, SettingMismatch, SnapshotSpec, SnapshotState, SnapshotVersion,
    StoreCalls, StoreCheck, SystemTicker, Ticker, TooLong, VersionSource, connection_counts,
    default_key, meta_key, normalize_id,
};
pub use source::{
    Asked, BoxFuture, FolderPage, MAX_OBJECT_BYTES, MAX_SET_FILE_BYTES, Object, ObjectInfo,
    REFUSED, Source, SourceError, Version,
};
pub use state::{
    CacheState, Collisions, ConfigCheck, DEFINED_TWICE, DefaultSet, FlagEntry, FlagMap,
    FlagSetState, Followed, IgnoredReloads, KeyId, LaneCount, LineDrops, LoaderStats, PUBLIC_NAME,
    Publications, Readiness, Registry, RejectedReloads, ReloadedPlaces, RunningChecks, START_CUT,
    SegmentsHandle, SetSource, Snapshot, StartCause, StartPlaces, Status,
};
pub use store::{
    Command, DialState, InitError, Members, MetaFault, MetaRead, PROBE_ID, ProbePlan, ProbeSegment,
    Reply, SdkMeta, SnapshotProbe, SpanNames, Store, StoreError, Stores, WatchRead, WriterHints,
    client_span, sent_span,
};
pub use text::{document, hex};
pub use trace::{
    Attr, BackgroundSpan, Child, Component, HeaderLookup, Parent, PassTrace, ServerStart,
    SharedTracer, Span, SpanEnd, SpanKind, SpanLink, Trace, Tracer, ids_span,
};
pub use usage::{
    AttemptId, ExporterCounts, ExporterState, ExporterStatus, RetainCounters, SetCounters,
    Settlement, UsageError, UsageRecord, UsageSink, UsageSlot,
};
