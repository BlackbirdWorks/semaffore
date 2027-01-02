//! Readiness and the other facts that the probes and `/info` read.

use super::{LaneCount, LoaderStats};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arc_swap::{ArcSwap, ArcSwapOption};
use jiff::Timestamp;
use tokio::sync::watch;

use crate::{
    report::{LoadReport, RequestLimit},
    store::Stores,
    usage::ExporterStatus,
};

/// What `/readyz` says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Readiness {
    /// Ready, with the state word of the body.
    Ready(&'static str),
    /// Not ready, with the reason word of the body.
    NotReady(&'static str),
}

/// The keys that are both an admin key and a flag set key, in what is served (semaphore `deriveRouting`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Collisions {
    /// How many API keys each flag set lost, by name.
    pub lost_keys: BTreeMap<String, usize>,
    /// How many admin keys are disabled.
    pub disabled_admin_keys: usize,
}

/// semaphore `startCutDetail`: what is said of a read that the start bound cut.
///
/// ```
/// use semaffore_core::{START_CUT, StartCause};
///
/// assert_eq!(StartCause::cut("s/a.yaml".to_owned()).detail, START_CUT);
/// ```
pub const START_CUT: &str = "the read took longer than the start deadline allowed";

/// What the first pull still waits for, as the last merge saw it.
///
/// ```
/// use semaffore_core::StartPlaces;
///
/// let places = StartPlaces::default();
/// assert!(places.never_read.is_empty() && places.block_waiting.is_none());
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartPlaces {
    /// The places of `flagSets.sources` that were never read, by their configured names (semaphore
    /// `Consumer.neverRead`). One of them at the start bound fails the start; the `flags` block is never one.
    pub never_read: Vec<String>,
    /// Why each of those places has not been read, at most 10 of them.
    pub causes: Vec<StartCause>,
    /// The `flags` block while its first look runs, as `flags connection/place` (its first entry).
    pub block_waiting: Option<String>,
    /// The restored flag sets of the block that are served while it waits (semaphore: `restoredUnconfirmed`).
    pub block_restored: usize,
    /// The read of the block that the start bound cut, until the block answers or goes.
    pub block_cut: Option<String>,
}

/// What the start bound tells the merge of the places.
struct BoundHook(Box<dyn Fn() + Send + Sync>);

impl std::fmt::Debug for BoundHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BoundHook")
    }
}

/// Why a place of `flagSets.sources` has not been read (semaphore `IncompleteSource`, as `startCauses` gives it).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct StartCause {
    /// Connection and prefix (or key), as configured.
    pub source: String,
    /// The closed code of the failure.
    pub reason: &'static str,
    /// What more is said of it: of a read that the bound cut, and of flag set files of which none could be read.
    pub detail: Cow<'static, str>,
}

impl StartCause {
    /// The cause of a place that has told none: the read that the bound cut.
    ///
    /// ```
    /// use semaffore_core::StartCause;
    ///
    /// assert_eq!(StartCause::cut("s/a.yaml".to_owned()).reason, "timeout");
    /// ```
    #[must_use]
    pub const fn cut(source: String) -> Self {
        Self {
            source,
            reason: "timeout",
            detail: Cow::Borrowed(START_CUT),
        }
    }
}

/// Reads the count of the log lines that the writer of the log dropped, for `/info` and the metrics.
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_core::{LineDrops, Status};
///
/// let status = Status::new();
/// status.set_line_drops(LineDrops::new(Arc::new(|| 3)));
/// assert_eq!(status.dropped_log_lines(), Some(3));
/// ```
#[derive(Clone)]
pub struct LineDrops(Arc<dyn Fn() -> u64 + Send + Sync>);

impl LineDrops {
    /// The count that `read` gives.
    #[must_use]
    pub fn new(read: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        Self(read)
    }
}

impl std::fmt::Debug for LineDrops {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LineDrops")
    }
}

/// Readiness facts, written by the loader and the shutdown, read by the probes.
#[derive(Debug)]
pub struct Status {
    bootstrapped: AtomicBool,
    /// The unread places only wait for their first look: none has failed.
    only_waiting: AtomicBool,
    start_timed_out: AtomicBool,
    restoring: AtomicBool,
    ended_at_bound: AtomicBool,
    deadline_over: AtomicBool,
    timeout_elapsed: AtomicBool,
    slow_reads: AtomicUsize,
    slow_objects: AtomicUsize,
    start_places: ArcSwapOption<StartPlaces>,
    bound_hook: OnceLock<BoundHook>,
    first_pass: AtomicBool,
    unread: AtomicBool,
    degraded: AtomicBool,
    collisions: ArcSwap<Collisions>,
    shutting_down: AtomicBool,
    waiting: AtomicBool,
    empty: AtomicBool,
    passes: AtomicU64,
    passes_tx: watch::Sender<u64>,
    lanes: LaneCount,
    report: ArcSwap<LoadReport>,
    limits: OnceLock<Vec<RequestLimit>>,
    segment_stores: OnceLock<Stores>,
    exporters: OnceLock<Vec<Arc<dyn ExporterStatus>>>,
    line_drops: OnceLock<LineDrops>,
    cache_dir: AtomicBool,
    saves: AtomicU64,
    save_errors: AtomicU64,
    save_failed: AtomicBool,
    pending_restart: ArcSwap<Vec<&'static str>>,
    ignored_reloads: ArcSwap<IgnoredReloads>,
    rejected_reloads: ArcSwap<RejectedReloads>,
    lane_stats: ArcSwap<Lanes>,
    held_query_texts: AtomicUsize,
}

/// What the lanes of the loader counted.
#[derive(Debug, Clone, Default)]
struct Lanes {
    /// What each lane last counted, by its place.
    counted: BTreeMap<usize, LoaderStats>,
    /// The places that the last reload left; none before the first one, when every place counts.
    live: Option<BTreeSet<usize>>,
    /// The counters of the lanes that a reload removed, so that the totals of them never go down.
    retired: LoaderStats,
}

impl Lanes {
    /// Whether a reload removed the lane of `place`.
    fn gone(&self, place: usize) -> bool {
        self.live
            .as_ref()
            .is_some_and(|live| !live.contains(&place))
    }

    /// Drop the lanes that are not in `live`, keeping what they counted up.
    fn keep(&mut self, live: &BTreeSet<usize>) {
        for (_, lane) in self
            .counted
            .extract_if(.., |place, _| !live.contains(place))
        {
            add_counters(&mut self.retired, lane);
        }
        self.live = Some(live.clone());
    }
}

/// Add what only goes up: the parses and the merges, not what is held.
const fn add_counters(sum: &mut LoaderStats, lane: LoaderStats) {
    sum.queries_parsed = sum.queries_parsed.saturating_add(lane.queries_parsed);
    sum.documents_parsed = sum.documents_parsed.saturating_add(lane.documents_parsed);
    sum.flag_merges = sum.flag_merges.saturating_add(lane.flag_merges);
}

/// The reloads of the bootstrap file that were rejected.
///
/// ```
/// use semaffore_core::RejectedReloads;
///
/// assert_eq!(RejectedReloads::default().count, 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RejectedReloads {
    /// How many there were.
    pub count: u64,
    /// When the last one ended.
    pub last: Option<Timestamp>,
    /// The generation that was published when the last one ended: a later one tells that a change was applied since,
    /// whatever the clock says.
    pub generation: u64,
    /// The rounds that had changed nothing when the last one ended: more of them now tells that one came after it.
    pub ignored_before: u64,
}

/// The reloads of the bootstrap file that changed nothing that is applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IgnoredReloads {
    /// How many there were.
    pub count: u64,
    /// When the last one ended.
    pub last: Option<Timestamp>,
    /// The generation that was published when the last one ended: a later one tells that a change was applied since,
    /// whatever the clock says.
    pub generation: u64,
}

/// How the cache directory is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheState {
    /// The relay has one.
    pub enabled: bool,
    /// Saves that worked.
    pub saves: u64,
    /// Saves that failed.
    pub save_errors: u64,
    /// The last save failed.
    pub last_failed: bool,
}

impl Default for Status {
    fn default() -> Self {
        Self {
            bootstrapped: AtomicBool::new(false),
            only_waiting: AtomicBool::new(false),
            start_timed_out: AtomicBool::new(false),
            restoring: AtomicBool::new(false),
            ended_at_bound: AtomicBool::new(false),
            deadline_over: AtomicBool::new(false),
            timeout_elapsed: AtomicBool::new(false),
            slow_reads: AtomicUsize::new(0),
            slow_objects: AtomicUsize::new(0),
            start_places: ArcSwapOption::default(),
            bound_hook: OnceLock::new(),
            first_pass: AtomicBool::new(false),
            unread: AtomicBool::new(false),
            degraded: AtomicBool::new(false),
            collisions: ArcSwap::default(),
            shutting_down: AtomicBool::new(false),
            waiting: AtomicBool::new(false),
            empty: AtomicBool::new(true),
            passes: AtomicU64::new(0),
            passes_tx: watch::channel(0).0,
            lanes: LaneCount::default(),
            report: ArcSwap::default(),
            limits: OnceLock::new(),
            segment_stores: OnceLock::new(),
            exporters: OnceLock::new(),
            line_drops: OnceLock::new(),
            cache_dir: AtomicBool::new(false),
            saves: AtomicU64::new(0),
            save_errors: AtomicU64::new(0),
            save_failed: AtomicBool::new(false),
            pending_restart: ArcSwap::default(),
            ignored_reloads: ArcSwap::default(),
            rejected_reloads: ArcSwap::default(),
            lane_stats: ArcSwap::default(),
            held_query_texts: AtomicUsize::new(0),
        }
    }
}

impl Status {
    /// New status: not ready, nothing read.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The admin keys that are disabled in what is served, and the flag sets that lost a key to them.
    #[must_use]
    pub fn collisions(&self) -> Arc<Collisions> {
        self.collisions.load_full()
    }

    /// What the loader counted and serves, as of its last pass.
    #[must_use]
    pub fn report(&self) -> Arc<LoadReport> {
        self.report.load_full()
    }

    /// Publish what the loader counted and serves.
    pub fn publish_report(&self, report: LoadReport) {
        self.report.store(Arc::new(report));
    }

    /// The request limits of the connections; set once, at the start.
    pub fn set_request_limits(&self, limits: Vec<RequestLimit>) {
        let _ = self.limits.set(limits);
    }

    /// The request limits of the connections.
    #[must_use]
    pub fn request_limits(&self) -> &[RequestLimit] {
        self.limits.get().map_or(&[], Vec::as_slice)
    }

    /// The segment stores and the usage exporters that `/info` asks for their state; set once, at the start.
    ///
    /// ```
    /// use semaffore_core::Stores;
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.set_adapters(Stores::default(), Vec::new());
    /// assert!(status.exporters().is_empty());
    /// ```
    pub fn set_adapters(&self, stores: Stores, exporters: Vec<Arc<dyn ExporterStatus>>) {
        let _ = self.segment_stores.set(stores);
        let _ = self.exporters.set(exporters);
    }

    /// The segment stores, by connection.
    #[must_use]
    pub fn segment_stores(&self) -> Option<&Stores> {
        self.segment_stores.get()
    }

    /// Take the count of the log lines that were dropped; the first one stays.
    pub fn set_line_drops(&self, drops: LineDrops) {
        let _ = self.line_drops.set(drops);
    }

    /// The log lines that were dropped; none for a relay whose log has no such count.
    #[must_use]
    pub fn dropped_log_lines(&self) -> Option<u64> {
        self.line_drops.get().map(|drops| (drops.0)())
    }

    /// The usage exporters, in name order.
    #[must_use]
    pub fn exporters(&self) -> &[Arc<dyn ExporterStatus>] {
        self.exporters.get().map_or(&[], Vec::as_slice)
    }

    /// The reloads that changed nothing.
    #[must_use]
    pub fn ignored_reloads(&self) -> IgnoredReloads {
        **self.ignored_reloads.load()
    }

    /// Count a reload that changed nothing, ended at `now`.
    pub fn count_ignored_reload(&self, now: Timestamp) {
        let generation = self.report().tally.generation;
        self.ignored_reloads.rcu(|before| IgnoredReloads {
            count: before.count.saturating_add(1),
            last: Some(now),
            generation,
        });
    }

    /// The query texts the loader holds an entry for, as of the end of the last pass: one for each distinct text over
    /// every flag set. The text of a removed flag set is gone after the first pass that finds nothing holding it.
    ///
    /// ```
    /// assert_eq!(semaffore_core::Status::new().held_query_texts(), 0);
    /// ```
    #[must_use]
    pub fn held_query_texts(&self) -> usize {
        self.held_query_texts.load(Ordering::Relaxed)
    }

    /// Keep the count of the held query texts; the loader tells it after each pass.
    ///
    /// ```
    /// let status = semaffore_core::Status::new();
    /// status.record_held_query_texts(2);
    /// assert_eq!(status.held_query_texts(), 2);
    /// ```
    pub fn record_held_query_texts(&self, count: usize) {
        self.held_query_texts.store(count, Ordering::Relaxed);
    }

    /// Keep what the lane of `place` has counted, unless a reload removed it.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{LoaderStats, Status};
    ///
    /// let status = Status::new();
    /// status.record_lane(0, LoaderStats::default());
    /// assert_eq!(status.loader_totals(), LoaderStats::default());
    /// ```
    pub fn record_lane(&self, place: usize, stats: LoaderStats) {
        let lanes = self.lane_stats.load();
        if lanes.gone(place) || lanes.counted.get(&place) == Some(&stats) {
            return;
        }
        self.lane_stats.rcu(|before| {
            let mut lanes = Lanes::clone(before);
            if !lanes.gone(place) {
                lanes.counted.insert(place, stats);
            }
            lanes
        });
    }

    /// A reload left the lanes of the places in `live`: the others hold nothing any more.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{LoaderStats, Status};
    ///
    /// let status = Status::new();
    /// status.record_lane(0, LoaderStats::default());
    /// status.keep_lanes(&Default::default());
    /// assert_eq!(status.loader_totals(), LoaderStats::default());
    /// ```
    pub fn keep_lanes(&self, live: &BTreeSet<usize>) {
        self.lane_stats.rcu(|before| {
            let mut lanes = Lanes::clone(before);
            lanes.keep(live);
            lanes
        });
    }

    /// What the lanes of the loader counted, together, as each last told it after a pass. What is held is that of the
    /// lanes there are; the counts of parses and merges also keep those of the lanes that a reload removed.
    /// `flag_parses_held` stays zero: the lanes share the parses of
    /// the loader, so no lane's count of them is added.
    ///
    /// ```
    /// use semaffore_core::{LoaderStats, Status};
    ///
    /// assert_eq!(Status::new().loader_totals(), LoaderStats::default());
    /// ```
    #[must_use]
    pub fn loader_totals(&self) -> LoaderStats {
        let lanes = self.lane_stats.load();
        let mut sum = lanes.retired;
        for lane in lanes.counted.values() {
            add_counters(&mut sum, *lane);
            sum.set_files_held = sum.set_files_held.saturating_add(lane.set_files_held);
            sum.segment_providers_held = sum
                .segment_providers_held
                .saturating_add(lane.segment_providers_held);
            sum.entry_lists_held = sum.entry_lists_held.saturating_add(lane.entry_lists_held);
        }
        sum
    }

    /// The reloads that were rejected.
    #[must_use]
    pub fn rejected_reloads(&self) -> RejectedReloads {
        **self.rejected_reloads.load()
    }

    /// Count a reload that was rejected, ended at `now`.
    pub fn count_rejected_reload(&self, now: Timestamp) {
        let generation = self.report().tally.generation;
        let ignored_before = self.ignored_reloads().count;
        self.rejected_reloads.rcu(|before| RejectedReloads {
            count: before.count.saturating_add(1),
            last: Some(now),
            generation,
            ignored_before,
        });
    }

    /// The bootstrap settings that changed and wait for a restart (names, never values).
    #[must_use]
    pub fn pending_restart(&self) -> Arc<Vec<&'static str>> {
        self.pending_restart.load_full()
    }

    /// Publish what the last accepted bootstrap file leaves for a restart.
    pub fn set_pending_restart(&self, settings: Vec<&'static str>) {
        self.pending_restart.store(Arc::new(settings));
    }

    /// The relay has a cache directory.
    pub fn cache_in_use(&self) {
        self.cache_dir.store(true, Ordering::Release);
    }

    /// Record the end of a save of the cache directory.
    pub fn saved(&self, worked: bool) {
        let counter = if worked {
            &self.saves
        } else {
            &self.save_errors
        };
        counter.fetch_add(1, Ordering::AcqRel);
        self.save_failed.store(!worked, Ordering::Release);
    }

    /// How the cache directory is doing.
    #[must_use]
    pub fn cache_state(&self) -> CacheState {
        CacheState {
            enabled: self.cache_dir.load(Ordering::Acquire),
            saves: self.saves.load(Ordering::Acquire),
            save_errors: self.save_errors.load(Ordering::Acquire),
            last_failed: self.save_failed.load(Ordering::Acquire),
        }
    }

    /// Some API key is both an admin key and a flag set key.
    pub(super) fn collided(&self, collisions: Collisions) {
        self.collisions.store(Arc::new(collisions));
    }

    /// The bootstrap file is applied: the start is complete (`/startupz`), and until the first pull is, `/readyz`
    /// says `waiting-for-flag-sets`.
    ///
    /// ```
    /// use semaffore_core::{Readiness, Status};
    ///
    /// let status = Status::new();
    /// status.bootstrapped();
    /// assert!(status.started());
    /// assert_eq!(status.readiness(), Readiness::NotReady("waiting-for-flag-sets"));
    /// ```
    pub fn bootstrapped(&self) {
        self.bootstrapped.store(true, Ordering::Release);
    }

    /// Say, before [`Status::pass_done`] with `unread`, whether no unread place has failed and they only wait for
    /// their first look.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Readiness, Status};
    ///
    /// let status = Status::new();
    /// status.unread_only_waits(true);
    /// status.pass_done(true, false, false);
    /// assert!(matches!(status.readiness(), Readiness::NotReady(_)));
    /// ```
    pub fn unread_only_waits(&self, only_waits: bool) {
        self.only_waiting.store(only_waits, Ordering::Release);
    }

    /// Say that the copy of the cache directory is being restored, or that it is.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.set_restoring(true);
    /// assert!(status.is_restoring());
    /// ```
    pub fn set_restoring(&self, restoring: bool) {
        self.restoring.store(restoring, Ordering::Release);
    }

    /// Whether the copy of the cache directory is still being restored: the start bound judges the places once it is
    /// (semaphore restores before it looks at the bound).
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert!(!Status::new().is_restoring());
    /// ```
    #[must_use]
    pub fn is_restoring(&self) -> bool {
        self.restoring.load(Ordering::Acquire)
    }

    /// `startTimeout` passed before every flag source was read once.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.time_out_start();
    /// assert!(status.start_timed_out());
    /// ```
    pub fn time_out_start(&self) {
        self.start_timed_out.store(true, Ordering::Release);
    }

    /// Whether [`Status::time_out_start`] was called.
    #[must_use]
    pub fn start_timed_out(&self) -> bool {
        self.start_timed_out.load(Ordering::Acquire)
    }

    /// What the first pull still waits for; none before the places are known.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert!(Status::new().start_places().is_none());
    /// ```
    #[must_use]
    pub fn start_places(&self) -> Option<Arc<StartPlaces>> {
        self.start_places.load_full()
    }

    /// Say which places the start waits for.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{StartPlaces, Status};
    ///
    /// let status = Status::new();
    /// status.publish_start_places(StartPlaces::default());
    /// assert!(status.start_places().is_some());
    /// ```
    pub fn publish_start_places(&self, places: StartPlaces) {
        self.start_places.store(Some(Arc::new(places)));
    }

    /// The start bound left a place unread: `/readyz` says `degraded`.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Readiness, Status};
    ///
    /// let status = Status::new();
    /// status.pass_done(false, false, false);
    /// status.degraded_at_bound();
    /// assert_eq!(status.readiness(), Readiness::Ready("degraded"));
    /// ```
    pub fn degraded_at_bound(&self) {
        self.degraded.store(true, Ordering::Release);
    }

    /// Call `hook` when the start bound ends the first pull: one merge of places runs over a status.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::sync::atomic::{AtomicBool, Ordering};
    ///
    /// use semaffore_core::Status;
    ///
    /// let (status, told) = (Status::new(), Arc::new(AtomicBool::new(false)));
    /// let hook = Arc::clone(&told);
    /// status.on_bound(move || hook.store(true, Ordering::Relaxed));
    /// status.end_first_pull_at_bound();
    /// assert!(told.load(Ordering::Relaxed));
    /// ```
    pub fn on_bound(&self, hook: impl Fn() + Send + Sync + 'static) {
        let _ = self.bound_hook.set(BoundHook(Box::new(hook)));
    }

    /// End the first pull at `startTimeout`, when every flag set source was read and only the `flags` block is left
    /// (semaphore `Consumer.readyAtBound`): the relay is ready, `degraded`.
    ///
    /// ```
    /// use semaffore_core::{Readiness, Status};
    ///
    /// let status = Status::new();
    /// status.end_first_pull_at_bound();
    /// assert_eq!(status.readiness(), Readiness::Ready("degraded"));
    /// assert!(status.flag_sources_read() && status.ended_at_bound());
    /// ```
    pub fn end_first_pull_at_bound(&self) {
        // no pass ended: nothing is known to be empty
        if !self.first_pass.load(Ordering::Acquire) {
            self.empty.store(false, Ordering::Release);
        }
        self.degraded.store(true, Ordering::Release);
        self.ended_at_bound.store(true, Ordering::Release);
        if let Some(hook) = self.bound_hook.get() {
            (hook.0)();
        }
        self.passes_tx.send_modify(|_| {});
    }

    /// Whether [`Status::end_first_pull_at_bound`] was called.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// assert!(!status.ended_at_bound());
    /// status.end_first_pull_at_bound();
    /// assert!(status.ended_at_bound());
    /// ```
    #[must_use]
    pub fn ended_at_bound(&self) -> bool {
        self.ended_at_bound.load(Ordering::Acquire)
    }

    /// The start deadline passed, whether or not the start was over by then (semaphore `StartDeadline`): from now on no
    /// pass is a first one of the start, and each read has its own bound.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// assert!(!status.start_deadline_passed());
    /// status.pass_start_deadline();
    /// assert!(status.start_deadline_passed() && !status.ended_at_bound());
    /// ```
    pub fn pass_start_deadline(&self) {
        self.deadline_over.store(true, Ordering::Release);
        self.passes_tx.send_modify(|_| {});
    }

    /// Whether the start deadline passed: [`Status::pass_start_deadline`] or [`Status::end_first_pull_at_bound`].
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.end_first_pull_at_bound();
    /// assert!(status.start_deadline_passed());
    /// ```
    #[must_use]
    pub fn start_deadline_passed(&self) -> bool {
        self.deadline_over.load(Ordering::Acquire) || self.ended_at_bound()
    }

    /// `startTimeout` has passed since the start, whether or not the start deadline fell: a connection that is waited
    /// for holds that deadline back ([`Status::pass_start_deadline`]).
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.elapse_start_timeout();
    /// assert!(status.start_timeout_elapsed() && !status.start_deadline_passed());
    /// ```
    pub fn elapse_start_timeout(&self) {
        self.timeout_elapsed.store(true, Ordering::Release);
    }

    /// Whether [`Status::elapse_start_timeout`] was called.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert!(!Status::new().start_timeout_elapsed());
    /// ```
    #[must_use]
    pub fn start_timeout_elapsed(&self) -> bool {
        self.timeout_elapsed.load(Ordering::Acquire)
    }

    /// The reads of flag set files and flag files that reached their time bound and still run.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert_eq!(Status::new().slow_reads(), 0);
    /// ```
    #[must_use]
    pub fn slow_reads(&self) -> usize {
        self.slow_reads.load(Ordering::Acquire)
    }

    /// The objects whose read passed its time bound and that have not been read since, nor forgotten as named by no
    /// flag set or held by no store (semaphore `Stats.SlowObjects`).
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert_eq!(Status::new().slow_objects(), 0);
    /// ```
    #[must_use]
    pub fn slow_objects(&self) -> usize {
        self.slow_objects.load(Ordering::Acquire)
    }

    /// Count an object that was told as slow to read.
    ///
    /// # Examples
    ///
    /// ```
    /// let status = semaffore_core::Status::new();
    /// status.slow_object_told();
    /// assert_eq!(status.slow_objects(), 1);
    /// ```
    pub fn slow_object_told(&self) {
        self.slow_objects.fetch_add(1, Ordering::AcqRel);
    }

    /// Take `count` forgotten objects off the slow ones.
    ///
    /// # Examples
    ///
    /// ```
    /// let status = semaffore_core::Status::new();
    /// status.slow_object_told();
    /// status.slow_objects_forgotten(1);
    /// assert_eq!(status.slow_objects(), 0);
    /// ```
    pub fn slow_objects_forgotten(&self, count: usize) {
        self.slow_objects.fetch_sub(count, Ordering::AcqRel);
    }

    /// Count a slow read that began.
    ///
    /// # Examples
    ///
    /// ```
    /// let status = semaffore_core::Status::new();
    /// status.slow_read_started();
    /// assert_eq!(status.slow_reads(), 1);
    /// ```
    pub fn slow_read_started(&self) {
        self.slow_reads.fetch_add(1, Ordering::AcqRel);
    }

    /// Count a slow read that ended.
    ///
    /// # Examples
    ///
    /// ```
    /// let status = semaffore_core::Status::new();
    /// status.slow_read_started();
    /// status.slow_read_ended();
    /// assert_eq!(status.slow_reads(), 0);
    /// ```
    pub fn slow_read_ended(&self) {
        self.slow_reads.fetch_sub(1, Ordering::AcqRel);
    }

    /// Record one pass: what stayed unread, whether it is degraded and whether nothing is served.
    pub fn pass_done(&self, unread: bool, degraded: bool, empty: bool) {
        self.unread.store(unread, Ordering::Release);
        self.degraded.store(degraded, Ordering::Release);
        self.empty.store(empty, Ordering::Release);
        self.first_pass.store(true, Ordering::Release);
        let count = self.passes.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        self.passes_tx.send_replace(count);
    }

    /// Mark the start of the shutdown: `/readyz` answers 503 from now on.
    pub fn shutting_down(&self) {
        self.shutting_down.store(true, Ordering::Release);
    }

    /// Hold the probes while connections that say `startup: wait` have not answered: `/livez`, `/readyz` and
    /// `/startupz` answer 503 with the reason `waiting-for-connections` until it is cleared.
    pub fn waiting_for_connections(&self, waiting: bool) {
        self.waiting.store(waiting, Ordering::Release);
    }

    /// Whether the relay waits for its `startup: wait` connections.
    #[must_use]
    pub fn is_waiting(&self) -> bool {
        self.waiting.load(Ordering::Acquire)
    }

    /// A receiver of the number of passes that ended (tests wait on it instead of sleeping).
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.passes_tx.subscribe()
    }

    /// The lanes of the run, when `run_lanes` of `semaffore-loader` is not given a count of its own.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert_eq!(Status::new().lanes().live(), 0);
    /// ```
    #[must_use]
    pub const fn lanes(&self) -> &LaneCount {
        &self.lanes
    }

    /// `/readyz`: ready after the first pass that read every source once; a failure after that never unreadies.
    #[must_use]
    pub fn readiness(&self) -> Readiness {
        if self.shutting_down.load(Ordering::Acquire) {
            return Readiness::NotReady("shutting-down");
        }
        if let Some(reason) = self.first_pull_reason() {
            return Readiness::NotReady(reason);
        }
        if self.is_waiting() {
            return Readiness::NotReady("waiting-for-connections");
        }
        if self.empty.load(Ordering::Acquire) {
            Readiness::Ready("empty")
        } else if self.degraded.load(Ordering::Acquire)
            || self.collisions.load().disabled_admin_keys > 0
            // a flag set that does not serve a flag of its files
            || self.report.load().sets.iter().any(|set| set.rejected > 0)
        {
            Readiness::Ready("degraded")
        } else {
            Readiness::Ready("serving")
        }
    }

    /// Why the flag sources hold the relay unready; none once the first pull is over.
    fn first_pull_reason(&self) -> Option<&'static str> {
        // semaphore, `Readiness.Ready`: until the first pull is complete the reason is the one of the flag sources
        // (`starting`, `flag-source-unread`); a gated connection is named once the first pull is complete
        // (`firstPullWait`), so a source that fails its first read is not hidden by the wait. The passes run while the
        // wait lasts, so both orders are reached in the running relay
        let ended = self.ended_at_bound();
        if !ended && !self.first_pass.load(Ordering::Acquire) {
            return Some(if self.bootstrapped.load(Ordering::Acquire) {
                "waiting-for-flag-sets"
            } else {
                "starting"
            });
        }
        if !ended && self.unread.load(Ordering::Acquire) {
            // semaphore `waitingReason`: a source that only waits for its first look has not failed
            return Some(if self.only_waiting.load(Ordering::Acquire) {
                "waiting-for-flag-sets"
            } else {
                "flag-source-unread"
            });
        }
        None
    }

    /// Is the first pull over: a pass read every flag source, or the start bound ended it (the start deadline of the
    /// flag sources concerns only this)?
    #[must_use]
    pub fn flag_sources_read(&self) -> bool {
        self.ended_at_bound()
            || self.first_pass.load(Ordering::Acquire) && !self.unread.load(Ordering::Acquire)
    }

    /// `/startupz`: the bootstrap file is applied, whatever the flag sources do (semaphore `Readiness.Started`).
    #[must_use]
    pub fn started(&self) -> bool {
        !self.is_waiting()
            && (self.bootstrapped.load(Ordering::Acquire)
                || self.first_pass.load(Ordering::Acquire))
    }
}
