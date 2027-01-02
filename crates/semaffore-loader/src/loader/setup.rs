//! A [`Loader`] and what it is given before its first pass.

use super::listing::PublicNames;
use super::objects::ObjectCache;
use super::offload::Offload;
use super::passes::PassState;
use super::problems::Told;
use super::publish::Publishing;
use super::served::Sets;
use super::set_file::SetFiles;
use super::{
    DEFAULT_MAX_OBJECTS, Loader, LoaderConfig, Namers, START_RETRY_CAP, START_RETRY_FIRST, cut,
    prefetch, slow,
};
use crate::lanes::Gather;
use crate::lanes::LaneKey;
use crate::lanes::LaneLink;
use crate::refresh::PlaceMap;
use crate::round::Round;
use semaffore_core::DefaultSet;
use semaffore_core::Elapsed;
use semaffore_core::InProcess;
use semaffore_core::LoaderStats;
use semaffore_core::Registry;
use semaffore_core::ReloadedPlaces;
use semaffore_core::SegmentSetup;
use semaffore_core::SharedTracer;
use semaffore_core::SnapshotCache;
use semaffore_core::Source;
use semaffore_core::Status;
use semaffore_core::TimerWaiter;
use semaffore_core::Waiter;
use semaffore_eval::Clock;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

impl Loader {
    /// A loader of the connections `sources` (by connection name).
    #[must_use]
    pub fn new(
        cfg: LoaderConfig,
        sources: BTreeMap<String, Arc<dyn Source>>,
        registry: Arc<Registry>,
        status: Arc<Status>,
    ) -> Self {
        let count = cfg.set_sources.len();
        Self {
            cfg,
            sources,
            registry,
            status,
            parses: Arc::default(),
            set_files: SetFiles::default(),
            named_places: BTreeSet::new(),
            namers: Namers::default(),
            left_out_told: Arc::default(),
            objects: ObjectCache::default(),
            listed: HashMap::new(),
            spec_read: vec![false; count],
            stats: LoaderStats::default(),
            tracer: None,
            set_parsing: Offload::new(),
            flags_parsing: Offload::new(),
            segments_parsing: Offload::new(),
            segment_setup: None,
            max_objects: DEFAULT_MAX_OBJECTS,
            refused_span_headers: Arc::from([]),
            connections_declared: Arc::default(),
            cache: None,
            recording: false,
            restored: HashMap::new(),
            restored_records: HashMap::new(),
            unclaimed: HashMap::new(),
            told: Told::default(),
            problem_events: 0,
            pass: PassState::default(),
            round: Round::default(),
            folders: prefetch::Folders::default(),
            public_names: PublicNames::default(),
            reads: slow::Reads::default(),
            check_waiter: Arc::new(TimerWaiter),
            starting: cut::Starting::default(),
            start_timeout: None,
            start_clock: None,
            read_once: false,
            unread: Box::default(),
            started: None,
            causes: Vec::new(),
            clock: None,
            lost_files: Arc::default(),
            sets: Sets::default(),
            publishing: Publishing::default(),
            declared: HashMap::new(),
            place_map: None,
            in_process: None,
            reload: None,
        }
    }

    /// Split into one loader for each place, each with state of its own (semaphore: one lane for each place). The
    /// first is the place of the flag set `default`, then the sources in order; what they serve is merged in that
    /// order by the [`Gather`], whichever lane ends first.
    #[must_use]
    pub fn into_lanes(&self) -> (Arc<Gather>, Vec<Self>) {
        let count = self.cfg.set_sources.len();
        let mut configs = Vec::new();
        if let Some(default) = &self.cfg.default_set {
            configs.push((count, LaneKey::Default(default.clone())));
        }
        configs.extend(
            self.cfg
                .set_sources
                .iter()
                .enumerate()
                .map(|(place, spec)| (place, LaneKey::Source(spec.clone()))),
        );
        let order: Vec<(LaneKey, usize)> = configs
            .iter()
            .map(|(place, key)| (key.clone(), *place))
            .collect();
        let gather = Arc::new(
            Gather::new(
                Arc::clone(&self.registry),
                Arc::clone(&self.status),
                self.place_map.clone(),
                order,
            )
            .with_clock(self.clock.clone())
            .with_in_process(self.in_process.clone()),
        );
        let merge = Arc::downgrade(&gather);
        self.status.on_bound(move || {
            if let Some(gather) = merge.upgrade() {
                gather.cut_at_bound();
            }
        });
        let lanes = configs
            .into_iter()
            .map(|(place, key)| self.lane_of(key, place))
            .collect();
        (gather, lanes)
    }

    /// A loader of its own for the place `key`, with the sources, the tracer and the segments of this one.
    #[must_use]
    pub fn lane_of(&self, key: LaneKey, place: usize) -> Self {
        let cfg = match &key {
            LaneKey::Default(default) => LoaderConfig {
                unusable: self.cfg.unusable.clone(),
                set_sources: Vec::new(),
                default_set: Some(default.clone()),
            },
            LaneKey::Source(spec) => LoaderConfig {
                unusable: self.cfg.unusable.clone(),
                set_sources: vec![spec.clone()],
                default_set: None,
            },
        };
        let mut lane = Self::new(
            cfg,
            self.sources.clone(),
            Arc::clone(&self.registry),
            Arc::clone(&self.status),
        );
        lane.tracer.clone_from(&self.tracer);
        lane.parses = Arc::clone(&self.parses);
        lane.reads = self.reads.sibling();
        lane.start_timeout = self.start_timeout;
        lane.check_waiter = Arc::clone(&self.check_waiter);
        lane.namers = Arc::clone(&self.namers);
        lane.left_out_told = Arc::clone(&self.left_out_told);
        lane.max_objects = self.max_objects;
        lane.refused_span_headers = Arc::clone(&self.refused_span_headers);
        lane.connections_declared = Arc::clone(&self.connections_declared);
        lane.clock.clone_from(&self.clock);
        lane.segment_setup.clone_from(&self.segment_setup);
        lane.publishing.follow(LaneLink::new(key, place));
        lane.recording = self.recording;
        lane
    }

    /// Bound the wait of a pass for one object by `interval`, kept between 5 s and 30 s (semaphore `readBound`), as
    /// `waiter` measures it. A read that takes longer goes on, and the next pass takes its answer. The first pass
    /// before the start bound waits as long as its reads take; without this call every pass does.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use semaffore_loader::{Loader, LoaderConfig};
    /// use semaffore_core::TimerWaiter;
    /// use semaffore_core::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_read_bound(Arc::new(TimerWaiter), Duration::from_secs(10));
    /// # drop(loader);
    /// ```
    #[must_use]
    pub fn with_read_bound(mut self, waiter: Arc<dyn Waiter>, interval: Duration) -> Self {
        self.reads.set_bound(waiter, interval);
        self
    }

    /// The start of the relay ends after `timeout` (`startTimeout`). Until a place was read once, a failed pass is
    /// tried again soon, and a flag set file whose read hangs is left running early enough for the other flag sets to
    /// be read before the start ends. Without this call both wait as after the start.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use semaffore_loader::{Loader, LoaderConfig};
    /// use semaffore_core::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_start_timeout(Duration::from_secs(60));
    /// # drop(loader);
    /// ```
    ///
    /// The timeout only sizes the waits of the first passes ([`Loader::with_start_clock`] says how much of it has
    /// passed). The caller must
    /// end the start through the [`Status`] it gave [`Loader::new`]: [`Status::end_first_pull_at_bound`] when the time
    /// has passed, or, when something holds that back, [`Status::elapse_start_timeout`] and later
    /// [`Status::pass_start_deadline`]. Without it a read that hangs holds the first pass.
    #[must_use]
    pub const fn with_start_timeout(mut self, timeout: Duration) -> Self {
        self.start_timeout = Some(timeout);
        self
    }

    /// The time since the start of the relay: what of [`Loader::with_start_timeout`] is used up, which sizes the
    /// retries of the start. Without this call it is counted from when [`run_lanes`](crate::run_lanes) is called,
    /// before the restore of the cache directory.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{Monotonic, Registry, Status};
    /// use semaffore_loader::{Loader, LoaderConfig};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_start_clock(Arc::new(Monotonic::start()));
    /// # drop(loader);
    /// ```
    #[must_use]
    pub fn with_start_clock(mut self, since_start: Arc<dyn Elapsed>) -> Self {
        self.start_clock = Some(since_start);
        self
    }

    /// The longest wait that a store of this lane asked for and that still runs.
    pub(crate) fn asked_wait(&self) -> Option<semaffore_core::Asked> {
        self.cfg
            .set_sources
            .iter()
            .map(|place| &place.connection)
            .chain(self.named_places.iter().map(|(connection, _)| connection))
            .chain(self.cfg.default_set.iter().flat_map(|block| {
                block
                    .sources
                    .iter()
                    .map(|entry| entry.connection.as_ref().unwrap_or(&block.connection))
            }))
            .filter_map(|connection| self.sources.get(connection)?.asked_wait())
            .max_by_key(|asked| asked.left)
    }

    /// Whether a wait of `left` ends only after a start that still waits for this lane, `spent` of it gone.
    pub(crate) fn outlasts_start(&self, left: Duration, spent: Duration) -> bool {
        self.start_timeout
            .filter(|_| self.start_waits())
            .is_some_and(|timeout| left > timeout.saturating_sub(spent))
    }

    /// The end of the asked wait when the last pass failed for nothing else.
    pub(crate) fn held_only(&self) -> Option<jiff::Timestamp> {
        self.asked_wait()
            .filter(|_| !self.pass.failed_otherwise)
            .map(|asked| asked.until)
    }

    /// The connections of the places of this lane, for a log line.
    pub(crate) fn places_told(&self) -> String {
        let block = self.cfg.default_set.iter().map(|block| &block.connection);
        let mut names: Vec<&str> = self
            .cfg
            .set_sources
            .iter()
            .map(|place| &place.connection)
            .chain(block)
            .map(String::as_str)
            .collect();
        names.dedup();
        names.join(",")
    }

    /// Whether the start still waits for the first read of this lane.
    pub(super) fn start_waits(&self) -> bool {
        let unread = if self.cfg.set_sources.is_empty() {
            !self.read_once
        } else {
            self.spec_read.iter().any(|read| !read)
        };
        self.start_timeout.is_some() && unread && !self.status.start_deadline_passed()
    }

    /// The longest wait before the pass after `passes` of them while the start waits, `spent` of it gone (semaphore
    /// `startWait`): it doubles from one second up to 30 s and is at most half of what is left of `startTimeout`, so
    /// that a try remains before the start ends, but not under one second. `None` after the first read, and once
    /// `startTimeout` has elapsed: the schedule is then the only wait.
    pub(crate) fn start_retry(&self, passes: u32, unit: f64, spent: Duration) -> Option<Duration> {
        // `startTimeout` alone ends the retry: a connection that is waited for holds the start deadline back, and the
        // passes until then are still those of the start
        let waits = self.start_waits() && !self.status.start_timeout_elapsed();
        let timeout = self.start_timeout.filter(|_| waits)?;
        let left = timeout.checked_sub(spent).filter(|left| !left.is_zero())?;
        let cap = left
            .checked_div(2)?
            .max(START_RETRY_FIRST)
            .min(START_RETRY_CAP);
        let doubled = START_RETRY_FIRST.saturating_mul(1 << passes.saturating_sub(1).min(16));
        Some(
            doubled
                .min(cap)
                .mul_f64(unit.clamp(0.0, 1.0).mul_add(0.5, 0.5)),
        )
    }

    /// Read no further ahead of a pass while the answers it has not taken hold `max` bytes. Without this call that is
    /// 1 GiB, the byte budget of a source in semaphore. Only with [`Loader::with_read_bound`] is anything read ahead.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    ///
    /// use semaffore_loader::{Loader, LoaderConfig};
    /// use semaffore_core::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_read_ahead_bytes(64 << 20);
    /// # drop(loader);
    /// ```
    #[must_use]
    pub const fn with_read_ahead_bytes(mut self, max: u64) -> Self {
        self.reads.set_ahead_bytes(max);
        self
    }

    /// What [`Loader::check`] waits on when the request limit of a connection refuses it; a timer unless this is
    /// called.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    ///
    /// use semaffore_loader::{Loader, LoaderConfig};
    /// use semaffore_core::TimerWaiter;
    /// use semaffore_core::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_check_waiter(Arc::new(TimerWaiter));
    /// # drop(loader);
    /// ```
    #[must_use]
    pub fn with_check_waiter(mut self, waiter: Arc<dyn Waiter>) -> Self {
        self.check_waiter = waiter;
        self
    }

    /// Told when a read that a pass left running has ended.
    pub(crate) fn slow_read_ended(&self) -> Arc<tokio::sync::Notify> {
        self.reads.woken()
    }

    /// Say after each applied change how many flags of the changed flag sets the in-process providers are refused
    /// (`server.inProcessEvaluation`); without one nothing is said.
    #[must_use]
    pub fn with_in_process(mut self, in_process: Option<Arc<InProcess>>) -> Self {
        self.in_process = in_process;
        self
    }

    /// The clock that dates what `/info` reports about the passes; without one no time is reported.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock + Send + Sync>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Keep what is served in a cache directory: the run restores it before the first pass and saves it after changes.
    #[must_use]
    pub fn with_cache(mut self, cache: Box<dyn SnapshotCache>) -> Self {
        self.cache = Some(cache);
        self.recording = true;
        self
    }

    pub(crate) fn take_start_clock(&mut self) -> Option<Arc<dyn Elapsed>> {
        self.start_clock.take()
    }

    pub(crate) fn take_cache(&mut self) -> Option<Box<dyn SnapshotCache>> {
        self.cache.take()
    }

    pub(crate) fn state_parts(&self) -> (Arc<Registry>, Arc<Status>) {
        (Arc::clone(&self.registry), Arc::clone(&self.status))
    }

    /// Follow changed places while the lanes run (semaphore `Source.SetSources`, `Source.SetDefault`).
    #[must_use]
    pub fn with_reload(mut self, places: watch::Receiver<ReloadedPlaces>) -> Self {
        self.reload = Some(places);
        self
    }

    /// The changed places, once: the supervisor of the lanes takes them.
    pub const fn take_reload(&mut self) -> Option<watch::Receiver<ReloadedPlaces>> {
        self.reload.take()
    }

    /// Look at the flag set `default` as a reload defines it now. What the lane holds stays: the content that did not
    /// change is not read again, and the last good content stands in for a file that cannot be read.
    pub(crate) fn redefine(&mut self, default: DefaultSet) {
        if let Some(place) = self.lane_place() {
            self.publishing
                .follow(LaneLink::new(LaneKey::Default(default.clone()), place));
        }
        self.cfg.default_set = Some(default);
        // made for the definition before: a cut pass must not take it for the last full read
        self.publishing.forget_published();
    }

    /// The identity of the place a lane loader looks at, none for a loader that is not a lane.
    #[must_use]
    pub fn lane_key(&self) -> Option<&LaneKey> {
        self.publishing.lane().map(LaneLink::key)
    }

    /// Tell `map` where each flag set lives after every pass.
    #[must_use]
    pub fn with_place_map(mut self, map: Arc<PlaceMap>) -> Self {
        self.place_map = Some(map);
        self
    }

    /// The number of places: one for each set source, and one for the flag set `default`.
    #[must_use]
    pub const fn places(&self) -> usize {
        self.cfg.set_sources.len().saturating_add(1)
    }

    /// Leave out a flag whose `spanAttributes` names one of these request headers
    /// (`observability.tracing.spanAttributes.refusedHeaders`).
    #[must_use]
    pub fn with_refused_span_headers(mut self, names: &[String]) -> Self {
        self.refused_span_headers = names.into();
        self
    }

    /// The connections the bootstrap file declares. A flag set file that names another one is told by where it names
    /// it, never by the name; the connections the loader reads from are declared in any case.
    #[must_use]
    pub fn with_declared_connections(mut self, names: impl IntoIterator<Item = String>) -> Self {
        self.connections_declared = Arc::new(names.into_iter().collect());
        self
    }

    /// Is `name` a connection of the bootstrap file?
    pub(super) fn declares(&self, name: &str) -> bool {
        self.connections_declared.contains(name)
            || self.sources.contains_key(name)
            || self.cfg.unusable.contains_key(name)
    }

    /// Every name that [`Self::declares`], to hand to a blocking thread.
    pub(super) fn declared_names(&self) -> BTreeSet<String> {
        let declared = self.connections_declared.iter();
        let used = self.sources.keys().chain(self.cfg.unusable.keys());
        declared.chain(used).cloned().collect()
    }

    /// Take at most `max` flag set files from one place (`flagSets.maxObjects`); none keeps semaphore's default.
    #[must_use]
    pub fn with_max_objects(mut self, max: Option<usize>) -> Self {
        self.max_objects = max.unwrap_or(DEFAULT_MAX_OBJECTS);
        self
    }

    /// Start a background root span for each pass (`flagsource poll`).
    #[must_use]
    pub fn with_tracer(mut self, tracer: SharedTracer) -> Self {
        self.tracer = Some(tracer);
        self
    }

    /// Serve segments: the segments files named by flag set files are read through the sources, and the dynamic ones
    /// are answered by the stores of `setup`.
    #[must_use]
    pub fn with_segments(mut self, setup: SegmentSetup) -> Self {
        self.segment_setup = Some(setup);
        self
    }

    /// How many distinct query texts the loader holds a parsed query for. Flag sets with the same rule text share one
    /// parsed query. The text of a removed flag set is gone after the first pass that finds nothing holding it, which may
    /// be the pass after the one that saw the removal.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use semaffore_core::{Registry, Status};
    /// # use semaffore_loader::{Loader, LoaderConfig};
    /// let loader = Loader::new(
    ///     LoaderConfig::default(),
    ///     Default::default(),
    ///     Arc::new(Registry::default()),
    ///     Arc::new(Status::default()),
    /// );
    /// assert_eq!(loader.held_queries(), 0);
    /// ```
    #[must_use]
    pub fn held_queries(&self) -> usize {
        self.parses.queries().len()
    }

    /// The counters of the loader.
    #[must_use]
    pub fn stats(&self) -> LoaderStats {
        LoaderStats {
            documents_parsed: self
                .set_parsing
                .started()
                .saturating_add(self.flags_parsing.started())
                .saturating_add(self.segments_parsing.started()),
            flag_parses_held: self.parses.len(),
            set_files_held: self.set_files.len(),
            segment_providers_held: self.providers_held(),
            entry_lists_held: self.sets.all().map(|entry| entry.listed.len()).sum(),
            ..self.stats
        }
    }
}
