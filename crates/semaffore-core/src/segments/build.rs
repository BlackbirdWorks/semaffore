//! Segments made from the definitions of the segments files (port of semaphore's segment bindings).

use crate::InProcess;
use crate::store::Store;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use semaffore_config::{
    BreakerSettings, Layout, LruSettings, MissingKey, Mode, SegmentDefinition, SegmentOnError,
    SegmentsDocument,
};

use crate::poll::{TimerWaiter, Waiter};

use super::Guard;
use super::{
    BreakerTuning, DEFAULT_VERSION_INTERVAL, FileId, LookupSegment, LookupSpec, NameMap, Normalize,
    SegmentConflict, Segments, SnapshotSegment, SnapshotSpec, SnapshotVersion, StaticMembers,
    StoreCheck, Ticker, default_key, meta_key,
};
use crate::inprocess::Definition;

/// Default time a member answer is cached.
const DEFAULT_TTL: Duration = Duration::from_secs(30);
/// Default time a non-member answer is cached.
const DEFAULT_NEGATIVE_TTL: Duration = Duration::from_secs(5);
/// Default entries of a lookup cache.
const DEFAULT_ENTRIES: usize = 10_000;

/// Default bound of one lookup call (semaphore `resolver.DefaultCallTimeout`).
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(2);

/// How long after the bound a call is dropped. A store that knows the bound ends by itself at it and keeps the replies
/// it has; the drop is only for one that does not.
const BACKSTOP_MARGIN: Duration = Duration::from_millis(100);

/// The bounds of the lookup calls to a store.
///
/// The breaker, and the time of one call (`segments.resolver.callTimeout`). The connection's own `lookupTimeout`
/// still applies, so a call ends at the smaller of the two, as in semaphore. The store is given the same smaller value
/// as its own deadline, so that one silent node does not cost the replies of the others.
#[derive(Clone)]
pub struct CallBound {
    limit: Duration,
    waiter: Arc<dyn Waiter>,
    /// The settings of the default block, kept when it is off for a segment that turns its own breaker on.
    breaker: BreakerTuning,
    breaker_on: bool,
    concurrency: Option<NonZeroUsize>,
}

impl CallBound {
    /// The configured bound, or semaphore's default of 2 s; `waiter` says when it has passed.
    #[must_use]
    pub fn new(limit: Option<Duration>, waiter: Arc<dyn Waiter>) -> Self {
        Self {
            limit: limit.unwrap_or(DEFAULT_CALL_TIMEOUT),
            waiter,
            breaker: BreakerTuning::default(),
            breaker_on: true,
            concurrency: None,
        }
    }

    /// The breaker of the lookup segments, on with semaphore's defaults; `None` turns it off (`breaker.enabled: false`).
    #[must_use]
    pub const fn with_breaker(mut self, breaker: Option<BreakerTuning>) -> Self {
        self.breaker_on = breaker.is_some();
        if let Some(settings) = breaker {
            self.breaker = settings;
        }
        self
    }

    /// The most lookup calls that run at once on one connection (`segments.resolver.default.concurrency.limit`); `None`,
    /// the default, is no cap. A call over it is not queued: its lookups follow the `onError` of their segment.
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    /// use semaffore_core::CallBound;
    ///
    /// let bound = CallBound::default().with_concurrency(NonZeroUsize::new(64));
    /// ```
    #[must_use]
    pub const fn with_concurrency(mut self, limit: Option<NonZeroUsize>) -> Self {
        self.concurrency = limit;
        self
    }

    /// As `with_breaker(None)`, with the settings of the default block kept for a segment that turns its own on.
    ///
    /// ```
    /// use semaffore_core::{BreakerTuning, CallBound};
    ///
    /// let bound = CallBound::default().with_breaker_off(BreakerTuning::new(Some(3), None));
    /// ```
    #[must_use]
    pub const fn with_breaker_off(mut self, settings: BreakerTuning) -> Self {
        self.breaker = settings;
        self.breaker_on = false;
        self
    }

    /// The bound of one lookup call.
    ///
    /// ```
    /// use semaffore_core::{CallBound, DEFAULT_CALL_TIMEOUT};
    ///
    /// assert_eq!(CallBound::default().limit(), DEFAULT_CALL_TIMEOUT);
    /// ```
    #[must_use]
    pub const fn limit(&self) -> Duration {
        self.limit
    }

    /// The most lookup calls that run at once on one connection; `None` is no cap.
    ///
    /// ```
    /// use semaffore_core::CallBound;
    ///
    /// assert_eq!(CallBound::default().concurrency(), None);
    /// ```
    #[must_use]
    pub const fn concurrency(&self) -> Option<NonZeroUsize> {
        self.concurrency
    }

    /// The breaker in force for a segment whose definition writes `over`: each key left out is that of the default
    /// block. `None` is off. A count or a time of zero is refused with the segments file, as in the default block.
    ///
    /// ```
    /// use semaffore_core::{BreakerTuning, CallBound};
    ///
    /// assert_eq!(CallBound::default().breaker(None), Some(BreakerTuning::default()));
    /// ```
    #[must_use]
    pub fn breaker(&self, over: Option<BreakerSettings>) -> Option<BreakerTuning> {
        let on = over.and_then(|o| o.enabled).unwrap_or(self.breaker_on);
        on.then(|| {
            over.map_or(self.breaker, |o| {
                self.breaker
                    .overridden(o.failures, o.cooldown.map(semaffore_config::Duration::get))
            })
        })
    }

    /// What `call` answers, or `None` when the bound and its margin passed first; the call is then dropped.
    pub(super) async fn run<T>(&self, call: impl Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            out = call => Some(out),
            () = self.waiter.wait(self.limit.saturating_add(BACKSTOP_MARGIN)) => None,
        }
    }
}

impl Default for CallBound {
    fn default() -> Self {
        Self::new(None, Arc::new(TimerWaiter))
    }
}

impl std::fmt::Debug for CallBound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallBound")
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

/// A monotonic clock that starts when it is made.
#[derive(Debug, Clone, Copy)]
pub struct SystemTicker(Instant);

impl SystemTicker {
    /// A clock that starts now.
    #[must_use]
    pub fn start() -> Self {
        Self(Instant::now())
    }
}

impl Ticker for SystemTicker {
    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
}

/// What the segments of every flag set share: the stores of the connections, the cache defaults, the clock.
#[derive(Clone)]
pub struct SegmentSetup {
    /// The store of each connection, by connection name.
    pub stores: BTreeMap<String, Arc<dyn Store>>,
    /// The key prefix of each connection (`keyPrefix`), empty for the default.
    pub prefixes: BTreeMap<String, String>,
    /// The clock of the caches.
    pub clock: Arc<dyn Ticker>,
    /// The cache defaults of the bootstrap file (`segments.lru`).
    pub lru: Option<LruSettings>,
    /// Longest id (`segments.resolver.maxIdBytes`), 0 for the default.
    pub max_id: usize,
    /// How every dynamic segment normalises ids (`segments.resolver.default.normalize`); a definition has no setting of
    /// its own. A static segment (`members`) is matched as written.
    pub normalize: Normalize,
    /// The state of each connection, one for all flag sets (the denial of the metadata read, its wait).
    pub states: super::ConnStates,
    /// The bound of one lookup call.
    pub call: CallBound,
}

impl std::fmt::Debug for SegmentSetup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentSetup")
            .field("connections", &self.stores.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl Segments {
    /// Take the segments of each file from the binding of that file, which every flag set that lists the same file
    /// shares (semaphore keeps one state for each segments object): one held set, one cache of answers, one refresh and
    /// one store check, whatever the number of flag sets. `files` are in the order of their definitions: the first one
    /// that defines a name stands, and the others are [`Segments::conflicts`]. The same [`FileId`] is one file wherever it was parsed.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_config::SegmentsDocument;
    /// use semaffore_core::{CallBound, ConnStates, FileId, SegmentSetup, Store, SystemTicker};
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    /// let setup = SegmentSetup {
    ///     states: ConnStates::default(),
    ///     call: CallBound::default(),
    ///     stores: [("a".to_owned(), store)].into(),
    ///     prefixes: Default::default(),
    ///     clock: Arc::new(SystemTicker::start()),
    ///     lru: None,
    ///     max_id: 0,
    ///     normalize: semaffore_core::Normalize::None,
    /// };
    /// let body = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: a, mode: lookup}\n";
    /// let file = Arc::new(SegmentsDocument::from_yaml_noting(body).unwrap().0);
    /// let files = [(FileId::new("audiences", "beta.yaml", body.as_bytes()), Arc::clone(&file))];
    /// let segments = setup.build(&file.segments).checked_by_object(&setup, &files);
    /// assert_eq!(segments.checks_of("a").len(), 1);
    /// ```
    #[must_use]
    pub fn checked_by_object(
        mut self,
        setup: &SegmentSetup,
        files: &[(FileId, Arc<SegmentsDocument>)],
    ) -> Self {
        let (units, units_in_order) = self.units_of(setup, files);
        self.conflicts = conflicts(files);
        let one_at_a_time = self.states.adopting();
        // the file whose definition stands, for each name
        let standing: HashMap<&str, &FileId> = files
            .iter()
            .rev()
            .flat_map(|(id, file)| file.segments.iter().map(move |d| (d.name.as_str(), id)))
            .collect();
        // the files and connections whose store these segments use
        let mut used: HashSet<(&FileId, String)> = HashSet::new();
        for (name, id) in standing {
            if let Some(unit) = units.get(id) {
                let own = (&mut self.statics, &mut self.lookups, &mut self.snapshots);
                take_shared(own, name, id, unit, &mut used);
            }
        }
        drop(one_at_a_time);
        for (id, unit) in units_in_order {
            let checks = unit.checks.iter();
            self.checks.extend(
                checks
                    .filter(|check| used.contains(&(id, check.connection.clone())))
                    .cloned(),
            );
        }
        self
    }

    /// The unit of each file, each made or taken once, and in the order of the files; `self` holds every one.
    fn units_of<'f>(
        &mut self,
        setup: &SegmentSetup,
        files: &'f [(FileId, Arc<SegmentsDocument>)],
    ) -> (HashMap<&'f FileId, Arc<Self>>, Units<'f>) {
        let mut units: HashMap<&FileId, Arc<Self>> = HashMap::new();
        let mut units_in_order = Vec::new();
        for (id, file) in files {
            if units.contains_key(id) {
                continue;
            }
            let unit = self.states.unit(id, |earlier| {
                let mut unit = setup.unit(id, file);
                if let Some(earlier) = earlier {
                    unit.keep_state(&earlier);
                }
                unit
            });
            units_in_order.push((id, Arc::clone(&unit)));
            self.units.push(Arc::clone(&unit));
            units.insert(id, unit);
        }
        (units, units_in_order)
    }
}

/// The definitions of `files` that [`effective`] leaves out: each name with the file that stands and the one skipped.
/// A file listed twice is one file.
fn conflicts(files: &[(FileId, Arc<SegmentsDocument>)]) -> Vec<SegmentConflict> {
    let mut read = HashSet::new();
    let mut standing: HashMap<&str, &FileId> = HashMap::new();
    let mut skipped = BTreeSet::new();
    for (id, file) in files.iter().filter(|(id, _)| read.insert(id)) {
        for definition in &file.segments {
            if let Some(kept) = standing.get(definition.name.as_str()) {
                skipped.insert(SegmentConflict {
                    name: definition.name.clone(),
                    kept: kept.label(),
                    skipped: id.label(),
                });
            } else {
                standing.insert(&definition.name, id);
            }
        }
    }
    skipped.into_iter().collect()
}

impl SegmentSetup {
    /// The segments of a set of definitions; the first definition of a name stands.
    #[must_use]
    pub fn build(&self, definitions: &[SegmentDefinition]) -> Segments {
        let effective = Segments::effective(definitions);
        let mut segments = self.bind(&effective);
        for def in effective.into_values() {
            segments.definitions.insert(
                Arc::from(def.name.as_str()),
                Definition {
                    hash: InProcess::definition_hash(def),
                    mode: def
                        .connection
                        .is_some()
                        .then(|| def.mode.unwrap_or(Mode::Snapshot)),
                },
            );
        }
        segments
    }

    /// Build segments directly from shared file units, without creating throwaway dynamic caches for definitions
    /// that [`Segments::checked_by_object`] replaces immediately.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_config::SegmentsDocument;
    /// use semaffore_core::{CallBound, ConnStates, FileId, SegmentSetup, Store, SystemTicker};
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    /// let setup = SegmentSetup {
    ///     states: ConnStates::default(),
    ///     call: CallBound::default(),
    ///     stores: [("a".to_owned(), store)].into(),
    ///     prefixes: Default::default(),
    ///     clock: Arc::new(SystemTicker::start()),
    ///     lru: None,
    ///     max_id: 0,
    ///     normalize: semaffore_core::Normalize::None,
    /// };
    /// let body = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: a, mode: lookup}\n";
    /// let file = Arc::new(SegmentsDocument::from_yaml_noting(body).unwrap().0);
    /// let files = [(FileId::new("audiences", "beta.yaml", body.as_bytes()), file)];
    /// let segments = setup.build_by_object(&files);
    /// assert_eq!(segments.checks_of("a").len(), 1);
    /// ```
    #[must_use]
    pub fn build_by_object(&self, files: &[(FileId, Arc<SegmentsDocument>)]) -> Segments {
        let mut effective: BTreeMap<&str, &SegmentDefinition> = BTreeMap::new();
        for def in files.iter().flat_map(|(_, doc)| doc.segments.iter()) {
            effective.entry(def.name.as_str()).or_insert(def);
        }
        let mut segments = Segments::new(Arc::clone(&self.clock), self.max_id);
        segments.set_states(self.states.clone());
        segments.set_call_bound(self.call.clone());
        for (name, store) in &self.stores {
            segments.add_store(name, Arc::clone(store));
        }
        for def in effective.into_values() {
            let (Some(connection), None) = (&def.connection, &def.members) else {
                segments.add_static(&def.name, def.static_members().cloned());
                record_definition(&mut segments, def);
                continue;
            };
            if !self.serves_dynamic(connection) {
                segments.add_rejected(&def.name, connection);
            }
            record_definition(&mut segments, def);
        }
        segments.checked_by_object(self, files)
    }

    /// Whether the definitions of `connection` can be served.
    ///
    /// # Examples
    ///
    /// ```
    /// assert!(!semaffore_testhelpers::segment_setup().serves_dynamic("audiences"));
    /// ```
    #[must_use]
    pub fn serves_dynamic(&self, connection: &str) -> bool {
        self.stores.contains_key(connection)
    }

    /// The binding of one segments file: its segments and the check of its store on each connection.
    fn unit(&self, id: &FileId, file: &SegmentsDocument) -> Segments {
        // only the reads are wanted: `build` of the whole has hashed the definitions
        let mut stored = Segments::effective(&file.segments);
        stored.retain(|_, def| def.connection.is_some() && def.members.is_none());
        let mut unit = self.bind(&stored);
        for snap in unit.snapshots.values_mut().filter_map(Arc::get_mut) {
            snap.file = Some(id.clone());
        }
        unit.checks = unit
            .plans()
            .into_iter()
            .map(|(connection, plan)| StoreCheck {
                connection: connection.to_owned(),
                plan,
                probe: Arc::default(),
                file: Some(id.clone()),
            })
            .collect();
        unit.shared = true;
        unit
    }

    /// The members and the store reads of the definitions, without what tells one definition from another.
    fn bind(&self, effective: &BTreeMap<&str, &SegmentDefinition>) -> Segments {
        let mut segments = Segments::new(Arc::clone(&self.clock), self.max_id);
        segments.set_states(self.states.clone());
        segments.set_call_bound(self.call.clone());
        for (name, store) in &self.stores {
            segments.add_store(name, Arc::clone(store));
        }
        for def in effective.values() {
            self.add(&mut segments, def);
        }
        segments
    }

    fn add(&self, segments: &mut Segments, def: &SegmentDefinition) {
        let (Some(connection), None) = (&def.connection, &def.members) else {
            segments.add_static(&def.name, def.static_members().cloned());
            return;
        };
        // `segmentruntime.CheckDynamic`: a definition whose connection is not there is not served at all, so its
        // `onError` says nothing; the loader warns of it
        if !self.serves_dynamic(connection) {
            segments.add_rejected(&def.name, connection);
            return;
        }
        let layout = def.layout.unwrap_or(Layout::Set);
        let prefix = self.prefixes.get(connection).map_or("", String::as_str);
        let key = def
            .key
            .clone()
            .unwrap_or_else(|| default_key(prefix, &def.name, layout));
        let missing = def.missing_key.unwrap_or(MissingKey::NotMember);
        let on_error = def.on_error.unwrap_or(SegmentOnError::NotMember);
        // a segment that declares no interval gets the default; the document reader checked the bounds
        let interval = def
            .version
            .as_ref()
            .and_then(|v| v.interval.as_deref())
            .and_then(|text| text.parse::<semaffore_config::Duration>().ok())
            .map_or(DEFAULT_VERSION_INTERVAL, semaffore_config::Duration::get);
        match def.mode.unwrap_or(Mode::Snapshot) {
            Mode::Snapshot => {
                let version = match &def.version {
                    Some(v) if v.key.is_some() => {
                        SnapshotVersion::Key(v.key.clone().unwrap_or_default())
                    }
                    Some(v) if v.value.is_some() => SnapshotVersion::Fixed,
                    _ => SnapshotVersion::Always,
                };
                segments.add_defined_snapshot(
                    &def.name,
                    snapshot_identity(def, missing, layout),
                    SnapshotSpec {
                        connection: connection.clone(),
                        key,
                        missing,
                        on_error,
                        normalize: self.normalize,
                        version,
                        // read whatever the version is, for the format and the writer's settings (semaphore
                        // `metaKeyOf`)
                        meta_key: Some(meta_key(prefix, &def.name)),
                        interval,
                    },
                );
            }
            Mode::Lookup => {
                let own = def.lru;
                let base = self.lru;
                let ttl = own
                    .and_then(|l| l.ttl)
                    .or_else(|| base.and_then(|l| l.ttl))
                    .map_or(DEFAULT_TTL, semaffore_config::Duration::get);
                let negative_ttl = own
                    .and_then(|l| l.negative_ttl)
                    .or_else(|| base.and_then(|l| l.negative_ttl))
                    .map_or(DEFAULT_NEGATIVE_TTL, semaffore_config::Duration::get);
                let entries = own
                    .and_then(|l| l.max_entries)
                    .or_else(|| base.and_then(|l| l.max_entries))
                    .and_then(|n| usize::try_from(n).ok())
                    .unwrap_or(DEFAULT_ENTRIES);
                let enabled = own.and_then(|l| l.enabled).unwrap_or(true);
                let hold = own.and_then(|l| l.hold).unwrap_or(true);
                // a segment that declares a version keeps it; the format of its set is read all the same (semaphore reads
                // every segment's metadata)
                let declares = def
                    .version
                    .as_ref()
                    .is_some_and(|v| v.key.is_some() || v.value.is_some());
                segments.insert_lookup(
                    &def.name,
                    Guard {
                        breaker: self.call.breaker(def.breaker),
                        definition: Some(identity(def, missing, layout)),
                    },
                    LookupSpec {
                        connection: connection.clone(),
                        layout,
                        key,
                        missing,
                        on_error,
                        normalize: self.normalize,
                        ttl,
                        negative_ttl,
                        max_entries: if enabled { entries } else { 0 },
                        hold,
                        meta_key: Some(meta_key(prefix, &def.name)),
                        version_key: def
                            .version
                            .as_ref()
                            .and_then(|v| v.key.clone())
                            .filter(|_| enabled && entries > 0),
                        interval,
                    },
                    declares,
                );
            }
        }
    }
}

/// What a reload compares of a definition to keep the state of a lookup segment (semaphore `defIdentity`): all of
/// it but the name and `onError`, with a missing key and a layout left out read as what applies. The `breaker` block is
/// compared by the settings in force.
fn identity(def: &SegmentDefinition, missing: MissingKey, layout: Layout) -> SegmentDefinition {
    let mut same = def.clone();
    same.name.clear();
    same.on_error = None;
    same.missing_key = Some(missing);
    same.layout = Some(layout);
    same.breaker = None;
    same
}

impl Segments {
    /// A snapshot segment that a definition wrote, with what a reload compares to keep its set.
    fn add_defined_snapshot(
        &mut self,
        name: &str,
        definition: SegmentDefinition,
        spec: SnapshotSpec,
    ) {
        self.add_snapshot(name, spec);
        if let Some(snap) = self.snapshots.get_mut(name).and_then(Arc::get_mut) {
            snap.definition = Some(definition);
        }
    }
}

/// As [`identity`], for a snapshot segment: an omitted mode is the one written out, and the interval of the version
/// does not count (semaphore `defIdentity`).
fn snapshot_identity(
    def: &SegmentDefinition,
    missing: MissingKey,
    layout: Layout,
) -> SegmentDefinition {
    let mut same = identity(def, missing, layout);
    same.mode = Some(Mode::Snapshot);
    if let Some(version) = &mut same.version {
        version.interval = None;
    }
    same
}

/// The unit of each file, in the order of the files.
type Units<'f> = Vec<(&'f FileId, Arc<Segments>)>;

/// The maps of the segments of a flag set that are shared by file.
type OwnMaps<'m> = (
    &'m mut NameMap<Arc<StaticMembers>>,
    &'m mut NameMap<Arc<LookupSegment>>,
    &'m mut NameMap<Arc<SnapshotSegment>>,
);

fn record_definition(segments: &mut Segments, def: &SegmentDefinition) {
    segments.definitions.insert(
        Arc::from(def.name.as_str()),
        Definition {
            hash: InProcess::definition_hash(def),
            mode: def
                .connection
                .is_some()
                .then(|| def.mode.unwrap_or(Mode::Snapshot)),
        },
    );
}

/// Put what the unit of the file `id` holds for `name` in the place of what the flag set made, and note in `used` the
/// connection whose store that uses.
fn take_shared<'f>(
    (statics, lookups, snapshots): OwnMaps<'_>,
    name: &str,
    id: &'f FileId,
    unit: &Segments,
    used: &mut HashSet<(&'f FileId, String)>,
) {
    if let Some((key, shared)) = unit.lookups.get_key_value(name) {
        // no flag set holds it: nothing read before stands
        if Arc::strong_count(shared) == 1 {
            unit.forget(name);
        }
        used.insert((id, shared.spec.connection.clone()));
        shared.taken.store(true, Ordering::Release);
        lookups.insert(Arc::clone(key), Arc::clone(shared));
    }
    if let Some((key, shared)) = unit.snapshots.get_key_value(name) {
        // a set kept from the earlier content stands for the first flag set that takes it
        if Arc::strong_count(shared) == 1 && !shared.carried.swap(false, Ordering::AcqRel) {
            unit.forget(name);
        }
        used.insert((id, shared.spec.connection.clone()));
        shared.taken.store(true, Ordering::Release);
        snapshots.insert(Arc::clone(key), Arc::clone(shared));
    }
    if let Some(own) = statics.get_mut(name) {
        let mut shared = unit.shared_statics.lock();
        if let Some(set) = shared.get(name).and_then(Weak::upgrade) {
            *own = set;
        } else {
            shared.insert(name.to_owned(), Arc::downgrade(own));
        }
    }
}
