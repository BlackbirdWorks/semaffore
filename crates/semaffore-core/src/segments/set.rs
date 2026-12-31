//! [`Segments`]: how they are made, checked and released.

use super::build::CallBound;
use super::lru::ShardedLru;
use super::meta::ConnStates;
use super::{
    DEFAULT_MAX_ID_BYTES, Guard, Kept, LookupSegment, LookupSpec, MetaTable, NameMap, OversizeLog,
    PassLine, PassLines, Probe, Segments, SnapshotSegment, SnapshotVersion, StaticMembers,
    StoreCheck, Ticker, lock, meta,
};
use crate::TimerWaiter;
use crate::Waiter;
use crate::inprocess::Definition;
use crate::store::DialState;
use crate::store::InitError;
use crate::store::ProbePlan;
use crate::store::ProbeSegment;
use crate::store::Store;
use crate::trace::SharedTracer;
use arc_swap::ArcSwap;
use semaffore_breaker::Breaker;
use semaffore_config::Layout;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::hash::RandomState;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

impl Segments {
    /// Segments with no member: nothing is defined.
    #[must_use]
    pub fn new(clock: Arc<dyn Ticker>, max_id: usize) -> Self {
        Self {
            definitions: NameMap::default(),
            statics: NameMap::default(),
            rejected: BTreeMap::new(),
            lookups: NameMap::default(),
            snapshots: NameMap::default(),
            units: Vec::new(),
            shared_statics: Mutex::default(),
            shared: false,
            conflicts: Vec::new(),
            followed_first: AtomicBool::new(false),
            hold_failing: Mutex::default(),
            stores: HashMap::new(),
            clock,
            waiter: Arc::new(TimerWaiter),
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

    /// Take the bound of a read of a whole set from `waiter`, not from a timer.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker, TimerWaiter};
    ///
    /// let mut segments = Segments::new(Arc::new(SystemTicker::start()), 100);
    /// segments.set_waiter(Arc::new(TimerWaiter));
    /// ```
    pub fn set_waiter(&mut self, waiter: Arc<dyn Waiter>) {
        self.waiter = waiter;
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
        let members = StaticMembers::new(members.into_iter().collect());
        self.statics.insert(name.to_owned(), Arc::new(members));
    }

    /// The digest of the members of the static segment `name`; none when the segment is not static.
    pub(crate) fn static_digest(&self, name: &str) -> Option<&[u8; 32]> {
        self.statics.get(name).map(|members| &members.digest)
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
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Arc::new(Segments::new(Arc::new(SystemTicker::start()), 256));
    /// assert!(Arc::ptr_eq(&segments.bindings()[0], &segments));
    /// ```
    #[must_use]
    pub fn bindings(self: &Arc<Self>) -> &[Arc<Self>] {
        if self.units.is_empty() {
            std::slice::from_ref(self)
        } else {
            &self.units
        }
    }

    /// The lookup segments the background work is for: in a binding of a file, those that a flag set holds. A
    /// definition that every flag set skips, for an earlier one of its name, costs no store command and holds nothing.
    pub(super) fn used_lookups(&self) -> impl Iterator<Item = (&String, &Arc<LookupSegment>)> {
        self.lookups
            .iter()
            .filter(|(_, seg)| !self.shared || Arc::strong_count(seg) > 1)
    }

    /// The snapshot segments, as [`Segments::used_lookups`].
    pub(super) fn used_snapshots(&self) -> impl Iterator<Item = (&String, &Arc<SnapshotSegment>)> {
        self.snapshots
            .iter()
            .filter(|(_, snap)| !self.shared || Arc::strong_count(snap) > 1)
    }

    /// Forget what was read for the segments of this binding that no flag set holds any more.
    ///
    /// The watcher does it, and never the drop of a flag set's segments: a request can be their last holder, and it
    /// takes no lock. The counts only fall while the lock is held, so a segment that two holders leave at once is seen
    /// here at the latest.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// // segments that no file made hold what they read for as long as they live
    /// segments.release_unheld();
    /// assert!(segments.checks_of("audiences").is_empty());
    /// ```
    pub fn release_unheld(&self) {
        if !self.shared {
            return;
        }
        let _one_at_a_time = self.states.adopting();
        for (name, seg) in &self.lookups {
            if Arc::strong_count(seg) > 1 {
                continue;
            }
            let taken = seg.taken.swap(false, Ordering::AcqRel);
            // what was kept from an earlier content is left once no segment that shares it is held either
            let left = !seg.in_use() && seg.inherited.swap(false, Ordering::AcqRel);
            if taken || left {
                self.forget(name);
            }
        }
        for (name, snap) in &self.snapshots {
            if Arc::strong_count(snap) > 1 {
                continue;
            }
            let taken = snap.taken.swap(false, Ordering::AcqRel);
            let left = !snap.in_use() && snap.inherited.swap(false, Ordering::AcqRel);
            if taken || left {
                self.forget(name);
            }
        }
    }

    /// Forget all that was read for the segment `name` of this binding, which no flag set holds: a flag set that
    /// takes it later loads it, and its store is checked for it.
    pub(super) fn forget(&self, name: &str) {
        let mut connection = None;
        if let Some(seg) = self.lookups.get(name) {
            connection = Some(seg.spec.connection.as_str());
            // what another content's segment still answers from stays
            if !seg.in_use() {
                *lock(&seg.followed) = None;
                let mut due = lock(&seg.hold_due);
                seg.unsupported.store(false, Ordering::Release);
                seg.epoch.fetch_add(1, Ordering::AcqRel);
                seg.cache.clear();
                seg.held.store(Arc::new(None));
                *due = None;
            }
        }
        if let Some(snap) = self.snapshots.get(name) {
            connection = Some(snap.spec.connection.as_str());
            snap.carried.store(false, Ordering::Release);
            *lock(&snap.said) = None;
            // what another content's segment still answers from stays
            if !snap.in_use() {
                snap.set.clear();
            }
        }
        let Some(connection) = connection else {
            return;
        };
        if self.snapshots.get(name).is_some_and(|snap| !snap.in_use()) {
            self.set_unsupported(name, false);
        }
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
    pub(super) fn plans(&self) -> HashMap<&str, ProbePlan> {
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
                    hold: lookup.holds(),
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
                    hold: false,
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
    /// use semaffore_core::{Segments, SystemTicker};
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

    /// [`Segments::ask_store`] as the lines the watcher writes, added to `lines`.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{PassLines, Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// let mut lines = PassLines::default();
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// segments.check_lines("audiences", Vec::new(), None, &mut lines).await;
    /// # });
    /// assert!(lines.is_empty());
    /// ```
    pub async fn check_lines(
        &self,
        connection: &str,
        checks: Vec<StoreCheck>,
        tracer: Option<&SharedTracer>,
        lines: &mut PassLines,
    ) {
        let failed = self.ask_store(connection, checks, tracer).await;
        let kind = self
            .stores
            .get(connection)
            .map_or("custom", |store| store.kind());
        lines
            .0
            .extend(failed.into_iter().map(|error| PassLine::Check(kind, error)));
    }

    /// Asks the store of `connection` what `checks` need, unless that passed before. `checks` are of this connection:
    /// those of [`Segments::watch_probe`], which are due, or all of [`Segments::checks_of`].
    ///
    /// Returns the failures that were not returned last time. A `segments store check` root span covers it when the
    /// store is asked (semaphore `segBinding.probe`).
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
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
    pub(super) fn note_probe(
        probe: &mut Probe,
        answer: Result<(), InitError>,
    ) -> Option<InitError> {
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
        let declares_version = spec.version_key.is_some();
        let guard = Guard {
            breaker: self.call.breaker(None),
            definition: None,
        };
        self.insert_lookup(name, guard, spec, declares_version);
    }

    pub(super) fn insert_lookup(
        &mut self,
        name: &str,
        Guard {
            breaker,
            definition,
        }: Guard,
        spec: LookupSpec,
        declares_version: bool,
    ) {
        let cache = ShardedLru::new(spec.max_entries, spec.shards);
        let state = self.states.of(&spec.connection);
        self.lookups.insert(
            name.to_owned(),
            Arc::new(LookupSegment {
                state,
                breaker: breaker.map(Breaker::new).map(Arc::new),
                definition,
                // a segment with no cache still coalesces its lookups
                flights: Arc::default(),
                spec,
                declares_version,
                kept: Arc::new(Kept {
                    cache,
                    held: ArcSwap::from_pointee(None),
                    unsupported: AtomicBool::new(false),
                    hold_due: Mutex::new(None),
                    followed: Mutex::new(None),
                    epoch: AtomicU64::new(0),
                    absent: AtomicBool::new(false),
                    oversize: OversizeLog::default(),
                    sharers: Mutex::default(),
                }),
                taken: AtomicBool::new(false),
                inherited: AtomicBool::new(false),
            }),
        );
    }

    /// A lookup segment of a new content of a segments file keeps the state of the one of the `earlier` content when
    /// its definition is unchanged, so a reload that changes one segment leaves the others as they are (semaphore
    /// `resolver.PrepareReconfigure`): the cached answers, the held set and the version, while a flag set holds the
    /// earlier one, and the breaker, while its settings are unchanged too; the calls in flight need both. The two
    /// share them: a call that is still out on the earlier one settles the breaker, a probe included, and the holder
    /// reads the set once for both.
    pub(super) fn keep_state(&mut self, earlier: &Self) {
        self.keep_sets(earlier);
        for (name, seg) in &mut self.lookups {
            let Some(old) = earlier.lookups.get(name) else {
                continue;
            };
            // what no flag set holds was not kept fresh
            let held = Arc::strong_count(old) > 1;
            let Some(new) = Arc::get_mut(seg).filter(|new| new.definition == old.definition) else {
                continue;
            };
            if old.breaker.as_ref().map(|b| b.tuning()) == new.breaker.as_ref().map(|b| b.tuning())
            {
                new.breaker.clone_from(&old.breaker);
                if held {
                    new.flights = Arc::clone(&old.flights);
                }
            }
            if held {
                new.kept = Arc::clone(&old.kept);
                *new.inherited.get_mut() = true;
                let mut sharers = lock(&old.kept.sharers);
                sharers.retain(|s| {
                    s.strong_count() > 0 && !std::ptr::eq(s.as_ptr(), Arc::as_ptr(old))
                });
                sharers.push(Arc::downgrade(old));
                sharers.push(Arc::downgrade(seg));
            }
        }
    }

    /// The snapshot part of [`Segments::keep_state`] (semaphore `carryOf`): an unchanged definition that a flag set
    /// holds shares the set and the version with the earlier content, so the store is asked for them once.
    pub(super) fn keep_sets(&mut self, earlier: &Self) {
        let told = self
            .watch
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (name, snap) in &mut self.snapshots {
            let held = earlier.snapshots.get(name);
            let Some(held) = held.filter(|old| Arc::strong_count(old) > 1) else {
                continue;
            };
            let Some(new) = Arc::get_mut(snap).filter(|new| new.definition == held.definition)
            else {
                continue;
            };
            new.set = Arc::clone(&held.set);
            *new.inherited.get_mut() = true;
            // one that never loaded stands too: `forget` would erase the failure class that is kept below
            *new.carried.get_mut() = true;
            if new.loaded.load(Ordering::Acquire) {
                *new.taken.get_mut() = true;
            }
            // semaphore `takeHolder`: the failure that the set was last told of stays told
            let connection = &new.spec.connection;
            let class = lock(&earlier.watch)
                .get(connection)
                .and_then(|watch| watch.classes.get(name).copied());
            if let Some(class) = class {
                let watch = told.entry(connection.clone()).or_default();
                watch.classes.insert(name.clone(), class);
            }
            let mut sharers = lock(&held.set.sharers);
            sharers
                .retain(|s| s.strong_count() > 0 && !std::ptr::eq(s.as_ptr(), Arc::as_ptr(held)));
            sharers.push(Arc::downgrade(held));
            sharers.push(Arc::downgrade(snap));
        }
    }
}
