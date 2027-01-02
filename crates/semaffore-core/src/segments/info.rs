//! What `GET /info` says of the dynamic segments: plain reads of what is held, no call to a store.

use super::meta::{StoreCalls, UNKNOWN_REASONS};
use crate::store::{Members, MetaFault};
use std::borrow::Borrow;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use super::{
    Breaker, BreakerState, BreakerTuning, ConnState, FileId, LookupSegment, MetaStatus,
    SegmentConflict, Segments, SettingMismatch, SnapshotSegment, SnapshotVersion,
};

/// Where the version of a snapshot segment comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionSource {
    /// Nothing versions it: it is read in full at every refresh.
    Unversioned,
    /// The version key of its definition.
    Key,
    /// The metadata of the segment writer.
    Sdk,
}

/// One snapshot segment, or one lookup segment with metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotState {
    /// The segment.
    pub name: String,
    /// Where its version comes from.
    pub source: VersionSource,
    /// The metadata of the segment writer as last read, whatever the version comes from.
    pub meta: Option<MetaStatus>,
    /// The writer settings that differ from the relay's.
    pub mismatches: Vec<SettingMismatch>,
    /// The format of its metadata when it is not read, and whether the last read failed.
    pub unsupported: Option<(String, bool, bool)>,
    /// Why its metadata cannot be used; it is then read as a segment with none.
    pub fault: Option<MetaFault>,
}

/// The served dynamic segments of one flag set by state (semaphore `View.Health` and `SnapshotStatus`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SegmentStates {
    /// Segments whose store answers.
    pub healthy: usize,
    /// Segments whose store failed last, or whose breaker is open.
    pub store_error: usize,
    /// The snapshot segments, by name.
    pub snapshots: Vec<SnapshotState>,
    /// The lookup segments that have metadata of the segment writer, or metadata that is not read, by name.
    pub lookups: Vec<SnapshotState>,
    /// The later definitions of a name that are not loaded.
    pub conflicts: Vec<SegmentConflict>,
}

/// The held sets of one connection by state (semaphore `ConnectionSnapshots`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeldSets {
    /// Held and current.
    pub loaded: usize,
    /// Held after a refresh failed.
    pub stale: usize,
    /// The store does not have them.
    pub missing: usize,
    /// No set yet.
    pub never_loaded: usize,
    /// Members held, all sets together.
    pub members: usize,
}

/// The answers that the cache of one lookup segment holds (semaphore `SegmentLookupState.Entries`).
///
/// ```
/// use semaffore_core::LookupEntries;
///
/// let seg = LookupEntries { connection: "v".to_owned(), name: "beta".to_owned(), entries: 2, breaker: None };
/// assert_eq!(seg.entries, 2);
/// ```
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LookupEntries {
    /// The connection of the segment.
    pub connection: String,
    /// The segment.
    pub name: String,
    /// Cached answers.
    pub entries: usize,
    /// The settings of its breaker in force; `None` with the breaker off.
    pub breaker: Option<BreakerTuning>,
}

/// What the flag sets share of the dynamic segments: one binding for each segments file and connection, counted once
/// however many flag sets use it (semaphore `Bindings`).
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{Bindings, Segments, SystemTicker};
///
/// let mut bindings = Bindings::default();
/// bindings.add(&Segments::new(Arc::new(SystemTicker::start()), 256));
/// assert_eq!((bindings.live(), bindings.snapshots().len()), (0, 0));
/// ```
#[derive(Debug, Default)]
pub struct Bindings {
    live: HashSet<(Option<FileId>, String)>,
    /// The snapshot sets that are in `snapshots`, by address.
    counted: HashSet<usize>,
    snapshots: BTreeMap<String, HeldSets>,
    /// What was already counted, by address. A lookup set and a snapshot that flag sets share is one segment, whatever
    /// it holds by now; the members of a snapshot are also one set for the contents of a file that share them.
    sampled: HashSet<usize>,
    /// The caches that have a row.
    listed: HashSet<(usize, usize)>,
    held_members: usize,
    lookups: Vec<LookupEntries>,
}

impl Bindings {
    /// Add the segments of one flag set.
    pub fn add(&mut self, segments: &Segments) {
        self.live.extend(
            segments
                .checks
                .iter()
                .map(|check| (check.file.clone(), check.connection.clone())),
        );
        for holder in holders(segments) {
            self.list_lookups(holder);
            self.sample(holder);
        }
        for snap in segments.snapshots.values() {
            // by the set held: the bindings of an earlier and a new content of a file share one (semaphore `Bindings`)
            if self.counted.insert(Arc::as_ptr(&snap.set).addr()) {
                let into = self.snapshots.entry(snap.spec.connection.clone());
                snap.count(into.or_default());
            }
        }
    }

    /// A row for each lookup cache of `holder` that has none yet.
    fn list_lookups(&mut self, holder: &Segments) {
        for (name, seg) in loaded_lookups(holder) {
            // two contents of a file that share a cache and a breaker are one row
            let breaker = seg.breaker.as_ref().map_or(0, |b| Arc::as_ptr(b).addr());
            if self.listed.insert((Arc::as_ptr(&seg.kept).addr(), breaker)) {
                self.lookups.push(LookupEntries {
                    connection: seg.spec.connection.clone(),
                    name: name.to_string(),
                    entries: seg.cache.len(),
                    breaker: seg.breaker.as_ref().map(|b| b.tuning()),
                });
            }
        }
    }

    /// Count the members of `holder` that were not counted yet.
    fn sample(&mut self, holder: &Segments) {
        for seg in holder.lookups.values() {
            if self.sampled.insert(Arc::as_ptr(&seg.kept).addr())
                && let Some(held) = (**seg.held.load()).as_ref()
            {
                self.held_members = self.held_members.saturating_add(held.members.len());
            }
        }
        for snap in holder.snapshots.values() {
            // by the segment, which a refresh between two flag sets may have handed other members, and then by the
            // members held: the old and the new content of a file share a set that did not change
            let members = snap.members.load();
            if let Some(set) = (**members).as_ref()
                && self.sampled.insert(Arc::as_ptr(snap).addr())
                && self.sampled.insert(Arc::as_ptr(&members).addr())
            {
                self.held_members = self.held_members.saturating_add(set.len());
            }
        }
    }

    /// The members of the segments written in their files that the flag sets of `segments` hold in memory, one set
    /// counted once however many of them use it. Not part of [`Bindings::add`]: nothing serves it.
    #[must_use]
    pub fn static_members<'a>(segments: impl IntoIterator<Item = &'a Segments>) -> usize {
        let mut counted = HashSet::new();
        let mut members = 0_usize;
        for flag_set in segments {
            let mut written: Vec<Arc<super::StaticMembers>> =
                flag_set.statics.values().cloned().collect();
            for unit in &flag_set.units {
                let shared = unit.shared_statics.lock();
                written.extend(shared.values().filter_map(Weak::upgrade));
            }
            for set in written {
                if counted.insert(Arc::as_ptr(&set).addr()) {
                    members = members.saturating_add(set.len());
                }
            }
        }
        members
    }

    /// The members held in memory by lookup sets and snapshots, each segment counted once however many flag sets use
    /// it.
    #[must_use]
    pub const fn held_members(&self) -> usize {
        self.held_members
    }

    /// How many sets of snapshot segments the flag sets of `segments` hold in memory: one for each loaded segment,
    /// more while something keeps a set that a newer one replaced. Not part of [`Bindings::add`]: only the metrics ask,
    /// and it takes a lock of each set.
    ///
    /// ```
    /// use semaffore_core::Bindings;
    ///
    /// assert_eq!(Bindings::snapshot_sets([]), 0);
    /// ```
    #[must_use]
    pub fn snapshot_sets<'a>(segments: impl IntoIterator<Item = &'a Segments>) -> usize {
        let mut counted = HashSet::new();
        let mut sets = 0_usize;
        for snap in segments
            .into_iter()
            .flat_map(|flag_set| flag_set.snapshots.values())
        {
            // by the set held, as `add` counts it
            if counted.insert(Arc::as_ptr(&snap.set).addr()) {
                sets = sets.saturating_add(
                    snap.set
                        .generations
                        .lock()
                        .iter()
                        .filter(|set| set.strong_count() > 0)
                        .count(),
                );
            }
        }
        sets
    }

    /// The cache of each lookup segment, one that flag sets share once for each breaker it has, in no order.
    ///
    /// ```
    /// use semaffore_core::Bindings;
    ///
    /// assert!(Bindings::default().lookups().is_empty());
    /// ```
    #[must_use]
    pub fn lookups(&self) -> &[LookupEntries] {
        &self.lookups
    }

    /// The answers held in the caches of the lookup segments of each connection, by name. A cache is counted once,
    /// also when it has a row for each of two breakers in [`Bindings::lookups`]. Not part of [`Bindings::add`]: only the
    /// metrics ask.
    ///
    /// ```
    /// use semaffore_core::Bindings;
    ///
    /// assert!(Bindings::cache_entries([]).is_empty());
    /// ```
    #[must_use]
    pub fn cache_entries<'a>(
        segments: impl IntoIterator<Item = &'a Segments>,
    ) -> BTreeMap<String, usize> {
        sum_by_connection(segments, |seg| {
            (Arc::as_ptr(&seg.kept).addr(), seg.cache.len())
        })
    }

    /// The ids of lookup segments whose store call runs now, by connection: askers of the same id wait for that one
    /// call. It falls back to zero when no call runs; a value that stays above zero for longer than `lookupTimeout`
    /// means lookups that never ended. Segments that share their calls are counted once. Not part of
    /// [`Bindings::add`]: only the metrics ask.
    ///
    /// ```
    /// use semaffore_core::Bindings;
    ///
    /// assert!(Bindings::lookups_in_flight([]).is_empty());
    /// ```
    #[must_use]
    pub fn lookups_in_flight<'a>(
        segments: impl IntoIterator<Item = &'a Segments>,
    ) -> BTreeMap<String, usize> {
        sum_by_connection(segments, |seg| {
            (Arc::as_ptr(&seg.flights).addr(), seg.flights.len())
        })
    }

    /// The number of bindings in use.
    #[must_use]
    pub fn live(&self) -> usize {
        self.live.len()
    }

    /// The held sets of each connection, by name.
    #[must_use]
    pub const fn snapshots(&self) -> &BTreeMap<String, HeldSets> {
        &self.snapshots
    }
}

/// The sum over the lookup segments of each connection of what `read` gives: the address of what is counted, so that
/// what several segments share is added once, and its size.
fn sum_by_connection<'a>(
    segments: impl IntoIterator<Item = &'a Segments>,
    read: impl Fn(&LookupSegment) -> (usize, usize),
) -> BTreeMap<String, usize> {
    let mut counted = HashSet::new();
    let mut sums = BTreeMap::<String, usize>::new();
    for (_, seg) in segments
        .into_iter()
        .flat_map(holders)
        .flat_map(loaded_lookups)
    {
        let (shared, size) = read(seg);
        if counted.insert(shared) {
            let sum = sums.entry(seg.spec.connection.clone()).or_default();
            *sum = sum.saturating_add(size);
        }
    }
    sums
}

/// What holds the segments of one flag set: what a binding holds that no flag set does is in memory too, until the
/// watcher releases it.
fn holders(segments: &Segments) -> Vec<&Segments> {
    if segments.units.is_empty() {
        vec![segments]
    } else {
        segments.units.iter().map(AsRef::as_ref).collect()
    }
}

/// The lookup segments of `holder` that are loaded: a definition that every flag set skips, for an earlier one of its
/// name, is not.
fn loaded_lookups(holder: &Segments) -> impl Iterator<Item = (&Arc<str>, &Arc<LookupSegment>)> {
    let lookups = holder.lookups.iter();
    lookups.filter(|(_, seg)| !holder.shared || Arc::strong_count(seg) > 1)
}

impl SnapshotSegment {
    fn count(&self, into: &mut HeldSets) {
        let members = self
            .members
            .load()
            .as_ref()
            .as_ref()
            .map_or(0, Members::len);
        into.members = into.members.saturating_add(members);
        let failing = self.failing.load(Ordering::Acquire);
        let state = if !failing && self.missing.load(Ordering::Acquire) {
            &mut into.missing
        } else if !self.loaded.load(Ordering::Acquire) {
            &mut into.never_loaded
        } else if failing || self.overdue.load(Ordering::Acquire) {
            &mut into.stale
        } else {
            &mut into.loaded
        };
        *state = state.saturating_add(1);
    }

    /// Does the set answer as a healthy one (semaphore `Holder.Answer`)?
    fn healthy(&self) -> bool {
        let failing = self.failing.load(Ordering::Acquire);
        if self.members.load().is_none() {
            return self.loaded.load(Ordering::Acquire) && !failing;
        }
        !failing && !self.overdue.load(Ordering::Acquire)
    }
}

impl Segments {
    /// The connections that the dynamic segments here are served from.
    pub fn connections(&self) -> impl Iterator<Item = &str> {
        let lookups = self.lookups.values().map(|seg| &seg.spec.connection);
        let snapshots = self.snapshots.values().map(|snap| &snap.spec.connection);
        lookups.chain(snapshots).map(String::as_str)
    }

    /// semaphore `lookupVersions`: a lookup segment is listed when the writer's metadata of it is held.
    fn lookup_state(&self, name: &str) -> Option<SnapshotState> {
        let seg = self.lookups.get(name)?;
        let meta = self.meta_of(name);
        let unsupported = self.of_binding(name, |unit| unit.own_unsupported_of(name));
        let fault = self.of_binding(name, |unit| unit.own_fault_of(name));
        if meta.is_none() && unsupported.is_none() && fault.is_none() {
            return None;
        }
        let mismatches = meta
            .as_ref()
            .map_or_else(Vec::new, |status| self.mismatches(name, &status.meta));
        // semaphore `lookupSource`: by the definition, whatever the metadata holds
        let source = if seg.spec.version_key.is_some() {
            VersionSource::Key
        } else if !seg.declares_version && seg.spec.meta_key.is_some() && seg.spec.max_entries > 0 {
            VersionSource::Sdk
        } else {
            VersionSource::Unversioned
        };
        Some(SnapshotState {
            name: name.to_owned(),
            source,
            meta,
            mismatches,
            unsupported,
            fault,
        })
    }

    /// semaphore `snapshotStatus`.
    fn snapshot_status_of(&self, name: &str, snap: &SnapshotSegment) -> SnapshotState {
        let meta = snap.spec.meta_key.as_ref().and_then(|_| self.meta_of(name));
        let source = match snap.spec.version {
            SnapshotVersion::Key(_) => VersionSource::Key,
            // metadata with no announced version is no source
            SnapshotVersion::Always
                if meta
                    .as_ref()
                    .is_some_and(|status| status.meta.version.is_some()) =>
            {
                VersionSource::Sdk
            }
            SnapshotVersion::Always | SnapshotVersion::Fixed => VersionSource::Unversioned,
        };
        SnapshotState {
            name: name.to_owned(),
            source,
            mismatches: meta
                .as_ref()
                .map_or_else(Vec::new, |status| self.mismatches(name, &status.meta)),
            unsupported: self.of_binding(name, |unit| unit.own_unsupported_of(name)),
            fault: self.of_binding(name, |unit| unit.own_fault_of(name)),
            meta,
        }
    }

    /// The state of the dynamic segments here.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{SegmentStates, Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// assert_eq!(segments.info(), SegmentStates::default());
    /// ```
    #[must_use]
    pub fn info(&self) -> SegmentStates {
        let lookups = self.lookups.values().map(|seg| {
            !seg.state.lookups_failing()
                && !seg.unsupported.load(Ordering::Acquire)
                && seg
                    .breaker
                    .as_ref()
                    .is_none_or(|breaker| breaker.state() != BreakerState::Open)
        });
        let answers: Vec<bool> = lookups
            .chain(self.snapshots.values().map(|snap| snap.healthy()))
            .collect();
        let healthy = answers.iter().filter(|healthy| **healthy).count();
        let mut snapshots: Vec<SnapshotState> = self
            .snapshots
            .iter()
            .map(|(name, snap)| self.snapshot_status_of(name, snap))
            .collect();
        snapshots.sort_by(|a, b| a.name.cmp(&b.name));
        let mut lookups: Vec<SnapshotState> = self
            .lookups
            .keys()
            .filter_map(|name| self.lookup_state(name))
            .collect();
        lookups.sort_by(|a, b| a.name.cmp(&b.name));
        SegmentStates {
            lookups,
            healthy,
            store_error: answers.len().saturating_sub(healthy),
            snapshots,
            conflicts: self.conflicts().to_vec(),
        }
    }
}

/// What the segments of one connection counted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ConnectionCounts {
    /// Ids looked up in lookup segments.
    pub lookups: u64,
    /// Those the relay answered from its own memory.
    pub cache_hits: u64,
    /// Failed lookup calls and snapshot pulls.
    pub store_errors: u64,
    /// Lookup segments whose breaker is closed, open and half open; a segment without a breaker is in none.
    pub closed: u64,
    /// As [`ConnectionCounts::closed`].
    pub open: u64,
    /// As [`ConnectionCounts::closed`].
    pub half_open: u64,
    /// Segments whose metadata format is not read, each name once (semaphore `UnsupportedFormat`).
    pub unsupported_format: u64,
    /// Lookups refused by the cap on the calls of the connection (`segments.resolver.default.concurrency`).
    pub refused: u64,
    /// What the relay asked of the store.
    pub calls: StoreCalls,
    unknown: [u64; 5],
    transitions: [u64; 3],
}

impl ConnectionCounts {
    /// Lookups left unknown, by the reason (semaphore `semaphore_segment_unknown_total`). As there, a set that is missing
    /// under `missingKey` `unknown` and a snapshot segment are not counted.
    pub fn unknown(&self) -> impl Iterator<Item = (&'static str, u64)> {
        UNKNOWN_REASONS.into_iter().zip(self.unknown)
    }

    /// Changes of the breakers, by the state entered (semaphore `semaphore_segment_breaker_transitions_total`).
    pub fn transitions(&self) -> impl Iterator<Item = (&'static str, u64)> {
        ["closed", "open", "half_open"]
            .into_iter()
            .zip(self.transitions)
    }
}

/// The counts of the dynamic segments of `sets`, by connection name. A segment that several flag sets hold is counted
/// once. It takes no lock: a request is not delayed by it.
///
/// ```
/// use semaffore_core::connection_counts;
///
/// assert!(connection_counts(std::iter::empty::<&semaffore_core::Segments>()).is_empty());
/// ```
#[must_use]
pub fn connection_counts<'a, S: Borrow<Segments> + 'a>(
    sets: impl IntoIterator<Item = &'a S>,
) -> BTreeMap<String, ConnectionCounts> {
    let mut found: BTreeMap<String, ConnectionCounts> = BTreeMap::new();
    let mut seen = HashSet::new();
    let mut unsupported: HashSet<(&str, &str)> = HashSet::new();
    for segments in sets {
        count_set(segments.borrow(), &mut found, &mut seen, &mut unsupported);
    }
    for (connection, _) in unsupported {
        if let Some(counts) = found.get_mut(connection) {
            counts.unsupported_format = counts.unsupported_format.saturating_add(1);
        }
    }
    found
}

/// Add the segments of one set: their connections, the breakers not seen yet and the sets in a format not read.
fn count_set<'s>(
    segments: &'s Segments,
    found: &mut BTreeMap<String, ConnectionCounts>,
    seen: &mut HashSet<*const Breaker>,
    unsupported: &mut HashSet<(&'s str, &'s str)>,
) {
    for (name, seg) in &segments.lookups {
        let counts = entry(found, &seg.spec.connection, &seg.state);
        if seg.unsupported.load(Ordering::Acquire) {
            unsupported.insert((&seg.spec.connection, name));
        }
        if let Some(breaker) = &seg.breaker
            && seen.insert(Arc::as_ptr(breaker))
        {
            let slot = match breaker.state() {
                BreakerState::Closed => &mut counts.closed,
                BreakerState::Open => &mut counts.open,
                BreakerState::HalfOpen => &mut counts.half_open,
            };
            *slot = slot.saturating_add(1);
        }
    }
    for (name, snap) in &segments.snapshots {
        entry(found, &snap.spec.connection, &snap.state);
        if snap.unsupported.load(Ordering::Acquire) {
            unsupported.insert((&snap.spec.connection, name));
        }
    }
}

fn entry<'a>(
    found: &'a mut BTreeMap<String, ConnectionCounts>,
    connection: &str,
    state: &ConnState,
) -> &'a mut ConnectionCounts {
    let counts = found.entry(connection.to_owned()).or_default();
    (counts.lookups, counts.cache_hits, counts.store_errors) = state.counts();
    (counts.unknown, counts.transitions) = state.event_counts();
    counts.refused = state.refused_count();
    counts.calls = state.store_calls();
    counts
}
