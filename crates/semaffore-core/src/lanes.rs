//! What the lanes publish together (semaphore `polling` lanes: one lane looks at one place and delivers to one outlet).
//!
//! Each place has a loader of its own. When its pass ends it hands what it serves to [`Gather`], which merges the
//! last answer of every place in the order of the configuration (the flag set `default` first, then the sources as they
//! are listed) and stores the result. The merge never depends on which lane finished first: the first definition of a
//! flag set name wins, and an API key belongs to the first flag set that names it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use semaffore_config::ApiKey;
use semaffore_eval::Clock;

use crate::cache::set_id;
use crate::loader::{DefaultSet, SetSource, ToldUnknown, UnknownFields, tell_unknown};
use crate::refresh::PlaceMap;
use crate::report::{Counter, PlaceReport};
use crate::state::{FlagSetState, Registry, Snapshot, Status};

/// One flag set definition of a lane, in the order the lane found it.
#[derive(Debug, Clone)]
pub struct LaneEntry {
    /// The name of the flag set.
    pub name: String,
    /// The keys that stay claimed when nothing is served (the flag set must not turn public).
    pub claim: Vec<ApiKey>,
    /// What the flag set serves, none when it serves nothing yet.
    pub state: Option<FlagSetState>,
    /// The connection and key of the flag set file, none for the flag set `default`: it tells which place takes the
    /// flag set over when the sources change.
    pub file: Option<(String, String)>,
    /// The unknown fields of the files of this flag set.
    pub unknown: Vec<UnknownFields>,
}

impl LaneEntry {
    /// A flag set that serves nothing and keeps its keys claimed.
    #[must_use]
    pub fn claim(name: &str, keys: &[ApiKey]) -> Self {
        Self {
            name: name.to_owned(),
            claim: keys.to_vec(),
            state: None,
            file: None,
            unknown: Vec::new(),
        }
    }

    /// The same definition, read from the flag set file `file`.
    #[must_use]
    pub fn from_file(mut self, file: Option<(String, String)>) -> Self {
        self.file = file;
        self
    }

    /// The same entry with the unknown fields of its files.
    #[must_use]
    pub(crate) fn with_unknown(mut self, unknown: Vec<UnknownFields>) -> Self {
        self.unknown = unknown;
        self
    }

    /// A flag set that serves nothing and claims nothing.
    #[must_use]
    pub fn unserved(name: &str) -> Self {
        Self::claim(name, &[])
    }
}

/// What the pass of one lane ended with.
#[derive(Debug, Clone)]
pub struct LaneOut {
    /// The flag sets of the place, in order.
    pub entries: Vec<LaneEntry>,
    /// When each flag set changed.
    pub modified: BTreeMap<String, jiff::Timestamp>,
    /// The place could not be read once yet.
    pub unread: bool,
    /// The place has a problem.
    pub degraded: bool,
    /// The pass could not read everything.
    pub incomplete: bool,
    /// Whether the place listed its flag set files.
    pub listing: Listing,
    /// What the pass found, for `/info`.
    pub report: PlaceReport,
}

/// Whether a place could list its flag set files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Listing {
    /// The files that are there are known.
    Read,
    /// The store did not say: nothing is known to be gone.
    Failed,
}

/// A restored flag set that no place has confirmed yet (semaphore `Consumer.ghosts`).
///
/// It is served after every flag set that the places give, while a place of its connection cannot say whether it is
/// still there.
#[derive(Debug, Clone)]
pub struct Ghost {
    /// What it serves.
    pub entry: LaneEntry,
    /// When it changed.
    pub modified: Option<jiff::Timestamp>,
    /// Connection of its flag set file.
    pub connection: String,
    /// Identifies its flag set file ([`set_id`]).
    pub id: String,
}

/// What one lane brings back from the cache directory.
#[derive(Debug, Clone, Default)]
pub struct RestoredLane {
    /// The answer of the place until its first pass: the flag set `default`.
    pub out: Option<LaneOut>,
    /// The flag sets of the flag set files of the connection of the place.
    pub ghosts: Vec<Ghost>,
}

/// What a lane looks at: the identity of a place. A lane whose place is still configured after a change keeps running.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaneKey {
    /// The flag set `default` of the bootstrap file.
    Default(DefaultSet),
    /// A place that holds flag set files.
    Source(SetSource),
}

/// The last answer of each lane and the merge of them.
pub struct Gather {
    registry: Arc<Registry>,
    status: Arc<Status>,
    place_map: Option<Arc<PlaceMap>>,
    clock: Option<Arc<dyn Clock + Send + Sync>>,
    inner: Mutex<Slots>,
}

/// The places in the order of the configuration, each with the last answer of its lane.
struct Slots {
    /// The key and the place index of each lane.
    order: Vec<(LaneKey, usize)>,
    outs: Vec<Option<LaneOut>>,
    /// Flag sets that a removed place served and a new place covers: served until that place has read them
    /// (semaphore `Source.takenOver`).
    held: Vec<Vec<(LaneEntry, Option<jiff::Timestamp>)>>,
    /// Restored flag sets that are not confirmed, by id.
    ghosts: Vec<Ghost>,
    counter: Counter,
    /// The unknown fields are told here, once for all places (semaphore: one report for the merged runtime).
    told_unknown: ToldUnknown,
}

/// Whether the flag set file `file` is one that the source looks at.
fn covers(source: &SetSource, file: &(String, String)) -> bool {
    let (connection, key) = file;
    source.connection == *connection
        && (source.key.as_deref() == Some(key.as_str())
            || source.key.is_none()
                && source
                    .prefix
                    .as_deref()
                    .is_some_and(|prefix| key.starts_with(prefix)))
}

impl std::fmt::Debug for Gather {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gather").finish_non_exhaustive()
    }
}

/// The link of a lane loader to its place.
#[derive(Debug, Clone)]
pub struct LaneLink {
    key: LaneKey,
    place: usize,
}

impl LaneLink {
    /// A link for the lane that looks at `key`, the place at index `place`.
    #[must_use]
    pub const fn new(key: LaneKey, place: usize) -> Self {
        Self { key, place }
    }

    /// The place the lane looks at.
    #[must_use]
    pub const fn place(&self) -> usize {
        self.place
    }

    /// The identity of the place.
    #[must_use]
    pub const fn key(&self) -> &LaneKey {
        &self.key
    }
}

impl Gather {
    /// A gather for lanes that look at `order` (the order of the merge, each with its place index).
    #[must_use]
    pub fn new(
        registry: Arc<Registry>,
        status: Arc<Status>,
        place_map: Option<Arc<PlaceMap>>,
        order: Vec<(LaneKey, usize)>,
    ) -> Self {
        let outs = order.iter().map(|_| None).collect();
        let held = order.iter().map(|_| Vec::new()).collect();
        Self {
            registry,
            status,
            place_map,
            clock: None,
            inner: Mutex::new(Slots {
                order,
                outs,
                held,
                ghosts: Vec::new(),
                counter: Counter::default(),
                told_unknown: ToldUnknown::new(),
            }),
        }
    }

    /// The same gather with the clock that dates what `/info` reports; without one it reports no times.
    #[must_use]
    pub fn with_clock(mut self, clock: Option<Arc<dyn Clock + Send + Sync>>) -> Self {
        self.clock = clock;
        self
    }

    /// Take the answer of one lane, merge every answer so far, store the snapshot and tell the readiness. The answer of
    /// a lane that is not a place any more is dropped.
    pub fn publish(&self, key: &LaneKey, out: LaneOut) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = slots.order.iter().position(|(known, _)| known == key) else {
            return;
        };
        // a pass that read everything says what the place holds now
        if !out.incomplete
            && !out.unread
            && let Some(held) = slots.held.get_mut(index)
        {
            held.clear();
        }
        let complete = !out.incomplete && !out.unread;
        let now = self.now();
        slots.counter.pass(complete, now);
        if let Some(slot) = slots.outs.get_mut(index) {
            *slot = Some(out);
        }
        Self::confirm(&mut slots);
        self.store(&mut slots);
        drop(slots);
    }

    /// Drop the restored flag sets that a place has found again, and the ones that no place of their connection can
    /// still hold: every one of them has listed its flag set files.
    fn confirm(slots: &mut Slots) {
        let Slots {
            order,
            outs,
            ghosts,
            ..
        } = slots;
        let found: BTreeSet<String> = outs
            .iter()
            .flatten()
            .flat_map(|out| &out.entries)
            .filter_map(|entry| entry.file.as_ref())
            .map(|(connection, key)| set_id(Some((connection, key))))
            .collect();
        ghosts.retain(|ghost| {
            !found.contains(&ghost.id)
                && order
                    .iter()
                    .zip(outs.iter())
                    .any(|((key, _), out)| match key {
                        LaneKey::Source(source) => {
                            source.connection == ghost.connection
                                && out
                                    .as_ref()
                                    .is_none_or(|out| out.listing == Listing::Failed)
                        }
                        LaneKey::Default(_) => false,
                    })
        });
    }

    /// The restored answer of a place before its lane looked: served at once, the readiness is not told.
    pub fn seed(&self, key: &LaneKey, restored: RestoredLane) {
        // nothing restored is not an answer: publishing it would count a generation that semaphore does not
        if restored.out.is_none() && restored.ghosts.is_empty() {
            return;
        }
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = slots.order.iter().position(|(known, _)| known == key) else {
            return;
        };
        if let (Some(slot), Some(out)) = (slots.outs.get_mut(index), restored.out) {
            *slot = Some(out);
        }
        for ghost in restored.ghosts {
            if let Err(at) = slots.ghosts.binary_search_by(|g| g.id.cmp(&ghost.id)) {
                slots.ghosts.insert(at, ghost);
            }
        }
        let (snapshot, where_is) = Self::merge(&slots);
        self.report(&mut slots, &snapshot.0);
        self.registry.store(snapshot.0);
        if let Some(map) = &self.place_map {
            map.replace(where_is);
        }
        drop(slots);
    }

    /// Take the places of a changed source list (semaphore `laneSet.follow`): a place that stays keeps its answer, what
    /// a removed place served goes at once unless a new place covers its flag set file.
    pub fn reshape(&self, order: Vec<(LaneKey, usize)>) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut before: Vec<_> = std::mem::take(&mut slots.order)
            .into_iter()
            .zip(std::mem::take(&mut slots.outs))
            .zip(std::mem::take(&mut slots.held))
            .map(Some)
            .collect();
        let mut outs: Vec<Option<LaneOut>> = Vec::with_capacity(order.len());
        let mut held: Vec<Vec<(LaneEntry, Option<jiff::Timestamp>)>> =
            Vec::with_capacity(order.len());
        for (key, _) in &order {
            let kept = before.iter_mut().find_map(|slot| {
                slot.take_if(|((known, _), _)| known.0 == *key)
                    .map(|((_, out), held)| (out, held))
            });
            let (out, kept_held) = kept.unwrap_or_default();
            outs.push(out);
            held.push(kept_held);
        }
        for ((_, out), gone_held) in before.into_iter().flatten() {
            let served = out.into_iter().flat_map(|out| {
                let modified = out.modified;
                out.entries.into_iter().map(move |entry| {
                    let date = modified.get(&entry.name).copied();
                    (entry, date)
                })
            });
            for (entry, date) in served.chain(gone_held) {
                let owner = entry.file.as_ref().and_then(|file| {
                    order.iter().position(|(key, _)| match key {
                        LaneKey::Source(source) => covers(source, file),
                        LaneKey::Default(_) => false,
                    })
                });
                if let Some(owner) = owner
                    && outs.get(owner).is_some_and(Option::is_none)
                    && let Some(list) = held.get_mut(owner)
                {
                    list.push((entry, date));
                }
            }
        }
        let ghosts = std::mem::take(&mut slots.ghosts);
        let counter = std::mem::take(&mut slots.counter);
        let told_unknown = std::mem::take(&mut slots.told_unknown);
        *slots = Slots {
            order,
            outs,
            held,
            ghosts,
            counter,
            told_unknown,
        };
        Self::confirm(&mut slots);
        self.store(&mut slots);
        drop(slots);
    }

    /// No place is looked at: serve nothing and tell the readiness that the first pull is complete.
    pub fn settle_empty(&self) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        self.store(&mut slots);
        drop(slots);
    }

    /// Publish the merge of what the places answered and tell the readiness. A place that has not answered yet makes
    /// the relay unready only before the first pull is complete (semaphore: once ready, always ready).
    fn store(&self, slots: &mut Slots) {
        let (snapshot, where_is) = Self::merge(slots);
        self.report(slots, &snapshot.0);
        self.registry.store(snapshot.0);
        if let Some(map) = &self.place_map {
            map.replace(where_is);
        }
        let unread = !self.status.flag_sources_read()
            && slots
                .outs
                .iter()
                .any(|slot| slot.as_ref().is_none_or(|out| out.unread));
        let degraded = slots
            .outs
            .iter()
            .any(|slot| slot.as_ref().is_none_or(|out| out.degraded));
        self.status.pass_done(unread, degraded, snapshot.1);
        // against a read of every place only; a place that failed later keeps what it read last
        if slots
            .outs
            .iter()
            .all(|slot| slot.as_ref().is_some_and(|out| !out.unread))
        {
            Self::tell_unknown(slots);
        }
    }

    fn now(&self) -> Option<jiff::Timestamp> {
        self.clock.as_ref().map(|clock| clock.now())
    }

    /// Publish what `/info` says about the loader, before the snapshot and the readiness tell of the pass.
    fn report(&self, slots: &mut Slots, snapshot: &Snapshot) {
        let mut place = PlaceReport::default();
        for out in slots.outs.iter().flatten() {
            place.objects.extend(out.report.objects.iter().cloned());
            place.invalid.extend(out.report.invalid.iter().cloned());
            place
                .incomplete
                .extend(out.report.incomplete.iter().cloned());
        }
        let now = self.now();
        let report = slots.counter.serve(snapshot, place, now);
        self.status.publish_report(report);
    }

    /// One report over the flag sets that are merged: a flag set whose name an earlier place took is not counted, and
    /// an object that two flag sets name counts once.
    fn tell_unknown(slots: &mut Slots) {
        let mut names: BTreeSet<&str> = BTreeSet::new();
        let objects = slots
            .outs
            .iter()
            .flatten()
            .flat_map(|out| &out.entries)
            .filter(|entry| names.insert(entry.name.as_str()))
            .flat_map(|entry| &entry.unknown)
            .map(|object| (object.name(), object))
            .collect();
        tell_unknown(&objects, &mut slots.told_unknown);
    }

    /// The snapshot the answers make, the place of each flag set, and whether nothing is served by a complete read.
    fn merge(slots: &Slots) -> ((Snapshot, bool), BTreeMap<String, usize>) {
        let mut names: BTreeSet<&str> = BTreeSet::new();
        let mut claimed: Vec<ApiKey> = Vec::new();
        let mut states: Vec<FlagSetState> = Vec::new();
        let mut modified = BTreeMap::new();
        let mut where_is: BTreeMap<String, usize> = BTreeMap::new();
        let placed = slots
            .outs
            .iter()
            .zip(&slots.held)
            .zip(&slots.order)
            .flat_map(|((slot, held), (_, place))| {
                let answered = slot.iter().flat_map(|out| {
                    out.entries
                        .iter()
                        .map(|entry| (entry, out.modified.get(&entry.name).copied()))
                });
                let standing = held.iter().filter_map(|(entry, date)| {
                    let listed = slot
                        .as_ref()
                        .is_some_and(|out| out.entries.iter().any(|e| e.name == entry.name));
                    (!listed).then_some((entry, *date))
                });
                answered
                    .chain(standing)
                    .map(move |(entry, date)| (entry, date, *place))
            });
        let unconfirmed = slots.ghosts.iter().filter_map(|ghost| {
            let place = slots.order.iter().find_map(|(key, place)| match key {
                LaneKey::Source(source) => {
                    (source.connection == ghost.connection).then_some(*place)
                }
                LaneKey::Default(_) => None,
            })?;
            Some((&ghost.entry, ghost.modified, place))
        });
        for (entry, date, place) in placed.chain(unconfirmed) {
            if !names.insert(entry.name.as_str()) {
                tracing::warn!("a flag set name is defined twice, the first definition wins");
                continue;
            }
            where_is.insert(entry.name.clone(), place);
            let Some(state) = &entry.state else {
                claimed.extend(entry.claim.iter().cloned());
                continue;
            };
            let mut state = state.clone();
            let before = state.api_keys.len();
            state.api_keys.retain(|key| !claimed.contains(key));
            if state.api_keys.len() != before {
                tracing::warn!(flag_set = %state.name, "an API key is claimed by an earlier flag set, the first wins");
            }
            if before > 0 && state.api_keys.is_empty() {
                continue;
            }
            claimed.extend(state.api_keys.iter().cloned());
            if let Some(date) = date {
                modified.insert(entry.name.clone(), date);
            }
            states.push(state);
        }
        // semaphore, `Readiness.state`: only a source that cannot be listed is degraded before it is empty
        let unlisted = slots.outs.iter().any(|slot| {
            slot.as_ref()
                .is_none_or(|out| out.listing == Listing::Failed)
        });
        let empty = states.is_empty() && !unlisted;
        (
            (Snapshot::new(states).with_modified(modified), empty),
            where_is,
        )
    }
}
