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
use crate::loader::{
    DefaultSet, MAX_PROBLEMS, SetSource, ToldUnknown, UnknownFields, tell_unknown,
};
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
    /// The flag set file is not readable now: `state` is its last good version, served only when no readable file
    /// claims one of its names, keys or public flag keys (semaphore `assignClaims`, phase two).
    pub yields: bool,
    /// The unknown fields of the files of this flag set.
    pub unknown: Vec<UnknownFields>,
    /// The connection and key of each flag file and segments file this flag set was built from: `/info` lists no file
    /// that only flag sets without a place in the answer name.
    pub files: Vec<(String, String)>,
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
            yields: false,
            unknown: Vec::new(),
            files: Vec::new(),
        }
    }

    /// The same definition, read from the flag set file `file`.
    #[must_use]
    pub fn from_file(mut self, file: Option<(String, String)>) -> Self {
        self.file = file;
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
    /// The flag set files the pass found, as connection and key; none when it did not list them.
    pub set_files: Option<BTreeSet<(String, String)>>,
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
    /// The files are listed, but the request limit cut the pass before all were read.
    Cut,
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

/// semaphore `msgLostClaim`.
const MSG_LOST_CLAIM: &str =
    "flag data: a flag set file lost a name, API key or public flag key to another file";

/// What the flag sets that are served have claimed.
#[derive(Default)]
struct Claims<'a> {
    keys: Vec<&'a ApiKey>,
    public_flags: BTreeSet<&'a str>,
}

impl<'a> Claims<'a> {
    /// semaphore `assignClaims`: the claims of a flag set are taken all together. One that names an API key, or (with
    /// no keys) a public flag key, of an earlier flag set is not served at all and claims none.
    fn take(&mut self, entry: &'a LaneEntry) -> bool {
        let keys = entry
            .state
            .as_ref()
            .map_or(&entry.claim, |state| &state.api_keys);
        let public: Vec<&str> = entry
            .state
            .iter()
            .filter(|_| keys.is_empty())
            .flat_map(|state| state.flags.keys().map(String::as_str))
            .collect();
        if keys.iter().any(|key| self.keys.contains(&key))
            || public.iter().any(|flag| self.public_flags.contains(flag))
        {
            return false;
        }
        self.keys.extend(keys);
        self.public_flags.extend(public);
        true
    }
}

/// Entries with what the caller keeps beside each.
type Placed<'a, T> = Vec<(&'a LaneEntry, T)>;

/// Files as connection and key.
type Files = BTreeSet<(String, String)>;

/// The snapshot and whether it is empty, the place of each flag set, the lost claims and the files nothing serves from.
type Merged = (
    (Snapshot, bool),
    BTreeMap<String, usize>,
    (BTreeSet<String>, Files),
);

/// The files that only entries without a place in the answer name.
fn unserved_files<T>(all: &[&LaneEntry], kept: &[(&LaneEntry, T)]) -> Files {
    let stands = |entry: &LaneEntry| kept.iter().any(|(kept, _)| std::ptr::eq(*kept, entry));
    let files = |entry: &LaneEntry| {
        let record = entry.state.as_ref().and_then(|s| s.record.as_ref());
        let recorded = record.into_iter().flat_map(|r| &r.objects);
        entry
            .files
            .iter()
            .chain(&entry.file)
            .cloned()
            .chain(recorded.map(|o| (o.connection.clone(), o.key.clone())))
            .collect::<Vec<_>>()
    };
    let mut unserved = Files::new();
    for entry in all.iter().filter(|entry| !stands(entry)) {
        unserved.extend(files(entry));
    }
    for (entry, _) in kept {
        for file in files(entry) {
            unserved.remove(&file);
        }
    }
    unserved
}

/// Decide who has each name, API key and public flag key, over the entries in the order of the configuration: first the
/// flag set files that are readable now, then the ones that only have a last good version, then the restored ones that
/// no place has confirmed. Returns the entries that stand, in the order they were given, and the names of the flag sets
/// that lost a claim.
pub(crate) fn resolve<'a, T>(
    placed: impl Iterator<Item = (&'a LaneEntry, T)>,
    unconfirmed: impl Iterator<Item = (&'a LaneEntry, T)>,
) -> (Placed<'a, T>, BTreeSet<String>) {
    let mut entries: Vec<(u8, &LaneEntry, T)> = placed
        .map(|(entry, with)| (u8::from(entry.yields), entry, with))
        .collect();
    entries.extend(unconfirmed.map(|(entry, with)| (2, entry, with)));
    let mut names: BTreeSet<&str> = BTreeSet::new();
    let mut claims = Claims::default();
    let mut stands = vec![false; entries.len()];
    let mut lost = BTreeSet::new();
    for turn in 0..=2 {
        for ((of, entry, _), stands) in entries.iter().zip(&mut stands) {
            if *of != turn {
                continue;
            }
            if names.contains(entry.name.as_str()) {
                tracing::warn!("a flag set name is defined twice, the first definition wins");
                continue;
            }
            if !claims.take(entry) {
                lost.insert(entry.name.clone());
                continue;
            }
            names.insert(entry.name.as_str());
            *stands = true;
        }
    }
    let kept = entries
        .into_iter()
        .zip(stands)
        .filter_map(|((_, entry, with), stands)| stands.then_some((entry, with)))
        .collect();
    (kept, lost)
}

/// Tell each flag set that lost a claim once, until it stops losing (semaphore `tellProblem`).
pub(crate) fn tell_lost(lost: BTreeSet<String>, told: &mut BTreeSet<String>) {
    for name in lost.difference(told) {
        tracing::error!(flagSet = %name, "{MSG_LOST_CLAIM}");
    }
    *told = lost;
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
    /// The flag sets that were told to have lost a claim.
    told_lost: BTreeSet<String>,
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
                told_lost: BTreeSet::new(),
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
    pub fn publish(&self, key: &LaneKey, mut out: LaneOut) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = slots.order.iter().position(|(known, _)| known == key) else {
            return;
        };
        // a pass that panicked or ran past its bound before the place ever answered says nothing: what was restored
        // for the place stays served, and so stays in the cache directory
        if out.unread
            && out.listing == Listing::Failed
            && out.entries.is_empty()
            && let Some(Some(before)) = slots.outs.get(index)
        {
            out.entries.clone_from(&before.entries);
            out.modified.clone_from(&before.modified);
        }
        if let Some(held) = slots.held.get_mut(index) {
            if !out.incomplete && !out.unread {
                // a pass that read everything says what the place holds now
                held.clear();
            } else if let Some(found) = &out.set_files {
                // semaphore `Source.takenOver`: the new place listed its files, so a held set whose file is not there
                // is gone, unless something that could not be listed covers it
                held.retain(|(entry, _)| {
                    entry.file.as_ref().is_none_or(|file| {
                        let name = format!("{}/{}", file.0, file.1);
                        found.contains(file)
                            || out
                                .report
                                .incomplete
                                .iter()
                                .any(|part| name.starts_with(&part.source))
                    })
                });
            }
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
        let (snapshot, where_is, (lost, unserved)) = Self::merge(&slots);
        tell_lost(lost, &mut slots.told_lost);
        self.report(&mut slots, &snapshot.0, &unserved);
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
        let told_lost = std::mem::take(&mut slots.told_lost);
        *slots = Slots {
            order,
            outs,
            held,
            ghosts,
            counter,
            told_unknown,
            told_lost,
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
        let (snapshot, where_is, (lost, unserved)) = Self::merge(slots);
        tell_lost(lost, &mut slots.told_lost);
        self.report(slots, &snapshot.0, &unserved);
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
    fn report(&self, slots: &mut Slots, snapshot: &Snapshot, unserved: &Files) {
        let mut place = PlaceReport::default();
        for out in slots.outs.iter().flatten() {
            place.objects.extend(out.report.objects.iter().cloned());
            place.invalid.extend(out.report.invalid.iter().cloned());
            place
                .incomplete
                .extend(out.report.incomplete.iter().cloned());
        }
        // semaphore `Consumer.apply`: the files are in the order of their names, and the first ones are listed
        place.invalid.sort_by(|a, b| a.file.cmp(&b.file));
        place.invalid.truncate(MAX_PROBLEMS);
        // a flag set file is listed under the name of its document, not under its own key
        let set_names: BTreeSet<String> = unserved
            .iter()
            .map(|(connection, key)| set_id(Some((connection, key))))
            .collect();
        place.objects.retain(|object| {
            !set_names.contains(&object.name)
                && !unserved.contains(&(object.connection.clone(), object.key.clone()))
        });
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

    /// The snapshot the answers make, the place of each flag set and whether nothing is served by a complete read,
    /// and the flag sets that lost a claim.
    fn merge(slots: &Slots) -> Merged {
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
                    .map(move |(entry, date)| (entry, (date, *place)))
            });
        let unconfirmed = slots.ghosts.iter().filter_map(|ghost| {
            let place = slots.order.iter().find_map(|(key, place)| match key {
                LaneKey::Source(source) => {
                    (source.connection == ghost.connection).then_some(*place)
                }
                LaneKey::Default(_) => None,
            })?;
            Some((&ghost.entry, (ghost.modified, place)))
        });
        let placed: Vec<_> = placed.collect();
        let unconfirmed: Vec<_> = unconfirmed.collect();
        let all: Vec<&LaneEntry> = placed
            .iter()
            .chain(&unconfirmed)
            .map(|(entry, _)| *entry)
            .collect();
        let (kept, lost) = resolve(placed.into_iter(), unconfirmed.into_iter());
        let unserved = unserved_files(&all, &kept);
        let mut states: Vec<FlagSetState> = Vec::new();
        let mut modified = BTreeMap::new();
        let mut where_is: BTreeMap<String, usize> = BTreeMap::new();
        for (entry, (date, place)) in kept {
            where_is.insert(entry.name.clone(), place);
            let Some(state) = &entry.state else {
                continue;
            };
            if let Some(date) = date {
                modified.insert(entry.name.clone(), date);
            }
            states.push(state.clone());
        }
        // semaphore, `Readiness.state`: only a source that cannot be listed is degraded before it is empty
        // nor is it empty while the request limit has not let a place be read
        let unread = slots
            .outs
            .iter()
            .any(|slot| slot.as_ref().is_none_or(|out| out.listing != Listing::Read));
        let empty = states.is_empty() && !unread;
        (
            (Snapshot::new(states).with_modified(modified), empty),
            where_is,
            (lost, unserved),
        )
    }
}
