//! What the lanes publish together (semaphore `polling` lanes: one lane looks at one place and delivers to one outlet).
//!
//! Each place has a loader of its own. When its pass ends it hands what it serves to [`Gather`], which merges the
//! last answer of every place in the order of the configuration (the flag set `default` first, then the sources as they
//! are listed) and stores the result. The merge never depends on which lane finished first: the first definition of a
//! flag set name wins, and an API key belongs to the first flag set that names it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use semaffore_config::ApiKey;

use crate::loader::{DefaultSet, SetSource, ToldUnknown, UnknownFields, tell_unknown};
use crate::refresh::PlaceMap;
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
    /// The flag set file is not readable now: `state` is its last good version, served only when no readable file
    /// claims one of its names, keys or public flag keys (semaphore `assignClaims`, phase two).
    pub yields: bool,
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
            yields: false,
            unknown: Vec::new(),
        }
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

/// Decide who has each name, API key and public flag key, over the entries in the order of the configuration: first the
/// flag set files that are readable now, then the ones that only have a last good version. Returns the entries that
/// stand, in order, and the names of the flag sets that lost a claim.
pub(crate) fn resolve<'a>(
    entries: impl Iterator<Item = &'a LaneEntry>,
) -> (Vec<&'a LaneEntry>, BTreeSet<String>) {
    let entries: Vec<&LaneEntry> = entries.collect();
    let mut names: BTreeSet<&str> = BTreeSet::new();
    let mut claims = Claims::default();
    let mut stands = vec![false; entries.len()];
    let mut lost = BTreeSet::new();
    for phase in [false, true] {
        for (entry, stands) in entries.iter().zip(&mut stands) {
            if entry.yields != phase {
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
        .filter_map(|(entry, stands)| stands.then_some(entry))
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
    inner: Mutex<Slots>,
}

/// The places in the order of the configuration, each with the last answer of its lane.
struct Slots {
    /// The key and the place index of each lane.
    order: Vec<(LaneKey, usize)>,
    outs: Vec<Option<LaneOut>>,
    /// The unknown fields are told here, once for all places (semaphore: one report for the merged runtime).
    told_unknown: ToldUnknown,
    /// The flag sets that were told to have lost a claim.
    told_lost: BTreeSet<String>,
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
        Self {
            registry,
            status,
            place_map,
            inner: Mutex::new(Slots {
                order,
                outs,
                told_unknown: ToldUnknown::new(),
                told_lost: BTreeSet::new(),
            }),
        }
    }

    /// Take the answer of one lane, merge every answer so far, store the snapshot and tell the readiness. The answer of
    /// a lane that is not a place any more is dropped.
    pub fn publish(&self, key: &LaneKey, out: LaneOut) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = slots.order.iter().position(|(known, _)| known == key) else {
            return;
        };
        if let Some(slot) = slots.outs.get_mut(index) {
            *slot = Some(out);
        }
        let (snapshot, where_is, lost) = Self::merge(&slots);
        tell_lost(lost, &mut slots.told_lost);
        self.registry.store(snapshot.0);
        if let Some(map) = &self.place_map {
            map.replace(where_is);
        }
        let unread = slots
            .outs
            .iter()
            .any(|slot| slot.as_ref().is_none_or(|out| out.unread));
        let degraded = slots.outs.iter().flatten().any(|out| out.degraded);
        self.status.pass_done(unread, degraded, snapshot.1);
        // against a read of every place only; a place that failed later keeps what it read last
        if !unread {
            Self::tell_unknown(&mut slots);
        }
        drop(slots);
    }

    /// No place is looked at: serve nothing and tell the readiness that the first pull is complete.
    pub fn settle_empty(&self) {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let (snapshot, where_is, _) = Self::merge(&slots);
        self.registry.store(snapshot.0);
        if let Some(map) = &self.place_map {
            map.replace(where_is);
        }
        let unread = slots
            .outs
            .iter()
            .any(|slot| slot.as_ref().is_none_or(|out| out.unread));
        self.status.pass_done(unread, false, snapshot.1);
        drop(slots);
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
    fn merge(slots: &Slots) -> ((Snapshot, bool), BTreeMap<String, usize>, BTreeSet<String>) {
        let mut outs: Vec<(&LaneOut, usize)> = Vec::new();
        for (slot, (_, place)) in slots.outs.iter().zip(&slots.order) {
            if let Some(out) = slot {
                outs.push((out, *place));
            }
        }
        let (kept, lost) = resolve(outs.iter().flat_map(|(out, _)| &out.entries));
        let mut states: Vec<FlagSetState> = Vec::new();
        let mut modified = BTreeMap::new();
        let mut where_is: BTreeMap<String, usize> = BTreeMap::new();
        for entry in kept {
            let Some((out, place)) = outs.iter().find(|(out, _)| {
                out.entries
                    .iter()
                    .any(|candidate| std::ptr::eq(candidate, entry))
            }) else {
                continue;
            };
            where_is.insert(entry.name.clone(), *place);
            let Some(state) = &entry.state else {
                continue;
            };
            if let Some(date) = out.modified.get(&entry.name) {
                modified.insert(entry.name.clone(), *date);
            }
            states.push(state.clone());
        }
        let incomplete = slots.outs.iter().flatten().any(|out| out.incomplete);
        let empty = states.is_empty() && !incomplete;
        (
            (Snapshot::new(states).with_modified(modified), empty),
            where_is,
            lost,
        )
    }
}
