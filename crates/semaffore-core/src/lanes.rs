//! What the lanes publish together (semaphore `polling` lanes: one lane looks at one place and delivers to one outlet).
//!
//! Each place has a loader of its own. When its pass ends it hands what it serves to [`Gather`], which merges the
//! last answer of every place in the order of the configuration (the flag set `default` first, then the sources as they
//! are listed) and stores the result. The merge never depends on which lane finished first: the first definition of a
//! flag set name wins, and an API key belongs to the first flag set that names it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use semaffore_config::ApiKey;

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
}

impl LaneEntry {
    /// A flag set that serves nothing and keeps its keys claimed.
    #[must_use]
    pub fn claim(name: &str, keys: &[ApiKey]) -> Self {
        Self {
            name: name.to_owned(),
            claim: keys.to_vec(),
            state: None,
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

/// The last answer of each lane and the merge of them.
pub struct Gather {
    registry: Arc<Registry>,
    status: Arc<Status>,
    place_map: Option<Arc<PlaceMap>>,
    /// The place of each lane, by the position of the lane.
    places: Vec<usize>,
    slots: Mutex<Vec<Option<LaneOut>>>,
}

impl std::fmt::Debug for Gather {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gather")
            .field("lanes", &self.places.len())
            .finish_non_exhaustive()
    }
}

/// The link of a lane loader to the [`Gather`] it delivers to.
#[derive(Debug, Clone)]
pub struct LaneLink {
    gather: Arc<Gather>,
    index: usize,
    place: usize,
}

impl LaneLink {
    /// A link for the lane at `index`, which looks at `place`.
    #[must_use]
    pub const fn new(gather: Arc<Gather>, index: usize, place: usize) -> Self {
        Self {
            gather,
            index,
            place,
        }
    }

    /// The place the lane looks at.
    #[must_use]
    pub const fn place(&self) -> usize {
        self.place
    }

    /// Deliver the end of a pass.
    pub fn publish(&self, out: LaneOut) {
        self.gather.publish(self.index, out);
    }
}

impl Gather {
    /// A gather for lanes that look at `places` (in the order of the merge).
    #[must_use]
    pub fn new(
        registry: Arc<Registry>,
        status: Arc<Status>,
        place_map: Option<Arc<PlaceMap>>,
        places: Vec<usize>,
    ) -> Self {
        let slots = Mutex::new(places.iter().map(|_| None).collect());
        Self {
            registry,
            status,
            place_map,
            places,
            slots,
        }
    }

    /// Take the answer of one lane, merge every answer so far, store the snapshot and tell the readiness.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the answers are merged and stored in one step under the lock, so a later answer is never overtaken by an earlier one"
    )]
    fn publish(&self, index: usize, out: LaneOut) {
        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(slot) = slots.get_mut(index) {
            *slot = Some(out);
        }
        let mut names: BTreeSet<&str> = BTreeSet::new();
        let mut claimed: Vec<ApiKey> = Vec::new();
        let mut states: Vec<FlagSetState> = Vec::new();
        let mut modified = BTreeMap::new();
        let mut where_is: BTreeMap<String, usize> = BTreeMap::new();
        for (slot, place) in slots.iter().zip(&self.places) {
            let Some(out) = slot else { continue };
            for entry in &out.entries {
                if !names.insert(entry.name.as_str()) {
                    tracing::warn!("a flag set name is defined twice, the first definition wins");
                    continue;
                }
                where_is.insert(entry.name.clone(), *place);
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
                if let Some(date) = out.modified.get(&entry.name) {
                    modified.insert(entry.name.clone(), *date);
                }
                states.push(state);
            }
        }
        let unread = slots
            .iter()
            .any(|slot| slot.as_ref().is_none_or(|out| out.unread));
        let degraded = slots.iter().flatten().any(|out| out.degraded);
        let incomplete = slots.iter().flatten().any(|out| out.incomplete);
        let empty = states.is_empty() && !incomplete;
        self.registry
            .store(Snapshot::new(states).with_modified(modified));
        if let Some(map) = &self.place_map {
            map.replace(where_is);
        }
        self.status.pass_done(unread, degraded, empty);
    }
}
