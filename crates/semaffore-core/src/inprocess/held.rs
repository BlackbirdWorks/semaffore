//! The sets of the snapshot segments that one answer is made of, so that its flags, its tag and its hashes tell of the
//! same members (port of semaphore `captureSnapshots` and `snapshotsMoved`).

use std::collections::BTreeMap;
use std::hash::{BuildHasher as _, RandomState};
use std::sync::Arc;
use std::sync::Weak;

use super::inline::HeldMembers;
use super::{FNV_OFFSET, count, inline::InlineLimits, mix_text};
use crate::{segments::Segments, state::FlagSetState};

/// The sets of the snapshot segments that the flags of a flag set use, as they were at one time. `M` holds a set:
/// [`Held`] keeps it alive, [`Seen`] does not.
pub(super) struct HeldBy<M> {
    /// None while in-process evaluation is off: then no set is looked at.
    limits: Option<InlineLimits>,
    groups: Vec<Group<M>>,
}

/// The sets as an answer is made of them.
pub(super) type Held = HeldBy<Arc<HeldMembers>>;

/// The sets that something was made of, without keeping one that a newer one replaced. A weak pointer keeps its
/// address taken, so no newer set is ever found at it.
pub(super) type Seen = HeldBy<Weak<HeldMembers>>;

struct Group<M> {
    segments: Arc<Segments>,
    sets: BTreeMap<String, HeldMemberSet<M>>,
}

struct HeldMemberSet<M> {
    members: M,
    /// What the answers tell of the members.
    hash: u64,
    /// A second hash of them under the key of their table, which tells the same members without keeping the old set.
    identity: u64,
}

impl<M> std::fmt::Debug for HeldBy<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the members are user data
        f.debug_struct("Held").finish_non_exhaustive()
    }
}

impl Held {
    pub(super) fn now(set: &FlagSetState, limits: Option<&InlineLimits>) -> Self {
        let mut out = Self {
            limits: limits.cloned(),
            groups: Vec::new(),
        };
        let Some(limits) = limits else {
            return out;
        };
        for (flag, terms) in set.terms.iter() {
            let Some(segments) = set.segments_of(flag) else {
                continue;
            };
            for term in terms.iter() {
                if out.find(segments, &term.name).is_some() {
                    continue;
                }
                let Some(members) = segments.held_members(&term.name) else {
                    continue;
                };
                let hash = members_hash(&members, limits.segment_ids);
                let identity = identity(&segments.identity, &members, limits.segment_ids);
                let set = HeldMemberSet {
                    members,
                    hash,
                    identity,
                };
                out.hold(segments, &term.name, set);
            }
        }
        out
    }

    /// Add the set of the segment `name` to the group of its segments.
    fn hold(&mut self, segments: &Arc<Segments>, name: &str, set: HeldMemberSet<Arc<HeldMembers>>) {
        let group = self
            .groups
            .iter_mut()
            .find(|group| Arc::ptr_eq(&group.segments, segments));
        if let Some(group) = group {
            group.sets.insert(name.to_owned(), set);
        } else {
            self.groups.push(Group {
                segments: Arc::clone(segments),
                sets: [(name.to_owned(), set)].into(),
            });
        }
    }

    /// The same, without keeping the sets.
    pub(super) fn seen(&self) -> Seen {
        HeldBy {
            limits: self.limits.clone(),
            groups: self
                .groups
                .iter()
                .map(|group| Group {
                    segments: Arc::clone(&group.segments),
                    sets: group
                        .sets
                        .iter()
                        .map(|(name, set)| {
                            let set = HeldMemberSet {
                                members: Arc::downgrade(&set.members),
                                hash: set.hash,
                                identity: set.identity,
                            };
                            (name.clone(), set)
                        })
                        .collect(),
                })
                .collect(),
        }
    }

    fn find(
        &self,
        segments: &Arc<Segments>,
        name: &str,
    ) -> Option<&HeldMemberSet<Arc<HeldMembers>>> {
        self.groups
            .iter()
            .find(|group| Arc::ptr_eq(&group.segments, segments))?
            .sets
            .get(name)
    }

    /// No set at all: what defines the segments, without their loaded members.
    pub(super) const fn none() -> Self {
        Self {
            limits: None,
            groups: Vec::new(),
        }
    }

    /// The set of a snapshot segment; none for another segment.
    pub(super) fn members(&self, segments: &Arc<Segments>, name: &str) -> Option<&HeldMembers> {
        self.find(segments, name).map(|set| set.members.as_ref())
    }

    /// No segment of the flag set is a snapshot segment.
    pub(super) const fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// The hash of the set of a snapshot segment; none for another segment.
    pub(super) fn hash(&self, segments: &Arc<Segments>, name: &str) -> Option<u64> {
        self.find(segments, name).map(|set| set.hash)
    }
}

/// The hash of a set, in no order. A set over the bound is never written, so its size alone tells it.
fn members_hash(members: &HeldMembers, bound: usize) -> u64 {
    let Some(members) = members else {
        return 0;
    };
    let size = mix_text(FNV_OFFSET, &count(members.len()).to_string());
    if members.len() > bound {
        return size;
    }
    members
        .iter()
        .fold(size, |sum, id| sum.wrapping_add(mix_text(FNV_OFFSET, id)))
}

/// The [`HeldMemberSet::identity`] of a set, in no order; 0 for a set over the bound, of which only the size is told.
fn identity(keyed: &RandomState, members: &HeldMembers, bound: usize) -> u64 {
    let Some(members) = members.as_ref().filter(|members| members.len() <= bound) else {
        return 0;
    };
    members
        .iter()
        .fold(0, |sum, id| sum.wrapping_add(keyed.hash_one(id)))
}

impl Seen {
    /// Does every segment still hold the set it held then?
    pub(super) fn is_current(&self, limits: Option<&InlineLimits>) -> bool {
        self.limits.as_ref() == limits
            && self.groups.iter().all(|group| {
                group.sets.iter().all(|(name, then)| {
                    group
                        .segments
                        .held_members(name)
                        .is_some_and(|now| Arc::as_ptr(&now) == then.members.as_ptr())
                })
            })
    }

    /// The sets again; none once one of them is gone, which a newer one then replaced.
    pub(super) fn upgrade(&self) -> Option<Held> {
        let mut groups = Vec::with_capacity(self.groups.len());
        for group in &self.groups {
            let mut sets = BTreeMap::new();
            for (name, set) in &group.sets {
                let set = HeldMemberSet {
                    members: set.members.upgrade()?,
                    hash: set.hash,
                    identity: set.identity,
                };
                sets.insert(name.clone(), set);
            }
            groups.push(Group {
                segments: Arc::clone(&group.segments),
                sets,
            });
        }
        Some(HeldBy {
            limits: self.limits.clone(),
            groups,
        })
    }

    /// Are the members the same, whether or not they were read again since?
    pub(super) fn same_members(&self, other: &Held) -> bool {
        self.limits == other.limits
            && self.groups.len() == other.groups.len()
            && self.groups.iter().zip(&other.groups).all(|(a, b)| {
                Arc::ptr_eq(&a.segments, &b.segments)
                    && a.sets.len() == b.sets.len()
                    && a.sets.iter().zip(&b.sets).all(|((name, x), (other, y))| {
                        name == other && x.hash == y.hash && x.identity == y.identity
                    })
            })
    }
}
