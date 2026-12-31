//! What the in-process providers are given of the segments: the members that go into the rules (port of semaphore
//! `flagruntime/segcatalog.go`, `captureSnapshots` and `inlineFlag`).

use crate::store::{DialState, Members};
use std::sync::Arc;

use semaffore_config::SegmentOnError;
use semaffore_rules::MemberList;

use super::{Normalize, Segments};
use crate::inprocess::InlineLimits;

/// The set of a snapshot segment; none before the first load, and for a missing set that means unknown.
pub(crate) type HeldMembers = Option<Members>;

/// What the in-process providers are told of a segment definition.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Definition {
    /// The hash of the definition as it is written, with its members.
    pub(crate) hash: u64,
    /// The mode of a segment that is in a store; none for one whose members are written in the file.
    pub(crate) mode: Option<semaffore_config::Mode>,
}

/// Why the members of a segment are not written into a rule. It names no member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum NoList {
    #[error("the segment has no members in the relay")]
    NoMembers,
    #[error("the failure policy of the segment is not notMember")]
    FailurePolicy,
    #[error("the relay normalizes the ids of the segment")]
    Normalized,
    #[error("the segment is not loaded yet")]
    NotLoaded,
    #[error("a segment has {count} ids, the bound is {bound}")]
    Ids { count: usize, bound: usize },
    #[error("a member is longer than the {0} bytes that the relay looks up")]
    LongMember(usize),
    #[error("a segment has {size} bytes of ids, the bound is {bound}")]
    Bytes { size: usize, bound: usize },
    #[error(transparent)]
    Member(semaffore_rules::NotWritable),
}

impl Segments {
    /// The set that a snapshot segment holds now; none when `name` is no snapshot segment that is served.
    pub(crate) fn held_members(&self, name: &str) -> Option<Arc<HeldMembers>> {
        Some(self.snapshots.get(name)?.members.load_full())
    }

    /// Whether the readiness waits for the first load of a snapshot segment: not once a dial of its store has failed.
    pub(crate) fn is_awaited(&self, name: &str) -> bool {
        self.snapshots
            .get(name)
            .and_then(|snap| self.stores.get(&snap.spec.connection))
            .is_some_and(|store| store.dial_state() != DialState::Failed)
    }

    /// Whether the set of a snapshot segment may go into a rule, whatever it holds.
    pub(crate) fn writable(&self, name: &str) -> Result<(), NoList> {
        match self.snapshots.get(name) {
            None => Err(NoList::NoMembers),
            Some(snap) if snap.spec.on_error != SegmentOnError::NotMember => {
                Err(NoList::FailurePolicy)
            }
            Some(snap) if snap.spec.normalize != Normalize::None => Err(NoList::Normalized),
            Some(_) => Ok(()),
        }
    }

    /// The members of `name` as the list of a rule; `held` is the set of a snapshot segment that the answer is made of.
    pub(crate) fn member_list(
        &self,
        name: &str,
        held: Option<&HeldMembers>,
        limits: &InlineLimits,
    ) -> Result<MemberList, NoList> {
        let members = if self.snapshots.contains_key(name) {
            self.writable(name)?;
            held.and_then(Option::as_ref).ok_or(NoList::NotLoaded)?
        } else {
            self.statics.get(name).ok_or(NoList::NoMembers)?
        };
        if members.len() > limits.segment_ids {
            return Err(NoList::Ids {
                count: members.len(),
                bound: limits.segment_ids,
            });
        }
        let (size, longest) = measure(members);
        if self.snapshots.contains_key(name) && longest > self.max_id {
            return Err(NoList::LongMember(self.max_id));
        }
        if size > limits.segment_bytes {
            return Err(NoList::Bytes {
                size,
                bound: limits.segment_bytes,
            });
        }
        self.states.count_member_list();
        MemberList::new(members.iter()).map_err(NoList::Member)
    }
}

/// The bytes of all the ids, and of the longest.
fn measure(members: &Members) -> (usize, usize) {
    members.iter().fold((0, 0), |(size, longest), id| {
        (size.saturating_add(id.len()), longest.max(id.len()))
    })
}
