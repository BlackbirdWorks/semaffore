//! What the in-process providers are given of the segments: the members that go into the rules (port of semaphore
//! `flagruntime/segcatalog.go`, `captureSnapshots` and `inlineFlag`).

use crate::store::{DialState, Members};
use std::sync::Arc;

use semaffore_config::SegmentOnError;
use semaffore_rules::MemberList;

use super::{Normalize, Segments};
use crate::inprocess::{HeldMembers, InlineLimits, NoList};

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
