//! What the in-process providers are given of the segments: the members that go into the rules (port of semaphore
//! `flagruntime/segcatalog.go`, `captureSnapshots` and `inlineFlag`).

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use semaffore_config::SegmentOnError;
use semaffore_rules::MemberList;

use super::DialState;
use super::Normalize;
use super::Segments;
use super::bump;
use super::lock;
use crate::HeldMembers;
use crate::NoList;
use crate::inprocess::InlineLimits;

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

    /// How many times the members of a segment were written as the list of a rule, for the in-process providers. It
    /// stays 0 while `server.inProcessEvaluation` is off.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// assert_eq!(segments.member_lists(), 0);
    /// ```
    #[must_use]
    pub fn member_lists(&self) -> u64 {
        self.stats.member_lists.load(Ordering::Relaxed)
    }

    /// How many sets of snapshot segments are in memory: one for each loaded segment, more while something keeps a set
    /// that a newer one replaced.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// assert_eq!(segments.member_generations(), 0);
    /// ```
    #[must_use]
    pub fn member_generations(&self) -> usize {
        self.snapshots
            .values()
            .map(|snap| {
                lock(&snap.generations)
                    .iter()
                    .filter(|set| set.strong_count() > 0)
                    .count()
            })
            .sum()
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
        bump(&self.stats.member_lists, 1);
        MemberList::new(members.iter().map(String::as_str)).map_err(NoList::Member)
    }
}

/// The bytes of all the ids, and of the longest.
fn measure(members: &HashSet<String>) -> (usize, usize) {
    members.iter().fold((0, 0), |(size, longest), id| {
        (size.saturating_add(id.len()), longest.max(id.len()))
    })
}
