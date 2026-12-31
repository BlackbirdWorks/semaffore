//! What the holder and the watcher share: the bindings served and the state of a connection.

use std::collections::HashSet;
use std::sync::Arc;

use crate::{segments::Segments, state::Snapshot};

/// How many rounds a set that panicked is left alone: one that panics every time costs two log lines in 10 s, not
/// twenty in each second.
const REST_ROUNDS: u32 = 100;

/// The sets that panicked in a round, with the rounds each still rests.
#[derive(Default)]
pub(super) struct Resting(Vec<(Arc<Segments>, u32)>);

impl Resting {
    pub(super) fn round(&mut self) {
        self.0.retain_mut(|(_, left)| {
            *left = left.saturating_sub(1);
            *left > 0
        });
    }

    pub(super) fn holds(&self, set: &Arc<Segments>) -> bool {
        self.0.iter().any(|(resting, _)| Arc::ptr_eq(resting, set))
    }

    pub(super) fn add(&mut self, set: &Arc<Segments>) {
        self.0.push((Arc::clone(set), REST_ROUNDS));
    }
}

/// The segment bindings of the served flag sets, each once however many flag sets take it.
pub(super) fn bindings(snapshot: &Snapshot) -> impl Iterator<Item = &Arc<Segments>> {
    let mut seen = HashSet::new();
    snapshot
        .sets()
        .filter_map(|state| state.segments.as_ref())
        .flat_map(|handle| handle.0.bindings())
        .filter(move |set| seen.insert(Arc::as_ptr(set).addr()))
}

/// Does the store of `connection` fail for the segments served (semaphore `connectionFailing`)?
pub(super) fn connection_down<'a>(
    connection: &str,
    served: impl IntoIterator<Item = &'a Arc<Segments>>,
) -> bool {
    let (mut failing, mut total) = (0_usize, 0_usize);
    // each binding once: the flag sets that list one segments file share its segments
    for binding in served {
        let (lookups, sets_failing, sets) = binding.health(connection);
        if lookups {
            return true;
        }
        failing = failing.saturating_add(sets_failing);
        total = total.saturating_add(sets);
    }
    total > 0 && failing == total
}
