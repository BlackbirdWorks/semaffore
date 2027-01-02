//! Lookups of one `(segment, id)` that are in the store's hands: an evaluation that wants the same one waits for that
//! call and starts none (semaphore `resolver/inflight.go`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use semaffore_rules::SegmentState;
use tokio::sync::watch;

use super::Why;
use super::meta::UnknownReason;
use crate::poll;

/// What the call of a flight told of one lookup, before the segment's `onError`.
#[derive(Debug, Clone, Copy)]
pub(super) struct Told {
    pub(super) state: SegmentState,
    pub(super) failed: bool,
    pub(super) timed_out: bool,
    pub(super) class: Option<poll::Class>,
    pub(super) reason: Option<UnknownReason>,
    /// Why the store was not asked; `None` for a call that was let through.
    pub(super) refusal: Option<Why>,
}

impl Told {
    /// A healthy answer.
    pub(super) const fn answered(state: SegmentState) -> Self {
        Self {
            state,
            failed: false,
            timed_out: false,
            class: None,
            reason: None,
            refusal: None,
        }
    }
}

pub(super) type Waiting = watch::Receiver<Option<Told>>;

/// The flights of one segment, by id. An entry lives only while its call runs, and a call ends at its bound, whether or
/// not a request still waits for it.
#[derive(Debug)]
pub(super) struct Flights(DashMap<Arc<str>, (u64, Waiting)>);

/// The locks of one flight map (a power of two, at least 2). The default is four for each CPU, allocated for every
/// lookup segment; an entry is held only for an insert or a removal, so a few are enough.
const SHARDS: usize = 4;

impl Default for Flights {
    fn default() -> Self {
        Self(DashMap::with_shard_amount(SHARDS))
    }
}

/// The right to make the call, moved into its task. Dropped with nothing published (the task panicked), the waiters
/// see the channel close and answer as after a failed call.
pub(super) struct Lead {
    flights: Arc<Flights>,
    id: Arc<str>,
    tx: watch::Sender<Option<Told>>,
    /// Avoids a second shard write lock in `Drop` after `publish` already removed the entry.
    left: AtomicBool,
}

/// What an evaluation does about a lookup the cache could not answer.
pub(super) enum Part {
    Lead(Lead),
    Wait(Waiting),
}

impl Flights {
    /// The ids whose call runs now.
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    /// Join the flight of `id`, or open one. A flight of an older generation of the segment is not joined: its answer
    /// is older than the change.
    pub(super) fn enlist(self: &Arc<Self>, id: &str, epoch: u64) -> Part {
        // fast read-lock path for coalesced waiters: zero allocation
        if let Some(flight) = self.0.get(id)
            && flight.0 == epoch
        {
            return Part::Wait(flight.1.clone());
        }
        let shared: Arc<str> = Arc::from(id);
        let tx = match self.0.entry(Arc::clone(&shared)) {
            // a caller that joins makes no channel of its own
            Entry::Occupied(flight) if flight.get().0 == epoch => {
                return Part::Wait(flight.get().1.clone());
            }
            Entry::Occupied(mut flight) => {
                let (tx, rx) = watch::channel(None);
                flight.insert((epoch, rx));
                tx
            }
            Entry::Vacant(free) => {
                let (tx, rx) = watch::channel(None);
                free.insert((epoch, rx));
                tx
            }
        };
        Part::Lead(Lead {
            flights: Arc::clone(self),
            id: shared,
            tx,
            left: AtomicBool::new(false),
        })
    }
}

impl Lead {
    fn leave(&self) {
        if self.left.swap(true, Ordering::AcqRel) {
            return;
        }
        let own = self.tx.subscribe();
        self.flights
            .0
            .remove_if(self.id.as_ref(), |_, (_, waiting)| {
                waiting.same_channel(&own)
            });
    }

    /// Give the answer to every waiter and close the flight to new ones.
    pub(super) fn publish(&self, told: Told) {
        self.leave();
        self.tx.send_replace(Some(told));
    }
}

impl Drop for Lead {
    fn drop(&mut self) {
        self.leave();
    }
}
