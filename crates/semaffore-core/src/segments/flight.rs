//! Lookups of one `(segment, id)` that are in the store's hands: an evaluation that wants the same one waits for that
//! call and starts none (semaphore `resolver/inflight.go`).

use std::collections::HashMap;
use std::sync::Arc;

use semaffore_rules::SegmentState;
use tokio::sync::watch;

use super::lock;
use super::lru::Sharded;
use crate::poll;

/// What the call of a flight told of one lookup, before the segment's `onError`.
#[derive(Debug, Clone, Copy)]
pub(super) struct Told {
    pub(super) state: SegmentState,
    pub(super) failed: bool,
    pub(super) timed_out: bool,
    pub(super) class: Option<poll::Class>,
}

impl Told {
    /// A healthy answer.
    pub(super) const fn answered(state: SegmentState) -> Self {
        Self {
            state,
            failed: false,
            timed_out: false,
            class: None,
        }
    }
}

pub(super) type Waiting = watch::Receiver<Option<Told>>;

/// The flights of one segment, by id. An entry lives only while its call runs, so they are bounded by the requests in
/// progress.
#[derive(Debug)]
pub(super) struct Flights(Sharded<HashMap<String, (u64, Waiting)>>);

/// The part of the evaluation that makes the call. Dropped with nothing published (its request went away), the
/// waiters see the channel close and one of them makes the call.
pub(super) struct Lead {
    flights: Arc<Flights>,
    id: String,
    tx: watch::Sender<Option<Told>>,
}

/// What an evaluation does about a lookup the cache could not answer.
pub(super) enum Part {
    Lead(Lead),
    Wait(Waiting),
}

impl Flights {
    pub(super) fn new(shards: usize) -> Self {
        Self(Sharded::new(shards, |_| HashMap::new()))
    }

    /// Join the flight of `id`, or open one. A flight of an older generation of the segment is not joined: its answer
    /// is older than the change.
    pub(super) fn enlist(self: &Arc<Self>, id: &str, epoch: u64) -> Part {
        let mut flights = lock(self.0.of(id));
        if let Some((started, waiting)) = flights.get(id)
            && *started == epoch
        {
            return Part::Wait(waiting.clone());
        }
        let (tx, rx) = watch::channel(None);
        flights.insert(id.to_owned(), (epoch, rx));
        drop(flights);
        Part::Lead(Lead {
            flights: Arc::clone(self),
            id: id.to_owned(),
            tx,
        })
    }
}

impl Lead {
    fn leave(&self) {
        let mut flights = lock(self.flights.0.of(&self.id));
        let own = self.tx.subscribe();
        if flights
            .get(&self.id)
            .is_some_and(|(_, waiting)| waiting.same_channel(&own))
        {
            flights.remove(&self.id);
        }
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
