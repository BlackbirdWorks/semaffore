//! The optional cap on the store calls of lookups that run at once on one connection
//! (`segments.resolver.default.concurrency`), an addition over semaphore. Nothing queues at it: a call over the cap is
//! refused, and its lookups follow their `onError`. Only a lookup that the cache could not answer comes here.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Refusals are over once a call is let through this long after the last one. Under a steady overload calls are let
/// through and refused in turn, which is one state, told once.
const QUIET: Duration = Duration::from_secs(10);

/// The places of one connection, one for all flag sets.
#[derive(Debug)]
pub(super) struct Gate {
    places: Arc<Semaphore>,
    limit: usize,
    /// Set from the first refusal until the refusals are told as over.
    refusing: AtomicBool,
    /// Clock offset of the last refusal, in milliseconds.
    refused_at: AtomicU64,
}

impl Gate {
    pub(super) fn new(limit: usize) -> Self {
        let limit = limit.min(Semaphore::MAX_PERMITS);
        Self {
            places: Arc::new(Semaphore::new(limit)),
            limit,
            refusing: AtomicBool::new(false),
            refused_at: AtomicU64::new(0),
        }
    }

    pub(super) const fn limit(&self) -> usize {
        self.limit
    }

    /// Is every place taken?
    pub(super) fn full(&self) -> bool {
        self.places.available_permits() == 0
    }

    /// Note a call that got no place: the first one since the refusals were over is told.
    pub(super) fn refuse(&self, connection: &str, now: Duration) {
        self.refused_at.store(millis(now), Ordering::Relaxed);
        if !self.refusing.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                connection,
                limit = self.limit,
                "segment lookups are over the concurrency limit of the connection: the excess is not sent to the \
                 store and follows the onError of its segment"
            );
        }
    }

    /// A place for one store call, free again when the permit is dropped; `None` when all are taken.
    pub(super) fn enter(&self, connection: &str, now: Duration) -> Option<OwnedSemaphorePermit> {
        let Ok(place) = Arc::clone(&self.places).try_acquire_owned() else {
            self.refuse(connection, now);
            return None;
        };
        if self.refusing.load(Ordering::Relaxed)
            && millis(now).saturating_sub(self.refused_at.load(Ordering::Relaxed)) >= millis(QUIET)
            && self.refusing.swap(false, Ordering::Relaxed)
        {
            tracing::info!(
                connection,
                limit = self.limit,
                "segment lookups are within the concurrency limit of the connection again"
            );
        }
        Some(place)
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}
