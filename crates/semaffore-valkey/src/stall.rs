//! A cluster client that stops following its cluster is made again.
//!
//! A primary that is silent (hung host, frozen process, dropped packets) keeps its connections open. The cluster
//! client of GLIDE reads the slots again by asking its nodes, the silent one among them, with no bound on the answer
//! (`glide-core` 0.3.0 gives `ClusterClientBuilder` no `response_timeout`, so `glide-core-engine` waits for ever), so
//! neither its periodic check nor a `MOVED` moves it to the promoted replica. A new client has no connection to the
//! silent node and reads the slots from those that answer. semaphore's library (`valkey-go`) closes a connection whose
//! ping is not answered in `ConnWriteTimeout` and reads the slots again.

use std::sync::PoisonError;
use std::time::Duration;
use tokio::time::Instant;

use crate::Stall;

/// The unanswered calls that make a client be made again: one or two come of a slow moment.
const CALLS: u32 = 3;
/// The time they are counted in: room for three calls of the longest default bound (the usage flush, 30 seconds).
const WINDOW: Duration = Duration::from_secs(120);
/// A call that was not answered for this long counts for [`CALLS`]: far past what a serving node takes, and the usage
/// flush then needs one bound of its own, not three.
const LONG: Duration = Duration::from_secs(5);
/// The least time between two new clients: a new one needs the connect timeout (5 s) and the cluster may not have
/// promoted a replica yet.
const PAUSE: Duration = Duration::from_secs(10);

impl Stall {
    /// Counts a call that was not answered after `waited`. True when the client is to be made again: the one caller
    /// that gets it makes it.
    pub(super) fn unanswered(&self, waited: Duration) -> bool {
        let now = Instant::now();
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if seen
            .first
            .is_none_or(|first| now.duration_since(first) > WINDOW)
        {
            seen.first = Some(now);
            seen.count = 0;
        }
        seen.count = seen
            .count
            .saturating_add(if waited >= LONG { CALLS } else { 1 });
        if seen.count < CALLS
            || seen
                .made
                .is_some_and(|made| now.duration_since(made) < PAUSE)
        {
            return false;
        }
        seen.count = 0;
        seen.first = None;
        seen.made = Some(now);
        true
    }
}
