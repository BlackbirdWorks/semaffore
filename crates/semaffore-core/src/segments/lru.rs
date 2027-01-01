//! The answers a lookup segment holds: `moka`'s bounded cache, least recently used out first, each answer with its own
//! time to live.
//!
//! The time to live runs on `moka`'s own clock (the system's monotonic one), which cannot be injected.

use std::time::{Duration, Instant};

use moka::Expiry;
use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use semaffore_rules::SegmentState;

/// An answer as it is held.
#[derive(Debug, Clone, Copy)]
pub(super) struct Held {
    pub(super) state: SegmentState,
    /// The generation of the segment that the answer was asked in.
    pub(super) epoch: u64,
    pub(super) ttl: Duration,
}

/// Each answer lives for the time it was stored with.
struct OwnTtl;

impl Expiry<String, Held> for OwnTtl {
    fn expire_after_create(&self, _: &String, held: &Held, _: Instant) -> Option<Duration> {
        Some(held.ttl)
    }

    fn expire_after_update(
        &self,
        _: &String,
        held: &Held,
        _: Instant,
        _: Option<Duration>,
    ) -> Option<Duration> {
        Some(held.ttl)
    }
}

/// The cache of one lookup segment.
#[derive(Debug)]
pub(super) struct Answered(Cache<String, Held>);

impl Answered {
    /// At most `max_entries` answers; zero holds none. Entries are allocated as they are used.
    pub(super) fn new(max_entries: usize) -> Self {
        Self(
            Cache::builder()
                .max_capacity(u64::try_from(max_entries).unwrap_or(u64::MAX))
                // the default policy may refuse a new answer when the cache is full
                .eviction_policy(EvictionPolicy::lru())
                .expire_after(OwnTtl)
                .build(),
        )
    }

    /// The live answer for `id` of the generation `epoch`.
    pub(super) fn get(&self, id: &str, epoch: u64) -> Option<SegmentState> {
        let held = self.0.get(id)?;
        (held.epoch == epoch).then_some(held.state)
    }

    pub(super) fn put(&self, id: &str, held: Held) {
        self.0.insert(id.to_owned(), held);
    }

    /// Entries held now. `moka` counts after its pending work, which is done first.
    pub(super) fn len(&self) -> usize {
        self.0.run_pending_tasks();
        usize::try_from(self.0.entry_count()).unwrap_or(usize::MAX)
    }

    /// Forget every entry.
    pub(super) fn clear(&self) {
        self.0.invalidate_all();
    }
}
