//! The answers a lookup segment holds: `moka`'s bounded cache, least recently used out first, built lazily on first
//! insert so held and unused lookup segments allocate nothing.
//!
//! Each answer carries the instant it expires at, on the injected [`Ticker`](super::Ticker), and it is compared on
//! read. `moka` has no time to live of its own here: the bound on the entries bounds the memory, and an expired answer
//! that nothing reads again is evicted as any other.

use std::sync::OnceLock;
use std::time::Duration;

use moka::policy::EvictionPolicy;
use moka::sync::Cache;
use semaffore_rules::SegmentState;

/// An answer as it is held.
#[derive(Debug, Clone, Copy)]
pub(super) struct Held {
    pub(super) state: SegmentState,
    /// The generation of the segment that the answer was asked in.
    pub(super) epoch: u64,
    /// The instant of the ticker from which the answer is no longer served.
    pub(super) expires: Duration,
}

/// The cache of one lookup segment.
#[derive(Debug)]
pub(super) struct Answered {
    max_entries: usize,
    cache: OnceLock<Cache<Box<str>, Held>>,
}

impl Answered {
    /// At most `max_entries` answers; zero holds none. The backing cache is allocated on first insert.
    pub(super) const fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
            cache: OnceLock::new(),
        }
    }

    fn build(max_entries: usize) -> Cache<Box<str>, Held> {
        Cache::builder()
            .max_capacity(u64::try_from(max_entries).unwrap_or(u64::MAX))
            // the default policy may refuse a new answer when the cache is full
            .eviction_policy(EvictionPolicy::lru())
            .build()
    }

    /// The live answer for `id` of the generation `epoch` at `now`. An expired or stale-epoch one is removed.
    pub(super) fn get(&self, id: &str, epoch: u64, now: Duration) -> Option<SegmentState> {
        let cache = self.cache.get()?;
        let held = cache.get(id)?;
        if now >= held.expires || held.epoch != epoch {
            cache.invalidate(id);
            return None;
        }
        Some(held.state)
    }

    pub(super) fn put(&self, id: &str, held: Held) {
        if self.max_entries == 0 {
            return;
        }
        self.cache
            .get_or_init(|| Self::build(self.max_entries))
            .insert(Box::from(id), held);
    }

    /// Entries held now. `moka` counts after its pending work, which is done first.
    pub(super) fn len(&self) -> usize {
        let Some(cache) = self.cache.get() else {
            return 0;
        };
        cache.run_pending_tasks();
        usize::try_from(cache.entry_count()).unwrap_or(usize::MAX)
    }

    /// Forget every entry and run maintenance so cleared entries are reclaimed immediately.
    pub(super) fn clear(&self) {
        if let Some(cache) = self.cache.get() {
            cache.invalidate_all();
            cache.run_pending_tasks();
        }
    }
}
