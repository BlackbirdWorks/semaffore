//! A bounded cache of answers with a time to live, least recently used out first.

use std::hash::{BuildHasher, RandomState};
use std::sync::Mutex;
use std::time::Duration;

use lru::LruCache;
use semaffore_rules::SegmentState;

use super::lock;

/// Locks of a cache when `lru.shards` is not set (semaphore `DefaultShards`).
pub(super) const DEFAULT_SHARDS: usize = 16;

/// The most locks one cache has, whatever a document asks: they are allocated when the segment is built, and a
/// failed allocation aborts the process. semaphore has no bound here.
const MAX_SHARDS: usize = 4096;

/// Independent small locks, one chosen by the hash of the key (semaphore `lrucache`): no lock is shared by all keys,
/// and none is held across a wait.
#[derive(Debug)]
pub(super) struct Sharded<T> {
    first: Mutex<T>,
    rest: Box<[Mutex<T>]>,
    seed: RandomState,
}

impl<T> Sharded<T> {
    /// `count` shards, at least one; `make` is given the place of each.
    pub(super) fn new(count: usize, make: impl FnMut(usize) -> T) -> Self {
        let mut make = make;
        Self {
            first: Mutex::new(make(0)),
            rest: (1..count).map(|at| Mutex::new(make(at))).collect(),
            seed: RandomState::new(),
        }
    }

    fn all(&self) -> impl Iterator<Item = &Mutex<T>> {
        std::iter::once(&self.first).chain(&self.rest)
    }

    /// The shard of `key`.
    pub(super) fn of(&self, key: &str) -> &Mutex<T> {
        let count = u64::try_from(self.rest.len().saturating_add(1)).unwrap_or(1);
        let at = self.seed.hash_one(key).checked_rem(count).unwrap_or(0);
        usize::try_from(at)
            .ok()
            .and_then(|at| at.checked_sub(1))
            .and_then(|at| self.rest.get(at))
            .unwrap_or(&self.first)
    }
}

/// The cache of one lookup segment in shards. `max_entries` bounds the whole: there are at most that many shards (and
/// never more than 4096), and the first ones take the remainder. Entries are allocated as they are used.
#[derive(Debug)]
pub(super) struct ShardedLru(Sharded<Lru>);

impl ShardedLru {
    pub(super) fn new(max_entries: usize, shards: usize) -> Self {
        let count = shards.min(max_entries).clamp(1, MAX_SHARDS);
        let base = max_entries.checked_div(count).unwrap_or(0);
        let extra = max_entries.checked_rem(count).unwrap_or(0);
        Self(Sharded::new(count, |at| {
            Lru::new(base.saturating_add(usize::from(at < extra)))
        }))
    }

    pub(super) fn get(&self, id: &str, now: Duration) -> Option<SegmentState> {
        lock(self.0.of(id)).get(id, now)
    }

    /// [`Lru::put`] if `current` still says so under the lock of the shard.
    pub(super) fn put_if(
        &self,
        id: &str,
        state: SegmentState,
        (now, ttl): (Duration, Duration),
        current: impl FnOnce() -> bool,
    ) {
        let mut shard = lock(self.0.of(id));
        if current() {
            shard.put(id, state, now, ttl);
        }
    }

    /// Entries held now: the length of each shard in turn, under the lock a lookup takes.
    pub(super) fn len(&self) -> usize {
        self.0
            .all()
            .fold(0, |sum, shard| sum.saturating_add(lock(shard).len()))
    }

    /// Forget every entry, one shard after the other.
    pub(super) fn clear(&self) {
        for shard in self.0.all() {
            lock(shard).clear();
        }
    }
}

#[derive(Debug)]
struct Entry {
    state: SegmentState,
    expires: Duration,
}

/// The cache of one lookup segment. Time is a monotonic offset given by the caller (an injected clock).
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use semaffore_core::Lru;
/// use semaffore_rules::SegmentState;
///
/// let mut cache = Lru::new(2);
/// cache.put("user-1", SegmentState::Member, Duration::ZERO, Duration::from_secs(10));
/// assert_eq!(cache.get("user-1", Duration::from_secs(5)), Some(SegmentState::Member));
/// assert_eq!(cache.get("user-1", Duration::from_secs(10)), None);
/// ```
#[derive(Debug)]
pub struct Lru {
    /// Unbounded so that entries are allocated as they are used; [`Self::put`] holds the bound.
    entries: LruCache<String, Entry>,
    capacity: usize,
}

impl Lru {
    /// A cache of at most `capacity` entries.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: LruCache::unbounded(),
            capacity,
        }
    }

    /// The live answer for `id`, which becomes the most recently used. An expired entry is removed.
    pub fn get(&mut self, id: &str, now: Duration) -> Option<SegmentState> {
        let entry = self.entries.get_mut(id)?;
        if entry.expires <= now {
            self.entries.pop(id);
            return None;
        }
        Some(entry.state)
    }

    /// Store an answer until `now + ttl`; the least recently used entry goes when the cache is full.
    pub fn put(&mut self, id: &str, state: SegmentState, now: Duration, ttl: Duration) {
        if self.capacity == 0 {
            return;
        }
        let entry = Entry {
            state,
            expires: now.saturating_add(ttl),
        };
        if let Some(held) = self.entries.get_mut(id) {
            *held = entry;
            return;
        }
        while self.entries.len() >= self.capacity {
            if self.entries.pop_lru().is_none() {
                break;
            }
        }
        self.entries.put(id.to_owned(), entry);
    }

    /// Forget every entry.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Entries held now.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// No entry held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::{ShardedLru, lock};
    use rstest::rstest;

    // semaphore `lrucache.New`: at most `max_entries` shards, the remainder to the first, the bound exact
    #[rstest]
    #[case::the_remainder_goes_to_the_first_shards(10, 4, &[3, 3, 2, 2])]
    #[case::fewer_entries_than_shards(3, 16, &[1, 1, 1])]
    #[case::no_entries(0, 16, &[0])]
    fn the_bound_is_split_over_the_shards_as_semaphore_splits_it(
        #[case] entries: usize,
        #[case] shards: usize,
        #[case] want: &[usize],
    ) {
        let cache = ShardedLru::new(entries, shards);
        let got: Vec<usize> = cache.0.all().map(|s| lock(s).capacity).collect();
        assert_eq!(got, want);
    }
}
