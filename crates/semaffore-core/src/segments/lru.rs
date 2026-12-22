//! A bounded cache of answers with a time to live, least recently used out first.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use semaffore_rules::SegmentState;

struct Entry {
    state: SegmentState,
    expires: Duration,
    tick: u64,
}

/// The cache of one lookup segment. Time is a monotonic offset given by the caller (an injected clock).
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use semaffore_core::segments::Lru;
/// use semaffore_rules::SegmentState;
///
/// let mut cache = Lru::new(2);
/// cache.put("user-1", SegmentState::Member, Duration::ZERO, Duration::from_secs(10));
/// assert_eq!(cache.get("user-1", Duration::from_secs(5)), Some(SegmentState::Member));
/// assert_eq!(cache.get("user-1", Duration::from_secs(10)), None);
/// ```
pub struct Lru {
    entries: HashMap<String, Entry>,
    order: BTreeMap<u64, String>,
    capacity: usize,
    tick: u64,
}

impl Lru {
    /// A cache of at most `capacity` entries.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: HashMap::new(),
            order: BTreeMap::new(),
            capacity,
            tick: 0,
        }
    }

    /// The live answer for `id`, which becomes the most recently used. An expired entry is removed.
    pub fn get(&mut self, id: &str, now: Duration) -> Option<SegmentState> {
        let entry = self.entries.get_mut(id)?;
        if entry.expires <= now {
            let tick = entry.tick;
            self.entries.remove(id);
            self.order.remove(&tick);
            return None;
        }
        self.order.remove(&entry.tick);
        self.tick = self.tick.saturating_add(1);
        entry.tick = self.tick;
        self.order.insert(self.tick, id.to_owned());
        Some(entry.state)
    }

    /// Store an answer until `now + ttl`; the least recently used entry goes when the cache is full.
    pub fn put(&mut self, id: &str, state: SegmentState, now: Duration, ttl: Duration) {
        if self.capacity == 0 {
            return;
        }
        if let Some(old) = self.entries.remove(id) {
            self.order.remove(&old.tick);
        }
        while self.entries.len() >= self.capacity {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.tick = self.tick.saturating_add(1);
        self.order.insert(self.tick, id.to_owned());
        self.entries.insert(
            id.to_owned(),
            Entry {
                state,
                expires: now.saturating_add(ttl),
                tick: self.tick,
            },
        );
    }

    /// Forget every entry.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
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
