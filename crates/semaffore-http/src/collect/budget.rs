//! The limits of the collector and the memory its bodies may take.

use super::{CollectError, READ_SHARES};
use arc_swap::ArcSwap;
use semaffore_core::Registry;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

/// The limits of a request (`server.collector`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollectLimits {
    /// The largest body, in bytes (`maxBodySize`).
    pub body_bytes: u64,
    /// The most events (`maxEvents`).
    pub events: u64,
}

impl Default for CollectLimits {
    fn default() -> Self {
        Self {
            body_bytes: 16 * 1024 * 1024,
            events: 20_000,
        }
    }
}

/// The bytes that the bodies of the collector may hold at once.
///
/// The buffer of a body being read grows as its bytes arrive, and its capacity is taken from the share of its flag set
/// (`maxBodySize`) and from the total of all sets (four times that) before it grows, so a slow caller can use up the
/// share of its own flag set only. A buffer at least doubles while the shares have room, never past the declared length
/// or the limit; a body longer than its declared length is charged for all that arrives. Not counted: the old buffer while one is moved to a larger one, and a chunk as it arrives. Bodies are
/// decoded, which takes a multiple of their size, at most `maxBodySize` bytes of body at a time; the others wait, and
/// what they wait for is work of this process, never a client.
///
/// ```
/// use semaffore_http::Budget;
///
/// let budget = Budget::default();
/// assert_eq!((budget.free(1024), budget.refused(), budget.waited()), (4096, 0, 0));
/// ```
#[derive(Debug, Default)]
pub struct Budget {
    pub(super) reading: OnceLock<Arc<Semaphore>>,
    /// The share of each flag set that has sent a body, by its name; swapped whole when one is added, and the shares
    /// of flag sets that are no longer served go then ([`Budget::share`]).
    pub(super) sets: ArcSwap<BTreeMap<String, Arc<Semaphore>>>,
    pub(super) rewrites: AtomicU64,
    pub(super) decoding: OnceLock<Arc<Semaphore>>,
    pub(super) refused: AtomicU64,
    pub(super) waited: AtomicU64,
}

/// Whose share of the [`Budget`] a body takes.
#[derive(Clone, Copy)]
pub(super) struct Share<'a> {
    /// The name of the flag set.
    pub(super) set: &'a str,
    /// The largest body.
    pub(super) limit: u64,
    /// What tells the flag sets that are served.
    pub(super) registry: &'a Registry,
}

/// The bytes a body holds while it is read and decoded.
#[derive(Debug)]
pub(super) struct Held {
    pub(super) all: OwnedSemaphorePermit,
    pub(super) set: OwnedSemaphorePermit,
}

impl Held {
    pub(super) fn add(held: &mut Option<Self>, more: Self) {
        match held {
            Some(held) => {
                held.all.merge(more.all);
                held.set.merge(more.set);
            }
            None => *held = Some(more),
        }
    }
}

pub(super) fn semaphore(bytes: u64) -> Arc<Semaphore> {
    let bytes = usize::try_from(bytes).unwrap_or(usize::MAX);
    Arc::new(Semaphore::new(bytes.min(Semaphore::MAX_PERMITS)))
}

impl Budget {
    /// Requests refused since the start because the bytes were taken.
    #[must_use]
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }

    /// Requests that had to wait to be decoded, since the start.
    #[must_use]
    pub fn waited(&self) -> u64 {
        self.waited.load(Ordering::Relaxed)
    }

    /// The bytes not held by a body of any flag set, where `limit` is the largest body.
    #[must_use]
    pub fn free(&self, limit: u64) -> u64 {
        u64::try_from(self.reading(limit).available_permits()).unwrap_or(u64::MAX)
    }

    pub(super) fn reading(&self, limit: u64) -> &Arc<Semaphore> {
        self.reading
            .get_or_init(|| semaphore(limit.saturating_mul(READ_SHARES)))
    }

    /// The shares that are held: those of the flag sets that have sent a body, without the ones that went.
    ///
    /// ```
    /// assert_eq!(semaffore_http::Budget::default().shares(), 0);
    /// ```
    #[must_use]
    pub fn shares(&self) -> usize {
        self.sets.load().len()
    }

    /// How often the map of the shares was written again, since the start: once for each request that found no share of
    /// its flag set and wrote the map, however many shares that write added or removed.
    ///
    /// ```
    /// assert_eq!(semaffore_http::Budget::default().rewrites(), 0);
    /// ```
    #[must_use]
    pub fn rewrites(&self) -> u64 {
        self.rewrites.load(Ordering::Relaxed)
    }

    /// The share of a flag set. One that is there is read without a lock or an allocation. Adding one also drops the
    /// idle shares (all bytes free) of the flag sets that are no longer served.
    ///
    /// One race is left, for a flag set that was not served when the map was written and whose share looked idle then:
    /// a request that read the old map takes its bytes from the dropped share and keeps to it until it ends
    /// ([`Budget::try_take`]). A later request of that name makes a new share, so for a moment the name has two and may
    /// hold up to twice `maxBodySize`. The bytes of all flag sets together are a separate semaphore, `reading`, which
    /// every take also goes through, so their bound of four times `maxBodySize` holds.
    pub(super) fn share(&self, of: Share<'_>) -> Arc<Semaphore> {
        if let Some(share) = self.sets.load().get(of.set) {
            return Arc::clone(share);
        }
        let new = semaphore(of.limit);
        let whole = new.available_permits();
        let mut taken = Arc::clone(&new);
        self.sets.rcu(|sets| {
            // asked for anew on each try: a set that another request just added is served in what is published now
            let served = of.registry.peek();
            let mut sets = BTreeMap::clone(sets);
            sets.retain(|name, share| {
                served.told_set(name).is_some() || share.available_permits() < whole
            });
            taken = Arc::clone(
                sets.entry(of.set.to_owned())
                    .or_insert_with(|| Arc::clone(&new)),
            );
            sets
        });
        self.rewrites.fetch_add(1, Ordering::Relaxed);
        taken
    }

    /// Take more for the buffer of a request of the flag set `set` that holds `held`: the first of `sizes` that fits.
    /// Returns what was taken.
    pub(super) fn take(
        &self,
        share: Share<'_>,
        sizes: [usize; 3],
        held: &mut Option<Held>,
    ) -> Result<usize, CollectError> {
        let taken = sizes
            .into_iter()
            .find(|&bytes| self.try_take(share, bytes, held));
        taken.ok_or_else(|| {
            self.refused.fetch_add(1, Ordering::Relaxed);
            CollectError::Busy
        })
    }

    /// A body that holds bytes takes the rest from the same share, whatever the map says by then: the permits of two
    /// semaphores cannot be merged.
    pub(super) fn try_take(&self, share: Share<'_>, bytes: usize, held: &mut Option<Held>) -> bool {
        let Ok(bytes) = u32::try_from(bytes) else {
            return false;
        };
        let set = held.as_ref().map_or_else(
            || self.share(share),
            |held| Arc::clone(held.set.semaphore()),
        );
        // both or neither: what one of the two gave is given back at once
        let both = (
            set.try_acquire_many_owned(bytes).ok(),
            Arc::clone(self.reading(share.limit))
                .try_acquire_many_owned(bytes)
                .ok(),
        );
        let (Some(set), Some(all)) = both else {
            return false;
        };
        Held::add(held, Held { all, set });
        true
    }

    /// Wait until a body of `bytes` may be decoded.
    pub(super) async fn decode(
        &self,
        bytes: usize,
        limit: u64,
    ) -> Result<OwnedSemaphorePermit, CollectError> {
        let decoding = Arc::clone(self.decoding.get_or_init(|| semaphore(limit)));
        // a body is never over `limit`, so it fits when the others are done
        let bytes = u32::try_from(bytes).unwrap_or(u32::MAX);
        if let Ok(permit) = Arc::clone(&decoding).try_acquire_many_owned(bytes) {
            return Ok(permit);
        }
        self.waited.fetch_add(1, Ordering::Relaxed);
        decoding
            .acquire_many_owned(bytes)
            .await
            .map_err(|_| CollectError::Unread)
    }
}
