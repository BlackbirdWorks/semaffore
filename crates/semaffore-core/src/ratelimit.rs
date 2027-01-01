//! The request limit of a connection (`maxRequestsPerSecond`): a token bucket in front of a [`Source`].
//!
//! Port of semaphore's `objectstore/ratelimit`: one limiter per connection shared by the listings and the reads, a
//! burst of one second's worth of requests, and a request over the limit is not made: it fails and the caller tries
//! again at its next poll. The limiter is `governor`'s (GCRA), on the injected clock.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use governor::clock::Clock;
use governor::middleware::NoOpMiddleware;
use governor::state::{InMemoryState, NotKeyed};
use governor::{Quota, RateLimiter};
use tokio::time::Instant;

use crate::source::{Asked, BoxFuture, FolderPage, Object, ObjectInfo, Source, SourceError};

/// A monotonic clock: the time since some fixed start.
pub trait Elapsed: Send + Sync {
    /// Time since the start of the clock.
    fn elapsed(&self) -> Duration;
}

/// The real clock. It reads the tokio clock, which a test with paused time holds still.
#[derive(Debug)]
pub struct Monotonic(Instant);

impl Monotonic {
    /// A clock that starts now.
    #[must_use]
    pub fn start() -> Self {
        Self(Instant::now())
    }
}

impl Elapsed for Monotonic {
    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
}

/// The injected clock, as `governor` reads it.
#[derive(Clone)]
struct Injected(Arc<dyn Elapsed>);

impl Clock for Injected {
    type Instant = Duration;

    fn now(&self) -> Duration {
        self.0.elapsed()
    }
}

type Gcra = RateLimiter<NotKeyed, InMemoryState, Injected, NoOpMiddleware<Duration>>;

/// The limit itself: one limiter per connection, shared by everything that makes requests through it.
///
/// An adapter that pages a listing takes one request per page; [`Limited`] takes one per call of a source that has no
/// pages.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{Limit, Monotonic, SourceError};
///
/// let limit = Limit::new(1, Arc::new(Monotonic::start()));
/// assert_eq!(limit.take(), Ok(()));
/// assert_eq!(limit.take(), Err(SourceError::Throttled));
/// assert_eq!(limit.refused(), 1);
/// ```
pub struct Limit {
    requests: u32,
    /// None when the limit is zero: nothing is let through.
    gcra: Option<Gcra>,
    refused: AtomicU64,
}

impl std::fmt::Debug for Limit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Limit")
            .field("per_second", &self.requests)
            .finish_non_exhaustive()
    }
}

impl Limit {
    /// `per_second` requests per second, a burst of one second's worth (a limit of zero is no limit: do not build one).
    #[must_use]
    pub fn new(per_second: u32, clock: Arc<dyn Elapsed>) -> Self {
        let gcra = NonZeroU32::new(per_second)
            .map(|rate| RateLimiter::direct_with_clock(Quota::per_second(rate), Injected(clock)));
        Self {
            requests: per_second,
            gcra,
            refused: AtomicU64::new(0),
        }
    }

    /// The requests per second of the limit.
    #[must_use]
    pub const fn per_second(&self) -> u32 {
        self.requests
    }

    /// Requests that were not made because the limit was reached.
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Acquire)
    }

    /// Use one request of the limit.
    ///
    /// # Errors
    /// [`SourceError::Throttled`] when none is left.
    pub fn take(&self) -> Result<(), SourceError> {
        if self.gcra.as_ref().is_some_and(|gcra| gcra.check().is_ok()) {
            return Ok(());
        }
        self.refused.fetch_add(1, Ordering::AcqRel);
        Err(SourceError::Throttled)
    }
}

/// A source whose calls go through a [`Limit`], one request per call.
pub struct Limited<S> {
    inner: S,
    limit: Arc<Limit>,
}

impl<S: Source> Limited<S> {
    /// `inner` behind a limit that the caller keeps, to read its count while the source is in use.
    pub const fn behind(inner: S, limit: Arc<Limit>) -> Self {
        Self { inner, limit }
    }
}

impl<S: Source> Source for Limited<S> {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            self.limit.take()?;
            self.inner.list(prefix).await
        })
    }

    fn list_paged<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            if let Err(refused) = self.limit.take() {
                return (Err(refused), false);
            }
            self.inner.list_paged(prefix).await
        })
    }

    fn list_bounded<'a>(
        &'a self,
        prefix: &'a str,
        max_keys: usize,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            if let Err(refused) = self.limit.take() {
                return (Err(refused), false);
            }
            self.inner.list_bounded(prefix, max_keys).await
        })
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            if let Err(refused) = self.limit.take() {
                return (Err(refused), false);
            }
            self.inner.head(key).await
        })
    }

    fn head_in_reached<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            if let Err(refused) = self.limit.take() {
                return (Err(refused), false);
            }
            self.inner.head_in_reached(key).await
        })
    }

    fn lists_folders(&self) -> bool {
        self.inner.lists_folders()
    }

    fn list_folder<'a>(
        &'a self,
        folder: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FolderPage, SourceError>> {
        Box::pin(async move {
            self.limit.take()?;
            self.inner.list_folder(folder, token).await
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.limit.take()?;
            self.inner.read(key).await
        })
    }

    fn forget_listing(&self, place: &str) {
        self.inner.forget_listing(place);
    }

    fn asked_wait(&self) -> Option<Asked> {
        self.inner.asked_wait()
    }

    fn request_limit(&self) -> Option<u32> {
        Some(self.limit.per_second())
    }
}
