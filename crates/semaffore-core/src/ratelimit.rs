//! The request limit of a connection (`maxRequestsPerSecond`): a token bucket in front of a [`Source`].
//!
//! Port of semaphore's `objectstore/ratelimit`: one counter per connection shared by the listings and the reads, a
//! burst of one second's worth of requests, and a request over the limit is not made: it fails and the caller tries
//! again at its next poll. The clock is injected.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use crate::source::{BoxFuture, FolderPage, Object, ObjectInfo, Source, SourceError};

/// The text of the failure of a refused request.
pub(super) const REFUSED: &str = "request rate limit reached";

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

#[derive(Debug)]
struct Bucket {
    tokens: f64,
    last: Duration,
}

/// The limit itself: one token bucket per connection, shared by everything that makes requests through it.
///
/// An adapter that pages a listing takes one token per page; [`Limited`] takes one per call of a source that has no pages.
pub struct Limit {
    clock: Arc<dyn Elapsed>,
    requests: u32,
    per_second: f64,
    bucket: Mutex<Bucket>,
    refused: AtomicU64,
}

impl std::fmt::Debug for Limit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Limit")
            .field("per_second", &self.per_second)
            .finish_non_exhaustive()
    }
}

impl Limit {
    /// `per_second` requests per second, a burst of one second's worth (a limit of zero is no limit: do not build one).
    #[must_use]
    pub fn new(per_second: u32, clock: Arc<dyn Elapsed>) -> Self {
        let last = clock.elapsed();
        let rate = f64::from(per_second);
        Self {
            clock,
            requests: per_second,
            per_second: rate,
            bucket: Mutex::new(Bucket { tokens: rate, last }),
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
        let mut bucket = self
            .bucket
            .lock()
            .map_err(|_| SourceError::failed("limit"))?;
        // read under the lock: a caller with a later reading never moves `last` back for one with an earlier one
        let now = self.clock.elapsed();
        // a clock that steps backward adds nothing and takes nothing
        if let Some(gap) = now.checked_sub(bucket.last).filter(|g| !g.is_zero()) {
            bucket.tokens = self
                .per_second
                .min(gap.as_secs_f64().mul_add(self.per_second, bucket.tokens));
        }
        bucket.last = now;
        if bucket.tokens < 1.0 {
            self.refused.fetch_add(1, Ordering::AcqRel);
            return Err(SourceError::Throttled);
        }
        bucket.tokens -= 1.0;
        drop(bucket);
        Ok(())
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

    /// Requests that were not made because the limit was reached.
    pub fn refused(&self) -> u64 {
        self.limit.refused()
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

    fn request_limit(&self) -> Option<u32> {
        Some(self.limit.per_second())
    }
}
