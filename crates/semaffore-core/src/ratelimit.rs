//! The request limit of a connection (`maxRequestsPerSecond`): a token bucket in front of a [`Source`].
//!
//! Port of semaphore's `objectstore/ratelimit`: one counter per connection shared by the listings and the reads, a
//! burst of one second's worth of requests, and a request over the limit is not made: it fails and the caller tries
//! again at its next poll. The clock is injected.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::source::{BoxFuture, Object, ObjectInfo, Source, SourceError};

/// The text of the failure of a refused request.
pub const REFUSED: &str = "request rate limit reached";

/// A monotonic clock: the time since some fixed start.
pub trait Elapsed: Send + Sync {
    /// Time since the start of the clock.
    fn elapsed(&self) -> Duration;
}

/// The real clock.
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

/// A source whose requests go through a limit of requests per second.
pub struct Limited<S, C> {
    inner: S,
    clock: C,
    per_second: f64,
    bucket: Mutex<Bucket>,
    refused: AtomicU64,
}

impl<S: Source, C: Elapsed> Limited<S, C> {
    /// `inner` behind `per_second` requests per second (a limit of zero is no limit, the caller does not wrap).
    pub fn new(inner: S, per_second: u32, clock: C) -> Self {
        let last = clock.elapsed();
        let rate = f64::from(per_second);
        Self {
            inner,
            clock,
            per_second: rate,
            bucket: Mutex::new(Bucket { tokens: rate, last }),
            refused: AtomicU64::new(0),
        }
    }

    /// Requests that were not made because the limit was reached.
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Acquire)
    }

    fn take(&self) -> Result<(), SourceError> {
        let now = self.clock.elapsed();
        let mut bucket = self
            .bucket
            .lock()
            .map_err(|_| SourceError::Failed("limit".to_owned()))?;
        // a clock that steps backward adds nothing and takes nothing
        if let Some(gap) = now.checked_sub(bucket.last).filter(|g| !g.is_zero()) {
            bucket.tokens = self
                .per_second
                .min(gap.as_secs_f64().mul_add(self.per_second, bucket.tokens));
        }
        bucket.last = now;
        if bucket.tokens < 1.0 {
            self.refused.fetch_add(1, Ordering::AcqRel);
            return Err(SourceError::Failed(REFUSED.to_owned()));
        }
        bucket.tokens -= 1.0;
        drop(bucket);
        Ok(())
    }
}

impl<S: Source, C: Elapsed> Source for Limited<S, C> {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            self.take()?;
            self.inner.list(prefix).await
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            self.take()?;
            self.inner.read(key).await
        })
    }
}
