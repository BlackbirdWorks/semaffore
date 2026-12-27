//! A segment store whose calls a test counts, holds, fails or leaves unanswered.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use semaffore_core::{BoxFuture, Command, MetaRead, Reply, Store, StoreError};
use std::time::Duration;
use tokio::sync::{Semaphore, SemaphorePermit};

/// A segment store switched by its test. Its sets hold the ids that `member` says; every set exists.
///
/// A call is counted and announced on `began` when it is made. It then waits on `gate` while `open` is off, and answers
/// by the switches: `panics`, `fails` (a timeout), `down` (unavailable). `ended` tells that the future of a call is
/// gone, answered or dropped. With `hang` no method ever answers.
///
/// ```
/// use std::sync::atomic::Ordering;
/// use semaffore_core::{Store, StoreError};
/// use semaffore_testhelpers::SwitchStore;
///
/// let store = SwitchStore::answering();
/// store.down.store(true, Ordering::SeqCst);
/// let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let answer = runtime.block_on(store.round_trip(&[]));
/// assert!(matches!(answer, Err(StoreError::Unavailable)));
/// assert_eq!(store.calls(), 1);
/// ```
pub struct SwitchStore {
    /// Whether an id is in a set.
    pub member: fn(&str) -> bool,
    /// Calls wait on `gate` while this is off.
    pub open: AtomicBool,
    /// The calls let through while `open` is off: one for each permit.
    pub gate: Semaphore,
    /// A call gives its permit back, so one permit lets every waiting call through in turn.
    pub returns_permit: bool,
    /// Every call fails with a timeout.
    pub fails: AtomicBool,
    /// Every call fails as unavailable.
    pub down: AtomicBool,
    /// Every call panics.
    pub panics: AtomicBool,
    /// No method ever answers.
    pub hang: AtomicBool,
    /// The calls made.
    pub calls: AtomicUsize,
    /// What [`Store::reconnects`] answers.
    pub reconnects: AtomicU64,
    /// A permit for each call made.
    pub began: Semaphore,
    /// A permit for each call whose future is gone.
    pub ended: Semaphore,
}

impl SwitchStore {
    fn new(open: bool) -> Self {
        Self {
            member: |id| id == "alice",
            open: AtomicBool::new(open),
            gate: Semaphore::new(0),
            returns_permit: false,
            fails: AtomicBool::new(false),
            down: AtomicBool::new(false),
            panics: AtomicBool::new(false),
            hang: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            reconnects: AtomicU64::new(0),
            began: Semaphore::new(0),
            ended: Semaphore::new(0),
        }
    }

    /// A store whose calls answer at once. Its sets hold `alice`.
    #[must_use]
    pub fn answering() -> Self {
        Self::new(true)
    }

    /// A store whose calls answer only when the test lets them. Its sets hold `alice`.
    #[must_use]
    pub fn gated() -> Self {
        Self::new(false)
    }

    /// A store that never answers.
    #[must_use]
    pub fn silent() -> Self {
        let store = Self::new(true);
        store.hang.store(true, Ordering::SeqCst);
        store
    }

    /// The calls made so far.
    #[must_use]
    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// Wait until `calls` more calls are made.
    ///
    /// # Panics
    ///
    /// When `began` is closed.
    pub async fn began(&self, calls: u32) {
        let made = self
            .began
            .acquire_many(calls)
            .await
            .map(SemaphorePermit::forget);
        assert!(made.is_ok(), "the calls began");
    }

    /// Wait until `calls` more calls are gone. A call nobody drives would never end, so the wait is bounded by the
    /// paused clock.
    ///
    /// # Panics
    ///
    /// When the calls are not gone within the bound.
    pub async fn ended(&self, calls: u32) {
        let gone = tokio::time::timeout(Duration::from_secs(600), self.ended.acquire_many(calls));
        let gone = gone
            .await
            .map(|permits| permits.map(SemaphorePermit::forget));
        assert!(matches!(gone, Ok(Ok(()))), "the calls ended");
    }

    /// `answer`, or nothing ever when the store hangs.
    fn unless_hung<'a, T: Send + 'a>(&'a self, answer: T) -> BoxFuture<'a, T> {
        if self.hang.load(Ordering::SeqCst) {
            return Box::pin(std::future::pending());
        }
        Box::pin(std::future::ready(answer))
    }
}

/// Adds its permit when the future of a call is gone.
struct Ended<'a>(&'a Semaphore);

impl Drop for Ended<'_> {
    fn drop(&mut self) {
        self.0.add_permits(1);
    }
}

impl Store for SwitchStore {
    fn reconnects(&self) -> u64 {
        self.reconnects.load(Ordering::SeqCst)
    }

    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.began.add_permits(1);
        let ended = Ended(&self.ended);
        Box::pin(async move {
            let _ended = ended;
            if self.hang.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            if !self.open.load(Ordering::SeqCst)
                && let Ok(permit) = self.gate.acquire().await
                && !self.returns_permit
            {
                permit.forget();
            }
            assert!(
                !self.panics.load(Ordering::SeqCst),
                "the store client fails"
            );
            if self.fails.load(Ordering::SeqCst) {
                return Err(StoreError::Timeout);
            }
            if self.down.load(Ordering::SeqCst) {
                return Err(StoreError::Unavailable);
            }
            Ok(commands
                .iter()
                .map(|command| {
                    Ok(match command {
                        Command::Members { ids, .. } => {
                            Reply::Flags(ids.iter().map(|id| (self.member)(id)).collect())
                        }
                        Command::Exists { .. } => Reply::Exists(true),
                    })
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.unless_hung(Ok(None))
    }

    fn size<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        self.unless_hung(Ok(None))
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        self.unless_hung(Ok(vec![MetaRead::Absent; keys.len()]))
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.unless_hung(Ok(None))
    }
}
