//! A usage sink whose answers a test scripts.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use semaffore_core::{AttemptId, BoxFuture, Settlement, UsageError, UsageRecord, UsageSink};

use crate::script::{Faults, Hold, lock};

/// What a fault of the sink is set on.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Every,
    FlagSet(String),
}

/// A usage sink behind a script: an export is noted, waits while it is held or for as long as it takes, fails as the
/// test has set it, and keeps the records of an export that answered `Ok`.
///
/// An export of a sink that was never held lets the other tasks run before it answers, as a store across a network
/// does. A held export waits for its [`Hold`] alone. An answer of [`UsageError::Lost`] opens its attempt, which ends
/// once [`UsageSink::settle`] answers it with anything but [`Settlement::Unknown`], or once it is abandoned. The kind
/// is `valkey`, and the other methods of the port keep their defaults.
///
/// ```
/// use semaffore_core::{UsageError, UsageSink};
/// use semaffore_testhelpers::ScriptedSink;
///
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let sink = ScriptedSink::new();
/// sink.fail_next(1, UsageError::Unavailable);
/// assert!(matches!(sink.export(&[], 0).await, Err(UsageError::Unavailable)));
/// assert!(sink.export(&[], 1).await.is_ok());
/// assert_eq!(sink.chunks().len(), 2);
/// # });
/// ```
#[derive(Default)]
pub struct ScriptedSink {
    written: Mutex<Vec<UsageRecord>>,
    chunks: Mutex<Vec<(String, usize)>>,
    faults: Faults<Target, UsageError>,
    hold: Mutex<Option<Arc<Hold>>>,
    takes: Mutex<Option<Duration>>,
    settlement: Mutex<Option<Settlement>>,
    settles: Mutex<u64>,
    open: Mutex<BTreeSet<u64>>,
}

impl ScriptedSink {
    /// A sink that writes every export at once.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::ScriptedSink::new().written().is_empty());
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Every following export fails with `error`.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSink::new().fail(semaffore_core::UsageError::ReadOnly);
    /// ```
    pub fn fail(&self, error: UsageError) {
        self.faults.set(Target::Every, None, error);
    }

    /// The next `count` exports fail with `error`, the later ones answer.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSink::new()
    ///     .fail_next(2, semaffore_core::UsageError::Unavailable);
    /// ```
    pub fn fail_next(&self, count: u32, error: UsageError) {
        self.faults.set(Target::Every, Some(count), error);
    }

    /// Every following export of a chunk of `flag_set` fails with `error`.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSink::new()
    ///     .fail_set("a", semaffore_core::UsageError::Refused);
    /// ```
    pub fn fail_set(&self, flag_set: &str, error: UsageError) {
        self.faults
            .set(Target::FlagSet(flag_set.to_owned()), None, error);
    }

    /// Takes every fault away.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSink::new().recover();
    /// ```
    pub fn recover(&self) {
        self.faults.clear();
    }

    /// Holds every following export until the handle lets it go.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSink::new().hold().release_all();
    /// ```
    #[must_use]
    pub fn hold(&self) -> Arc<Hold> {
        let hold = Arc::new(Hold::new());
        *lock(&self.hold) = Some(Arc::clone(&hold));
        hold
    }

    /// Every following export takes `time` on the clock of tokio before it answers: the slow store that a test is
    /// about, not a wait of the test.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSink::new().takes(std::time::Duration::from_secs(8));
    /// ```
    pub fn takes(&self, time: Duration) {
        *lock(&self.takes) = Some(time);
    }

    /// What [`UsageSink::settle`] answers from now on; [`Settlement::NotApplied`] until this is called.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSink::new().settles(semaffore_core::Settlement::Unknown);
    /// ```
    pub fn settles(&self, settlement: Settlement) {
        *lock(&self.settlement) = Some(settlement);
    }

    /// The records of the exports that answered `Ok`, in the order they ended.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::ScriptedSink::new().written().is_empty());
    /// ```
    #[must_use]
    pub fn written(&self) -> Vec<UsageRecord> {
        lock(&self.written).clone()
    }

    /// The flag set and the chunk number of every export made so far, held and failed ones included. The flag set of
    /// an export with no record is empty.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::ScriptedSink::new().chunks().is_empty());
    /// ```
    #[must_use]
    pub fn chunks(&self) -> Vec<(String, usize)> {
        lock(&self.chunks).clone()
    }

    /// The questions about a lost answer asked so far.
    ///
    /// ```
    /// assert_eq!(semaffore_testhelpers::ScriptedSink::new().settle_calls(), 0);
    /// ```
    #[must_use]
    pub fn settle_calls(&self) -> u64 {
        *lock(&self.settles)
    }

    async fn scripted(&self, records: &[UsageRecord], index: usize) -> Result<(), UsageError> {
        let flag_set = records
            .first()
            .map_or_else(String::new, |record| record.flag_set.clone());
        lock(&self.chunks).push((flag_set.clone(), index));
        self.waited().await;
        let fault = self
            .faults
            .take(&Target::Every)
            .or_else(|| self.faults.take(&Target::FlagSet(flag_set)));
        if let Some(error) = fault {
            return Err(self.opened(error));
        }
        lock(&self.written).extend_from_slice(records);
        Ok(())
    }

    async fn waited(&self) {
        let hold = lock(&self.hold).clone();
        match hold {
            Some(hold) => hold.pass().await,
            None => tokio::task::yield_now().await,
        }
        let takes = *lock(&self.takes);
        if let Some(time) = takes {
            tokio::time::sleep(time).await;
        }
    }

    fn opened(&self, error: UsageError) -> UsageError {
        if let UsageError::Lost(AttemptId(id)) = error {
            lock(&self.open).insert(id);
        }
        error
    }
}

impl UsageSink for ScriptedSink {
    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(self.scripted(records, index))
    }

    fn settle(&self, attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async move {
            {
                let mut settles = lock(&self.settles);
                *settles = settles.saturating_add(1);
            }
            let settlement = lock(&self.settlement).unwrap_or(Settlement::NotApplied);
            if settlement != Settlement::Unknown {
                lock(&self.open).remove(&attempt.0);
            }
            settlement
        })
    }

    fn abandon(&self, attempt: AttemptId) {
        lock(&self.open).remove(&attempt.0);
    }

    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn open_attempts(&self) -> usize {
        lock(&self.open).len()
    }
}
