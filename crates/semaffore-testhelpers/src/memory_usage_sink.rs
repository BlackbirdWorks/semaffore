//! [`MemoryUsageSink`], the one usage sink double of the workspace. A test that needs a new behaviour of the
//! [`UsageSink`] port from a double adds it here, so that a change of the port is made in one place.

use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use semaffore_core::{AttemptId, BoxFuture, Settlement, UsageError, UsageRecord, UsageSink};

use crate::script::{Faults, Hold};

/// What a standing fault of the sink is set on.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    Every,
    FlagSet(String),
}

/// The attempts of the lost answers.
#[derive(Default)]
struct Attempts {
    /// Every id given so far: none is given twice.
    given: BTreeSet<u64>,
    open: BTreeSet<u64>,
}

/// A usage sink that records every batch it takes, behind a script.
///
/// An export is noted ([`MemoryUsageSink::chunks`]), waits while it is held, then for the time of
/// [`MemoryUsageSink::takes`], and then answers: the next of the answers of [`MemoryUsageSink::script`]; when there is
/// none, the fault of every export, then the fault of its flag set; and `Ok` without either. A batch is recorded when
/// its export answers `Ok`, or is lost after [`MemoryUsageSink::apply_when_lost`]. A refused batch is not recorded.
/// An export that is neither held nor slow answers the first time it is polled. One of
/// [`MemoryUsageSink::panic_next`] panics where it would answer.
///
/// An answer of [`UsageError::Lost`] opens an attempt of its own: it has the id of the scripted error, or the next id
/// above it that the sink has not given yet. The attempt ends once [`UsageSink::settle`] answers it with anything but
/// [`Settlement::Unknown`], or once it is abandoned. The kind is `valkey`, and the other methods of the port keep their
/// defaults.
///
/// ```
/// use semaffore_core::{UsageError, UsageSink};
/// use semaffore_testhelpers::MemoryUsageSink;
///
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let sink = MemoryUsageSink::new();
/// sink.fail_next(1, UsageError::Unavailable);
/// assert!(matches!(sink.export(&[], 0).await, Err(UsageError::Unavailable)));
/// assert!(sink.export(&[], 1).await.is_ok());
/// assert_eq!(sink.chunks().len(), 2);
/// # });
/// ```
#[derive(Default)]
pub struct MemoryUsageSink {
    batches: Mutex<Vec<Vec<UsageRecord>>>,
    chunks: Mutex<Vec<(String, usize)>>,
    script: Mutex<VecDeque<Result<(), UsageError>>>,
    faults: Faults<Target, UsageError>,
    hold: Mutex<Option<Arc<Hold>>>,
    panics: Mutex<u32>,
    takes: Mutex<Option<Duration>>,
    applied_on_loss: Mutex<bool>,
    settlements: Mutex<VecDeque<Settlement>>,
    standing: Mutex<Option<Settlement>>,
    settled: Mutex<u64>,
    abandoned: Mutex<u64>,
    attempts: Mutex<Attempts>,
}

impl MemoryUsageSink {
    /// An empty sink that writes every export at once.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::MemoryUsageSink::new().batches().is_empty());
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Answer the next exports with these results, in order, whatever fault is set.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new()
    ///     .script([Err(semaffore_core::UsageError::ReadOnly), Ok(())]);
    /// ```
    pub fn script(&self, answers: impl IntoIterator<Item = Result<(), UsageError>>) {
        self.script.lock().extend(answers);
    }

    /// Every following export fails with `error`.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new().fail(semaffore_core::UsageError::ReadOnly);
    /// ```
    pub fn fail(&self, error: UsageError) {
        self.faults.set(Target::Every, None, error);
    }

    /// The next `count` exports fail with `error`, the later ones answer.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new()
    ///     .fail_next(2, semaffore_core::UsageError::Unavailable);
    /// ```
    pub fn fail_next(&self, count: u32, error: UsageError) {
        self.faults.set(Target::Every, Some(count), error);
    }

    /// Every following export of a chunk of `flag_set` fails with `error`.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new()
    ///     .fail_set("a", semaffore_core::UsageError::Refused);
    /// ```
    pub fn fail_set(&self, flag_set: &str, error: UsageError) {
        self.faults
            .set(Target::FlagSet(flag_set.to_owned()), None, error);
    }

    /// The next `count` exports panic instead of answering, after their hold and their time, and record nothing;
    /// `u32::MAX` for every export of a test.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new().panic_next(1);
    /// ```
    pub fn panic_next(&self, count: u32) {
        *self.panics.lock() = count;
    }

    /// Takes every fault and panic away, and the answers of the script that are left.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new().recover();
    /// ```
    pub fn recover(&self) {
        self.faults.clear();
        self.script.lock().clear();
        *self.panics.lock() = 0;
    }

    /// Holds every following export until the handle lets it go. An export that is let go still takes the time of
    /// [`MemoryUsageSink::takes`].
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new().hold().release_all();
    /// ```
    #[must_use]
    pub fn hold(&self) -> Arc<Hold> {
        let hold = Arc::new(Hold::new());
        *self.hold.lock() = Some(Arc::clone(&hold));
        hold
    }

    /// Every following export takes `time` on the clock of tokio before it answers, after its hold if it has one: the
    /// slow store that a test is about, not a wait of the test.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new().takes(std::time::Duration::from_secs(8));
    /// ```
    pub fn takes(&self, time: Duration) {
        *self.takes.lock() = Some(time);
    }

    /// A `Lost` answer applies the batch, as a transaction whose answer was lost on the way back.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new().apply_when_lost();
    /// ```
    pub fn apply_when_lost(&self) {
        *self.applied_on_loss.lock() = true;
    }

    /// Answer the next [`UsageSink::settle`] calls with these, in order.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new()
    ///     .settlements([semaffore_core::Settlement::Applied]);
    /// ```
    pub fn settlements(&self, answers: impl IntoIterator<Item = Settlement>) {
        self.settlements.lock().extend(answers);
    }

    /// What [`UsageSink::settle`] answers once no answer of [`MemoryUsageSink::settlements`] is left;
    /// [`Settlement::NotApplied`] until this is called.
    ///
    /// ```
    /// semaffore_testhelpers::MemoryUsageSink::new().settles(semaffore_core::Settlement::Unknown);
    /// ```
    pub fn settles(&self, settlement: Settlement) {
        *self.standing.lock() = Some(settlement);
    }

    /// The batches recorded so far, in the order their exports ended.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::MemoryUsageSink::new().batches().is_empty());
    /// ```
    #[must_use]
    pub fn batches(&self) -> Vec<Vec<UsageRecord>> {
        self.batches.lock().clone()
    }

    /// The records of [`MemoryUsageSink::batches`], one after the other.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::MemoryUsageSink::new().written().is_empty());
    /// ```
    #[must_use]
    pub fn written(&self) -> Vec<UsageRecord> {
        self.batches.lock().concat()
    }

    /// The sum of the counts of the recorded batches, by flag set and flag.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::MemoryUsageSink::new().totals().is_empty());
    /// ```
    #[must_use]
    pub fn totals(&self) -> BTreeMap<(String, String), i64> {
        let mut out = BTreeMap::new();
        for record in self.batches.lock().iter().flatten() {
            let total = out
                .entry((record.flag_set.clone(), record.flag.clone()))
                .or_insert(0_i64);
            *total = total.saturating_add(record.count);
        }
        out
    }

    /// The flag set and the chunk number of every export made so far, held and failed ones included. The flag set of
    /// an export with no record is empty.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::MemoryUsageSink::new().chunks().is_empty());
    /// ```
    #[must_use]
    pub fn chunks(&self) -> Vec<(String, usize)> {
        self.chunks.lock().clone()
    }

    /// How many times [`UsageSink::settle`] was asked.
    ///
    /// ```
    /// assert_eq!(semaffore_testhelpers::MemoryUsageSink::new().settled(), 0);
    /// ```
    #[must_use]
    pub fn settled(&self) -> u64 {
        *self.settled.lock()
    }

    /// How many times [`UsageSink::abandon`] was called.
    ///
    /// ```
    /// assert_eq!(semaffore_testhelpers::MemoryUsageSink::new().abandoned(), 0);
    /// ```
    #[must_use]
    pub fn abandoned(&self) -> u64 {
        *self.abandoned.lock()
    }

    async fn scripted(&self, records: &[UsageRecord], index: usize) -> Result<(), UsageError> {
        let flag_set = records
            .first()
            .map_or_else(String::new, |record| record.flag_set.clone());
        self.chunks.lock().push((flag_set.clone(), index));
        self.waited().await;
        assert!(!self.panics_now(), "the sink double panics on a flush");
        let scripted = self.script.lock().pop_front();
        let answer = scripted.unwrap_or_else(|| {
            self.faults
                .take(&Target::Every)
                .or_else(|| self.faults.take(&Target::FlagSet(flag_set)))
                .map_or(Ok(()), Err)
        });
        let lost = matches!(answer, Err(UsageError::Lost(_)));
        if answer.is_ok() || (lost && *self.applied_on_loss.lock()) {
            self.batches.lock().push(records.to_vec());
        }
        answer.map_err(|error| self.opened(error))
    }

    /// Whether this export is one of those that panic, counted off.
    fn panics_now(&self) -> bool {
        let mut left = self.panics.lock();
        let panics = *left > 0;
        *left = left.saturating_sub(1);
        panics
    }

    async fn waited(&self) {
        let hold = self.hold.lock().clone();
        if let Some(hold) = hold {
            hold.pass().await;
        }
        let takes = *self.takes.lock();
        if let Some(time) = takes {
            tokio::time::sleep(time).await;
        }
    }

    /// The error as it is answered: a lost one gets an attempt of its own.
    fn opened(&self, error: UsageError) -> UsageError {
        let UsageError::Lost(AttemptId(mut id)) = error else {
            return error;
        };
        {
            let mut attempts = self.attempts.lock();
            while !attempts.given.insert(id) {
                id = id.wrapping_add(1);
            }
            attempts.open.insert(id);
        }
        UsageError::Lost(AttemptId(id))
    }
}

impl UsageSink for MemoryUsageSink {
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
                let mut settled = self.settled.lock();
                *settled = settled.saturating_add(1);
            }
            let next = self.settlements.lock().pop_front();
            let settlement = next
                .or_else(|| *self.standing.lock())
                .unwrap_or(Settlement::NotApplied);
            if settlement != Settlement::Unknown {
                self.attempts.lock().open.remove(&attempt.0);
            }
            settlement
        })
    }

    fn abandon(&self, attempt: AttemptId) {
        {
            let mut abandoned = self.abandoned.lock();
            *abandoned = abandoned.saturating_add(1);
        }
        self.attempts.lock().open.remove(&attempt.0);
    }

    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn open_attempts(&self) -> usize {
        self.attempts.lock().open.len()
    }
}
