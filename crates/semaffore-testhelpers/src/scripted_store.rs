//! A segment store whose answers a test scripts.

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;

use semaffore_core::{BoxFuture, Command, Members, MetaRead, Reply, Store, StoreError};

use crate::MemoryStore;
use crate::script::{Faults, Hold};

/// A kind of call of the [`Store`] port that a [`ScriptedStore`] scripts and counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum StoreCall {
    /// A lookup round trip.
    RoundTrip,
    /// A read of a whole set.
    Members,
    /// A read of metadata.
    Metadata,
    /// A read of a version key.
    Version,
}

/// A [`MemoryStore`] behind a script: a call is counted, waits while it is held, and fails as the test has set it.
///
/// Who is a member, and how many a set holds, is what [`ScriptedStore::data`] holds. A call of a kind that was never held lets the other tasks
/// run before it answers, as a store across a network does. A call of a held kind waits for its [`Hold`] alone: once
/// let go, before it arrived too, it answers without that step. `size` answers from the data and applies the faults of keys, but is not
/// counted, held or yielded. The other methods of the port keep their defaults.
///
/// ```
/// use semaffore_core::{Store, StoreError};
/// use semaffore_testhelpers::{ScriptedStore, StoreCall};
///
/// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
/// let store = ScriptedStore::new();
/// store.fail_next(StoreCall::RoundTrip, 1, StoreError::Timeout);
/// assert!(matches!(store.round_trip(&[]).await, Err(StoreError::Timeout)));
/// assert!(store.round_trip(&[]).await.is_ok());
/// assert_eq!(store.calls(StoreCall::RoundTrip), 2);
/// # });
/// ```
#[derive(Default)]
pub struct ScriptedStore {
    data: MemoryStore,
    calls: Mutex<BTreeMap<StoreCall, u64>>,
    holds: Mutex<BTreeMap<StoreCall, Arc<Hold>>>,
    answers: Mutex<BTreeMap<StoreCall, Arc<Hold>>>,
    faults: Faults<StoreCall, StoreError>,
    keys: Faults<String, StoreError>,
}

impl ScriptedStore {
    /// An empty store that answers every call.
    ///
    /// ```
    /// let store = semaffore_testhelpers::ScriptedStore::new();
    /// assert_eq!(store.calls(semaffore_testhelpers::StoreCall::Members), 0);
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The sets, keys, versions and metadata that the answers come from.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedStore::new().data().put_set("k", &["ann"]);
    /// ```
    #[must_use]
    pub const fn data(&self) -> &MemoryStore {
        &self.data
    }

    /// Every following `call` fails with `error`.
    ///
    /// ```
    /// use semaffore_testhelpers::{ScriptedStore, StoreCall};
    ///
    /// ScriptedStore::new().fail(StoreCall::Members, semaffore_core::StoreError::Unavailable);
    /// ```
    pub fn fail(&self, call: StoreCall, error: StoreError) {
        self.faults.set(call, None, error);
    }

    /// The next `count` calls of the kind `call` fail with `error`, the later ones answer.
    ///
    /// ```
    /// use semaffore_testhelpers::{ScriptedStore, StoreCall};
    ///
    /// ScriptedStore::new().fail_next(StoreCall::Version, 2, semaffore_core::StoreError::Timeout);
    /// ```
    pub fn fail_next(&self, call: StoreCall, count: u32, error: StoreError) {
        self.faults.set(call, Some(count), error);
    }

    /// Whatever reads `key` answers `error`: its commands of a round trip alone, its members, their
    /// count and its version.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedStore::new()
    ///     .fail_key("k", semaffore_core::StoreError::Timeout);
    /// ```
    pub fn fail_key(&self, key: &str, error: StoreError) {
        self.keys.set(key.to_owned(), None, error);
    }

    /// Takes every fault away.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedStore::new().recover();
    /// ```
    pub fn recover(&self) {
        self.faults.clear();
        self.keys.clear();
    }

    /// Holds every following `call` until the handle lets it go.
    ///
    /// ```
    /// use semaffore_testhelpers::{ScriptedStore, StoreCall};
    ///
    /// ScriptedStore::new().hold(StoreCall::RoundTrip).release_all();
    /// ```
    #[must_use]
    pub fn hold(&self, call: StoreCall) -> Arc<Hold> {
        let hold = Arc::new(Hold::new());
        self.holds.lock().insert(call, Arc::clone(&hold));
        hold
    }

    /// Holds back the answer of the next `call` that reaches the data, once: the answer is what the data says when
    /// the call is made, and it arrives only when the handle lets it go. Later calls are not held.
    ///
    /// ```
    /// use semaffore_testhelpers::{ScriptedStore, StoreCall};
    ///
    /// ScriptedStore::new().hold_next_answer(StoreCall::Members).release(1);
    /// ```
    #[must_use]
    pub fn hold_next_answer(&self, call: StoreCall) -> Arc<Hold> {
        let hold = Arc::new(Hold::new());
        self.answers.lock().insert(call, Arc::clone(&hold));
        hold
    }

    /// The calls of the kind `call` made so far, held and failed ones included.
    ///
    /// ```
    /// use semaffore_testhelpers::{ScriptedStore, StoreCall};
    ///
    /// assert_eq!(ScriptedStore::new().calls(StoreCall::Metadata), 0);
    /// ```
    #[must_use]
    pub fn calls(&self, call: StoreCall) -> u64 {
        self.calls.lock().get(&call).copied().unwrap_or(0)
    }

    /// Counts the call, waits while it is held, and gives the fault set on it.
    async fn scripted(&self, call: StoreCall) -> Result<(), StoreError> {
        self.calls
            .lock()
            .entry(call)
            .and_modify(|count| *count = count.saturating_add(1))
            .or_insert(1);
        let hold = self.holds.lock().get(&call).cloned();
        match hold {
            Some(hold) => hold.pass().await,
            None => tokio::task::yield_now().await,
        }
        self.faults.take(&call).map_or(Ok(()), Err)
    }

    async fn delivered<T>(&self, call: StoreCall, answer: T) -> T {
        let hold = self.answers.lock().remove(&call);
        if let Some(hold) = hold {
            hold.pass().await;
        }
        answer
    }

    fn key_fault(&self, key: &str) -> Result<(), StoreError> {
        self.keys.take(&key.to_owned()).map_or(Ok(()), Err)
    }

    /// The reply to one command: the fault of its key over what the data says.
    fn replaced(
        &self,
        command: &Command,
        reply: Result<Reply, StoreError>,
    ) -> Result<Reply, StoreError> {
        let (Command::Members { key, .. } | Command::Exists { key }) = command;
        self.key_fault(key).and(reply)
    }
}

impl Store for ScriptedStore {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            self.scripted(StoreCall::RoundTrip).await?;
            let answer = self.data.round_trip(commands).await.map(|replies| {
                commands
                    .iter()
                    .zip(replies)
                    .map(|(command, reply)| self.replaced(command, reply))
                    .collect()
            });
            self.delivered(StoreCall::RoundTrip, answer).await
        })
    }

    fn members<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
        Box::pin(async move {
            self.scripted(StoreCall::Members).await?;
            self.key_fault(key)?;
            let answer = self.data.members(key).await;
            self.delivered(StoreCall::Members, answer).await
        })
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(async move {
            self.key_fault(key)?;
            self.data.size(key).await
        })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            self.scripted(StoreCall::Metadata).await?;
            let answer = self.data.metadata(keys).await;
            self.delivered(StoreCall::Metadata, answer).await
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move {
            self.scripted(StoreCall::Version).await?;
            self.key_fault(key)?;
            let answer = self.data.version(key).await;
            self.delivered(StoreCall::Version, answer).await
        })
    }
}
