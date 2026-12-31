//! What the scripted doubles share: a hold on the calls, and the faults a test has set.

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::{Semaphore, SemaphorePermit};

use crate::within_test_timeout;

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Takes `count` permits for good, within the test guard: whether they came.
pub(crate) async fn took(permits: &Semaphore, what: &str, count: u32) -> bool {
    let taken = async {
        permits
            .acquire_many(count)
            .await
            .map(SemaphorePermit::forget)
    };
    matches!(within_test_timeout(what, taken).await, Ok(Ok(())))
}

/// The handle of the calls that a double holds: a held call answers only once the test lets it go.
///
/// A call that is never let go never answers, so the test awaits it under
/// [`within_test_timeout`](crate::within_test_timeout).
///
/// ```
/// use semaffore_core::Store;
/// use semaffore_testhelpers::{ScriptedStore, StoreCall};
///
/// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
/// let store = ScriptedStore::new();
/// let hold = store.hold(StoreCall::Version);
/// let (answer, ()) = tokio::join!(store.version("v"), async {
///     assert!(hold.arrived(1).await);
///     hold.release(1);
/// });
/// assert!(answer.is_ok());
/// # });
/// ```
pub struct Hold {
    arrived: Semaphore,
    go: Semaphore,
}

impl Hold {
    pub(crate) fn new() -> Self {
        Self {
            arrived: Semaphore::new(0),
            go: Semaphore::new(0),
        }
    }

    /// Waits until `calls` more calls have arrived; false when the test guard is over first.
    ///
    /// ```
    /// use semaffore_testhelpers::ScriptedStore;
    ///
    /// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
    /// let hold = ScriptedStore::new().hold(semaffore_testhelpers::StoreCall::Members);
    /// assert!(hold.arrived(0).await);
    /// # });
    /// ```
    pub async fn arrived(&self, calls: u32) -> bool {
        took(&self.arrived, "a held call", calls).await
    }

    /// Lets `calls` calls answer, those that wait now or the next ones.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedStore::new()
    ///     .hold(semaffore_testhelpers::StoreCall::Members)
    ///     .release(1);
    /// ```
    pub fn release(&self, calls: usize) {
        self.go.add_permits(calls);
    }

    /// Lets every call answer from now on; arrivals are still told.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedStore::new()
    ///     .hold(semaffore_testhelpers::StoreCall::Members)
    ///     .release_all();
    /// ```
    pub fn release_all(&self) {
        self.go.close();
    }

    pub(crate) async fn pass(&self) {
        self.arrived.add_permits(1);
        if let Ok(permit) = self.go.acquire().await {
            permit.forget();
        }
    }
}

/// The faults set on the targets of a double, each for every following call or for a number of them.
pub(crate) struct Faults<K, E>(Mutex<BTreeMap<K, (Option<u32>, E)>>);

impl<K, E> Default for Faults<K, E> {
    fn default() -> Self {
        Self(Mutex::new(BTreeMap::new()))
    }
}

impl<K: Ord, E: Clone> Faults<K, E> {
    pub(crate) fn set(&self, target: K, left: Option<u32>, error: E) {
        lock(&self.0).insert(target, (left, error));
    }

    pub(crate) fn clear(&self) {
        lock(&self.0).clear();
    }

    /// The error of this call, counted off.
    pub(crate) fn take(&self, target: &K) -> Option<E> {
        lock(&self.0).get_mut(target).and_then(counted_off)
    }
}

fn counted_off<E: Clone>((left, error): &mut (Option<u32>, E)) -> Option<E> {
    match left {
        Some(0) => return None,
        Some(left) => *left = left.saturating_sub(1),
        None => {}
    }
    Some(error.clone())
}
