//! A flag source whose files and faults a test scripts.

use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use semaffore_core::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use tokio::sync::Semaphore;

use crate::script::{Faults, Hold, took};

/// What a fault of the source is set on.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Target {
    EveryListing,
    Listing(String),
    Read(String),
}

/// A source of text files. The version of a file is its text, so a changed file is a new version.
///
/// A listing is counted and announced when it is made, waits while listings are held, and fails as the test has set
/// it. A read is counted and fails as set.
///
/// ```
/// use semaffore_core::{Source, SourceError};
/// use semaffore_testhelpers::ScriptedSource;
///
/// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
/// let source = ScriptedSource::new([("a.yaml", "x: 1")]);
/// source.fail_read("a.yaml", SourceError::Denied);
/// assert_eq!(source.list("").await.unwrap().len(), 1);
/// assert!(matches!(source.read("a.yaml").await, Err(SourceError::Denied)));
/// assert!(source.listed(1).await);
/// assert_eq!((source.lists(), source.reads()), (1, 1));
/// # });
/// ```
pub struct ScriptedSource {
    files: Mutex<BTreeMap<String, String>>,
    faults: Faults<Target, SourceError>,
    hold: Mutex<Option<Arc<Hold>>>,
    lists: Mutex<u64>,
    reads: Mutex<u64>,
    read_keys: Mutex<BTreeSet<String>>,
    listed: Semaphore,
}

impl Default for ScriptedSource {
    fn default() -> Self {
        Self {
            files: Mutex::default(),
            faults: Faults::default(),
            hold: Mutex::default(),
            lists: Mutex::default(),
            reads: Mutex::default(),
            read_keys: Mutex::default(),
            listed: Semaphore::new(0),
        }
    }
}

impl ScriptedSource {
    /// A source that holds `files`, each as its key and its text.
    ///
    /// ```
    /// let source = semaffore_testhelpers::ScriptedSource::new([("a.yaml", "x: 1")]);
    /// assert_eq!(source.lists(), 0);
    /// ```
    #[must_use]
    pub fn new<'a>(files: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        let source = Self::default();
        for (key, body) in files {
            source.put(key, body);
        }
        source
    }

    /// Writes a file.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSource::default().put("a.yaml", "x: 1");
    /// ```
    pub fn put(&self, key: &str, body: &str) {
        self.files.lock().insert(key.to_owned(), body.to_owned());
    }

    /// Removes a file.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSource::default().remove("a.yaml");
    /// ```
    pub fn remove(&self, key: &str) {
        self.files.lock().remove(key);
    }

    /// Every following listing of exactly `prefix` fails with `error`.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSource::default()
    ///     .fail_list("sets/", semaffore_core::SourceError::Denied);
    /// ```
    pub fn fail_list(&self, prefix: &str, error: SourceError) {
        self.faults
            .set(Target::Listing(prefix.to_owned()), None, error);
    }

    /// Every following listing fails with `error`.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSource::default()
    ///     .fail_lists(semaffore_core::SourceError::Throttled);
    /// ```
    pub fn fail_lists(&self, error: SourceError) {
        self.faults.set(Target::EveryListing, None, error);
    }

    /// The next `count` listings fail with `error`, the later ones answer.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSource::default()
    ///     .fail_next_lists(1, semaffore_core::SourceError::Throttled);
    /// ```
    pub fn fail_next_lists(&self, count: u32, error: SourceError) {
        self.faults.set(Target::EveryListing, Some(count), error);
    }

    /// Every following read of `key` fails with `error`.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSource::default()
    ///     .fail_read("a.yaml", semaffore_core::SourceError::NotStarted);
    /// ```
    pub fn fail_read(&self, key: &str, error: SourceError) {
        self.faults.set(Target::Read(key.to_owned()), None, error);
    }

    /// Takes every fault away.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSource::default().recover();
    /// ```
    pub fn recover(&self) {
        self.faults.clear();
    }

    /// Holds every following listing until the handle lets it go.
    ///
    /// ```
    /// semaffore_testhelpers::ScriptedSource::default()
    ///     .hold_lists()
    ///     .release_all();
    /// ```
    #[must_use]
    pub fn hold_lists(&self) -> Arc<Hold> {
        let hold = Arc::new(Hold::new());
        *self.hold.lock() = Some(Arc::clone(&hold));
        hold
    }

    /// Waits until `count` more listings are made; false when the test guard is over first.
    ///
    /// ```
    /// # tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap().block_on(async {
    /// assert!(semaffore_testhelpers::ScriptedSource::default().listed(0).await);
    /// # });
    /// ```
    pub async fn listed(&self, count: u32) -> bool {
        took(&self.listed, "a listing", count).await
    }

    /// The listings made so far, held and failed ones included.
    ///
    /// ```
    /// assert_eq!(semaffore_testhelpers::ScriptedSource::default().lists(), 0);
    /// ```
    #[must_use]
    pub fn lists(&self) -> u64 {
        *self.lists.lock()
    }

    /// The reads made so far, failed ones included.
    ///
    /// ```
    /// assert_eq!(semaffore_testhelpers::ScriptedSource::default().reads(), 0);
    /// ```
    #[must_use]
    pub fn reads(&self) -> u64 {
        *self.reads.lock()
    }

    /// Every key that was asked for by a read.
    ///
    /// ```
    /// assert!(semaffore_testhelpers::ScriptedSource::default().read_keys().is_empty());
    /// ```
    #[must_use]
    pub fn read_keys(&self) -> BTreeSet<String> {
        self.read_keys.lock().clone()
    }

    fn listing(&self, prefix: &str) -> Result<Vec<ObjectInfo>, SourceError> {
        let fault = self
            .faults
            .take(&Target::EveryListing)
            .or_else(|| self.faults.take(&Target::Listing(prefix.to_owned())));
        if let Some(error) = fault {
            return Err(error);
        }
        Ok(self
            .files
            .lock()
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| ObjectInfo {
                key: key.clone(),
                version: Version::new(body.clone()),
                size: u64::try_from(body.len()).ok(),
                modified: None,
            })
            .collect())
    }

    fn file(&self, key: &str) -> Result<Object, SourceError> {
        if let Some(error) = self.faults.take(&Target::Read(key.to_owned())) {
            return Err(error);
        }
        let body = self.files.lock().get(key).cloned();
        let body = body.ok_or(SourceError::NotFound)?;
        Ok(Object {
            key: key.to_owned(),
            version: Version::new(body.clone()),
            body: body.into_bytes(),
            modified: None,
        })
    }
}

impl Source for ScriptedSource {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            {
                let mut lists = self.lists.lock();
                *lists = lists.saturating_add(1);
            }
            self.listed.add_permits(1);
            let hold = self.hold.lock().clone();
            if let Some(hold) = hold {
                hold.pass().await;
            }
            self.listing(prefix)
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            {
                let mut reads = self.reads.lock();
                *reads = reads.saturating_add(1);
            }
            self.read_keys.lock().insert(key.to_owned());
            self.file(key)
        })
    }
}
