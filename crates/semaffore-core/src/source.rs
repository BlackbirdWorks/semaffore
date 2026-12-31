//! Where flag set files and flag files come from.
//!
//! A small trait (list objects under a prefix, read one object with a version stamp) so that a store (`S3` with its
//! `ETag`, in a later phase) drops in next to the file source.

use std::future::Future;
use std::pin::Pin;

use thiserror::Error;

/// The text of the failure of a refused request.
///
/// # Examples
///
/// ```
/// assert_eq!(semaffore_core::REFUSED, "request rate limit reached");
/// ```
pub const REFUSED: &str = "request rate limit reached";

/// A boxed future, so that a source can be used as `dyn Source`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The largest object a source hands over (`flagspec.DefaultMaxObjectBytes`): the limit of flag files and segments
/// files.
pub const MAX_OBJECT_BYTES: u64 = 16 * 1024 * 1024;

/// The largest flag set file (`polling.DefaultMaxSetFileBytes`): they are small documents.
pub const MAX_SET_FILE_BYTES: u64 = 1024 * 1024;

/// An opaque stamp of the content of an object: equal stamps mean equal content (an `S3` `ETag`, or mtime and size).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Version(String);

impl Version {
    /// A stamp from its text.
    #[must_use]
    pub fn new(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    /// The text of the stamp.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One object of a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectInfo {
    /// Key below the root of the source, `/` separated.
    pub key: String,
    /// Stamp of the content.
    pub version: Version,
    /// Size in bytes as the listing says it, when the store tells: an object over [`MAX_OBJECT_BYTES`] is never
    /// requested.
    pub size: Option<u64>,
    /// The modification time the store reports (a file system to the
    /// nanosecond, an object store in whole seconds), none when it does not say (semaphore:
    /// `objectstore.Object.Modified`, zero). The date of a flag set is the newest of its files.
    pub modified: Option<std::time::SystemTime>,
}

/// One object that was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Object {
    /// Key below the root of the source.
    pub key: String,
    /// Stamp of the content that was read.
    pub version: Version,
    /// The bytes.
    pub body: Vec<u8>,
    /// The modification time that the answer of the read reports (`Last-Modified`), none when it does not say. It
    /// dates a named object that no listing or `HeadObject` described.
    pub modified: Option<std::time::SystemTime>,
}

/// One page of the objects directly in a folder.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FolderPage {
    /// Sorted by key.
    pub entries: Vec<ObjectInfo>,
    /// Where the next page starts, none when the listing ended.
    pub next: Option<String>,
}

/// Why a source could not answer. The text never holds the content of an object.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum SourceError {
    /// The object does not exist.
    #[error("object not found")]
    NotFound,
    /// The key leaves the root of the source or is not a plain relative path.
    #[error("object key is not allowed")]
    BadKey,
    /// The object is larger than [`MAX_OBJECT_BYTES`].
    #[error("the object is over the limit")]
    TooLarge,
    /// The object has no bytes: semaphore keeps what it had and tries again (`the object is empty`).
    #[error("the object is empty")]
    Empty,
    /// The root of the source cannot be opened: missing, not mounted, not a directory or not readable. Never a removal
    /// (semaphore `ErrRootUnavailable`): what was read from the source stands.
    #[error("root directory unavailable")]
    RootUnavailable,
    /// The store refuses the object: permissions, a link that leaves the root, a link loop, not a regular file
    /// (semaphore `ReasonDenied`).
    #[error("the store refuses the object (denied)")]
    Denied,
    /// The store refuses a listing: [`SourceError::Denied`] with the store's code and message.
    #[error("the store refuses the listing (denied): {answer}")]
    ListingDenied {
        /// The code and message of the answer, without addresses, identities and keys.
        answer: String,
    },
    /// The store asked for a wait (`Retry-After`): nothing was asked of it.
    #[error("source failed: the store asked for a wait: no request before {until}")]
    Waiting {
        /// When the wait ends, in whole seconds.
        until: jiff::Timestamp,
    },
    /// The request limit of the connection is used up: nothing was asked, and the pass is partial.
    #[error("source failed: {reason}", reason = crate::source::REFUSED)]
    Throttled,
    /// The read took longer than the bound of a pass and still runs: the last good version stays.
    #[error("the read took longer than {0:?} and still runs")]
    StillRunning(std::time::Duration),
    /// The read was not started: too many reads of the source still run past their bound.
    #[error("the read was not started: the readers of the source are busy with slow reads")]
    NotStarted,
    /// The start bound ended a request of the first pass ([`crate::state::START_CUT`]).
    #[error("{reason}", reason = crate::state::START_CUT)]
    StartCut,
    /// A `HeadObject` did not describe a named key: the key is read, and the read says why.
    #[error("the store does not describe the key")]
    Unseen {
        /// The listing that tells a missing bucket from a missing key failed too: the store is asked for no more keys
        /// in this pass.
        down: bool,
    },
    /// The store failed.
    #[error("source failed: {detail}")]
    Failed {
        /// The kind of the failure in words, never a key, an id or a host.
        detail: String,
    },
}

impl SourceError {
    /// Whether the store refuses, with or without words of its own.
    #[must_use]
    pub const fn is_denied(&self) -> bool {
        matches!(self, Self::Denied | Self::ListingDenied { .. })
    }

    /// A failure of the store.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::SourceError;
    ///
    /// let error = SourceError::failed("timeout");
    /// assert_eq!(error.to_string(), "source failed: timeout");
    /// ```
    #[must_use]
    pub fn failed(detail: impl Into<String>) -> Self {
        Self::Failed {
            detail: detail.into(),
        }
    }
}

/// A wait that a store asked for and that still runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Asked {
    /// How long it still lasts.
    pub left: std::time::Duration,
    /// When it ends, in whole seconds.
    pub until: jiff::Timestamp,
}

/// A place that holds flag set files and flag files.
pub trait Source: Send + Sync {
    /// The wait that the store asked for and that still runs: until its end the source sends nothing, and no pass of
    /// a place of it is scheduled.
    fn asked_wait(&self) -> Option<Asked> {
        None
    }

    /// The objects whose key starts with `prefix`, sorted by key.
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>>;

    /// The entry that [`Source::list`] gives for exactly `key`, none when there is no such object (semaphore
    /// `Lister.Head`): a source that has directories asks for the one file and walks nothing, so an unreadable
    /// directory beside it says nothing about it. The second value is that of [`Source::list_paged`].
    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            let (found, paged) = self.list_paged(key).await;
            let found = found.map(|mut found| {
                found.retain(|o| o.key == key);
                found
            });
            (found, paged)
        })
    }

    /// [`Source::head`] once a request of this pass has succeeded on the connection: the store is known to be there, so
    /// its word that a key is missing needs no second request (semaphore `confirmAbsent`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{BoxFuture, ObjectInfo, Source, SourceError};
    ///
    /// struct Empty;
    ///
    /// impl Source for Empty {
    ///     fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
    ///         Box::pin(async { Ok(Vec::new()) })
    ///     }
    ///
    ///     fn read<'a>(
    ///         &'a self,
    ///         _: &'a str,
    ///     ) -> BoxFuture<'a, Result<semaffore_core::Object, SourceError>> {
    ///         Box::pin(async { Err(SourceError::NotFound) })
    ///     }
    /// }
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// let (found, paged) = Empty.head_in_reached("f.yaml").await;
    /// assert_eq!((found, paged), (Ok(Vec::new()), false));
    /// # });
    /// ```
    fn head_in_reached<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        self.head(key)
    }

    /// [`Source::list`] that also tells whether the store answered a page of a listing that then failed.
    fn list_paged<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move { (self.list(prefix).await, false) })
    }

    /// [`Source::list_paged`] that may stop once it holds more than `max_keys` objects (semaphore `lane.list`): the
    /// caller refuses such a listing, so the rest is not asked for.
    fn list_bounded<'a>(
        &'a self,
        prefix: &'a str,
        _max_keys: usize,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        self.list_paged(prefix)
    }

    /// No flag set names `place` (a prefix or a key) any more: drop what was kept to go on with its listing.
    fn forget_listing(&self, _place: &str) {}

    /// Whether [`Source::list_folder`] works.
    fn lists_folders(&self) -> bool {
        false
    }

    /// One page of the objects directly in `folder` (empty, or ending in `/`), without those of folders below it
    /// (semaphore `Lister.List` with the delimiter `/`).
    fn list_folder<'a>(
        &'a self,
        _folder: &'a str,
        _token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FolderPage, SourceError>> {
        Box::pin(async { Err(SourceError::failed("unsupported")) })
    }

    /// One object with the stamp of the bytes that were read.
    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>>;

    /// The requests per second its connection allows, none when it has no limit.
    fn request_limit(&self) -> Option<u32> {
        None
    }
}
