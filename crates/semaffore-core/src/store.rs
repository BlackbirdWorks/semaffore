//! The port [`Store`] that segment lookups read through: one round trip carries every command of an evaluation.

mod members;
mod probe;
mod spans;

pub use members::Members;
pub use probe::{PROBE_ID, ProbePlan, ProbeSegment, SnapshotProbe};
pub use spans::{SpanNames, client_span, sent_span};
pub(crate) use spans::{count, count_u64};

use crate::trace::Attr;

use std::collections::BTreeMap;
use std::sync::Arc;
use thiserror::Error;

use crate::{poll::Class, source::BoxFuture};

/// The segment stores of the connections, by name.
///
/// ```
/// use semaffore_core::Stores;
///
/// assert!(Stores::default().0.is_empty());
/// ```
#[derive(Clone, Default)]
pub struct Stores(pub BTreeMap<String, Arc<dyn Store>>);

impl std::fmt::Debug for Stores {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

/// One command of a lookup round trip.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Membership of ids in a set.
    Members {
        /// The set key.
        key: String,
        /// The (normalised) ids.
        ids: Vec<String>,
    },
    /// Whether a key exists: a set key (to tell a missing segment) or one member key of the keys layout.
    Exists {
        /// The key.
        key: String,
    },
}

/// The reply to one command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// One flag per id of a [`Command::Members`].
    Flags(Vec<bool>),
    /// The answer of a [`Command::Exists`].
    Exists(bool),
}

/// What the segment writer recorded about a segment (`HMGET` of the metadata hash, semaphore `redisproto.Meta`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SdkMeta {
    /// The counter of the changes; `None` for a hash that only carries the pending mark (written the first time).
    pub version: Option<i64>,
    /// The time of the last change, UTC, as the writer wrote it.
    pub updated_at: Option<String>,
    /// The number of members after the last change; `None` when the writer did not count them.
    pub members: Option<i64>,
    /// A change is begun and not yet announced.
    pub pending: bool,
    /// The settings the writer says it wrote under: told, never used for an answer.
    pub writer: WriterHints,
}

/// The settings of the segment writer as it recorded them; `None` for one it did not record.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriterHints {
    /// The format of the metadata, `1` when it is written.
    pub format: Option<String>,
    /// `set` or `keys`.
    pub layout: Option<String>,
    /// `snapshot` or `lookup`.
    pub mode: Option<String>,
    /// `none` or `trimLower`.
    pub normalize: Option<String>,
    /// The limit of an id in bytes.
    pub max_id_bytes: Option<i64>,
}

impl SdkMeta {
    /// The version token: the counter and the time of the change as one opaque string, so a hash that is deleted and
    /// written again with the same counter is still a change (semaphore `valkeysegment.metaVersion`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::SdkMeta;
    ///
    /// let meta = SdkMeta {
    ///     version: Some(3),
    ///     updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
    ///     members: Some(42),
    ///     pending: false,
    ///     writer: Default::default(),
    /// };
    /// assert_eq!(meta.token().as_deref(), Some("m:3:2026-12-20T10:00:00Z"));
    /// ```
    #[must_use]
    pub fn token(&self) -> Option<String> {
        let version = self.version?;
        Some(
            self.updated_at
                .as_ref()
                .map_or_else(|| format!("m:{version}"), |at| format!("m:{version}:{at}")),
        )
    }
}

/// Why a metadata key cannot be used. It names fields, never a value.
///
/// ```
/// use semaffore_core::MetaFault;
///
/// let fault = MetaFault::Missing(vec!["updatedAt", "mode"]);
/// assert_eq!(fault.to_string(), "missing updatedAt, mode");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetaFault {
    /// The key holds no hash.
    NotAHash,
    /// The fields that the hash lacks: a hash that records anything has `version`, `updatedAt`, `layout` and `mode`.
    Missing(Vec<&'static str>),
    /// A field whose value cannot be read.
    Unreadable(&'static str),
}

impl std::fmt::Display for MetaFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAHash => f.write_str("the key is not a hash"),
            Self::Missing(fields) => write!(f, "missing {}", fields.join(", ")),
            Self::Unreadable(field) => write!(f, "{field} cannot be read"),
        }
    }
}

/// What one metadata key answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetaRead {
    /// No hash: the segment is written by hand.
    Absent,
    /// A hash that was read.
    Found(SdkMeta),
    /// A hash that cannot be decoded, or a key of another kind: read as absent, told once.
    Bad(MetaFault),
    /// A hash in a format that is not read; its number, `None` when it is not one. The segment is not asked and not
    /// pulled until the format is read again. Then whether the hash has the pending mark.
    Unsupported(Option<u64>, bool),
    /// The user may not read it (`NOPERM`, unknown command).
    Denied,
    /// The read of this key failed.
    Failed,
}

/// What one watcher call read: the declared version keys and the metadata of the segment writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchRead {
    /// One answer for each version key, in the order of the keys: the token, `None` for a key that does not exist.
    pub versions: Vec<Result<Option<String>, StoreError>>,
    /// One answer for each metadata key, in the order of the keys.
    pub meta: Vec<MetaRead>,
}

/// A store failure. It carries no key, id or credential.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StoreError {
    /// The store could not be reached or timed out.
    #[error("the segment store is unavailable")]
    Unavailable,
    /// No connection to the store is made (semaphore `ErrNotConnected`): the class says why, never the text of the
    /// error.
    #[error("the segment store is not connected")]
    Unreached(Class),
    /// The call ran into its bound before the store answered (semaphore `ErrTimeout`).
    #[error("the segment store did not answer in time")]
    Timeout,
    /// A write was refused by a read-only replica (a Global Datastore secondary): never retried.
    #[error("the segment store is read-only")]
    ReadOnly,
    /// The store answered something that is not the reply to the command.
    #[error("the segment store sent a malformed reply")]
    Protocol,
    /// The key holds a value of another type: the store answered about that key alone. It reads as
    /// [`StoreError::Protocol`] does.
    #[error("the segment store sent a malformed reply")]
    WrongType,
    /// A scan was told to go on from a place it had been at before, so it would never end (semaphore
    /// `ErrCursorLoop`).
    #[error("the segment store returned a scan cursor that it had returned before")]
    CursorLoop,
}

impl StoreError {
    /// The class told on the span of the evaluation (semaphore `connectcheck.ClassOf` of a lookup error): a call of a
    /// made connection keeps no cause, so only a passed bound is told apart.
    #[must_use]
    pub const fn class(&self) -> Class {
        match self {
            Self::Timeout => Class::Timeout,
            Self::Unreached(class) => *class,
            Self::Unavailable
            | Self::ReadOnly
            | Self::Protocol
            | Self::WrongType
            | Self::CursorLoop => Class::Other,
        }
    }
}

/// The client span of a call, which its caller may drop at the lookup bound: that is a timeout.
struct Cut(crate::trace::Child, bool);

impl Drop for Cut {
    fn drop(&mut self) {
        if !self.1 {
            self.0
                .set_with("error.type", || Attr::Str("timeout".to_owned()));
            self.0.fail("the call timed out");
        }
    }
}

/// Why the check of one flag set's segments on a store did not pass (semaphore `Provider.Init`). It names a command,
/// never a key, id or credential; [`InitError::log_text`] is the text of the log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum InitError {
    /// A command that the segments need is not available to the user.
    #[error("the command {0} is not available")]
    Command(&'static str),
    /// Lookups were asked to run as one transaction and the user may not run it. The adapter's text says what is not
    /// available and what to change.
    #[error("{0}")]
    Transaction(&'static str),
    /// The store has no connection yet, so nothing was asked (semaphore `ErrNotConnected`).
    #[error("the segment store is not connected")]
    NotConnected,
    /// The store did not answer the check.
    #[error("store unavailable")]
    Unanswered,
}

/// Where the connection of a store stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DialState {
    /// The first dial has not ended.
    Connecting,
    /// The client is made.
    Connected,
    /// The last dial failed; it is tried again.
    Failed,
}

impl InitError {
    /// The text semaphore logs, with the [`Store::kind`] of the store.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::InitError;
    ///
    /// assert_eq!(InitError::Unanswered.log_text("valkey"), "valkey segment: store unavailable");
    /// ```
    #[must_use]
    pub fn log_text(&self, store: &str) -> String {
        match self {
            Self::Command(_) | Self::Transaction(_) => {
                format!("{self}: {store} segment: store returned an error")
            }
            Self::NotConnected => self.to_string(),
            Self::Unanswered => format!("{store} segment: {self}"),
        }
    }
}

/// A store of segment members.
pub trait Store: Send + Sync {
    /// Where the connection stands. A store that dials nothing is connected.
    fn dial_state(&self) -> DialState {
        DialState::Connected
    }

    /// Is the endpoint known to be read-only (a replica with no primary)? It can turn true after the start: the look
    /// for a primary goes on beside it.
    fn read_only(&self) -> bool {
        false
    }

    /// The kind of the store, as the log lines name it (`valkey`).
    fn kind(&self) -> &'static str {
        "custom"
    }

    /// How the client spans of a call name what this store sends; `None`: no client span.
    fn span_names(&self) -> Option<SpanNames> {
        None
    }

    /// The commands that the segments served from this store need: the start check probes them (semaphore
    /// `Provider.Init`). A store with no start check ignores it.
    fn declare(&self, plan: &ProbePlan) {
        let _ = plan;
    }

    /// Has the store a check to run after the start (semaphore: the provider is an `Initializer`)? A store without one
    /// is never asked.
    fn checks_after_start(&self) -> bool {
        false
    }

    /// Checks that the store has what the segments of one flag set need (semaphore `Provider.Init`): the watcher asks
    /// after the start, off the request path, at each tick until it passes. `None`: the store is not connected yet, so
    /// nothing was asked. A store with no check passes.
    fn init<'a>(&'a self, plan: &'a ProbePlan) -> BoxFuture<'a, Option<Result<(), InitError>>> {
        let _ = plan;
        Box::pin(async { Some(Ok(())) })
    }

    /// Did the start check find that the user may not read the metadata (`HMGET`, semaphore `probeMeta`)? Answers true
    /// once: the first read of the metadata of the connection then starts from the denial, as `Init` leaves a provider.
    fn take_meta_denial(&self) -> bool {
        false
    }

    /// How many times the store has opened a lost connection again (semaphore `Reconnects().Succeeded`): an open
    /// circuit breaker that sees a new count probes at once. A store that does not tell keeps it at zero.
    ///
    /// The count must never decrease, also when the store makes its client again: a breaker acts only on a count above
    /// the highest it has seen.
    fn reconnects(&self) -> u64 {
        0
    }

    /// How many lookup calls this store refused at once, with no wait, because its connection was not made yet while the
    /// dial of it went on. A count for the operator: no key, id or address. A store that does not tell keeps it at zero.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Store;
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// assert_eq!(MemoryStore::new().refused_while_dialing(), 0);
    /// ```
    fn refused_while_dialing(&self) -> u64 {
        0
    }

    /// Sends of lookup calls to the store, each try counted. One lookup call can make several sends: on a Valkey
    /// cluster one for each slot that runs in a transaction and one for each node that gets plain commands.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Store;
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// assert_eq!(MemoryStore::new().lookup_sends(), 0);
    /// ```
    fn lookup_sends(&self) -> u64 {
        0
    }

    /// The sends among [`Store::lookup_sends`] that were made again after a failed one.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Store;
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// assert_eq!(MemoryStore::new().lookup_retries(), 0);
    /// ```
    fn lookup_retries(&self) -> u64 {
        0
    }

    /// Whether lookups run in a transaction now: `Some(true)` in use, `Some(false)` asked for and refused by the
    /// store (until a try succeeds), `None` not asked for, because configuration turned it off (Valkey
    /// `atomic: false`). A store that does not override this says `None`: it claims no transaction.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Store;
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// assert_eq!(MemoryStore::new().transaction_enabled(), None);
    /// ```
    fn transaction_enabled(&self) -> Option<bool> {
        None
    }

    /// Tries of a refused transaction that have ended.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Store;
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// assert_eq!(MemoryStore::new().transaction_tries(), 0);
    /// ```
    fn transaction_tries(&self) -> u64 {
        0
    }

    /// Clients of single nodes that are being made again.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Store;
    /// use semaffore_testhelpers::MemoryStore;
    ///
    /// assert_eq!(MemoryStore::new().node_remakes_running(), 0);
    /// ```
    fn node_remakes_running(&self) -> usize {
        0
    }

    /// Run all commands in ONE round trip. The outer result is the whole call, the inner ones one per command.
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>>;

    /// [`Store::round_trip`] of one request: each real round trip of the call gets its client span under `trace`. The
    /// default is one span around the whole call; a store that retries, groups or falls back makes one for each send.
    fn round_trip_traced<'a>(
        &'a self,
        commands: &'a [Command],
        trace: &'a crate::trace::Trace,
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            let refs: Vec<&Command> = commands.iter().collect();
            let mut client = Cut(client_span(trace, self.span_names(), &refs), false);
            let reply = self.round_trip(commands).await;
            client.1 = true;
            match &reply {
                Ok(_) => client.0.ok(),
                Err(error) if client.0.is_on() => {
                    let class = if error.class() == Class::Timeout {
                        "timeout"
                    } else {
                        "store"
                    };
                    client.0.set("error.type", Attr::Str(class.to_owned()));
                    client.0.fail(&error.to_string());
                }
                Err(_) => {}
            }
            reply
        })
    }

    /// Read every member of a set (snapshot mode; `SSCAN` in pages). `None` when the key does not exist.
    fn members<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>>;

    /// The number of members of a set (`SCARD`); a missing set counts 0. `None` when the store cannot count (such a
    /// segment is never held whole in memory).
    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        let _ = key;
        Box::pin(async { Ok(None) })
    }

    /// Read the metadata of the segments `keys` (one `HMGET` each) in ONE call, the replies in the order of the keys.
    /// A store with no metadata answers every key as absent.
    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move { Ok(vec![MetaRead::Absent; keys.len()]) })
    }

    /// Read the declared version keys (one `GET` each) and the metadata of the segments `meta` (one `HMGET` each) in ONE
    /// call, the answers in the order of the keys (semaphore: the version poll of a connection). The default reads them one
    /// after the other; a store that can pipeline makes it one round trip.
    fn watch<'a>(
        &'a self,
        versions: &'a [String],
        meta: &'a [String],
    ) -> BoxFuture<'a, Result<WatchRead, StoreError>> {
        Box::pin(async move {
            let mut read = Vec::with_capacity(versions.len());
            for key in versions {
                read.push(self.version(key).await);
            }
            Ok(WatchRead {
                versions: read,
                meta: self.metadata(meta).await?,
            })
        })
    }

    /// Read a version key; `None` when it does not exist. The answer is an opaque token: it changes when the value
    /// changes, and need not be the value.
    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>>;
}
