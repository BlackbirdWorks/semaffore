//! The store seen by the segment lookups: one round trip carries every command of an evaluation.

use std::collections::HashSet;

use thiserror::Error;

use crate::source::BoxFuture;

/// One command of a lookup round trip.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// `SMISMEMBER key id...`: membership of ids in a set.
    Members {
        /// The set key.
        key: String,
        /// The (normalised) ids.
        ids: Vec<String>,
    },
    /// `EXISTS key`: a set key (to tell a missing segment) or one member key of the keys layout.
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

/// A store failure. It carries no key, id or credential.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StoreError {
    /// The store could not be reached or timed out.
    #[error("the segment store is unavailable")]
    Unavailable,
    /// A write was refused by a read-only replica (a Global Datastore secondary): never retried.
    #[error("the segment store is read-only")]
    ReadOnly,
    /// The store answered something that is not the reply to the command.
    #[error("the segment store sent a malformed reply")]
    Protocol,
}

/// A store of segment members.
pub trait Store: Send + Sync {
    /// The `db.system` of the client spans of a call to this store (`valkey`); `None`: no client span.
    fn system(&self) -> Option<&'static str> {
        None
    }

    /// Does the store send a call wrapped in `MULTI` and `EXEC`? The client span names and sizes what was sent.
    fn transactional(&self) -> bool {
        false
    }

    /// Run all commands in ONE round trip. The outer result is the whole call, the inner ones one per command.
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>>;

    /// Read every member of a set (snapshot mode; `SSCAN` in pages). `None` when the key does not exist.
    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>>;

    /// The number of members of a set (`SCARD`); a missing set counts 0. `None` when the store cannot count (such a
    /// segment is never held whole in memory).
    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        let _ = key;
        Box::pin(async { Ok(None) })
    }

    /// Read a version key (`GET`); `None` when it does not exist.
    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>>;
}
