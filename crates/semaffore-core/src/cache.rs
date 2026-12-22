//! The cache directory port (semaphore `cachestate`).
//!
//! The flag sets the relay serves are saved after they changed and
//! restored before the first pass, so a restart serves the last content while a source is down.

use std::sync::Arc;

use semaffore_config::ApiKey;
use sha2::{Digest as _, Sha256};
use tokio::sync::watch;

use crate::source::BoxFuture;
use crate::state::{Registry, Status};

/// The connection of the flag set `default` in a record (semaphore `flagsource.BootstrapConnection`).
pub const BOOTSTRAP_CONNECTION: &str = "$bootstrap";

/// One flag file or segments file of a served flag set, with the exact stored bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRecord {
    /// A segments file, else a flag file.
    pub segments: bool,
    /// Connection name.
    pub connection: String,
    /// Object key.
    pub key: String,
    /// The bytes as read.
    pub body: Arc<[u8]>,
    /// The modification time the store reported.
    pub modified: Option<jiff::Timestamp>,
}

/// What a served flag set was built from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetRecord {
    /// Name of the flag set.
    pub name: String,
    /// Connection of the flag set file, [`BOOTSTRAP_CONNECTION`] for the flag set `default`.
    pub connection: String,
    /// Identifies the flag set file (see [`set_id`]).
    pub id: String,
    /// Plain API keys as the flag set file lists them.
    pub api_keys: Vec<ApiKey>,
    /// Flag files then segments files, in the order of the flag set.
    pub objects: Vec<ObjectRecord>,
    /// The modification time of the flag set file.
    pub modified: Option<jiff::Timestamp>,
}

/// The identity of a flag set file (semaphore `setObjectName` of `Ref.String`).
#[must_use]
pub fn set_id(file: Option<(&str, &str)>) -> String {
    let origin = file.map_or_else(
        || "the flags section of the bootstrap file".to_owned(),
        |(connection, key)| format!("{connection}/{key}"),
    );
    let digest = Sha256::digest(origin.as_bytes());
    format!(
        "s-{}",
        crate::text::hex(digest.get(..6).unwrap_or_default())
    )
}

/// The place where the served flag sets are kept between runs. One writer owns it. Failures are the adapter's to log:
/// they never stop the relay.
pub trait SnapshotCache: Send + Sync {
    /// The flag sets saved by an earlier run; empty when there is nothing usable.
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>>;

    /// Save the flag sets that are served now; false when that failed.
    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool>;
}

/// Save what is served after each change, once every source was read, until the stop; the last state is written before
/// this returns. The channels hold the newest value only, so a slow disk skips what was replaced meanwhile.
/// `saved` is what was restored, so that the removal of the last flag set is written too (semaphore writes every
/// changed generation, also an empty one).
pub(crate) async fn run_writer(
    mut cache: Box<dyn SnapshotCache>,
    registry: Arc<Registry>,
    status: Arc<Status>,
    mut saved: Vec<Arc<SetRecord>>,
    mut stop: watch::Receiver<bool>,
) {
    status.cache_in_use();
    let mut published = registry.subscribe();
    let mut passes = status.subscribe();
    loop {
        let stopping = *stop.borrow();
        published.mark_unchanged();
        passes.mark_unchanged();
        let served: Vec<Arc<SetRecord>> = registry
            .load()
            .sets()
            .filter_map(|set| set.record.clone())
            .collect();
        // a first state that a source has not reported would be a partial one; only the changed keys of what is saved
        // are written before, so that a key the relay refuses does not come back with a restart
        let now = if status.flag_sources_read() {
            served
        } else {
            rekeyed(&saved, &served)
        };
        if now != saved {
            let worked = cache.save(&now).await;
            status.saved(worked);
            // a failed save is tried again after the next pass, and at the stop
            if worked {
                saved = now;
            }
        }
        if stopping {
            return;
        }
        tokio::select! {
            changed = published.changed() => if changed.is_err() { return },
            changed = passes.changed() => if changed.is_err() { return },
            _ = stop.wait_for(|stopped| *stopped) => {}
        }
    }
}

/// The saved flag sets, with the served one in place of each whose API keys changed.
fn rekeyed(saved: &[Arc<SetRecord>], served: &[Arc<SetRecord>]) -> Vec<Arc<SetRecord>> {
    saved
        .iter()
        .map(|old| {
            let new = served
                .iter()
                .find(|new| new.name == old.name && new.api_keys != old.api_keys);
            Arc::clone(new.unwrap_or(old))
        })
        .collect()
}
