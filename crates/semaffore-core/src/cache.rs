//! The cache directory port (semaphore `cachestate`).
//!
//! The flag sets the relay serves are saved after they changed and
//! restored before the first pass, so a restart serves the last content while a source is down.

use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use aws_lc_rs::digest;
use futures_util::FutureExt as _;
use semaffore_config::{ApiKey, Entry};
/// The clock that dates a saved generation.
pub use semaffore_eval::Clock;
use tokio::sync::watch;

use crate::guard::guarded;
use crate::{
    ReloadedPlaces,
    source::BoxFuture,
    state::{Registry, Status},
};

/// What the start brought back from the cache directory.
///
/// # Examples
///
/// ```
/// assert!(semaffore_core::Restored::default().saved.is_empty());
/// ```
#[derive(Default)]
pub struct Restored {
    /// What was restored, so that the removal of the last flag set is written too (semaphore writes every changed
    /// generation, also an empty one).
    pub saved: Vec<Arc<SetRecord>>,
    /// The copy of the flag set `default` that was refused for its definition.
    pub refused: Vec<Arc<SetRecord>>,
}

/// What the writer is told while it runs.
///
/// # Examples
///
/// ```
/// use semaffore_core::Watched;
///
/// let (stop, stopped) = tokio::sync::watch::channel(false);
/// let watched = Watched { stop: stopped, reload: None };
/// stop.send_replace(true);
/// assert!(*watched.stop.borrow());
/// ```
pub struct Watched {
    /// The writer ends when this turns true.
    pub stop: watch::Receiver<bool>,
    /// The places of each reload of the configuration, when it can be reloaded.
    pub reload: Option<watch::Receiver<ReloadedPlaces>>,
}

/// The connection of the flag set `default` in a record (semaphore `flagsource.BootstrapConnection`).
///
/// # Examples
///
/// ```
/// assert_eq!(semaffore_core::BOOTSTRAP_CONNECTION, "$bootstrap");
/// ```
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
    /// Connection of the flag set file, `$bootstrap` for the flag set `default`.
    pub connection: String,
    /// Identifies the flag set file (see [`set_id`]).
    pub id: String,
    /// Plain API keys as the flag set file lists them.
    pub api_keys: Vec<ApiKey>,
    /// Flag files then segments files, in the order of the flag set.
    pub objects: Vec<ObjectRecord>,
    /// The modification time of the flag set file.
    pub modified: Option<jiff::Timestamp>,
    /// Which sources and segments the `flags` block named when this was read none for the
    /// flag set of a flag set file. API keys are no part of it.
    pub definition: Option<String>,
    /// Prefix of the flag set source the flag set file was listed under, none for the flag set `default`. A copy is
    /// restored only under a source whose prefix covers this one.
    pub source: Option<String>,
}

/// The identity of the `sources` and `segments` of a `flags` block: a copy saved under other ones is not restored.
#[must_use]
fn definition_id(sources: &[Entry], segments: &[Entry], fallback: &str) -> String {
    let mut hash = digest::Context::new(&digest::SHA256);
    for list in [sources, segments] {
        hash.update(&list.len().to_le_bytes());
        for entry in list {
            let connection = entry.connection.as_deref().unwrap_or(fallback);
            let [key, prefix] = [&entry.key, &entry.prefix].map(|part| part.as_deref());
            for part in [
                connection,
                key.unwrap_or_default(),
                prefix.unwrap_or_default(),
            ] {
                hash.update(&part.len().to_le_bytes());
                hash.update(part.as_bytes());
            }
        }
    }
    crate::text::hex(hash.finish().as_ref())
}

/// The identity of a flag set file (semaphore `setObjectName` of `Ref.String`).
#[must_use]
pub fn set_id(file: Option<(&str, &str)>) -> String {
    let origin = file.map_or_else(
        || "the flags section of the bootstrap file".to_owned(),
        |(connection, key)| format!("{connection}/{key}"),
    );
    let digest = digest::digest(&digest::SHA256, origin.as_bytes());
    format!(
        "s-{}",
        crate::text::hex(digest.as_ref().get(..6).unwrap_or_default())
    )
}

/// The place where the served flag sets are kept between runs. One writer owns it. Failures are the adapter's to log:
/// they never stop the relay.
///
/// # Examples
///
/// A copy that is kept in memory:
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{SetRecord, SnapshotCache};
/// use semaffore_core::BoxFuture;
///
/// #[derive(Default)]
/// struct Memory(Vec<Arc<SetRecord>>);
///
/// impl SnapshotCache for Memory {
///     fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
///         Box::pin(async move { self.0.clone() })
///     }
///
///     fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
///         Box::pin(async move {
///             self.0 = sets.to_vec();
///             true
///         })
///     }
/// }
///
/// assert!(!Memory::default().refused());
/// ```
pub trait SnapshotCache: Send + Sync {
    /// The flag sets saved by an earlier run; empty when there is nothing usable.
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>>;

    /// True when the place is not used at all, as [`SnapshotCache::restore`] found it: nothing is saved then and
    /// `/info` does not show it as in use.
    fn refused(&self) -> bool {
        false
    }

    /// Save the flag sets that are served now; false when that failed.
    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool>;

    /// True when the last save failed because the content is over a limit of the place: no retry can work before the
    /// content changes.
    fn over_limit(&self) -> bool {
        false
    }
}

/// The most passes that go by between two tries of a save that keeps failing.
const MOST_PASSES: u32 = 64;

/// What a failing save holds back: each try builds and hashes the whole content.
#[derive(Default)]
struct Backoff {
    /// The content that the last failed try was made of.
    content: Vec<Arc<SetRecord>>,
    failures: u32,
    /// The passes still to go by.
    left: u32,
    hopeless: bool,
}

impl Backoff {
    /// `urgent`: the copy that is kept must be replaced, so only content that no try can save is held back. It is asked
    /// only after a save has failed.
    fn holds(&self, content: &[Arc<SetRecord>], urgent: impl FnOnce() -> bool) -> bool {
        self.failures > 0
            && self.content == content
            && (self.hopeless || (self.left > 0 && !urgent()))
    }

    /// The first retry is at the next pass, then 1, 3, 7 passes go by, up to one try in [`MOST_PASSES`].
    fn failed(&mut self, content: Vec<Arc<SetRecord>>, hopeless: bool) {
        if self.content != content {
            self.failures = 0;
        }
        let span = 1_u32.checked_shl(self.failures).unwrap_or(MOST_PASSES);
        self.left = span.min(MOST_PASSES).saturating_sub(1);
        self.failures = self.failures.saturating_add(1);
        self.content = content;
        self.hopeless = hopeless;
    }

    const fn passed(&mut self) {
        self.left = self.left.saturating_sub(1);
    }
}

/// The served flag sets by their ids.
fn by_id(now: &[Arc<SetRecord>]) -> HashMap<&str, &Arc<SetRecord>> {
    let mut by_id = HashMap::with_capacity(now.len());
    for set in now {
        by_id.entry(set.id.as_str()).or_insert(set);
    }
    by_id
}

/// Does the saved flag set `old` accept a request, by an API key or without one, that the served sets do not?
fn accepts_refused(old: &SetRecord, now: &HashMap<&str, &Arc<SetRecord>>) -> bool {
    let kept = now.get(old.id.as_str());
    // no keys: the flag set is public
    let closed = old.api_keys.is_empty() && kept.is_none_or(|set| !set.api_keys.is_empty());
    let keys: HashSet<&ApiKey> = kept.iter().flat_map(|set| &set.api_keys).collect();
    closed || old.api_keys.iter().any(|key| !keys.contains(key))
}

/// Does `saved` accept a request for a flag set that `now` does not?
fn holds_removed_key(saved: &[Arc<SetRecord>], now: &[Arc<SetRecord>]) -> bool {
    let now = by_id(now);
    saved.iter().any(|old| accepts_refused(old, &now))
}

/// One save; a panic is told and is a failed save, so that the writer goes on, as every background task.
async fn guarded_save(cache: &mut dyn SnapshotCache, sets: &[Arc<SetRecord>]) -> bool {
    AssertUnwindSafe(async { cache.save(sets).await })
        .catch_unwind()
        .await
        .unwrap_or_else(|payload| {
            crate::guard::discard_panic(payload);
            tracing::error!("the save of the cache directory panicked");
            false
        })
}

/// A reload changes what of the refused copies of the flag set `default` is kept: a removed key, or a removed `flags`
/// block, leaves the copy.
fn follow_block(refused: &mut Vec<Arc<SetRecord>>, places: &ReloadedPlaces) {
    *refused = places
        .default_set
        .as_ref()
        .map_or_else(Vec::new, |block| block.under_block_keys(refused.iter()));
}

/// The next reload; never, once no reload can come.
async fn reloaded(reload: &mut Option<watch::Receiver<ReloadedPlaces>>) {
    if let Some(places) = reload
        && places.changed().await.is_ok()
    {
        places.mark_changed();
        return;
    }
    std::future::pending::<()>().await;
}

/// Save what is served after each change until the stop; the last state is written before this returns. The channels
/// hold the newest value only, so a slow disk skips what was replaced meanwhile. See [`Restored`] and
/// [`Watched`].
async fn run_writer(
    mut cache: Box<dyn SnapshotCache>,
    registry: Arc<Registry>,
    status: Arc<Status>,
    restored: Restored,
    watched: Watched,
) {
    let Restored {
        mut saved,
        mut refused,
    } = restored;
    let Watched {
        mut stop,
        mut reload,
    } = watched;
    status.cache_in_use();
    let mut published = registry.subscribe();
    let mut passes = status.subscribe();
    // a dropped sender is a stop too: without this the wait below returns at once on every turn
    let mut abandoned = false;
    let mut backoff = Backoff::default();
    loop {
        let stopping = abandoned || *stop.borrow();
        // a panic outside the save ends this round alone: what was saved is only taken as saved once it is, so the
        // next change writes it, and the task, which the lanes are joined with, goes on
        let round = async {
            published.mark_unchanged();
            passes.mark_unchanged();
            // before the served sets are read: a reload is sent before the lanes follow it
            follow_reload(&mut reload, &mut refused);
            let now = to_save(&registry, &mut refused);
            // the stop writes the last state, whatever came before
            if now != saved
                && (stopping || !backoff.holds(&now, || holds_removed_key(&saved, &now)))
            {
                save(&mut *cache, &status, now, (&mut saved, &mut backoff)).await;
            }
        };
        guarded("cache directory writer", round).await;
        if stopping {
            return;
        }
        tokio::select! {
            changed = published.changed() => if changed.is_err() { return },
            changed = passes.changed() => if changed.is_err() { return } else { backoff.passed() },
            () = reloaded(&mut reload) => {}
            stopped = stop.wait_for(|stopped| *stopped) => abandoned = stopped.is_err(),
        }
    }
}

/// Take a reload that came: it says what the `flags` block is now.
fn follow_reload(
    reload: &mut Option<watch::Receiver<ReloadedPlaces>>,
    refused: &mut Vec<Arc<SetRecord>>,
) {
    let Some(places) = reload else {
        return;
    };
    // asked of the borrowed value: the receiver's own `has_changed` is an error once the sender is gone, also
    // while a reload is unseen
    let places = places.borrow_and_update();
    if places.has_changed() {
        follow_block(refused, &places);
    }
}

/// The records that the copy is to be made of now.
fn to_save(registry: &Registry, refused: &mut Vec<Arc<SetRecord>>) -> Vec<Arc<SetRecord>> {
    // The invariant: the copy accepts no API key that the running relay refuses. So it is made of the served flag
    // sets and of the refused copy of the flag set `default` (below), and of nothing else: that copy is under the
    // keys of the running block, or is a public one, which is restored under its own definition only. It does not
    // wait until every source was read: a set that is removed, renamed, not valid or without its claim leaves the
    // copy although another source is unread. A source that is down takes nothing away while its restored flag
    // sets are served, and neither does a `flags` block whose read the start bound cuts. Only a save that fails
    // leaves an older copy: it is tried again after 0, 1, 3, 7 ... passes, at most `MOST_PASSES` apart, while
    // the content stays the same, at once when the content changes and always at the stop; content that no try
    // can save waits for a change. A copy that holds an API key that is served no more, or a public flag set
    // that now asks for a key, is not held back: it is tried at every pass, so it is replaced as soon as the
    // disk works. (semaphore does not wait for an unread source either, #838.)
    let mut now: Vec<Arc<SetRecord>> = registry
        .load()
        .sets()
        .filter_map(|set| set.record.clone())
        .collect();
    // a copy that was refused for its definition stays until the writer sees `default` served: reverting the edit, or
    // the binary, while the store is down finds it again. A `default` that is served and gone again between two
    // looks, as during a slow save, is not seen; the copy is then still under the keys of the block (`follow_block`)
    // and restored under its own definition only
    if now.iter().any(|set| set.connection == BOOTSTRAP_CONNECTION) {
        refused.clear();
    }
    now.extend(refused.iter().cloned());
    now
}

/// Save the copy `now`, or what of it can be saved, and keep what was saved and how long a failure holds the next try.
async fn save(
    cache: &mut dyn SnapshotCache,
    status: &Status,
    now: Vec<Arc<SetRecord>>,
    (saved, backoff): (&mut Vec<Arc<SetRecord>>, &mut Backoff),
) {
    let worked = guarded_save(cache, &now).await;
    status.saved(worked);
    if worked {
        *saved = now;
        *backoff = Backoff::default();
        return;
    }
    let mut hopeless = cache.over_limit();
    // no try can save this content, so the copy is made smaller: a set that accepts what is refused now
    // goes rather than stays
    if hopeless && holds_removed_key(saved, &now) {
        let mut kept = saved.clone();
        let served = by_id(&now);
        kept.retain(|old| !accepts_refused(old, &served));
        if guarded_save(cache, &kept).await {
            *saved = kept;
        } else {
            // the smaller copy is what can still be saved, so it is tried again
            hopeless = false;
        }
    }
    backoff.failed(now, hopeless);
}

impl dyn SnapshotCache {
    /// The identity of a `flags` block (see the function `definition_id`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::SnapshotCache;
    ///
    /// let id = <dyn SnapshotCache>::definition_id(&[], &[], "main");
    /// assert_eq!(id, <dyn SnapshotCache>::definition_id(&[], &[], "main"));
    /// ```
    #[must_use]
    pub fn definition_id(sources: &[Entry], segments: &[Entry], fallback: &str) -> String {
        definition_id(sources, segments, fallback)
    }

    /// Save what is served until the stop (see `run_writer`).
    pub async fn keep_saved(
        self: Box<Self>,
        registry: Arc<Registry>,
        status: Arc<Status>,
        restored: Restored,
        watched: Watched,
    ) {
        run_writer(self, registry, status, restored, watched).await;
    }
}
